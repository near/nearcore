use crate::account::{AccessKey, AccessKeyPermission, Account};
use crate::action::{
    DeployGlobalContractAction, DeterministicStateInitAction, GlobalContractDeployMode,
    GlobalContractIdentifier, UseGlobalContractAction,
};
use crate::bandwidth_scheduler::BandwidthRequests;
use crate::block::Block;
use crate::block_body::{BlockBody, ChunkEndorsementSignatures};
use crate::block_header::BlockHeader;
use crate::challenge::Challenge;
use crate::congestion_info::CongestionInfo;
use crate::errors::EpochError;
use crate::hash::CryptoHash;
use crate::shard_layout::ShardLayout;
use crate::sharding::{ShardChunkHeader, ShardChunkHeaderV3};
use crate::stateless_validation::chunk_endorsements_bitmap::ChunkEndorsementsBitmap;
use crate::transaction::{
    Action, AddKeyAction, CreateAccountAction, DeleteAccountAction, DeleteKeyAction,
    DeployContractAction, NonceMode, SignedTransaction, Transaction, TransactionNonce,
    TransactionV0, TransactionV1, TransferAction,
};
#[cfg(feature = "clock")]
use crate::types::SpiceChunkEndorsementStats;
use crate::types::validator_stake::ValidatorStake;
use crate::types::{
    AccountId, Balance, EpochId, EpochInfoProvider, Gas, Nonce, NumBlocks, ShardId,
};
use crate::universal_state_init::UniversalStateInit;
use crate::utils::derive_universal_account_id;
use crate::validator_signer::ValidatorSigner;
use crate::views::{ExecutionStatusView, FinalExecutionOutcomeView, FinalExecutionStatus};
use borsh::error::LimitExceeded;
use borsh::{BorshDeserialize, BorshDeserializeBounded, Budget};
use itertools::Itertools;
use near_crypto::vrf::Value;
use near_crypto::{EmptySigner, PublicKey, SecretKey, Signature, Signer};
use near_primitives_core::account::AccountContract;
use near_primitives_core::deterministic_account_id::DeterministicAccountStateInit;
use near_primitives_core::types::{BlockHeight, MerkleHash, ProtocolVersion};
use near_primitives_core::version::{PROTOCOL_VERSION, ProtocolFeature};
use std::collections::HashMap;
use std::fmt::Debug;
use std::io;
#[cfg(feature = "clock")]
use std::sync::Arc;

impl UniversalStateInit {
    /// The `0u` account ID this state init derives to once serialized with
    /// [`UniversalStateInit::to_raw`].
    ///
    /// Test-only, because it derives from a re-serialization. That is sound only
    /// when you are the one minting the bytes, as a test is. Production code is
    /// handed a [`RawStateInit`](crate::universal_state_init::RawStateInit) and
    /// must derive from those bytes with
    /// [`derive_universal_account_id`](crate::utils::derive_universal_account_id):
    /// re-serializing a decoded value yields a different ID whenever the producer
    /// wrote something other than what `to_raw` would have.
    pub fn derive_account_id(&self) -> AccountId {
        derive_universal_account_id(&self.to_raw())
    }
}

pub fn account_new(amount: Balance, code_hash: CryptoHash) -> Account {
    Account::new(
        amount,
        Balance::ZERO,
        AccountContract::from_local_code_hash(code_hash),
        std::mem::size_of::<Account>() as u64,
    )
}

impl Transaction {
    pub fn new_v0(
        signer_id: AccountId,
        public_key: PublicKey,
        receiver_id: AccountId,
        nonce: Nonce,
        block_hash: CryptoHash,
    ) -> Self {
        Transaction::V0(TransactionV0 {
            signer_id,
            public_key,
            nonce,
            receiver_id,
            block_hash,
            actions: vec![],
        })
    }

    pub fn new_v1(
        signer_id: AccountId,
        public_key: PublicKey,
        receiver_id: AccountId,
        nonce: Nonce,
        block_hash: CryptoHash,
    ) -> Self {
        Transaction::V1(TransactionV1 {
            signer_id,
            public_key,
            nonce: TransactionNonce::from_nonce(nonce),
            receiver_id,
            block_hash,
            actions: vec![],
            nonce_mode: NonceMode::Monotonic,
        })
    }

    pub fn actions_mut(&mut self) -> &mut Vec<Action> {
        match self {
            Transaction::V0(tx) => &mut tx.actions,
            Transaction::V1(tx) => &mut tx.actions,
        }
    }

    pub fn nonce_mut(&mut self) -> &mut Nonce {
        match self {
            Transaction::V0(tx) => &mut tx.nonce,
            Transaction::V1(tx) => match &mut tx.nonce {
                TransactionNonce::Nonce { nonce } => nonce,
                TransactionNonce::GasKeyNonce { nonce_index: _, nonce } => nonce,
            },
        }
    }

    pub fn sign(self, signer: &Signer) -> SignedTransaction {
        let signature = signer.sign(self.get_hash_and_size().0.as_ref());
        SignedTransaction::new(signature, self)
    }

    pub fn create_account(mut self) -> Self {
        self.actions_mut().push(Action::CreateAccount(CreateAccountAction {}));
        self
    }

    pub fn deploy_contract(mut self, code: Vec<u8>) -> Self {
        self.actions_mut().push(Action::DeployContract(DeployContractAction { code }));
        self
    }

    pub fn function_call(
        mut self,
        method_name: String,
        args: Vec<u8>,
        gas: Gas,
        deposit: Balance,
    ) -> Self {
        self.actions_mut().push(Action::function_call_with_deposit(
            method_name,
            args,
            gas,
            deposit,
        ));
        self
    }

    pub fn transfer(mut self, deposit: Balance) -> Self {
        self.actions_mut().push(Action::Transfer(TransferAction { deposit }));
        self
    }

    pub fn stake(mut self, stake: Balance, public_key: PublicKey) -> Self {
        self.actions_mut().push(Action::stake(stake, public_key));
        self
    }
    pub fn add_key(mut self, public_key: PublicKey, access_key: AccessKey) -> Self {
        self.actions_mut().push(Action::AddKey(Box::new(AddKeyAction { public_key, access_key })));
        self
    }

    pub fn delete_key(mut self, public_key: PublicKey) -> Self {
        self.actions_mut().push(Action::DeleteKey(Box::new(DeleteKeyAction { public_key })));
        self
    }

    pub fn delete_account(mut self, beneficiary_id: AccountId) -> Self {
        self.actions_mut().push(Action::DeleteAccount(DeleteAccountAction { beneficiary_id }));
        self
    }
}

/// This block implements a set of helper functions to create transactions for testing purposes.
impl SignedTransaction {
    /// Creates v0 for now because v1 is prohibited in the protocol.
    /// Once v1 is allowed, this function should be updated to create v1 transactions.
    pub fn from_actions(
        nonce: Nonce,
        signer_id: AccountId,
        receiver_id: AccountId,
        signer: &Signer,
        actions: Vec<Action>,
        block_hash: CryptoHash,
    ) -> Self {
        Transaction::V0(TransactionV0 {
            nonce,
            signer_id,
            public_key: signer.public_key(),
            receiver_id,
            block_hash,
            actions,
        })
        .sign(signer)
    }

    pub fn from_actions_v1(
        nonce: TransactionNonce,
        signer_id: AccountId,
        receiver_id: AccountId,
        signer: &Signer,
        actions: Vec<Action>,
        block_hash: CryptoHash,
    ) -> Self {
        Transaction::V1(TransactionV1 {
            nonce,
            signer_id,
            public_key: signer.public_key(),
            receiver_id,
            block_hash,
            actions,
            nonce_mode: NonceMode::Monotonic,
        })
        .sign(signer)
    }

    pub fn from_actions_v1_strict(
        nonce: TransactionNonce,
        signer_id: AccountId,
        receiver_id: AccountId,
        signer: &Signer,
        actions: Vec<Action>,
        block_hash: CryptoHash,
    ) -> Self {
        Transaction::V1(TransactionV1 {
            nonce,
            signer_id,
            public_key: signer.public_key(),
            receiver_id,
            block_hash,
            actions,
            nonce_mode: NonceMode::Strict,
        })
        .sign(signer)
    }

    pub fn send_money(
        nonce: Nonce,
        signer_id: AccountId,
        receiver_id: AccountId,
        signer: &Signer,
        deposit: Balance,
        block_hash: CryptoHash,
    ) -> Self {
        Self::from_actions(
            nonce,
            signer_id,
            receiver_id,
            signer,
            vec![Action::Transfer(TransferAction { deposit })],
            block_hash,
        )
    }

    pub fn send_money_v1(
        nonce: TransactionNonce,
        signer_id: AccountId,
        receiver_id: AccountId,
        signer: &Signer,
        deposit: Balance,
        block_hash: CryptoHash,
    ) -> Self {
        Self::from_actions_v1(
            nonce,
            signer_id,
            receiver_id,
            signer,
            vec![Action::Transfer(TransferAction { deposit })],
            block_hash,
        )
    }

    pub fn stake(
        nonce: Nonce,
        signer_id: AccountId,
        signer: &Signer,
        stake: Balance,
        public_key: PublicKey,
        block_hash: CryptoHash,
    ) -> Self {
        Self::from_actions(
            nonce,
            signer_id.clone(),
            signer_id,
            signer,
            vec![Action::stake(stake, public_key)],
            block_hash,
        )
    }

    pub fn create_account(
        nonce: Nonce,
        originator: AccountId,
        new_account_id: AccountId,
        amount: Balance,
        public_key: PublicKey,
        signer: &Signer,
        block_hash: CryptoHash,
    ) -> Self {
        Self::from_actions(
            nonce,
            originator,
            new_account_id,
            signer,
            vec![
                Action::CreateAccount(CreateAccountAction {}),
                Action::AddKey(Box::new(AddKeyAction {
                    public_key,
                    access_key: AccessKey { nonce: 0, permission: AccessKeyPermission::FullAccess },
                })),
                Action::Transfer(TransferAction { deposit: amount }),
            ],
            block_hash,
        )
    }

    pub fn deploy_contract(
        nonce: Nonce,
        contract_id: &AccountId,
        code: Vec<u8>,
        signer: &Signer,
        block_hash: CryptoHash,
    ) -> SignedTransaction {
        let signer_id = contract_id.clone();
        let receiver_id = contract_id.clone();
        Self::from_actions(
            nonce,
            signer_id,
            receiver_id,
            signer,
            vec![Action::DeployContract(DeployContractAction { code })],
            block_hash,
        )
    }

    pub fn deploy_global_contract(
        nonce: Nonce,
        account_id: AccountId,
        code: Vec<u8>,
        signer: &Signer,
        block_hash: CryptoHash,
        deploy_mode: GlobalContractDeployMode,
    ) -> SignedTransaction {
        let signer_id = account_id.clone();
        let receiver_id = account_id;
        SignedTransaction::from_actions(
            nonce,
            signer_id,
            receiver_id,
            &signer,
            vec![Action::DeployGlobalContract(DeployGlobalContractAction {
                code: code.into(),
                deploy_mode,
            })],
            block_hash,
        )
    }

    pub fn use_global_contract(
        nonce: Nonce,
        account_id: &AccountId,
        signer: &Signer,
        block_hash: CryptoHash,
        contract_identifier: GlobalContractIdentifier,
    ) -> SignedTransaction {
        let signer_id = account_id.clone();
        let receiver_id = account_id.clone();
        SignedTransaction::from_actions(
            nonce,
            signer_id,
            receiver_id,
            &signer,
            vec![Action::UseGlobalContract(Box::new(UseGlobalContractAction {
                contract_identifier,
            }))],
            block_hash,
        )
    }

    pub fn create_contract(
        nonce: Nonce,
        originator: AccountId,
        new_account_id: AccountId,
        code: Vec<u8>,
        amount: Balance,
        public_key: PublicKey,
        signer: &Signer,
        block_hash: CryptoHash,
    ) -> Self {
        Self::from_actions(
            nonce,
            originator,
            new_account_id,
            signer,
            vec![
                Action::CreateAccount(CreateAccountAction {}),
                Action::AddKey(Box::new(AddKeyAction {
                    public_key,
                    access_key: AccessKey { nonce: 0, permission: AccessKeyPermission::FullAccess },
                })),
                Action::Transfer(TransferAction { deposit: amount }),
                Action::DeployContract(DeployContractAction { code }),
            ],
            block_hash,
        )
    }

    pub fn call(
        nonce: Nonce,
        signer_id: AccountId,
        receiver_id: AccountId,
        signer: &Signer,
        deposit: Balance,
        method_name: String,
        args: Vec<u8>,
        gas: Gas,
        block_hash: CryptoHash,
    ) -> Self {
        Self::from_actions(
            nonce,
            signer_id,
            receiver_id,
            signer,
            vec![Action::function_call_with_deposit(method_name, args, gas, deposit)],
            block_hash,
        )
    }

    pub fn delete_account(
        nonce: Nonce,
        signer_id: AccountId,
        receiver_id: AccountId,
        beneficiary_id: AccountId,
        signer: &Signer,
        block_hash: CryptoHash,
    ) -> Self {
        Self::from_actions(
            nonce,
            signer_id,
            receiver_id,
            signer,
            vec![Action::DeleteAccount(DeleteAccountAction { beneficiary_id })],
            block_hash,
        )
    }

    pub fn empty(block_hash: CryptoHash) -> Self {
        Self::from_actions(
            0,
            "test".parse().unwrap(),
            "test".parse().unwrap(),
            &EmptySigner::new().into(),
            vec![],
            block_hash,
        )
    }

    pub fn add_key(
        nonce: Nonce,
        signer_id: AccountId,
        signer: &Signer,
        public_key: PublicKey,
        access_key: AccessKey,
        block_hash: CryptoHash,
    ) -> Self {
        Self::from_actions(
            nonce,
            signer_id.clone(),
            signer_id,
            signer,
            vec![Action::AddKey(Box::new(AddKeyAction { public_key, access_key }))],
            block_hash,
        )
    }

    pub fn deterministic_state_init(
        nonce: Nonce,
        signer_id: AccountId,
        receiver_id: AccountId,
        signer: &Signer,
        block_hash: CryptoHash,
        state_init: DeterministicAccountStateInit,
        deposit: Balance,
    ) -> Self {
        Self::from_actions(
            nonce,
            signer_id,
            receiver_id,
            signer,
            vec![Action::DeterministicStateInit(Box::new(DeterministicStateInitAction {
                state_init,
                deposit,
            }))],
            block_hash,
        )
    }
}

impl BlockHeader {
    pub fn set_latest_protocol_version(&mut self, latest_protocol_version: ProtocolVersion) {
        match self {
            BlockHeader::BlockHeaderV1(header) => {
                header.inner_rest.latest_protocol_version = latest_protocol_version;
            }
            BlockHeader::BlockHeaderV2(header) => {
                header.inner_rest.latest_protocol_version = latest_protocol_version;
            }
            BlockHeader::BlockHeaderV3(header) => {
                header.inner_rest.latest_protocol_version = latest_protocol_version;
            }
            BlockHeader::BlockHeaderV4(header) => {
                header.inner_rest.latest_protocol_version = latest_protocol_version;
            }
            BlockHeader::BlockHeaderV5(header) => {
                header.inner_rest.latest_protocol_version = latest_protocol_version;
            }
            BlockHeader::BlockHeaderV6(header) => {
                header.inner_rest.latest_protocol_version = latest_protocol_version;
            }
            BlockHeader::BlockHeaderV7(header) => {
                header.inner_rest.latest_protocol_version = latest_protocol_version;
            }
            BlockHeader::BlockHeaderV8(header) => {
                header.inner_rest.latest_protocol_version = latest_protocol_version;
            }
        }
    }

    pub fn resign(&mut self, signer: &ValidatorSigner) {
        let hash = BlockHeader::compute_hash(
            *self.prev_hash(),
            &self.inner_lite_bytes(),
            &self.inner_rest_bytes(),
        );
        let signature = signer.sign_bytes(hash.as_ref());
        match self {
            BlockHeader::BlockHeaderV1(header) => {
                header.hash = hash;
                header.signature = signature;
            }
            BlockHeader::BlockHeaderV2(header) => {
                header.hash = hash;
                header.signature = signature;
            }
            BlockHeader::BlockHeaderV3(header) => {
                header.hash = hash;
                header.signature = signature;
            }
            BlockHeader::BlockHeaderV4(header) => {
                header.hash = hash;
                header.signature = signature;
            }
            BlockHeader::BlockHeaderV5(header) => {
                header.hash = hash;
                header.signature = signature;
            }
            BlockHeader::BlockHeaderV6(header) => {
                header.hash = hash;
                header.signature = signature;
            }
            BlockHeader::BlockHeaderV7(header) => {
                header.hash = hash;
                header.signature = signature;
            }
            BlockHeader::BlockHeaderV8(header) => {
                header.hash = hash;
                header.signature = signature;
            }
        }
    }

    pub fn init(&mut self) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => header.init(),
            BlockHeader::BlockHeaderV5(header) => header.init(),
            BlockHeader::BlockHeaderV6(header) => header.init(),
            BlockHeader::BlockHeaderV7(header) => header.init(),
            BlockHeader::BlockHeaderV8(header) => header.init(),
        }
    }

    pub fn set_prev_hash(&mut self, value: CryptoHash) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => header.prev_hash = value,
            BlockHeader::BlockHeaderV5(header) => header.prev_hash = value,
            BlockHeader::BlockHeaderV6(header) => header.prev_hash = value,
            BlockHeader::BlockHeaderV7(header) => header.prev_hash = value,
            BlockHeader::BlockHeaderV8(header) => header.prev_hash = value,
        }
    }

    pub fn set_height(&mut self, value: BlockHeight) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => header.inner_lite.height = value,
            BlockHeader::BlockHeaderV5(header) => header.inner_lite.height = value,
            BlockHeader::BlockHeaderV6(header) => header.inner_lite.height = value,
            BlockHeader::BlockHeaderV7(header) => header.inner_lite.height = value,
            BlockHeader::BlockHeaderV8(header) => header.inner_lite.height = value,
        }
    }

    pub fn set_prev_height(&mut self, value: BlockHeight) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => header.inner_rest.prev_height = value,
            BlockHeader::BlockHeaderV5(header) => header.inner_rest.prev_height = value,
            BlockHeader::BlockHeaderV6(header) => header.inner_rest.prev_height = value,
            BlockHeader::BlockHeaderV7(header) => header.inner_rest.prev_height = value,
            BlockHeader::BlockHeaderV8(header) => header.inner_rest.prev_height = value,
        }
    }

    pub fn set_epoch_id(&mut self, value: EpochId) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => header.inner_lite.epoch_id = value,
            BlockHeader::BlockHeaderV5(header) => header.inner_lite.epoch_id = value,
            BlockHeader::BlockHeaderV6(header) => header.inner_lite.epoch_id = value,
            BlockHeader::BlockHeaderV7(header) => header.inner_lite.epoch_id = value,
            BlockHeader::BlockHeaderV8(header) => header.inner_lite.epoch_id = value,
        }
    }

    pub fn set_next_epoch_id(&mut self, value: EpochId) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => header.inner_lite.next_epoch_id = value,
            BlockHeader::BlockHeaderV5(header) => header.inner_lite.next_epoch_id = value,
            BlockHeader::BlockHeaderV6(header) => header.inner_lite.next_epoch_id = value,
            BlockHeader::BlockHeaderV7(header) => header.inner_lite.next_epoch_id = value,
            BlockHeader::BlockHeaderV8(header) => header.inner_lite.next_epoch_id = value,
        }
    }

    pub fn set_next_bp_hash(&mut self, value: CryptoHash) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => header.inner_lite.next_bp_hash = value,
            BlockHeader::BlockHeaderV5(header) => header.inner_lite.next_bp_hash = value,
            BlockHeader::BlockHeaderV6(header) => header.inner_lite.next_bp_hash = value,
            BlockHeader::BlockHeaderV7(header) => header.inner_lite.next_bp_hash = value,
            BlockHeader::BlockHeaderV8(header) => header.inner_lite.next_bp_hash = value,
        }
    }

    pub fn set_chunk_execution_root(&mut self, value: CryptoHash) {
        match self {
            BlockHeader::BlockHeaderV8(header) => header.inner_lite.chunk_execution_root = value,
            _ => unreachable!("chunk_execution_root only exists on spice headers (V8)"),
        }
    }

    pub fn set_prev_state_root(&mut self, value: MerkleHash) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => header.inner_lite.prev_state_root = value,
            BlockHeader::BlockHeaderV5(header) => header.inner_lite.prev_state_root = value,
            BlockHeader::BlockHeaderV6(header) => header.inner_lite.prev_state_root = value,
            BlockHeader::BlockHeaderV7(header) => header.inner_lite.prev_state_root = value,
            BlockHeader::BlockHeaderV8(header) => header.inner_lite.prev_state_root = value,
        }
    }

    pub fn set_prev_chunk_outgoing_receipts_root(&mut self, value: MerkleHash) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => {
                header.inner_rest.prev_chunk_outgoing_receipts_root = value
            }
            BlockHeader::BlockHeaderV5(header) => {
                header.inner_rest.prev_chunk_outgoing_receipts_root = value
            }
            BlockHeader::BlockHeaderV6(header) => {
                header.inner_rest.prev_chunk_outgoing_receipts_root = value
            }
            BlockHeader::BlockHeaderV7(header) => {
                header.inner_rest.prev_chunk_outgoing_receipts_root = value
            }
            BlockHeader::BlockHeaderV8(header) => {
                header.inner_rest.prev_chunk_outgoing_receipts_root = value
            }
        }
    }

    pub fn set_chunk_headers_root(&mut self, value: MerkleHash) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => header.inner_rest.chunk_headers_root = value,
            BlockHeader::BlockHeaderV5(header) => header.inner_rest.chunk_headers_root = value,
            BlockHeader::BlockHeaderV6(header) => header.inner_rest.chunk_headers_root = value,
            BlockHeader::BlockHeaderV7(header) => header.inner_rest.chunk_headers_root = value,
            BlockHeader::BlockHeaderV8(header) => header.inner_rest.chunk_headers_root = value,
        }
    }

    pub fn set_random_value(&mut self, value: CryptoHash) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => header.inner_rest.random_value = value,
            BlockHeader::BlockHeaderV5(header) => header.inner_rest.random_value = value,
            BlockHeader::BlockHeaderV6(header) => header.inner_rest.random_value = value,
            BlockHeader::BlockHeaderV7(header) => header.inner_rest.random_value = value,
            BlockHeader::BlockHeaderV8(header) => header.inner_rest.random_value = value,
        }
    }

    pub fn set_chunk_tx_root(&mut self, value: MerkleHash) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => header.inner_rest.chunk_tx_root = value,
            BlockHeader::BlockHeaderV5(header) => header.inner_rest.chunk_tx_root = value,
            BlockHeader::BlockHeaderV6(header) => header.inner_rest.chunk_tx_root = value,
            BlockHeader::BlockHeaderV7(header) => header.inner_rest.chunk_tx_root = value,
            BlockHeader::BlockHeaderV8(header) => header.inner_rest.chunk_tx_root = value,
        }
    }

    pub fn set_chunk_mask(&mut self, value: Vec<bool>) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => header.inner_rest.chunk_mask = value,
            BlockHeader::BlockHeaderV5(header) => header.inner_rest.chunk_mask = value,
            BlockHeader::BlockHeaderV6(header) => header.inner_rest.chunk_mask = value,
            BlockHeader::BlockHeaderV7(header) => header.inner_rest.chunk_mask = value,
            BlockHeader::BlockHeaderV8(header) => header.inner_rest.chunk_mask = value,
        }
    }

    pub fn set_last_final_block(&mut self, value: CryptoHash) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => header.inner_rest.last_final_block = value,
            BlockHeader::BlockHeaderV5(header) => header.inner_rest.last_final_block = value,
            BlockHeader::BlockHeaderV6(header) => header.inner_rest.last_final_block = value,
            BlockHeader::BlockHeaderV7(header) => header.inner_rest.last_final_block = value,
            BlockHeader::BlockHeaderV8(header) => header.inner_rest.last_final_block = value,
        }
    }

    pub fn set_block_ordinal(&mut self, value: NumBlocks) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => header.inner_rest.block_ordinal = value,
            BlockHeader::BlockHeaderV5(header) => header.inner_rest.block_ordinal = value,
            BlockHeader::BlockHeaderV6(header) => header.inner_rest.block_ordinal = value,
            BlockHeader::BlockHeaderV7(header) => header.inner_rest.block_ordinal = value,
            BlockHeader::BlockHeaderV8(header) => header.inner_rest.block_ordinal = value,
        }
    }

    pub fn set_epoch_sync_data_hash(&mut self, value: Option<CryptoHash>) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => header.inner_rest.epoch_sync_data_hash = value,
            BlockHeader::BlockHeaderV5(header) => header.inner_rest.epoch_sync_data_hash = value,
            BlockHeader::BlockHeaderV6(header) => header.inner_rest.epoch_sync_data_hash = value,
            BlockHeader::BlockHeaderV7(header) => header.inner_rest.epoch_sync_data_hash = value,
            BlockHeader::BlockHeaderV8(header) => header.inner_rest.epoch_sync_data_hash = value,
        }
    }

    pub fn set_chunk_endorsements(&mut self, value: ChunkEndorsementsBitmap) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(_) => {
                // BlockHeaderV4 can appear in tests but setting chunk endorsements will be no-op.
            }
            BlockHeader::BlockHeaderV5(header) => header.inner_rest.chunk_endorsements = value,
            BlockHeader::BlockHeaderV6(header) => header.inner_rest.chunk_endorsements = value,
            BlockHeader::BlockHeaderV7(header) => header.inner_rest.chunk_endorsements = value,
            BlockHeader::BlockHeaderV8(header) => header.inner_rest.chunk_endorsements = value,
        }
    }

    pub fn set_shard_split(&mut self, value: Option<(ShardId, AccountId)>) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_)
            | BlockHeader::BlockHeaderV4(_)
            | BlockHeader::BlockHeaderV5(_) => {
                unreachable!("shard_split is only available in BlockHeaderV6")
            }
            BlockHeader::BlockHeaderV6(header) => header.inner_rest.shard_split = value,
            BlockHeader::BlockHeaderV7(header) => header.inner_rest.shard_split = value,
            BlockHeader::BlockHeaderV8(header) => header.inner_rest.shard_split = value,
        }
    }

    pub fn set_prev_outcome_root(&mut self, value: MerkleHash) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => header.inner_lite.prev_outcome_root = value,
            BlockHeader::BlockHeaderV5(header) => header.inner_lite.prev_outcome_root = value,
            BlockHeader::BlockHeaderV6(header) => header.inner_lite.prev_outcome_root = value,
            BlockHeader::BlockHeaderV7(header) => header.inner_lite.prev_outcome_root = value,
            BlockHeader::BlockHeaderV8(header) => header.inner_lite.prev_outcome_root = value,
        }
    }

    pub fn set_timestamp(&mut self, value: u64) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => header.inner_lite.timestamp = value,
            BlockHeader::BlockHeaderV5(header) => header.inner_lite.timestamp = value,
            BlockHeader::BlockHeaderV6(header) => header.inner_lite.timestamp = value,
            BlockHeader::BlockHeaderV7(header) => header.inner_lite.timestamp = value,
            BlockHeader::BlockHeaderV8(header) => header.inner_lite.timestamp = value,
        }
    }

    pub fn set_prev_validator_proposals(&mut self, value: Vec<ValidatorStake>) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => {
                header.inner_rest.prev_validator_proposals = value
            }
            BlockHeader::BlockHeaderV5(header) => {
                header.inner_rest.prev_validator_proposals = value
            }
            BlockHeader::BlockHeaderV6(header) => {
                header.inner_rest.prev_validator_proposals = value
            }
            BlockHeader::BlockHeaderV7(header) => {
                header.inner_rest.prev_validator_proposals = value
            }
            BlockHeader::BlockHeaderV8(header) => {
                header.inner_rest.prev_validator_proposals = value
            }
        }
    }

    pub fn set_next_gas_price(&mut self, value: Balance) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => header.inner_rest.next_gas_price = value,
            BlockHeader::BlockHeaderV5(header) => header.inner_rest.next_gas_price = value,
            BlockHeader::BlockHeaderV6(header) => header.inner_rest.next_gas_price = value,
            BlockHeader::BlockHeaderV7(header) => header.inner_rest.next_gas_price = value,
            BlockHeader::BlockHeaderV8(header) => header.inner_rest.next_gas_price = value,
        }
    }

    pub fn set_block_merkle_root(&mut self, value: CryptoHash) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => header.inner_lite.block_merkle_root = value,
            BlockHeader::BlockHeaderV5(header) => header.inner_lite.block_merkle_root = value,
            BlockHeader::BlockHeaderV6(header) => header.inner_lite.block_merkle_root = value,
            BlockHeader::BlockHeaderV7(header) => header.inner_lite.block_merkle_root = value,
            BlockHeader::BlockHeaderV8(header) => header.inner_lite.block_merkle_root = value,
        }
    }

    pub fn set_approvals(&mut self, value: Vec<Option<Box<Signature>>>) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => header.inner_rest.approvals = value,
            BlockHeader::BlockHeaderV5(header) => header.inner_rest.approvals = value,
            BlockHeader::BlockHeaderV6(header) => header.inner_rest.approvals = value,
            BlockHeader::BlockHeaderV7(header) => header.inner_rest.approvals = value,
            BlockHeader::BlockHeaderV8(header) => header.inner_rest.approvals = value,
        }
    }

    pub fn set_block_body_hash(&mut self, value: CryptoHash) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => header.inner_rest.block_body_hash = value,
            BlockHeader::BlockHeaderV5(header) => header.inner_rest.block_body_hash = value,
            BlockHeader::BlockHeaderV6(header) => header.inner_rest.block_body_hash = value,
            BlockHeader::BlockHeaderV7(header) => header.inner_rest.block_body_hash = value,
            BlockHeader::BlockHeaderV8(header) => header.inner_rest.block_body_hash = value,
        }
    }

    pub fn set_signature(&mut self, value: Signature) {
        match self {
            BlockHeader::BlockHeaderV1(_)
            | BlockHeader::BlockHeaderV2(_)
            | BlockHeader::BlockHeaderV3(_) => {
                unreachable!("old header should not appear in tests")
            }
            BlockHeader::BlockHeaderV4(header) => header.signature = value,
            BlockHeader::BlockHeaderV5(header) => header.signature = value,
            BlockHeader::BlockHeaderV6(header) => header.signature = value,
            BlockHeader::BlockHeaderV7(header) => header.signature = value,
            BlockHeader::BlockHeaderV8(header) => header.signature = value,
        }
    }
}

impl ShardChunkHeader {
    pub fn get_mut(&mut self) -> &mut ShardChunkHeaderV3 {
        match self {
            ShardChunkHeader::V1(_) | ShardChunkHeader::V2(_) => {
                unreachable!("old header should not appear in tests")
            }
            ShardChunkHeader::V3(chunk) => chunk,
        }
    }
}

impl BlockBody {
    fn mut_chunks(&mut self) -> &mut Vec<ShardChunkHeader> {
        match self {
            BlockBody::V1(body) => &mut body.chunks,
            BlockBody::V2(body) => &mut body.chunks,
            BlockBody::V3(body) => &mut body.chunks,
        }
    }

    fn set_chunks(&mut self, chunks: Vec<ShardChunkHeader>) {
        match self {
            BlockBody::V1(body) => body.chunks = chunks,
            BlockBody::V2(body) => body.chunks = chunks,
            BlockBody::V3(body) => body.chunks = chunks,
        }
    }

    fn set_vrf_value(&mut self, vrf_value: Value) {
        match self {
            BlockBody::V1(body) => body.vrf_value = vrf_value,
            BlockBody::V2(body) => body.vrf_value = vrf_value,
            BlockBody::V3(body) => body.vrf_value = vrf_value,
        }
    }

    fn set_challenges(&mut self, challenges: Vec<Challenge>) {
        #[allow(deprecated)]
        match self {
            BlockBody::V1(body) => body.challenges = challenges,
            BlockBody::V2(body) => body.challenges = challenges,
            BlockBody::V3(_) => unreachable!("spice body has no challenges"),
        }
    }

    fn set_chunk_endorsements(&mut self, chunk_endorsements: Vec<ChunkEndorsementSignatures>) {
        match self {
            BlockBody::V1(_) => unreachable!("old body should not appear in tests"),
            BlockBody::V2(body) => body.chunk_endorsements = chunk_endorsements,
            // We treat it as a noop since chunk endorsements aren't part of the block anymore but
            // some tests still use it.
            BlockBody::V3(_) => {}
        }
    }
}

/// Builder class for blocks to make testing easier.
/// # Examples
///
/// // TODO(mm-near): change it to doc-tested code once we have easy way to create a genesis block.
/// let signer = EmptyValidatorSigner::default().into();
/// let test_block = test_utils::TestBlockBuilder::new(prev, signer).height(33).build();
#[cfg(feature = "clock")]
pub struct TestBlockBuilder {
    clock: near_time::Clock,
    prev_header: BlockHeader,
    signer: Arc<ValidatorSigner>,
    height: u64,
    epoch_id: EpochId,
    next_epoch_id: EpochId,
    next_bp_hash: CryptoHash,
    approvals: Vec<Option<Box<near_crypto::Signature>>>,
    max_gas_price: Balance,
    minted_amount: Balance,
    block_merkle_root: CryptoHash,
    chunks: Vec<ShardChunkHeader>,
    chunk_endorsements: Vec<ChunkEndorsementSignatures>,
    epoch_sync_data_hash: Option<CryptoHash>,
    timestamp_nanos: Option<u64>,
    /// Decides whether a spice block is created; defaults to `PROTOCOL_VERSION`.
    protocol_version: ProtocolVersion,
    // TODO(spice): Once spice is released remove Option.
    /// Overrides the empty default; only used for a spice block.
    spice_core_statements: Option<crate::block_body::SpiceCoreStatements>,
    newly_certified_block_execution_results: Vec<crate::types::BlockExecutionResults>,
    prev_last_certified_block_epoch_id: Option<EpochId>,
    spice_chunk_endorsement_stats: Vec<SpiceChunkEndorsementStats>,
}

#[cfg(feature = "clock")]
impl TestBlockBuilder {
    fn new(
        clock: near_time::Clock,
        signer: Arc<ValidatorSigner>,
        prev_header: BlockHeader,
        prev_chunks: Vec<ShardChunkHeader>,
    ) -> Self {
        let mut tree = crate::merkle::PartialMerkleTree::default();
        tree.insert(*prev_header.hash());
        let next_epoch_id = if prev_header.is_genesis() {
            EpochId(*prev_header.hash())
        } else {
            *prev_header.next_epoch_id()
        };
        let chunks_len = prev_chunks.len();
        Self {
            clock,
            signer,
            height: prev_header.height() + 1,
            epoch_id: *prev_header.epoch_id(),
            next_epoch_id,
            next_bp_hash: *prev_header.next_bp_hash(),
            approvals: vec![],
            max_gas_price: Balance::ZERO,
            minted_amount: Balance::ZERO,
            block_merkle_root: tree.root(),
            chunks: prev_chunks,
            chunk_endorsements: vec![vec![]; chunks_len],
            epoch_sync_data_hash: None,
            timestamp_nanos: None,
            protocol_version: PROTOCOL_VERSION,
            spice_core_statements: None,
            newly_certified_block_execution_results: vec![],
            prev_last_certified_block_epoch_id: None,
            spice_chunk_endorsement_stats: Vec::new(),
            prev_header,
        }
    }

    pub fn from_prev_block_view(
        clock: near_time::Clock,
        prev_block_view: &crate::views::BlockView,
        signer: Arc<ValidatorSigner>,
    ) -> Self {
        Self::new(
            clock,
            signer,
            prev_block_view.header.clone().into(),
            prev_block_view.chunks.iter().cloned().map(Into::into).collect(),
        )
    }

    pub fn from_prev_block(
        clock: near_time::Clock,
        prev_block: &Block,
        signer: Arc<ValidatorSigner>,
    ) -> Self {
        Self::new(
            clock,
            signer,
            prev_block.header().clone(),
            prev_block.chunks().iter_raw().cloned().collect(),
        )
    }

    pub fn height(mut self, height: u64) -> Self {
        self.height = height;
        self
    }
    pub fn epoch_id(mut self, epoch_id: EpochId) -> Self {
        self.epoch_id = epoch_id;
        self
    }
    pub fn next_epoch_id(mut self, next_epoch_id: EpochId) -> Self {
        self.next_epoch_id = next_epoch_id;
        self
    }
    pub fn next_bp_hash(mut self, next_bp_hash: CryptoHash) -> Self {
        self.next_bp_hash = next_bp_hash;
        self
    }
    pub fn approvals(mut self, approvals: Vec<Option<Box<near_crypto::Signature>>>) -> Self {
        self.approvals = approvals;
        self
    }

    pub fn max_gas_price(mut self, max_gas_price: Balance) -> Self {
        self.max_gas_price = max_gas_price;
        self
    }

    /// Updates the merkle tree by adding the previous hash, and updates the new block's merkle_root.
    pub fn block_merkle_tree(
        mut self,
        block_merkle_tree: &mut crate::merkle::PartialMerkleTree,
    ) -> Self {
        block_merkle_tree.insert(*self.prev_header.hash());
        self.block_merkle_root = block_merkle_tree.root();
        self
    }

    pub fn block_merkle_root(mut self, block_merkle_root: CryptoHash) -> Self {
        self.block_merkle_root = block_merkle_root;
        self
    }

    /// Sets the `epoch_sync_data_hash`, which must be `Some` for epoch-start blocks.
    /// Compute it with `EpochManagerAdapter::compute_epoch_sync_data_hash(prev_hash)`.
    pub fn epoch_sync_data_hash(mut self, epoch_sync_data_hash: Option<CryptoHash>) -> Self {
        self.epoch_sync_data_hash = epoch_sync_data_hash;
        self
    }

    pub fn minted_amount(mut self, minted_amount: Balance) -> Self {
        self.minted_amount = minted_amount;
        self
    }

    pub fn chunks(mut self, chunks: impl IntoIterator<Item = ShardChunkHeader>) -> Self {
        self.chunks = chunks.into_iter().collect();
        self
    }

    pub fn spice_core_statements(
        mut self,
        spice_core_statements: Vec<crate::block_body::SpiceCoreStatement>,
    ) -> Self {
        self.spice_core_statements =
            Some(crate::block_body::SpiceCoreStatements::new(spice_core_statements));
        self
    }

    pub fn protocol_version(mut self, protocol_version: ProtocolVersion) -> Self {
        self.protocol_version = protocol_version;
        self
    }

    pub fn newly_certified_block_execution_results(
        mut self,
        results: Vec<crate::types::BlockExecutionResults>,
    ) -> Self {
        self.newly_certified_block_execution_results = results;
        self
    }

    pub fn prev_last_certified_block_epoch_id(mut self, epoch_id: EpochId) -> Self {
        self.prev_last_certified_block_epoch_id = Some(epoch_id);
        self
    }

    pub fn spice_chunk_endorsement_stats(mut self, stats: Vec<SpiceChunkEndorsementStats>) -> Self {
        self.spice_chunk_endorsement_stats = stats;
        self
    }

    pub fn chunk_endorsements(
        mut self,
        chunk_endorsements: Vec<ChunkEndorsementSignatures>,
    ) -> Self {
        self.chunk_endorsements = chunk_endorsements;
        self
    }

    /// Override the produced block's timestamp and resign the header.
    pub fn timestamp_nanos(mut self, timestamp_nanos: u64) -> Self {
        self.timestamp_nanos = Some(timestamp_nanos);
        self
    }

    pub fn build(self) -> Arc<Block> {
        Arc::new(self.build_owned())
    }

    pub fn build_owned(self) -> Block {
        tracing::debug!(target: "test", height=self.height, ?self.epoch_id, "produce block");
        let spice_info = if ProtocolFeature::Spice.enabled(self.protocol_version) {
            Some(crate::block::SpiceNewBlockProductionInfo {
                core_statements: self
                    .spice_core_statements
                    .unwrap_or_else(|| crate::block_body::SpiceCoreStatements::new(vec![])),
                newly_certified_block_execution_results: self
                    .newly_certified_block_execution_results,
                prev_last_certified_block_epoch_id: self
                    .prev_last_certified_block_epoch_id
                    .unwrap_or_else(|| *self.prev_header.epoch_id()),
                spice_chunk_endorsement_stats: self.spice_chunk_endorsement_stats,
            })
        } else {
            assert!(
                self.spice_core_statements.is_none()
                    && self.newly_certified_block_execution_results.is_empty()
                    && self.prev_last_certified_block_epoch_id.is_none()
                    && self.spice_chunk_endorsement_stats.is_empty(),
                "spice fields set on a block pinned to pre-spice protocol version {}",
                self.protocol_version,
            );
            None
        };
        let mut block = Block::produce(
            self.protocol_version,
            self.protocol_version,
            &self.prev_header,
            self.height,
            self.prev_header.block_ordinal() + 1,
            self.chunks,
            self.chunk_endorsements,
            self.epoch_id,
            self.next_epoch_id,
            self.epoch_sync_data_hash,
            self.approvals,
            num_rational::Ratio::new(0, 1),
            Balance::ZERO,
            self.max_gas_price,
            Some(self.minted_amount),
            self.signer.as_ref(),
            self.next_bp_hash,
            self.block_merkle_root,
            self.clock,
            None,
            None,
            None,
            spice_info,
        );
        if let Some(ts) = self.timestamp_nanos {
            block.mut_header().set_timestamp(ts);
            block.mut_header().resign(self.signer.as_ref());
        }
        block
    }
}

impl Block {
    pub fn mut_header(&mut self) -> &mut BlockHeader {
        match self {
            Block::BlockV1(block) => &mut block.header,
            Block::BlockV2(block) => &mut block.header,
            Block::BlockV3(block) => &mut block.header,
            Block::BlockV4(block) => &mut block.header,
        }
    }

    pub fn mut_chunks(&mut self) -> &mut Vec<ShardChunkHeader> {
        match self {
            Block::BlockV1(_) => unreachable!(),
            Block::BlockV2(block) => &mut block.chunks,
            Block::BlockV3(block) => &mut block.body.chunks,
            Block::BlockV4(block) => block.body.mut_chunks(),
        }
    }

    pub fn set_chunks(&mut self, chunks: Vec<ShardChunkHeader>) {
        match self {
            Block::BlockV1(block) => {
                let legacy_chunks = chunks
                    .into_iter()
                    .map(|chunk| match chunk {
                        ShardChunkHeader::V1(header) => header,
                        ShardChunkHeader::V2(_) => {
                            panic!("Attempted to set V1 block chunks with V2")
                        }
                        ShardChunkHeader::V3(_) => {
                            panic!("Attempted to set V1 block chunks with V3")
                        }
                    })
                    .collect();
                block.chunks = legacy_chunks;
            }
            Block::BlockV2(block) => {
                block.chunks = chunks;
            }
            Block::BlockV3(block) => {
                block.body.chunks = chunks;
            }
            Block::BlockV4(block) => {
                block.body.set_chunks(chunks);
            }
        }
    }

    pub fn set_vrf_value(&mut self, vrf_value: Value) {
        match self {
            Block::BlockV1(_) => unreachable!(),
            Block::BlockV2(body) => {
                body.vrf_value = vrf_value;
            }
            Block::BlockV3(body) => {
                body.body.vrf_value = vrf_value;
            }
            Block::BlockV4(body) => {
                body.body.set_vrf_value(vrf_value);
            }
        };
    }

    pub fn set_challenges(&mut self, challenges: Vec<Challenge>) {
        #[allow(deprecated)]
        match self {
            Block::BlockV1(block) => block.challenges = challenges,
            Block::BlockV2(block) => block.challenges = challenges,
            Block::BlockV3(block) => block.body.challenges = challenges,
            Block::BlockV4(block) => block.body.set_challenges(challenges),
        }
    }

    pub fn set_chunk_endorsements(&mut self, chunk_endorsements: Vec<ChunkEndorsementSignatures>) {
        match self {
            Block::BlockV1(_) | Block::BlockV2(_) | Block::BlockV3(_) => (),
            Block::BlockV4(body) => {
                body.body.set_chunk_endorsements(chunk_endorsements);
            }
        };
    }

    pub fn recompute_fields_derived_from_chunks(&mut self) {
        let chunks = self.chunks();
        let headers_root = chunks.compute_chunk_headers_root().0;
        let tx_root = chunks.compute_chunk_tx_root();
        let prev_outgoing_receipts_root = chunks.compute_chunk_prev_outgoing_receipts_root();
        let prev_state_root = if ProtocolFeature::Spice.enabled(PROTOCOL_VERSION) {
            CryptoHash::default()
        } else {
            chunks.compute_state_root()
        };
        let chunk_mask = chunks
            .iter_raw()
            .map(|chunk| chunk.height_included() == self.header().height())
            .collect_vec();
        let prev_outcome_root = chunks.compute_outcome_root();
        let body_hash = self.compute_block_body_hash().unwrap();

        self.mut_header().set_chunk_headers_root(headers_root);
        self.mut_header().set_chunk_tx_root(tx_root);
        self.mut_header().set_prev_chunk_outgoing_receipts_root(prev_outgoing_receipts_root);
        self.mut_header().set_prev_state_root(prev_state_root);
        self.mut_header().set_chunk_mask(chunk_mask);
        self.mut_header().set_prev_outcome_root(prev_outcome_root);
        self.mut_header().set_block_body_hash(body_hash);
    }
}

pub struct MockEpochInfoProvider {
    pub shard_layout: ShardLayout,
    pub validators: HashMap<AccountId, Balance>,
}

impl Default for MockEpochInfoProvider {
    fn default() -> Self {
        MockEpochInfoProvider {
            shard_layout: ShardLayout::single_shard(),
            validators: HashMap::new(),
        }
    }
}

impl MockEpochInfoProvider {
    pub fn new(shard_layout: ShardLayout) -> Self {
        MockEpochInfoProvider { shard_layout, validators: HashMap::new() }
    }
}

impl EpochInfoProvider for MockEpochInfoProvider {
    fn validator_stake(
        &self,
        _epoch_id: &EpochId,
        account_id: &AccountId,
    ) -> Result<Option<Balance>, EpochError> {
        Ok(self.validators.get(account_id).cloned())
    }

    fn validator_total_stake(&self, _epoch_id: &EpochId) -> Result<Balance, EpochError> {
        Ok(self
            .validators
            .values()
            .fold(Balance::ZERO, |sum, item| sum.checked_add(*item).unwrap()))
    }

    fn minimum_stake(&self, _prev_block_hash: &CryptoHash) -> Result<Balance, EpochError> {
        Ok(Balance::ZERO)
    }

    fn chain_id(&self) -> String {
        "localnet".into()
    }

    fn shard_layout(&self, _epoch_id: &EpochId) -> Result<ShardLayout, EpochError> {
        Ok(self.shard_layout.clone())
    }
}

/// Encode array of `u64` to be passed as a smart contract argument.
pub fn encode(xs: &[u64]) -> Vec<u8> {
    xs.iter().flat_map(|it| it.to_le_bytes()).collect()
}

// Helper function that creates a new signer for a given account, that uses the account name as seed.
// Should be used only in tests.
#[cfg(feature = "rand")]
pub fn create_test_signer(account_name: &str) -> ValidatorSigner {
    crate::validator_signer::InMemoryValidatorSigner::from_seed(
        account_name.parse().unwrap(),
        near_crypto::KeyType::ED25519,
        account_name,
    )
}

pub fn pre_spice_protocol_version() -> ProtocolVersion {
    ProtocolFeature::Spice.protocol_version() - 1
}

/// Build a minimal `ShardChunkHeaderV3` for use in tests that only need
/// an object with a valid signature, `prev_block_hash`, and `shard_id`
/// (everything else is zeroed).
pub fn test_chunk_header(
    prev_block_hash: CryptoHash,
    signer: &ValidatorSigner,
) -> ShardChunkHeader {
    ShardChunkHeader::V3(ShardChunkHeaderV3::new(
        prev_block_hash,
        CryptoHash::default(),
        CryptoHash::default(),
        CryptoHash::default(),
        0,
        1,
        ShardId::new(0),
        Gas::ZERO,
        Gas::ZERO,
        Balance::ZERO,
        CryptoHash::default(),
        CryptoHash::default(),
        vec![],
        CongestionInfo::default(),
        BandwidthRequests::empty(),
        None,
        signer,
    ))
}

/// Helper function that creates a new signer for a given account, that uses the account name as seed.
///
/// This also works for predefined implicit accounts, where the signer will use the implicit key.
///
/// Should be used only in tests.
#[cfg(feature = "rand")]
pub fn create_user_test_signer(
    account_name: &near_primitives_core::account::id::AccountIdRef,
) -> near_crypto::Signer {
    let account_id = account_name.to_owned();
    if account_id == near_implicit_test_account() {
        near_crypto::InMemorySigner::from_secret_key(
            account_id,
            near_implicit_test_account_secret(),
        )
        .into()
    } else {
        near_crypto::InMemorySigner::from_seed(
            account_id,
            near_crypto::KeyType::ED25519,
            account_name.as_str(),
        )
    }
}

/// A fixed NEAR-implicit account for which tests can know the private key.
pub fn near_implicit_test_account() -> AccountId {
    "061b1dd17603213b00e1a1e53ba060ad427cef4887bd34a5e0ef09010af23b0a".parse().unwrap()
}

/// Private key for the fixed NEAR-implicit test account.
pub fn near_implicit_test_account_secret() -> SecretKey {
    "ed25519:5roj6k68kvZu3UEJFyXSfjdKGrodgZUfFLZFpzYXWtESNsLWhYrq3JGi4YpqeVKuw1m9R2TEHjfgWT1fjUqB1DNy".parse().unwrap()
}

/// A fixed ETH-implicit account.
pub fn eth_implicit_test_account() -> AccountId {
    "0x96791e923f8cf697ad9c3290f2c9059f0231b24c".parse().unwrap()
}

impl FinalExecutionOutcomeView {
    #[track_caller]
    /// Check transaction and all transitive receipts for success status.
    pub fn assert_success(&self) {
        assert!(
            matches!(self.status, FinalExecutionStatus::SuccessValue(_)),
            "error: {:?}",
            self.status
        );
        for (i, receipt) in self.receipts_outcome.iter().enumerate() {
            assert!(
                matches!(
                    receipt.outcome.status,
                    ExecutionStatusView::SuccessReceiptId(_) | ExecutionStatusView::SuccessValue(_),
                ),
                "receipt #{i} failed: {receipt:?}",
            );
        }
    }

    /// Calculates how much NEAR was burnt for gas, after refunds.
    pub fn tokens_burnt(&self) -> Balance {
        self.transaction_outcome
            .outcome
            .tokens_burnt
            .checked_add(self.receipts_outcome.iter().fold(Balance::ZERO, |sum, item| {
                sum.checked_add(item.outcome.tokens_burnt).unwrap()
            }))
            .unwrap()
    }
}

/// Decodes `bytes` with the plain decoder and with an unlimited bounded decoder, and checks that
/// both give the same value, or errors of the same kind and message. Returns the plain result.
#[track_caller]
pub fn assert_bounded_decode_matches_plain<T>(bytes: &[u8]) -> io::Result<T>
where
    T: BorshDeserialize + BorshDeserializeBounded + PartialEq + Debug,
{
    let plain = T::try_from_slice(bytes);
    let bounded = T::try_from_slice_bounded(bytes, &mut Budget::from_bytes(usize::MAX));
    match (&plain, &bounded) {
        (Ok(plain), Ok(bounded)) => assert_eq!(plain, bounded, "bytes: {bytes:?}"),
        (Err(plain), Err(bounded)) => {
            assert_eq!(plain.kind(), bounded.kind(), "bytes: {bytes:?}");
            assert_eq!(plain.to_string(), bounded.to_string(), "bytes: {bytes:?}");
        }
        _ => panic!("plain {plain:?} and bounded {bounded:?} differ on bytes {bytes:?}"),
    }
    plain
}

/// Runs `assert_bounded_decode_matches_plain` on every strict prefix of `bytes`.
#[track_caller]
pub fn assert_bounded_decode_matches_plain_on_truncations<T>(bytes: &[u8])
where
    T: BorshDeserialize + BorshDeserializeBounded + PartialEq + Debug,
{
    for len in 0..bytes.len() {
        let _ = assert_bounded_decode_matches_plain::<T>(&bytes[..len]);
    }
}

/// Runs `assert_bounded_decode_matches_plain` on `bytes`, on every strict prefix of it, on it with
/// one extra byte, and on it with each single byte inverted.
#[track_caller]
pub fn assert_bounded_decode_matches_plain_on_corruptions<T>(bytes: &[u8])
where
    T: BorshDeserialize + BorshDeserializeBounded + PartialEq + Debug,
{
    let _ = assert_bounded_decode_matches_plain::<T>(bytes);
    assert_bounded_decode_matches_plain_on_truncations::<T>(bytes);
    let mut extended = bytes.to_vec();
    extended.push(0);
    let _ = assert_bounded_decode_matches_plain::<T>(&extended);
    for (i, byte) in bytes.iter().enumerate() {
        let mut corrupted = bytes.to_vec();
        corrupted[i] = byte ^ 0xFF;
        let _ = assert_bounded_decode_matches_plain::<T>(&corrupted);
    }
}

/// Checks that a bounded decode of `bytes` charges exactly `expected` bytes, the root
/// `size_of::<T>()` included, and that every lower limit fails with `LimitExceeded`.
#[track_caller]
pub fn assert_bounded_charge<T: BorshDeserializeBounded + Debug>(
    bytes: &[u8],
    expected: usize,
) -> T {
    let mut budget = Budget::from_bytes(usize::MAX);
    let value = T::try_from_slice_bounded(bytes, &mut budget).unwrap();
    assert_eq!(budget.used_bytes(), expected);
    for limit in 0..expected {
        let err = T::try_from_slice_bounded(bytes, &mut Budget::from_bytes(limit)).unwrap_err();
        assert!(LimitExceeded::from_io_error(&err).is_some(), "limit {limit}: {err}");
    }
    value
}
