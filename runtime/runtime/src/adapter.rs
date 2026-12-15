use crate::near_primitives::shard_layout::ShardUId;
use near_crypto::{PublicKeyHandle, PublicKeyOrHandle};
use near_primitives::account::{AccessKey, Account};
use near_primitives::action::GlobalContractIdentifier;
use near_primitives::hash::CryptoHash;
use near_primitives::types::{
    AccountId, BlockHeight, EpochHeight, EpochId, EpochInfoProvider, MerkleHash, Nonce,
};
use near_primitives::version::ProtocolVersion;
use near_primitives::views::{StateInitView, ViewStateResult};
use near_vm_runner::ContractCode;
use std::num::NonZeroU32;

/// Adapter for querying runtime.
pub trait ViewRuntimeAdapter {
    fn view_account(
        &self,
        shard_uid: &ShardUId,
        state_root: MerkleHash,
        account_id: &AccountId,
    ) -> Result<Account, crate::state_viewer::errors::ViewAccountError>;

    fn view_contract_code(
        &self,
        shard_uid: &ShardUId,
        state_root: MerkleHash,
        account_id: &AccountId,
        current_protocol_version: ProtocolVersion,
    ) -> Result<ContractCode, crate::state_viewer::errors::ViewContractCodeError>;

    fn call_function(
        &self,
        shard_uid: &ShardUId,
        state_root: MerkleHash,
        height: BlockHeight,
        block_timestamp: u64,
        last_block_hash: &CryptoHash,
        epoch_height: EpochHeight,
        epoch_id: &EpochId,
        contract_id: &AccountId,
        method_name: &str,
        args: &[u8],
        state_init: Option<&StateInitView>,
        logs: &mut Vec<String>,
        epoch_info_provider: &dyn EpochInfoProvider,
        current_protocol_version: ProtocolVersion,
    ) -> Result<Vec<u8>, crate::state_viewer::errors::CallFunctionError>;

    fn view_access_key(
        &self,
        shard_uid: &ShardUId,
        state_root: MerkleHash,
        account_id: &AccountId,
        public_key: &PublicKeyOrHandle,
    ) -> Result<AccessKey, crate::state_viewer::errors::ViewAccessKeyError>;

    fn view_access_keys(
        &self,
        shard_uid: &ShardUId,
        state_root: MerkleHash,
        account_id: &AccountId,
        after: Option<&PublicKeyHandle>,
        limit: Option<NonZeroU32>,
    ) -> Result<
        (Vec<(PublicKeyHandle, AccessKey)>, Option<PublicKeyHandle>),
        crate::state_viewer::errors::ViewAccessKeyError,
    >;

    fn view_gas_key_nonces(
        &self,
        shard_uid: &ShardUId,
        state_root: MerkleHash,
        account_id: &AccountId,
        public_key: &PublicKeyOrHandle,
    ) -> Result<Vec<Nonce>, crate::state_viewer::errors::ViewGasKeyNoncesError>;

    fn view_state(
        &self,
        shard_uid: &ShardUId,
        state_root: MerkleHash,
        account_id: &AccountId,
        prefix: &[u8],
        after_key: Option<&[u8]>,
        limit: Option<NonZeroU32>,
        include_proof: bool,
    ) -> Result<ViewStateResult, crate::state_viewer::errors::ViewStateError>;

    fn view_global_contract_code(
        &self,
        shard_uid: &ShardUId,
        state_root: MerkleHash,
        identifier: GlobalContractIdentifier,
    ) -> Result<ContractCode, crate::state_viewer::errors::ViewContractCodeError>;
}
