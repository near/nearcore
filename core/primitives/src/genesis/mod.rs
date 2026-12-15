use borsh::{BorshDeserialize, BorshDeserializeBounded, BorshSerialize};
use near_primitives_core::hash::CryptoHash;
use near_schema_checker_lib::ProtocolSchema;

mod block;
#[cfg(feature = "solomon")]
mod chunk;

pub use block::{genesis_block, pinet_genesis_block, prod_genesis_block};
#[cfg(feature = "solomon")]
pub use chunk::{genesis_chunks, pinet_genesis_chunks, prod_genesis_chunks};

#[derive(
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
    Clone,
    Debug,
    Eq,
    PartialEq,
    Default,
    ProtocolSchema,
)]
pub struct GenesisId {
    /// Chain Id
    pub chain_id: String,
    /// Hash of genesis block
    pub hash: CryptoHash,
}
