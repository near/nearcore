use bytesize::ByteSize;

/// The largest contract code a node accepts. >= `vm::LimitConfig::max_contract_size`.
pub(crate) const MAX_CONTRACT_SIZE: u64 = ByteSize::mib(4).0;
