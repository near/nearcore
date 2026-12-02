use crate::state::{PARTIAL_STATE_HEADER_LEN, PartialState, TrieValue};
use crate::state_sync::STATE_PART_MEMORY_LIMIT;
use borsh::{BorshDeserialize, BorshSerialize};
use bytesize::MIB;
use near_schema_checker_lib::ProtocolSchema;
use std::collections::HashMap;

/// Upper bound for a decompressed part size.
///
/// Historically, state parts were sent uncompressed and were therefore bounded by
/// `NETWORK_MESSAGE_MAX_SIZE_BYTES` (512 MB), which makes this limit valid.
///
/// `crate::state_sync::STATE_PART_MEMORY_LIMIT` did not work in rare cases, because
/// `find_state_part_boundary()` is only approximate due to limited granularity (it must pick a range of
/// nodes). Therefore, the real limit is `crate::state_sync::STATE_PART_MEMORY_LIMIT` plus the maximum trie
/// node size.
// TODO(#14340): Try to lower the upper bound, e.g. determine the maximum trie node size.
const PART_SIZE_LIMIT: u64 = 512 * MIB;

/// Lower bound for the `memory_usage` a single part entry contributes.
///
/// `memory_usage_direct` charges `TRIE_COSTS.node_cost` per node and
/// `memory_usage_value` charges it again per value, so entries of both kinds cost
/// at least this much. near-store owns `TRIE_COSTS` and tests the two agree.
pub const MIN_MEMORY_USAGE_PER_PART_ENTRY: u64 = 50;

/// Upper bound for the number of trie values in a decompressed part.
///
/// `PART_SIZE_LIMIT` caps bytes only, and an entry can be four bytes on the wire,
/// so it alone allows over a hundred million entries. Parts are cut by trie
/// memory usage instead, so one holds at most `STATE_PART_MEMORY_LIMIT` divided
/// by `MIN_MEMORY_USAGE_PER_PART_ENTRY`. The doubling covers the approximate part
/// boundary and the boundary proof nodes, which sit outside the split.
///
/// Largest part seen on mainnet or testnet on 2026-08-25, over every shard, was
/// 440,488 entries: 1.4x under the undoubled bound, 2.9x under this one.
const PART_ENTRY_LIMIT: u32 =
    (2 * STATE_PART_MEMORY_LIMIT.0 / MIN_MEMORY_USAGE_PER_PART_ENTRY) as u32;

/// Upper bound for the total length of the keys of a key-value part (`StatePart::V2`) after
/// decoding.
///
/// A key repeats up to `u16::MAX` bytes of the previous key for a few bytes of the part, so
/// `PART_SIZE_LIMIT` does not bound the decoded keys: without this limit, `PART_ENTRY_LIMIT`
/// keys of 64 KiB each, 82 GB, fit in a part of less than 1 MB.
///
/// An honest part has at most about 360,000 keys, since each key costs at least 100 of the
/// `STATE_PART_MEMORY_LIMIT` of memory usage (its value and the node that holds it), plus the
/// approximate boundary. A trie key has at most 2,114 bytes: an account id, a storage key of at
/// most `max_length_storage_key` (2,048) and two more bytes. So an honest part decodes to at most
/// about 760 MB of keys. On mainnet in December 2026 the largest of 7,882 parts decodes to 19 MB
/// of keys.
const PART_DECODED_KEYS_LIMIT: u64 = 2 * PART_SIZE_LIMIT;

/// Index of a state part, in the range `0..num_parts`.
pub type StatePartIndex = u64;

/// Identifies a state part.
#[derive(Copy, Clone, Debug)]
pub struct StatePartId {
    pub index: StatePartIndex,
    pub total: u64,
}

impl StatePartId {
    pub fn new(part_idx: StatePartIndex, num_parts: u64) -> StatePartId {
        assert!(part_idx < num_parts);
        StatePartId { index: part_idx, total: num_parts }
    }
}

/// Serialized version of `PartialState`.
#[derive(Debug, Clone, PartialEq, Eq, BorshSerialize, BorshDeserialize, ProtocolSchema)]
pub struct StatePartV0(pub(crate) Vec<u8>);

/// Similar to `StatePartV0`, but uses zstd compression.
#[derive(Debug, Clone, PartialEq, Eq, BorshSerialize, BorshDeserialize, ProtocolSchema)]
pub struct StatePartV1 {
    bytes_compressed: Vec<u8>,
}

/// zstd-compressed borsh-serialized `StatePartKeyValues`.
#[derive(Debug, Clone, PartialEq, Eq, BorshSerialize, BorshDeserialize, ProtocolSchema)]
pub struct StatePartV2 {
    bytes_compressed: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, BorshSerialize, BorshDeserialize, ProtocolSchema)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum StatePart {
    /// Borsh-serialized trie nodes
    V0(StatePartV0) = 0,
    /// zstd-compressed borsh-serialized trie nodes
    V1(StatePartV1) = 1,
    /// zstd-compressed key-value pairs and the trie nodes on the part boundaries.
    /// The receiver rebuilds the other trie nodes from the key-value pairs.
    V2(StatePartV2) = 2,
}

/// What a state part holds after decompression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StatePartContents {
    /// All trie nodes and values of the part (`StatePart::V0` and `StatePart::V1`).
    TrieNodes(PartialState),
    /// Key-value pairs and boundary trie nodes (`StatePart::V2`).
    KeyValues(StatePartKeyValues),
}

/// One key of a `StatePartKeyValues`.
#[derive(Debug, Clone, PartialEq, Eq, BorshSerialize, BorshDeserialize, ProtocolSchema)]
pub struct StatePartKeyEntry {
    /// Number of leading bytes this key shares with the previous key.
    pub shared_prefix_len: u16,
    /// The bytes of the key after the shared prefix.
    pub suffix: Vec<u8>,
    /// Index of the key's value in `StatePartKeyValues::values`.
    pub value_index: u32,
}

/// Contents of a `StatePart::V2`: the key-value pairs of a state part and the trie nodes the
/// receiver needs to prove them against the state root.
///
/// A part today is mostly intermediate trie nodes, and half of its bytes are child hashes that
/// do not compress. The receiver rebuilds these nodes from the key-value pairs, the same way the
/// part creator does from flat storage.
#[derive(Clone, PartialEq, Eq, BorshSerialize, ProtocolSchema)]
pub struct StatePartKeyValues {
    /// Trie nodes read while finding the part boundaries: the nodes on the paths from the root
    /// to both boundaries and the left siblings of these nodes. The receiver needs them to
    /// compute the boundaries and to connect the rebuilt nodes to the state root.
    pub boundary_nodes: Vec<TrieValue>,
    /// Keys of the part in increasing order.
    pub keys: Vec<StatePartKeyEntry>,
    /// Distinct values of the part. Many keys can have the same value, for example accounts that
    /// use the same contract code, and the value is stored once.
    pub values: Vec<TrieValue>,
}

impl std::fmt::Debug for StatePartKeyValues {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatePartKeyValues")
            .field("boundary_nodes", &self.boundary_nodes.len())
            .field("keys", &self.keys.len())
            .field("values", &self.values.len())
            .finish()
    }
}

impl StatePartKeyValues {
    /// Encodes the key-value pairs of a part. `items` must be in increasing key order.
    pub fn new(boundary_nodes: Vec<TrieValue>, items: Vec<(Vec<u8>, TrieValue)>) -> Self {
        let mut keys = Vec::with_capacity(items.len());
        let mut values = Vec::new();
        let mut value_indices: HashMap<TrieValue, u32> = HashMap::new();
        let mut previous_key: &[u8] = &[];
        for (key, value) in &items {
            debug_assert!(keys.is_empty() || key.as_slice() > previous_key, "keys must increase");
            let shared_prefix_len = previous_key
                .iter()
                .zip(key.iter())
                .take(usize::from(u16::MAX))
                .take_while(|(a, b)| a == b)
                .count();
            let value_index = *value_indices.entry(value.clone()).or_insert_with(|| {
                let index = u32::try_from(values.len()).expect("part values fit in u32");
                values.push(value.clone());
                index
            });
            keys.push(StatePartKeyEntry {
                shared_prefix_len: u16::try_from(shared_prefix_len).expect("capped at u16::MAX"),
                suffix: key[shared_prefix_len..].to_vec(),
                value_index,
            });
            previous_key = key;
        }
        Self { boundary_nodes, keys, values }
    }

    /// Decodes the keys. Returns the boundary nodes and the key-value pairs in increasing key
    /// order, or an error if the keys do not increase or point to a value that is not there.
    pub fn into_items(self) -> borsh::io::Result<(Vec<TrieValue>, Vec<(Vec<u8>, TrieValue)>)> {
        let (boundary_nodes, keys, values) = self.into_parts()?;
        let items =
            keys.into_iter().map(|(key, value_index)| (key, values[value_index].clone())).collect();
        Ok((boundary_nodes, items))
    }

    /// Decodes the keys. Returns the boundary nodes, the keys in increasing order with the index
    /// of each key's value in the values, and the values. Returns an error if the keys do not
    /// increase, point to a value that is not there, or are longer than
    /// `PART_DECODED_KEYS_LIMIT` bytes in total.
    pub fn into_parts(
        self,
    ) -> borsh::io::Result<(Vec<TrieValue>, Vec<(Vec<u8>, usize)>, Vec<TrieValue>)> {
        self.into_parts_with_limit(PART_DECODED_KEYS_LIMIT)
    }

    fn into_parts_with_limit(
        self,
        decoded_keys_limit: u64,
    ) -> borsh::io::Result<(Vec<TrieValue>, Vec<(Vec<u8>, usize)>, Vec<TrieValue>)> {
        let Self { boundary_nodes, keys: key_entries, values } = self;
        let invalid = |msg: &str| borsh::io::Error::new(borsh::io::ErrorKind::InvalidData, msg);
        let mut keys: Vec<(Vec<u8>, usize)> = Vec::with_capacity(key_entries.len());
        let mut decoded_keys_len: u64 = 0;
        for StatePartKeyEntry { shared_prefix_len, suffix, value_index } in key_entries {
            let previous_key = keys.last().map_or(&[][..], |(key, _)| key.as_slice());
            let prefix = previous_key
                .get(..usize::from(shared_prefix_len))
                .ok_or_else(|| invalid("state part key prefix is longer than the previous key"))?;
            let key_len = prefix.len().saturating_add(suffix.len());
            decoded_keys_len = decoded_keys_len.saturating_add(key_len as u64);
            if decoded_keys_len > decoded_keys_limit {
                return Err(invalid("state part keys exceed the decoded size limit"));
            }
            let mut key = Vec::with_capacity(key_len);
            key.extend_from_slice(prefix);
            key.extend_from_slice(&suffix);
            if !keys.is_empty() && key.as_slice() <= previous_key {
                return Err(invalid("state part keys are not in increasing order"));
            }
            let value_index = usize::try_from(value_index)
                .ok()
                .filter(|&index| index < values.len())
                .ok_or_else(|| invalid("state part value index out of range"))?;
            keys.push((key, value_index));
        }
        Ok((boundary_nodes, keys, values))
    }
}

impl BorshDeserialize for StatePartKeyValues {
    /// Rejects a vector longer than `PART_ENTRY_LIMIT` before reading its entries, since each
    /// entry costs a heap allocation.
    fn deserialize_reader<R: borsh::io::Read>(reader: &mut R) -> borsh::io::Result<Self> {
        Ok(Self {
            boundary_nodes: deserialize_vec_with_entry_limit(reader)?,
            keys: deserialize_vec_with_entry_limit(reader)?,
            values: deserialize_vec_with_entry_limit(reader)?,
        })
    }
}

fn deserialize_vec_with_entry_limit<T: BorshDeserialize, R: borsh::io::Read>(
    reader: &mut R,
) -> borsh::io::Result<Vec<T>> {
    let len = u32::deserialize_reader(reader)?;
    if len > PART_ENTRY_LIMIT {
        return Err(borsh::io::Error::new(
            borsh::io::ErrorKind::InvalidData,
            "state part entry limit exceeded",
        ));
    }
    let len = usize::try_from(len).expect("u32 fits in usize");
    let mut entries = Vec::with_capacity(len.min(1024));
    for _ in 0..len {
        entries.push(T::deserialize_reader(reader)?);
    }
    Ok(entries)
}

/// Decompresses at most `PART_SIZE_LIMIT` bytes. `initial` is a prefix of the stream that the
/// caller already read from `decoder`.
fn decompress_with_limit(
    decoder: &mut impl std::io::Read,
    initial: Vec<u8>,
) -> borsh::io::Result<Vec<u8>> {
    // Read one byte above the limit to detect that the stream is too long.
    let budget = (PART_SIZE_LIMIT + 1).saturating_sub(initial.len() as u64);
    let mut decoded = initial;
    std::io::Read::read_to_end(&mut std::io::Read::take(decoder, budget), &mut decoded)?;
    if decoded.len() > PART_SIZE_LIMIT as usize {
        return Err(borsh::io::Error::new(
            borsh::io::ErrorKind::InvalidData,
            "decompression limit exceeded",
        ));
    }
    Ok(decoded)
}

impl StatePartV0 {
    fn to_partial_state(&self) -> borsh::io::Result<PartialState> {
        PartialState::try_from_slice_with_entry_limit(&self.0, PART_ENTRY_LIMIT)
    }
}

impl StatePartV1 {
    fn from_partial_state(partial_state: PartialState, compression_lvl: i32) -> Self {
        let bytes =
            borsh::to_vec(&partial_state).expect("serializing partial state should not fail");
        let bytes_compressed = zstd::encode_all(bytes.as_slice(), compression_lvl)
            .expect("state part compression should not fail");
        Self { bytes_compressed }
    }

    fn to_partial_state(&self) -> borsh::io::Result<PartialState> {
        let mut decoder = zstd::stream::read::Decoder::new(self.bytes_compressed.as_slice())?;

        // Reject an oversized entry count before the rest of the stream is
        // decompressed into memory.
        let mut header = [0u8; PARTIAL_STATE_HEADER_LEN];
        std::io::Read::read_exact(&mut decoder, &mut header)?;
        PartialState::check_entry_limit(&header, PART_ENTRY_LIMIT)?;

        let decoded = decompress_with_limit(&mut decoder, header.to_vec())?;
        PartialState::try_from_slice(&decoded)
    }
}

impl StatePartV2 {
    fn from_key_values(key_values: &StatePartKeyValues, compression_lvl: i32) -> Self {
        let bytes = borsh::to_vec(key_values).expect("serializing key values should not fail");
        let bytes_compressed = zstd::encode_all(bytes.as_slice(), compression_lvl)
            .expect("state part compression should not fail");
        Self { bytes_compressed }
    }

    fn to_key_values(&self) -> borsh::io::Result<StatePartKeyValues> {
        let mut decoder = zstd::stream::read::Decoder::new(self.bytes_compressed.as_slice())?;
        let decoded = decompress_with_limit(&mut decoder, Vec::new())?;
        StatePartKeyValues::try_from_slice(&decoded)
    }
}

impl StatePart {
    pub fn from_partial_state(partial_state: PartialState, compression_lvl: i32) -> Self {
        Self::V1(StatePartV1::from_partial_state(partial_state, compression_lvl))
    }

    pub fn from_key_values(key_values: &StatePartKeyValues, compression_lvl: i32) -> Self {
        Self::V2(StatePartV2::from_key_values(key_values, compression_lvl))
    }

    /// Decompresses and deserializes the part. Does not validate it against a state root: for
    /// that see `near_store::Trie::validate_state_part` and
    /// `near_store::Trie::state_part_to_partial_state`.
    pub fn to_contents(&self) -> borsh::io::Result<StatePartContents> {
        match self {
            Self::V0(part) => part.to_partial_state().map(StatePartContents::TrieNodes),
            Self::V1(part) => part.to_partial_state().map(StatePartContents::TrieNodes),
            Self::V2(part) => part.to_key_values().map(StatePartContents::KeyValues),
        }
    }

    /// Construct state part from bytes that are supposed to be result of `to_bytes()`.
    /// That's used to construct state part loaded from disk or network.
    /// Note that this does not validate the data, the validation logic happens in `validate_state_part()`.
    pub fn from_bytes(bytes: Vec<u8>) -> borsh::io::Result<Self> {
        BorshDeserialize::try_from_slice(&bytes)
    }

    pub fn to_bytes(&self) -> Vec<u8> {
        borsh::to_vec(self).expect("serializing StatePart should not fail")
    }

    pub fn payload_length(&self) -> usize {
        match self {
            StatePart::V0(part) => part.0.len(),
            StatePart::V1(part) => part.bytes_compressed.len(),
            StatePart::V2(part) => part.bytes_compressed.len(),
        }
    }
}

#[cfg(test)]
mod tests {
    use crate::state::{PartialState, TrieValue};
    use crate::state_part::{
        PART_DECODED_KEYS_LIMIT, PART_ENTRY_LIMIT, PART_SIZE_LIMIT, StatePart, StatePartContents,
        StatePartKeyEntry, StatePartKeyValues, StatePartV0,
    };
    use itertools::Itertools;
    use std::sync::Arc;

    fn to_partial_state(part: &StatePart) -> std::io::Result<PartialState> {
        match part.to_contents()? {
            StatePartContents::TrieNodes(partial_state) => Ok(partial_state),
            StatePartContents::KeyValues(_) => panic!("expected trie nodes"),
        }
    }

    fn to_key_values(part: &StatePart) -> std::io::Result<StatePartKeyValues> {
        match part.to_contents()? {
            StatePartContents::KeyValues(key_values) => Ok(key_values),
            StatePartContents::TrieNodes(_) => panic!("expected key values"),
        }
    }

    fn value(bytes: &[u8]) -> TrieValue {
        Arc::from(bytes)
    }

    // Some values with low entropy, to benefit from compression.
    fn dummy_partial_state() -> PartialState {
        let dummy_trie_values =
            ["aaaaaaaaaaaaaaaaaaaaaaaaaaa", "xxxxxxxxxxxxxxxxxxxx", "00000000000000000000"]
                .iter()
                .map(|value| Arc::from(value.as_bytes()))
                .collect_vec();
        PartialState::TrieValues(dummy_trie_values)
    }

    #[test]
    fn test_state_part_compression() {
        let partial_state = dummy_partial_state();

        let v0_bytes =
            borsh::to_vec(&partial_state).expect("serializing partial state should not fail");
        let state_part_v0 = StatePart::V0(StatePartV0(v0_bytes));
        let state_part_v1 = StatePart::from_partial_state(partial_state.clone(), 1);
        assert!(state_part_v1.payload_length() < state_part_v0.payload_length());

        let partial_state_reconstructed_from_state_part_v1 =
            to_partial_state(&state_part_v1).unwrap();
        assert_eq!(partial_state, partial_state_reconstructed_from_state_part_v1);

        let state_part_v1_bytes = state_part_v1.to_bytes();
        let state_part_v1_reconstructed = StatePart::from_bytes(state_part_v1_bytes).unwrap();
        assert_eq!(state_part_v1, state_part_v1_reconstructed);
    }

    fn partial_state_with_empty_values(num_values: usize) -> PartialState {
        PartialState::TrieValues(vec![Arc::from(&b""[..]); num_values])
    }

    #[test]
    fn test_state_part_entry_count_at_limit_is_accepted() {
        let partial_state = partial_state_with_empty_values(PART_ENTRY_LIMIT as usize);
        let state_part = StatePart::from_partial_state(partial_state, 1);
        assert_eq!(to_partial_state(&state_part).unwrap().len(), PART_ENTRY_LIMIT as usize);
    }

    #[test]
    fn test_state_part_entry_count_bomb() {
        let partial_state = partial_state_with_empty_values(PART_ENTRY_LIMIT as usize + 1);
        let state_part = StatePart::from_partial_state(partial_state, 1);
        // The part is well under the byte cap, so only the entry count rejects it.
        assert!(state_part.payload_length() < PART_SIZE_LIMIT as usize);

        let err = to_partial_state(&state_part).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert_eq!(err.to_string(), "state part entry limit exceeded");
    }

    #[test]
    fn test_state_part_compression_bomb() {
        let big_value = Arc::from(vec![b'a'; 2 * PART_SIZE_LIMIT as usize].into_boxed_slice());
        let partial_state = PartialState::TrieValues(vec![big_value]);

        let state_part = StatePart::from_partial_state(partial_state, 1);
        assert!(state_part.payload_length() < PART_SIZE_LIMIT as usize / 2);

        let decompression_result = to_partial_state(&state_part);
        // Although the compressed size is less than half of the limit, after decompression is twice the limit.
        let err = decompression_result.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert_eq!(err.to_string(), "decompression limit exceeded");
    }

    #[test]
    fn test_key_values_round_trip() {
        let boundary_nodes = vec![value(b"node-1"), value(b"node-2")];
        let items = vec![
            (b"alice".to_vec(), value(b"code")),
            (b"alice.near".to_vec(), value(b"balance")),
            (b"bob".to_vec(), value(b"code")),
            (b"bobby".to_vec(), value(b"")),
        ];
        let key_values = StatePartKeyValues::new(boundary_nodes.clone(), items.clone());

        // Keys keep only the bytes after the prefix shared with the previous key.
        let encoded_keys = key_values
            .keys
            .iter()
            .map(|key| (key.shared_prefix_len, key.suffix.as_slice(), key.value_index))
            .collect_vec();
        assert_eq!(
            encoded_keys,
            vec![(0, &b"alice"[..], 0), (5, b".near", 1), (0, b"bob", 0), (3, b"by", 2)]
        );
        // A value that several keys have is stored once.
        assert_eq!(key_values.values, vec![value(b"code"), value(b"balance"), value(b"")]);

        let state_part = StatePart::from_key_values(&key_values, 1);
        let state_part = StatePart::from_bytes(state_part.to_bytes()).unwrap();
        let decoded = to_key_values(&state_part).unwrap();
        assert_eq!(decoded, key_values);
        assert_eq!(decoded.into_items().unwrap(), (boundary_nodes, items));
    }

    #[test]
    fn test_key_values_empty() {
        let key_values = StatePartKeyValues::new(vec![], vec![]);
        let state_part = StatePart::from_key_values(&key_values, 1);
        assert_eq!(to_key_values(&state_part).unwrap().into_items().unwrap(), (vec![], vec![]));
    }

    fn key_values_with_keys(keys: Vec<StatePartKeyEntry>) -> StatePartKeyValues {
        StatePartKeyValues { boundary_nodes: vec![], keys, values: vec![value(b"v")] }
    }

    fn key_entry(shared_prefix_len: u16, suffix: &[u8], value_index: u32) -> StatePartKeyEntry {
        StatePartKeyEntry { shared_prefix_len, suffix: suffix.to_vec(), value_index }
    }

    #[test]
    fn test_key_values_invalid_keys() {
        let cases = [
            (vec![key_entry(0, b"b", 0), key_entry(0, b"a", 0)], "not in increasing order"),
            (vec![key_entry(0, b"a", 0), key_entry(1, b"", 0)], "not in increasing order"),
            (vec![key_entry(1, b"a", 0)], "longer than the previous key"),
            (vec![key_entry(0, b"a", 0), key_entry(2, b"b", 0)], "longer than the previous key"),
            (vec![key_entry(0, b"a", 1)], "value index out of range"),
        ];
        for (keys, expected) in cases {
            let err = key_values_with_keys(keys).into_items().unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
            assert!(err.to_string().contains(expected), "{err} does not contain {expected}");
        }
    }

    #[test]
    fn test_key_values_entry_count_bomb() {
        let keys = vec![key_entry(0, b"", 0); PART_ENTRY_LIMIT as usize + 1];
        let state_part = StatePart::from_key_values(&key_values_with_keys(keys), 1);
        assert!(state_part.payload_length() < PART_SIZE_LIMIT as usize);

        let err = to_key_values(&state_part).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert_eq!(err.to_string(), "state part entry limit exceeded");
    }

    #[test]
    fn test_key_values_compression_bomb() {
        let big_value = Arc::from(vec![b'a'; 2 * PART_SIZE_LIMIT as usize].into_boxed_slice());
        let key_values = StatePartKeyValues::new(vec![], vec![(b"key".to_vec(), big_value)]);
        let state_part = StatePart::from_key_values(&key_values, 1);
        assert!(state_part.payload_length() < PART_SIZE_LIMIT as usize / 2);

        let err = to_key_values(&state_part).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert_eq!(err.to_string(), "decompression limit exceeded");
    }

    /// Keys that each repeat 64 KiB of the previous key. Decoded, they are `num_keys` times
    /// larger than in the part.
    fn long_shared_prefix_keys(num_keys: usize) -> Vec<StatePartKeyEntry> {
        let prefix_len = usize::from(u16::MAX);
        let mut keys = vec![key_entry(0, &vec![b'k'; prefix_len], 0)];
        for index in 0..num_keys - 1 {
            let suffix = u32::try_from(index).unwrap().to_be_bytes();
            keys.push(key_entry(u16::MAX, &suffix, 0));
        }
        keys
    }

    #[test]
    fn test_key_values_decoded_keys_limit() {
        let keys = long_shared_prefix_keys(3);
        let decoded_len = 65_535 + 2 * (65_535 + 4);
        let key_values = key_values_with_keys(keys);
        let (_, decoded, _) = key_values.clone().into_parts_with_limit(decoded_len).unwrap();
        assert_eq!(decoded.iter().map(|(key, _)| key.len() as u64).sum::<u64>(), decoded_len);

        let err = key_values.into_parts_with_limit(decoded_len - 1).unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert_eq!(err.to_string(), "state part keys exceed the decoded size limit");
    }

    /// A small part must not decode to keys of more than `PART_DECODED_KEYS_LIMIT` bytes.
    #[test]
    fn test_key_values_decoded_keys_bomb() {
        let num_keys = (PART_DECODED_KEYS_LIMIT / (65_535 + 4)) as usize + 2;
        let key_values = key_values_with_keys(long_shared_prefix_keys(num_keys));
        let state_part = StatePart::from_key_values(&key_values, 1);
        assert!(state_part.payload_length() < 1_000_000);

        let err = to_key_values(&state_part).unwrap().into_parts().unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        assert_eq!(err.to_string(), "state part keys exceed the decoded size limit");
    }
}
