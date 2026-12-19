use crate::borsh_bounded;
use crate::spice::partial_data::{SpiceCodeId, SpiceCodedDataIdentifier};
use crate::types::StaticSignatureDifferentiator;
use crate::validator_signer::ValidatorSigner;
use near_crypto::{PublicKey, Signature};
use near_primitives_core::types::AccountId;
use near_schema_checker_lib::ProtocolSchema;
use std::collections::{BTreeMap, BTreeSet};

/// Rate limit tokens each entry costs, on top of 1 per requested ordinal of a coded entry. Somewhat
/// arbitrary; chosen to keep 1 entry with 10 ordinals cheaper than 10 entries with 1 ordinal each,
/// which cost 10 re-encodes.
const PER_ENTRY_TOKEN_COST: u32 = 16;

/// Request for spice data, answered with `SpicePartialData`. Batched: several entries wanted from
/// the same peer travel in one message under a single requester. An entry is one `wants` element,
/// a coded data id plus the part ordinals wanted for it, or one `codes` element, a contract code
/// wanted whole. Each entry is served or skipped independently. Signed by the requester for the
/// one producer it is sent to.
#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    borsh::BorshSerialize,
    borsh::BorshDeserialize,
    borsh::BorshDeserializeBounded,
    ProtocolSchema,
)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum SpiceDataRequest {
    V1(SpiceDataRequestV1) = 0,
}

#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    borsh::BorshSerialize,
    borsh::BorshDeserialize,
    borsh::BorshDeserializeBounded,
    ProtocolSchema,
)]
pub struct SpiceDataRequestV1 {
    inner: SpiceDataRequestInner,
    signature: Signature,
}

#[derive(
    Debug,
    Clone,
    PartialEq,
    Eq,
    borsh::BorshSerialize,
    borsh::BorshDeserialize,
    borsh::BorshDeserializeBounded,
    ProtocolSchema,
)]
struct SpiceDataRequestInner {
    wants: BTreeMap<SpiceCodedDataIdentifier, BTreeSet<u64>>,
    codes: BTreeSet<SpiceCodeId>,
    #[borsh(deserialize_with_bounded = "borsh_bounded::account_id")]
    requester: AccountId,
}

impl SpiceDataRequestInner {
    // TODO(spice-data-distribution): The signed bytes do not expire, so a peer that relays a
    // request can replay it to the same producer until the requested data is garbage collected.
    // Taking the requester from the network layer (see `SpiceDataRequest::new`) removes this;
    // short of that, sign a recent block height and reject requests older than a few epochs.
    fn serialize_for_signing(&self, producer: &AccountId) -> Vec<u8> {
        static SIGNATURE_DIFFERENTIATOR: StaticSignatureDifferentiator = "SpiceDataRequest";
        borsh::to_vec(&(self, producer, SIGNATURE_DIFFERENTIATOR)).unwrap()
    }
}

impl SpiceDataRequest {
    /// A request from the signer's account to `producer`.
    // TODO(spice-data-distribution): Take the requester from the network layer, as an
    // authenticated sender with a reply on the path the request came in on, and drop the
    // requester field and this signature.
    pub fn new(
        wants: BTreeMap<SpiceCodedDataIdentifier, BTreeSet<u64>>,
        codes: BTreeSet<SpiceCodeId>,
        producer: &AccountId,
        signer: &ValidatorSigner,
    ) -> Self {
        let inner =
            SpiceDataRequestInner { wants, codes, requester: signer.validator_id().clone() };
        let signature = signer.sign_bytes(&inner.serialize_for_signing(producer));
        Self::V1(SpiceDataRequestV1 { inner, signature })
    }

    /// Rate limit tokens this request costs. Saturates: this is read before any cap applies.
    // TODO(spice): Validate the per-entry cost and the SpiceDataRequest bucket against production
    // scale (chunk producers, witness validators, shards per epoch).
    pub fn token_cost(&self) -> u32 {
        // Starts at 1 so an empty request is not free.
        let inner = self.inner();
        let coded = inner.wants.iter().fold(1u32, |total, (_, ordinals)| {
            total.saturating_add(PER_ENTRY_TOKEN_COST).saturating_add(ordinals.len() as u32)
        });
        let codes = u32::try_from(inner.codes.len()).unwrap_or(u32::MAX);
        coded.saturating_add(PER_ENTRY_TOKEN_COST.saturating_mul(codes))
    }

    /// The requester the request names. Not verified.
    pub fn requester(&self) -> &AccountId {
        &self.inner().requester
    }

    /// The wanted parts, the wanted contract code and the requester, if one of `public_keys`
    /// signed this request for `producer`.
    pub fn into_verified(
        self,
        producer: &AccountId,
        public_keys: &[PublicKey],
    ) -> Option<(BTreeMap<SpiceCodedDataIdentifier, BTreeSet<u64>>, BTreeSet<SpiceCodeId>, AccountId)>
    {
        let Self::V1(SpiceDataRequestV1 { inner, signature }) = self;
        let data = inner.serialize_for_signing(producer);
        if !public_keys.iter().any(|key| signature.verify(&data, key)) {
            return None;
        }
        Some((inner.wants, inner.codes, inner.requester))
    }

    /// The wanted parts, the wanted contract code and the requester, without checking the
    /// signature.
    pub fn into_unverified(
        self,
    ) -> (BTreeMap<SpiceCodedDataIdentifier, BTreeSet<u64>>, BTreeSet<SpiceCodeId>, AccountId) {
        let Self::V1(SpiceDataRequestV1 { inner, .. }) = self;
        (inner.wants, inner.codes, inner.requester)
    }

    /// The wanted parts. Not verified.
    pub fn wants(&self) -> &BTreeMap<SpiceCodedDataIdentifier, BTreeSet<u64>> {
        &self.inner().wants
    }

    /// The wanted contract code. Not verified.
    pub fn codes(&self) -> &BTreeSet<SpiceCodeId> {
        &self.inner().codes
    }

    fn inner(&self) -> &SpiceDataRequestInner {
        match self {
            Self::V1(request) => &request.inner,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::hash::CryptoHash;
    use crate::test_utils::{
        assert_bounded_decode_matches_plain, assert_bounded_decode_matches_plain_on_truncations,
        create_test_signer,
    };
    use near_primitives_core::types::ShardId;

    #[test]
    fn a_request_whose_wants_changed_after_signing_does_not_verify() {
        let producer: AccountId = "producer.near".parse().unwrap();
        let signer = create_test_signer("requester.near");
        let id = SpiceCodedDataIdentifier::Witness {
            block_hash: CryptoHash::default(),
            shard_id: ShardId::new(0),
        };
        let asked = SpiceDataRequest::new(
            [(id.clone(), BTreeSet::from([0]))].into(),
            BTreeSet::new(),
            &producer,
            &signer,
        );
        let SpiceDataRequest::V1(SpiceDataRequestV1 { mut inner, signature }) = asked.clone();
        inner.wants.insert(id, BTreeSet::from([0, 1, 2]));
        let widened = SpiceDataRequest::V1(SpiceDataRequestV1 { inner, signature });

        assert!(asked.into_verified(&producer, &[signer.public_key()]).is_some());
        assert!(widened.into_verified(&producer, &[signer.public_key()]).is_none());
    }

    #[test]
    fn a_request_whose_codes_changed_after_signing_does_not_verify() {
        let producer: AccountId = "producer.near".parse().unwrap();
        let signer = create_test_signer("requester.near");
        let code = |byte: u8| SpiceCodeId {
            block_hash: CryptoHash::default(),
            shard_id: ShardId::new(0),
            code_hash: CryptoHash::hash_bytes(&[byte]).into(),
        };
        let asked =
            SpiceDataRequest::new(BTreeMap::new(), BTreeSet::from([code(0)]), &producer, &signer);
        let SpiceDataRequest::V1(SpiceDataRequestV1 { mut inner, signature }) = asked.clone();
        inner.codes.insert(code(1));
        let widened = SpiceDataRequest::V1(SpiceDataRequestV1 { inner, signature });

        assert!(asked.into_verified(&producer, &[signer.public_key()]).is_some());
        assert!(widened.into_verified(&producer, &[signer.public_key()]).is_none());
    }

    #[test]
    fn a_request_with_coded_and_code_entries_decodes_bounded_as_plain() {
        let producer: AccountId = "producer.near".parse().unwrap();
        let signer = create_test_signer("requester.near");
        let witness = SpiceCodedDataIdentifier::Witness {
            block_hash: CryptoHash::default(),
            shard_id: ShardId::new(0),
        };
        let code = SpiceCodeId {
            block_hash: CryptoHash::default(),
            shard_id: ShardId::new(0),
            code_hash: CryptoHash::hash_bytes(b"code").into(),
        };
        let request = SpiceDataRequest::new(
            [(witness, BTreeSet::from([0, 1]))].into(),
            BTreeSet::from([code]),
            &producer,
            &signer,
        );
        let bytes = borsh::to_vec(&request).unwrap();

        let decoded = assert_bounded_decode_matches_plain::<SpiceDataRequest>(&bytes);
        assert_eq!(decoded.unwrap(), request);
        assert_bounded_decode_matches_plain_on_truncations::<SpiceDataRequest>(&bytes);
    }
}
