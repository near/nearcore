use crate::validator_signer::ValidatorSigner;
use borsh::{BorshDeserialize, BorshDeserializeBounded, BorshSerialize};
use near_crypto::{PublicKey, Signature};
use near_primitives_core::hash::CryptoHash;
use near_schema_checker_lib::ProtocolSchema;

/// Closed registry of signing domains that may appear in a [`SignedMessage`].
///
/// Every implementor of [`DomainSeparatedSignableMessage`] picks a distinct
/// variant, so the set of in-use domains is a single auditable list — adding a
/// new signed message type requires adding a variant here first.
#[derive(Clone, Copy, Debug, PartialEq, Eq, BorshSerialize, BorshDeserialize, ProtocolSchema)]
#[borsh(use_discriminant = true)]
#[repr(u8)]
pub enum SigningDomain {
    TestAlpha = 0,
    TestBeta = 1,
    /// Covers the [`PartialEncodedStateWitnessInnerV3`] payload signed as part of
    /// [`PartialEncodedStateWitnessV3`].
    ///
    /// [`PartialEncodedStateWitnessInnerV3`]: crate::stateless_validation::partial_witness::PartialEncodedStateWitnessInnerV3
    /// [`PartialEncodedStateWitnessV3`]: crate::stateless_validation::partial_witness::PartialEncodedStateWitnessV3
    PartialEncodedStateWitness = 2,
    /// Covers the [`ChunkContractAccessesInnerV3`] payload signed as part of
    /// [`ChunkContractAccessesV3`].
    ///
    /// [`ChunkContractAccessesInnerV3`]: crate::stateless_validation::contract_distribution::ChunkContractAccessesInnerV3
    /// [`ChunkContractAccessesV3`]: crate::stateless_validation::contract_distribution::ChunkContractAccessesV3
    ChunkContractAccesses = 3,
}

/// A borsh-serializable payload with domain-separated signing.
///
/// Implementors declare a unique [`SigningDomain`] variant via `DOMAIN`.
/// [`signing_hash`] hashes it together with the payload, and [`SignedMessage`]
/// uses that hash symmetrically on sign and verify, so a signature produced
/// over one type can never pass verification under another — even when the
/// raw borsh encodings of the two payloads happen to collide.
pub trait DomainSeparatedSignableMessage: BorshSerialize + BorshDeserialize {
    const DOMAIN: SigningDomain;
}

/// The 32-byte digest a [`SignedMessage<T>`]'s signature covers. The domain is
/// placed first so the hasher state is fixed by the type before any payload
/// bytes mix in. `hash_borsh` streams borsh output straight into Sha256, so
/// this allocates nothing on the heap.
pub fn signing_hash<T: DomainSeparatedSignableMessage>(payload: &T) -> CryptoHash {
    CryptoHash::hash_borsh((T::DOMAIN, payload))
}

/// A payload paired with the validator signature over its [`signing_hash`].
///
/// Fresh instances are produced via [`SignedMessage::sign`]. Wire-side
/// instances come from borsh deserialization; the caller must invoke
/// [`verify`](Self::verify) before trusting the inner payload.
///
/// Type-level domain separation: a `SignedMessage<Alpha>` cannot be substituted
/// for a `SignedMessage<Beta>` - the type system forbids it.
#[derive(
    Clone,
    Debug,
    PartialEq,
    Eq,
    BorshSerialize,
    BorshDeserialize,
    BorshDeserializeBounded,
)]
pub struct SignedMessage<T: DomainSeparatedSignableMessage> {
    inner: T,
    signature: Signature,
}

/// The `ProtocolSchema` derive macro does not accept generic types; the embedding concrete
/// `SignedMessage<T>` instantiations that need a schema entry already carry their own
/// `ProtocolSchema` derive, so this trivial impl is enough to let them compile.
impl<T: DomainSeparatedSignableMessage> ProtocolSchema for SignedMessage<T> {}

impl<T: DomainSeparatedSignableMessage> SignedMessage<T> {
    pub fn sign(inner: T, signer: &ValidatorSigner) -> Self {
        let signature = signer.sign_bytes(signing_hash(&inner).as_bytes());
        Self { inner, signature }
    }

    /// Consume the message, returning the payload only if the signature
    /// checks out. On failure the wrapper is handed back untouched so the
    /// caller can inspect the signature or the unverified payload for
    /// diagnostics. This is the API callers should reach for by default: it
    /// makes "I used the payload without verifying" unrepresentable.
    #[must_use = "ignoring the result discards the payload and skips the signature check"]
    pub fn verify(self, public_key: &PublicKey) -> Result<T, Self> {
        if self.check_signature(public_key) { Ok(self.inner) } else { Err(self) }
    }

    /// Check the signature without consuming the message. Prefer
    /// [`verify`](Self::verify) when the payload will be used afterwards; use
    /// this only when the signature result alone matters (e.g. metrics)
    /// and the wrapper must stay available.
    #[must_use = "ignoring the result means treating the payload as verified without checking"]
    pub fn check_signature(&self, public_key: &PublicKey) -> bool {
        self.signature.verify(signing_hash(&self.inner).as_bytes(), public_key)
    }

    /// Access the payload before signature verification. Callers that have
    /// not yet called [`verify`](Self::verify) or
    /// [`check_signature`](Self::check_signature) must not treat it as
    /// trusted; the name is a reminder at every call site.
    pub fn inner_unverified(&self) -> &T {
        &self.inner
    }

    /// Move the payload out without verifying the signature. Mirrors
    /// [`inner_unverified`](Self::inner_unverified) for owned contexts (e.g. `into_part`-style
    /// consumers that already ran [`verify`](Self::verify) upstream). As with
    /// `inner_unverified`, the name is a reminder that the signature has not been checked here.
    pub fn into_inner_unverified(self) -> T {
        self.inner
    }

    pub fn signature(&self) -> &Signature {
        &self.signature
    }
}

#[cfg(test)]
mod tests {
    use super::{DomainSeparatedSignableMessage, SignedMessage, SigningDomain, signing_hash};
    use crate::test_utils::create_test_signer;
    use borsh::{BorshDeserialize, BorshSerialize};

    /// Two payload types that borsh-serialize identically but carry different
    /// `DOMAIN`s. If domain separation works, a signature produced under one
    /// must not verify under the other.
    #[derive(BorshSerialize, BorshDeserialize, Debug)]
    struct Alpha {
        payload: Vec<u8>,
    }
    impl DomainSeparatedSignableMessage for Alpha {
        const DOMAIN: SigningDomain = SigningDomain::TestAlpha;
    }

    #[derive(BorshSerialize, BorshDeserialize, Debug)]
    struct Beta {
        payload: Vec<u8>,
    }
    impl DomainSeparatedSignableMessage for Beta {
        const DOMAIN: SigningDomain = SigningDomain::TestBeta;
    }

    #[test]
    fn cross_type_replay_is_rejected_even_when_payload_bytes_collide() {
        let signer = create_test_signer("validator");
        let public_key = signer.public_key();
        let payload = vec![1u8, 2, 3, 4, 5];

        let alpha = Alpha { payload: payload.clone() };
        let beta = Beta { payload };

        // Precondition for the test to be meaningful: the two payloads
        // borsh-encode to the same bytes, so the only distinguishing input into
        // the signing hash is the domain byte.
        assert_eq!(borsh::to_vec(&alpha).unwrap(), borsh::to_vec(&beta).unwrap());

        // Signing hashes diverge because the domains do.
        assert_ne!(signing_hash(&alpha), signing_hash(&beta));

        let alpha_signed = SignedMessage::sign(alpha, &signer);
        let beta_signed = SignedMessage::sign(beta, &signer);

        // Honest paths verify. Using `check_signature` here because the raw
        // signature + payload are still needed below; the owned-`verify` path
        // is exercised separately in `verify_returns_payload_on_success`.
        assert!(alpha_signed.check_signature(&public_key));
        assert!(beta_signed.check_signature(&public_key));

        // Cross-type replay at the raw-signature level: the signature bytes
        // from alpha, checked against beta's signing hash, must fail — and
        // vice versa. At the type level a `SignedMessage<Alpha>` cannot be
        // substituted for a `SignedMessage<Beta>`, so this exercises the
        // escape hatch of callers manipulating signatures directly.
        assert!(
            !alpha_signed
                .signature()
                .verify(signing_hash(beta_signed.inner_unverified()).as_bytes(), &public_key)
        );
        assert!(
            !beta_signed
                .signature()
                .verify(signing_hash(alpha_signed.inner_unverified()).as_bytes(), &public_key)
        );
    }

    #[test]
    fn verify_returns_payload_on_success_and_wrapper_on_failure() {
        let signer = create_test_signer("validator");
        let wrong_signer = create_test_signer("wrong-validator");
        let signed = SignedMessage::sign(Alpha { payload: vec![9, 9, 9] }, &signer);

        let signature_bytes_before = signed.signature().clone();

        // Wrong key: wrapper comes back, unchanged, so the caller can inspect
        // or log without having lost the message.
        let signed = signed.verify(&wrong_signer.public_key()).expect_err("wrong key must fail");
        assert_eq!(signed.signature(), &signature_bytes_before);

        // Correct key: payload is unwrapped and the wrapper is consumed.
        let payload = signed.verify(&signer.public_key()).expect("correct key must succeed");
        assert_eq!(payload.payload, vec![9, 9, 9]);
    }

    /// Covers the wire path: `SignedMessage` round-tripped through borsh must
    /// verify, and mutating any byte of either the serialized payload or the
    /// serialized signature must cause verification to fail. Protects against
    /// regressions where `sign` and `verify` agree in memory but a serialization
    /// change silently detaches one from the other.
    #[test]
    fn borsh_round_trip_verifies_and_rejects_tampered_bytes() {
        let signer = create_test_signer("validator");
        let public_key = signer.public_key();

        let signed = SignedMessage::sign(Alpha { payload: vec![1, 2, 3, 4, 5] }, &signer);
        let bytes = borsh::to_vec(&signed).unwrap();

        // Honest wire path: untouched bytes deserialize and verify.
        let round_tripped = SignedMessage::<Alpha>::try_from_slice(&bytes).unwrap();
        let payload = round_tripped.verify(&public_key).expect("untouched round trip must verify");
        assert_eq!(payload.payload, vec![1, 2, 3, 4, 5]);

        // Payload tampering: `Vec<u8>` borsh is 4-byte LE length + bytes, so
        // offset 4 is the first payload byte. Flipping it must invalidate the
        // signature while leaving the bytes borsh-parseable.
        let mut tampered = bytes.clone();
        tampered[4] ^= 0x01;
        let tampered_signed = SignedMessage::<Alpha>::try_from_slice(&tampered).unwrap();
        assert!(
            tampered_signed.verify(&public_key).is_err(),
            "tampered payload must fail verification"
        );

        // Signature tampering: the signature is the trailing field and its
        // trailing bytes are raw signature bytes, so flipping the last byte
        // must invalidate verification.
        let mut tampered = bytes;
        *tampered.last_mut().unwrap() ^= 0x01;
        let tampered_signed = SignedMessage::<Alpha>::try_from_slice(&tampered).unwrap();
        assert!(
            tampered_signed.verify(&public_key).is_err(),
            "tampered signature must fail verification"
        );
    }
}
