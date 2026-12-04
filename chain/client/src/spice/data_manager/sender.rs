use near_crypto::PublicKey;
use near_primitives::spice::partial_data::{
    SpicePartialData, SpiceVerifiedPartialData, VerifyPartialDataError,
};
use near_primitives::types::AccountId;

/// The sender of a message whose signature verified, with the key that verified it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct AuthenticatedSender {
    account_id: AccountId,
    key: PublicKey,
}

impl AuthenticatedSender {
    /// Checks the signature of `data` against `keys`, and that its body has the shape its id's
    /// kind carries.
    pub(super) fn verify(
        data: SpicePartialData,
        keys: &[PublicKey],
    ) -> Result<(Self, SpiceVerifiedPartialData), VerifyPartialDataError> {
        let (verified, key) = data.into_verified_with_key(keys)?;
        let sender = Self { account_id: verified.sender().clone(), key };
        Ok((sender, verified))
    }

    pub(super) fn account_id(&self) -> &AccountId {
        &self.account_id
    }

    pub(super) fn key(&self) -> &PublicKey {
        &self.key
    }
}
