use crate::errors::ParseKeyError;
use crate::signature::{ML_DSA_65_HASH_PREFIX, MlDsa65PublicKeyHandle, PublicKey, PublicKeyHandle};
#[cfg(feature = "schemars")]
use schemars::{JsonSchema, Schema, SchemaGenerator, json_schema};
use serde::de::Error;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
#[cfg(feature = "schemars")]
use std::borrow::Cow;
use std::fmt::{self, Debug, Display, Formatter};
use std::str::FromStr;

/// Names an access key in a view request, by its full public key or by its
/// on-trie handle. Only an ML-DSA-65 handle differs from its key, so every
/// other handle is held as the key.
///
/// Keeps the form it was given instead of reducing a key to its handle: the
/// request is forwarded to RPC nodes that may not accept a handle yet, and
/// clients parse the key echoed back when the access key is unknown.
#[derive(Clone, Eq, PartialEq)]
pub enum PublicKeyOrHandle {
    PublicKey(PublicKey),
    MlDsa65Hash(MlDsa65PublicKeyHandle),
}

impl From<PublicKey> for PublicKeyOrHandle {
    fn from(public_key: PublicKey) -> Self {
        Self::PublicKey(public_key)
    }
}

impl From<&PublicKey> for PublicKeyOrHandle {
    fn from(public_key: &PublicKey) -> Self {
        Self::PublicKey(public_key.clone())
    }
}

impl From<PublicKeyHandle> for PublicKeyOrHandle {
    fn from(handle: PublicKeyHandle) -> Self {
        match handle {
            PublicKeyHandle::ED25519(key) => Self::PublicKey(PublicKey::ED25519(key)),
            PublicKeyHandle::SECP256K1(key) => Self::PublicKey(PublicKey::SECP256K1(key)),
            PublicKeyHandle::MlDsa65(hash) => Self::MlDsa65Hash(hash),
        }
    }
}

impl From<&PublicKeyOrHandle> for PublicKeyHandle {
    fn from(key: &PublicKeyOrHandle) -> Self {
        match key {
            PublicKeyOrHandle::PublicKey(public_key) => public_key.into(),
            PublicKeyOrHandle::MlDsa65Hash(hash) => Self::MlDsa65(*hash),
        }
    }
}

impl Display for PublicKeyOrHandle {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        match self {
            Self::PublicKey(public_key) => Display::fmt(public_key, f),
            Self::MlDsa65Hash(hash) => Display::fmt(&PublicKeyHandle::MlDsa65(*hash), f),
        }
    }
}

impl Debug for PublicKeyOrHandle {
    fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
        Display::fmt(self, f)
    }
}

impl FromStr for PublicKeyOrHandle {
    type Err = ParseKeyError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        if value.starts_with(ML_DSA_65_HASH_PREFIX) {
            value.parse::<PublicKeyHandle>().map(Self::from)
        } else {
            value.parse::<PublicKey>().map(Self::from)
        }
    }
}

impl Serialize for PublicKeyOrHandle {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_str(self)
    }
}

impl<'de> Deserialize<'de> for PublicKeyOrHandle {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer)?.parse().map_err(D::Error::custom)
    }
}

#[cfg(feature = "schemars")]
impl JsonSchema for PublicKeyOrHandle {
    fn schema_name() -> Cow<'static, str> {
        "PublicKeyOrHandle".into()
    }

    fn json_schema(_: &mut SchemaGenerator) -> Schema {
        json_schema!({
            "type": "string",
            "description": "A public key, or its handle as listed by `view_access_key_list`, e.g. `ml-dsa-65-hash:...`."
        })
    }
}

#[cfg(all(test, feature = "rand"))]
mod tests {
    use super::PublicKeyOrHandle;
    use crate::signature::{KeyType, PublicKeyHandle, SecretKey};
    use serde_json::{from_value, json, to_value};

    #[test]
    fn test_keeps_given_form() {
        for key_type in [KeyType::ED25519, KeyType::SECP256K1, KeyType::MLDSA65] {
            let public_key = SecretKey::from_seed(key_type, "test").public_key();
            let handle = PublicKeyHandle::from(&public_key);
            let from_key = PublicKeyOrHandle::from(public_key.clone());
            let from_handle = PublicKeyOrHandle::from(handle.clone());

            for (text, expected) in
                [(public_key.to_string(), &from_key), (handle.to_string(), &from_handle)]
            {
                let parsed: PublicKeyOrHandle = from_value(json!(text)).unwrap();
                assert_eq!(&parsed, expected);
                assert_eq!(to_value(&parsed).unwrap(), json!(text));
                assert_eq!(PublicKeyHandle::from(&parsed), handle);
            }
            // Only an ML-DSA-65 handle is a different string from its key.
            assert_eq!(from_key == from_handle, !key_type.is_post_quantum());
        }
    }
}
