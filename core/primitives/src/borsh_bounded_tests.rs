use crate::borsh_bounded;
use crate::gas::Gas;
use crate::test_utils::{
    assert_bounded_charge, assert_bounded_decode_matches_plain,
    assert_bounded_decode_matches_plain_on_corruptions,
};
use crate::types::{AccountId, Balance, ShardId};
use borsh::error::LimitExceeded;
use borsh::{BorshDeserialize, BorshDeserializeBounded, BorshSerialize, Budget};
use near_crypto::{
    ML_DSA_65_PUBLIC_KEY_LENGTH, ML_DSA_65_SIGNATURE_LENGTH, PublicKey, Signature, StakingKey,
};
use ordered_float::NotNan;
use std::fmt::Debug;

#[derive(BorshSerialize, BorshDeserialize, BorshDeserializeBounded, PartialEq, Debug)]
struct ForeignFields {
    #[borsh(deserialize_with_bounded = "borsh_bounded::account_id")]
    account_id: AccountId,
    #[borsh(deserialize_with_bounded = "borsh_bounded::option_account_id")]
    option_account_id: Option<AccountId>,
    #[borsh(deserialize_with_bounded = "borsh_bounded::option_shard_id_and_account_id")]
    option_shard_id_and_account_id: Option<(ShardId, AccountId)>,
    #[borsh(deserialize_with_bounded = "borsh_bounded::balance")]
    balance: Balance,
    #[borsh(deserialize_with_bounded = "borsh_bounded::option_balance")]
    option_balance: Option<Balance>,
    #[borsh(deserialize_with_bounded = "borsh_bounded::not_nan_f64")]
    not_nan: NotNan<f64>,
    gas: Gas,
}

#[derive(BorshSerialize, BorshDeserialize, BorshDeserializeBounded, PartialEq, Debug)]
struct OneAccountId(#[borsh(deserialize_with_bounded = "borsh_bounded::account_id")] AccountId);

#[derive(BorshDeserialize, BorshDeserializeBounded, PartialEq, Debug)]
struct OneNotNan(#[borsh(deserialize_with_bounded = "borsh_bounded::not_nan_f64")] NotNan<f64>);

fn foreign_fields(with_options: bool) -> ForeignFields {
    ForeignFields {
        account_id: "alice.near".parse().unwrap(),
        option_account_id: with_options.then(|| "bob.near".parse().unwrap()),
        option_shard_id_and_account_id: with_options
            .then(|| (ShardId::new(3), "carol.near".parse().unwrap())),
        balance: Balance::from_yoctonear(7),
        option_balance: with_options.then(|| Balance::from_yoctonear(8)),
        not_nan: NotNan::new(0.5).unwrap(),
        gas: Gas::from_gas(9),
    }
}

fn length_prefixed(len: u32, body: &[u8]) -> Vec<u8> {
    let mut bytes = len.to_le_bytes().to_vec();
    bytes.extend_from_slice(body);
    bytes
}

#[track_caller]
fn limit_exceeded<T: BorshDeserializeBounded + Debug>(bytes: &[u8], limit: usize) -> LimitExceeded {
    let err = T::try_from_slice_bounded(bytes, &mut Budget::from_bytes(limit)).unwrap_err();
    *LimitExceeded::from_io_error(&err).unwrap_or_else(|| panic!("not a LimitExceeded: {err}"))
}

/// Checks that a bounded decode within `limit` fails with the plain error, not `LimitExceeded`.
#[track_caller]
fn assert_plain_error_within_limit<T>(bytes: &[u8], limit: usize)
where
    T: BorshDeserialize + BorshDeserializeBounded + Debug,
{
    let err = T::try_from_slice_bounded(bytes, &mut Budget::from_bytes(limit)).unwrap_err();
    assert!(LimitExceeded::from_io_error(&err).is_none(), "{err}");
    let plain = T::try_from_slice(bytes).unwrap_err();
    assert_eq!((err.kind(), err.to_string()), (plain.kind(), plain.to_string()));
}

#[test]
fn foreign_fields_charge_account_id_lengths() {
    let value = foreign_fields(true);
    let bytes = borsh::to_vec(&value).unwrap();
    let expected =
        size_of::<ForeignFields>() + "alice.near".len() + "bob.near".len() + "carol.near".len();
    assert_eq!(assert_bounded_charge::<ForeignFields>(&bytes, expected), value);
}

#[test]
fn foreign_fields_without_options_charge_one_account_id() {
    let value = foreign_fields(false);
    let bytes = borsh::to_vec(&value).unwrap();
    let expected = size_of::<ForeignFields>() + "alice.near".len();
    assert_eq!(assert_bounded_charge::<ForeignFields>(&bytes, expected), value);
}

#[test]
fn foreign_fields_match_plain_on_corruptions() {
    for with_options in [true, false] {
        let bytes = borsh::to_vec(&foreign_fields(with_options)).unwrap();
        assert_bounded_decode_matches_plain_on_corruptions::<ForeignFields>(&bytes);
    }
}

#[test]
fn account_id_edge_cases_match_plain() {
    let max_len = "a".repeat(64);
    let too_long = "a".repeat(65);
    let inputs = [
        (vec![], false),
        (vec![5, 0], false),
        (length_prefixed(0, &[]), false),
        (length_prefixed(1, b"a"), false),
        (length_prefixed(64, max_len.as_bytes()), true),
        (length_prefixed(65, too_long.as_bytes()), false),
        (length_prefixed(10, b"ALICE.near"), false),
        (length_prefixed(2, &[0xFF, 0xFE]), false),
        (length_prefixed(u32::MAX, &[]), false),
    ];
    for (bytes, valid) in inputs {
        let decoded = assert_bounded_decode_matches_plain::<OneAccountId>(&bytes);
        assert_eq!(decoded.is_ok(), valid, "{bytes:?}");
    }
}

#[test]
fn account_id_is_charged_before_its_bytes_are_read() {
    let bytes = length_prefixed(1000, b"truncated");
    let root = size_of::<OneAccountId>();
    let exceeded = limit_exceeded::<OneAccountId>(&bytes, root + 999);
    assert_eq!(exceeded.requested, 1000);
    assert_plain_error_within_limit::<OneAccountId>(&bytes, root + 1000);
}

#[test]
fn empty_account_id_charges_nothing() {
    assert_plain_error_within_limit::<OneAccountId>(
        &length_prefixed(0, &[]),
        size_of::<OneAccountId>(),
    );
}

#[test]
fn not_nan_rejects_nan_like_plain() {
    let err =
        assert_bounded_decode_matches_plain::<OneNotNan>(&f64::NAN.to_le_bytes()).unwrap_err();
    assert_eq!(err.to_string(), "For portability reasons we do not allow to deserialize NaNs.");
}

fn tagged(tag: u8, len: usize) -> Vec<u8> {
    let mut bytes = vec![tag];
    bytes.resize(len + 1, 0);
    bytes
}

/// Valid encodings with zeroed key bytes, with the expected charge on top of the root.
fn keys() -> [(Vec<u8>, usize); 3] {
    [
        (tagged(0, 32), 0),
        (tagged(1, 64), 0),
        (tagged(2, ML_DSA_65_PUBLIC_KEY_LENGTH), ML_DSA_65_PUBLIC_KEY_LENGTH),
    ]
}

fn signatures() -> [(Vec<u8>, usize); 3] {
    [
        (tagged(0, 64), 0),
        (tagged(1, 65), 0),
        (tagged(2, ML_DSA_65_SIGNATURE_LENGTH), ML_DSA_65_SIGNATURE_LENGTH),
    ]
}

#[test]
fn keys_and_signatures_charge_only_ml_dsa_boxes() {
    for (bytes, boxed) in keys() {
        let key = assert_bounded_charge::<PublicKey>(&bytes, size_of::<PublicKey>() + boxed);
        assert_eq!(key, PublicKey::try_from_slice(&bytes).unwrap());
    }
    for (bytes, boxed) in signatures() {
        let signature = assert_bounded_charge::<Signature>(&bytes, size_of::<Signature>() + boxed);
        assert_eq!(signature, Signature::try_from_slice(&bytes).unwrap());
    }
}

/// A staking key has the encoding of a public key and is charged like one.
#[test]
fn staking_keys_charge_like_public_keys() {
    for (bytes, boxed) in keys() {
        let key = assert_bounded_charge::<StakingKey>(&bytes, size_of::<StakingKey>() + boxed);
        assert_eq!(key, StakingKey::try_from_slice(&bytes).unwrap());
    }
}

#[test]
fn keys_and_signatures_match_plain_on_corruptions() {
    for (bytes, _) in keys() {
        assert_bounded_decode_matches_plain_on_corruptions::<PublicKey>(&bytes);
    }
    for (bytes, _) in signatures() {
        assert_bounded_decode_matches_plain_on_corruptions::<Signature>(&bytes);
    }
}

#[test]
fn key_and_signature_bad_tags_match_plain() {
    for bytes in [tagged(3, 32), tagged(4, 32), tagged(255, 32)] {
        assert_plain_error_within_limit::<PublicKey>(&bytes, size_of::<PublicKey>());
    }
    let mut ed25519_high_bit = tagged(0, 64);
    *ed25519_high_bit.last_mut().unwrap() = 0xFF;
    for bytes in [tagged(3, 64), tagged(255, 64), ed25519_high_bit] {
        assert_plain_error_within_limit::<Signature>(&bytes, size_of::<Signature>());
    }
}

#[test]
fn ml_dsa_box_is_charged_before_its_bytes_are_read() {
    let exceeded =
        limit_exceeded::<PublicKey>(&[2], size_of::<PublicKey>() + ML_DSA_65_PUBLIC_KEY_LENGTH - 1);
    assert_eq!(exceeded.requested, ML_DSA_65_PUBLIC_KEY_LENGTH);
    let exceeded =
        limit_exceeded::<Signature>(&[2], size_of::<Signature>() + ML_DSA_65_SIGNATURE_LENGTH - 1);
    assert_eq!(exceeded.requested, ML_DSA_65_SIGNATURE_LENGTH);
}
