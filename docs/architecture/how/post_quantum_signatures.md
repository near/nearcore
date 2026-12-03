# Post-Quantum Signatures (ML-DSA-65)

<!-- cspell:ignore crockford -->

This document captures the load-bearing design decisions and known caveats of
the post-quantum transaction-signature integration. It does not list every
code change. For full details, read the integration PR
([#15731](https://github.com/near/nearcore/pull/15731)), the stabilization PR
([#15878](https://github.com/near/nearcore/pull/15878), protocol version 85),
the specification in
[NEP-645](https://github.com/near/NEPs/blob/master/neps/nep-0645.md), and the
cross-references below. This document describes nearcore 2.15 (stable protocol
version 89).

## Summary

NEAR supports a third transaction-signature scheme - FIPS 204 **ML-DSA-65** -
alongside the existing `ed25519` and `secp256k1` schemes. Existing schemes are
NOT deprecated. ML-DSA-65 has been accepted in transactions and as access keys
since protocol version 85.

Contracts can also verify ML-DSA-65 signatures on-chain through the
`ml_dsa_verify` host function (§7), which is gated separately from the
transaction-signature work. It is available from protocol version 87
(nearcore 2.14.0).

Scope of the integration: transaction signing, access keys, and the
`ml_dsa_verify` host function. Validator keys and block/chunk signatures remain
unchanged and are out of scope. NEAR-style and ETH-style implicit accounts are
also unchanged. `0u` universal accounts (protocol version 88, see
[#16096](https://github.com/near/nearcore/issues/16096)) can be created with
ML-DSA-65 full-access keys already installed (§4).

## Key design decisions

### 1. Algorithm and library

- **ML-DSA-65** is the medium of the three FIPS 204 variants (44 / 65 / 87).
  NIST Security Category 3 (~192-bit classical, ~96-bit Grover-equivalent).
  Sizes: pubkey 1952 B, signature 3309 B, raw private key 4032 B.
- Implementation: `aws_lc_rs::signature::ML_DSA_65` from `aws-lc-rs`, backed
  by `aws-lc-sys` (AWS-LC). nearcore uses the crate's default features. The
  library was recommended by Trail of Bits.
- Before `aws-lc-rs` 1.18.1, ML-DSA was available only behind the `unstable`
  cargo feature, and nearcore pinned an exact version. From 1.18.1, ML-DSA is in
  the stable `signature` module. The older paths under `aws_lc_rs::unstable`
  remain as deprecated aliases.
- The workspace `Cargo.toml` specifies `aws-lc-rs = "1.18.2"`, which allows
  any compatible 1.x release. A `Cargo.lock` update alone can therefore change
  the locked version. Rerun the ML-DSA-65 benchmarks whenever the locked version changes.

### 2. Protocol gating (historical)

ML-DSA-65 was gated behind `ProtocolFeature::PostQuantumSignatures` until
protocol version 85. The first design checked three admission points:
ML-DSA-65 as a transaction signer, `AddKey` with an ML-DSA-65 key, and a
`Delegate` action with an ML-DSA-65 inner signer. Later the check moved to
`Action::post_quantum_signatures_required`. It was called from
`check_valid_for_config` during transaction admission, and from
`validate_actions_with_mode` for every action, including actions in receipts
that contracts create.

The feature and its checks were removed when `MIN_SUPPORTED_PROTOCOL_VERSION`
reached 85. No admission point checks for ML-DSA-65 anymore. The `AddKey` and
`Delegate` validation functions (`validate_add_key_action` and
`validate_delegate_action`) now live in
`runtime/runtime/src/action_validation.rs`.

Borsh deserialization of `PublicKey::MLDSA65` and `Signature::MLDSA65` was
never gated, because a value that has entered state must always parse. The
gates ensured that no ML-DSA-65 value could enter state before activation, so
every ML-DSA-65 key in state was added under the current rules.

### 3. `PublicKey` enum extension and `PublicKeyHandle` split

`PublicKey` gains exactly one new variant - the full pubkey - and uses borsh
tag `2`:

- `PublicKey::MLDSA65(MlDsa65PublicKey)` - full 1952-byte public key. Carried
  in transactions, actions, and any wire format. Used for signature
  verification. Reports `key_type() == KeyType::MLDSA65`.

The hash form does **not** live on `PublicKey`. It lives on a separate
`PublicKeyHandle` enum, which is the type used by the trie-key layer, view-API
responses and the state init of `0u` accounts (§4):

- `PublicKeyHandle::ED25519(ED25519PublicKey)` - borsh tag `0`, byte-identical to
  `PublicKey::ED25519`'s encoding.
- `PublicKeyHandle::SECP256K1(Secp256K1PublicKey)` - borsh tag `1`, byte-identical
  to `PublicKey::SECP256K1`'s encoding.
- `PublicKeyHandle::MlDsa65(MlDsa65PublicKeyHandle)` - borsh tag `3` (named
  `KeyTag::MlDsa65Hash` in the code), holding a 32-byte SHA3-256 digest. It
  comes from parsing a trie key (e.g. `view_access_key_list`), from
  `From<&PublicKey>` on a known full ML-DSA-65 pubkey, or from decoding a `0u`
  account's state init. It cannot sign and cannot verify.

The tag spaces are deliberately disjoint across the two types: `PublicKey`
owns `{0, 1, 2}`, `PublicKeyHandle` owns `{0, 1, 3}`. Tag `2` (full ML-DSA-65 key)
is reserved on `PublicKey` and is by construction never written into the
trie; tag `3` (hash) is reserved on `PublicKeyHandle` and never decodes as a
`PublicKey`. This makes "a full ML-DSA-65 key in the trie" and "an ML-DSA-65
hash used as a signing key" both unrepresentable at the type level.

Before protocol version 88 the hash form never appeared in transactions or
actions. From protocol version 88, a `UniversalStateInit` action carries an
encoded state init whose full-access keys are `PublicKeyHandle` values.
Because transactions and receipts carry that action, the hash form now travels
inside them. From protocol version 89, an `EccTransaction` can carry a state
init too. An `EccTransaction` is an external contract call: a call that
carries no signer, public key, nonce or signature.

Boxed inner storage (`Box<[u8; 1952]>`, `Box<[u8; 3309]>`, `Box<[u8; 4032]>`)
is mandatory: an inline-sized variant would inflate every `PublicKey` /
`Signature` / `SecretKey` to ~2 KiB everywhere it is held.

### 4. Trie-storage hashing

ML-DSA-65 access keys are stored **by hash, not by pubkey**. The trie-key
encoding for an `AccessKey` entry is:

| variant    | encoding (after column + account id)                                 |
|------------|----------------------------------------------------------------------|
| ED25519    | `[tag=0] \|\| 32-byte raw pubkey`                                    |
| SECP256K1  | `[tag=1] \|\| 64-byte raw pubkey`                                    |
| ML-DSA-65  | `[tag=3] \|\| sha3_256(domain_tag \|\| raw_pubkey)` (33 bytes total) |

Domain tag: `b"near:ml-dsa-65-pubkey-hash:v1"`, hashed before the pubkey
bytes. Prevents collisions with other SHA-3 uses in the protocol.

SHA3-256 was chosen because a 256-bit digest is secure enough for the
access-key lookup. A short digest also lets a key be named without its full
1952-byte pubkey.

`0u` universal accounts (protocol version 88) use the short digest to name
keys. A `0u` account is created from a state init (`UniversalStateInit`): the
account's initial contract code, storage and full-access keys. The state init
lists those keys as `PublicKeyHandle` values, so an ML-DSA-65 key is installed
from its hash alone (`runtime/runtime/src/universal_account_id.rs`). The
account id is not the key hash. It is `0u` followed by the Crockford base32
encoding of the SHA3-256 of the raw state-init bytes. So the account id depends
on every key, the code and the data in the state init. Any account can also
add an ML-DSA-65 key with `AddKey`, which has been possible since protocol
version 85.

Storage impact: an ML-DSA-65 access key occupies 33 bytes in the trie key
portion versus 1953 if stored raw - about a 98% reduction. Storage stake
drops from ~0.0200 NEAR (if stored raw) to ~0.00082 NEAR per full-access key -
identical to an ed25519 key (same 33-byte trie id), a ~24x reduction once the
fixed AccessKey body and per-record overhead (present in both forms) are
counted.

UX consequence: `view_access_key_list` returns `ml-dsa-65-hash:<bs58>` for
ML-DSA-65 entries. Wallets and indexers must know their own pubkey to match
chain entries to known keys. This matches the model already in use for
ETH-style implicit accounts.

No migration was needed, because the trie could not contain any ML-DSA-65
entry before activation. The action-validation gates (§2) prevented it.

### 5. Storage usage and fee plumbing

`PublicKey` has two lengths:

- `len()` reports the borsh-encoded length (33 / 65 / 1953 across the
  three `PublicKey` variants).
- `trie_id_len()` reports the on-trie length (33 / 65 / **33**).

The two diverge only for `PublicKey::MLDSA65`.

The storage-stake calculation
(`runtime/runtime/src/access_keys.rs::access_key_storage_usage`) uses
`trie_id_len()`. Storage accounting for the keys in a `0u` account's state
init uses `trie_id_len()` as well.

The gas-key fee helpers (`gas_key_*_fee` in `core/parameters/src/cost.rs`) are
called from `core/primitives/src/fees.rs` (transaction path) and
`runtime/near-vm-runner/src/logic/host.rs` (host-function path). Two kinds of
fee depend on the key length. One is the send (transmission) fee of
`TransferToGasKey` and `WithdrawFromGasKey`. The other is the exec (storage)
fee of those two actions and of adding a gas key. In nearcore 2.15, two cases
use the wrong length:

- In the transaction path, the `TransferToGasKey` and `WithdrawFromGasKey`
  send fee uses `trie_id_len()` (33 bytes, the on-trie length) instead of
  `len()` (1953 bytes, the borsh-encoded wire length).
- In the host-function path, the gas-key exec fee uses `len()` (1953 bytes,
  the borsh-encoded wire length) instead of `trie_id_len()` (33 bytes, the
  on-trie length). This applies to both the transfer and the add-key host
  functions.

The other cases use the right length: the host-function send fee uses
`len()`, and the transaction-path exec fees use `trie_id_len()`. For ed25519
and secp256k1 keys the two lengths are equal, so only ML-DSA-65 keys are
affected. A nightly-only protocol feature, `FixMlDsaCostCharging` (protocol
version 157), switches those two cases to the expected lengths. It is not
part of any release.

### 6. Variable-time verify

ML-DSA verify is variable-time (rejection sampling on signature generation
sets up patterns that show as small variance on verify). For the initial
integration:

- Concrete verify-time distribution from benches at
  `core/crypto/benches/{signatures.rs, verify_distribution.rs,
  ml_dsa_worst_case.rs}`: mean ≈ 80 µs (vs ~32 µs ed25519); the tail
  (p99.9 ≈ 170 µs, p99.99+ up to ~1.3 ms) is OS scheduling noise, not
  signature content - **verified by benchmark**: verify time is flat across
  all signature hint-weights (and a single fixed signature reproduces the
  whole distribution), so no maliciously-crafted signature can blow up
  verification time. Measured single-core on an Intel Core Ultra 9 185H,
  with `aws-lc-rs` 1.16.2.
- Later library versions are faster on CPUs with AVX2. From `aws-lc-rs`
  1.18.1, AWS-LC uses an AVX2 backend where available.
  In [#16420](https://github.com/near/nearcore/pull/16420), the
  `ml_dsa_worst_case` benchmark on an AMD Ryzen 9 5950X showed the mean verify
  time falling from about 111 µs to about 45 µs with AVX2. Without AVX2 it did
  not change. AVX2 is not a hardware
  requirement for nodes, so pricing should keep covering the slower path.
- Pricing: charged as **gas at transaction conversion** via the
  `ml_dsa_65_verification_cost` runtime parameter (100 Ggas - the extra
  verification cost of ML-DSA-65 over the classical schemes: ~2x the measured
  ~50 µs mean difference at the 1 Tgas/s calibration target, leaving tail
  headroom). The charge is added to the transaction's *burnt* gas (per
  signature, including each `Delegate` action's inner signer), so it raises
  what the signer pays to buy the transaction but never the gas available to
  the resulting receipts; in-contract cross-contract calls are unaffected. See
  the verification-pricing note under "Resolved during integration" for the
  full mechanism.
- Compute for a `Delegate` action's inner signature. Compute is counted
  against each shard's per-chunk compute limit, separately from gas. The inner
  signature is verified in `apply_delegate_action`, on the shard of the outer
  transaction's receiver, which is the delegate action's sender. In nearcore
  2.15, its verification compute is counted on the shard of the outer
  transaction's signer (the relayer), when the transaction is converted to a
  receipt. The verification gas is burnt at that conversion. A nightly-only
  protocol feature, `FixMlDsaCostCharging` (protocol version 157), counts the
  compute on the receiver's shard instead. It is not part of any release.

### 7. `ml_dsa_verify` host function

Contracts verify ML-DSA-65 signatures on-chain through `ml_dsa_verify`:

```text
ml_dsa_verify(sig_len, sig_ptr, msg_len, msg_ptr, pub_key_len, pub_key_ptr) -> u64
```

- Inputs follow the usual memory-or-register convention: pass `u64::MAX` as a
  length to declare that the corresponding pointer is a register id. Returns 1
  for a valid signature, 0 for an invalid one.
- The signature must be 3309 bytes and the public key the 1952-byte raw FIPS 204
  encoding. A length mismatch aborts the call with
  `HostError::MlDsaVerifyInvalidInput`; well-sized inputs that simply fail to
  verify return 0.
- The message is handed to the verifier as-is - ML-DSA hashes it internally, so
  the caller must not pre-hash - with an empty context string, matching
  transaction-level ML-DSA-65 signatures.

Gas:

| parameter                 | value                         |
|---------------------------|-------------------------------|
| `wasm_ml_dsa_verify_base` | `540_000_000_000` (540 Ggas)  |
| `wasm_ml_dsa_verify_byte` | `11_000_000` (11 Mgas)        |

### 8. Out-of-scope (and why)

- **Validator / staking keys** remain ed25519-only. `is_valid_staking_key`
  (`core/crypto/src/key_conversion.rs`) returns false for any ML-DSA-65
  variant.
- **Implicit accounts** (NEAR-style and ETH-style) are unchanged. `0u`
  universal accounts (protocol version 88) can be created with ML-DSA-65
  full-access keys listed in their state init; see §4.
- **Host functions / on-chain verification primitives**: out of scope for the
  initial transaction-signature integration - `ml_dsa_verify` landed afterwards
  under its own config gate, see §7.
- **ETH wallet contract** (`integration-tests/src/tests/features/wallet_contract.rs`)
  marks ML-DSA-65 unreachable in the AddKey selector path - wallet contracts
  are explicitly ed25519/secp256k1.

## Caveats

1. **Borsh tag 2 is irreversibly assigned to `PublicKey::MLDSA65`** and
   tag 3 to `PublicKeyHandle::MlDsa65`. Once any block on a network has
   accepted an ML-DSA-65 transaction or AddKey, the tag-2 → full-pubkey and
   tag-3 → hash decodings are part of the chain's history.

2. **`PublicKey::trie_id_len()` is a new contract** that all
   storage-cost code must respect. Callers that still use `len()` for
   trie-storage costing will misprice ML-DSA-65 keys by ~1900 bytes. See §5
   for the two gas-key fee paths that use the wrong key length in nearcore
   2.15.

3. **Variable-time verify**: bounded but real. Gas pricing must cover the
   worst-case observed verify, not the average - this applies to both
   `ml_dsa_65_verification_cost` (§6) and `wasm_ml_dsa_verify_base` (§7).

4. **`view_access_key_list` returns hashes, not pubkeys**, for ML-DSA-65
   entries. Public-facing wallets/explorers need to know their own pubkey to
   reconcile.

5. **`Bs58` helper now allocates** (was stack-bounded to 96 bytes via
   `debug_assert!`). ML-DSA-65 pubkeys/signatures exceed that bound by
   ~20×; the dynamic allocation is necessary. ed25519/secp256k1 display
   paths still hit the heap once each but the impact is negligible.

6. **The hash form is structurally separated from the full-key form.** The
   trie returns a `PublicKeyHandle::MlDsa65`, which is a distinct type from
   `PublicKey`; `Signature::verify` cannot even be expressed against a
   `PublicKeyHandle`. Code paths that fetch an access key from state and then
   want to verify a signature against it must obtain the full pubkey from
   the wire (the transaction or action carries it).

7. **Schema hash cascade.** Adding the new variants to `PublicKey` and
   `Signature` changed their `ProtocolSchema` hashes, which cascaded to
   every containing type (`Transaction`, `Action`, `Receipt`, etc.).
   `tools/protocol-schema-check/res/protocol_schema.toml` was regenerated when
   the variants were introduced. Stabilization changed only protocol-version
   numbers, not type structure. The schema therefore needed no further update,
   and the schema check reports no changes.

## Resolved during integration

These were tracked as open during development and are now done; recorded here
so the history is legible:

- **Rosetta-RPC ML-DSA-65 representation.** `chain/rosetta-rpc/src/models.rs`
  now carries `CurveType::MlDsa65` and `SignatureType::MlDsa65`, with the
  `From<KeyType> for CurveType`, `TryFrom<&PublicKey>`, and `SignatureType`
  conversions all implemented (no `unreachable!()` / panic) and unit-tested.
  The upstream Mesh `CurveType` addition landed as
  [mesh-specifications#129](https://github.com/coinbase/mesh-specifications/pull/129);
  Mesh clients that haven't picked it up yet may reject the new value, which
  is accepted.
- **Verification pricing.** Signature verification is charged as gas at
  transaction conversion via `signature_verification_costs:
  EnumMap<SignatureKind, ParameterCost>` on `RuntimeFeesConfig`, fed by the
  `ml_dsa_65_verification_cost` parameter (§6). ed25519/secp256k1 stay 0 for
  backwards compatibility; only ML-DSA-65 carries the extra 100 Ggas charge.
  See "size axis" below for the matching accounting fix.
- **Domain-tag export.** The hash domain tag is public as
  `near_crypto::hash_domain::HashDomainTag::MlDsa65PubkeyV1` (with a public
  `as_bytes()`); `MlDsa65PublicKey::to_public_key_handle()` is the public hash
  helper. Wallets can recompute the on-trie identifier from their own pubkey.
- **Test-loop integration tests.** `test-loop-tests/src/tests/ml_dsa_access_key.rs`
  (full-access and function-call key end-to-end) and
  `ml_dsa_verification_cost.rs` (outer-tx and inner-delegate gas charge) cover
  the protocol-boundary behaviour.
- **View-RPC lookup.** No separate hash lookup endpoint was added.
  `view_access_key` and `view_gas_key_nonces` take the full public key, and
  `view_access_key_list` returns ML-DSA-65 keys as `ml-dsa-65-hash:<bs58>`.
- **Post-quantum accounts.** `0u` universal accounts (protocol version 88)
  can be created with ML-DSA-65 full-access keys, installed from their hashes
  (§4). The account id is derived from the whole state init, not from a single
  key hash.

### Size axis (accounting done, pricing deferred)

`SignedTransaction::get_size()` counts only the inner `Transaction` body, so it
under-counted every ML-DSA-65 tx by its ~3.3 KiB signature - including inside
`combined_transactions_size_limit`, the bound on transaction bytes carried by
the `ChunkStateWitness`. `SignedTransaction::wire_size()` returns the full
borsh length (signature included), and `size_for_limits()` uses it for the
`max_transaction_size` and `combined_transactions_size_limit` gates. The
mempool counts `wire_size()` unconditionally, since it physically buffers the
signature. *Pricing* the extra
size - e.g. a per-wire-byte gas surcharge at conversion time, mirroring the
verify cost - is deferred: the accounting fix closes the witness-honesty gap on
its own, independent of any later pricing decision. A per-byte component on
`AddKey`/`DeleteKey` for the ~1952-byte pubkey they carry on the wire is in the
same deferred bucket.

Action receipts carry the signer's full key in `signer_public_key`, or in
`AuthorizationContext::AccessKey` for `ActionReceiptV3` (introduced in protocol
version 89). For an ML-DSA-65 signer, the `signer_account_pk` host function
returns the 1953-byte borsh-encoded key, and the contract pays the
register-write cost for all 1953 bytes.

## Remaining follow-ups (post-stabilization)

These do not block stabilization and are tracked as follow-up work:

1. **Mirror `show-keys from-pubkey` only accepts full pubkeys.**
    `tools/mirror/src/key_util.rs::map_pub_key` parses a `PublicKey`, so the
    `ml-dsa-65-hash:` form that `view_access_key_list` returns - and that the
    other `show-keys` subcommands print - is rejected. Every other mirror and
    fork-network entry point maps ML-DSA-65 keys via `map_key_handle`.

2. **Wallet/SDK support for the hash form.** Add support for the
   `ml-dsa-65-hash:<bs58>` key format to `near-api-js` and `near-cli-rs`
   (external repos). The RPC side is decided; see "View-RPC lookup" above.
