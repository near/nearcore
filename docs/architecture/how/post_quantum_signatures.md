# Post-Quantum Signatures (ML-DSA-65)

This document captures the load-bearing design decisions and known caveats of
the post-quantum transaction-signature integration. It does not document every
code change; for that, read the stabilization commit (protocol version 85) and
the cross-references below.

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
`ml_dsa_verify` host function. Validator keys, block/chunk signatures, and
implicit-account derivation remain unchanged and are out of scope.

## Key design decisions

### 1. Algorithm and library

- **ML-DSA-65** is the medium of the three FIPS 204 variants (44 / 65 / 87).
  NIST Security Category 3 (~192-bit classical, ~96-bit Grover-equivalent).
  Sizes: pubkey 1952 B, signature 3309 B, raw private key 4032 B.
- Implementation: `aws-lc-rs::unstable::signature::ML_DSA_65`, backed by
  `aws-lc-sys` (AWS-LC). Library was Trail-of-Bits–recommended; per-meeting
  briefing, 2026-05-06.
- The `unstable` cargo feature is required to expose the PQDSA APIs; the gate
  reflects that AWS-LC may evolve these APIs. Pinning a version range is
  acceptable for the initial integration; rebench on every version bump.

### 2. Protocol gating

The feature was initially gated behind `ProtocolFeature::PostQuantumSignatures`
across three admission points:

- Whether ML-DSA-65 is permitted as a transaction signer
  (`core/primitives/src/transaction.rs::check_valid_for_config`).
- Whether `AddKey` may register an ML-DSA-65 access key
  (`runtime/runtime/src/verifier.rs::validate_add_key_action`).
- Whether a `DelegateAction` may carry an ML-DSA-65 inner signer
  (`runtime/runtime/src/verifier.rs::validate_delegate_action`).

Borsh deserialization of `PublicKey::MLDSA65` and `Signature::MLDSA65` is
**not** gated - once a value enters state it must always parse - but the
action-validation gates ensured no ML-DSA-65 value could enter state on a
pre-feature protocol. Practically that means: at the moment of activation
no ML-DSA-65 access keys existed in state, so the runtime doesn't have to
handle a mixed population of "legacy keys we tolerated before the gate
existed" and "keys added under the new rules" - every ML-DSA-65 key in
state was added under the new rules.

### 3. `PublicKey` enum extension and `PublicKeyHandle` split

`PublicKey` gains exactly one new variant - the full pubkey - and uses borsh
tag `2`:

- `PublicKey::MLDSA65(MlDsa65PublicKey)` - full 1952-byte public key. Carried
  in transactions, actions, and any wire format. Used for signature
  verification. Reports `key_type() == KeyType::MLDSA65`.

The hash form does **not** live on `PublicKey`. It lives on a separate
`PublicKeyHandle` enum, which is the type used by the trie-key layer and view-API
responses:

- `PublicKeyHandle::ED25519(ED25519PublicKey)` - borsh tag `0`, byte-identical to
  `PublicKey::ED25519`'s encoding.
- `PublicKeyHandle::SECP256K1(Secp256K1PublicKey)` - borsh tag `1`, byte-identical
  to `PublicKey::SECP256K1`'s encoding.
- `PublicKeyHandle::MlDsa65(MlDsa65PublicKeyHandle)` - borsh tag `3`, 32-byte
  SHA3-256 digest. Appears as a result of parsing a trie key (e.g.
  `view_access_key_list`), in a view request, in the access keys of a
  `UniversalStateInit`, or constructed via `From<&PublicKey>` from a known
  full ML-DSA-65 pubkey. Cannot sign, cannot verify.

The tag spaces are deliberately disjoint across the two types: `PublicKey`
owns `{0, 1, 2}`, `PublicKeyHandle` owns `{0, 1, 3}`. Tag `2` (full ML-DSA-65 key)
is reserved on `PublicKey` and is by construction never written into the
trie; tag `3` (hash) is reserved on `PublicKeyHandle` and never appears on the
wire. This makes "a full ML-DSA-65 key in the trie" and "an ML-DSA-65 hash
in a transaction" both unrepresentable at the type level.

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

Choice of SHA3-256: a 256-bit digest has been decided to be secure enough for
the access-key lookup. The decisive property is that the digest is short enough
to be encoded into a NEAR account id, so the hash can be used directly as an
(implicit) account id. This keeps the door open to creating ML-DSA-65 access
keys for implicit accounts in the future from the account id alone - without
having to carry or store the full 1952-byte pubkey.

Storage impact: an ML-DSA-65 access key occupies 33 bytes in the trie key
portion versus 1953 if stored raw - about a 98% reduction. Storage stake
drops from ~0.0200 NEAR (if stored raw) to ~0.00082 NEAR per full-access key -
identical to an ed25519 key (same 33-byte trie id), a ~24x reduction once the
fixed AccessKey body and per-record overhead (present in both forms) are
counted.

UX consequence: `view_access_key_list` returns `ml-dsa-65-hash:<bs58>` for
ML-DSA-65 entries. Wallets and indexers must know their own pubkey to match
chain entries to known keys. This matches the model already in use for
ETH-style implicit accounts. The requests that name a single key
(`view_access_key`, `view_gas_key_nonces`, `single_access_key_changes`) take
either form in their `public_key` field (a `PublicKeyOrHandle`): the full
pubkey or the `ml-dsa-65-hash:` handle. A node that predates handle support
rejects the handle form as a parse error, so in a sharded RPC pool handles
work reliably only once every node of the pool is upgraded.

Migration is zero, because the trie cannot contain any ML-DSA-65 entry on a
pre-feature protocol - the action-validation gates prevent it.

### 5. Storage usage and fee plumbing

The storage-stake calculation
(`runtime/runtime/src/access_keys.rs::access_key_storage_usage`) and the
gas-key fee helpers (`gas_key_*_fee` in `runtime/runtime/src/config.rs`) use
`PublicKey::trie_id_len()` rather than `PublicKey::len()`:

- `len()` reports the borsh-encoded length (33 / 65 / 1953 across the
  three `PublicKey` variants).
- `trie_id_len()` reports the on-trie length (33 / 65 / **33**).

The two diverge only for `PublicKey::MLDSA65`. Every storage-stake and
trie-byte-priced fee path was updated to call `trie_id_len()`.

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
  verification time. Measured single-core on an Intel Core Ultra 9 185H.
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

- **Validator / staking keys** stay ed25519. A stake action may also carry the
  hash of a validator's ML-DSA-65 key, see §9. `is_valid_staking_key`
  (`core/crypto/src/key_conversion.rs`) still returns false for any ML-DSA-65
  variant.
- **Implicit accounts** (NEAR-style and ETH-style) unchanged. PQ implicit
  accounts are a separate research item.
- **Host functions / on-chain verification primitives**: out of scope for the
  initial transaction-signature integration - `ml_dsa_verify` landed afterwards
  under its own config gate, see §7.
- **ETH wallet contract** (`integration-tests/src/tests/features/wallet_contract.rs`)
  marks ML-DSA-65 unreachable in the AddKey selector path - wallet contracts
  are explicitly ed25519/secp256k1.

### 9. Hybrid staking key (nightly, `PostQuantumCheckpoints`)

A stake action can carry an Ed25519 key together with the hash of a validator's
ML-DSA-65 key. Staking pools cannot be upgraded, so the pair travels in the
encoding of a SECP256K1 public key (tag `1`, 64 bytes), which was never a valid
staking key: the 32 bytes of the Ed25519 key, then the 32-byte hash
(`MlDsa65PublicKey::to_public_key_handle`).

- `StakeAction.public_key` is a `StakingKey` (`core/crypto/src/staking_key.rs`).
  Its borsh, serde and JSON schema encodings are those of `PublicKey`, and the
  conversion to and from it is lossless, so transaction hashes and RPC views do
  not change. Decoding accepts everything `PublicKey` accepts, so an unsuitable
  key is still rejected by action validation, not by deserialization.
- `promise_batch_action_stake` is unchanged. It already accepted a SECP256K1
  key, and only action validation rejected it.
- Before `PostQuantumCheckpoints` a hybrid key is rejected with the same
  `UnsuitableStakingKey` error as before, carrying the SECP256K1 key. The error
  is part of old receipt outcomes. From the feature on, the Ed25519 half has to
  pass `is_valid_ed25519_staking_key`. The hash is not checked.
- A real SECP256K1 key has the same encoding and stays invalid, with the same
  error. About 1 in 16 of them would otherwise pass, because their first half
  is a valid Ed25519 key. They are told apart by the curve: the 64 bytes of a
  real key are a point of secp256k1, and those of a hybrid key are not, except
  with probability about 2^-256. `StakingKey::from` makes such a key
  `Unsupported`.
- A hybrid key makes a `ValidatorStake::V2` proposal, which is the Ed25519 key,
  the stake and the hash. An Ed25519 key still makes a `V1` one, so nothing
  changes for validators without a hash. Nothing signs with the hash yet.
- The proposal goes through the chunk header, `BlockInfo` and `EpochInfo`
  unchanged, and a validator that does not stake again keeps its hash in the
  next epoch. Staking again with an Ed25519 key drops it.
- `next_bp_hash` is computed from the borsh encoding of `ValidatorStake`, so it
  covers the hashes. That makes them part of the epoch sync proof.
  `ValidatorStakeView::V2` carries the hash, so a light client can still
  recompute the hash of `next_bps`.

## Caveats

1. **Borsh tag 2 is irreversibly assigned to `PublicKey::MLDSA65`** and
   tag 3 to `PublicKeyHandle::MlDsa65`. Once any block on a network has
   accepted an ML-DSA-65 transaction or AddKey, the tag-2 → full-pubkey and
   tag-3 → hash decodings are part of the chain's history.

2. **`PublicKey::trie_id_len()` is a new contract** that all
   storage-cost code must respect. Callers that still use `len()` for
   trie-storage costing will misprice ML-DSA-65 keys by ~1900 bytes.

3. **The `unstable` cargo feature on `aws-lc-rs`.** Reaching for ML-DSA APIs
   requires it. We don't know the API stability commitment; rebench on each
   version bump and consider pinning.

4. **Variable-time verify**: bounded but real. Gas pricing must cover the
   worst-case observed verify, not the average - this applies to both
   `ml_dsa_65_verification_cost` (§6) and `wasm_ml_dsa_verify_base` (§7).

5. **`view_access_key_list` returns hashes, not pubkeys**, for ML-DSA-65
   entries. Public-facing wallets/explorers need to know their own pubkey to
   reconcile.

6. **`Bs58` helper now allocates** (was stack-bounded to 96 bytes via
   `debug_assert!`). ML-DSA-65 pubkeys/signatures exceed that bound by
   ~20×; the dynamic allocation is necessary. ed25519/secp256k1 display
   paths still hit the heap once each but the impact is negligible.

7. **The hash form is structurally separated from the wire form.** The
   trie returns a `PublicKeyHandle::MlDsa65`, which is a distinct type from
   `PublicKey`; `Signature::verify` cannot even be expressed against a
   `PublicKeyHandle`. Code paths that fetch an access key from state and then
   want to verify a signature against it must obtain the full pubkey from
   the wire (the transaction or action carries it).

8. **Schema hash cascade.** Adding the new variants to `PublicKey` and
   `Signature` changed their `ProtocolSchema` hashes, which cascaded to
   every containing type (`Transaction`, `Action`, `Receipt`, etc.).
   `res/protocol_schema.toml` was regenerated when the variants were
   introduced; stabilization changes only protocol-version numbers, not
   type structure, so it needed no further schema update (the schema check
   reports no changes).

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

## Remaining follow-ups (post-stabilization)

These do not block stabilization and are tracked as follow-up work:

1. **Mirror `show-keys from-pubkey` only accepts full pubkeys.**
    `tools/mirror/src/key_util.rs::map_pub_key` parses a `PublicKey`, so the
    `ml-dsa-65-hash:` form that `view_access_key_list` returns - and that the
    other `show-keys` subcommands print - is rejected. Every other mirror and
    fork-network entry point maps ML-DSA-65 keys via `map_key_handle`.

2. **Wallet/SDK story for the view-RPC change.** Add the
   `near-api-js`/`near-cli-rs` side of the change (external repos) and
   document the hash format. The view requests keep everything inside the
   `public_key` field with the new prefix, there is no separate endpoint.
   `near-jsonrpc-client-rs` reads the key out of the `query` "access key ...
   does not exist while viewing" message as a `PublicKey` and has to accept
   the handle there too.

3. **Implicit-account derivation for PQ keys.** Briefing's open question (1).
    Not part of this feature, but the access-key hashing here has set the
    precedent (SHA3-256, domain-separated) that implicit-account derivation
    should probably follow.
