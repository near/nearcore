# Post-Quantum Signatures (ML-DSA-65)

<!-- cspell:ignore crockford -->

This document captures the main design decisions and known caveats of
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
NOT deprecated. ML-DSA-65 is accepted in transactions and as access keys.

Contracts can also verify ML-DSA-65 signatures on-chain through the
`ml_dsa_verify` host function (§6).

Scope of the integration: transaction signing, access keys, and the
`ml_dsa_verify` host function. Block/chunk signatures remain unchanged and are
out of scope. NEAR-style and ETH-style implicit accounts are also unchanged.
`0u` universal accounts (see
[#16096](https://github.com/near/nearcore/issues/16096)) can be created with
ML-DSA-65 full-access keys already installed (§3). Validator keys are unchanged
too, apart from the nightly hybrid staking key (§9) and the ML-DSA key on the
validator node (§10), which nothing signs with yet.

## Key design decisions

### 1. Algorithm and library

- **ML-DSA-65** is the medium of the three FIPS 204 variants (44 / 65 / 87).
  NIST Security Category 3 (~192-bit classical, ~96-bit Grover-equivalent).
  Sizes: pubkey 1952 B, signature 3309 B, raw private key 4032 B.
- Implementation: `aws_lc_rs::signature::ML_DSA_65` from `aws-lc-rs`, backed
  by `aws-lc-sys` (AWS-LC). nearcore uses the crate's default features. The
  library was recommended by Trail of Bits.
- The workspace `Cargo.toml` specifies `aws-lc-rs = "1.18.2"`, which allows
  any compatible 1.x release. A `Cargo.lock` update alone can therefore change
  the locked version. Rerun the ML-DSA-65 benchmarks whenever the locked version changes.

### 2. `PublicKey` enum extension and `PublicKeyHandle` split

`PublicKey` gains exactly one new variant - the full pubkey - and uses borsh
tag `2`:

- `PublicKey::MLDSA65(MlDsa65PublicKey)` - full 1952-byte public key. Carried
  in transactions, actions, and any wire format. Used for signature
  verification. Reports `key_type() == KeyType::MLDSA65`.

The hash form does **not** live on `PublicKey`. It lives on a separate
`PublicKeyHandle` enum, which is the type used by the trie-key layer, view-API
responses and the state init of `0u` accounts (§3):

- `PublicKeyHandle::ED25519(ED25519PublicKey)` - borsh tag `0`, byte-identical to
  `PublicKey::ED25519`'s encoding.
- `PublicKeyHandle::SECP256K1(Secp256K1PublicKey)` - borsh tag `1`, byte-identical
  to `PublicKey::SECP256K1`'s encoding.
- `PublicKeyHandle::MlDsa65(MlDsa65PublicKeyHandle)` - borsh tag `3` (named
  `KeyTag::MlDsa65Hash` in the code), holding a 32-byte SHA3-256 digest. It
  comes from parsing a trie key (e.g. `view_access_key_list`), from a view
  request, from `From<&PublicKey>` on a known full ML-DSA-65 pubkey, or from
  decoding a `0u` account's state init. It cannot sign and cannot verify.

The tag spaces are deliberately disjoint across the two types: `PublicKey`
owns `{0, 1, 2}`, `PublicKeyHandle` owns `{0, 1, 3}`. Tag `2` (full ML-DSA-65 key)
is reserved on `PublicKey` and is by construction never written into the
trie; tag `3` (hash) is reserved on `PublicKeyHandle` and never decodes as a
`PublicKey`. This makes "a full ML-DSA-65 key in the trie" and "an ML-DSA-65
hash used as a signing key" both unrepresentable at the type level.

A `UniversalStateInit` action or an `EccTransaction` (an external contract
call, which has no signer, public key, nonce or signature) can carry a state
init whose full-access keys are `PublicKeyHandle` values. So the hash form also
appears in transactions and receipts.

Boxed inner storage (`Box<[u8; 1952]>`, `Box<[u8; 3309]>`, `Box<[u8; 4032]>`)
is mandatory: an inline-sized variant would inflate every `PublicKey` /
`Signature` / `SecretKey` to ~2 KiB everywhere it is held.

### 3. Trie-storage hashing

ML-DSA-65 access keys are stored **by hash, not by pubkey**. The trie-key
encoding for an `AccessKey` entry is:

| variant    | encoding (after column + account id)                                 |
|------------|----------------------------------------------------------------------|
| ED25519    | `[tag=0] \|\| 32-byte raw pubkey`                                    |
| SECP256K1  | `[tag=1] \|\| 64-byte raw pubkey`                                    |
| ML-DSA-65  | `[tag=3] \|\| sha3_256(domain_tag \|\| raw_pubkey)` (33 bytes total) |

Domain tag: `b"near:ml-dsa-65-pubkey-hash:v1"`, hashed before the pubkey
bytes. Prevents collisions with other SHA-3 uses in the protocol. The tag is
public as `near_crypto::hash_domain::HashDomainTag::MlDsa65PubkeyV1`, and
`MlDsa65PublicKey::to_public_key_handle()` computes the hash, so wallets can
compute the on-trie identifier from their own pubkey.

SHA3-256 was chosen because a 256-bit digest is secure enough for the
access-key lookup. A short digest also lets a key be named without its full
1952-byte pubkey.

`0u` universal accounts use the short digest to name
keys. A `0u` account is created from a state init (`UniversalStateInit`): the
account's initial contract code, storage and full-access keys. The state init
lists those keys as `PublicKeyHandle` values, so an ML-DSA-65 key is installed
from its hash alone (`runtime/runtime/src/universal_account_id.rs`). The
account id is not the key hash. It is `0u` followed by the Crockford base32
encoding of the SHA3-256 of the raw state-init bytes. So the account id depends
on every key, the code and the data in the state init. Any account can also
add an ML-DSA-65 key with `AddKey`.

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

### 4. Storage usage and fee plumbing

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
fee of those two actions and of adding a gas key. Two cases currently use the
wrong length:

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

### 5. Variable-time verify

ML-DSA verify is variable-time (rejection sampling on signature generation
sets up patterns that show as small variance on verify).

- Concrete verify-time distribution from benches at
  `core/crypto/benches/{signatures.rs, verify_distribution.rs,
  ml_dsa_worst_case.rs}`: mean ≈ 80 µs (vs ~32 µs ed25519); the tail
  (p99.9 ≈ 170 µs, p99.99+ up to ~1.3 ms) is OS scheduling noise, not
  signature content - **verified by benchmark**: verify time is flat across
  all signature hint-weights (and a single fixed signature reproduces the
  whole distribution), so no maliciously-crafted signature can blow up
  verification time.
- Pricing: charged as **gas at transaction conversion** via the
  `ml_dsa_65_verification_cost` runtime parameter (100 Ggas - the extra
  verification cost of ML-DSA-65 over the classical schemes: ~2x the measured
  ~50 µs mean difference at the 1 Tgas/s calibration target, leaving tail
  headroom). The charge is added to the transaction's *burnt* gas (per
  signature, including each `Delegate` action's inner signer), so it raises
  what the signer pays to buy the transaction but never the gas available to
  the resulting receipts; in-contract cross-contract calls are unaffected.
  `RuntimeFeesConfig` holds the charge per scheme in
  `signature_verification_costs: EnumMap<SignatureKind, ParameterCost>`.
  ed25519 and secp256k1 cost 0 there; only ML-DSA-65 has the extra charge.
  Pricing assumes no AVX2, which nodes are not required to have.
- Compute for a `Delegate` action's inner signature. Compute is counted
  against each shard's per-chunk compute limit, separately from gas. The inner
  signature is verified in `apply_delegate_action`, on the shard of the outer
  transaction's receiver, which is the delegate action's sender. Currently, its
  verification compute is counted on the shard of the outer
  transaction's signer (the relayer), when the transaction is converted to a
  receipt. The verification gas is burnt at that conversion. A nightly-only
  protocol feature, `FixMlDsaCostCharging` (protocol version 157), counts the
  compute on the receiver's shard instead. It is not part of any release.

### 6. `ml_dsa_verify` host function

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

### 7. Out-of-scope (and why)

- **Validator / staking keys** stay ed25519. A stake action may also carry the
  hash of a validator's ML-DSA-65 key, see §9. `is_valid_staking_key`
  (`core/crypto/src/key_conversion.rs`) still returns false for any ML-DSA-65
  variant.
- **Implicit accounts**: NEAR-style and ETH-style implicit accounts are unchanged,
  because their ids come from an ed25519 or secp256k1 key. The post-quantum
  implicit account is the `0u` universal account, whose id comes from a state
  init that can hold ML-DSA-65 keys (§3).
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

### 10. ML-DSA key on the validator node

The validator node can hold the ML-DSA-65 key whose hash its hybrid staking key
carries. Nothing signs with it yet. Only registering the hash is nightly
(`PostQuantumCheckpoints`). Loading the key and the check below do not depend on
it, so on a build without it, a node with a key file warns once per epoch that
no hash is registered.

- `ValidatorSigner` holds the key, a `PqSigner` that only accepts an ML-DSA-65
  key, next to the Ed25519 one (`pq_public_key`, `pq_key_hash`, `sign_pq`). The
  Ed25519 key keeps every role, including the VRF. The debug output, which goes
  to logs and to a label of a config metric, shows the ML-DSA key by its hash
  (`ml-dsa-65-hash:<base58>`).
- The key is read from `validator_pq_key.json` (`validator_pq_key_file` in
  `config.json`), a key file like `validator_key.json`, at start and at each
  config reload. A missing file is normal. An undecodable file, or one with a
  key of another kind, is skipped with a warning, and never stops the node or
  cancels a reload. The file is ignored without a validator key file.
- Once per epoch, together with the Ed25519 key check
  (`Client::check_validator_key_on_new_head`), the node compares the hash of its
  ML-DSA key with `ValidatorStake::pq_key_hash` in its entry in the head's
  epoch. If they differ, or only one side has a hash, it logs a warning with
  both hashes (`current_validators` and `next_validators` of the `validators`
  RPC response do not show the registered one) and runs on. Unlike an Ed25519
  mismatch, this never panics.
- `neard init-validator-pq-key` creates the file and prints the hybrid staking
  key for the pool owner to set in the staking pool contract: the Ed25519 key
  from `validator_key.json` (or from `--validator-key-file`) followed by the
  hash of the ML-DSA key, as a `secp256k1:` string (§9). The new file gets the
  account id of the validator key. An existing file is left untouched, with a
  warning on stderr, and the command prints the staking key for its key.
  `--force` replaces the file. Only the staking key goes to stdout.
- Not covered: holding the old and the new key while a validator changes its
  key, and a warning that the registered hash changes in the next epoch.

## Caveats

1. **Borsh tag 2 is irreversibly assigned to `PublicKey::MLDSA65`** and
   tag 3 to `PublicKeyHandle::MlDsa65`. Once any block on a network has
   accepted an ML-DSA-65 transaction or AddKey, the tag-2 → full-pubkey and
   tag-3 → hash decodings are part of the chain's history.

2. **`PublicKey::trie_id_len()` is a new contract** that all storage-cost code
   must respect. Callers that use `len()` for trie-storage costing misprice
   ML-DSA-65 keys by ~1900 bytes. Two gas-key fees currently use the wrong
   length; see §4.

3. **Variable-time verify**: bounded but real. Gas pricing must cover the
   worst-case observed verify, not the average - this applies to both
   `ml_dsa_65_verification_cost` (§5) and `wasm_ml_dsa_verify_base` (§6).

4. **`Bs58` helper allocates on the heap.** ML-DSA-65 pubkeys and signatures
   are too large for a fixed 96-byte stack buffer.

5. **`view_access_key_list` returns hashes, not pubkeys**, for ML-DSA-65
   entries (§3).

## Transaction size

`SignedTransaction::get_size()` counts only the inner `Transaction` body.
`SignedTransaction::wire_size()` returns the full borsh length, signature
included, and `size_for_limits()` uses it for the `max_transaction_size` and
`combined_transactions_size_limit` checks. `combined_transactions_size_limit`
bounds the transaction bytes in the `ChunkStateWitness`. The mempool also
counts `wire_size()`.

Pricing the extra size, for example a per-byte gas charge at conversion time
like the verification cost, is deferred. Counting `wire_size()` in the limits
already keeps the witness size correct without it. `AddKey` and `DeleteKey`
also have no per-byte charge for the ~1952-byte pubkey they carry.

Action receipts carry the signer's full key in `signer_public_key`, or in
`AuthorizationContext::AccessKey` for `ActionReceiptV3`. For an ML-DSA-65
signer, the `signer_account_pk` host function returns the 1953-byte
borsh-encoded key, and the contract pays the register-write cost for all 1953
bytes.

## Known gaps

1. **Mirror `show-keys from-pubkey` only accepts full pubkeys.**
    `tools/mirror/src/key_util.rs::map_pub_key` parses a `PublicKey`, so the
    `ml-dsa-65-hash:` form that `view_access_key_list` returns - and that the
    other `show-keys` subcommands print - is rejected. Every other mirror and
    fork-network entry point maps ML-DSA-65 keys via `map_key_handle`.

2. **Wallet/SDK support for the hash form.** Add support for the
   `ml-dsa-65-hash:<bs58>` key format to `near-api-js` and `near-cli-rs`
   (external repos). The RPC format is described in §3.
   `near-jsonrpc-client-rs` reads the key out of the `query` "access key ...
   does not exist while viewing" message as a `PublicKey` and has to accept
   the handle there too.
