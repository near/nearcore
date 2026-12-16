# Dynamic Resharding - Feature Summary

## 1. Overview

Dynamic resharding is a protocol-level feature for the NEAR blockchain that enables automatic splitting of shards based on runtime state size, without requiring a protocol upgrade. It replaces the legacy "static resharding" approach where shard layout changes were hard-coded into specific protocol versions.

The feature stabilized at protocol version 85 and is unconditionally enabled since the current `MIN_SUPPORTED_PROTOCOL_VERSION`.

### Key Design Principles

- **One split per epoch**: At most one shard can be split per epoch boundary. The shard with the largest memory usage (or a forced shard) is selected.
- **Two-epoch delay**: A split proposed at the end of epoch N takes effect in epoch N+2, giving the network one full epoch (N+1) to prepare (state migration, validator reassignment, etc.).
- **Per-epoch shard layout**: With dynamic resharding, the shard layout is stored in `EpochInfo` rather than being derived from the protocol version via `EpochConfig`. This allows different epochs at the same protocol version to have different shard layouts.
- **Backwards-compatible**: The system supports a `ShardLayoutConfig` enum that is either `Static` (legacy) or `Dynamic`, allowing gradual migration.
- **Deterministic**: The split algorithm is deterministic and reproducible from state witnesses (recorded trie storage), which is critical for stateless validation.

### High-Level Data Flow

```
[Chunk Application]
    |
    v
compute_proposed_split() -- runtime checks memory thresholds, runs find_trie_split()
    |
    v
[ChunkExtra.proposed_split] -- persisted in local storage
    |
    v
[ShardChunkHeaderInnerV5.proposed_split] -- embedded in chunk header, broadcast to network
    |
    v
[Block Production - last block of epoch]
    |
    v
get_upcoming_shard_split() -- collects proposals from chunk headers, picks the best
    |
    v
[BlockHeaderInnerRestV6.shard_split] -- embedded in block header
    |
    v
[EpochManager::finalize_epoch()]
    |
    v
next_next_shard_layout() -- derives ShardLayoutV3 for epoch N+2
    |
    v
[EpochInfoV5.shard_layout] -- new layout stored in epoch info for epoch N+2
```

---

## 2. Abstract Logic Description

### 2.1 Finding the Optimal Split Point

The core problem: given a shard's state trie, find an account ID boundary that divides the trie into two roughly equal halves by memory usage.

NEAR's state trie is a Merkle-Patricia trie with 16-ary branching. Each node stores a cumulative `memory_usage` value for its entire subtree. The trie has many "column" subtrees sharing a common root, each identified by the first byte of the key (see `trie_key::col`). Of these, only four use account ID as key or key prefix, which makes them relevant to the split algorithm (since shards are split by account ID boundaries):
- **ACCOUNT** (column 0) -- account records
- **CONTRACT_CODE** (column 1) -- WASM contract code
- **ACCESS_KEY** (column 2) -- access keys
- **CONTRACT_DATA** (column 9) -- contract key-value storage

The remaining columns (delayed receipts, buffered receipts, promise yields, etc.) store shard-global state not keyed by account ID, so they are not considered by the split search.

The algorithm descends through the four account-keyed subtrees simultaneously, performing a greedy binary-search-like traversal:

1. At each branch node, aggregate children memory usage across all four subtrees.
2. Compute a threshold (`total_memory / 2 - left_memory`).
3. Find the "middle child" -- the nibble where the cumulative sum first exceeds the threshold.
4. Descend into the middle child across all subtrees.
5. At each position, evaluate two split candidates:
   - **Split A**: Use the current path as the boundary (middle memory goes to the right shard).
   - **Split B**: Append "-0" to the current path (the current account's own data + attached data goes to the left, child accounts go to the right). This handles "big middle accounts" -- accounts with large contracts or many data entries.
6. Keep track of the best split seen so far (lowest `mem_diff = |left_memory - right_memory|`).
7. Stop when the ACCOUNT subtree reaches a leaf or when further descent cannot improve the split.

The algorithm enforces that the resulting boundary account ID is valid: at least 2 bytes long and composed of valid UTF-8 bytes. If the natural descent terminates too early, it force-descends into the first available child until the minimum path length is met.

### 2.2 Proposing a Shard Split

Near the end of each epoch, during chunk application, the runtime checks whether a shard should be split. The check is skipped for blocks that are not near the epoch boundary (using `is_next_block_possibly_last_in_epoch`) and when the resharding cooldown has not elapsed (`can_reshard`). The decision logic has the following priority:

1. **Max shard count check** (highest priority): If `num_shards >= max_number_of_shards`, no split. This overrides everything, including force-split.
2. **Force split**: If the shard is in `force_split_shards`, split it regardless of memory thresholds.
3. **Block split**: If the shard is in `block_split_shards`, do not split regardless of thresholds.
4. **Threshold checks**: If `total_mem_usage >= memory_usage_threshold`, compute the split. If both children would have at least `min_child_memory_usage`, propose the split.

The result (`Option<TrieSplit>`) is stored in `ChunkExtra` and embedded in the chunk header (`ShardChunkHeaderInnerV5.proposed_split`).

Under SPICE, only the chunks of the epoch's first block run the check, and the result stays in `ChunkExtra`: SPICE chunk headers carry no proposed split. The epoch's last block chooses from the first block's certified execution results (`SpiceCoreReader::shard_split_for_next_block`) and checks the cooldown there. The first block is certified by then, since SPICE ends an epoch only at a block whose last certified block is in the same epoch.

### 2.3 Selecting the Split at Epoch Boundary

At the last block of each epoch, the block producer:

1. Collects `proposed_split` values from all chunk headers in the block.
2. Calls `get_upcoming_shard_split()` which:
   - Checks if dynamic resharding is enabled (via `ShardLayoutConfig::Dynamic`).
   - Checks the resharding cooldown (`can_reshard()` -- verifies `epoch_height - last_resharding >= min_epochs_between_resharding`). `min_epochs_between_resharding` must be `> 0`: allowing back-to-back reshardings is unsafe because a freshly-created child shard would inherit `proposed_split` from the parent's final chunk while its own first chunk freshly computes `proposed_split = None`, triggering `InvalidChunkHeaderShardSplit`.
   - Calls `pick_shard_to_split()` to select the winning shard: forced shards have priority, otherwise the shard with highest `total_memory()` wins.
3. Embeds the result as `shard_split: Option<(ShardId, AccountId)>` in `BlockHeaderInnerRestV6`.

### 2.4 Deriving the New Shard Layout

During `EpochManager::finalize_epoch()`, when finalizing epoch N:

1. Read `block_info.shard_split()` from the last block of epoch N.
2. Call `next_next_shard_layout()` which has four phases:
   - **SPICE activation**: If epoch N+2 activates SPICE, carry forward the existing layout: no split takes effect at the activation, because the execution results of the last block before it are synthesized without SPICE, with no congestion info for the children and receipt proofs that name them. A static layout due then takes effect an epoch later, and a dynamic split is chosen again.
   - **Static fallback**: If the next-next epoch config has a static layout, use it (backward compat).
   - **Transitional**: If the current epoch doesn't have dynamic resharding enabled, carry forward the existing layout.
   - **Dynamic**: If a split is present, call `ShardLayout::derive_v3()` to create a new `ShardLayoutV3`.
3. Store the resulting layout in `EpochInfoV5.shard_layout` for epoch N+2.

When bootstrapping from a legacy layout (V1 or V2), the system reconstructs the split history by calling `get_shard_layout_history()` to retrieve all historical layouts, then uses `ShardLayoutV3::derive_with_layout_history()` to build a V3 layout with full ancestor tracking.

### 2.5 Validation

Both `proposed_split` and `shard_split` are validated to prevent forging:

- **Chunk header validation**: During state witness validation, the `proposed_split` in the received chunk header is compared against the locally-computed `ChunkExtra.proposed_split()`. Mismatch produces `InvalidChunkHeaderShardSplit`.
- **Block header validation**: During block processing, the `shard_split` in the block header is recomputed by calling `get_upcoming_shard_split()` with the block's chunk headers. Mismatch produces `InvalidBlockHeaderShardSplit`.

### 2.6 Validator Assignment Across Resharding

Stabilized at protocol version 85 (together with dynamic resharding itself). `EpochManager::finalize_epoch()` calls `AssignmentStrategy::select(prev_layout, new_layout)` which picks one of:

- **`CarryOver`**: layouts equal — copy the prev assignment by `ShardIndex`.
- **`StickyResharding`**: `new_layout` is derived from `prev_layout` — preserve the prev assignment by `ShardId`. Unchanged shards keep their chunk producers; a parent that splits has its producers distributed across its children via greedy stake-balanced bin-packing (`bin_pack_into_children` in `chain/epoch-manager/src/shard_assignment/sticky_resharding.rs`).
- **`Fresh`**: fallback when sticky construction fails (e.g. non-derived layouts in tests).

The strategy is built once in `select` (validating the prev->new shard-id mapping) and consumed by `assign_chunk_producers_to_shards`. On a sticky-resharding epoch the per-epoch `chunk_producer_assignment_changes_limit` is raised to `num_chunk_producers / num_shards` so freshly split children can reach target population in one go rather than being chronically understaffed.

Limitations:

- Only single-parent splits are supported. Shard merges would require carrying multiple parents' producers into one child and are not yet implemented.
- When `num_chunk_producers < min_validators_per_shard * num_shards`, the assignment falls into `assign_to_satisfy_shards`, which round-robins producers across shards with repeats. Sticky-by-id does not hold in that regime; production configurations (`min=1`, validator counts >> shard counts) preclude this in practice.

---

## 3. New and Modified Data Structures

- **`TrieSplit`** (`core/primitives/src/trie_split.rs`) -- Result of finding the optimal split point: boundary account and left/right memory usage. Stored in chunk headers and `ChunkExtra`.

- **`ShardLayoutV3`** (`core/primitives/src/shard_layout/v3.rs`) -- New shard layout version for dynamic resharding. Unlike V2, stores the full cumulative split history and a derived ancestor map enabling O(1) shard tracking.

- **`DynamicReshardingConfig`** (`core/primitives/src/epoch_manager.rs`) -- Resharding parameters (thresholds, limits, force/block lists). Stored in `EpochConfig`.

- **`ShardLayoutConfig`** (`core/primitives/src/epoch_manager.rs`) -- Enum replacing the old `shard_layout` field in `EpochConfig`. Either `Static` (layout defined inline) or `Dynamic` (layout managed at runtime via `DynamicReshardingConfig`).

- **`EpochInfoV5`** (`core/primitives/src/epoch_info.rs`) -- Adds `shard_layout` and `last_resharding` fields, making `EpochInfo` the authoritative source of shard layouts instead of `EpochConfig`.

- **`BlockHeaderInnerRestV6`** (`core/primitives/src/block_header.rs`) -- Adds `shard_split: Option<(ShardId, AccountId)>`, set only for the last block of an epoch. Also removes deprecated challenge fields.

- **`ShardChunkHeaderInnerV5`** (`core/primitives/src/sharding/shard_chunk_header_inner.rs`) -- Adds `proposed_split: Option<TrieSplit>`, set during chunk application.

- **`BlockInfoV4`** (`core/primitives/src/epoch_block_info.rs`) -- Adds `shard_split`, propagated from the block header. Removes deprecated `slashed` map.

- **`ChunkExtraV5`** (`core/primitives/src/types.rs`) -- Adds `proposed_split: Option<TrieSplit>`, used to validate incoming chunk headers.

- **`FindSplitError`** (`core/store/src/trie/split.rs`) -- Error type for the trie split algorithm.

---

## 4. Key Functions

### Trie split (`core/store/src/trie/split.rs`)

- **`find_trie_split`** -- Public entry point. Dispatches to memtrie or disk trie path, creates a `TrieDescent`, and runs `find_mem_usage_split()`.
- **`total_mem_usage`** -- Returns the trie root's `memory_usage` field. Used as a quick threshold check before the more expensive split computation.
- **`TrieDescent::find_mem_usage_split`** -- Core algorithm loop. At each step, descends into the "middle child" across all four subtrees, evaluates two split candidates (direct boundary vs. "-0" suffix), and tracks the best split found.
- **`TrieDescent::best_split_at_current_path`** -- Evaluates the two split candidates at the current position (Split A: boundary as-is; Split B: boundary + "-0" suffix to push a big account to the left). Returns whichever has lower `mem_diff`.

### Runtime (`chain/chain/src/runtime/mod.rs`)

- **`NightshadeRuntime::compute_proposed_split`** -- Called during `apply_transactions`. Checks if the next block could be the last of the epoch (`is_next_block_possibly_last_in_epoch`), checks the resharding cooldown (`can_reshard`), then delegates to `check_dynamic_resharding`. Under SPICE, both checks are replaced by checking that the block is the epoch's first (`is_next_block_epoch_start`).
- **`check_dynamic_resharding`** -- Module-level function implementing the threshold-based decision logic (max shards, force/block lists, memory threshold, min child size).

### Epoch Manager (`chain/epoch-manager/src/lib.rs`)

- **`get_upcoming_shard_split`** -- Called during block production and block validation. Collects `proposed_split` values from chunk headers, checks resharding cooldown, calls `pick_shard_to_split` to select the winner.
- **`next_next_shard_layout`** -- Called during `finalize_epoch`. Four-phase logic: SPICE activation (no split), static fallback, transitional (dynamic not yet active), and dynamic (derive new V3 layout from `block_info.shard_split()`).
- **`can_reshard`** -- O(1) check using `EpochInfoV5::last_resharding`. Returns whether enough epochs have passed since the last resharding.
- **`pick_shard_to_split`** -- Pure function: picks from `force_split_shards` first, then falls back to highest `total_memory()`.
- **`get_shard_layout`** -- Single source of truth for shard layouts. Checks `EpochInfo::shard_layout()` first (V5+), falls back to `EpochConfig::static_shard_layout()` for older versions.
- **`get_shard_layout_history`** -- Collects all distinct static shard layouts across protocol versions (newest to oldest). Used for bootstrapping V3 from V1/V2.
- **`is_produced_block_last_in_epoch`** -- Like `is_next_block_epoch_start`, but works for blocks not yet in the store. Used during block production to decide whether to include `shard_split`.
- **`is_next_block_possibly_last_in_epoch`** -- Conservative variant of `is_produced_block_last_in_epoch` that checks if the *next* block (one ahead of the one being produced) could be the last of the epoch. May produce false positives but never false negatives. Used by `compute_proposed_split` because the proposed split computed at block H appears in chunk headers at block H+1.

### Validation (`chain/chain/src/validate.rs`)

- **`validate_chunk_with_chunk_extra_and_receipts_root`** -- Extended to compare `chunk_header.proposed_split()` against `prev_chunk_extra.proposed_split()`. Prevents chunk producers from forging the field.
- **`validate_block_shard_split`** -- Recomputes `shard_split` from chunk headers via `get_upcoming_shard_split()` and compares against the block header value. Prevents block producers from forging the field.

### Shard Layout Derivation (`core/primitives/src/shard_layout/v3.rs`)

- **`ShardLayoutV3::derive`** -- Derives a new V3 layout by splitting one shard. Inserts new boundary account, allocates two new shard IDs (`max + 1`, `max + 2`), updates the split map.
- **`ShardLayoutV3::derive_with_layout_history`** -- Same as `derive` but for bootstrapping from V1/V2 layouts. Reconstructs the split history from a sequence of historical layouts.
- **`build_shard_split_map`** -- Builds cumulative `ShardsSplitMapV3` from a layout history by iterating `windows(2)` and extracting parent-child relationships.

---

## 5. Key Differences Between Static and Dynamic Resharding

| Aspect | Static Resharding | Dynamic Resharding |
|--------|------------------|--------------------|
| **Shard layout source** | `EpochConfig.shard_layout` (determined by protocol version) | `EpochInfo.shard_layout` (stored per-epoch in V5) |
| **When layout changes** | Only on protocol version upgrade | Automatically at epoch boundaries based on trie memory usage |
| **Layout version** | V0, V1, or V2 | V3 (with cumulative split history) |
| **Config type** | `ShardLayoutConfig::Static { shard_layout }` | `ShardLayoutConfig::Dynamic { dynamic_resharding_config }` |
| **Split history** | V2 stores only the most recent split map | V3 stores full cumulative split history + ancestor maps |
| **EpochInfo version** | V4 or earlier | V5 (adds `shard_layout` and `last_resharding` fields) |
| **Block header** | V5 (with deprecated challenges fields) | V6 (adds `shard_split`, removes challenges) |
| **Chunk header** | V4 | V5 (adds `proposed_split: Option<TrieSplit>`) |
| **BlockInfo** | V3 (with deprecated `slashed` map) | V4 (adds `shard_split`, removes `slashed`) |
| **ChunkExtra** | V4 | V5 (adds `proposed_split`) |
| **Shard tracking** | Iterate through protocol versions comparing layouts | O(1) lookup via `ShardLayoutV3::ancestor_uids()` |
| **Resharding cooldown** | N/A | `EpochInfoV5::last_resharding` enables O(1) check |
| **Shard count** | Fixed per protocol version | Bounded by `max_number_of_shards` |
| **Thread pool sizing** | Based on `shard_layout.num_shards()` | Based on `max_number_of_shards` (conservative upper bound) |

### Migration Path

When the network first enables dynamic resharding (transitioning from static to dynamic):
1. The current shard layout (V2) cannot directly become V3 because V2 lacks cumulative split history.
2. `ShardLayoutV3::derive_with_layout_history()` is called, which uses `EpochManager::get_shard_layout_history()` to reconstruct the split history from all historical layouts.
3. `build_shard_split_map()` processes the layout history (newest to oldest, `windows(2)`) to extract parent-child relationships from V2+ layouts.
4. The resulting V3 layout has full ancestor tracking and is ready for further dynamic splits.

---

## 6. Memtrie Pre-loading for Dynamic Resharding

The parent shard's memtrie must be loaded when resharding executes (checked at `chain/chain/src/resharding/manager.rs`). Loading takes ~30 seconds, but we have an entire epoch (~12 hours on mainnet) between when the decision is known and when resharding executes. The pre-loading mechanism handles this with background loading:

### Timeline

- **Epoch N, last block**: `shard_split` embedded in block header.
- **Epoch N -> N+1 boundary**: `finalize_epoch()` creates EpochInfo for epoch N+2 with new shard layout. At this point, `postprocess_ready_block()` in `chain/chain/src/chain.rs` detects the layout change via `maybe_start_memtrie_preload_for_resharding()` and starts a background thread to load the parent shard's memtrie from flat storage.
- **Epoch N+1, early blocks**: The background thread completes loading (typically ~30s). On the next call to `try_finalize_background_memtrie_loading()` (which runs in `postprocess_ready_block()` on every block), the loaded memtrie is received from the background thread, delta catch-up is applied to bring it up to date, and it's inserted into the active memtries map.

### Key implementation details

- **Background task**: Uses `AsyncComputationSpawner` + `crossbeam::channel::bounded(1)` to run the load as a background task. In production this runs on a separate thread; in test-loop tests it runs deterministically via `TestLoopAsyncComputationSpawner`. The spawner is passed to `spawn_background_memtrie_loading_for_shard()` by the caller (`Chain`).
- **Flat head pausing**: Before spawning the background task, `spawn_background_memtrie_loading_for_shard()` places a hold on the shard's `FlatStorage` flat head (via `hold_flat_head()`). While held, new deltas are still accumulated but the flat head does not advance and deltas are not GC'd. This preserves the deltas needed for catch-up after the background load completes. The hold is released when loading succeeds, fails, or is cancelled. Multiple subsystems (state snapshots, background memtrie loading, resharding) can independently hold the flat head; it only advances once all holds are released.
- **Delta catch-up**: After the background load completes, `apply_deltas_to_memtries()` in `core/store/src/trie/mem/loading.rs` applies any flat state deltas accumulated during the loading period. Deltas at or below the base height (flat_head at load start) are skipped, as are deltas whose state roots are already in the memtrie.
- **Safe insertion**: The memtrie is inserted into the active map in `postprocess_ready_block()`, before chunk processing for that block begins. This ensures no in-flight chunk applications see an unexpected memtrie appear mid-processing.
- **Startup fallback**: If the node restarts during epoch N+1 (after the decision but before execution), `Chain::new()` detects the pending resharding via `EpochManagerAdapter::get_resharding_parent_shard_uid()` (which compares current and next epoch shard layouts) and adds the parent shard for synchronous loading.
- **Cancellation**: Pending loads for shards that are no longer tracked are cancelled via `retain_memtries()` when memtries are retained at epoch boundaries. Flat head updates are re-enabled for cancelled shards.

### Key files

- `core/store/src/flat/storage.rs` -- `hold_flat_head()` returns a `FlatHeadHold` that pauses flat head updates during loading; dropping it resumes them
- `core/store/src/trie/mem/loading.rs` -- `apply_deltas_to_memtries()` for reusable delta catch-up (with `base_height` filtering)
- `core/store/src/trie/shard_tries.rs` -- `spawn_background_memtrie_loading_for_shard()`, `try_finalize_background_memtrie_loading()`, `retain_memtries()` (cancellation)
- `chain/chain/src/chain.rs` -- `maybe_start_memtrie_preload_for_resharding()` (epoch boundary trigger), `postprocess_ready_block()` (per-block finalization), `Chain::new()` (startup detection)

---

## 7. Uncompleted TODOs

### Dynamic Resharding Specific

1. **`chain/epoch-manager/src/lib.rs`** -- `next_next_shard_layout()` still takes `next_next_epoch_config` for backward compatibility with static-resharding tests. Should be removed once tests are migrated.

2. **`tools/fork-network/src/cli.rs`** -- Fork network tool does not support dynamic resharding yet.

3. **`tools/database/src/memtrie.rs`** -- `ArchivalDataLossRecoveryCommand` does not support dynamic resharding protocol versions.

### General Resharding TODOs (May Affect Dynamic Resharding)

4. **`chain/client/src/stateless_validation/shadow_validate.rs`** -- Shadow validation breaks across resharding boundaries.

5. **`chain/chain/src/stateless_validation/state_witness.rs`** -- `get_incoming_receipts_for_shard` generates invalid proofs on resharding boundaries.

6. **`chain/chain/src/resharding/manager.rs`** -- The resharding manager doesn't set all `ChunkExtra` fields (notably the new `proposed_split` field). From `SplitValidatorProposalsByChild` (nightly), each child keeps only the parent's validator proposals for its own accounts; before, both children kept all of them.

7. **`runtime/runtime/src/congestion_control.rs`** -- Parent shard's outgoing buffer cleanup after resharding.

8. **`nightly/pytest-sanity.txt`** -- Integration between resharding and other features (stateless validation, state sync, congestion control) is incomplete.

### Spice-Resharding Integration

9. Multiple `TODO(spice-resharding)` comments in `chain/chain/src/spice/` and `chain/client/src/spice/` indicate that the Spice feature does not yet handle resharding transitions properly.

---

## 8. Monitoring

Prometheus metrics covering the dynamic resharding pipeline, by stage.

### Split proposal (chunk application, `chain/chain/src/runtime/`)

- `near_dynamic_resharding_shard_memory_usage{shard_uid}` -- trie-cost memory usage of the shard, i.e. the value compared against the split threshold. The main leading indicator of an upcoming split. Exported from `check_dynamic_resharding`, so it updates only near epoch ends (and not during the resharding cooldown); between updates it holds the last epoch-end snapshot.
- `near_dynamic_resharding_memory_usage_threshold`, `near_dynamic_resharding_min_child_memory_usage`, `near_dynamic_resharding_max_number_of_shards` -- the active `DynamicReshardingConfig` thresholds, so dashboards can compute `usage / threshold` without hardcoding values. Same update cadence as above.
- `near_dynamic_resharding_proposed_split_{left,right}_memory{shard_uid}` -- trie-cost balance of the last proposed split. A proposal appears only in the single boundary-block chunk, so the gauges are **latched** (they persist the last proposed split rather than resetting to 0 on the next chunk); no series until a split has been proposed for the shard.
- `near_dynamic_resharding_proposed_split_info{shard_uid, boundary_account}` -- info-style metric (value 1) carrying the proposed boundary account; latched per shard alongside the memory gauges (the series for an old boundary is removed when the boundary changes).
- `near_dynamic_resharding_find_split_errors_total{shard_uid}` -- failures to compute the trie split for a shard during chunk application. **Alert on > 0**: the shard won't be proposed for resharding and the failure warrants investigation.

### Selection and consensus (`chain/epoch-manager/`, `chain/chain/src/validate.rs`)

- `near_dynamic_resharding_validation_failures_total{kind}` -- `kind` is `chunk_header` (`InvalidChunkHeaderShardSplit`) or `block_header` (`InvalidBlockHeaderShardSplit`). **Alert on > 0**: a malicious peer or, worse, non-determinism in the split computation.
- `near_dynamic_resharding_scheduled_epoch_height{shard_uid, boundary_account}` -- set in `next_next_shard_layout()` when a split is selected; the value is the epoch height at which the new layout takes effect.
- `near_resharding_assignment_strategy_total{strategy}` -- chunk producer assignment strategy chosen at each epoch finalization (`carry_over` / `sticky_resharding` / `fresh`). Alert on `fresh` increments when sticky assignment is enabled.

### Preparation in epoch N+1 (memtrie preload, `core/store/`)

- `near_memtrie_background_load_status{shard_uid}` -- 0 none, 1 loading, 2 awaiting finalization, 3 applying delta catch-up, 4 done, 5 already loaded (preload no-op: the parent memtrie was already in memory). 4 and 5 both mean the memtrie is ready -- a shard may transition 4->5 at a later epoch boundary. Alert on being stuck at 1 (load should take ~30s) or 3.
- `near_memtrie_background_load_retries_total{shard_uid}` -- failed load attempts; the node panics after the max retries, so alert on the first one.
- `near_memtrie_background_load_duration_seconds{shard_uid, stage}` -- histogram, `stage` is `load` or `catchup`; catch-up runs synchronously in block postprocessing.
- `near_memtrie_background_load_deltas{shard_uid}` -- number of flat-state deltas that accumulated and were applied while loading the memtrie during the last background load (the bulk applied by the loader thread; grows with how long the load took and the block rate). The brief finalization catch-up afterwards is not counted.
- `near_flat_head_holds{shard_uid}` -- active holds preventing the flat head from advancing. A leaked hold causes unbounded delta growth (symptom: rising `near_flat_storage_distance_to_head`).

### Execution (`chain/chain/src/resharding/`)

- `near_resharding_status{shard_uid}` -- overall per-parent-shard state machine: -2 cancelled, -1 failed, 1 scheduled, 2 splitting flat storage, 3 flat storage catch-up, 4 resharding trie state, 5 done (no series until a resharding is scheduled for the shard). Alert on -1 or on being stuck in 1-4. Only reflects reshardings executed by the running node: a resharding interrupted by a crash must be completed with the offline `resume-resharding` tool, during which the series is absent.
- `near_resharding_start_timestamp_seconds{shard_uid}` / `near_resharding_total_duration_seconds{shard_uid}` -- execution start (unix time) and total wall time on completion.
- `near_resharding_memtrie_split_duration_seconds` -- histogram of the synchronous memtrie split at the boundary block (block-processing critical path).
- Pre-existing per-component metrics: `near_flat_storage_resharding_status`, `near_flat_storage_resharding_split_shard_{processed_batches,batch_size,processed_bytes}`, `near_state_col_resharding_processed_batches`.
