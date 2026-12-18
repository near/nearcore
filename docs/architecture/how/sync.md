# How Sync Works

## Basics

While sync and catchup sound similar, they describe two completely different
things.

**Sync** is used when your node falls behind other nodes in the network (for
example because it was down for some time or it took longer to process some
blocks).

**Catchup** is used when you want (or have to) start caring about (a.k.a.
tracking) additional shards in future epochs.

**Tracking shards:** our system has multiple shards. Validators must validate
chunks from all shards, but other nodes may track only a subset. Shard tracking
changes across epochs as the protocol rebalances assignments, making catchup a
regular part of normal operation.

## Sync

If your node is behind the head, it starts the sync process. This runs
periodically in the client actor — if the node is behind by more than
`sync_height_threshold` (default 1) blocks, sync is enabled.

The sync handler classifies the node into one of two categories based on how
far behind it is, and routes it through the appropriate path.

### Picking the target height

The height to sync to comes from a peer, and a peer's claim is acted on only
once its approvals verify against a trusted epoch's validators (>2/3 stake).
That check is a pass over about 100 signatures, so the node pays for it only
when the claim could change the decision:

- A claim at or below `head + sync_height_threshold` is ignored: it cannot
  start sync. While already syncing the bar is the head itself.
- A claim from a block outside the head's epoch and the next one is ignored.
  An honest block above the head is in one of those two epochs, or in a later
  epoch the node cannot verify yet. An older epoch's validators may have left
  long ago and stopped guarding their keys, so their approvals prove nothing
  about the current tip. A node bootstrapping through epoch sync keeps its head
  at genesis until state sync finishes, so it checks against the header head
  instead, which starts at the tip of the epoch sync proof it applied.
- A proved height from an epoch the node no longer trusts stops counting as
  soon as the trusted tip moves. A fresh node trusts the genesis epoch until
  epoch sync, so it may have accepted a block forged with genesis keys before
  it learned of a recent epoch.
- A block the node requested proves nothing new. It was requested to reach a
  height already proved, and block processing checks its approvals anyway.
- A header that verifies is checked once, however many peers relay it.

A peer with no proved height reads as level with our head, so it stays a
candidate to download from but never sets the target. Once the head has not
advanced for about one epoch, the node falls back to the unvalidated claimed
heights, because the validator sets it knows no longer cover the tip. The
target is then the lower median of those heights. If some peers advertise
above the height that starts sync, only those count. Of the peers that count,
those that failed recently are left out, unless all of them failed. During
block sync the node's own header head can also set the target, since header
sync has already validated it.

The target height selects the sync phase and download targets. Only an epoch
sync proof can cause a data reset.

### Choosing a peer to ask

Candidates are connected peers whose advertised head is above ours and is not a
known invalid block. `PeerSelector` picks a random suitable candidate that
advertises at least the lower median of the suitable candidates' heights minus
`PEER_HEIGHT_WINDOW`. The median moves only when more than half of the
candidates advertise above it, so a few peers that claim a very high height
cannot push the other peers out. It skips peers that failed in the last
`PEER_FAILURE_COOLDOWN_SECONDS`, unless all candidates failed.

A peer fails when:

- Epoch sync: the request times out, or the proof is not usable.
- Header sync: the batch is below the expected rate after the timeout. A batch
  is complete when the header head reaches the end of the batch or the peer's
  advertised head.
- State sync: a sync block request times out.
- Block sync: a requested block does not arrive in time and is still on the
  canonical chain.

### The two horizons

```
         ┌───────────────┐
         │  Sync Needed  │
         └────────┬──────┘
                  │
                  ▼
          ┌──────────────┐
          │  Need epoch  │
          │    sync?     │
          └───┬───────┬──┘
              │       │
         yes  │       │ no
              ▼       │
      ┌────────────┐  │
      │ EpochSync  │  │
      └──────┬─────┘  │
             │        │
             ▼        │
      ┌────────────┐  │
      │ HeaderSync │  │
      └──────┬─────┘  │
             │        │
             ▼        │
      ┌────────────┐  │
      │ StateSync  │  │
      └──────┬─────┘  │
             │        │
             ▼        ▼
      ┌───────────────────┐
      │     BlockSync     │
      │  (+ header sync)  │
      └─────────┬─────────┘
                │
                ▼
       ┌─────────────────┐
       │  NoSync (Done)  │
       └─────────────────┘
```

The threshold is `epoch_sync_horizon_num_epochs` (default 2, configurable). This
must not exceed `gc_num_epochs_to_keep` (minimum 3, default 5) — otherwise a
near-horizon node could need blocks that peers have already garbage collected.
It must be at least 2, and a node with a lower value does not start. See
[Stale node handling](#stale-node-handling) for the reason.

The decision is based on the node's block head (last fully processed block),
not header head. Archival nodes always take the near-horizon path regardless of
how far behind they are — they need the full block history and cannot use epoch
sync. This means an archival node that falls far behind will do header + block
sync over the entire gap, which can be slow.

The entry decision is made once when sync starts. A stale sync hash (Step 3)
and an epoch sync proof inside the horizon ("Stale node handling") change it.

### Far horizon: full pipeline

When the node is too far behind for block-by-block sync, it follows the full
pipeline:

#### Step 1: epoch sync

Epoch sync is a lightweight mechanism that bootstraps a node to a recent epoch
without downloading every block header in the chain. Instead of syncing headers
one-by-one across potentially millions of blocks, the node downloads a single
epoch sync proof that contains just enough information to verify the chain of
block producers from genesis to a recent epoch.

The proof is structured inductively: genesis epoch's block producers are known,
and each subsequent epoch's producers are verified via `next_bp_hash` from the
previous epoch's last final block. The proof contains one
`EpochSyncProofEpochData` entry per epoch (block producers, last final block
header, endorsements) plus extra data for the last two epochs.

Nodes maintain the epoch sync proof incrementally — at the beginning of every
epoch, the proof is extended by one epoch and stored in compressed form. When a
peer requests a proof, the node returns the pre-computed proof directly without
any on-the-fly derivation. The proof targets epoch T-2 (not T-1) because
`transaction_validity_period` requires approximately two epochs worth of block
headers for transaction validation. Proofs older than 3 epochs are rejected
by the receiving node (this bound matches `MIN_GC_NUM_EPOCHS_TO_KEEP`). The
receiving node also rejects a proof as too recent when the peer's advertised
height is below the proof's epoch start plus
`max(epoch_length, transaction_validity_period)`. A peer at exactly that height,
such as a peer at the first block of an epoch, passes.

Archival nodes skip epoch sync entirely, since they need the full history.

#### Step 2: header sync

After epoch sync, the node downloads block headers from the epoch sync boundary
forward. This is needed to find a valid state sync hash for the current epoch.
Headers are requested in batches of up to 512 at a time.

Header sync continues until the header chain is close to the network tip
(within ~50 blocks). Under spice it also continues until a final header records
that the sync block's chunks are certified (its
`prev_last_certified_block_epoch_id` reaches the sync block's epoch): the state
sync header is proven against the block that certifies them, which has to be
final in this node's header chain, and header sync stops once state sync starts.

#### Step 3: state sync

After headers are synced, the node downloads the full state snapshot at a
sync hash (near the beginning of the most recent epoch). For each shard the
node tracks, it downloads state parts from peers and assembles the full state.

Nodes learn about snapshot hosts through gossip. Each node that creates a state
snapshot signs a `SnapshotHostInfo` and broadcasts it, and every node forwards
each info it stores to all of its Tier 2 peers. The local cache has a fixed
number of slots (`snapshot_hosts_cache_size`). A host keeps its slot while it
keeps publishing, and a new host is admitted only into a free slot, so a peer
cannot push known hosts out by flooding infos signed with fresh keys. Infos
that get no slot are dropped before their signatures are checked and are not
forwarded. The node's own info and the infos of validators' nodes, as listed in
their `AccountData`, take reserved slots that don't count toward the limit. A
validator's node is dropped once its `AccountData` stops listing it, so each
validator holds at most one.

Infos are kept only for epochs within one epoch of the latest block header. The
client reports that header's epoch to the network once header sync has caught
up, which happens before state sync starts, and again whenever it changes. Until
the first report, infos for any epoch are accepted. When it arrives, infos
outside the window are discarded, so an info claiming a far-future epoch cannot
hold a slot indefinitely.

While the node is more than an epoch behind on blocks, the network also takes
the set of validators from the latest header rather than from the last
processed block, so it recognizes the current validators during state sync.

State header and part requests are sent to snapshot hosts over Tier 3. The
requester opens a Tier 3 connection to the address the host advertises and
sends its requests over it, and the host sends the acknowledgements and the
state headers and parts back over the same connection. Concurrent requests to a
host share one connection. A host accepts up to
`network.max_inbound_tier3_connections` (64 by default) connections from
requesters at a time. A quarter of them is reserved for requesters that prove
in their handshake that they own the account key of a validator, and other
requesters can take only the rest
(`network.inbound_tier3_connections_reserved_for_validators` changes the
number).

Requests to hosts whose advertisement carries no address, such as hosts on
older releases, are routed over Tier 2 along with the requester's own public
address. A node routes its requests to all hosts this way if
`network.experimental.direct_state_requests_disabled` is set. The hosts return
acknowledgements over Tier 2, then connect back to the requester over Tier 3 to
send the state headers and parts. State response payloads are accepted only on
Tier 3 connections.

A host admits up to `state_requests_per_throttle_period` (30 by default) times
`state_request_server_threads` (4 by default) state requests per
`state_request_throttle_period` (30 seconds by default). All the threads share
one window. The host acknowledges the requests over the limit as busy and
doesn't serve them.

A node puts its own public address into the state requests it routes, so that
hosts can connect back to it, and into its snapshot advertisements, described
below. It is `network.experimental.tier3_public_addr` if configured. Otherwise
the node learns it from its Tier 2 peers, each of which reports the IP at which
it sees the node. Reports of non-public IPs are ignored, and so are reports of
IPs in the other address family than the listen address, unless the node listens
on `[::]`, which accepts both. The node uses its listen port and the IP reported
from the most network groups of peers (/16 for IPv4, /32 for IPv6). Reports stop
counting when their peer disconnects. With
`network.allow_private_ip_in_public_addrs`, meant for local test networks,
private IPs are accepted.

Snapshot host advertisements are versioned, and version 2 adds the host's own
listening address: its public address as observed by its peers, or
`tier3_public_addr` if configured. The host signs the address together with the
snapshot fields, so relays cannot alter it. A host advertises each snapshot
once, so its address stays fixed until its next snapshot. A host that does not
know its address yet when it creates a snapshot does not advertise that
snapshot. Version 2 advertisements keep a legacy signature over the snapshot
fields alone, which is the only one older nodes verify. Older nodes relay them
as version 1, without the address, and a version 2 copy replaces a version 1
copy of the same snapshot. Until every node accepts advertisements without the
legacy signature, nodes drop them instead of relaying.

State sync creates a gap in the chain data on this node — blocks between the
epoch sync boundary and the sync point are not processed. This is fine for
non-archival nodes, as that data would be garbage collected after a few epochs
anyway.

When state sync completes, the node deletes indexed block and chunk data below
the new storage tails in the same database transaction that advances those
tails. The garbage collection loops start at the tails, so skipped heights have
to be collected before the tails advance past them; afterwards nothing would
ever visit them again.

This step never runs on archival nodes — they need the complete history and
cannot have gaps.

State sync also downloads the sync hash block, its previous block, and extra
blocks for incoming receipts. The node validates each block before it saves it.
If the block hash or signature is invalid, the node bans the peer that sent it.
The previous and extra blocks go to storage. The sync hash block stays in memory
(`Chain::save_state_sync_block`) until state sync completes, and then the node
processes it.

State parts are limited in size and entry count. The chunk headers in the state
header must be at the requested shard's index in their block. Receipt proofs in
the state header must have a `from_shard_id` whose shard index matches their
merkle path index.

If the network moves past the sync hash's epoch, peers no longer serve its state
parts. When the verified highest height is above
`sync_hash_height + epoch_length + stale_sync_hash_threshold`, state sync stops
and the node returns to epoch sync. `stale_sync_hash_threshold` is the config
field `state_sync.stale_sync_hash_threshold` (default 100). During state sync
the node can verify blocks only up to the end of the epoch after the sync hash's
epoch, so networks with short epochs must lower it.

##### State sync under spice

Spice picks a different sync point and a different state to sync to.

The sync hash is the epoch's **first** block, recorded once that block is
final. Without spice the node waits for two new chunks in every shard, because
a chunk that is missing leaves that shard's state trailing the previous epoch.
Spice blocks can miss chunks too, but the chunk executor applies every shard at
every block and treats a missing chunk as an empty one: no transactions,
incoming receipts still processed. Every shard advances at every height, and
every (block, shard) gets an execution result that a later block certifies, so
the epoch's first block is already a well-defined anchor for all of them.

The state synced is the state that block's chunk *left behind*, not the state
before it. A spice chunk executes after the block that carries it, so its
post-execution state root reaches the chain only through the
`ChunkExecutionResult` a later block certifies, committing it in the
`chunk_execution_root` field of its own header. State sync therefore serves a
`V3` header carrying that execution result and a merkle path from its leaf,
which holds the chunk id and the hash of the whole result, to the certifying
block's `chunk_execution_root`. The syncing node already holds that block's
header from header sync and accepts the result only if the block is final and
descends from the sync block. `ShardStateSyncResponseHeaderV3` describes the
fields.

Because the state is the post-state, nothing is applied after the download:
finalization records the certified `ChunkExtra` for the sync block — which is
what the chunk executor reads to carry on from the next block — moves the flat
head to the sync block, and sets the spice execution heads to it.

The snapshot that serves all this is taken by the chunk executor once the
epoch's first block is final, before it moves the flat head past that block,
and is keyed by that block rather than by an earlier one. It is announced to
the network only once the block's chunks are certified, since before that no
peer could prove the roots it serves.

#### Step 4: block sync

The final step downloads and applies blocks from the sync point to the network
tip. Header sync runs alongside block sync on every tick. Block sync requests
up to 10 blocks at a time.

After each block is received, the node executes the standard block processing
path (see section below). When the node's head reaches the highest known
height, sync is complete.

### Near horizon: block sync

When the node is close enough to the network tip, it enters the block sync
phase directly — the same final step as the far-horizon pipeline above. Header
sync and block sync run together on every tick, and the node has recent enough
state to apply blocks as they arrive. No epoch sync or state sync is needed.

### Stale node handling

A "stale node" is a non-genesis node that was running but fell far enough
behind to need epoch sync (e.g., it was offline for days). Such a node has
stale data in its DB that is incompatible with the epoch sync bootstrapping
process.

The node handles this by:

1. Downloading and validating the epoch sync proof
2. Checking that the proof shows the head beyond the horizon
   (`EpochSync::proof_shows_head_beyond_horizon`). If not, the node keeps its
   store and continues with block sync.
3. Checking that the proof continues the chain the node has finalized
4. Saving the anchor of that chain to the epoch sync anchor file
5. Writing a `.EPOCH_SYNC_DATA_RESET` marker file
6. Shutting down actors and re-executing the process (via `exec` on Unix;
   on non-Unix platforms, the operator must restart manually)
7. On the new startup, the marker is detected, the data directory is wiped,
   and the node starts fresh on the far-horizon path from genesis
8. Applying only an epoch sync proof that contains the saved anchor

Steps 3, 4 and 8 exist because a valid proof is tied to genesis only. Block
producers of an old epoch may have left long ago and stopped guarding their
keys, and whoever holds those keys can sign another history from that epoch on.
A proof of that history is valid too.

The node's final head decides the block producers of the epoch after its own.
Every block header carries the id of the next epoch and the hash of its block
producers, and this pair from the final head's header is the anchor. A proof
continues the node's chain if it has an entry for that epoch whose block
producers hash to the same value. The epoch id alone would not do: proof
validation compares epoch ids only between neighboring entries, so a forged
proof can copy the ids of the real chain. A proof that fails the check is
treated like any unusable proof. The node keeps its store and asks another
peer.

The proof of the node's own chain always has that entry. A proof ends at the
first block of an epoch. The node considers a data reset only when its head
plus the horizon is below that block plus
`max(epoch_length, transaction_validity_period)`, which is at most two epochs.
With a horizon of two epochs or more, such a proof ends above the head of the
node, so it covers the epoch after the final head. This is why the horizon has
a minimum.

The proof applied after the wipe is a new one, possibly from another peer, and
by then the node has no chain to compare it with. So before the wipe the node
writes the anchor to a file outside the data directory, and every proof it
validates afterwards has to contain it. The file is `epoch_sync_anchor.json` in
the home directory, or the path set in `epoch_sync.anchor_path`. A path inside
the data directory is rejected at startup. The file stays in place after the
node has synced, since any later honest proof still contains that epoch, and
the next data reset replaces it. A file from a chain with another genesis is
ignored.

The anchor is saved whether or not the process wipes its own data. Binaries
built on `nearcore` as a library, such as an indexer, do not act on the reset
signal and are wiped by their operator. They pick the anchor up on the next
start as long as the file is left in place.

If the node itself followed a chain the network abandoned, no honest proof
passes these checks and the node keeps logging an error. Recovery is manual:
delete the data directory and the anchor file.

A node with no final block past genesis and no anchor file has nothing to hold
a proof to. It takes the proof on the strength of genesis alone.

### Restart recovery

If a node crashes mid-sync (e.g., during state sync on the far-horizon path),
the handler detects the situation on restart. If an epoch sync proof exists on
disk and the node's head is still at genesis, the handler checks whether the
header head is within the epoch sync horizon: if so, it re-enters at header
sync (headers are already downloaded); if not, it redoes epoch sync with a
fresh proof. Previously downloaded state parts are preserved in the DB, so
the node does not re-download parts that were already saved before the crash.

Applied state parts are tracked in `DBCol::StatePartsApplied`. On restart,
state sync keeps them only while the flat storage status for the shard is not
yet `Ready`. A `Ready` status means an earlier sync applied every part and
finalized the shard, which modifies the trie on top of the parts, so the node
clears flat storage and applies every part again.

## Side topic: how blocks are added to the chain?

A node can receive a Block in two ways:

* Either by broadcasting — when a new block is produced, its contents are
  broadcasted within the network by the nodes
* Or by explicitly sending a BlockRequest to another peer and getting a Block
  in return.

(In case of broadcasting, the node will automatically reject any Blocks that
are more than 500 (`BLOCK_HORIZON`) blocks away from the current HEAD).

When a given block is received, the node checks if it can be added to the
current chain.

If block's "parent" (`prev_block`) is not in the chain yet, the block gets
added to the orphan list.

If the parent is already in the chain, we can try to add the block as the head
of the chain.

Before adding the block, we want to download the chunks for the shards that we
are tracking, so in many cases, we'll call `missing_chunks` functions that will
try to go ahead and request those chunks.

**Note:** as an optimization, we're also sometimes trying to fetch chunks for
the blocks that are in the orphan pool — but only if they are not more than 3
(`NUM_ORPHAN_ANCESTORS_CHECK`) blocks away from our head.

We also keep a separate job in client_actor that keeps retrying chunk fetching
from other nodes if the original request fails.

After all the chunks for a given block are received (we have a separate HashMap
that checks how many chunks are missing for each block), we're ready to
process the block and attach it to the chain.

Afterwards, we look at other entries in the orphan pool to see if any of them
are a direct descendant of the block that we just added, and if yes, we repeat
the process.

## Catchup

### The goal of catchup

Catchup is needed when not all nodes in the network track all shards and nodes
can change the shard they are tracking during different epochs.

For example, if a node tracks shard 0 at epoch T and tracks shard 1 at epoch T+1,
it actually needs to have the state of shard 1 ready before the beginning of
epoch T+1. We make sure this happens by making the node start downloading
the state for shard 1 at the beginning of epoch T and applying blocks during
epoch T to shard 1's state. Because downloading state can take time, the
node may have already processed some blocks (for shard 0 at this epoch), so when
the state finishes downloading, the node needs to "catch up" processing these
blocks for shard 1.

With dynamic resharding, shard assignments change across epochs, making catchup
a regular part of normal operation.

Image below: Example of the node, that tracked only shard 0 in epoch T-1, and
will start tracking shard 0 & 1 in epoch T+1.

At the beginning of the epoch T, it will initiate the state download (green) and
afterwards will try to 'catchup' the blocks (orange). After blocks are caught
up, it will continue processing as normal.

![image](https://user-images.githubusercontent.com/1711539/195892395-2e12808e-002b-4c04-9505-611288386dc8.png)

### How catchup interacts with normal block processing

The catchup process has two phases: downloading states for shards that we are
going to care about in epoch T+1 and catching up blocks that have already been
applied.

When epoch T starts, the node will start downloading states of shards that it
will track for epoch T+1, which it doesn't track already. Downloading happens in
a different thread so `ClientActor` can still process new blocks. Before the
shard states for epoch T+1 are ready, processing new blocks only applies chunks
for the shards that the node is tracking in epoch T. When the shard states for
epoch T+1 finish downloading, the catchup process needs to reprocess the
blocks that have already been processed in epoch T to apply the chunks for the
shards in epoch T+1. We assume that it will be faster than regular block
processing, because blocks are not full and block production has its own delays,
so catchup can finish within an epoch.

In other words, there are three modes for applying chunks and two code paths,
either through the normal `process_block` (blue) or through `catchup_blocks`
(orange). The catch-up shards are the ones the node will track in the next
epoch but tracks in neither this epoch nor the one before, so their state comes
from state sync. When `process_block`, either the state of the catch-up shards
is ready, corresponding to `IncludeCatchupShards`, and all shards the node is
tracking in this, or will be tracking in the next, epoch will be applied, or it
is not ready, corresponding to `ExcludeCatchupShards`, and all of them but the
catch-up shards will be applied. When `catchup_blocks`, only the catch-up
shards will be applied, corresponding to `OnlyCatchupShards`.

```rust
enum ApplyChunksMode {
    IncludeCatchupShards,
    ExcludeCatchupShards,
    OnlyCatchupShards,
}
```

### How catchup works

The catchup process is initiated by `process_block`, where we check if the block
is caught up and if we need to download states. The logic works as follows:

* For the first block in an epoch T, we check if the previous block is caught
  up, which signifies if the state of the new epoch is ready. If the previous
  block is not caught up, the block will be orphaned and not processed for now
  because it is not ready to be processed yet. Ideally, this case should never
  happen, because the node will appear stalled until the blocks in the previous
  epoch are catching up.
* Otherwise, we start processing blocks for the new epoch T. For the first
  block, we always mark it as not caught up and will initiate the process
  for downloading states for shards that we are going to care about in epoch
  T+1. Info about downloading states is persisted in `DBCol::StateDlInfos`.
* For other blocks, we mark them as not caught up if the previous block is not
  caught up. This info is persisted in `DBCol::BlocksToCatchup` which stores
  mapping from previous block to vector of all child blocks to catch up.
* Chunks for already tracked shards will be applied during `process_block`, as
  we said before mentioning `ApplyChunksMode`.
* Once we downloaded state, we start catchup. It will take blocks from
  `DBCol::BlocksToCatchup` in breadth-first search order and apply chunks for
  shards which have to be tracked in the next epoch.
* When catchup doesn't see any more blocks to process, `DBCol::BlocksToCatchup`
  is cleared, which means that catchup process is finished.

The catchup process is implemented through the function `Client::run_catchup`.
`ClientActor` schedules a call to `run_catchup` every 100ms. However, the call
can be delayed if ClientActor has a lot of messages in its actor queue.

Every time `run_catchup` is called, it checks `DBCol::StateDlInfos` to see
if there are any shard states that should be downloaded. If so, it
initiates the syncing process for these shards. After the state is downloaded,
`run_catchup` will start to apply blocks that need to be caught up.

One thing to note is that `run_catchup` is located at `ClientActor`, but
intensive work such as applying state parts and applying blocks is actually
offloaded to `SyncJobsActor` in another thread, because we don't want
`ClientActor` to be blocked by this. `run_catchup` is simply responsible for
scheduling `SyncJobsActor` to do the intensive job. Note that `SyncJobsActor` is
state-less, it doesn't have write access to the chain. It will return the changes
that need to be made as part of the response to `ClientActor`, and `ClientActor`
is responsible for applying these changes. This is to ensure only one thread
(`ClientActor`) has write access to the chain state. However, this also adds a
lot of limits, for example, `SyncJobsActor` can only be scheduled to apply one
block at a time. Because `run_catchup` is only scheduled to run every 100ms, the
speed of catching up blocks is limited to 100ms per block, even when blocks
applying can be faster. Similar constraints happen to apply state parts.

### Improvements

There are three improvements we can make to the current code.

First, currently we always initiate the state downloading process at the first
block of an epoch, even when there are no new states to be downloaded for the
new epoch. This is unnecessary.

Second, even though `run_catchup` is scheduled to run every 100ms, the call can
be delayed if ClientActor has messages in its actor queue. A better way to do
this is to move the scheduling of `run_catchup` to `check_triggers`.

Third, because of how `run_catchup` interacts with `SyncJobsActor`, `run_catchup`
can catch up at most one block every 100 ms. This is because we don't want to
write to `ChainStore` in multiple threads. However, the changes that catching up
blocks make do not interfere with regular block processing and they can be
processed at the same time. However, to restructure this, we will need to
re-implement `ChainStore` to separate the parts that can be shared among threads
and the part that can't.
