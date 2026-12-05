# EpochManager

## Finalizing an epoch

At the last block of epoch `T`, `EpochManager` computes `EpochInfo` for epoch `T+2`, which
is defined by `EpochInfo` for `T+1` and the information aggregated from blocks of epoch `T`.

`EpochInfo` is all the information that `EpochManager` stores for the epoch, which is:

- `epoch_height`: epoch height (`T+2`)
- `validators`: the list of validators selected for epoch `T+2`
- `validator_to_index`: Mapping from account id to index in `validators`
- `block_producers_settlement`: defines the mapping from height to block producer
- `chunk_producers_settlement`: defines the base mapping from height and shard id to chunk producer. From protocol version 87 on, this mapping can be overridden within the epoch, see [Early kickout](#early-kickout)
- `hidden_validators_settlement`: TODO
- `fishermen`, `fishermen_to_index`: TODO. disabled on mainnet through a large `fishermen_threshold` in config
- `stake_change`: TODO
- `validator_reward`: validator reward for epoch `T`
- `validator_kickout`: see [Kickout set](#kickout-set)
- `minted_amount`: minted tokens in epoch `T`
- `seat_price`: seat price of the epoch
- `protocol_version`: TODO

Aggregating blocks of the epoch computes the following sets:

- `block_stats`/`chunk_stats`: uptime statistics in the form of `produced` and `expected` blocks/chunks for each validator of `T`
- `proposals`: stake proposals made in epoch `T`. If an account made multiple proposals, the last one is used.
- `slashes`: no longer computed, because slashing is disabled. See [Slash set](#slash-set).

### Slash set

<!-- cspell:ignore slashable -->
NOTE: slashing is currently disabled. The following is the current design, which can change.

Slash sets are maintained on block basis. If a validator gets slashed in epoch `T`, subsequent blocks of epochs `T` and
`T+1` keep it in their slash sets. At the end of epoch `T`, the slashed validator is also added to `kickout[T+2]`.
Proposals from blocks in slash sets are ignored.

It's kept in the slash set (and kickout sets) for two or three epochs depending on whether it was going to be a validator in `T+1`:

- Common case: `v` is in `validators[T]` and in `validators[T+1]`
  - proposals from `v` in `T`, `T+1` and `T+2` are ignored
  - `v` is added to `kickout[T+2]`, `kickout[T+3]` and `kickout[T+4]`  as slashed
  - `v` can stake again starting with the first block of `T+3`.
- If `v` is in `validators[T]` but not in `validators[T+1]` (e.g. if it unstaked in `T-1`)
  - proposals from `v` in `T` and `T+1` are ignored
  - `v` is added to `kickout[T+2]` and `kickout[T+3]` as slashed
  - `v` can make a proposal in `T+2` to become a validator in `T+4`
- If `v` is in `validators[T-1]` but not in `validators[T]` (e.g. did slashable behavior right before rotating out)
  - proposals from `v` in `T` and `T+1` are ignored
  - `v` is added to `kickout[T+2]` and `kickout[T+3]` as slashed
  - `v` can make a proposal in `T+2` to become a validator in `T+4`

## Computing EpochInfo

### Kickout set

`kickout[T+2]` contains validators of epoch `T+1` that stop being validators in `T+2`. The slash set rule
[above](#slash-set) would also add accounts, but slashing is disabled, so it adds none.

`kickout[T+2]` is computed the following way:

1. `Slashed`: no longer used. Slashing is disabled, so no account is kicked out for this reason. The code keeps the
    reason only as `_UnusedSlashed`.
2. `Unstaked`: accounts that remove their stake in epoch `T`, if their stake is non-zero for epoch `T+1`
3. `NotEnoughBlocks/NotEnoughChunks/NotEnoughChunkEndorsements`: For each validator compute the ratio of blocks produced to expected blocks produced (same with chunks produced/expected).
    If the percentage is below `block_producer_kickout_threshold` (`chunk_producer_kickout_threshold`), the validator is kicked out.
    Both thresholds are 80% on mainnet.
    A validator that is not expected to produce any blocks or chunks (a chunk validator only) is checked on its ratio of
    produced to expected chunk endorsements instead. If this ratio is below `chunk_validator_only_kickout_threshold`
    (70% on mainnet), the validator is kicked out.
    - Exception: If all validators of `T` are either in `kickout[T+1]` or to be kicked out for the reasons in this
    item, one validator is not kicked out for these reasons. It is the validator with the most produced blocks among
    the validators that are not in `kickout[T+1]`. If there are multiple, we choose the one with the lowest validator
    id in the epoch. If all validators of `T` are in `kickout[T+1]`, no validator is kept. The reasons in items 2 and 4
    still apply to the kept validator. On mainnet and testnet this exception never changes the result. Whenever some
    validator is not in `kickout[T+1]`, the stake exemption in the next bullet already keeps at least one such validator. This exception matters
    only when `validator_max_kickout_stake_perc` is 100.
    - Exception: The validators with the best production are exempt from the kickouts in this item, until the exempt
    validators hold at least `100 - validator_max_kickout_stake_perc` percent of the total stake of `T` (70% on
    mainnet). Validators in `kickout[T+1]` are never exempt. To choose the exempt validators, validators are sorted by
    their average production ratio. This is the average of the block, chunk and chunk endorsement ratios, counting only
    the kinds of work the validator was expected to do. Validators with equal ratios are sorted by stake, highest first,
    and then by account id in descending order.
4. `ProtocolVersionTooOld`: block producers whose latest block in epoch `T` voted for a protocol version lower than the
    version chosen for epoch `T+2`. The exceptions in item 3 do not apply to this reason.
5. `NotEnoughStake`: computed after validator selection. Accounts who have stake in epoch `T+1`, but don't meet stake threshold for epoch `T+2`.
6. `DidNotGetASeat`: no longer used. An account that has stake in epoch `T+1` but is not selected for `T+2` gets
    `NotEnoughStake` instead.

### Processing proposals

The set of proposals is processed by the validator selection algorithm, but before that, the set of proposals is adjusted
the following way:

1. If an account gets kicked out in epoch `T` for one of the reasons in items 2 to 4 of the [kickout set](#kickout-set),
  its proposal is ignored. If an account is in `kickout[T+1]` for `ProtocolVersionTooOld`, its proposal is also ignored.
2. If a validator is in `validators[T+1]`, and didn't make a proposal, add an implicit proposal with its stake in `T+1`.
3. If a validator is in both `validators[T]` and `validators[T+1]`, and made a proposal in `T` (including implicit),
  then its reward for epoch `T` is automatically added to the proposal.

The adjusted set of proposals is used to compute the seat price, and determine `validators`,`block_producers_settlement`,
`chunk_producers_settlement`sets. This algorithm is described in [Economics](../../Economics/Economics.md#validator-selection).

### Validator reward

Rewards calculation is described in the [Economics](../../Economics/Economics.md#validator-rewards-calculation) section.

## Early kickout

<a id="early-chunk-producer-reassignment"></a>

The [kickout set](#kickout-set) only takes effect at an epoch boundary, so a chunk producer that
stops producing keeps its slots for the rest of the epoch. From protocol version 87 on, the
protocol also reassigns chunk producer slots *within* an epoch.

A chunk producer is blacklisted on a shard when both hold for its stats in the current epoch:

- it missed at least 100 chunks on that shard, and
- its produced-to-expected ratio on that shard is below 80%.

Exclusion is per shard, and stats never cross an epoch boundary. A 1000-block grace window
at the start of each epoch delays the first possible exclusion, so a producer cannot be
excluded before roughly block 1000 of an epoch. The keep-one rule keeps the producer with the
highest produced-to-expected ratio eligible when the rule would exclude every distinct
producer on a shard, so a shard can never run out of chunk producers.

The chunk producer for the chunks anchored at a block is sampled with the excluded producers
removed, and the result is persisted in `DBCol::ChunkProducers` keyed by
`(anchor_block_hash, shard_id)`. The anchor is the chunk's grandparent block, so a chunk at
height `h` reads the row written for the block at height `h - 2`. Chunk validation reads that
row verbatim rather than re-sampling, which is what makes the assignment identical on every
node: the blacklist is derived from the anchor's last-final block, which is
header-derived and therefore the same everywhere for a canonical anchor.

Within the first two blocks of an epoch the anchor belongs to the previous epoch. The
blacklist is provably empty there, because stats do not cross the boundary, so those
chunks fall back to plain sampling.

### Terminology

The code and its comments use the following terms. Earlier names are listed so that older PRs,
issues and discussions can still be followed.

| Term | Meaning | Earlier names |
|---|---|---|
| Early kickout | The mechanism in this section (`ProtocolFeature::EarlyKickout`). The [kickout set](#kickout-set) is the epoch-end kickout. | early chunk producer reassignment, mid-epoch kickout, EK |
| Blacklist | The producers excluded on a shard: the miss and ratio thresholds, the grace window and the keep-one rule above (`ChunkProducerBlacklist`). The raw blacklist size is the count before the keep-one rule. | candidate, raw candidate count, frozen candidate |
| Keep-one rule | When the thresholds would exclude every distinct producer on a shard, the best-ratio producer (highest produced-to-expected ratio) stays eligible. | safety valve, least-bad producer |
| Plain sampling | Sampling a chunk producer from the epoch's settlement, ignoring the blacklist (`sample_chunk_producer`). A slot is reassigned when its plain sample is blacklisted. | canonical sampler, plain pick |
| Anchor | The chunk's grandparent block. It fixes the chunk's producer, which is looked up with `get_chunk_producer_info_anchored`. Anchors in the previous epoch fall back to plain sampling. | grandparent anchor, `SeedAnchor`, cross-epoch anchor rule |
| Anchor epoch | The anchor's own epoch, whose validator set the anchored chunks are sampled from (`AnchorEpoch`). | `SampleEpoch` |
| Basis | The anchor's last final block. The blacklist for an anchor is derived from the stats up to its basis, not up to the anchor itself. | |
| Chunk producer row | The `DBCol::ChunkProducers` entry for `(anchor, shard)`. It is written with the anchor's `BlockInfo` (`write_chunk_producer_rows`), or for the first block after epoch sync. | seed, seeding, seeder, seeded row |
| Anchored messages | From protocol version 87, `PartialEncodedChunkV3`, `PartialEncodedStateWitnessV2`, and V2 contract accesses and deploys carry the anchor. `PartialEncodedChunkForwardMsg` does not: it carries the producer's signature and only `prev_block_hash`. | |
| Version gate | Drops partial witnesses and contract accesses and deploys whose message version is wrong for the epoch. Partial encoded chunks are not gated. | kickout gate |
| Aggregator walk | Collecting epoch stats up to a block by walking back to the in-memory aggregator. The blacklist uses the stats up to the anchor's last final block. | seed walk, epoch walk |

Metric names keep the earlier vocabulary (for example
`near_early_kickout_safety_valve_fired_total`).
