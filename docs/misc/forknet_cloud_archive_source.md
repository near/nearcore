# Forknet traffic from a cloud archive

<!-- cspell:ignore forknets -->

How a forknet replays mainnet traffic from a cloud archive bucket instead of an
RPC backup. The mirror side is described in
[tools/mirror/README.md](https://github.com/near/nearcore/blob/master/tools/mirror/README.md), section "Streaming the
source chain from a cloud archive". Operator steps are in
[mirror.md](https://github.com/near/nearcore/blob/master/pytest/tests/mocknet/docs/mirror.md#traffic-source) and
[forknet_scenario.md](https://github.com/near/nearcore/blob/master/pytest/tests/mocknet/docs/forknet_scenario.md#traffic-source).

## Problem

The forknet traffic generator runs `neard mirror run`, which replays mainnet
transactions on the forked chain. Its source chain used to be a copy of a
mainnet RPC node's store, on a disk made when the forknet images were built:

- The store holds about five epochs above its GC tail, so the traffic runs out
  after about four epochs.
- The fork height is often below the store's tail, so the first blocks after
  the fork are never replayed.
- Every forknet carries a large disk, and every image build makes an image of
  it, only for the mirror.

A cloud archive bucket, written by `cloud_archival.writer` nodes, holds every
block and shard batch from the height its writers started at, with no gaps.
Reading it lets the traffic start at the fork height and never run out, and
removes the disk.

## Traffic sources

A forknet picks one of two traffic sources:

| | `disk` | `cloud` |
|---|---|---|
| Mainnet blocks from | RPC backup on the traffic source disk | cloud archive bucket |
| Traffic host disks | source disk and target disk | target disk only |
| Images needed | node image and traffic image | node image |
| Traffic runs for | about four epochs | until stopped |
| Start height | any image height | a height the bucket holds |
| Mirror binary | any | has `mirror run --source-cloud-archive` |

## How the pieces fit

### Mirror

`neard mirror run --source-cloud-archive --source-home <reader home>` opens the
reader home's store once and shares it between its own reads and a background
task that extends it from the bucket, without state. See the mirror README for
the fill, the read-ahead bound, the reader head margin, the default extra key
fallback, `--stop-height` and shutdown.

### Forknet host scripts

The scripts in `pytest/tests/mocknet/helpers/host/` run on each forknet host.
On the traffic host:

- `make-reader-home.sh [BUCKET]` makes the reader home
  `~/.near/target/cloud-archive-reader` on the target disk. `neard init
  --chain-id mainnet` writes the mainnet genesis that the binary carries, so no
  mainnet data is needed. The config enables archival, tracks all shards and
  names the bucket. Without an argument, the bucket comes from the instance
  metadata attribute `cloud-archive-bucket`. It does not replace an existing
  home while neard runs, since the mirror may have its store open.
- `start-neard.sh --source-cloud-archive` without `--source-home` uses that
  home and makes it on the first start. The source is saved in
  `traffic-source.env` and kept by later starts, by `new-test` and by `reset`.
  `--source-rpc-backup` goes back to the RPC backup, and fails at once when the
  host has no source disk. A start that fails leaves neard and the saved
  source as they were.
- `run-neard.sh`, the `neard` unit's command, turns the saved source into the
  `neard mirror run` flags.

The reader store stays across `new-test` and `reset`: a forknet keeps its start
height, so the blocks it holds stay valid.

### Forknet scenarios

`TestSetup.traffic_source` is `disk` or `cloud`, and
`forknet_scenario.py --traffic-source` overrides it. `create` passes it to the
infrastructure workflow as `traffic_source`, and `start` runs `start-traffic`
with `--source-cloud-archive` or `--source-rpc-backup`.

`TestReleaseCandidate` uses `cloud`. Its traffic generator runs the upgrade
binary from the start, as `mirror.py init` gives the traffic host only the
upgrade binary when a test has one. So the release candidate's mirror is the
one that reads the cloud archive.

### Infrastructure

The forknet Terraform and image builds are outside this repository. For
`traffic_source = cloud` they:

- create the traffic VM without the source disk, and do not need the traffic
  image;
- put the traffic VM in the bucket's region, so the reads stay in the region;
- give the traffic VM the bucket name as the instance metadata attribute
  `cloud-archive-bucket`, and a service account that can read the bucket.

Image builds can skip the traffic image.

## Limits

- The reader store is never pruned. It grows by about 150-190 KB per mainnet
  block, roughly 30 GB per day at the default traffic rate, on the traffic
  host's target disk.
- An extend copies about 40 blocks per second, which caps the traffic rate at
  about 40 source blocks per second.
- Extra transactions signed by an account that had a full access key at the
  fork are skipped (default extra key fallback). This is rare.
- The bucket starts at the height its writers started at. A forknet below that
  height must use `disk`.
