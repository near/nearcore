#!/usr/bin/env bash
# Makes the cloud archive reader home for `neard mirror run
# --source-cloud-archive` on the traffic generator. `neard init --chain-id
# mainnet` writes the mainnet genesis that the binary carries, so the RPC
# backup is not needed. The config tracks all shards, as the mirror needs every
# chunk, and names the bucket. The mirror fills the store from the bucket when
# it starts. An existing reader home is replaced, but not while neard runs.
# Usage: make-reader-home.sh [BUCKET]
# Without BUCKET, the bucket is the instance metadata attribute
# cloud-archive-bucket, which the forknet Terraform sets on the traffic VM.
set -euo pipefail
source "$(dirname "$(readlink -f "$0")")/common.sh"
lock_host

bucket=${1:-}
if [ -z "$bucket" ]; then
    bucket=$(curl -fsS --retry 3 -H "Metadata-Flavor: Google" \
        http://metadata.google.internal/computeMetadata/v1/instance/attributes/cloud-archive-bucket) || true
fi
if [ -z "$bucket" ]; then
    echo "no cloud archive bucket: pass one, or set the instance metadata attribute cloud-archive-bucket" >&2
    exit 1
fi

tmp_home="$FORKNET_HOME/tmp-reader-home"
rm -rf "$tmp_home"
run_neard0 --home "$tmp_home" init --chain-id mainnet >&2
# Older binaries write a state_sync section, which a cloud archive config
# must not have.
jq --arg bucket "$bucket" 'del(.state_sync)
    | .archive = true
    | .save_trie_changes = true
    | .tracked_shards_config = "AllShards"
    | .cloud_archival = {location: {GCS: {bucket: $bucket}}, reader: {}}' \
    "$tmp_home/config.json" >"$tmp_home/config.json.new"
mv "$tmp_home/config.json.new" "$tmp_home/config.json"
# A mirror that runs may have the store of an existing reader home open.
if [ -e "$READER_HOME" ] && systemctl --user is-active --quiet neard; then
    rm -rf "$tmp_home"
    echo "neard runs, stop it before making the reader home again" >&2
    exit 1
fi
rm -rf "$READER_HOME"
mv "$tmp_home" "$READER_HOME"
echo "made the reader home $READER_HOME for bucket $bucket"
