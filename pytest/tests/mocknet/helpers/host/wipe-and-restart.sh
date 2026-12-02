#!/usr/bin/env bash
# Waits for a trigger, then deletes the data dir of the node and starts neard
# again, so that the node has to sync from scratch.
#
# Usage: wipe-and-restart.sh <epoch> [after-protocol-upgrade]
#   epoch: wait until the chain is this many epochs past the genesis.
#   after-protocol-upgrade: also wait until the protocol version of the chain
#     is higher than the genesis one.
set -u
source "$(dirname "$(readlink -f "$0")")/common.sh"

epoch=$1
mode=${2:-}

neard_rpc="localhost:3030"

genesis_file="$NEAR_HOME/genesis.json"
genesis_height=$(jq -r '.genesis_height' "$genesis_file")
epoch_length=$(jq -r '.epoch_length' "$genesis_file")
genesis_protocol_version=$(jq -r '.protocol_version' "$genesis_file")
target_height=$((genesis_height + epoch * epoch_length))

echo "waiting for height $target_height (epoch $epoch) $mode"
while true; do
    sleep 30
    status=$(curl -sS -m 5 "$neard_rpc/status") || continue
    height=$(echo "$status" | jq -r '.sync_info.latest_block_height')
    protocol_version=$(echo "$status" | jq -r '.protocol_version')
    if [ "$height" -lt "$target_height" ]; then
        continue
    fi
    if [ "$mode" = "after-protocol-upgrade" ] && [ "$protocol_version" -le "$genesis_protocol_version" ]; then
        continue
    fi
    break
done
echo "triggered at height $height, protocol version $protocol_version"

# Stop at the first failure, so that the data dir is never deleted while neard
# is still running. The wait above tolerates failed status requests.
set -eo pipefail

# The lock keeps the other host scripts from starting or resetting neard while
# the data dir is being deleted.
lock_host
require_state ready

systemctl --user stop neard
rm -rf "$NEAR_HOME/data"
# Manual starts count towards the start limit of the unit, see start-neard.sh.
systemctl --user reset-failed neard 2>/dev/null || true
systemctl --user start neard
