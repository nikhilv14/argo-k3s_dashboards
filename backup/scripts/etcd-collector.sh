#!/bin/bash
# Collect k3s etcd snapshots from the node's local snapshot dir onto the shared NAS export.
# Runs as a DaemonSet on the control-plane nodes: no SSH, no node config changes.
# node1 writes its snapshots to the NAS directly (etcd-snapshot-dir), so for it this is a no-op.
set -u
SRC=/snapshots
DST=/collect/k3s-snapshots
mkdir -p "$DST"
echo "collector start on $(hostname) at $(date -Is)"

copy_new() {
    local n=0
    for f in "$SRC"/*; do
        [ -f "$f" ] || continue
        b=$(basename "$f")
        if [ ! -f "$DST/$b" ]; then
            cp -p "$f" "$DST/$b" 2>/dev/null && n=$((n+1))
        fi
    done
    [ "$n" -gt 0 ] && echo "  copied $n new snapshot(s) from $(hostname)"
}

copy_new
# keep the loop cheap: snapshots are written every 12h, so hourly is plenty
while true; do
    sleep 3600
    copy_new
done
