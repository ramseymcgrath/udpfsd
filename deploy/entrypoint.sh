#!/bin/sh
# Refuse to serve unless /share is the ZFS dataset itself. If the dataset is
# ever unmounted when this starts, the bind mount lands on the directory
# underneath it instead (that happened on 2026-09-08), and anything the PS2
# writes would disappear beneath the mountpoint once the dataset comes back.
set -eu

if [ -n "${REQUIRE_DATASET:-}" ]; then
    # mountinfo: field 5 is the mountpoint; the source follows fstype, after "-".
    src=$(awk '$5 == "/share" { for (i = 7; $i != "-"; i++); print $(i + 2) }' /proc/self/mountinfo)
    if [ "$src" != "$REQUIRE_DATASET" ]; then
        echo "entrypoint: /share is backed by '${src:-nothing}', not '$REQUIRE_DATASET'; refusing to start" >&2
        exit 1
    fi
fi

exec udpfsd "$@"
