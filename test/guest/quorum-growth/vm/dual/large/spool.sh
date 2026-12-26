#!/bin/sh
# Called only on the verified dedicated guest data mount.
spool_directory() {
    [ -d "$1" ] && [ ! -L "$1" ] && [ "$(stat -c '%u:%a' "$1")" = "$(id -u):700" ] ||
        fail "invalid private scratch directory $1"
}
spool_empty() (
    spool_directory "$1" || exit 1
    set +f
    for entry in "$1"/* "$1"/.[!.]* "$1"/..?*; do
        if [ -e "$entry" ] || [ -L "$entry" ]; then fail "retained scratch entry at $1"; fi
    done
)
router_spool_empty() (
    spool_empty "$1/worker-0" || exit 1
    spool_empty "$1/worker-1" || exit 1
    set +f
    for entry in "$1"/* "$1"/.[!.]* "$1"/..?*; do
        case "$entry" in "$1/worker-0"|"$1/worker-1") continue;; esac
        if [ -e "$entry" ] || [ -L "$entry" ]; then fail "unexpected router scratch entry at $1"; fi
    done
)
