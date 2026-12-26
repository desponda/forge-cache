#!/bin/sh
# Called with a single boot deadline and a private directory in guest tmpfs.
set -efu
umask 077
export LC_ALL=C
fail() { printf 'DUAL_FAIL executable staging: %s\n' "$*" >&2; exit 1; }
[ "$#" -eq 4 ] || fail 'expected role, phase, share and scratch paths'
role=$1 phase=$2 share=$3 tools=$4
case "$phase" in fresh|reopen) ;; *) fail 'invalid phase';; esac
case "$role" in
    controller) set -- forge-service quorum-growth-probe etcdctl client relay ;;
    owner) set -- forge-service ;;
    voter) set -- etcd etcdctl ;;
    router) set -- forge-service etcdctl relay
        if [ "$phase" = reopen ]; then set -- "$@" quorum-growth-probe; fi ;;
    *) fail 'invalid role' ;;
esac

manifest=$share/executables
[ -f "$manifest" ] && [ ! -L "$manifest" ] || fail 'missing regular executable manifest'
# Take a bounded snapshot even if the shared file changes during a read.
snapshot=$tools/manifest
head -c 1025 "$manifest" >"$snapshot" || fail 'cannot read executable manifest'
[ "$(wc -c <"$snapshot")" -le 1024 ] || fail 'oversized executable manifest'
awk '
    BEGIN { split("forge-service quorum-growth-probe etcd etcdctl client relay", names) }
    NF != 3 || $1 != names[NR] || $2 !~ /^[1-9][0-9]*$/ || length($2) > 9 ||
        length($3) != 64 || $3 ~ /[^0-9a-f]/ { bad=1 }
    END { exit (bad || NR != 6) }
' "$snapshot" || fail 'invalid executable manifest'

for tool in "$@"; do
    case "$tool" in
        forge-service|quorum-growth-probe) cap=100663296 ;;
        etcd) cap=33554432 ;;
        etcdctl) cap=25165824 ;;
        client) cap=8388608 ;;
        relay) cap=4194304 ;;
    esac
    row=$(awk -v tool="$tool" '$1 == tool { print $2, $3 }' "$snapshot")
    size=${row%% *} expected=${row#* }
    [ "$size" -le "$cap" ] || fail "oversized $tool"
    input=$share/$tool
    [ -f "$input" ] && [ ! -L "$input" ] || fail "missing regular $tool"
    local_file=$tools/$tool
    # The length guard bounds writes even if an input grows after validation.
    head -c "$((size + 1))" "$input" >"$local_file" || fail "cannot copy $tool"
    [ "$(wc -c <"$local_file")" -eq "$size" ] || fail "wrong length for $tool"
    checksum=$(sha256sum "$local_file") || fail "cannot hash $tool"
    [ "${checksum%% *}" = "$expected" ] || fail "wrong SHA-256 for $tool"
done

# Publish the role's executable set only once every selected file verifies.
for tool in "$@"; do chmod 0500 "$tools/$tool" || fail "cannot publish $tool"; done
for tool in "$@"; do
    awk -v tool="$tool" '$1 == tool { printf "DUAL_EXEC name=%s bytes=%s sha=%s\n", $1, $2, $3 }' "$snapshot"
done
