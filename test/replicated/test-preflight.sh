#!/bin/sh
# Offline only. Every failure must have the right cause and no success output.
set -eu
export LC_ALL=C
here=$(CDPATH= cd -- "$(dirname "$0")" && pwd)
tmp=$(mktemp -d "${TMPDIR:-/tmp}/kiln-plan.XXXXXXXX")
trap 'rm -rf "$tmp"' EXIT
trap 'exit 1' HUP INT TERM
rustc --edition 2024 -D warnings "$here/preflight.rs" -o "$tmp/check"
plan=$here/three-host.plan

refuse() {
    rc=0
    "$tmp/check" "$3" <"$tmp/input" >"$tmp/out" 2>"$tmp/error" || rc=$?
    if [ "$rc" != "$1" ] || [ -s "$tmp/out" ] || ! grep -Fq -- "$2" "$tmp/error"; then
        printf 'expected exit %s and %s, got exit %s\n' "$1" "$2" "$rc" >&2
        cat "$tmp/out" "$tmp/error" >&2
        exit 1
    fi
}
invalid() {
    sed "$1" "$plan" >"$tmp/input"
    refuse 2 "$2" --plan-only
}

check_plan() {
    "$tmp/check" --plan-only <"$tmp/input" >"$tmp/out"
    printf '%s\n' 'PLAN ONLY routers=2 owners=3 voters=3 acks=3 quorum=2 volumes=6' >"$tmp/expected"
    cmp "$tmp/expected" "$tmp/out"
    refuse 1 'ordinary owner and voter destinations are loopback' --runtime
    printf '%s\n' 'BLOCKED ordinary owner and voter destinations are loopback' \
        "BLOCKED $1" >"$tmp/expected"
    cmp "$tmp/expected" "$tmp/error"
}

# The example reuses the router port across machines and loses a router,
# one voter and one owner together. Even an exact match on guest ports
# cannot select these addresses.
cp "$plan" "$tmp/input"
check_plan 'guest ports match but all six destinations differ'
sed 's/19201/2379/;s/19202/2381/;s/19203/2383/;s/19301/2380/;s/19302/2382/;s/19303/2384/' "$plan" >"$tmp/input"
check_plan 'guest bootstrap rejects these ports'

invalid '1s/acks=3/acks=2/' 'strict standard policy'
invalid '1s/quorum=2/quorum=1/' 'strict standard policy'
invalid '1s/standard/large/' 'strict standard policy'
invalid '4d' 'expected router'
invalid '10d' 'expected voter'
invalid '4s/node-b/node-a/' 'repeated host'
invalid '6s/node-b/node-a/' 'repeated host'
invalid '7s/rack-c/rack-a/' 'repeated failure domain'
invalid '9s/rack-b/rack-a/' 'repeated failure domain'
invalid '8s/rack-a/rack-z/' 'inconsistent host domain'
invalid '6s/10.0.2.12/10.0.2.11/' 'address belongs to another host'
invalid '2s/10.0.1.10/10.0.1.11/' 'client address'
invalid '5s/10.0.2.11/10.0.1.11/' 'router address'
invalid '3s/10.0.1.11/127.0.0.1/' 'private IPv4'
invalid '6s/10.0.2.12/192.0.2.6/' 'private IPv4'
invalid '6s/19102/19101/' 'catalog port'
invalid '9s/19202/19201/' 'catalog port'
invalid '9s/19202/19101/' 'catalog port'
invalid '7s/19103/19000/' 'catalog port'
invalid '8s/19301/19101/' 'peer socket'
invalid '10s/19303/0/' 'peer port'
invalid '5s/durable/ephemeral/' 'durable volume'
invalid '9s/log-b/data-a/' 'duplicate volume'
invalid '9s/log-b/log-c/' 'duplicate volume'
invalid '10s/log-c/log-C/' 'invalid volume identifier'
invalid '10p' 'extra row'
awk 'NR == 10 {printf "%s", $0; next} 1' "$plan" >"$tmp/input"
refuse 2 'newline-terminated' --runtime
awk 'BEGIN {for(i=0;i<4097;i++) printf "x"}' >"$tmp/input"
refuse 2 '4096 bytes' --plan-only
printf '%s\n' 'PASS replicated plan and runtime refusals'
