#!/bin/sh
# Check the offline acceptance helpers without starting any services.
set -eu
umask 077
here=$(cd -- "$(dirname -- "$0")" && pwd -P)
tmp=$(mktemp -d "${TMPDIR:-/tmp}/action-lookup-test.XXXXXXXX")
trap 'rm -r -- "$tmp"' EXIT

fixture=$(printf '%064d' 1)
samples=$(awk 'BEGIN {for (i=1;i<=32;i++) printf "%s%d", (i==1?"":","), i}')
cat >"$tmp/receipt" <<EOF_RECEIPT
{"cells":[{"action_sha256":"$fixture","distinct_dependencies":22,"logical_dependency_bytes":90112,"references":24,"rpc_ns":{"p50":16,"p95":31,"p99":32},"samples_ns_sorted":[$samples],"successful_timed_calls":32,"warm_calls":4}],"exact_cas_readback_on_both":true,"missing_action_on_both":true,"missing_dependency_update":"FAILED_PRECONDITION","passed":true,"payload_bytes":4096,"ports":[19000,19001],"published_actions":1,"schema":"forge-quorum-action-hits-v1","seeded_objects":22,"split_22":{"action_result_sha256":"$fixture","dependencies_by_group":[17,5],"first_hit_rpc_ns":35}}
EOF_RECEIPT
awk -f "$here/timing.awk" "$tmp/receipt" >"$tmp/timing"
grep -Fxq 'first_hit_ns=35 p50_ns=16 p95_ns=31 p99_ns=32' "$tmp/timing"
for change in 's/"p99":32/"p99":31/' 's/1,2,3,4/2,1,3,4/' 's/30,31,32/30,31/' \
    's/"passed":true/"passed":false,"passed":true/' 's/\[17,5\]/[16,6]/'; do
    sed "$change" "$tmp/receipt" >"$tmp/wrong"
    if awk -f "$here/timing.awk" "$tmp/wrong" >/dev/null; then
        printf 'accepted invalid receipt: %s\n' "$change" >&2
        exit 1
    fi
done

cat >"$tmp/base" <<'EOF_METRICS'
0 0 0 0 0 0 0 0
0 0 0 0 0 0 0 0
EOF_METRICS
cat >"$tmp/control" <<'EOF_METRICS'
6 0 51 0 0 208896 663 0
3 0 15 0 0 61440 195 0
EOF_METRICS
cat >"$tmp/candidate" <<'EOF_METRICS'
78 0 663 0 0 2715648 51 0
39 0 195 0 0 798720 15 0
EOF_METRICS
awk -v variant=before -f "$here/counters.awk" "$tmp/base" "$tmp/control" >/dev/null
awk -v variant=after -f "$here/counters.awk" "$tmp/base" "$tmp/candidate" >"$tmp/counts"
grep -Fq 'group=1 batch_calls=39 batch_hits=195 batch_bytes=798720 stream_origins=15 stream_payload_bytes=61440' "$tmp/counts"
for change in 's/^78 0/78 1/' 's/2715648/2715647/' 's/798720/invalid/' 's/^39 /38 /'; do
    sed "$change" "$tmp/candidate" >"$tmp/wrong"
    if awk -v variant=after -f "$here/counters.awk" "$tmp/base" "$tmp/wrong" >/dev/null; then
        printf 'accepted invalid counters: %s\n' "$change" >&2
        exit 1
    fi
done
printf 'action lookup receipt and counter fixtures passed\n'
