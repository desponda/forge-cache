#!/bin/sh
set -eu
fixture=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT
hash_a=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
hash_b=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdee
hash_c=0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcded
schema=forge-pod-traffic-v1

cat >"$scratch/full" <<RECEIPTS
{"event":"ready","first_write":1024,"max_writes":128,"port":19000,"schema":"$schema","seed_objects":32,"t_us":1}
{"event":"attempt","index":0,"op":"seed_read","outcome":"ok","phase":"traffic","schema":"$schema","t_us":2}
{"event":"attempt","index":16,"op":"seed_read","outcome":"ok","phase":"traffic","schema":"$schema","t_us":3}
{"event":"write_begin","index":1024,"schema":"$schema","sha256":"$hash_a","t_us":4}
{"bytes":131072,"event":"ack","index":1024,"schema":"$schema","sha256":"$hash_a","t_us":5}
{"event":"readback","index":1024,"schema":"$schema","t_us":6}
{"event":"attempt","index":0,"op":"seed_read","outcome":"ok","phase":"traffic","schema":"$schema","t_us":7}
{"event":"attempt","index":16,"op":"seed_read","outcome":"ok","phase":"traffic","schema":"$schema","t_us":8}
{"event":"write_begin","index":1025,"schema":"$schema","sha256":"$hash_b","t_us":9}
{"event":"unacknowledged","index":1025,"schema":"$schema","sha256":"$hash_b","t_us":10}
{"event":"attempt","index":0,"op":"seed_read","outcome":"ok","phase":"traffic","schema":"$schema","t_us":11}
{"event":"attempt","index":16,"op":"seed_read","outcome":"ok","phase":"traffic","schema":"$schema","t_us":12}
{"event":"write_begin","index":1026,"schema":"$schema","sha256":"$hash_c","t_us":13}
{"bytes":131072,"event":"ack","index":1026,"schema":"$schema","sha256":"$hash_c","t_us":14}
{"event":"readback","index":1026,"schema":"$schema","t_us":15}
{"event":"summary","passed":true,"schema":"$schema","stop":"marker","t_us":16,"writes_acknowledged":2,"writes_attempted":3,"writes_read_back_in_traffic":2,"writes_unacknowledged":1,"writes_verified_in_final_audit":2}
RECEIPTS
check() {
    awk -v mode="$1" -v first=1024 -v fence="$2" -f "$fixture/ledger.awk" "$3"
}
reject() {
    if check "$@" >"$scratch/invalid.out" 2>"$scratch/invalid.err"; then
        printf 'Expected rejection of %s\n' "$*" >&2
        exit 1
    fi
}

[ "$(check witness 0 "$scratch/full")" = 1026 ]
[ "$(check witness 6 "$scratch/full")" = 1026 ]
printf '3,2,1,1\n1024,%s\n1026,%s\n' "$hash_a" "$hash_c" >"$scratch/expected"
check final 6 "$scratch/full" >"$scratch/actual"
cmp "$scratch/expected" "$scratch/actual"

# An ack after the fence is insufficient if its write or seed sweep started before it.
reject witness 13 "$scratch/full"
reject witness 11 "$scratch/full"
head -n 14 "$scratch/full" >"$scratch/no-readback"
reject witness 6 "$scratch/no-readback"
head -n 15 "$scratch/full" >"$scratch/no-summary"
reject final 6 "$scratch/no-summary"
sed 's/"writes_verified_in_final_audit":2/"writes_verified_in_final_audit":1/' "$scratch/full" >"$scratch/lost-ack"
reject final 6 "$scratch/lost-ack"
sed 's/"stop":"marker"/"stop":"time_cap"/' "$scratch/full" >"$scratch/late"
reject final 6 "$scratch/late"
sed "14s/$hash_c/$hash_b/" "$scratch/full" >"$scratch/substituted"
reject final 6 "$scratch/substituted"
sed '15s/"t_us":15/"t_us":1/' "$scratch/full" >"$scratch/clock"
reject final 6 "$scratch/clock"
sed '14p' "$scratch/full" >"$scratch/duplicate"
reject final 6 "$scratch/duplicate"
printf 'Foreground witness and ledger checks passed\n'
