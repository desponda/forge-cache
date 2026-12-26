#!/bin/sh
# Deterministic probe receipts, with no live routers or guest services.
set -eu
export LC_ALL=C
case "$#:${1:-}" in
    0:|1:--emit-pooled) ;;
    *) printf 'usage: %s [--emit-pooled]\n' "$0" >&2; exit 2 ;;
esac
case "$0" in
    */*) here=${0%/*} ;;
    *) here=. ;;
esac
check=$here/outage-evidence.sh
tmp=$(mktemp -d "${TMPDIR:-/tmp}/forge-outage-evidence.XXXXXX")
trap 'rm -rf "$tmp"' EXIT
trap 'exit 1' HUP INT TERM

# Values from the fixed guest-load corpus and action namespace. Emit a
# deliberately interleaved first write on each lane, then finish in ID order.
awk '
    function row(id, event, begin, start, cas, ack, verified,    text) {
        text = sprintf("{\"event\":\"%s\",\"mode\":\"outage\",\"id\":%d,", event, id)
        text = text sprintf("\"expected_group\":%d,\"write_port\":%d,\"read_port\":%d,",
                            id < 262, 19000 + id % 2, 19001 - id % 2)
        text = text sprintf("\"sha256\":\"%s\",\"action_sha256\":\"%s\",\"size_bytes\":131072,\"begin_us\":%d",
                            blob[id], action[id], begin)
        if (start) text = text sprintf(",\"write_start_us\":%d,\"cas_ack_us\":%d", start, cas)
        if (ack) text = text sprintf(",\"action_ack_us\":%d", ack)
        if (verified) text = text sprintf(",\"verified_us\":%d", verified)
        print text ",\"schema\":\"forge-quorum-growth-probe-v1\"}"
    }
    {
        blob[$1] = $2
        action[$1] = $3
    }
    END {
        row(256, "outage_begin", 10, 0, 0, 0, 0)
        row(257, "outage_begin", 30, 0, 0, 0, 0)
        row(256, "outage_cas_ack", 10, 20, 70, 0, 0)
        row(257, "outage_cas_ack", 30, 40, 90, 0, 0)
        row(256, "outage_action_ack", 10, 20, 70, 100, 0)
        row(257, "outage_action_ack", 30, 40, 90, 110, 0)
        row(256, "outage_verified", 10, 20, 70, 100, 120)
        row(257, "outage_verified", 30, 40, 90, 110, 130)
        for (id = 258; id <= 263; id++) {
            t = (id - 256) * 100
            row(id, "outage_begin", t+10, 0, 0, 0, 0)
            row(id, "outage_cas_ack", t+10, t+20, t+30, 0, 0)
            row(id, "outage_action_ack", t+10, t+20, t+30, t+40, 0)
            row(id, "outage_verified", t+10, t+20, t+30, t+40, t+70)
        }
        print "{\"event\":\"summary\",\"mode\":\"outage\",\"first\":256,\"count\":8," \
              "\"ports\":[19000,19001],\"weights\":[1,1],\"group_counts\":[2,6]," \
              "\"cas_acknowledged\":8,\"actions_acknowledged\":8,\"verified_items\":8," \
              "\"verified_routes\":8,\"verified_bytes\":1048576,\"first_write_start_us\":[20,40]," \
              "\"first_cas_ack_us\":[70,90],\"first_write_overlap_us\":30,\"elapsed_us\":800," \
              "\"passed\":true,\"schema\":\"forge-quorum-growth-probe-v1\"}"
    }
' >"$tmp/good" <<'VECTORS'
256 45f2a87ec942aed73678caca327402cfc9674989df3abd1fa6dcb02abf376cd3 da991fb581ff807aba2a78807e63592a41794d0a56eb096c143ce5362430da3e
257 c9314b1e2f0a13348f9675b4aed0b384094c56f68e61a37dd9d2574272be1227 fbe273539d391044385ee34851592569cf025ba915f506242d99d3d6ef2b105d
258 e3f2408a335014f5fedb5a48a142ac555dd5a31c3c2c5ea9d9d9e00fa2316eee de6a54c02565a33311fbecf0e6ecdd151f2d6703485ffcc500457795bf802197
259 e950c6089665acf1f65ec77e5ea3718b252f294cd14511f9aea1d422a69c6157 d50a8a0b0648664a76c60a7020d97bfc1230f4e46b994b20c4ac24134d89ca58
260 b1729ece51b2ff46d6284e00e66f130d16dfcd83662b39e097d130813c402621 b7c4768cf34ddff7939df502c4ccb642263c0ebc711d7c605806a13a62e89795
261 70264fd68ecceef4a6279a9f6b2674833e120f3c4ceae514d724b5fd818d060e 1f1130d5687051dc2bcd3e431017838f1ae0267171bfc2f66109ee2c4055c397
262 49d9f86c97f3e6b060a43908470d6c74b93e7bddad1859b796be274f16bf4fbe 476bca135f5b879ad5aa612cebd82fb4005862b7303c7aec274b7756fa12a9be
263 a4cfd219936e9cc1d951f8c0eae0a9edc43fc3a53c42d8ed1575a0e27f1b58b9 8d8674d666f2eeb604a896955ed774b735546c65f8cd1b5385b0fa7d34d3004f
VECTORS

good=$(sh "$check" "$tmp/good")
[ "$good" = 'outage evidence verified: items=8 first_write_overlap_us=30' ]
sed '33s/"first_write_overlap_us":30/"first_write_overlap_us":29/' "$tmp/good" >"$tmp/rounded"
rounded=$(sh "$check" "$tmp/rounded")
[ "$rounded" = 'outage evidence verified: items=8 first_write_overlap_us=29' ]

reject() {
    if sh "$check" "$tmp/bad" >"$tmp/result" 2>"$tmp/error"; then
        printf 'accepted %s\n' "$1" >&2
        exit 1
    fi
    if [ -s "$tmp/result" ] || ! grep -F "$2" "$tmp/error" >/dev/null; then
        printf 'wrong refusal for %s\n' "$1" >&2
        cat "$tmp/error" >&2
        exit 1
    fi
}

sed 's/19001/19000/g' "$tmp/good" >"$tmp/pooled"
[ "$(sh "$check" "$tmp/pooled" pooled)" = "$good" ]
if [ "$#" -eq 1 ]; then
    cat "$tmp/pooled"
    exit 0
fi
cp "$tmp/pooled" "$tmp/bad"
reject 'pooled receipt without explicit mode' 'wrong read_port'
if sh "$check" "$tmp/good" pooled >"$tmp/result" 2>"$tmp/error"; then
    printf '%s\n' 'accepted a legacy two-port receipt in pooled mode' >&2
    exit 1
fi
[ ! -s "$tmp/result" ] && grep -Fq 'wrong read_port' "$tmp/error"

sed '7d' "$tmp/good" >"$tmp/bad"
reject 'missing verified row' 'ID out of order'
sed '1s/"write_port":19000,"read_port":19001/"write_port":19001,"read_port":19000/' "$tmp/good" >"$tmp/bad"
reject 'swapped ports' 'wrong write_port'
awk 'NR == 8 { print previous; next } { print; previous = $0 }' "$tmp/good" >"$tmp/bad"
reject 'duplicate verification' 'ID out of order'
sed '1s/"id":256/"id":256,"id":256/' "$tmp/good" >"$tmp/bad"
reject 'duplicate field' 'duplicate field id'
sed '33s/"first_cas_ack_us":\[70,90\]/"first_cas_ack_us":[69,90]/' "$tmp/good" >"$tmp/bad"
reject 'stale summary endpoints' 'wrong first_cas_ack_us'
sed '33s/"elapsed_us":800/"elapsed_us":769/' "$tmp/good" >"$tmp/bad"
reject 'stale summary elapsed time' 'summary predates the final readback'
sed '33s/"first_write_overlap_us":30/"first_write_overlap_us":0/' "$tmp/good" >"$tmp/bad"
reject 'zero overlap' 'does not prove positive first-write overlap'
sed '33s/"first_write_overlap_us":30/"first_write_overlap_us":31/' "$tmp/good" >"$tmp/bad"
reject 'inflated overlap' 'does not prove positive first-write overlap'
sed '/"id":257/s/"write_start_us":40/"write_start_us":70/;33s/\[20,40\]/[20,70]/' "$tmp/good" >"$tmp/bad"
reject 'first writes that only touch at the endpoint' 'does not prove positive first-write overlap'
sed '1s/"expected_group":1/"expected_group":0/' "$tmp/good" >"$tmp/bad"
reject 'wrong owner group' 'wrong expected_group'
sed 's/da991fb581ff807aba2a78807e63592a41794d0a56eb096c143ce5362430da3e/fbe273539d391044385ee34851592569cf025ba915f506242d99d3d6ef2b105d/g' "$tmp/good" >"$tmp/bad"
reject 'consistent wrong action digest' 'wrong action_sha256'
awk 'NR == 33 { printf "%s", $0; next } 1' "$tmp/good" >"$tmp/bad"
reject 'unterminated summary' 'expected exactly 33 newline-terminated rows'
awk 'BEGIN { for (i=0; i<32769; i++) printf "x" }' >"$tmp/bad"
reject 'overlarge receipt' 'exceeds 32768 bytes'

printf '%s\n' 'PASS outage evidence fixtures'
