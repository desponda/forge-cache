#!/bin/sh
# Usage: sh test/guest/quorum/test-voter.sh [path/to/voter.sh]
# All service commands are local fakes. No real guest, mount or network access.
set -eu
umask 077
export LC_ALL=C
script_dir=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
[ "$#" -le 1 ] || exit 2
voter_source=${1:-"$script_dir/voter.sh"}
suite=$(mktemp -d /tmp/forge-test-voter.XXXXXX)
trap 'rm -rf -- "$suite"' EXIT
trap 'exit 1' HUP INT TERM

die() {
    printf 'test-voter: %s\n' "$*" >&2
    if [ -n "${fixture-}" ]; then
        for log in out err launches; do
            [ ! -f "$fixture/$log" ] || tail -c 4096 "$fixture/$log" >&2
        done
    fi
    exit 1
}

mkdir "$suite/bin"
export FIXTURE_BIN="$suite/bin"
cat >"$FIXTURE_BIN/ip" <<'SH'
#!/bin/sh
set -eu
slot=$(cat "$FIXTURE/slot")
case "$*" in
    '-4 addr show')
        octet=$((slot + 1))
        [ "$(cat "$FIXTURE/scenario")" != wrong-address ] || octet=9
        printf '    inet 127.0.0.1/8 scope host lo\n    inet 198.51.100.%s/24 scope global eth0\n' "$octet"
        ;;
    '-4 route show') printf '198.51.100.0/24 dev eth0 scope link\n' ;;
    '-6 route show') : ;;
    *) exit 1 ;;
esac
SH

cat >"$FIXTURE_BIN/timeout" <<'SH'
#!/bin/sh
set -eu
case "$1:$2:$3:$4" in
    -k:1:4:env) shift 3; exec "$@" ;;
    -k:1:5:sync) [ "$#" -eq 4 ] ;;
    *) exit 1 ;;
esac
SH

cat >"$FIXTURE_BIN/sleep" <<'SH'
#!/bin/sh
set -eu
case "$*" in
    1) step=10 ;;
    .1|0.1)
        step=1
        polls=$(cat "$FIXTURE/stop-polls")
        printf '%s\n' "$((polls + 1))" >"$FIXTURE/next-polls"
        mv "$FIXTURE/next-polls" "$FIXTURE/stop-polls"
        ;;
    *) exit 1 ;;
esac
read -r clock rest <"$FIXTURE/uptime"
fraction=${clock#*.}
tenths=$((${clock%.*} * 10 + ${fraction%?} + step))
printf '%s.%s0 0.00\n' "$((tenths / 10))" "$((tenths % 10))" >"$FIXTURE/next-clock"
mv "$FIXTURE/next-clock" "$FIXTURE/uptime"
slot=$(cat "$FIXTURE/slot")
if grep -qx "VOTER_READY slot=$slot" "$FIXTURE/out"; then
    case "$(cat "$FIXTURE/phase"):$slot" in
        reopen:*|fresh:3)
            [ -f "$FIXTURE/manual-finish" ] || touch "$FIXTURE/host/finish"
            ;;
        fresh:1|fresh:2)
            touch "$FIXTURE/host/down$slot"
            if grep -qx "VOTER_DOWN slot=$slot" "$FIXTURE/out"; then
                touch "$FIXTURE/host/restore"
            fi
            if grep -qx "VOTER_REJOINED slot=$slot" "$FIXTURE/out"; then
                touch "$FIXTURE/host/finish"
            fi
            ;;
    esac
fi
/bin/sleep 0.02
SH

cat >"$FIXTURE_BIN/etcd" <<'SH'
#!/bin/sh
set -eu
fixture=${TMPDIR%/data}
slot=$(cat "$fixture/slot")
scenario=$(cat "$fixture/scenario")
case "$slot" in
    1) client=http://198.51.100.2:19201 peer=http://198.51.100.2:19301 ;;
    2) client=http://198.51.100.3:19202 peer=http://198.51.100.3:19302 ;;
    3) client=http://198.51.100.4:19203 peer=http://198.51.100.4:19303 ;;
esac
printf '%s\n' "$$" >>"$fixture/service-pids"
[ "$*" = "--name voter$slot --data-dir $TMPDIR/etcd --listen-client-urls $client --advertise-client-urls $client --listen-peer-urls $peer --initial-advertise-peer-urls $peer --initial-cluster voter1=http://198.51.100.2:19301,voter2=http://198.51.100.3:19302,voter3=http://198.51.100.4:19303 --initial-cluster-token forge-quorum-guest-v1 --initial-cluster-state new --log-level warn --quota-backend-bytes 16777216 --max-wals 2 --max-snapshots 2" ] ||
    { printf 'bad fake etcd arguments\n' >&2; exit 1; }
if [ "$scenario" = early-exit ]; then
    printf 'fake etcd bind failure\n' >&2
    exit 42
fi
db=$TMPDIR/etcd/member/snap/db
wal=$TMPDIR/etcd/member/wal/0000000000000000-0000000000000000.wal
if [ -s "$db" ] && [ -s "$wal" ]; then
    printf 'reopened\n' >>"$fixture/launches"
else
    [ ! -e "$fixture/launches" ] || exit 1
    mkdir -p "$(dirname "$db")" "$(dirname "$wal")"
    printf 'original backend\n' >"$db"
    printf 'original WAL\n' >"$wal"
    printf 'new\n' >"$fixture/launches"
fi
printf '%s\n' "$$" >"$fixture/service-ready"
stop() {
    printf 'TERM\n' >>"$fixture/terminations"
    case "$scenario" in
        slow-term)
            until [ "$(cat "$fixture/stop-polls")" -ge 71 ]; do
                /bin/sleep 0.01 </dev/null >/dev/null 2>&1
            done
            ;;
        stuck-term)
            while [ -d "$fixture" ] && [ ! -f "$fixture/abort" ]; do
                /bin/sleep 0.03 </dev/null >/dev/null 2>&1
            done
            exit 42
            ;;
    esac
    exit 0
}
trap stop TERM
while [ -d "$fixture" ] && [ ! -f "$fixture/abort" ]; do
    /bin/sleep 0.03 </dev/null >/dev/null 2>&1
done
SH

cat >"$FIXTURE_BIN/etcdctl" <<'SH'
#!/bin/sh
set -eu
fixture=${TMPDIR%/data}
slot=$(cat "$fixture/slot")
scenario=$(cat "$fixture/scenario")
case "$slot" in
    1) endpoint=http://198.51.100.2:19201 member=18446744073709551611 ;;
    2) endpoint=http://198.51.100.3:19202 member=18446744073709551612 ;;
    3) endpoint=http://198.51.100.4:19203 member=18446744073709551613 ;;
esac
[ "$1:$2:$3" = "--endpoints=$endpoint:--dial-timeout=1s:--command-timeout=2s" ] || exit 1
shift 3
[ -s "$fixture/service-ready" ] && kill -0 "$(cat "$fixture/service-ready")" 2>/dev/null || exit 1
case "$*" in
    'endpoint health')
        if [ "$scenario" = no-health ]; then printf 'fake endpoint unhealthy\n' >&2; exit 1; fi
        ;;
    '--write-out=json endpoint status')
        if [ "$scenario" = stale-member ] && [ "$(tail -n 1 "$fixture/launches")" = reopened ]; then
            member=18446744073709551614
        fi
        printf '[{"Endpoint":"%s","Status":{"header":{"cluster_id":18446744073709551615,"member_id":%s},"version":"3.7.5"}}]\n' "$endpoint" "$member"
        ;;
    '--write-out=simple member list')
        peer=19303
        if [ "$scenario" = wrong-peer ]; then peer=19304; fi
        printf 'fffffffffffffffd, started, voter3, http://198.51.100.4:%s, http://198.51.100.4:19203, false\n' "$peer"
        printf 'fffffffffffffffb, started, voter1, http://198.51.100.2:19301, http://198.51.100.2:19201, false\n'
        printf 'fffffffffffffffc, started, voter2, http://198.51.100.3:19302, http://198.51.100.3:19202, false\n'
        ;;
    *) exit 1 ;;
esac
SH
chmod +x "$FIXTURE_BIN/"*

prepare() {
    fixture=$suite/$1
    mkdir -p "$fixture/data" "$fixture/host"
    ln -s "$FIXTURE_BIN/etcd" "$FIXTURE_BIN/etcdctl" "$fixture/host/"
    printf '%s\n' "$2" >"$fixture/slot"
    printf '%s\n' "$3" >"$fixture/scenario"
    printf '/dev/mock %s/data ext4 rw,noatime 0 0\nmock %s/host virtiofs ro 0 0\n' \
        "$fixture" "$fixture" >"$fixture/mounts"
    # Keep the production logic and redirect only its guest paths and proc inputs.
    sed -e "s|/host|$fixture/host|g" -e "s|/data|$fixture/data|g" \
        -e "s|/proc/mounts|$fixture/mounts|g" -e "s|/proc/uptime|$fixture/uptime|g" \
        "$voter_source" >"$fixture/voter.sh"
}

run() {
    slot=$(cat "$fixture/slot")
    printf '%s\n' "$1" >"$fixture/phase"
    printf '10.00 0.00\n' >"$fixture/uptime"
    printf '0\n' >"$fixture/stop-polls"
    rm -f "$fixture/stopped" "$fixture/timed-out" "$fixture/host/finish"
    env PATH="$FIXTURE_BIN:$PATH" FIXTURE="$fixture" sh "$fixture/voter.sh" "$slot" "$1" \
        >"$fixture/out" 2>"$fixture/err" &
    runner=$!
    (
        i=0
        while [ ! -f "$fixture/stopped" ] && [ "$i" -lt 250 ]; do
            /bin/sleep 0.04
            i=$((i + 1))
        done
        if [ ! -f "$fixture/stopped" ]; then
            touch "$fixture/timed-out" "$fixture/abort"
            kill -TERM "$runner" 2>/dev/null || :
            /bin/sleep 0.2
            if [ ! -f "$fixture/stopped" ]; then kill -KILL "$runner" 2>/dev/null || :; fi
        fi
    ) &
    watchdog=$!
    result=0
    wait "$runner" || result=$?
    touch "$fixture/stopped"
    wait "$watchdog"
    [ ! -f "$fixture/timed-out" ] || die 'outer test deadline'
    [ ! -e "$fixture/data/.quorum-voter-lock" ] || die 'lock leaked'
    for scratch in "$fixture"/data/.quorum-voter.*; do
        [ ! -e "$scratch" ] || die 'scratch leaked'
    done
    if [ -f "$fixture/service-pids" ]; then
        while read -r child; do
            if kill -0 "$child" 2>/dev/null; then
                die 'etcd child leaked'
            fi
        done <"$fixture/service-pids"
    fi
}

normalize_markers() {
    awk -v slot="$slot" -v scenario="$(cat "$fixture/scenario")" '
        /^VOTER_EXIT / {
            if (NF != 6 || $2 != "slot=" slot ||
                $5 !~ /^start=[0-9]+\.[0-9][0-9]$/ ||
                $6 !~ /^end=[0-9]+\.[0-9][0-9]$/) exit 1
            elapsed = substr($6, 5) - substr($5, 7)
            if (elapsed < 0) exit 1
            if ($3 == "signal=KILL" && ($4 != "status=137" || elapsed > 5)) exit 1
            if ($3 == "signal=TERM" &&
                ($4 != "status=0" || elapsed > 18 || (scenario == "slow-term" && elapsed < 7))) exit 1
            print $1, $2, $3, $4
            next
        }
        { print }
    ' "$fixture/out" >"$fixture/markers" || die 'invalid process exit receipt'
}

expect_success() {
    [ "$result" -eq 0 ] || die 'expected successful phase'
    printf '%s\n' "$@" >"$fixture/expected"
    normalize_markers
    cmp -s "$fixture/expected" "$fixture/markers" || die 'incorrect phase markers'
}

expect_failure() {
    [ "$result" -ne 0 ] || die 'expected failed phase'
    grep -qF "$1" "$fixture/err" || die "missing diagnostic: $1"
    if grep -q '^VOTER_FINISHED ' "$fixture/out"; then die 'failed phase claimed finish'; fi
}

for number in 1 2 3; do
    prepare "slot-$number" "$number" ok
    run fresh
    if [ "$number" -eq 3 ]; then
        expect_success "VOTER_READY slot=$number" \
            "VOTER_EXIT slot=$number signal=TERM status=0" "VOTER_FINISHED slot=$number"
        [ "$(cat "$fixture/launches")" = new ] || die 'slot 3 restarted'
    else
        expect_success "VOTER_READY slot=$number" "VOTER_EXIT slot=$number signal=KILL status=137" \
            "VOTER_DOWN slot=$number" "VOTER_REJOINED slot=$number" \
            "VOTER_EXIT slot=$number signal=TERM status=0" "VOTER_FINISHED slot=$number"
        [ "$(cat "$fixture/launches")" = "$(printf 'new\nreopened')" ] || die 'did not reopen original WAL'
    fi
    grep -qx "slot=$number" "$fixture/data/quorum-voter.identity" || die 'wrong identity receipt slot'
    cp "$fixture/data/quorum-voter.identity" "$fixture/original"
done

# Reopen concurrently and release one finish marker only after all three voters are ready.
reopen_slot() (
    fixture=$suite/slot-$1
    number=$1
    run reopen
    expect_success "VOTER_READY slot=$number" \
        "VOTER_EXIT slot=$number signal=TERM status=0" "VOTER_FINISHED slot=$number"
    cmp -s "$fixture/original" "$fixture/data/quorum-voter.identity" || die 'identity receipt changed'
    [ "$(tail -n 1 "$fixture/launches")" = reopened ] || die 'cold reopen did not use original WAL'
    [ "$(cat "$fixture/terminations")" = "$(printf 'TERM\nTERM')" ] || die 'wrong number of graceful stops'
    [ "$(cat "$fixture/data/etcd/member/snap/db")" = 'original backend' ] || die 'backend changed'
    [ "$(cat "$fixture/data/etcd/member/wal/"*.wal)" = 'original WAL' ] || die 'WAL changed'
)
printf 'slow-term\n' >"$suite/slot-1/scenario"
for number in 1 2 3; do
    touch "$suite/slot-$number/manual-finish"
    : >"$suite/slot-$number/out"
done
reopen_slot 1 & reopen1=$!
reopen_slot 2 & reopen2=$!
reopen_slot 3 & reopen3=$!
attempts=0
until grep -qx 'VOTER_READY slot=1' "$suite/slot-1/out" &&
    grep -qx 'VOTER_READY slot=2' "$suite/slot-2/out" &&
    grep -qx 'VOTER_READY slot=3' "$suite/slot-3/out"; do
    if [ "$attempts" -ge 100 ]; then
        for number in 1 2 3; do touch "$suite/slot-$number/abort"; done
        for child in "$reopen1" "$reopen2" "$reopen3"; do wait "$child" || :; done
        die 'concurrent reopen readiness deadline'
    fi
    attempts=$((attempts + 1))
    /bin/sleep 0.02
done
for number in 1 2 3; do
    ln -s "$suite/finish" "$suite/slot-$number/host/finish"
done
touch "$suite/finish"
reopen_result=0
for child in "$reopen1" "$reopen2" "$reopen3"; do
    wait "$child" || reopen_result=1
done
[ "$reopen_result" -eq 0 ] || die 'concurrent reopen failed'
fixture=$suite/slot-3

before=$(cat "$fixture/launches")
cp "$suite/slot-2/original" "$fixture/data/quorum-voter.identity"
run reopen
expect_failure 'saved voter identity is malformed or belongs to a different slot'
[ "$(cat "$fixture/launches")" = "$before" ] || die 'etcd launched with a different slot receipt'
cp "$fixture/original" "$fixture/data/quorum-voter.identity"
rm "$fixture/data/etcd/member/wal/"*.wal
run reopen
expect_failure 'strict reopen requires a nonempty WAL segment'
[ "$(cat "$fixture/launches")" = "$before" ] || die 'etcd launched without a WAL'

prepare stale-member 1 stale-member
run fresh
expect_failure 'voter or cluster identity changed'
printf 'VOTER_READY slot=1\nVOTER_EXIT slot=1 signal=KILL status=137\nVOTER_DOWN slot=1\n' >"$fixture/expected"
normalize_markers
cmp -s "$fixture/expected" "$fixture/markers" || die 'identity failure claimed rejoin'
grep -qx 'cluster=18446744073709551615 member=18446744073709551611' \
    "$fixture/data/quorum-voter.identity" || die 'failed rejoin overwrote original identity'

for fault in no-health wrong-peer early-exit wrong-address; do
    prepare "$fault" 2 "$fault"
    run fresh
    case "$fault" in
        no-health|wrong-peer) expect_failure 'timed out waiting for healthy voter identity' ;;
        early-exit) expect_failure 'etcd exited unexpectedly' ;;
        wrong-address) expect_failure 'expected only 198.51.100.3/24 and IPv4 loopback' ;;
    esac
    [ ! -s "$fixture/out" ] || die 'unready voter emitted a phase marker'
    [ ! -e "$fixture/data/quorum-voter.identity" ] || die 'unready voter published an identity'
done
[ ! -e "$fixture/service-pids" ] || die 'wrong-address voter launched etcd'
prepare stuck-term 3 stuck-term
run fresh
expect_failure 'etcd did not exit after TERM'
[ "$(cat "$fixture/stop-polls")" -eq 180 ] || die 'wrong TERM polling budget'
printf 'VOTER_READY slot=3\n' >"$fixture/expected"
cmp -s "$fixture/expected" "$fixture/out" || die 'TERM timeout claimed a clean exit'
printf 'PASS test-voter: fresh and concurrent reopen, slow TERM, plus eight refusal cases\n'
