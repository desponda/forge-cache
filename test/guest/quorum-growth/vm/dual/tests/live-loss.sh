#!/bin/sh
# Exercise the live-loss shell gates against local synthetic receipts only.
set -efu
umask 077
here=$(cd "$(dirname "$0")/.." && pwd -P)
tmp=$(mktemp -d "${TMPDIR:-/tmp}/forge-live-loss-test.XXXXXX")
trap 'rm -r -- "$tmp"' EXIT
. "$here/large/live-loss.sh"

fail() { printf '%s\n' "$*" >&2; exit 1; }
large_probe() {
    [ "$2" = "$out/large-committed.bin" ] || fail 'wrong CONFIG input'
    case "$1:$3" in large-cold:22|large-disk-loss:19) ;; *) fail 'wrong report count';; esac
    printf 'report %s\n' "$1"
}
probe_row() {
    printf '{"verb":"%s","op":"%s","via":"a","key":"%s","sha256":"%s","size":%s,"pin":null,"code":0}\n' \
        "$1" "$2" "$3" "$(printf '%064d' 1)" "$4"
}
held_rows() {
    probe_row large-live-held read file 16777253
    case "$case_name" in
        short-held) ;;
        wrong-size) probe_row large-live-held read sidecar 96 ;;
        *) probe_row large-live-held read sidecar 97 ;;
    esac
}
launch() {
    [ "$#" = 6 ] && [ "$1" = large-live-stream ] && [ "$2" = 16384 ] &&
        [ "$3" = /host/client ] && [ "$4" = large-live-stream ] &&
        [ "$5" = "$config" ] && [ "$6" = "$out/large-committed.bin" ] || fail 'wrong held command'
    : >"$out/large-live-stream.err"
    {
        probe_row large-live-warm read file 16777253
        probe_row large-live-warm read file 16777253
        probe_row large-live-warm read file 16777253
        if [ "$case_name" != missing-prefix ]; then probe_row large-live-warm get_action action 89; fi
        if [ "$case_name" = partial-prefix ]; then printf '{"verb":'; fi
    } >"$out/large-live-stream.out"
}
running() {
    [ "$1" = large-live-stream ] || fail 'unexpected job'
    [ "$case_name" != failed-warm ]
}
seconds() {
    if [ "$case_name" = missing-prefix ] && [ -f "$out/large-live-stream.out" ]; then
        printf '30\n'
    else
        printf '10\n'
    fi
}
sleep() { fail 'synthetic test unexpectedly waited'; }
live_loss_owner_marker() {
    grep -Fxq 'DUAL_REPORT_END large-live-warm' "$out/trace" || return 1
    case "$1" in
        owner4-cut) return 0 ;;
        owner4-routes-closed)
            if [ "$case_name" = early-held ]; then return 1; fi
            if [ "$case_name" = marker-race ] && [ ! -f "$out/closed" ]; then
                : >"$out/closed"
                held_rows >>"$out/large-live-stream.out"
                return 1
            fi
            [ -f "$out/cut" ]
            ;;
        *) fail 'unexpected marker' ;;
    esac
}
bounded_marker() {
    [ "$2" = 1 ] || fail 'unexpected marker validation budget'
    [ "$case_name:$1" != no-close:owner4-routes-closed ] || fail 'router closure not confirmed'
    case "$1" in
        owner4-cut)
            : >"$out/cut"
            if [ "$case_name" = early-held ]; then held_rows >>"$out/large-live-stream.out"; fi
            ;;
        owner4-routes-closed)
            if [ "$case_name" != marker-race ]; then held_rows >>"$out/large-live-stream.out"; fi
            if [ "$case_name" = changed-prefix ]; then
                sed '1s/0001"/0002"/' "$out/large-live-stream.out" >"$out/modified"
                mv "$out/modified" "$out/large-live-stream.out"
            fi
            ;;
        *) fail 'unexpected marker validation' ;;
    esac
    printf 'marker %s\n' "$1"
}
complete() {
    if [ "$case_name" = failed-warm ]; then
        [ "$*" = 'large-live-stream 1 16384' ] || fail 'wrong failed-client drain budget'
        fail 'held client failed before warm report'
    fi
    [ "$*" = 'large-live-stream 55 16384' ] || fail 'wrong held completion budget'
    [ "$case_name" != failed-held ] || fail 'held client failed'
}
snapshot_config() {
    [ "$1" = large-live-loss-cut ] || fail 'wrong CONFIG checkpoint'
    cp "$out/large-committed.bin" "$out/$1.bin"
    cp "$out/large-committed.revision" "$out/$1.revision"
    case "$case_name" in
        changed-config) printf 'different\n' >"$out/$1.bin" ;;
        changed-revision) printf '11\n' >"$out/$1.revision" ;;
    esac
}
status_check() {
    [ "$*" = 'large-live-loss-status active 2 4 10' ] || fail 'wrong final catalog gate'
    printf 'status %s\n' "$1"
}
controller() (
    case_name=$1 rev=10 config=$tmp/catalog.conf out=$tmp/$1
    mkdir "$out"
    printf 'original CONFIG\n' >"$out/large-committed.bin"
    printf '10\n' >"$out/large-committed.revision"
    live_loss_controller >"$out/trace"
)
for good in success marker-race; do
    controller "$good"
    cat >"$tmp/expected" <<'ROWS'
report large-cold
DUAL_REPORT large-live-warm
DUAL_REPORT_END large-live-warm
marker owner4-cut
marker owner4-routes-closed
DUAL_REPORT large-live-held
DUAL_REPORT_END large-live-held
report large-disk-loss
status large-live-loss-status
ROWS
    awk '!/^\{/' "$tmp/$good/trace" | cmp "$tmp/expected" -
    [ "$(grep -c '^{' "$tmp/$good/trace")" -eq 6 ] || fail 'wrong emitted receipt count'
done
for bad in no-close changed-config changed-revision missing-prefix partial-prefix changed-prefix \
    short-held wrong-size failed-warm failed-held early-held; do
    if controller "$bad" 2>"$tmp/$bad.error"; then fail "accepted $bad"; fi
    ! grep -q '^status ' "$tmp/$bad/trace" || fail "reported success for $bad"
    ! grep -q 'unexpectedly waited' "$tmp/$bad.error" || fail "hung on $bad"
    case "$bad" in
        missing-prefix|partial-prefix|failed-warm)
            ! grep -q '^DUAL_REPORT large-live-warm$' "$tmp/$bad/trace" || fail "published bad warm prefix for $bad"
            ;;
    esac
    case "$bad" in
        changed-config|changed-revision) ;;
        *)
            ! grep -q '^DUAL_REPORT large-live-held$' "$tmp/$bad/trace" || fail "published failed held result for $bad"
            ! grep -q '^report large-disk-loss$' "$tmp/$bad/trace" || fail "started degraded checks for $bad"
            ;;
    esac
done

out=$tmp/relay role=router-a
mkdir "$out"
open='LAB_RELAY_OWNER4 role=router-a state=open'
warm='LAB_RELAY_OWNER4 role=router-a state=warm bytes=1048576'
closed='LAB_RELAY_OWNER4 role=router-a state=closed'
printf 'LAB_RELAY_READY role=router-a\n%s\n' "$open" >"$out/relay.out"
live_loss_relay_sample initial
printf '%s\n' "$warm" >>"$out/relay.out"
[ "$(live_loss_relay_sample waiting)" = 1048576 ] || fail 'lost warm bytes'
printf '%s\n' "$closed" >>"$out/relay.out"
[ "$(live_loss_relay_sample closed)" = 1048576 ] || fail 'lost final warm bytes'
printf '%s\n%s\n' "$open" "$closed" >"$out/relay.out"
[ -z "$(live_loss_relay_sample closed)" ] || fail 'fabricated a warm witness for the other router'
for bad in 'role=router-b state=warm bytes=1048576' 'role=router-a state=warm bytes=1048575' \
    'role=router-a state=warm bytes=01048576' 'role=router-a state=open'; do
    printf '%s\nLAB_RELAY_OWNER4 %s\n%s\n' "$open" "$bad" "$closed" >"$out/relay.out"
    if live_loss_relay_sample closed; then fail "accepted malformed relay receipt: $bad"; fi
done
printf '%s\n%s\n%s\n' "$open" "$closed" "$warm" >"$out/relay.out"
if live_loss_relay_sample closed; then fail 'accepted warm receipt after close'; fi

trial=$tmp/staged
mkdir -p "$trial/inputs" "$trial/fresh/bin" "$trial/reopen/bin" "$trial/live-loss/bin"
printf 'shared-large-append-v1\n' >"$trial/inputs/profile"
cp "$trial/inputs/profile" "$trial/fresh/bin/"
cp "$trial/inputs/profile" "$trial/reopen/bin/"
printf 'shared-large-live-loss-v1 owner=4\n' >"$trial/inputs/live-loss-plan"
cp "$trial/inputs/live-loss-plan" "$trial/live-loss/bin/"
printf '#!/bin/sh\nprintf "%%s\\n" "$1"\n' >"$trial/dual-host"
chmod 0500 "$trial/dual-host"
manifests() (
    cd "$trial"
    shasum -a 256 inputs/profile inputs/live-loss-plan dual-host >inputs.sha256
    shasum -a 256 fresh/bin/profile reopen/bin/profile >phase-inputs.sha256
    shasum -a 256 live-loss/bin/live-loss-plan >live-loss-inputs.sha256
)
manifests
[ "$("$here/verify.sh" "$trial")" = verify-large ] || fail 'default verification entered the extra phase'
[ "$("$here/verify.sh" --live-loss "$trial")" = verify-live-loss ] || fail 'wrong live verification entry point'
printf 'shared-large-live-loss-v1 owner=5\n' >"$trial/live-loss/bin/live-loss-plan"
manifests
if "$here/verify.sh" --live-loss "$trial"; then fail 'accepted another victim with valid hashes'; fi
printf 'live-loss shell gates passed\n'
