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
bounded_marker() {
    [ "$case_name:$1" != no-close:owner4-routes-closed ] || fail 'router closure not confirmed'
    printf 'marker %s\n' "$1"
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
    case_name=$1 rev=10 out=$tmp/$1
    mkdir "$out"
    printf 'original CONFIG\n' >"$out/large-committed.bin"
    printf '10\n' >"$out/large-committed.revision"
    live_loss_controller
)
controller success >"$tmp/controller.log"
cat >"$tmp/expected" <<'ROWS'
report large-cold
marker owner4-cut
marker owner4-routes-closed
report large-disk-loss
status large-live-loss-status
ROWS
cmp "$tmp/expected" "$tmp/controller.log"
for bad in no-close changed-config changed-revision; do
    if controller "$bad" >"$tmp/$bad.log" 2>"$tmp/$bad.error"; then fail "accepted $bad"; fi
    ! grep -q '^status ' "$tmp/$bad.log" || fail 'reported success despite changed state'
done
! grep -q '^report large-disk-loss$' "$tmp/no-close.log" || fail 'released client before both relays closed'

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
