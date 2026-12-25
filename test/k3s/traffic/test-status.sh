#!/bin/sh
# Mock the control-guest boundary. The real debt schema is exercised by guest-k3s.
set -eu
fixture=$(CDPATH='' cd -- "$(dirname -- "$0")" && pwd)
out=$(mktemp -d)
trap 'rm -rf "$out"' EXIT
. "$fixture/status.sh"
fail() { echo "$*" >&2; exit 1; }
sleep() { :; }
validate() { [ "$1 $2 $3" = "debt 1 3" ] && grep -Fxq '{"entries":3}'; }
router_exec() {
    [ "$*" = '8 forge-service repair-status /data' ] || exit 100
    attempt=$(($(cat "$out/tries") + 1))
    echo "$attempt" >"$out/tries"
    [ "$attempt" -le 5 ] || exit 101
    case "$scenario/$attempt" in
        transient/1|busy/*|partial/*|other/*)
            echo 'Error: "repair status busy"' >&2
            echo 'command terminated with exit code 1' >&2
            if [ "$scenario" = partial ]; then echo '{"entries":3}'; fi
            if [ "$scenario" = other ]; then echo "another failure" >&2; fi
            return 1 ;;
        outage/*) echo 'transport closed' >&2; return 1 ;;
        malformed/*) echo '{"entries":3,"garbled":true}' ;;
        *) echo '{"entries":3}' ;;
    esac
}
run_check() {
    scenario=$1
    echo 0 >"$out/tries"
    if observed=$(debt "$scenario" 2>"$out/$scenario.stderr"); then
        [ "$2" = "$observed" ] || fail "unexpected $scenario response $observed"
    else
        [ "$2" = fail ] || fail "$scenario did not recover"
    fi
    [ "$(cat "$out/tries")" = "$3" ] || fail "$scenario used the wrong retry count"
}
run_check ok 3 1
run_check transient 3 2
run_check busy fail 5
run_check partial fail 1
run_check other fail 1
run_check outage fail 1
run_check malformed fail 1
echo "Repair status sampling checks passed"
