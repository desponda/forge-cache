#!/bin/sh
# Host-only checks. The launcher below writes synthetic serial transcripts.
set -eu
runner=$(dirname "$0")/run-pairs.sh
root=$(mktemp -d "${TMPDIR:-/tmp}/forge-growth-mock.XXXXXXXX")
trap 'rm -rf "$root"' EXIT
trap 'exit 1' HUP INT TERM

mkdir "$root/tools"
for tool in guest-load guest-usage disk-deltas unpaced paced; do
    printf '#!/bin/sh\n# %s\nexit 99\n' "$tool" >"$root/tools/$tool"
done
chmod +x "$root/tools/"*
cat >"$root/mock" <<'MOCK'
#!/bin/sh
set -eu
[ "$(pwd -P)" = "$(cd "$1" && pwd -P)" ]
phase=$(sed -n '1p' bin/settings)
trial=$(sed -n '3p' bin/settings)
case "$phase" in
    exp) [ "$2" = - ] ;;
    re) [ "$2" = "${1%/*}/${trial}exp" ] ;;
    au) [ "$2" = "${1%/*}/${trial}re" ] ;;
    *) exit 91 ;;
esac
test -f bin/run.sh && test -x bin/forge-service
printf 'LAN sent=1 dropped=0 retries=0\nLAN sent=2 dropped=1 retries=0\n'
for node in 1 2 3 4 5 6 7; do
    printf 'slot=%s\r\ninterior\rbyte\r\nFORGE_VM_EXIT=0\r\n' "$node" >"node$node.log"
done
case "${MOCK_FAILURE-}" in
    repeated) printf 'FORGE_VM_EXIT=0\r\n' >>node2.log ;;
    nonzero) printf 'FORGE_VM_EXIT=7\r\n' >node2.log ;;
    missing) printf 'no exit\r\n' >node2.log ;;
    oversized) dd if=/dev/zero bs=1024 count=65 of=node2.log 2>/dev/null ;;
    launcher) echo 'adapter failure and saved diagnostics' >&2; exit 11 ;;
esac
MOCK
chmod +x "$root/mock"

run_wide() {
    "$runner" wide "$1" "$root/mock" "$root/tools" "$root/tools/unpaced" "$root/tools/paced"
}

run_wide "$root/good" >"$root/result" 2>&1 || { cat "$root/result" >&2; exit 1; }
[ "$(awk '/ complete$/ {count++} END {print count+0}' "$root/good/trials.log")" = 18 ]
printf 'slot=2\ninterior\rbyte\nFORGE_VM_EXIT=0\n' >"$root/expected"
cmp "$root/expected" "$root/good/u1exp/node2.log"
cmp "$root/expected" "$root/good/p3au/node2.log"

for failure in repeated nonzero missing oversized launcher; do
    MOCK_FAILURE=$failure
    export MOCK_FAILURE
    if run_wide "$root/$failure" >"$root/result" 2>&1; then
        echo "Unexpected success with $failure" >&2
        exit 1
    fi
    [ ! -d "$root/$failure/u1re" ]
    if grep -q ' complete$' "$root/$failure/trials.log"; then exit 1; fi
done
cmp "$root/expected" "$root/launcher/u1exp/node2.log"
grep -q 'adapter failure and saved diagnostics' "$root/launcher/u1exp/launcher.stderr"
if "$runner" invalid "$root/bad-profile" "$root/mock" "$root/tools" \
    "$root/tools/unpaced" "$root/tools/paced" >"$root/result" 2>&1; then
    exit 1
fi
[ ! -e "$root/bad-profile" ]
echo 'Mock guest launcher checks passed'
