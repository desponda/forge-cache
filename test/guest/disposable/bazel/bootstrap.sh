#!/bin/sh
# Slot 7 only. The parent guest runner owns the data mount and LAN.
set -eu
umask 077
export LC_ALL=C PATH=/bin:/sbin:/usr/bin:/usr/sbin

fail() { printf 'disposable Bazel bootstrap: %s\n' "$*" >&2; exit 1; }

[ "$#" -eq 1 ] || fail 'usage: bootstrap.sh seed|warm|down|return'
requested=$1
mode=${requested#live-}
case "$requested" in
    seed|warm|down|return|live-seed|live-warm|live-down|live-return|live-middle|live-grown|live-carry|live-steady|live-middle-steady) ;;
    *) fail 'invalid mode' ;;
esac

awk '
    $2 == "/host" { host++; if ($3 == "virtiofs" && $4 ~ /(^|,)ro(,|$)/) ro++ }
    $2 == "/data" { data++; if ($3 == "ext4" && $4 ~ /(^|,)rw(,|$)/) rw++ }
    $2 == "/tmp" && $3 == "tmpfs" { run++ }
    END { exit !(host == 1 && ro == 1 && data == 1 && rw == 1 && run == 1) }
' /proc/mounts || fail 'expected guest read-only inputs, writable ext4 scratch and volatile /tmp'
for file in rootfs.tgz forge-service bazel fixture.sh BUILD.bazel client.sh refusal-proof; do
    [ -f "/host/$file" ] && [ ! -L "/host/$file" ] && [ -s "/host/$file" ] ||
        fail "missing regular staged input $file"
done
[ ! -e "/data/$mode" ] && [ ! -L "/data/$mode" ] || fail "mode $mode already used"

root=$(mktemp -d /tmp/disposable-bazel.XXXXXX)
receipt=
created_dev_fd=0

tail_log() {
    if [ -f "$1" ] && [ ! -L "$1" ] && [ -s "$1" ]; then
        printf '%s tail:\n' "$2" >&2
        tail -c 2048 "$1" >&2 || :
        printf '\n' >&2
    fi
}

detach() {
    # Consult the actual mount table even if a signal arrived immediately
    # after mount returned, before the script could record the new mount.
    entry=$(awk -v point="$1" '$5 == point { print "mounted"; exit }' /proc/self/mountinfo) ||
        return 1
    [ -z "$entry" ] || timeout -k 1 8 umount "$1" >&2 || {
        printf 'disposable Bazel bootstrap: could not detach %s\n' "$1" >&2
        return 1
    }
}

cleanup() {
    status=$?
    trap - 0
    trap '' HUP INT TERM
    if [ "$status" -ne 0 ]; then
        tail_log "$root/client.err" 'client stderr'
        tail_log "$root/client.out" 'client stdout'
    fi
    detach "$root/scratch" || status=1
    if [ "$created_dev_fd" -eq 1 ]; then
        rm -f "$root/dev/fd" >&2 || status=1
    fi
    detach "$root/dev" || status=1
    detach "$root/sys" || status=1
    detach "$root/proc" || status=1
    detach "$root" || status=1
    rmdir "$root" >&2 || status=1
    if [ "$status" -ne 0 ]; then
        for log in bazel-version first.log second.log first.explain.stderr second.explain.stderr; do
            tail_log "/data/$mode/$log" "$mode/$log"
        done
    else
        printf '%s\n' "$receipt" || status=1
    fi
    exit "$status"
}
trap cleanup 0
trap 'exit 130' INT
trap 'exit 143' HUP TERM

mount -t tmpfs -o size=640m,mode=0700 tmpfs "$root" >&2
tar -xzf /host/rootfs.tgz -C "$root" >&2
for path in proc sys dev; do
    [ -d "$root/$path" ] && [ ! -L "$root/$path" ] || fail "invalid rootfs /$path"
done
mkdir "$root/tools" "$root/scratch"
cp /host/forge-service /host/bazel /host/fixture.sh /host/BUILD.bazel /host/client.sh /host/refusal-proof "$root/tools/"
chmod 0555 "$root/tools/forge-service" "$root/tools/bazel" "$root/tools/refusal-proof"
for path in proc sys dev; do
    mount -o bind "/$path" "$root/$path" >&2
done
# Bash process substitution needs /dev/fd in the chroot.
if [ ! -e "$root/dev/fd" ] && [ ! -L "$root/dev/fd" ]; then
    created_dev_fd=1
    ln -s /proc/self/fd "$root/dev/fd"
fi
mount -o bind /data "$root/scratch" >&2

chroot "$root" /usr/bin/env -i LC_ALL=C PATH=/usr/bin:/bin \
    /bin/bash /tools/client.sh "$requested" >"$root/client.out" 2>"$root/client.err" ||
    fail "client mode $mode failed (exit $?)"
receipt_bytes=$(wc -c <"$root/client.out")
[ "$receipt_bytes" -le 512 ] &&
    IFS= read -r receipt <"$root/client.out" &&
    [ "$receipt_bytes" -eq "$((1 + ${#receipt}))" ] ||
    fail 'expected exactly one bounded LF-terminated receipt'
case $receipt in
    *[![:print:]]*) fail 'nonprintable byte in client receipt' ;;
    "BAZEL_BATCH mode=$mode "*) ;;
    *) fail "unexpected client receipt for $mode" ;;
esac
