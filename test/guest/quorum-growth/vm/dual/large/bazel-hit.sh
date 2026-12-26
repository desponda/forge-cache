#!/bin/sh
# Standalone controller-slot probe for a separately staged Bazel live-repair arm.
# No stock host, phase or report consumes these receipts.
#
# In a fresh stage, publish this script as /host/bazel-hit.sh and place trusted
# ARM64 Bazel 7.6.1 and the Debian ARM64 rootfs archive at:
#   /host/bazel-linux-arm64
#   /host/bazel-rootfs.tgz
# Use the existing installed-kit runtime assets. Seal both SHA-256s, this
# script and bazel-input.bin in the new host stage manifest. Generate the Bazel input
# offline with: sh bazel-hit.sh artifact /fresh/stage/inputs/bazel-input.bin
# That command needs Python only on the host. No package install in the guest.
#
# Controller, on its mounted disposable /data:
#   sh /host/bazel-hit.sh prepare BAZEL_SHA256 ROOTFS_SHA256
#   sh /host/bazel-hit.sh preflight
# Only proceed if Bazel runs a real local copy offline. Keep the evidence root
# on controller ext4 and allow at least 512 MiB free there before prepare.
# Then run seed and warm on the active generation-two placement before cutting.
# Run outage after both closed relay receipts and one stock repair ticket, and
# hold owner rejoin until the outage receipt. Run repaired after the stock
# zero-debt and owner-four readback proof. Existing stage/phase deadlines need
# a separately measured budget for these added commands.
#
# Seed adds one Bazel action and may add small Action/Command CAS receipts.
# Use a derived transcript: the stock live-repair validator requires exact
# counts and will refuse this changed workload. Bazel builds after seed have
# uploads disabled. The held RPC and direct owner proof belong to the stock
# client, which already uses the same large artifact digest and group.
set -efu
umask 077
export LC_ALL=C PATH=/bin:/sbin:/usr/bin:/usr/sbin
fail() { printf 'DUAL_BAZEL_FAIL stage=%s %s\n' "${phase:-unknown}" "$*" >&2; exit 1; }

size=16777253
digest=34136de4f8b3514c9b54665d1d2b27202859d66b13b96d9db90e186426a1ecb3
phase=${1:-}
if [ "$phase" = artifact ]; then
    [ "$#" -eq 2 ] || fail 'usage: artifact NEW_FILE'
    exec python3 - "$2" "$digest" "$size" <<'PY'
import hashlib
import struct
import sys

out, expected, size = sys.argv[1], sys.argv[2], int(sys.argv[3])
mask = (1 << 64) - 1
digest = hashlib.sha256()
with open(out, "xb") as file:
    for start in range(0, size, 65536):
        block = bytearray()
        length = min(65536, size - start)
        for offset in range(start, start + length, 8):
            word = ((2 << 32) + offset // 8) & mask
            word = ((word ^ (word >> 30)) * 0xbf58476d1ce4e5b9) & mask
            word = ((word ^ (word >> 27)) * 0x94d049bb133111eb) & mask
            block.extend(struct.pack("<Q", word ^ (word >> 31)))
        digest.update(block[:length])
        file.write(block[:length])
if digest.hexdigest() != expected:
    raise SystemExit("artifact digest mismatch")
PY
fi

[ "$(uname -s)" = Linux ] && [ "$(uname -m)" = aarch64 ] && [ "$(id -u)" -eq 0 ] ||
    fail 'requires guest root on ARM64 Linux'
awk '{ for (i=1;i<=NF;i++) if ($i=="forgeid=1") n++ }
    END {exit n!=1}' /proc/cmdline || fail 'requires controller slot 1'
awk '$2=="/data" && $3=="ext4" && $4 ~ /(^|,)rw(,|$)/ {n++}
    END {exit n!=1}' /proc/mounts || fail 'requires writable controller ext4'
awk '$2=="/host" && $3=="virtiofs" && $4 ~ /(^|,)ro(,|$)/ {n++}
    END {exit n!=1}' /proc/mounts || fail 'requires the read-only host stage'
for tool in timeout tar chroot mount unshare sha256sum; do
    command -v "$tool" >/dev/null || fail "missing runtime tool $tool"
done
scratch=/data/bazel-hit
jail=$scratch/root
config=/data/catalog.conf
tools=${DUAL_TOOLS_DIR:-/host}
boot=$(cat /proc/sys/kernel/random/boot_id)
seconds() { cut -d. -f1 /proc/uptime; }
started=$(seconds)
sha() { sha256sum "$1" | cut -d ' ' -f 1; }
is_sha() {
    [ "${#1}" -eq 64 ] || return 1
    case "$1" in *[!0-9a-f]*) return 1;; esac
}
space() {
    free=$(df -Pk /data | awk 'END {print $4}')
    case "$free" in ''|*[!0-9]*) fail 'invalid controller free-space observation';; esac
    [ "$free" -ge "$1" ] || fail "only $free KiB free on controller ext4"
}
asset() {
    [ -f "$1" ] && [ ! -L "$1" ] && [ "$(wc -c <"$1")" -le "$2" ] &&
        [ "$(sha "$1")" = "$3" ] || fail "invalid pinned asset $1"
}
if [ "$phase" = prepare ]; then
    [ "$#" -eq 3 ] && is_sha "$2" && is_sha "$3" || fail 'usage: prepare BAZEL_SHA256 ROOTFS_SHA256'
    space 524288
    asset /host/bazel-linux-arm64 73400320 "$2"
    asset /host/bazel-rootfs.tgz 41943040 "$3"
    asset /host/bazel-input.bin "$size" "$digest"
    mkdir "$scratch" || fail 'runtime directory already exists; preserve it'
    mkdir "$jail"
    timeout -k 2 45 tar -xzf /host/bazel-rootfs.tgz -C "$jail" || fail 'could not unpack pinned Debian runtime'
    for dir in proc dev; do
        [ -d "$jail/$dir" ] && [ ! -L "$jail/$dir" ] || fail "invalid runtime $dir directory"
    done
    [ -x "$jail/lib/ld-linux-aarch64.so.1" ] && [ -x "$jail/usr/bin/env" ] &&
        [ -x "$jail/bin/sh" ] || fail 'Debian loader, env or shell unavailable'
    mkdir "$jail/lab"
    mkdir "$jail/lab/bin" "$jail/lab/work" "$jail/lab/home" "$jail/lab/tmp" "$jail/lab/out"
    cp /host/bazel-linux-arm64 "$jail/lab/bin/bazel"
    chmod 0500 "$jail/lab/bin/bazel"
    cp /host/bazel-input.bin "$jail/lab/work/input.bin"
    printf 'workspace(name = "forge_dual_bazel")\n' >"$jail/lab/work/WORKSPACE"
    cat >"$jail/lab/work/BUILD" <<'BZL'
genrule(
    name = "fixture",
    srcs = ["input.bin"],
    outs = ["artifact.bin"],
    cmd = "cp $(location input.bin) $@",
)
BZL
    printf '%s\n' "$boot" >"$scratch/boot"
    printf 'DUAL_BAZEL stage=prepare boot=%s bazel_sha=%s rootfs_sha=%s\n' "$boot" "$2" "$3"
    exit 0
fi

[ "$#" -eq 1 ] && [ ! -L "$scratch" ] && [ "$(cat "$scratch/boot")" = "$boot" ] ||
    fail 'run prepare once on this controller boot'
a=203.0.113.11:19000 b=203.0.113.12:19000
marker() { [ -f "/host/$1" ] && [ ! -L "/host/$1" ] && [ ! -s "/host/$1" ]; }
absent() { [ ! -e "/host/$1" ] && [ ! -L "/host/$1" ]; }
gate() {
    case "$phase" in
        seed|warm)
            absent owner4-cut && absent owner4-routes-closed && absent owner4-rejoined ||
                fail 'warm arm overlapped the cut'
            ;;
        outage)
            marker owner4-cut && marker owner4-routes-closed &&
                absent owner4-rejoined && absent owner4-routes-ready && absent owner4-repair-complete ||
                fail 'need both closed routes and no rejoin'
            ;;
        repaired)
            marker owner4-rejoined && marker owner4-routes-ready && marker owner4-repair-complete ||
                fail 'need completed original-owner repair'
            ;;
    esac
}
case "$phase" in
    preflight) endpoint=none; hit=0; set -- ;;
    seed) endpoint=$a hit=0; set -- --noremote_accept_cached --remote_upload_local_results ;;
    warm) endpoint=$b hit=1; set -- --noremote_upload_local_results ;;
    outage) endpoint=$a hit=1; set -- --noremote_upload_local_results ;;
    repaired) endpoint=$b hit=1; set -- --noremote_upload_local_results ;;
    *) fail 'usage: preflight|seed|warm|outage|repaired';;
esac
[ "$phase" = preflight ] || [ -f "$scratch/preflight.ok" ] || fail 'need successful offline preflight'
[ "$hit" -eq 0 ] || [ -f "$scratch/seed.ok" ] || fail 'need a verified seed'
case "$phase" in
    outage) [ -f "$scratch/warm.ok" ] || fail 'need the warm control hit';;
    repaired) [ -f "$scratch/outage.ok" ] || fail 'need the outage hit';;
esac
gate
evidence=$jail/lab/out/$phase
mkdir "$evidence" || fail 'phase already attempted'
space 98304
printf '%s\n' "$free" >"$evidence/free-before-kib"

run_bazel() {
    # Guest catalog commands require no nested mounts under /data. Keep
    # both JVM mounts private to this bounded subprocess.
    timeout -k 2 65 unshare -m /bin/sh -ec '
        jail=$1
        shift
        # The guest has a minimal mount tool with no fstab. Reject any
        # shared mount before adding the private proc and dev mounts.
        if grep -q " shared:" /proc/self/mountinfo; then exit 1; fi
        mount -t proc -o nosuid,nodev,noexec proc "$jail/proc"
        mount -o bind /dev "$jail/dev"
        exec chroot "$jail" /usr/bin/env -i \
            PATH=/usr/bin:/bin LC_ALL=C HOME=/lab/home TMPDIR=/lab/tmp \
            /bin/sh -ec "cd /lab/work; exec /lab/bin/bazel \"\$@\"" sh "$@"
    ' sh "$jail" --ignore_all_rc_files --batch --host_jvm_args=-Xmx512m \
        --install_base=/lab/install --output_user_root=/lab/cache \
        --output_base="/lab/out/$phase/base" "$@"
}
catalog_status() {
    timeout -k 1 7 env -i PATH="$PATH" LC_ALL=C FORGE_MIRROR_ACKS=2 \
        "$tools/forge-service" guest-quorum-status --large "$config" >"$1"
    [ "$(wc -c <"$1")" -le 4096 ] && [ "$(wc -l <"$1")" -eq 1 ] ||
        fail 'invalid catalog status framing'
    grep -F '"acks":2,' "$1" | grep -F '"generation":2,' |
        grep -F '"groups":[[19101,19102,19103],[19104,19105,19106]],' |
        grep -F '"destination":null,' | grep -F '"state":"active",' |
        grep -F '"worker_revision":null}' >/dev/null ||
        fail 'expected the committed one-append large placement'
    grep -Fq "\"revision\":$revision," "$1" || fail 'placement revision changed'
}
catalog_rows() {
    (ulimit -f 64; timeout -k 1 7 env -i PATH="$PATH" LC_ALL=C "$tools/etcdctl" \
        --endpoints=http://198.51.100.2:19201,http://198.51.100.3:19202,http://198.51.100.4:19203 \
        --dial-timeout=1s --command-timeout=4s --write-out=json \
        get "$@" --consistency=l)
}
route_and_blob() (
    . /host/debt.sh
    witness=$evidence/$1
    mkdir "$witness"
    catalog_rows /forge/v1/config --limit=2 >"$witness/config"
    debt_range_rows "$witness/config" 1 >"$witness/config.rows" || fail 'invalid committed CONFIG range'
    awk -v rev="$revision" '
        NR==2 && $1=="L2ZvcmdlL3YxL2NvbmZpZw==" && $4==rev {print $2; good=1}
        END {exit !good}
    ' "$witness/config.rows" | base64 -d >"$witness/config.bin"
    [ "$(sha "$witness/config.bin")" = "$route_hash" ] || fail 'changed committed routing bytes'
    # The stock direct proof already checks this digest on pins 4, 5 and 6.
    # Require exactly the same immutable receipt before and after every hit.
    blob_key=2f666f7267652f76312f622f$digest$(printf '%016x' "$size")
    debt_expect_pair "$blob_key" "$bootstrap_hash" "$witness" >"$witness/expected"
    catalog_rows /forge/v1/b/ --prefix --limit=16 >"$witness/blobs"
    debt_range_rows "$witness/blobs" 16 >"$witness/blobs.rows" || fail 'invalid bounded CAS receipt range'
    awk 'NR==FNR {key=$1; value=$2; next}
         FNR>1 && $1==key {if ($2==value && $3==$4 && $5==1) {print $3; seen++}}
         END {exit seen!=1}' "$witness/expected" "$witness/blobs.rows"
)
if [ "$endpoint" != none ]; then
    [ -f /data/dual-large-fresh ] && [ ! -L /data/dual-large-fresh ] &&
        [ "$(wc -c </data/dual-large-fresh)" -le 160 ] ||
        fail 'missing independent committed placement receipt'
    read -r revision route_hash bootstrap_hash extra </data/dual-large-fresh
    case "$revision" in ''|0|*[!0-9]*) fail 'invalid placement revision';; esac
    is_sha "$route_hash" && is_sha "$bootstrap_hash" && [ -z "$extra" ] &&
        [ "$(sha "$config")" = "$bootstrap_hash" ] || fail 'invalid committed bootstrap receipt'
    catalog_status "$evidence/before.status"
    case "$phase" in outage) repairs=1;; *) repairs=0;; esac
    grep -Fq "\"repairs\":$repairs," "$evidence/before.status" || fail 'unexpected repair count'
    route_and_blob before >"$evidence/before.receipt"
    set -- --remote_cache="grpc://$endpoint" --noremote_cache_compression "$@"
fi
if [ "$phase" = preflight ]; then
    run_bazel version --gnu_format >"$evidence/version" 2>"$evidence/version.err"
    grep -Fxq 'bazel 7.6.1' "$evidence/version" || fail 'wrong Bazel version'
fi
# Per-file limit covers Bazel's embedded JDK as well as the output. The
# enclosing controller ext4 is the aggregate disk limit. Never emit raw logs.
(ulimit -f 262144; run_bazel build --noenable_bzlmod --repository_disable_download --jobs=1 \
    --spawn_strategy=local --noshow_progress --color=no --noexperimental_remote_cache_async \
    --remote_download_outputs=all --execution_log_json_file="/lab/out/$phase/spawns.json" \
    "$@" //:fixture) >"$evidence/build.log" 2>&1 || fail 'Bazel failed; inspect the controller build log'
warn=0
grep -Eiq 'error:|warning:.*(cache|rpc|upload|remote)' "$evidence/build.log" || warn=$?
[ "$warn" -eq 1 ] || fail 'Bazel reported a cache or RPC warning'
log=$evidence/spawns.json
[ -f "$log" ] && [ "$(wc -c <"$log")" -le 65536 ] || fail 'missing or oversized execution log'
output_link=$(readlink "$jail/lab/work/bazel-bin")
case "$output_link" in
    "/lab/out/$phase/base/"*) ;;
    *) fail 'stale or foreign Bazel output base';;
esac
output=$jail$output_link/artifact.bin
[ -f "$output" ] && [ ! -L "$output" ] && [ "$(wc -c <"$output")" -eq "$size" ] &&
    [ "$(sha "$output")" = "$digest" ] || fail 'output differs from independent artifact'
timeout -k 1 10 env -i PATH="$PATH" LC_ALL=C "$tools/forge-service" explain "$log" "$log" >"$evidence/explain"
grep -Eq '^Records before/after: 1/1 ' "$evidence/explain"
grep -Fxq "After outcomes | remote hits: $hit | disk hits: 0 | local executions: $((1-hit)) | remote executions: 0 | unknown outcomes: 0" \
    "$evidence/explain" || fail 'execution log did not prove the expected runner'

gate
generation=none placement=none published=none
if [ "$endpoint" != none ]; then
    catalog_status "$evidence/after.status"
    route_and_blob after >"$evidence/after.receipt"
    cmp -s "$evidence/before.receipt" "$evidence/after.receipt" || fail 'artifact receipt changed'
    if [ "$phase" = seed ]; then
        grep -Fq '"actions":1,' "$evidence/before.status" &&
            grep -Fq '"objects":4,' "$evidence/before.status" &&
            grep -Fq '"actions":2,' "$evidence/after.status" &&
            grep -Eq '"objects":[456],' "$evidence/after.status" &&
            grep -Fq '"repairs":0,' "$evidence/after.status" ||
            fail 'seed did not publish one action with bounded auxiliary receipts'
        cp "$evidence/after.receipt" "$scratch/seed.receipt"
    else
        cmp -s "$scratch/seed.receipt" "$evidence/after.receipt" &&
            cmp -s "$evidence/before.status" "$evidence/after.status" &&
            grep -Fq '"actions":2,' "$evidence/after.status" ||
            fail 'upload-disabled replay changed the seed receipt or catalog accounting'
    fi
    generation=2 placement=$revision
    published=$(cat "$evidence/after.receipt")
fi
# Only the private phase's fresh base is disposable. Keep the install cache,
# raw execution log, report and catalog witnesses on the controller disk.
space 0
free_with_base=$free
rm -rf -- "$evidence/base"
space 98304
printf '%s\n' "$free" >"$evidence/free-after-kib"
: >"$scratch/$phase.ok"
printf 'DUAL_BAZEL stage=%s boot=%s endpoint=%s hits=%s local=%s sha256=%s size=%s generation=%s placement_revision=%s receipt_revision=%s free_with_base_kib=%s free_kib=%s elapsed_seconds=%s\n' \
    "$phase" "$boot" "$endpoint" "$hit" "$((1-hit))" "$digest" "$size" \
    "$generation" "$placement" "$published" "$free_with_base" "$free" "$(($(seconds) - started))"
