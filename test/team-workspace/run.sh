#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C
umask 077

if [[ $# == 1 && $1 == --help ]]; then
    echo "usage: $0 --disposable-cache grpc://127.0.0.1:PORT BAZEL RUSTC FORGE_SERVICE SCRATCH_BASE"
    exit 0
fi
[[ $# == 6 && $1 == --disposable-cache ]] || {
    echo "This trial writes synthetic objects to the supplied cache. Use $0 --help." >&2
    exit 2
}
fail() { echo "workspace trial failed: $*" >&2; exit 1; }

remote=$2 bazel=$3 rustc=$4 forge=$5 scratch=$6
[[ $(uname -s) == Linux ]] || fail "run on Linux"
[[ $remote =~ ^grpc://127\.0\.0\.1:([1-9][0-9]{0,4})$ && ${BASH_REMATCH[1]} -le 65535 ]] ||
    fail "expected a trusted IPv4 loopback gRPC endpoint"
for binary in "$bazel" "$rustc" "$forge"; do
    [[ $binary == /* && -f $binary && -x $binary ]] || fail "expected an absolute executable path: $binary"
done
[[ $scratch == /* && -d $scratch ]] || fail "scratch base must be an existing absolute directory"
available=$(df -Pk -- "$scratch" | awk 'NR == 2 { print $4 }')
[[ $available =~ ^[0-9]+$ && $available -ge $((1024 * 1024)) ]] || fail "scratch needs at least 1 GiB free"

fixture=$(cd -- "$(dirname -- "$0")" && pwd -P)
source "$fixture/migration-checks.sh"
repo=$(cd -- "$fixture/../.." && pwd -P)
run=$(mktemp -d -- "$scratch/forge-team-workspace.XXXXXXXX")
mkdir -- "$run/"{home,tmp,workspace,evidence}
evidence=$run/evidence
printf 'Evidence directory %s\n' "$evidence"
trap 'echo "Interrupted. Evidence retained at $evidence" >&2; exit 130' INT
trap 'echo "Terminated. Evidence retained at $evidence" >&2; exit 143' TERM

# The managed launcher already owns and reaps a process group. A nested
# timeout must stay inside it when a service exits during a build. The
# standalone trial needs timeout to own the group for each command.
deadline=(timeout)
if [[ ${FORGE_WORKSPACE_MANAGED:-} == 1 ]]; then deadline+=(--foreground); fi

build_failed() {
    local phase=$1 status=$2 log="$evidence/$1.log" available diagnostics
    if [[ ${FORGE_WORKSPACE_MANAGED:-} != 1 ]]; then
        fail "$phase Bazel build; inspect $log"
    fi

    available=$(df -Pk -- "$run" 2>/dev/null | awk 'NR == 2 { print $4 }') || available=unknown
    [[ $available =~ ^[0-9]{1,20}$ ]] || available=unknown
    printf 'workspace Bazel phase=%s exit=%s scratch_available_kib=%s\n' "$phase" "$status" "$available" >&2

    # The supervisor only retains the end of stderr on failure. Keep this
    # excerpt well within that budget. Match fragments, never whole lines:
    # Bazel can include compiler commands, environment values and host paths.
    local reasons='No space left on device|Disk quota exceeded|Read-only file system|Permission denied|No such file or directory'
    reasons+='|OutOfMemoryError|Cannot allocate memory|Could not reserve enough space|Could not create the Java Virtual Machine|UnsupportedClassVersionError'
    reasons+='|error\[E[0-9]{4}\]|linker `cc` not found|linking with `cc` failed|collect2: error: ld returned [0-9]{1,3} exit status'
    reasons+='|Remote Cache:|RESOURCE_EXHAUSTED|DEADLINE_EXCEEDED|UNAVAILABLE|Connection refused|Build did NOT complete successfully'
    diagnostics=$(tail -c 8192 -- "$log" 2>/dev/null | grep -aEio -- "$reasons" | tail -n 8) || :
    printf 'Bazel diagnostic tail (last 8192 log bytes, up to 8 recognized fragments):\n%s\n' \
        "${diagnostics:-No recognized Bazel diagnostics.}" >&2
    fail "$phase Bazel build"
}

clean=(env -i "HOME=$run/home" "TMPDIR=$run/tmp" PATH=/usr/bin:/bin LC_ALL=C)
[[ $("${clean[@]}" "${deadline[@]}" -k 2 10 "$bazel" --version) == 'bazel 7.6.1' ]] || fail "expected Bazel 7.6.1"
"${clean[@]}" "${deadline[@]}" -k 2 10 "$rustc" -vV > "$evidence/rustc-version"
grep -Eq '^host: .+-linux-.+$' "$evidence/rustc-version" || fail "expected a direct native Linux rustc with its sysroot"
: > "$run/tmp/empty.json"
"${clean[@]}" "${deadline[@]}" -k 2 10 "$forge" explain "$run/tmp/empty.json" "$run/tmp/empty.json" \
    > "$evidence/explain-preflight.log" 2>&1 ||
    fail "Forge explain is required; inspect $evidence/explain-preflight.log"
cd -- "$run/workspace"
cp -- "$fixture/"{WORKSPACE,BUILD.bazel,onboard.bzl} .
cp -- "$repo/"{native/examples/capacity.rs,native/examples/cutover_oracle.rs,native/service/examples/disk-deltas.rs} .
mkdir disk-deltas
cp -- "$repo/native/service/examples/disk-deltas/"{builds,saved}.rs disk-deltas/
cat /proc/sys/kernel/random/uuid > run-id
{
    cat "$evidence/rustc-version"
    sha256sum -- "$rustc"
} > toolchain.receipt
mkdir fixtures
printf '%s\n' '1 0 100 20 2 0 200 30 3 40 50 4 5 6 7 8 9' > fixtures/before.stat
printf '%s\n' '2 0 103 24 4 0 210 35 0 44 60 4 5 6 7 10 11' > fixtures/after.stat
workspace_inputs "$run/workspace" > "$evidence/inputs.sha256"

previous=
for phase in cold warm edit repeat; do
    upload=--noremote_upload_local_results
    case $phase in
        cold) upload=--remote_upload_local_results ;;
        edit)
            upload=--remote_upload_local_results
            printf '%s\n' '2 0 103 24 4 0 214 35 0 44 60 4 5 6 7 10 11' > fixtures/after.stat
            ;;
    esac
    "${clean[@]}" "${deadline[@]}" -k 5 75 "$bazel" --batch --ignore_all_rc_files --host_jvm_args=-Xmx512m \
        --output_user_root="$run/bazel" --output_base="$run/base-$phase" build //:reports \
        --noenable_bzlmod --repository_disable_download --jobs=2 --local_resources=cpu=2 \
        --color=no --curses=no --remote_cache="$remote" "$upload" --noexperimental_remote_cache_async \
        --noremote_cache_compression --remote_download_outputs=all \
        --action_env="RUSTC=$rustc" --action_env=PATH=/usr/bin:/bin --action_env=LC_ALL=C \
        --execution_log_json_file="$evidence/$phase.json" > "$evidence/$phase.log" 2>&1 ||
        build_failed "$phase" "$?"
    (
        cd -- bazel-bin
        # Record the resolved configuration while the workspace links still
        # point at this phase. An execroot can contain unrelated entries.
        realpath --relative-to="$run/base-$phase" . > "$evidence/$phase.bin-path"
        for out in ./*.bin ./*.ok ./*.report; do
            [[ -f $out && ! -L $out && $(stat -c %s -- "$out") -le $((8 * 1024 * 1024)) ]] ||
                fail "$phase: missing, linked, or oversized output $out"
        done
        for out in ./*.bin; do
            [[ $(od -An -tx1 -N4 -- "$out" | tr -d ' \n') == 7f454c46 ]] ||
                fail "$phase: expected ELF output $out"
        done
        sha256sum -- ./*.bin ./*.ok ./*.report > "$evidence/$phase.hashes"
        for out in *.ok *.report; do cp -- "$out" "$evidence/$phase-$out"; done
    )
    if [[ -n $previous ]]; then
        report="$evidence/explain-$previous-$phase.txt"
        "${clean[@]}" "${deadline[@]}" -k 2 10 "$forge" explain "$evidence/$previous.json" "$evidence/$phase.json" > "$report" 2>&1 ||
            fail "Forge explain; inspect $report"
    fi
    previous=$phase
done

"$fixture/verify.sh" "$evidence" "$forge"
echo "PASS: workspace outputs and remote cache behavior verified"
