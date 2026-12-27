# Sourced by run.sh. Exercise the same artifact and log closure as the
# installed large-degraded-action trial using fresh client state per phase.

workspace_prepare() {
    mkdir -m 700 -- "$run/project" "$run/bazel-home" "$run/bazel-tmp" "$run/bazel-user" ||
        die 'could not create a fresh private Bazel workspace'
    (set -o noclobber
        printf 'workspace(name = "forge_installed_large")\n' >"$run/project/WORKSPACE" &&
        cat >"$run/project/BUILD" <<'BUILD'
genrule(
    name = "fixture",
    srcs = ["variant"],
    outs = ["artifact.bin"],
    cmd = "(if grep -qx fresh $(location variant); then head -c 16777216 /dev/zero; fi) > $@ && " +
          "cat $(location variant) >> $@ && " +
          "if grep -qx overlap $(location variant); then " +
          "printf 'forge-overlap-log-v1\n' && printf 'forge-overlap-log-v1\n' >&2; " +
          "else printf 'forge-degraded-log-v1\n' && printf 'forge-degraded-log-v1\n' >&2; fi",
)
BUILD
    ) || die 'could not stage the Bazel fixture rules'
}

workspace_build() (
    [[ $# == 4 ]] || die 'workspace_build requires PHASE PORT VARIANT HIT'
    local phase=$1 port=$2 variant=$3 hit=$4
    local reference base output bin hash size endpoint warn=0 suffix
    local log_limit=$((1024 * 1024)) report_limit=$((64 * 1024))
    local -a remote
    [[ $phase =~ ^[a-z][a-z0-9-]{0,47}$ && ( $port == 19000 || $port == 19001 ) ]] ||
        die 'expected a canonical Bazel phase and router port 19000 or 19001'
    endpoint=grpc://127.0.0.1:$port
    case $variant in
        warmup) reference=warmup; size=7 ;;
        fresh) reference=published; size=16777222 ;;
        overlap) reference=during; size=8 ;;
        *) die 'expected warmup, fresh, or overlap Bazel input' ;;
    esac
    case $hit in
        0)
            [[ $phase == "$reference" ]] || die "seed for $variant must be phase $reference"
            remote=(--noremote_accept_cached --remote_upload_local_results)
            ;;
        1)
            [[ $phase != warmup && $phase != published && $phase != during && -f $run/$reference.json &&
               ! -L $run/$reference.json && -s $run/$reference.json &&
               $(stat -c %s -- "$run/$reference.json") -le $log_limit &&
               -f $run/$reference.explain && ! -L $run/$reference.explain &&
               -s $run/$reference.explain ]] || die "missing completed seed for $variant"
            remote=(--remote_accept_cached --noremote_upload_local_results)
            ;;
        *) die 'expected Bazel hit count 0 or 1' ;;
    esac
    if [[ $variant == overlap ]]; then
        [[ ! -e $run/$phase.bazel-endpoint && ! -L $run/$phase.bazel-endpoint ]] ||
            die "Bazel endpoint evidence already exists for $phase"
        if ((hit)); then
            [[ -f $run/during.bazel-endpoint && ! -L $run/during.bazel-endpoint ]] &&
                cmp -s "$run/during.bazel-endpoint" <(printf 'grpc://127.0.0.1:19001\n') ||
                die 'overlap hit requires the recorded strict-router seed'
        else
            [[ $port == 19001 ]] || die 'overlap publication requires strict router port 19001'
        fi
    fi
    base=$run/$phase.bazel-base
    [[ ! -e $base && ! -L $base ]] || die "Bazel output base already exists for $phase"
    for suffix in log json explain hashes bin-path; do
        [[ ! -e $run/$phase.$suffix && ! -L $run/$phase.$suffix ]] ||
            die "Bazel evidence already exists for $phase"
    done

    cd -- "$run/project" || die 'cannot enter staged Bazel workspace'
    printf '%s\n' "$variant" >variant || die "$phase cannot stage the Bazel input"
    if [[ ${FORGE_BUILD_IO-} == 1 ]]; then
        build_io_sample "$phase" before
    fi
    (
        ulimit -f 262144 || exit 125
        exec timeout -k 2s 150s env -i PATH=/usr/bin:/bin LC_ALL=C HOME="$run/bazel-home" \
            TMPDIR="$run/bazel-tmp" "$bazel" --ignore_all_rc_files --batch \
            --host_jvm_args=-Xmx512m --output_user_root="$run/bazel-user" --output_base="$base" \
            build --noenable_bzlmod --repository_disable_download --jobs=1 --noshow_progress --color=no \
            --remote_cache="$endpoint" --remote_executor= --disk_cache= --remote_instance_name= \
            "${remote[@]}" --noremote_cache_compression --noremote_local_fallback \
            --noexperimental_remote_cache_async --remote_download_outputs=all \
            --execution_log_json_file="$run/$phase.json" //:fixture
    ) 2>&1 | head -c "$((log_limit + 1))" >"$run/$phase.log" ||
        die "$phase Bazel build or transcript capture failed"
    if [[ ${FORGE_BUILD_IO-} == 1 ]]; then
        build_io_sample "$phase" after
    fi
    [[ -s $run/$phase.log && $(stat -c %s -- "$run/$phase.log") -le $log_limit &&
       -f $run/$phase.json && ! -L $run/$phase.json && -s $run/$phase.json &&
       $(stat -c %s -- "$run/$phase.json") -le $log_limit ]] ||
        die "$phase has missing or oversized Bazel logs"
    grep -Eiq 'error:|fatal:|warning:.*(cache|rpc|upload|remote)' "$run/$phase.log" || warn=$?
    [[ $warn == 1 ]] || die "$phase Bazel transcript contains errors or cache warnings"

    bin=$(realpath -e -- bazel-bin) || die "$phase has no materialized output directory"
    [[ $bin == "$base/"* ]] || die "$phase points to a different output base"
    output=${bin#"$base/"}
    [[ $output =~ ^execroot/[a-zA-Z0-9_+-]+/bazel-out/[a-zA-Z0-9_+-]+-fastbuild/bin$ &&
       -f $bin/artifact.bin && ! -L $bin/artifact.bin &&
       $(stat -c %s -- "$bin/artifact.bin") == "$size" ]] ||
        die "$phase has an unexpected artifact path or length"
    hash=$(cd -- "$bin" && sha256sum -- artifact.bin) || die "$phase cannot hash the artifact"
    if [[ $variant == fresh ]]; then
        [[ $hash == 'd311f2e9cf93e8a39968d5cff44cc2ddb7b8f71a673e3286e7e943cca1fb8206  artifact.bin' ]] ||
            die "$phase has wrong fresh artifact bytes"
    else
        cmp -s "$bin/artifact.bin" <(printf '%s\n' "$variant") || die "$phase has wrong $variant bytes"
    fi
    printf '%s\n' "$hash" >"$run/$phase.hashes" &&
        printf '%s\n' "$output" >"$run/$phase.bin-path" || die "$phase cannot save the artifact evidence"

    timeout -k 1s 15s env -i PATH=/usr/bin:/bin LC_ALL=C "$forge" \
        explain "$run/$reference.json" "$run/$phase.json" |
        head -c "$((report_limit + 1))" >"$run/$phase.explain" ||
        die "$phase Forge explain failed or exceeded its capture"
    [[ $(stat -c %s -- "$run/$phase.explain") -le $report_limit ]] ||
        die "$phase Forge explain report is oversized"
    [[ $(grep '^Records before/after:' "$run/$phase.explain") == \
       'Records before/after: 1/1 | unkeyed: 0/0 | explicitly noncacheable: 0/0' &&
       $(grep '^After outcomes |' "$run/$phase.explain") == \
       "After outcomes | remote hits: $hit | disk hits: 0 | local executions: $((1 - hit)) | remote executions: 0 | unknown outcomes: 0" ]] ||
        die "$phase has incorrect Bazel action coverage or outcomes"
    if ((hit)) || [[ $variant == overlap ]]; then
        [[ $(grep '^Action identities matched:' "$run/$phase.explain") == 'Action identities matched: 1' ]] ||
            die "$phase lacks exactly one matched action identity from $reference"
    fi
    if [[ $variant == overlap ]]; then
        printf '%s\n' "$endpoint" >"$run/$phase.bazel-endpoint" || die "$phase cannot save the endpoint evidence"
    fi
)
