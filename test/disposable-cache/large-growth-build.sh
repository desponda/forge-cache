# Golden digests from the independent byte recipe below. The moving
# output is 16 MiB of zeros plus a 38-byte suffix.
moving_size=16777254 stable_size=34
moving_sha=48256b4bb844cea6efc681617b9ef4de0bc3537f406af31004da23980b88e261
stable_sha=bf3706a5bdceecce4b1f30c50eee084ffc79688f05916ff237fb5750e142019a
fresh_size=16777232
fresh_sha=1b0b5d95ce5004be530e435f1042493520dc660057c5a1213a0222e00cdc4105

write_large_fixture() {
    : >"$workspace/WORKSPACE"
    printf '%s\n' 'forge disposable large fixture seed 0' >"$workspace/seed.txt"
    printf '%s\n' 'forge disposable healthy canary 2' >"$workspace/canary.txt"
    cat >"$workspace/BUILD.bazel" <<'BUILD'
genrule(
    name = "moving",
    srcs = ["seed.txt"],
    outs = ["moving.bin"],
    cmd = "(dd if=/dev/zero bs=1048576 count=16 status=none && cat $(location seed.txt)) > $@",
)

genrule(
    name = "stable",
    srcs = ["canary.txt"],
    outs = ["stable.bin"],
    cmd = "cp $(location canary.txt) $@",
)
BUILD
    # Independent golden ranks from sorting all 65,536 SplitMix64 ranks
    # with salt 2. The first moved rank is 7fd2c84c65248085.
    printf 'sha256\tsize\tbucket_le\trank\tbase_slot\tactive_slot\n' >"$run/routes.tsv"
    printf '%s\t%s\t2548\te76fa6623e036168\t0\t1\n' "$moving_sha" "$moving_size" >>"$run/routes.tsv"
    printf '%s\t%s\t37bf\t572b099d772a1021\t0\t0\n' "$stable_sha" "$stable_size" >>"$run/routes.tsv"
}

add_fresh_target() {
    cat >>"$workspace/BUILD.bazel" <<'BUILD'

genrule(
    name = "fresh",
    outs = ["fresh.bin"],
    cmd = "LC_ALL=C awk 'BEGIN { for (i = 1; i <= 1048577; i++) printf \"fg%013d\\n\", i }' > $@",
)
BUILD
    printf '%s\t%s\t0b1b\tf59d00bc344c867d\t0\t1\n' "$fresh_sha" "$fresh_size" >>"$run/routes.tsv"
}

verify_fresh_extent() {
    local candidate=$run/cas1/payload.v1.seg artifact=$1 match offset segment_size
    [[ -f $candidate && ! -L $candidate ]] || fail 'candidate payload file is missing'
    segment_size=$(stat -c '%s' -- "$candidate") || fail 'cannot measure candidate payload'
    ((segment_size >= fresh_size && segment_size <= 134217728)) || fail 'invalid candidate payload length'
    # Large payload segments append raw bytes in manifest order without
    # framing or compression. Each CDC chunk of this numbered-row file
    # contains a unique complete row, except a possible short final chunk.
    # The fresh store therefore keeps the entire output contiguously.
    # Allow unrelated payload before or after the extent.
    match=$(grep -aobF -- 'fg0000000000001' "$candidate" | sed -n '1,2p') ||
        fail 'fresh extent absent from candidate'
    [[ $match =~ ^(0|[1-9][0-9]*):fg0000000000001$ ]] || fail 'fresh extent is ambiguous'
    offset=${BASH_REMATCH[1]}
    ((offset + fresh_size <= segment_size)) &&
        dd if="$candidate" bs=65536 iflag=skip_bytes,count_bytes skip="$offset" count="$fresh_size" status=none |
            cmp -s -- - "$artifact" ||
        fail 'candidate extent differs from the verified fresh output'
    printf 'sha256\tlogical_bytes\tsegment_bytes\toffset\n%s\t%s\t%s\t%s\n' \
        "$fresh_sha" "$fresh_size" "$segment_size" "$offset" >"$run/fresh.extent.tsv"
}

build() {
    local tag=$1 edge=$2 base_path=$run/base-$1 out name size sha grep_status=0
    local upload=--noremote_upload_local_results hits=2 locals=0 reference=seed
    local -a targets=(//:moving //:stable)
    local outputs="$moving_sha $moving_size moving"$'\n'"$stable_sha $stable_size stable"
    case $tag in
        seed) upload=--remote_upload_local_results; hits=0; locals=2 ;;
        fresh-upload|fresh-hit)
            targets=(//:fresh)
            outputs="$fresh_sha $fresh_size fresh"
            reference=fresh-upload
            hits=1
            if [[ $tag == fresh-upload ]]; then upload=--remote_upload_local_results; hits=0; locals=1; fi
            ;;
    esac
    local count=${#targets[@]}
    phase=$tag
    [[ ! -e $base_path && ! -L $base_path ]] || fail "$tag would reuse a Bazel output base"
    (
        cd -- "$workspace"
        ulimit -f 262144
        exec timeout -k 5s 120s "${clean[@]}" "$bazel" --batch --ignore_all_rc_files \
            --host_jvm_args=-Xmx512m --output_user_root="$run/bazel" --output_base="$base_path" \
            build "${targets[@]}" --noenable_bzlmod --repository_disable_download \
            --jobs=2 --color=no --curses=no --noshow_progress --spawn_strategy=local \
            --action_env=PATH=/usr/bin:/bin --action_env=LC_ALL=C \
            --remote_cache="grpc://127.0.0.1:${ports[$edge]}" --remote_accept_cached \
            --noremote_local_fallback --remote_retries=0 "$upload" --noexperimental_remote_cache_async \
            --noremote_cache_compression --remote_download_outputs=all \
            --execution_log_json_file="$run/$tag.json"
    ) >"$run/$tag.log" 2>&1 || fail "$tag Bazel build failed"
    grep -Ei 'error:|warning:.*(cache|rpc|upload|remote)|java\.io\.IOException' "$run/$tag.log" || grep_status=$?
    [[ $grep_status == 1 ]] || fail "$tag reported a cache/build error"
    out=$(realpath -e -- "$workspace/bazel-bin") || fail "$tag has no Bazel output"
    [[ $out == "$base_path/"* ]] || fail "$tag outputs escaped the fresh base"
    while read -r sha size name; do
        check_bytes "$out/$name.bin" "$size" "$sha" ||
            fail "$tag materialized wrong bytes for $name"
        printf '%s\t%s\t%s\n' "$sha" "$size" "$name.bin"
    done <<<"$outputs" >"$run/$tag.outputs.tsv"
    operator "$tag-explain" explain "$run/$reference.json" "$run/$tag.json"
    local report=$run/$tag-explain.out
    grep -Fxq "Records before/after: $count/$count | unkeyed: 0/0 | explicitly noncacheable: 0/0" "$report" &&
        grep -Fxq "After outcomes | remote hits: $hits | disk hits: 0 | local executions: $locals | remote executions: 0 | unknown outcomes: 0" "$report" &&
        grep -Fxq "Keys matched: $count | changed: 0 | incomplete evidence: 0 | ambiguous: 0 | before only: 0 | after only: 0" "$report" ||
        fail "$tag action identities or outcomes differed"
    printf '%s on %s verified with %d remote hits and %d local executions\n' "$tag" "$edge" "$hits" "$locals"
}
