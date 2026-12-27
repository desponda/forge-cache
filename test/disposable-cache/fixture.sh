# Sourced by the trial. The literal bytes and expected digests are independent
# of Bazel. Both actions have two outputs on distinct owners.
write_fixture() {
    local dir=$1
    : >"$dir/WORKSPACE"
    printf '%s\n' 'forge disposable Bazel v1 affected-a 0' >"$dir/affected-a.txt"
    printf '%s\n' 'forge disposable Bazel v1 affected-b 13' >"$dir/affected-b.txt"
    printf '%s\n' 'forge disposable Bazel v1 healthy-a 2' >"$dir/healthy-a.txt"
    printf '%s\n' 'forge disposable Bazel v1 healthy-b 2' >"$dir/healthy-b.txt"
}

expected_outputs() {
    printf '%s\n' \
        '0 39 70396d7671bc70903b88489ab4c319053aa5cd825f8dec81831ecd1f2c68e19b affected-a' \
        '1 40 bd26d4bdf09b24692c0861a7eb40561ecb588ca9bd4d15e068a1cb050173a0fd affected-b' \
        '2 38 2ee8cbf9b2513ca25382ce9b83099f3a8a01fab8ed431d9e54524ff19743b1a8 healthy-a' \
        '3 38 df3f4959d435c5eac29ecc1d71ca7ea3fc9692876b9d77db811f53322e4c70a3 healthy-b'
}

check_bytes() {
    local path=$1 size=$2 sha=$3 digest
    [[ -f $path && ! -L $path ]] || return 1
    [[ $(wc -c <"$path") -eq $size ]] || return 1
    digest=$(sha256sum <"$path") || return 1
    [[ ${digest%% *} == "$sha" ]]
}

check_fixture() {
    local dir=$1 slot size sha name
    while read -r slot size sha name; do
        # Placement::initial uses little-endian first 16 bits modulo four.
        ((16#${sha:2:2}${sha:0:2} % 4 == slot)) || return 1
        check_bytes "$dir/$name.txt" "$size" "$sha" || return 1
    done < <(expected_outputs)
}

# Bazel also uploads action metadata. Its key may depend on the environment.
# Accept exactly one failed upload per distinct digest on the stopped shard.
check_refused_uploads() {
    local log=$1 expected='' line count=0 seen=0 sha size slot name
    local -A failed=()
    while IFS= read -r line; do
        if [[ $line =~ ^WARNING:\ Remote\ Cache:\ ([1-9][0-9]?)\ errors?\ during\ bulk\ transfer:$ ]]; then
            [[ $count == 0 ]] || return 1
            count=${BASH_REMATCH[1]}
        elif [[ $line =~ ^java\.io\.IOException:\ Error\ while\ uploading\ artifact\ with\ digest\ \'([a-f0-9]{64})/([1-9][0-9]*)\'$ ]]; then
            sha=${BASH_REMATCH[1]} size=${BASH_REMATCH[2]}
            ((seen < count && 16#${sha:0:2} % 4 == 0)) || return 1
            [[ ! ${failed[$sha]+x} ]] || return 1
            failed[$sha]=$size
            seen=$((seen + 1))
        elif [[ $line == ERROR:* || $line == WARNING:* || $line == java.* ]]; then
            return 1
        fi
    done <"$log"
    while read -r slot size sha name; do
        [[ $slot == 0 ]] || continue
        expected=$sha
        [[ ${failed[$sha]-} == "$size" ]] || return 1
    done < <(expected_outputs)
    [[ -n $expected && $count == "$seen" ]]
}
