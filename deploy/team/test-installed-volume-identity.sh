#!/bin/bash
# Exercise the deployed kit's role entrypoints without systemd or real mounts.
set -euo pipefail
[[ $(uname -s) == Linux ]] || { echo 'test-installed-volume-identity.sh requires Linux' >&2; exit 1; }
umask 077
kit=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)/forge-team-cache
tmp=$(mktemp -d)
trap 'rm -rf -- "$tmp"' EXIT
tmp=$(realpath -e -- "$tmp")
bin=$tmp/bin
mount="$tmp/team data"
root=$mount/forge-team-cache
saved=$tmp/original
marker=.forge-team-data-volume
expected=2876102b-56af-4ad5-b35e-27d9d39d968a
foreign=5e510287-fde1-4fc8-91fa-f75ce459cded
mkdir -m 700 "$bin" "$mount"
printf '%s\n' "$expected" >"$bin/$marker"
printf '%s\n' "$expected" >"$mount/$marker"

# Supply only the mount table and filesystem-device observations. The kit
# still opens its real descriptor and reads its actual procfs mount ID,
# compares directory identity, validates marker bytes and takes its own locks.
cat >"$tmp/mount-env" <<'STUB'
timeout() {
    if [[ ${4-} == findmnt ]]; then
        [[ $# == 11 && $5 == --mountpoint && $6 == "$TEST_MOUNT" &&
           ${*:7} == '--submounts --noheadings --raw --output ID,OPTIONS' ]] || return 1
        local id
        exec 5<"$TEST_MOUNT" || return 1
        id=$(awk '$1 == "mnt_id:" {print $2}' /proc/self/fdinfo/5) || return 1
        [[ $id =~ ^[1-9][0-9]*$ ]] || return 1
        case $TEST_LOOKUP in
            absent) return 1 ;;
            stale) printf '%s rw\n' "$((id + 1))" ;;
            readonly) printf '%s ro\n' "$id" ;;
            nested) printf '%s rw\n%s rw\n' "$id" "$((id + 1))" ;;
            current|shared|policy-on-data) printf '%s rw\n' "$id" ;;
            *) return 1 ;;
        esac
    else
        command timeout "$@"
    fi
}

stat() {
    if [[ $# == 4 && $1 == -Lc && $2 == %d && $3 == -- && $4 == /proc/self/fd/7 ]]; then
        [[ /proc/self/fd/7 -ef $TEST_MOUNT ]] || return 1
        if [[ $TEST_LOOKUP == shared ]]; then
            command stat "$@"
        else
            printf 'simulated-distinct-filesystem\n'
        fi
    elif [[ $# == 4 && $1 == -c && $2 == %d && $3 == -- &&
            $4 == "$TEST_POLICY" && $TEST_LOOKUP == policy-on-data ]]; then
        printf 'simulated-distinct-filesystem\n'
    else
        command stat "$@"
    fi
}
STUB

cat >"$bin/forge-service" <<'STUB'
#!/bin/bash
printf 'unexpected executable: %s\n' "$0" >>"${0%/*}/executed"
exit 99
STUB
chmod 700 "$bin/forge-service"
cp -- "$bin/forge-service" "$bin/etcd"
cp -- "$bin/forge-service" "$bin/etcdctl"

run() {
    timeout --kill-after=1s 5s env -i PATH=/usr/bin:/bin LC_ALL=C HOME="$tmp" \
        BASH_ENV="$tmp/mount-env" TEST_MOUNT="$mount" TEST_POLICY="$bin/$marker" \
        TEST_LOOKUP="${lookup:-current}" \
        /bin/bash "$kit" "$root" "$bin" "$@" >"$tmp/out" 2>"$tmp/err"
}

refuse() {
    local expected_error=$1 status=0
    shift
    unchanged_run "$@" || status=$?
    if [[ $status != 1 || -s $tmp/out || ! -s $tmp/err || -e $bin/executed ]] ||
        { [[ -n $expected_error ]] && ! grep -Fq -- "$expected_error" "$tmp/err"; }; then
        printf 'expected bounded refusal for %s, got exit %s\n' "${refusal_case:-$*}" "$status" >&2
        cat "$tmp/err" >&2
        exit 1
    fi
}

make_state() {
    local dir=$1 label=$2
    local profile=${3:-standard} magic=2a index=index.v1.redb complete=forge-team-cache-v1
    if [[ $profile == large ]]; then
        magic=2L index=index.large.v1.redb complete=forge-team-cache-large-v1
    fi
    mkdir -m 700 -p "$dir/owner-2" "$dir/voter-1/member/"{snap,wal}
    printf '%s\n' "$complete" >"$dir/bootstrap.complete"
    # Config::encode writes 205 bytes for one group: 24 magic, 16 cluster
    # ID and generation, 30 voters, 1 group count, 102 owners, 32 checksum.
    # The zero-filled body here exercises only the local header and length.
    { printf 'forge-catalog-config-%s\0' "$magic"; head -c 181 /dev/zero; } >"$dir/quorum.conf"
    printf '%s index\n' "$label" >"$dir/owner-2/$index"
    printf '%s bytes\n' "$label" >"$dir/owner-2/payload.v1.seg"
    printf '%s snapshot\n' "$label" >"$dir/voter-1/member/snap/db"
    printf '%s WAL\n' "$label" >"$dir/voter-1/member/wal/state.wal"
}

snapshot() {
    (
        cd -- "$1"
        # Ignore atime, which can change on a legitimate read. A
        # replacement or write with identical bytes still changes metadata.
        find . -printf '%y %m %u %g %i %n %s %T@ %C@ %p -> %l\n' | sort || exit 1
        find . -type f -exec sha256sum -- {} + | sort
    )
}

snapshot_inputs() {
    local path
    for path in "$bin" "$mount" "$saved" "$tmp/"{foreign-volume,tested-volume}; do
        if [[ -d $path && ! -L $path ]]; then
            printf 'tree %s\n' "$path"
            snapshot "$path" || return 1
        elif [[ -e $path || -L $path ]]; then
            stat -c '%F %a %i %s %y %z %N' -- "$path" || return 1
        fi
    done
    # Include detached files that the malformed pair or policy can link to.
    for path in "$tmp/"{policy,data-marker,segment,index,missing-index,config}; do
        if [[ -e $path || -L $path ]]; then
            stat -c '%F %a %i %h %s %y %z %N' -- "$path" || return 1
            if [[ -f $path && ! -L $path ]]; then sha256sum -- "$path" || return 1; fi
        fi
    done
}

unchanged_run() {
    local status=0
    snapshot_inputs >"$tmp/before" || exit 1
    run "$@" || status=$?
    snapshot_inputs >"$tmp/after" || exit 1
    if ! cmp -s -- "$tmp/before" "$tmp/after"; then
        printf 'fixture state changed while running %s\n' "$*" >&2
        diff -u -- "$tmp/before" "$tmp/after" >&2 || :
        exit 1
    fi
    return "$status"
}

pass_mount() {
    unchanged_run volume-check
    [[ ! -s $tmp/out && ! -s $tmp/err ]]
}

pass_owner() {
    local slot=$1 profile=$2
    unchanged_run volume-check "$slot"
    {
        printf 'Local owner volume checks passed for slot %s (port %s, %s profile).\n' \
            "$slot" "$((19100 + slot))" "$profile"
        printf '%s\n' 'Layout only. Owner pins, checksums, catalog membership, and stored bytes are unverified.'
    } | cmp -s -- "$tmp/out" -
    [[ ! -s $tmp/err ]]
}

make_state "$root" original
pass_mount
pass_owner 2 standard

# Slot validation precedes the mount lookup.
for slot in 0 7 02 '2/../3' ''; do
    lookup=absent refuse 'volume-check accepts an optional owner SLOT 1 through 6' volume-check "$slot"
done
lookup=absent refuse 'volume-check accepts an optional owner SLOT 1 through 6' volume-check 2 3

for lookup in absent readonly nested stale shared policy-on-data; do
    case $lookup in
        absent) error='required data-volume mount is absent or cannot be verified' ;;
        readonly|nested) error='required data volume is read-only, has nested mounts, or has an invalid mount identity' ;;
        stale|shared) error='required data-volume mount changed or shares its parent filesystem' ;;
        policy-on-data) error='installed data-volume requirement must be outside the data filesystem' ;;
    esac
    refuse "$error" volume-check 2
    printf -v owner_path '%q' "$root/owner-2"
    printf -v mount_path '%q' "$mount"
    printf -v recheck '%q %q %q volume-check 2' "$kit" "$root" "$bin"
    grep -Fxq "Owner 2 (forge-team-owner@2.service) expects $owner_path." "$tmp/err"
    grep -Fq "findmnt --mountpoint $mount_path --submounts" "$tmp/err"
    grep -Fxq "Restore the original volume and matching markers. Recheck with $recheck" "$tmp/err"
done
unset lookup

# A missing requirement, or matching text with different exact bytes, must
# never be repaired by a preflight. A NUL in place of the final newline has
# the original size and the same command-substitution text.
mv -- "$bin/$marker" "$tmp/policy"
refuse 'installed data-volume requirement is missing' volume-check 2
ln -s -- "$tmp/policy" "$bin/$marker"
refuse 'invalid installed data-volume requirement' volume-check 2
rm -- "$bin/$marker"
cp -p -- "$tmp/policy" "$bin/$marker"
chmod 640 "$bin/$marker"
refuse 'invalid installed data-volume requirement' volume-check 2
chmod 600 "$bin/$marker"
printf '%s\0' "$expected" >"$bin/$marker"
refuse 'required data-volume markers must match exactly' volume-check 2
cp -p -- "$tmp/policy" "$bin/$marker"

mv -- "$mount/$marker" "$tmp/data-marker"
refuse 'required data-volume marker is missing or different' volume-check 2
ln -- "$tmp/data-marker" "$mount/$marker"
refuse 'required data-volume marker is missing or different' volume-check 2
rm -- "$mount/$marker"
printf '%s\0' "$expected" >"$mount/$marker"
refuse 'required data-volume markers must match exactly' volume-check 2
mv -- "$tmp/data-marker" "$mount/$marker"

# Leave the genuine volume intact while a plausible foreign store occupies
# its path. The old installed role checks and the new slot check must agree.
mv -- "$mount" "$saved"
mkdir -m 700 "$mount"
printf '%s\n' "$foreign" >"$mount/$marker"
make_state "$root" foreign
for role in 'owner 2' 'voter 1' pool volume-check 'volume-check 2'; do
    read -r -a args <<<"$role"
    refuse 'required data-volume marker is missing or different' "${args[@]}"
done
mv -- "$mount" "$tmp/foreign-volume"

# The installer-level mount check can succeed on a blank volume. Both
# slot-specific preflight and direct installed roles must refuse to seed it.
mkdir -m 700 "$mount"
cp -p -- "$bin/$marker" "$mount/$marker"
pass_mount
for role in 'owner 2' 'voter 1' pool 'volume-check 2'; do
    read -r -a args <<<"$role"
    refuse 'expected an owned mode-0700 directory' "${args[@]}"
done
[[ ! -e $root && ! -L $root ]]

mkdir -m 700 "$root"
refuse 'missing valid bootstrap completion marker' volume-check 2
make_state "$root" scratch
ready=$root/bootstrap.complete
printf 'forge-team-cache-v1\0' >"$ready"
refuse 'bootstrap completion marker differs from the installed profile' volume-check 2
printf 'forge-team-cache-v1\n' >"$ready"
(
    exec 9<"$ready"
    flock -xn 9
    refuse 'offline team copy is in progress' volume-check 2
)
pass_owner 2 standard

config=$root/quorum.conf
cp -p -- "$config" "$tmp/config"
rm -- "$config"
refuse 'missing original quorum.conf' volume-check 2
: >"$config"
refuse 'missing original quorum.conf' volume-check 2
{ printf 'forge-catalog-config-2a\0'; head -c 180 /dev/zero; } >"$config"
refuse 'quorum.conf header differs from the installed two-ack profile' volume-check 2
{ printf 'forge-catalog-config-2L\0'; head -c 181 /dev/zero; } >"$config"
refuse 'quorum.conf header differs from the installed two-ack profile' volume-check 2
mv -- "$tmp/config" "$config"

pair_checks() {
    local profile=$1 index=$2 opposite=$3 dir=$root/owner-2
    local error="missing or mixed ${profile} owner pair"
    if [[ $profile == large ]]; then error='missing or mixed dedicated large owner pair'; fi

    mv -- "$dir/payload.v1.seg" "$tmp/segment"
    refuse "$error" volume-check 2
    ln -s -- "$tmp/segment" "$dir/payload.v1.seg"
    refuse "$error" volume-check 2
    rm -- "$dir/payload.v1.seg"
    # An initialized segment can have no payload yet.
    : >"$dir/payload.v1.seg"
    pass_owner 2 "$profile"
    mv -- "$tmp/segment" "$dir/payload.v1.seg"

    mv -- "$dir/$index" "$tmp/index"
    refuse "$error" volume-check 2
    ln -- "$tmp/index" "$dir/$index"
    refuse "$error" volume-check 2
    rm -- "$dir/$index"
    : >"$dir/$index"
    refuse "$error" volume-check 2
    mv -- "$tmp/index" "$dir/$index"

    ln -s -- "$tmp/missing-index" "$dir/$opposite"
    refuse "$error" volume-check 2
    rm -- "$dir/$opposite"
    pass_owner 2 "$profile"
}

native_artifact_checks() {
    local profile=$1 dir=$root/owner-2
    local name path refusal_case
    # Match Store::open_mode's legacy set and the third StoreFormat index.
    # Plant one pathname at a time beside the valid pair. A dangling
    # symlink must be rejected even though a normal existence test misses it.
    pass_owner 2 "$profile"
    for name in index.db payload.seg forge.db forge.db-wal forge.db-shm forge.db-journal index.mapping.v1.redb; do
        path=$dir/$name
        refusal_case="$profile owner with regular $name"
        printf 'conflicting store artifact\n' >"$path"
        refuse '' volume-check 2
        rm -- "$path"

        refusal_case="$profile owner with dangling $name"
        ln -s -- "$tmp/missing-index" "$path"
        refuse '' volume-check 2
        rm -- "$path"
    done
    pass_owner 2 "$profile"
}

pair_checks standard index.v1.redb index.large.v1.redb
native_artifact_checks standard
printf 'wrong policy\n' >"$root/owner-2.reuse-gaps"
refuse 'invalid gap reuse marker' volume-check 2
printf 'forge-team-reuse-gaps-v1\n' >"$root/owner-2.reuse-gaps"
pass_owner 2 standard
rm -- "$root/owner-2.reuse-gaps"

rm -- "$root/owner-2/index.v1.redb"
make_state "$root" scratch large
pair_checks large index.large.v1.redb index.v1.redb
native_artifact_checks large
printf 'forge-team-reuse-gaps-v1\n' >"$root/owner-2.reuse-gaps"
refuse 'gap reuse is unsupported on large team owners' volume-check 2
rm -- "$root/owner-2.reuse-gaps"

# The extra slot needs its own completion signal and owner directory.
refuse 'expected an owned mode-0700 directory' volume-check 5
mkdir -m 700 "$root/extra.claimed" "$root/owner-5"
cp -p -- "$root/owner-2/"{index.large.v1.redb,payload.v1.seg} "$root/owner-5/"
refuse 'additional owner triple is incomplete' volume-check 5
printf 'forge-team-cache-large-extra-v1\0' >"$root/extra.complete"
refuse 'additional owner triple completion marker is invalid' volume-check 5
printf 'forge-team-cache-large-extra-v1\n' >"$root/extra.complete"
pass_owner 5 large

# Restore the original fixture and prove the old pair still passes.
mv -- "$mount" "$tmp/tested-volume"
mv -- "$saved" "$mount"
pass_owner 2 standard
cmp -s -- "$tmp/policy" "$bin/$marker"
cmp -s -- "$tmp/policy" "$mount/$marker"
[[ ! -e $bin/executed ]]
printf 'installed volume identity and read-only slot checks passed\n'
