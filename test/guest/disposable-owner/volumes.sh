#!/bin/bash
# Sourced by run.sh. The harness provisions the ext4 filesystems and removes
# slot 2. These checks only observe existing directories and mount identities.
# Negative controls in disposable state: use two roots on one ext4 filesystem,
# use an owner mountpoint itself, or put a hidden file in the spare directory.
# Each must fail volumes_check. After preflight, replacing a participating
# directory with a fresh 0700 directory at the same path must fail volumes_prove.

disposable_volume_paths=()
disposable_volume_ids=()

# Emit one identity per pinned directory. The subshell keeps the descriptor
# open across lookup and stat, then closes it on return without retaining a
# reference to the original owner filesystem during the outage.
volume_identity() (
    local dir=$1 kind=$2 freshness=$3 canonical mount_info mount_id device fs options raw_target target
    local held metadata inode mode extra occupied
    [[ $dir == /* && $dir != / && ! $dir =~ [[:cntrl:]] ]] ||
        die "$kind requires an absolute private directory: $dir"
    canonical=$(timeout -k 1s 3s realpath -e -- "$dir") ||
        die "$kind directory is missing: $dir"
    [[ $canonical == "$dir" && -d $dir && ! -L $dir ]] ||
        die "$kind directory must be canonical and nonsymlink: $dir"
    exec 7<"$dir" || die "cannot open $kind directory: $dir"
    [[ -d /proc/self/fd/7 && -O /proc/self/fd/7 &&
        -r /proc/self/fd/7 && -w /proc/self/fd/7 && -x /proc/self/fd/7 ]] ||
        die "$kind requires an owned, accessible directory: $dir"
    metadata=$(timeout -k 1s 3s stat -Lc '%d:%i %a' -- /proc/self/fd/7) ||
        die "cannot identify $kind directory: $dir"
    IFS=' ' read -r inode mode extra <<<"$metadata"
    [[ $inode =~ ^[0-9]+:[0-9]+$ && $mode == 700 && -z $extra ]] ||
        die "$kind directory must have mode 0700: $dir"
    held=$(awk '$1 == "mnt_id:" { print $2 }' /proc/self/fdinfo/7) ||
        die "cannot identify the pinned mount for $kind: $dir"
    mount_info=$(timeout -k 1s 3s findmnt --kernel --target "$dir" --noheadings --raw \
        --output ID,MAJ:MIN,FSTYPE,OPTIONS,TARGET) ||
        die "cannot find the ext4 mount for $kind: $dir"
    IFS=' ' read -r mount_id device fs options raw_target <<<"$mount_info"
    [[ $mount_info != *$'\n'* && $mount_id =~ ^[1-9][0-9]*$ &&
        $device =~ ^[0-9]+:[0-9]+$ && $fs == ext4 &&
        ,$options, == *,rw,* && ,$options, != *,ro,* ]] ||
        die "$kind requires a writable ext4 mount: $dir"
    # findmnt --raw escapes spaces and other unsafe bytes as \xNN.
    printf -v target '%b' "$raw_target"
    [[ $target == /* && ( $target == / || $dir == "$target" || $dir == "$target/"* ) &&
        $held == "$mount_id" && /proc/self/fd/7 -ef $dir && ! -L $dir ]] ||
        die "$kind mount or directory changed while checks ran: $dir"
    [[ $kind == evidence || $dir != "$target" ]] ||
        die "$kind directory must be below its mountpoint: $dir"
    if [[ $freshness == empty ]]; then
        occupied=$(timeout -k 1s 3s find -H /proc/self/fd/7 -mindepth 1 -maxdepth 1 -printf x -quit) ||
            die "cannot check whether $kind is empty: $dir"
        [[ -z $occupied ]] || die "$kind directory must be empty: $dir"
    fi
    printf '%s %s %s %s\n' "$inode" "$mount_id" "$device" "$raw_target"
)

volumes_check() {
    [[ ${#disposable_volume_paths[@]} == 0 ]] || die 'volume identities already captured'
    local -a paths=("$run" "${owner_root[1]}" "${owner_root[2]}" "${owner_root[3]}" "$spare_root")
    local -a roles=(evidence 'owner 1' 'owner 2' 'owner 3' spare)
    local -a identities=() disk_numbers=() mount_devices=()
    local i j identity device_inode mount_id major_minor mount_target freshness

    for i in "${!paths[@]}"; do
        freshness=empty
        if ((i == 0)); then freshness=existing; fi
        identity=$(volume_identity "${paths[i]}" "${roles[i]}" "$freshness") ||
            die "could not preflight ${roles[i]} volume"
        IFS=' ' read -r device_inode mount_id major_minor mount_target <<<"$identity"
        for j in "${!identities[@]}"; do
            [[ ${disk_numbers[j]} != "${device_inode%:*}" &&
                ${mount_devices[j]} != "$major_minor" ]] ||
                die "${roles[i]} and ${roles[j]} must be on different ext4 filesystems"
        done
        identities[i]=$identity
        disk_numbers[i]=${device_inode%:*}
        mount_devices[i]=$major_minor
    done
    disposable_volume_paths=("${paths[@]}")
    disposable_volume_ids=("${identities[@]}")
}

volumes_prove() {
    local phase=${1-} i identity
    case $phase in
        original|lost|replaced) ;;
        *) die 'volumes_prove requires original, lost or replaced' ;;
    esac
    [[ ${#disposable_volume_paths[@]} == 5 ]] || die 'volume identities were not captured'
    # After loss, even probing owner 2 could walk an unmounted or stalled
    # volume. Check both survivors, evidence, and the spare in every phase.
    local -a paths=("$run" "${owner_root[1]}" '' "${owner_root[3]}" "$spare_root")
    local -a roles=(evidence 'owner 1' 'owner 2' 'owner 3' spare)
    if [[ $phase == original ]]; then paths[2]=${owner_root[2]}; fi

    for i in "${!paths[@]}"; do
        if ((i == 2)) && [[ $phase != original ]]; then continue; fi
        [[ ${paths[i]} == "${disposable_volume_paths[i]}" ]] ||
            die "$phase: ${roles[i]} directory path changed"
        identity=$(volume_identity "${paths[i]}" "${roles[i]}" existing) ||
            die "$phase: could not verify ${roles[i]} volume"
        [[ $identity == "${disposable_volume_ids[i]}" ]] ||
            die "$phase: ${roles[i]} mount or directory identity changed"
    done
}
