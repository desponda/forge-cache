# Optional rolling.sh capture for disk-deltas --outage. The entire owner
# tier (CAS and action stores) shares one dedicated guest disk. Nothing
# else should use that disk. Counters include all device activity within
# each window, including drain, and do not establish media writes.
rolling_cost_device() {
    local device mount
    device=$(stat -c '%Hd:%Ld' -- "$cost_volume") || return 1
    [[ $(realpath -e -- "/sys/dev/block/$device") == "$cost_disk" ]] || return 1
    # Pin the mount ID and refuse alternate mounts of the same filesystem.
    mount=$(awk -v device="$device" '$3 == device { n++; id=$1 } END { if (n != 1) exit 1; print id }'         /proc/self/mountinfo) || return 1
    [[ $(findmnt -n -T "$cost_volume" -o FSTYPE) == ext4 ]] || return 1
    printf '%s/%s/%s\n' "$device" "$mount" "$(stat -c '%d:%i' -- "$cost_volume")"
}

rolling_cost_init() {
    local item path file_device contents
    [[ $cost_volume == /* && $cost_volume != / && $cost_volume == "$(realpath -e -- "$cost_volume")" &&
        -d $cost_volume && -O $cost_volume && -w $cost_volume ]] ||
        fail 'cost volume must be an existing empty canonical owned directory'
    contents=$(find "$cost_volume" -mindepth 1 -maxdepth 1 -print -quit) ||
        fail 'cannot inspect cost volume'
    [[ -z $contents ]] || fail 'cost volume must be empty'
    [[ $cost_device =~ ^vd[a-z]$ ]] || fail 'cost device must be a whole virtio disk name (vd[a-z])'
    cost_disk=$(realpath -e -- "/sys/class/block/$cost_device") || fail 'cost device is absent'
    cost_stat=$cost_disk/stat
    [[ -r $cost_stat && ! -e $cost_disk/partition ]] || fail 'expected a whole device stat row'
    for item in "$cost_disk"/*/partition "$cost_disk"/holders/*; do
        [[ ! -e $item ]] || fail 'cost device has a partition or holder'
    done
    cost_mount=$(rolling_cost_device) || fail 'cost volume must be on the dedicated ext4 device'
    for path in / "$scratch" "$forge" "$bazel" "$here"; do
        file_device=$(stat -Lc '%Hd:%Ld' -- "$path") || fail 'cannot inspect trial filesystem'
        [[ $file_device != "${cost_mount%%/*}" ]] || fail 'OS, scratch, fixtures and tools must be off the cost device'
    done
    IFS= read -r cost_boot </proc/sys/kernel/random/boot_id || fail 'cannot read boot identity'
    [[ $cost_boot =~ ^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$ ]] ||
        fail 'invalid boot identity'
}

rolling_cost_check() {
    [[ $(rolling_cost_device) == "$cost_mount" ]]
}

rolling_cost_open() {
    rolling_cost_check || fail 'cost volume mount changed'
    owner_home=$(mktemp -d -- "$cost_volume/forge-owners.XXXXXXXX")
    printf '%s\n' "$owner_home" >"$run/owner-root"
    if ((with_pressure)); then
        printf 'forge-rolling-pressure-device-v1\t%s\t%s\n' "$cost_boot" "$cost_device" >"$run/pressure-device.tsv"
    else
        printf 'forge-disk-outage-v1\t%s\t%s\n' "$cost_boot" "$cost_device" >"$run/outage.tsv"
    fi
}

rolling_cost_clock() {
    local clock rest
    read -r clock rest </proc/uptime || return 1
    [[ $clock =~ ^([0-9]{1,12})\.([0-9]{2})$ ]] || return 1
    printf '%s\n' "$((10#${BASH_REMATCH[1]} * 1000 + 10#${BASH_REMATCH[2]} * 10))"
}

rolling_cost_snapshot() {
    local raw=$1 field
    local -a counters
    rolling_cost_check || return 1
    timeout -k 2s 15s sync -f -- "$owner_home" || return 1
    timeout -k 1s 5s head -c 1025 -- "$cost_stat" >"$raw" || return 1
    [[ $(wc -c <"$raw") -le 1024 && $(wc -l <"$raw") -eq 1 ]] || return 1
    read -r -a counters <"$raw" || return 1
    case ${#counters[@]} in 11|15|17) ;; *) return 1 ;; esac
    for field in "${counters[@]}"; do
        [[ $field =~ ^(0|[1-9][0-9]{0,19})$ ]] || return 1
        if ((${#field} == 20)) && [[ $field > 18446744073709551615 ]]; then return 1; fi
    done
    [[ ${counters[8]} == 0 ]] || return 1
    rolling_cost_check || return 1
    local IFS=' '
    printf '%s\n' "${counters[*]}"
}

rolling_cost_continues() {
    local i prior next
    local -a previous current
    read -r -a previous <<<"$1"
    read -r -a current <<<"$2"
    [[ ${#previous[@]} == "${#current[@]}" ]] || return 1
    for ((i=0; i<${#current[@]}; i++)); do
        prior=${previous[i]} next=${current[i]}
        if ((${#next} < ${#prior})) ||
            { ((${#next} == ${#prior})) && [[ $next < $prior ]]; }; then
            return 1
        fi
    done
}

rolling_cost_begin() {
    local window
    case $1 in
        warm) window=warm ;;
        loss-upload) window=outage ;;
        rebuild) window=rebuild ;;
        refill) window=refill ;;
        *) return 0 ;;
    esac
    cost_before=$(rolling_cost_snapshot "$run/$window.before.stat") || fail "$window invalid before sample"
    if [[ -n ${cost_after:-} ]]; then
        rolling_cost_continues "$cost_after" "$cost_before" || fail "$window device counters changed between windows"
    fi
    cost_begin=$(rolling_cost_clock) || fail "$window invalid start clock"
    cost_window=$window
}

rolling_cost_after() {
    local end
    end=$(rolling_cost_clock) || return 1
    cost_after=$(rolling_cost_snapshot "$run/$cost_window.after.stat") || return 1
    rolling_cost_continues "$cost_before" "$cost_after" || return 1
    ((end > cost_begin)) || return 1
    cost_elapsed=$((end - cost_begin))
}

rolling_cost_finish() {
    local outcome=$1 digest=-
    [[ -n ${cost_elapsed:-} ]] || return 1
    if [[ $outcome == verified ]]; then
        cmp -s -- "$run/seed.outputs.tsv" "$run/$2.outputs.tsv" || return 1
        digest=$(sha256sum <"$run/$2.outputs.tsv") || return 1
        digest=${digest%% *}
    fi
    printf '%s\t%s\t%s\t%s\t%s\t%s\n' "$cost_window" "$outcome" "$cost_elapsed" \
        "$digest" "$cost_before" "$cost_after" >>"$run/outage.tsv" || return 1
    cost_window= cost_elapsed=
}
