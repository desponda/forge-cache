#!/bin/bash
# Sourced after volumes.sh. These snapshots count guest block-device activity
# inside each build window, including any overlapping recovery or writeback.

_build_io_read() {
    local IFS=' ' device=$1 uptime rest extra
    local -a counters
    IFS=$' \t' read -r uptime rest </proc/uptime || return 1
    {
        IFS=$' \t' read -r -a counters || return 1
        if IFS= read -r extra || [[ -n $extra ]]; then
            return 1
        fi
    } <"/sys/dev/block/$device/stat" || return 1
    [[ ${counters[16]+present} && ! ${counters[17]+present} ]] || return 1
    printf '%s %s\n' "$uptime" "${counters[*]}"
}

build_io_sample() {
    local LC_ALL=C IFS=' ' phase=${1-} edge=${2-}
    local slot identity inode mount_id device target sample counter rows=''
    local -a slots fields
    case $phase in
        warmup|warm-hit) slots=(0 1 2 3 4) ;;
        published|outage-hit|during|during-hit|spare-warm|spare-fresh|spare-during|cold-hit|cold-during|cold-large)
            slots=(0 1 3 4) ;;
        *) die 'invalid build I/O phase' ;;
    esac
    case $edge in
        before|after) ;;
        *) die 'invalid build I/O boundary' ;;
    esac

    for slot in "${slots[@]}"; do
        identity=${disposable_volume_ids[slot]-}
        read -r inode mount_id device target <<<"$identity"
        [[ $device =~ ^(0|[1-9][0-9]*):(0|[1-9][0-9]*)$ && -n $target ]] ||
            die "$phase $edge: missing or invalid pinned device for slot $slot"
        sample=$(_build_io_read "$device") ||
            die "$phase $edge: cannot read I/O counters for slot $slot ($device)"
        read -r -a fields <<<"$sample"
        [[ ${fields[17]+present} && ! ${fields[18]+present} &&
            $sample == "${fields[*]}" &&
            ${fields[0]} =~ ^(0|[1-9][0-9]*)\.[0-9]{2}$ ]] ||
            die "$phase $edge: invalid I/O sample for slot $slot ($device)"
        for counter in "${fields[@]:1}"; do
            [[ $counter =~ ^(0|[1-9][0-9]*)$ &&
                ( ${#counter} -lt 20 ||
                    ( ${#counter} -eq 20 && $counter < 18446744073709551616 ) ) ]] ||
                die "$phase $edge: invalid I/O counter for slot $slot ($device)"
        done
        rows+="$phase $edge $slot $device $sample"$'\n'
    done
    printf '%s' "$rows" >>"$run/build-io.tsv" ||
        die "$phase $edge: cannot append I/O sample"
}
