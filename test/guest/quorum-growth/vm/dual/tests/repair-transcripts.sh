#!/bin/bash
# Mutate a previously verified capture. Never launch a VM or copy its images.
set -euo pipefail
umask 077
here=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)
[ "$#" -ge 1 ] && [ "$#" -le 2 ] || {
    echo 'usage: repair-transcripts.sh COMPLETED_STAGED_TRIAL [VERIFY_SCRIPT]' >&2; exit 2;
}
source_root=$(cd -- "$1" && pwd -P)
verify=${2:-$here/verify.sh}
[ -x "$verify" ] || { echo 'expected executable offline verify.sh' >&2; exit 2; }
scratch=$(mktemp -d "${TMPDIR:-/tmp}/forge-live-repair-transcripts.XXXXXXXX")
trap 'rm -r -- "$scratch"' EXIT
trial=$scratch/trial

fail() { printf '%s\n' "$*" >&2; exit 1; }
verify_trial() { "$verify" --live-repair "$1"; }
seal() { shasum -a 256 -- "$1" | awk '{print $1}'; }
positive() {
    if ! verify_trial "$1" >"$scratch/result" 2>&1; then
        cat "$scratch/result" >&2
        fail 'completed live-repair positive control failed'
    fi
    grep -q '^DUAL_LIVE_REPAIR_VERIFIED ' "$scratch/result" ||
        fail 'positive control did not verify live repair'
}

positive "$source_root"
# Keep scratch bounded even on a filesystem that does not support cloning.
# Only the read-only image directory is shared so the device/inode remains true.
[ "$(du -sk "$source_root"/{Image,initrd,dual-host,inputs,fresh/bin,reopen/bin,live-repair/bin} |
    awk '{n += $1} END {print n}')" -le 1048576 ] || fail 'staged inputs exceed 1 GiB'
mkdir -p "$trial"/{fresh,reopen,live-repair}
cp -cR -- "$source_root/inputs" "$trial/"
for item in Image initrd dual-host source-commit inputs.sha256 phase-inputs.sha256 live-repair-inputs.sha256; do
    cp -c -- "$source_root/$item" "$trial/$item"
done
for phase in fresh reopen live-repair; do
    cp -cR -- "$source_root/$phase/bin" "$trial/$phase/"
    chmod u+rwx "$trial/$phase/bin"
    for item in host.log node{1..12}.log; do
        cp -- "$source_root/$phase/$item" "$trial/$phase/$item"
    done
done
cp -- "$source_root/live-repair/node5-rejoin.log" "$trial/live-repair/"
ln -s -- "$source_root/fresh/images" "$trial/fresh/images"
positive "$trial"

phase=$trial/live-repair
host=$phase/host.log
controller=$phase/node1.log
old_console=$phase/node5.log
new_console=$phase/node5-rejoin.log
restart_boot=$phase/bin/owner4-restart-boot
manifest=$phase/bin/executables
input_list=$trial/live-repair-inputs.sha256
old_boot=$(awk '/^DUAL_BOOT / {sub(/^.* boot=/, ""); sub(/\r$/, ""); print; exit}' "$old_console")
new_boot=$(awk '/^DUAL_BOOT / {sub(/^.* boot=/, ""); sub(/\r$/, ""); print; exit}' "$new_console")
prior_boot=$(awk '/^DUAL_BOOT / {sub(/^.* boot=/, ""); sub(/\r$/, ""); print; exit}' "$trial/reopen/node5.log")
for boot in "$old_boot" "$new_boot" "$prior_boot"; do
    [[ "$boot" =~ ^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$ ]] ||
        fail 'unexpected boot identity in positive control'
done
[ "$old_boot" != "$new_boot" ] && [ "$prior_boot" != "$new_boot" ] || fail 'positive control reused a boot'
printf '%s\n' "$old_boot" | cmp -s - "$restart_boot" || fail 'positive control has wrong restart boot token'
disk=$(awk '/^HOST_DISK slot=5 / {sub(/^id=/, "", $3); print $3}' "$host")
[[ "$disk" =~ ^[1-9][0-9]*:[1-9][0-9]*$ ]] || fail 'unexpected disk identity in positive control'
other_disk=${disk%:*}:1
[ "$disk" != "$other_disk" ] || other_disk=${disk%:*}:2
bad_hash=$(printf '%064d' 0)
for prefix in 'HOST_DEGRADED slot=5 ' 'HOST_OWNER4_RESTART slot=5 ' 'HOST_OWNER4_REJOINED slot=5 ' 'HOST_REJOIN_CONSOLE slot=5 '; do
    [ "$(awk -v prefix="$prefix" 'index($0,prefix)==1 {n++} END {print n+0}' "$host")" -eq 1 ] ||
        fail "positive control lacks a unique $prefix"
done

# Each negative starts from the verified bytes. Changes go through a scratch
# file and must change something, so a stale pattern cannot count as a test.
save=( "$host" "$old_console" "$new_console" "$restart_boot" "$manifest" "$input_list" "$controller" )
for i in "${!save[@]}"; do cp -- "${save[i]}" "$scratch/saved-$i"; done

edit() {
    local file=$1
    shift
    "$@" "$file" >"$scratch/change" || fail "could not mutate ${file##*/}"
    if cmp -s "$file" "$scratch/change"; then fail "no change to ${file##*/}"; fi
    mv -f -- "$scratch/change" "$file"
}
reseal_console() {
    local prefix=$1 file=$2 digest
    digest=$(seal "$file")
    edit "$host" awk -v prefix="$prefix" -v digest="$digest" '
        index($0, prefix) == 1 {n += sub(/sha=[0-9a-f]+/, "sha=" digest)}
        {print}
        END {exit n != 1}
    '
}
reseal_manifest() {
    local digest
    digest=$(seal "$manifest")
    edit "$input_list" awk -v digest="$digest" '
        $2 == "live-repair/bin/executables" {n++; print digest "  " $2; next}
        {print}
        END {exit n != 1}
    '
}
# Match the production diagnostic so an unrelated integrity failure, or a
# verifier that rejects every input, cannot satisfy a semantic control.
reject() {
    local name=$1 diagnostic=$2 checksums=${3:-valid} status
    if (cd "$trial" && shasum -a 256 -c live-repair-inputs.sha256 --quiet) >"$scratch/checksums" 2>&1; then
        [ "$checksums" = valid ] || fail "unexpectedly valid stage checksum in $name"
    else
        [ "$checksums" = stale ] && grep -Fxq -- 'live-repair/bin/executables: FAILED' "$scratch/checksums" || {
            cat "$scratch/checksums" >&2
            fail "unrelated stage checksum failure in $name"
        }
    fi
    if verify_trial "$trial" >"$scratch/result" 2>&1; then
        cat "$scratch/result" >&2
        fail "accepted $name"
    else
        status=$?
    fi
    if [ "$status" -ne 1 ] || ! grep -Fq -- "$diagnostic" "$scratch/result" ||
        grep -q '^DUAL_LIVE_REPAIR_VERIFIED ' "$scratch/result"; then
        cat "$scratch/result" >&2
        fail "wrong rejection for $name (exit $status, expected $diagnostic)"
    fi
    printf 'rejected %s\n' "$name"
    for i in "${!save[@]}"; do cp -f -- "$scratch/saved-$i" "${save[i]}"; done
}

rm -f -- "$new_console"
reject 'missing second owner console' 'node5-rejoin.log: No such file or directory'

edit "$host" awk '!/^HOST_REJOIN_CONSOLE slot=5 /'
reject 'missing second console receipt' 'dual launcher: missing or extra host records'

edit "$new_console" awk '!/^DUAL_BOOT /'
reseal_console 'HOST_REJOIN_CONSOLE slot=5 ' "$new_console"
reject 'missing rejoin guest boot row' 'dual launcher: missing DUAL_BOOT'

edit "$host" awk '/^HOST_OWNER4_RESTART slot=5 / {print} {print}'
reject 'duplicate restart for slot 5' 'dual launcher: missing or extra host records'

edit "$host" sed '/^HOST_OWNER4_REJOINED slot=5 /s/slot=5 /slot=6 /'
reject 'rejoin on another slot' 'dual launcher: owner4 restart identity changed'

edit "$host" sed "/^HOST_OWNER4_RESTART slot=5 /s/disk=$disk /disk=$other_disk /"
reject 'restart attached a changed disk' 'dual launcher: owner4 restart identity changed'

edit "$host" sed "/^HOST_OWNER4_REJOINED slot=5 /s/boot=$new_boot /boot=$old_boot /"
reject 'rejoin host receipt claims the original boot' 'dual launcher: owner4 restart identity changed'

# Rebind both host boot references and the console seal. The old ownership
# claim and the retained prior phase remain intact.
edit "$new_console" sed "s/boot=$new_boot/boot=$prior_boot/g"
edit "$host" sed -E "/^HOST_(OWNER4_REJOINED|REJOIN_CONSOLE) slot=5 /s/boot=$new_boot /boot=$prior_boot /"
reseal_console 'HOST_REJOIN_CONSOLE slot=5 ' "$new_console"
reject 'second owner reused its archived reopen boot' 'dual launcher: rejoin changed a disk or reused an earlier boot'

edit "$restart_boot" awk -v boot="$new_boot" 'BEGIN {print boot}'
reject 'restart token names the replacement boot' "dual launcher: rejoin did not consume the stopped owner's boot"
edit "$restart_boot" awk -v boot="$old_boot" 'BEGIN {printf "%s", boot}'
reject 'restart token missing its terminal newline' "dual launcher: rejoin did not consume the stopped owner's boot"

edit "$host" awk '!/^HOST_DEGRADED slot=5 /'
reject 'missing degraded timestamp witness' 'dual launcher: missing or extra host records'

# Alter chronology without introducing a decreasing host clock.
edit "$host" awk '
    /^HOST_MARK name=owner4-routes-closed / {closed=$NF; line=$0; next}
    /^HOST_DEGRADED slot=5 / && line != "" {
        stamp=$NF; $NF=closed; print
        sub(/ms=[0-9]+$/,stamp,line); print line; line=""; next
    }
    {print}
'
reject 'degraded witness before route closure' 'dual launcher: expected host row HOST_MARK name=owner4-routes-closed'

# Keep monotonic timestamps within the phase limit, even for a long
# capture, and put completion exactly one millisecond outside its window.
edit "$host" awk '
    $NF ~ /^ms=[0-9]+$/ {
        stamp = int(substr($NF, 4) / 2)
        if (/^HOST_DEGRADED slot=5 /) degraded = stamp
        if (/^HOST_MARK name=owner4-repair-complete /) late = 1
        if (late && stamp < degraded + 68001) stamp = degraded + 68001
        sub(/ms=[0-9]+$/, "ms=" stamp)
    }
    {print}
    END {exit !late}
'
reject 'repair completion outside the 68-second window' 'dual launcher: late owner4 repair'

edit "$host" sed '/^HOST_MARK name=owner4-routes-ready /s/owner4-routes-ready/candidate-ready/'
reject 'disk-loss marker in live repair' 'dual launcher: expected host row HOST_MARK name=owner4-routes-ready'

edit "$new_console" awk '!/^FORGE_VM_EXIT=0\r?$/'
reseal_console 'HOST_REJOIN_CONSOLE slot=5 ' "$new_console"
reject 'missing clean terminal on the rejoined owner' 'dual launcher: missing FORGE_VM_EXIT='

edit "$new_console" awk '/^FORGE_VM_EXIT=0\r?$/ {sub(/=0/, "=1")} {print}'
reseal_console 'HOST_REJOIN_CONSOLE slot=5 ' "$new_console"
reject 'failed terminal on the rejoined owner' 'dual launcher: rejoined owner4 did not complete cleanly'

edit "$new_console" awk '!/^DUAL_OWNER4_REJOIN /'
reseal_console 'HOST_REJOIN_CONSOLE slot=5 ' "$new_console"
reject 'missing strict original pin proof' 'dual launcher: missing DUAL_OWNER4_REJOIN'

edit "$new_console" sed "/^DUAL_OWNER4_REJOIN /s/pin=[a-f0-9]*/pin=$bad_hash/"
reseal_console 'HOST_REJOIN_CONSOLE slot=5 ' "$new_console"
reject 'changed pin after the strict owner reopen' 'dual launcher: rejoined owner4 does not prove its original pin'

edit "$new_console" awk '
    /^DUAL_OWNER4_REJOIN / {pin=$0; next}
    {print}
    /^OWNER_COMPLETE / {print pin}
'
reseal_console 'HOST_REJOIN_CONSOLE slot=5 ' "$new_console"
reject 'pin proof delayed until after owner shutdown' 'dual launcher: out of order: OWNER_COMPLETE'

cp -- "$scratch/saved-2" "$old_console"
cp -- "$scratch/saved-1" "$new_console"
reseal_console 'HOST_CONSOLE slot=5 ' "$old_console"
reseal_console 'HOST_REJOIN_CONSOLE slot=5 ' "$new_console"
reject 'swapped original and rejoin console contents with valid seals' 'dual launcher: missing DUAL_OWNER4_REJOIN'

edit "$new_console" awk '/^OWNER_READY / {print "unsealed line"} {print}'
reject 'mutated rejoin console with stale host digest' 'dual launcher: expected host row HOST_REJOIN_CONSOLE slot=5'

edit "$host" sed "/^HOST_REJOIN_CONSOLE slot=5 /s/sha=[a-f0-9]*/sha=$bad_hash/"
reject 'forged rejoin console digest' 'dual launcher: expected host row HOST_REJOIN_CONSOLE slot=5'

edit "$new_console" awk '!/^DUAL_EXEC name=forge-service /'
reseal_console 'HOST_REJOIN_CONSOLE slot=5 ' "$new_console"
reject 'second owner missing stage executable witness' 'dual launcher: rejoined owner4 ran different executables'

edit "$manifest" sed "/^forge-service /s/[a-f0-9]\{64\}$/$bad_hash/"
reject 'modified executable manifest with stale stage checksum' 'live-repair/bin/executables: FAILED' stale

edit "$manifest" sed "/^forge-service /s/[a-f0-9]\{64\}$/$bad_hash/"
reseal_manifest
reject 'wrong executable roster despite a valid stage checksum' 'dual launcher: verified executable set differs at slot'

# Change the action evidence while preserving all other rows and the host
# seal, so each refusal has to come from the action report itself.
edit_action() {
    local report=$1 phase=$2 via=$3 field=$4
    edit "$controller" awk -v section="large-repair-$report" -v phase="$phase" \
        -v via="$via" -v field="$field" -v bad_hash="$bad_hash" '
        { line=$0; sub(/\r$/, "", line) }
        line == "DUAL_REPORT " section {body=1}
        line == "DUAL_REPORT_END " section {body=0}
        body && index($0, "\"phase\":\"" phase "\"") && index($0, "\"via\":\"" via "\"") &&
            /"op":"get_action"/ && /"key":"action"/ && /"result":"verified"/ {
            if (field=="sha256") n += sub(/"sha256":"[0-9a-f]+"/, "\"sha256\":\"" bad_hash "\"")
            if (field=="source_port" && match($0, /"source_port":[1-9][0-9]*/)) {
                port = substr($0, RSTART+14, RLENGTH-14)+0
                n += sub(/"source_port":[1-9][0-9]*/, "\"source_port\":" (port==65535 ? 65534 : port+1))
            }
            if (field=="attempt") n += sub(/"attempt":1,/, "\"attempt\":2,")
        }
        {print}
        END {exit n != 1}
    '
    reseal_console 'HOST_CONSOLE slot=1 ' "$controller"
}

edit_action warm warm a sha256
reject 'wrong warm action identity with valid console seal' \
    'dual launcher: wrong identity, attempt or bytes in warm a RPC'

edit_action degraded degraded b source_port
reject 'degraded action used a different router session' \
    'dual launcher: live-repair router changed its held session'

edit_action final repaired a attempt
reject 'repaired action reported a silent retry' \
    'dual launcher: wrong identity, attempt or bytes in repaired a RPC'

# Keep both valid action rows and their original in-pair ordering, but move
# them ahead of the repaired owner4 proof and readbacks.
edit "$controller" awk '
    /^DUAL_REPORT large-repair-final\r?$/ {body=1; print; next}
    /^DUAL_REPORT_END large-repair-final\r?$/ {
        for (i=1; i<=n; i++) print actions[i]
        for (i=1; i<=m; i++) print rest[i]
        body=0
    }
    body && /"phase":"repaired"/ && /"op":"get_action"/ && /"key":"action"/ {
        actions[++n]=$0; next
    }
    body {rest[++m]=$0; next}
    {print}
    END {exit n != 2 || body}
'
reseal_console 'HOST_CONSOLE slot=1 ' "$controller"
reject 'repaired action preceded direct owner proofs'     'dual launcher: unexpected repaired live-repair RPC'

# Mutate a single verified receipt in the final repair report, then repair
# the console hash so the report parser must reject the false evidence.
edit_repaired_owner_read() {
    local field=$1 value=$2
    edit "$controller" awk -v field="$field" -v value="$value" '
        /^DUAL_REPORT large-repair-final\r?$/ {body=1}
        /^DUAL_REPORT_END large-repair-final\r?$/ {body=0}
        body && /"phase":"repaired"/ && /"op":"read"/ && /"via":"owner4"/ && /"key":"repair"/ &&
            /"result":"verified"/ {
            n += sub("\"" field "\":\"[^\"]+\"", "\"" field "\":\"" value "\"")
        }
        {print}
        END {exit n != 1}
    '
    reseal_console 'HOST_CONSOLE slot=1 ' "$controller"
}

edit_repaired_owner_read sha256 "$bad_hash"
reject 'wrong repaired owner body with valid console seal' \
    'dual launcher: wrong identity, attempt or bytes in repaired owner4 RPC'

edit_repaired_owner_read result 'failed'
reject 'failed repaired owner RPC with valid console seal' \
    'dual launcher: unverified repaired live-repair RPC'

edit "$controller" awk '
    /^DUAL_REPORT large-repaired-status\r?$/ {body=1}
    /^DUAL_REPORT_END large-repaired-status\r?$/ {body=0}
    body {n += sub(/"repairs":0,/, "\"repairs\":1,")}
    {print}
    END {exit n != 1}
'
reseal_console 'HOST_CONSOLE slot=1 ' "$controller"
reject 'repaired status retains repair debt with valid console seal' \
    'dual launcher: wrong CONFIG, placement or accounting in large-repaired-status'

positive "$trial"
positive "$source_root"
printf 'live-repair transcript faults rejected\n'
