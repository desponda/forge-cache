#!/bin/sh
# Sourced into the transformed owner script by owner-profile.sh.

owner4_rejoin_boot_id() {
    case "$1" in ????????-????-????-????-????????????) ;; *) return 1 ;; esac
    case "$1" in *[!0-9a-f-]*|00000000-0000-0000-0000-000000000000) return 1 ;; esac
    hex=$(printf '%s' "$1" | tr -d -)
    [ "${#hex}" = 32 ]
}

owner4_rejoin_empty_guard() (
    set +f
    for entry in "$1"/* "$1"/.[!.]* "$1"/..?*; do
        [ ! -e "$entry" ] && [ ! -L "$entry" ] || exit 1
    done
)

# Validate the host restart witness and the abrupt-stop receipt before
# accepting the existing guard directory. This function never changes disk.
owner4_rejoin_validate() {
    owner4_rejoin_phase=$1
    owner4_rejoin_slot=$2
    owner4_rejoin_owner_phase=$3
    owner4_rejoin_marker=$4
    owner4_rejoin_receipt=$5
    owner4_rejoin_guard=$6
    owner4_rejoin_current_boot=$7
    owner4_rejoin_previous_boot=

    [ "$owner4_rejoin_phase" = live-repair ] &&
        [ "$owner4_rejoin_slot" = 4 ] &&
        [ "$owner4_rejoin_owner_phase" = reopen ] || return 1
    [ -f "$owner4_rejoin_marker" ] && [ ! -L "$owner4_rejoin_marker" ] &&
        [ "$(wc -c <"$owner4_rejoin_marker")" -eq 37 ] || return 1
    IFS= read -r owner4_rejoin_previous_boot <"$owner4_rejoin_marker" || return 1
    owner4_rejoin_boot_id "$owner4_rejoin_previous_boot" &&
        [ "$owner4_rejoin_previous_boot" != "$owner4_rejoin_current_boot" ] || return 1

    [ -f "$owner4_rejoin_receipt" ] && [ ! -L "$owner4_rejoin_receipt" ] &&
        [ "$(wc -c <"$owner4_rejoin_receipt")" -le 128 ] || return 1
    {
        IFS= read -r owner4_rejoin_layout &&
            IFS= read -r owner4_rejoin_state &&
            IFS= read -r owner4_rejoin_receipt_boot || return 1
        if IFS= read -r owner4_rejoin_extra || [ -n "${owner4_rejoin_extra-}" ]; then
            return 1
        fi
    } <"$owner4_rejoin_receipt" || return 1
    [ "$owner4_rejoin_layout" = 'quorum-growth-vm-v1 role=owner slot=4' ] &&
        [ "$owner4_rejoin_state" = state=running ] &&
        [ "$owner4_rejoin_receipt_boot" = "boot=$owner4_rejoin_previous_boot" ] || return 1

    [ -d "$owner4_rejoin_guard" ] && [ ! -L "$owner4_rejoin_guard" ] &&
        owner4_rejoin_empty_guard "$owner4_rejoin_guard"
}

owner4_rejoin_report_pin() {
    # This is the member loaded by the running daemon from the reopened
    # volume. Do not route to it until the host has compared the old pin.
    owner4_rejoin_pin=$(awk '
        /^GUEST_LARGE_PIN/ {
            if (NF != 3 || $2 != "port=19104" || $3 !~ /^pin=[0-9a-f]+$/ ||
                length($3) != 68 || $0 != "GUEST_LARGE_PIN port=19104 " $3 || ready) bad=1
            pin=substr($3,5)
            count++
        }
        $0 == "192.0.2.14:19104" { ready++ }
        END {
            if (count != 1 || ready != 1 || bad || pin ~ /^0+$/) exit 1
            print pin
        }
    ' "$2/daemon.log") || return 1
    printf 'DUAL_OWNER4_REJOIN slot=5 boot=%s pin=%s\n' "$1" "$owner4_rejoin_pin"
}
