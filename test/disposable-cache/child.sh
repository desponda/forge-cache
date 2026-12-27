# Linux child identity shared by the foreground launcher and local trials.
# The caller records launcher_pid before starting children. Use the same
# start ticks for readiness checks, fault injection and shutdown.
child_stat() {
    local pid=$1 stat
    local -a fields
    IFS= read -r stat 2>/dev/null <"/proc/$pid/stat" || return 1
    [[ ${stat%% *} == "$pid" ]] || return 1
    # The suffix after the last ") " starts at proc stat field 3.
    read -r -a fields <<<"${stat##*) }"
    ((${#fields[@]} >= 20)) && [[ ${fields[19]} =~ ^[0-9]+$ ]] || return 1
    child_state=${fields[0]} child_parent=${fields[1]} child_birth=${fields[19]}
}

same_child() {
    local child_state child_parent child_birth
    child_stat "$1" &&
        [[ $child_parent == "$launcher_pid" && $child_birth == "$2" && $child_state != [ZXx] ]]
}
