# Sourced by the disposable Linux guest runner. The runner owns the traps.
declare -A _actor_pids=() _actor_births=() _actor_saved=()
_actor_parent=$BASHPID
_actor_pending= _actor_previous=

_actor_stat() {
    local pid=$1 stat
    local -a fields
    [[ $pid =~ ^[1-9][0-9]*$ ]] || return 1
    { IFS= read -r stat <"/proc/$pid/stat"; } 2>/dev/null || return 1
    [[ ${stat%% *} == "$pid" ]] || return 1
    # The command name can include spaces and parentheses.
    IFS=' ' read -r -a fields <<<"${stat##*) }"
    [[ ${fields[1]-} == "$_actor_parent" && ${fields[19]-} =~ ^[0-9]+$ ]] || return 1
    _actor_state=${fields[0]} _actor_birth=${fields[19]}
}

_actor_owned() {
    _actor_stat "${_actor_pids[$1]}" && [[ $_actor_birth == "${_actor_births[$1]-}" ]]
}

_actor_live() {
    _actor_owned "$1" && [[ $_actor_state != [ZXx] ]]
}

_actor_clock() {
    local uptime
    IFS=' ' read -r uptime _ </proc/uptime || return 1
    [[ $uptime =~ ^[0-9]+\.[0-9]+$ ]] || return 1
    printf '%s\n' "${uptime%%.*}"
}

_actor_register() {
    local name=$1 pid=$2
    _actor_pids[$name]=$pid
    if _actor_stat "$pid"; then _actor_births[$name]=$_actor_birth; fi
}

_actor_listener() {
    local pid=$1 port=$2 address inode fd link
    printf -v address '0100007F:%04X' "$port"
    # Find a listening IPv4 loopback socket and confirm this child owns it.
    # Looking in procfs leaves the service connection limits untouched.
    inode=$(timeout -k 1s 2s awk -v addr="$address" '
        $2 == addr && $4 == "0A" { print $10; exit }
    ' "/proc/$pid/net/tcp" 2>/dev/null) || return 1
    [[ $inode =~ ^[1-9][0-9]*$ ]] || return 1
    for fd in "/proc/$pid/fd/"*; do
        link=$(readlink "$fd" 2>/dev/null) || continue
        [[ $link != "socket:[$inode]" ]] || return 0
    done
    return 1
}

actor_start() {
    [[ $# -ge 4 && $BASHPID == "$_actor_parent" ]] || die 'invalid actor start'
    local name=$1 label=$2 port=$3 now end
    shift 3
    [[ $name =~ ^[[:alnum:]][[:alnum:]_-]{0,63}$ &&
       $label =~ ^[[:alnum:]][[:alnum:]_-]{0,63}$ &&
       $port =~ ^(0|[1-9][0-9]{0,4})$ ]] && (( port <= 65535 )) || die 'invalid actor name, label or port'
    [[ -z ${_actor_pids[$name]-} ]] || die "actor $name already registered"
    local out=$run/actor-$label.out err=$run/actor-$label.err
    [[ ! -e $out && ! -L $out && ! -e $err && ! -L $err ]] || die "actor log label already used: $label"

    # If a runner-owned trap runs between fork and registration, cleanup can
    # claim the single new background PID. No other async work runs here.
    _actor_previous=${!:-} _actor_pending=$name
    (set -o noclobber; exec "$@" >"$out" 2>"$err") &
    _actor_register "$name" "$!"
    _actor_pending=
    _actor_live "$name" || die "actor $name exited during launch; see $label"
    (( port != 0 )) || return 0
    now=$(_actor_clock) || die 'cannot read guest uptime'
    end=$((now + 30))
    while _actor_live "$name"; do
        if printf '127.0.0.1:%d\n' "$port" | cmp -s -- "$out" - &&
            _actor_listener "${_actor_pids[$name]}" "$port" && _actor_live "$name"; then
            return 0
        fi
        now=$(_actor_clock) || die 'cannot read guest uptime'
        (( now < end )) || break
        sleep .05
    done
    die "actor $name did not become ready on 127.0.0.1:$port; see $label"
}

_actor_reap() {
    local name=$1 end=$2 pid=${_actor_pids[$1]} now
    while [[ -d /proc/$pid ]]; do
        if ! _actor_owned "$name"; then
            [[ ! -d /proc/$pid ]] && break
            return 1
        fi
        [[ $_actor_state != [ZXx] ]] || break
        now=$(_actor_clock) || return 1
        (( now < end )) || return 1
        sleep .05
    done
    # Only wait after observing termination or a zombie of the same child.
    _actor_status=0
    wait "$pid" 2>/dev/null || _actor_status=$?
    unset "_actor_pids[$name]" "_actor_births[$name]"
}

_actor_stop() {
    local name=$1 signal=$2 budget=$3 now
    [[ $BASHPID == "$_actor_parent" && -n ${_actor_pids[$name]-} ]] &&
        _actor_live "$name" || die "actor $name is not a live registered child"
    kill "-$signal" "${_actor_pids[$name]}" || die "cannot signal actor $name"
    now=$(_actor_clock) || die 'cannot read guest uptime'
    _actor_reap "$name" "$((now + budget))" || die "actor $name did not exit after $signal"
    case "$signal:$_actor_status:$name" in
        TERM:0:*|TERM:143:voter[123]|KILL:137:owner[123]) ;;
        *) die "actor $name exited with status $_actor_status after $signal" ;;
    esac
}

actor_stop() { _actor_stop "${1:?actor name required}" TERM 35; }

actor_cut() {
    [[ ${1:-} == owner[123] ]] || die 'only a disposable owner can be cut'
    _actor_stop "$1" KILL 5
}

actors_mark() {
    local name
    for name in voter{1,2,3} router{1,2}; do
        [[ -n ${_actor_pids[$name]-} ]] && _actor_live "$name" || die "cannot mark actor $name"
        _actor_saved[$name]="${_actor_pids[$name]} $_actor_birth"
    done
}

actors_prove() {
    local name
    for name in voter{1,2,3} router{1,2}; do
        [[ -n ${_actor_pids[$name]-} ]] && _actor_live "$name" &&
            [[ ${_actor_saved[$name]-} == "${_actor_pids[$name]} $_actor_birth" ]] ||
            die "marked actor $name exited or changed"
    done
}

actors_cleanup() {
    local newest=${!:-} name now result=0
    [[ $BASHPID == "$_actor_parent" ]] || return 1
    if [[ -n $_actor_pending && -n $newest && $newest != "$_actor_previous" ]]; then
        if [[ -z ${_actor_births[$_actor_pending]-} ]]; then
            _actor_register "$_actor_pending" "$newest"
        fi
    fi
    _actor_pending=
    for name in "${!_actor_pids[@]}"; do
        if _actor_live "$name"; then kill -KILL "${_actor_pids[$name]}" 2>/dev/null || :; fi
    done
    now=$(_actor_clock) || return 1
    for name in "${!_actor_pids[@]}"; do
        if ! _actor_reap "$name" "$((now + 8))"; then
            printf 'could not confirm exit of actor %s\n' "$name" >&2
            result=1
        fi
    done
    return "$result"
}
