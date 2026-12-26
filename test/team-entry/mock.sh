# The smoke harness prepends the shebang and the private fixture path.
set -eu
home=$fixture/home
state=$home/.local/state/forge-team-cache
checkout=$fixture/checkout
mode=$(cat "$fixture/mode")
tool=${0##*/}

event() { printf '%s\n' "$*" >>"$fixture/events"; }
unexpected() { event "unexpected:$tool:$*"; exit 91; }

unit_role() {
    case $1 in
        forge-team-backend.target) printf '%s\n' backend ;;
        forge-team-pool.service) printf '%s\n' pool ;;
        forge-team-extra.target) printf '%s\n' extra ;;
        forge-team-owner@[1-6].service|forge-team-voter@[1-3].service)
            name=${1#forge-team-}
            printf '%s\n' "${name%.service}" ;;
        *) unexpected "unknown unit $1" ;;
    esac
}

backend_members() {
    for slot in 1 2 3; do
        if [ "$1" = start ]; then
            : >"$fixture/active-owner@$slot"
            : >"$fixture/active-voter@$slot"
        else
            rm -f "$fixture/active-owner@$slot" "$fixture/active-voter@$slot"
        fi
    done
}

unit_active() {
    if [ -f "$fixture/draining" ]; then
        if [ -f "$fixture/stop-release" ]; then
            backend_members stop
            rm -f "$fixture/draining"
        elif [ -f "$fixture/active-$1" ]; then
            case $1 in owner@*|voter@*) : >"$fixture/stop-polling" ;; esac
        fi
    fi
    [ -f "$fixture/active-$1" ]
}

pool_invocation() {
    if [ -f "$fixture/invocation-changed" ]; then printf '%032d\n' 19; else printf '%032d\n' 17; fi
}

pool_readiness() {
    event 'readiness:pool'
    if [ "$mode" = gated ]; then
        : >"$fixture/polling"
        index=0
        while [ ! -f "$fixture/release" ] && [ "$index" -lt 200 ]; do
            /bin/sleep 0.02
            index=$((index + 1))
        done
        [ -f "$fixture/release" ] || return 1
    fi
    [ "$mode" != unready ] && [ -f "$fixture/active-pool" ]
}

manager() {
    user=0
    quiet=0
    while [ "$#" -gt 0 ]; do
        case $1 in
            --user) user=1 ;;
            --quiet|-q) quiet=1 ;;
            --no-pager|--no-ask-password|--plain|--no-legend|--wait) ;;
            *) break ;;
        esac
        shift
    done
    [ "$user" -eq 1 ] || unexpected 'system manager'
    [ "$#" -gt 0 ] || unexpected 'empty manager invocation'
    verb=$1
    shift
    event "systemctl:$verb:$*"
    [ "$mode" != no-manager ] || {
        printf '%s\n' 'stub user manager unavailable' >&2
        return 1
    }
    case $verb in
        show-environment) ;;
        daemon-reload)
            [ "$mode" != reload-fails ] || return 1
            ;;
        start|stop|enable|disable)
            [ "$#" -gt 0 ] || unexpected "$verb without units"
            for unit do
                role=$(unit_role "$unit")
                if [ "$verb" = start ]; then
                    [ -s "$state/bootstrap.complete" ] || unexpected 'start without bootstrap'
                    if [ "$role" = pool ]; then
                        [ -s "$state/quorum.conf" ] || unexpected 'pool without enrollment'
                    fi
                    : >"$fixture/active-$role"
                    if [ "$role" = backend ]; then backend_members start; fi
                elif [ "$verb" = stop ]; then
                    case $role:$mode in
                        owner@*:stop-gated|voter@*:stop-gated) ;;
                        *) rm -f "$fixture/active-$role" ;;
                    esac
                    if [ "$role" = backend ]; then
                        rm -f "$fixture/active-pool"
                        if [ "$mode" = stop-gated ]; then
                            : >"$fixture/draining"
                        else
                            backend_members stop
                        fi
                    fi
                fi
            done
            ;;
        is-active|status)
            if [ "${1-}" = --quiet ] || [ "${1-}" = -q ]; then quiet=1; shift; fi
            result=3
            [ "$#" -gt 0 ] || unexpected "$verb without units"
            for unit do
                role=$(unit_role "$unit")
                if unit_active "$role"; then
                    result=0
                    if [ "$quiet" -eq 0 ]; then printf '%s\n' active; fi
                elif [ "$quiet" -eq 0 ]; then
                    printf '%s\n' inactive
                fi
            done
            return "$result"
            ;;
        show)
            case " $* " in
                *InvocationID*)
                    case $1 in
                        forge-team-pool.service) pool_invocation ;;
                        forge-team-owner@[123].service) printf '%032d\n' 18 ;;
                        *) unexpected "$verb $*" ;;
                    esac
                    ;;
                *ActiveState*)
                    role=$(unit_role "$1")
                    activity=inactive
                    pid=0
                    if unit_active "$role"; then
                        activity=active
                        case $role in
                            pool|owner@*|voter@*) pid=41 ;;
                        esac
                        if [ -f "$fixture/draining" ]; then activity=deactivating; fi
                    fi
                    case " $* " in
                        *' --value '*) printf '%s\n' "$activity" ;;
                        *) printf 'ActiveState=%s\nResult=success\nMainPID=%s\nControlPID=0\nJob=0\n' "$activity" "$pid" ;;
                    esac
                    ;;
                *LoadState*)
                    case $1 in
                        forge-team-owner@[1-6].service|forge-team-voter@[1-3].service)
                            unit=${1%@*}@.service ;;
                        forge-team-pool.service|forge-team-backend.target|forge-team-extra.target)
                            unit=$1 ;;
                        *) unexpected "$verb $*" ;;
                    esac
                    path=$home/.config/systemd/user/$unit
                    if [ "$mode" = foreign-unit ] && [ "$1" = forge-team-pool.service ]; then
                        printf 'LoadState=loaded\nFragmentPath=%s/other.service\nDropInPaths=\n' "$fixture"
                    elif [ -f "$path" ]; then
                        printf 'LoadState=loaded\nFragmentPath=%s\nDropInPaths=\n' "$path"
                    else
                        printf 'LoadState=not-found\nFragmentPath=\nDropInPaths=\n'
                    fi
                    ;;
                *' --property=Wants '*)
                    [ "$1" = forge-team-backend.target ] || unexpected "$verb $*"
                    printf '%s %s' \
                        'forge-team-voter@1.service forge-team-voter@2.service forge-team-voter@3.service' \
                        'forge-team-owner@1.service forge-team-owner@2.service forge-team-owner@3.service'
                    if [ "$mode" = extra-dependency ]; then printf ' %s' forge-team-extra.target; fi
                    printf '\n'
                    ;;
                *) unexpected "$verb $*" ;;
            esac
            ;;
        *) unexpected "$verb $*" ;;
    esac
}

build() {
    if [ "${1-}" = --version ]; then printf '%s\n' 'cargo 1.89.0'; return; fi
    [ "${1-}" = build ] || unexpected "$*"
    event "cargo:$*"
    [ "$mode" != cargo-fails ] || return 1
    target=${CARGO_TARGET_DIR:-"$checkout/native/service/target"}
    profile=debug
    triple=
    while [ "$#" -gt 0 ]; do
        case $1 in
            --release) profile=release ;;
            --target-dir) shift; target=$1 ;;
            --target-dir=*) target=${1#*=} ;;
            --target) shift; triple=$1 ;;
            --target=*) triple=${1#*=} ;;
        esac
        shift
    done
    case $target in /*) ;; *) target=$PWD/$target ;; esac
    artifact=$target/${triple:+$triple/}$profile/forge-service
    case $artifact in "$checkout/"*|"$fixture/"*) ;; *) unexpected "cargo target $artifact" ;; esac
    mkdir -p "${artifact%/*}"
    cp "$fixture/bin/forge-double" "$artifact"
    case $mode in
        mount-lost-during-build) : >"$fixture/mount-lost" ;;
        mount-swapped-during-build)
            mv "$home/.local/state" "$fixture/original-state-parent"
            mkdir "$home/.local/state"
            cp "$fixture/original-state-parent/.forge-team-data-volume" "$home/.local/state/"
            ;;
    esac
}

kit() {
    [ "$#" -eq 3 ] && [ "$1" = "$state" ] && [ "$2" = "$home/.local/bin" ] ||
        unexpected "$*"
    event "kit:$3"
    case $3 in
        check|summary)
            policy=$2/.forge-team-data-volume
            marker=$home/.local/state/.forge-team-data-volume
            if [ -e "$policy" ] || [ -e "$marker" ]; then
                [ -f "$policy" ] && cmp -s "$policy" "$marker" ||
                    { printf '%s\n' 'required data-volume marker is missing or different' >&2; return 1; }
            fi
            ;;
    esac
    case $3 in
        summary)
            [ -s "$state/quorum.conf" ] || return 1
            env -i PATH=/usr/bin:/bin LC_ALL=C FORGE_MIRROR_ACKS=2                 "$2/forge-service" quorum-summary "$state/quorum.conf"
            ;;
        volume-check)
            [ "$mode" != mount-unavailable ] && [ ! -e "$fixture/mount-lost" ] &&
                [ -f "$2/.forge-team-data-volume" ] &&
                cmp -s "$2/.forge-team-data-volume" "$home/.local/state/.forge-team-data-volume" ||
                { printf '%s\n' 'stub data-volume verification failed' >&2; return 1; }
            ;;
        bootstrap)
            [ ! -e "$state" ] || unexpected 'bootstrapping over an existing root'
            mkdir -m 700 "$state" "$state/owner-1"
            printf '%s\n' 'user payload guard' >"$state/owner-1/preserve"
            if [ "$mode" = bootstrap-fails ]; then
                printf '%s\n' 'stub bootstrap provisioning failed' >&2
                return 1
            fi
            case ${FORGE_TEAM_PROFILE-} in
                standard) marker=forge-team-cache-v1 ;;
                large)
                    marker=forge-team-cache-large-v1
                    mkdir -m 700 "$state/router-scratch" "$state/router-scratch/worker-0" "$state/router-scratch/worker-1"
                    ;;
                *) unexpected 'missing or invalid explicit bootstrap profile' ;;
            esac
            printf '%s\n' "$marker" >"$state/bootstrap.complete"
            ;;
        enroll)
            [ -s "$state/bootstrap.complete" ] && [ -f "$fixture/active-backend" ] &&
                [ ! -e "$state/quorum.conf" ] || unexpected 'unsafe enrollment'
            if [ "$mode" = enroll-fails ]; then
                printf '%s\n' 'partial quorum bootstrap' >"$state/quorum.conf"
                printf '%s\n' 'stub enrollment failed' >&2
                return 1
            fi
            printf '%s\n' 'original quorum bootstrap' >"$state/quorum.conf"
            ;;
        check)
            [ -s "$state/quorum.conf" ] && [ -f "$fixture/active-backend" ] || return 1
            [ "$mode" != health-fails ] || return 1
            if [ "$mode" = invocation-changes ]; then : >"$fixture/invocation-changed"; fi
            if [ "$mode" = exits-during-check ]; then rm "$fixture/active-pool"; fi
            printf '%s\n' 'mock team status, health and capacity'
            ;;
        *) unexpected "$3" ;;
    esac
}

case $tool in
    uname)
        if [ "$mode" = not-linux ]; then printf '%s\n' Darwin
        elif [ "${1-}" = -m ]; then printf '%s\n' x86_64
        else printf '%s\n' Linux
        fi
        ;;
    rustc)
        if [ "$mode" = rustc-fails ]; then exit 1; fi
        printf 'rustc 1.89.0\nhost: x86_64-unknown-linux-gnu\n'
        ;;
    git)
        case "$*" in
            *--show-toplevel*) printf '%s\n' "$checkout" ;;
            *rev-parse*) printf '%040d\n' 44 ;;
            *) unexpected "$*" ;;
        esac
        ;;
    cargo) build "$@" ;;
    cc|ar) unexpected 'direct compilation' ;;
    ss)
        event "ss:$*"
        case "$*" in *':19000'*) ;; *) unexpected 'missing endpoint port check' ;; esac
        if [ "$mode" = occupied ]; then printf '%s\n' 'LISTEN 0 128 127.0.0.1:19000 0.0.0.0:*'; fi
        ;;
    systemctl) manager "$@" ;;
    systemd-analyze)
        event "analyze:$*"
        [ "$mode" != verify-fails ]
        ;;
    journalctl)
        event "journal:$*"
        case " $* " in
            *' -u forge-team-owner@'[123]'.service '*)
                [ -f "$fixture/active-backend" ] || exit 1
                case "$*" in
                    *forge-team-owner@1.service*) printf '%s\n' '127.0.0.1:19101' ;;
                    *forge-team-owner@2.service*) printf '%s\n' '127.0.0.1:19102' ;;
                    *forge-team-owner@3.service*) printf '%s\n' '127.0.0.1:19103' ;;
                esac
                ;;
            *' -u forge-team-pool.service '*)
                case " $* " in
                    *' MESSAGE=127.0.0.1:19000 '*) : ;;
                    *) unexpected "missing pool readiness record filter: $*" ;;
                esac
                case " $* " in
                    *" _SYSTEMD_INVOCATION_ID=$(pool_invocation) "*)
                        pool_readiness || exit 1 ;;
                    *) event 'stale readiness returned for an unqualified journal query' ;;
                esac
                printf '%s\n' '127.0.0.1:19000'
                ;;
            *) unexpected "$*" ;;
        esac
        ;;
    etcd)
        [ "$#:$1" = '1:--version' ] || unexpected 'actual voter launch'
        event etcd:version
        if [ "$mode" = wrong-etcd ]; then printf '%s\n' 'etcd Version: 3.7.4'
        else printf '%s\n' 'etcd Version: 3.7.5'
        fi
        ;;
    etcdctl)
        case "$*" in
            version|--version)
                event etcdctl:version
                if [ "$mode" = wrong-etcdctl ]; then printf '%s\n' 'etcdctl version: 3.7.4'
                else printf '%s\n' 'etcdctl version: 3.7.5'
                fi
                ;;
            *'endpoint health') [ -f "$fixture/active-backend" ] ;;
            *) unexpected "$*" ;;
        esac
        ;;
    forge-team-cache) kit "$@" ;;
    forge-service|forge-double)
        event "forge:$*"
        case ${1-} in
            quorum-summary)
                [ "$#" -eq 2 ] && [ "$2" = "$state/quorum.conf" ] &&
                    [ "$0" = "$home/.local/bin/forge-service" ] &&
                    [ "$PATH" = /usr/bin:/bin ] && [ "$LC_ALL" = C ] &&
                    [ "${FORGE_MIRROR_ACKS-}" = 2 ] && [ -z "${CARGO_NET_OFFLINE+x}" ] ||
                    unexpected 'quorum-summary requires the installed executable, clean environment and exact enrolled config'
                [ -s "$state/quorum.conf" ] && [ -f "$fixture/active-backend" ] || exit 1
                case $mode in
                    summary-partial)
                        printf '%s\n' 'Capacity observation: incomplete' 'Port 19102: transport error'
                        printf '%s\n' 'one or more owners lack a complete capacity observation' >&2
                        exit 1
                        ;;
                    summary-pool-exits) rm "$fixture/active-pool" ;;
                    summary-invocation-changes) : >"$fixture/invocation-changed" ;;
                esac
                printf '%s\n' 'Quorum: active | generation 1 | required ACKs: 2' 'Capacity observation: complete'
                ;;
            check|probe|ready|readiness)
                case " $* " in
                    *19000*) pool_readiness ;;
                    *) unexpected "wrong readiness endpoint: $*" ;;
                esac
                ;;
            quorum-status|quorum-health|quorum-capacity)
                [ -s "$state/quorum.conf" ] && [ -f "$fixture/active-backend" ]
                ;;
            --version) printf '%s\n' 'forge-service 0.1.0' ;;
            *) unexpected "$*" ;;
        esac
        ;;
    *) unexpected "$*" ;;
esac
