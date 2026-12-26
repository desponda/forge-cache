#!/bin/bash
# Offline large-team readiness test. No real services or sockets.
set -euo pipefail
[[ $(uname -s) == Linux && $EUID != 0 ]] || {
    echo 'run as an unprivileged Linux user' >&2
    exit 1
}
umask 077
unset BASH_ENV ENV FORGE_TEAM_PROFILE XDG_CONFIG_HOME
source=$(cd -- "$(dirname -- "$0")/../.." && pwd -P)
fixture=$(mktemp -d)
trap 'rm -rf -- "$fixture"' EXIT
export FIXTURE=$fixture HOME=$fixture/home
export PATH="$fixture/bin:$PATH" CARGO_TARGET_DIR=$fixture/target
checkout=$fixture/checkout
units=$HOME/.config/systemd/user
state=$HOME/.local/state/forge-team-cache
bin=$HOME/.local/bin
kit=$HOME/.local/libexec/forge-team-cache
mkdir -p "$checkout/native/service" "$checkout/deploy" "$units" "$bin" "${kit%/*}" \
    "$state/router-scratch"/{worker-0,worker-1} "$state/extra.claimed" "$fixture/bin"
cp "$source/team-cache" "$checkout/team-cache"
cp "$source/native/service"/{Cargo.toml,Cargo.lock} "$checkout/native/service/"
cp -R "$source/deploy/team" "$checkout/deploy/team"
cat >"$checkout/deploy/team/forge-team-cache" <<'STUB'
#!/bin/bash
[[ $# == 3 && $3 == check && -f $FIXTURE/pool ]] || exit 1
STUB
install -m 755 "$checkout/deploy/team/forge-team-cache" "$kit"
for file in "$checkout/deploy/team/"*.service "$checkout/deploy/team/"*.target; do
    install -m 644 "$file" "$units/"
done
printf '#!/bin/sh\nexit 1\n' >"$bin/forge-service"
chmod 755 "$bin/forge-service"
printf 'forge-team-cache-large-v1\n' >"$state/bootstrap.complete"
printf 'immutable bootstrap fixture\n' >"$state/quorum.conf"
printf 'forge-team-cache-large-extra-v1\n' >"$state/extra.complete"
cat >"$fixture/bin/tool" <<'STUB'
#!/bin/bash
set -eu
case ${0##*/} in
    etcd) echo 'etcd Version: 3.7.5' ;;
    etcdctl) echo 'etcdctl version: 3.7.5' ;;
    rustc) echo 'host: x86_64-unknown-linux-gnu' ;;
    cargo)
        target=$CARGO_TARGET_DIR/x86_64-unknown-linux-gnu/release
        mkdir -p "$target"
        cp "$HOME/.local/bin/forge-service" "$target/"
        ;;
    systemd-analyze) ;;
    journalctl)
        case " $* " in
            *' MESSAGE=127.0.0.1:19000 '*) [[ -f $FIXTURE/pool ]]; echo '127.0.0.1:19000' ;;
            *' MESSAGE=127.0.0.1:1910'[1-6]' '*)
                for arg do case $arg in MESSAGE=*) addr=${arg#MESSAGE=} ;; esac; done
                printf '%s\n' "$addr" >>"$FIXTURE/probes"
                [[ -f $FIXTURE/backend && ! -f $FIXTURE/pool ]]
                if [[ $addr == 127.0.0.1:19102 && ! -f $FIXTURE/late-owner ]]; then
                    # The unit has exec'd, but it has no readiness record yet.
                    : >"$FIXTURE/late-owner"
                    exit 1
                fi
                printf '%s\n' "$addr" >>"$FIXTURE/events"
                printf '%s\n' "$addr"
                ;;
            *) exit 1 ;;
        esac
        ;;
    systemctl)
        [[ $1 == --user ]]
        shift
        case $1 in
            show-environment|daemon-reload) ;;
            show)
                case "$*" in
                    *InvocationID*) echo 00000000000000000000000000000001 ;;
                    *LoadState*)
                        name=$2
                        if [[ $name == *@[1-6].service ]]; then name=${name%@*}@.service; fi
                        printf 'LoadState=loaded\nFragmentPath=%s/.config/systemd/user/%s\nDropInPaths=\n' "$HOME" "$name"
                        ;;
                    *Wants*)
                        printf '%s' 'forge-team-owner@1.service forge-team-owner@2.service forge-team-owner@3.service'
                        if [[ -f $FIXTURE/extra ]]; then printf ' %s' forge-team-extra.target; fi
                        printf '\n'
                        ;;
                    *) exit 1 ;;
                esac
                ;;
            is-active) [[ -f $FIXTURE/pool || ( $3 == forge-team-owner@*.service && -f $FIXTURE/backend ) ]] ;;
            start)
                case $2 in
                    forge-team-backend.target) : >"$FIXTURE/backend" ;;
                    forge-team-pool.service)
                        if [[ ! -f $FIXTURE/pool ]]; then
                            if ! sort "$FIXTURE/events" | diff -u "$FIXTURE/expected" - >&2; then
                                echo 'pool started before all required owner readiness records' >&2
                                exit 1
                            fi
                        fi
                        : >"$FIXTURE/pool"
                        ;;
                    *) exit 1 ;;
                esac
                ;;
            *) exit 1 ;;
        esac
        ;;
    *) exit 1 ;;
esac
STUB
chmod 755 "$fixture/bin/tool"
# The installer checks that cc and ar exist before building. The fake
# cargo never invokes either, and the default tool case rejects any use.
for tool in rustc cargo cc ar systemd-analyze journalctl systemctl; do
    ln -s tool "$fixture/bin/$tool"
done
cp "$fixture/bin/tool" "$bin/etcd"
cp "$fixture/bin/tool" "$bin/etcdctl"
entry=$checkout/team-cache
: >"$fixture/extra"
mv "$state/extra.complete" "$fixture/complete"
rc=0
timeout -k 2s 12s "$entry" start >"$fixture/out" 2>"$fixture/err" || rc=$?
[[ $rc == 1 && ! -s $fixture/out && ! -e $fixture/backend && ! -e $fixture/pool ]]
grep -Fq 'enabled extra target has no complete large owner provision' "$fixture/err"
mv "$fixture/complete" "$state/extra.complete"

cold_start() {
    local count=$1 slot
    rm -f -- "$fixture"/{backend,pool,late-owner}
    : >"$fixture/events"
    : >"$fixture/probes"
    : >"$fixture/expected"
    for ((slot = 1; slot <= count; slot++)); do
        printf '127.0.0.1:%s\n' "$((19100 + slot))" >>"$fixture/expected"
    done
    if ! PS4='+${SECONDS} ' BASH_XTRACEFD=19 timeout -k 2s 12s bash -x "$entry" start \
        19>"$fixture/trace" >"$fixture/out" 2>"$fixture/err"; then
        cat "$fixture/err" >&2
        return 1
    fi
    grep -Fxq 'grpc://127.0.0.1:19000' "$fixture/out"
    sort "$fixture/events" | cmp "$fixture/expected" -
    [[ $(grep -Fxc '127.0.0.1:19102' "$fixture/probes") == 2 ]]
    # Check the actual absolute deadline passed by the launcher. SECONDS
    # can tick once between establishing the deadline and the first wait.
    awk -v expected="$count" '
        $2 == "wait_ready" && $3 ~ /^forge-team-owner@[1-6]\.service$/ {
            if (NF != 5 || $5 !~ /^[0-9]+$/) exit 1
            if (++seen == 1) {
                clock = $1
                sub(/^\++/, "", clock)
                if (clock !~ /^[0-9]+$/ || $5 - clock < 29 || $5 - clock > 30) exit 1
                deadline = $5
            }
            if ($5 != deadline) exit 1
        }
        END { if (seen != expected) exit 1 }
    ' "$fixture/trace" || { echo 'owner waits did not share one 30-second deadline' >&2; return 1; }
}

rm -- "$fixture/extra"
mv "$state/extra.complete" "$fixture/complete"
cold_start 3
mv "$fixture/complete" "$state/extra.complete"
: >"$fixture/extra"
cold_start 6

# An already serving pool skips all owner waits, even with the extra target.
: >"$fixture/probes"
timeout -k 2s 12s "$entry" start
[[ ! -s $fixture/probes ]]
grep -Fxq 'immutable bootstrap fixture' "$state/quorum.conf"
printf 'large team owner readiness ordering passed\n'
