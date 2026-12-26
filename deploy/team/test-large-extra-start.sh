#!/bin/bash
# Offline cold-start ordering test. No real services or sockets.
set -euo pipefail
[[ $(uname -s) == Linux && $EUID != 0 ]] || {
    echo 'run as an unprivileged Linux user' >&2
    exit 1
}
umask 077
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
            *' MESSAGE=127.0.0.1:1910'[456]' '*)
                [[ -f $FIXTURE/backend && ! -f $FIXTURE/pool ]]
                for arg do case $arg in MESSAGE=*) addr=${arg#MESSAGE=} ;; esac; done
                echo "$addr" >>"$FIXTURE/events"
                echo "$addr"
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
                    *Wants*) echo 'forge-team-extra.target' ;;
                    *) exit 1 ;;
                esac
                ;;
            is-active) [[ -f $FIXTURE/pool || ( $3 == forge-team-owner@*.service && -f $FIXTURE/backend ) ]] ;;
            start)
                case $2 in
                    forge-team-backend.target) : >"$FIXTURE/backend" ;;
                    forge-team-pool.service)
                        if [[ ! -f $FIXTURE/pool ]]; then
                            [[ $(cat "$FIXTURE/events") == $'127.0.0.1:19104\n127.0.0.1:19105\n127.0.0.1:19106' ]]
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
: >"$fixture/events"
mv "$state/extra.complete" "$fixture/complete"
rc=0
timeout -k 2s 12s "$entry" start >"$fixture/out" 2>"$fixture/err" || rc=$?
[[ $rc == 1 && ! -s $fixture/out && ! -e $fixture/backend && ! -e $fixture/pool ]]
grep -Fq 'enabled extra target has no complete large owner provision' "$fixture/err"
mv "$fixture/complete" "$state/extra.complete"

timeout -k 2s 12s "$entry" start
[[ -f $fixture/pool ]]
# An already serving pool skips waiting on extra owner units.
: >"$fixture/events"
timeout -k 2s 12s "$entry" start
[[ ! -s $fixture/events ]]
grep -Fxq 'immutable bootstrap fixture' "$state/quorum.conf"
printf 'large team extra cold-start ordering passed\n'
