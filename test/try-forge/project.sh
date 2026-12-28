# Helpers sourced by smoke.sh. Keep the documentation as the command source.

project_blocks() (
    destination=$1
    mkdir "$destination"
    awk -v out="$destination" '
        BEGIN { names[1] = "settings"; names[2] = "functions"; names[3] = "seed"; names[4] = "warm" }
        FNR == 1 { if (code) exit 1; selected = 0; section = 0 }
        /^## / {
            selected = (FILENAME ~ /README\.md$/ && $0 == "## Cache your own project") ||
                       (FILENAME ~ /FIRST_BUILD\.md$/ && $0 == "## Cache a build from your project")
            local_build = FILENAME ~ /FIRST_BUILD\.md$/ && $0 == "## Build without Kiln"
        }
        !selected && !local_build { next }
        FILENAME ~ /README\.md$/ && index($0, "](docs/FIRST_BUILD.md#cache-a-build-from-your-project)") { link = 1 }
        /^```sh$/ {
            if (FILENAME ~ /README\.md$/) {
                if (++launches != 1) exit 1
                name = "launch"
            } else if (local_build) {
                if (++rollbacks != 1) exit 1
                name = "rollback"
            } else {
                if (++section > 4) exit 1
                name = names[section]
                builds++
            }
            code = 1
            next
        }
        /^```$/ && code { close(out "/" name); code = 0; next }
        code { print > (out "/" name) }
        END { if (!launches || !link || builds != 4 || rollbacks != 1 || code) exit 1 }
    ' "$repo/README.md" "$repo/docs/FIRST_BUILD.md" || {
        printf 'Expected the README launch, project guide link, four project blocks and local rollback block.\n' >&2
        exit 1
    }
    for block in launch settings functions seed warm rollback; do
        [ -s "$destination/$block" ] || exit 1
    done
    [ "$(cat "$destination/launch")" = './try-forge --new-cache "$HOME/forge-cache-data"' ] ||
        { printf 'The README fresh-cache invocation changed.\n' >&2; exit 1; }
)

real_project_quickstart() (
    fail() { printf 'project quickstart: %s\n' "$*" >&2; exit 1; }
    [ "$(uname -s)" = Linux ] || fail 'run the real check on Linux'
    case $1 in /*) ;; *) fail 'give the absolute path to standalone Bazel 7.6.1' ;; esac
    [ -f "$1" ] && [ -x "$1" ] || fail 'Bazel must be a regular executable'
    bazel=$(realpath -- "$1")
    magic=$(od -An -tx1 -N4 -- "$bazel" | tr -d '[:space:]')
    [ "$magic" = 7f454c46 ] && grep -aFq 'A-server.jar' "$bazel" ||
        fail 'expected a standalone Linux Bazel executable'
    for tool in bash setsid timeout; do
        command -v "$tool" >/dev/null || fail "missing tool: $tool"
    done

    umask 077
    run=$(mktemp -d "${TMPDIR:-/tmp}/forge-project-trial.XXXXXXXX")
    run=$(realpath -- "$run")
    launcher_pid=
    client_pid=
    group_live() { kill -0 "-$1" 2>/dev/null || kill -0 "$1" 2>/dev/null; }
    signal_group() { kill "-$1" "-$2" 2>/dev/null || kill "-$1" "$2" 2>/dev/null || :; }
    wait_group() (
        attempts=$2
        while group_live "$1"; do
            [ "$attempts" -gt 0 ] || exit 1
            attempts=$((attempts - 1))
            sleep .2
        done
    )
    cleanup() {
        rc=$?
        trap - 0
        trap '' HUP INT TERM
        for pid in "$client_pid" "$launcher_pid"; do
            if [ -n "$pid" ]; then signal_group TERM "$pid"; fi
        done
        for pid in "$client_pid" "$launcher_pid"; do
            [ -n "$pid" ] || continue
            if ! wait_group "$pid" 225; then
                rc=1
                signal_group KILL "$pid"
                wait_group "$pid" 15 || continue
            fi
            wait "$pid" 2>/dev/null || :
        done
        if [ "$rc" -eq 0 ]; then
            rm -rf -- "$run" || exit 1
        else
            printf 'Project quickstart evidence kept in %s\n' "$run" >&2
        fi
        exit "$rc"
    }
    trap cleanup 0
    trap 'exit 130' INT
    trap 'exit 143' TERM HUP

    : "${CARGO_HOME:=$HOME/.cargo}" "${RUSTUP_HOME:=$HOME/.rustup}"
    unset PROJECT_READ_ONLY PROJECT_LOCAL_ONLY
    export CARGO_HOME RUSTUP_HOME CARGO_NET_OFFLINE=true HOME="$run/home" TMPDIR="$run/tmp" LC_ALL=C
    mkdir "$HOME" "$TMPDIR" "$run/workspace"
    project_blocks "$run/doc"
    cp "$repo/test/bazel/bundle.bzl" "$run/workspace"
    cat >>"$run/workspace/bundle.bzl" <<'BZL'

def _project_pair(ctx):
    note = ctx.actions.declare_file("internal.txt")
    ctx.actions.write(note, "internal note outside the spawn log\n")
    return [DefaultInfo(files = depset([note], transitive = [ctx.attr.bundle[DefaultInfo].files]))]

project_pair = rule(implementation = _project_pair, attrs = {"bundle": attr.label()})
BZL
    {
        printf '%s\n' 'load(":bundle.bzl", "project_pair")'
        cat "$repo/test/bazel/BUILD.bazel"
        printf '%s\n' 'project_pair(name = "project_pair", bundle = ":admin")'
    } >"$run/workspace/BUILD.bazel"
    printf 'workspace(name = "bundle_fixture")\n' >"$run/workspace/WORKSPACE"
    for src in shared admin shop isolated; do
        printf '// %s version one\n' "$src" >"$run/workspace/$src.js"
    done
    printf '%s\n' 'build --noenable_bzlmod --repository_disable_download --jobs=1' \
        'build --remote_instance_name=team-builds --remote_cache_compression' \
        'build --remote_accept_cached=false --remote_upload_local_results=false' \
        'build --experimental_convenience_symlinks=ignore --symlink_prefix=ci-' >"$run/workspace/.bazelrc"
    printf '%s\n' '// shared version one' '// admin version one' >"$run/expected"
    printf '%s\n' 'internal note outside the spawn log' >"$run/expected-internal"
    # Matching bytes from a previous base must never satisfy this proof.
    mkdir "$run/stale-outputs"
    cp "$run/expected" "$run/stale-outputs/admin.bundle"
    ln -s "$run/stale-outputs" "$run/workspace/bazel-bin"
    export REAL_BAZEL="$bazel" BAZEL="$run/bazel-client" BAZEL_USER_ROOT="$run/bazel-user"
    cat >"$BAZEL" <<'BAZEL_WRAPPER'
#!/bin/sh
if [ "${PROJECT_READ_ONLY:-0}" = 1 ]; then
    disabled=0
    for arg do
        case $arg in
            --noremote_upload_local_results|--remote_upload_local_results=false) disabled=1 ;;
            --remote_upload_local_results|--remote_upload_local_results=true) disabled=0 ;;
        esac
    done
    [ "$disabled" = 1 ] || { printf 'The documented read-only build must disable uploads.\n' >&2; exit 1; }
fi
if [ "${PROJECT_LOCAL_ONLY:-0}" = 1 ]; then
    cache=unset
    for arg do
        case $arg in --remote_cache=*) cache=${arg#*=} ;; esac
    done
    [ -z "$cache" ] || { printf 'The documented rollback must clear the remote endpoint.\n' >&2; exit 1; }
fi
exec env -i PATH=/usr/bin:/bin LC_ALL=C HOME="$HOME" TMPDIR="$TMPDIR" \
    "$REAL_BAZEL" --nosystem_rc --nohome_rc --output_user_root="$BAZEL_USER_ROOT" \
    --host_jvm_args=-Xmx512m "$@"
BAZEL_WRAPPER
    chmod +x "$BAZEL"
    # Bazel 7 only recognizes --version before any startup flags.
    version=$(timeout -k 2 20 "$REAL_BAZEL" --version)
    [ "$version" = 'bazel 7.6.1' ] || fail 'expected Bazel 7.6.1'

    closed() {
        result=0
        details=$(timeout -k 1 2 bash -c ': >/dev/tcp/127.0.0.1/"$1"' bash "$1" 2>&1) || result=$?
        [ "$result" = 1 ] || fail "loopback port $1 must be closed"
        case $details in *'Connection refused'*) ;; *) fail "cannot confirm port $1 is closed" ;; esac
    }
    for port in 19092 19101 19102 19103; do closed "$port"; done
    [ ! -e "$HOME/forge-cache-data" ] || fail 'expected a new cache root'
    # exec keeps the documented launcher and its service in the tracked group.
    printf 'exec %s\n' "$(cat "$run/doc/launch")" >"$run/launch.sh"
    : >"$run/launch.out"
    (cd "$repo" && exec setsid sh "$run/launch.sh") >"$run/launch.out" 2>"$run/launch.err" &
    launcher_pid=$!
    attempts=1500
    until IFS= read -r ready <"$run/launch.out"; do
        kill -0 "$launcher_pid" 2>/dev/null && [ "$attempts" -gt 0 ] || fail 'launcher did not become ready'
        attempts=$((attempts - 1))
        sleep .2
    done
    case $ready in
        '127.0.0.1:19092 inventory=127.0.0.1:'*) inventory=${ready##*inventory=} ;;
        *) fail 'unexpected quickstart readiness line' ;;
    esac
    inventory_port=${inventory##*:}
    case $inventory_port in ''|*[!0-9]*) fail 'invalid inventory port' ;; esac
    [ "$inventory_port" -ge 1 ] && [ "$inventory_port" -le 65535 ] || fail 'inventory port out of range'
    [ "$(wc -l <"$run/launch.out")" -eq 1 ] && [ "$(cat "$run/launch.out")" = "$ready" ] ||
        fail 'expected one readiness line'
    [ "$(stat -c %a "$HOME/forge-cache-data")" = 700 ] || fail 'cache root is not private'
    sed -n 's/^  \(service=.*\)$/\1/p' "$run/launch.err" >"$run/service"
    [ "$(wc -l <"$run/service")" -eq 1 ] || fail 'expected one copyable service assignment'

    expected=$(sha256sum <"$run/expected")
    internal=$(sha256sum <"$run/expected-internal")
    [ "${expected%% *}" != "${internal%% *}" ] || fail 'fixture digests must differ'
    lookup() {
        timeout -k 1 5 bash -ec '
            exec 3<>/dev/tcp/127.0.0.1/"$1"
            printf "GET /lookup?hash=%s HTTP/1.1\r\nHost: 127.0.0.1:%s\r\nConnection: close\r\n\r\n" "$2" "$1" >&3
            head -c 65537 <&3
        ' bash "$inventory_port" "$2" >"$run/$1.html"
        [ "$(wc -c <"$run/$1.html")" -le 65536 ] &&
            head -n 1 "$run/$1.html" | tr -d '\r' | grep -Fxq 'HTTP/1.1 200 OK' ||
            fail "$1 inventory lookup did not return a bounded success response"
    }
    lookup before "${expected%% *}"
    grep -Fq 'No matching index entry' "$run/before.html" || fail 'digest present in fresh cache'

    # Source the posted settings and commands. Supply the values a reader
    # copies from the listener and the fixture target they choose.
    cat >"$run/client.sh" <<'CLIENT'
set -eu
run=$1
cd "$run/workspace"
if [ "${3:-}" != rollback ]; then . "$run/doc/settings"; fi
. "$run/service"
inventory=$2
target=//:project_pair
output=bazel-bin/admin.bundle
. "$run/doc/functions"
if [ "${3:-}" = rollback ]; then
    { IFS= read -r check && IFS= read -r seed_output; } <"$run/project-context"
    export PROJECT_READ_ONLY=1 PROJECT_LOCAL_ONLY=1
    . "$run/doc/rollback"
    cmp "$run/expected" "$local_output"
    exit
fi
. "$run/doc/seed"
cmp "$run/expected" "$seed_output"
printf '%s\n' "$check" "$seed_output" >"$run/project-context"
seed_internal=$(output=bazel-bin/internal.txt proof_output seed)
cmp "$run/expected-internal" "$seed_internal"
export PROJECT_READ_ONLY=1
. "$run/doc/warm" >"$run/warm.out"
cmp "$run/expected" "$(proof_output warm)"
output=bazel-bin/internal.txt
seed_output=$seed_internal
proof_hit unindexed >"$run/unindexed.out"
cmp "$run/expected-internal" "$(proof_output unindexed)"
CLIENT
    project_client() {
        phase=$1
        setsid timeout --foreground -k 5 180 sh "$run/client.sh" "$run" "$inventory" "$phase" \
            >"$run/client-$phase.out" 2>"$run/client-$phase.err" &
        client_pid=$!
        wait_group "$client_pid" 950 || fail "Bazel $phase client group did not exit"
        wait "$client_pid" || fail "documented Bazel $phase commands failed"
        client_pid=
    }
    project_client cache
    check_hit_link() {
        grep -Fx 'Before outcomes | remote hits: 0 | disk hits: 0 | local executions: 1 | remote executions: 0 | unknown outcomes: 0' "$run/$1.out"
        grep -Fx 'After outcomes | remote hits: 1 | disk hits: 0 | local executions: 0 | remote executions: 0 | unknown outcomes: 0' "$run/$1.out"
        [ "$(sed -n 's/^Confirm selected digest in inventory: //p' "$run/$1.out")" = \
            "http://$inventory/lookup?hash=$2" ] || fail 'unexpected inventory confirmation URL'
    }
    check_hit_link warm "${expected%% *}"
    check_hit_link unindexed "${internal%% *}"
    lookup after "${expected%% *}"
    size=$(wc -c <"$run/expected" | tr -d '[:space:]')
    grep -Fq 'Found in owner indexes' "$run/after.html" &&
        grep -Fq "${expected%% *}" "$run/after.html" &&
        grep -Fq "<dt>Indexed size</dt><dd>$size B</dd>" "$run/after.html" &&
        [ "$(grep -o 'class="state present">Indexed</span>' "$run/after.html" | wc -l)" -eq 3 ] ||
        fail 'lookup did not show three indexed copies'
    lookup unindexed "${internal%% *}"
    grep -Fq 'No matching index entry' "$run/unindexed.html" &&
        grep -Fq "${internal%% *}" "$run/unindexed.html" ||
        fail 'the internally generated fixture output must be absent from inventory'

    kill -TERM "$launcher_pid" || fail 'launcher exited before shutdown'
    wait_group "$launcher_pid" 225 || fail 'launcher did not shut down'
    wait "$launcher_pid" || fail 'launcher exited with an error'
    launcher_pid=
    for port in 19092 19101 19102 19103 "$inventory_port"; do closed "$port"; done
    project_client rollback
    cat "$run/client-rollback.out"
    printf 'Documented project quickstart passed with three indexed bundle copies, an unindexed internal output and a local rebuild after shutdown.\n'
)
