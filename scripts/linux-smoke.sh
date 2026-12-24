#!/usr/bin/env bash
set -euo pipefail
if (( $# > 2 )) || [[ $# == 2 && $2 != --frontend ]]; then
  echo "usage: $0 [path-to-forge-service [--frontend]]" >&2
  exit 2
fi
root=$(mktemp -d)
pid=
owner=
cleanup() {
  if [[ -n "$pid" ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" || true; fi
  if [[ -n "$owner" ]]; then kill "$owner" 2>/dev/null || true; wait "$owner" || true; fi
  rm -rf -- "$root"
}
trap cleanup EXIT
if [[ $# -ge 1 ]]; then
  mkdir "$root/store"
  if [[ $# == 2 ]]; then
    "$1" "$root/store" 0 > "$root/owner" &
    owner=$!
    for i in {1..100}; do
      if grep -Eq '^127\.0\.0\.1:[0-9]+$' "$root/owner"; then break; fi
      sleep .1
    done
    address=$(cat "$root/owner")
    [[ $address == 127.0.0.1:* ]]
    "$1" frontend "${address##*:}" 0 > "$root/log" &
  else
    "$1" "$root/store" 0 > "$root/log" &
  fi
  transports=(grpc)
else
  node "$(dirname "$0")/../src/server.mjs" "$root/cache.db" 0 0 > "$root/log" &
  transports=(grpc http)
fi
pid=$!
cd "$root"
for i in {1..100}; do
  if [[ $# -ge 1 ]] && grep -Eq '^127\.0\.0\.1:[0-9]+$' log; then break; fi
  if grep -q 'grpc://' log && grep -q 'http://' log; then break; fi
  sleep .1
done
cat log
echo 'workspace(name="smoke")' > WORKSPACE
echo 'genrule(name="copy",srcs=["in"],outs=["out"],cmd="cp $< $@")' > BUILD
for transport in "${transports[@]}"; do
  if [[ $# -ge 1 ]]; then
    url="grpc://$(cat log)"
  else
    url=$(grep -oE "$transport://127.0.0.1:[0-9]+" log)
  fi
  python3 - "$transport" > in <<'PYTHON'
import sys

state = {"grpc": 42, "http": 43}[sys.argv[1]]
data = bytearray(5 * 1024 * 1024)
for i in range(len(data)):
    state = (state * 1664525 + 1013904223) & 0xffffffff
    data[i] = state >> 24
sys.stdout.buffer.write(data)
PYTHON
  for pass in cold warm edited; do
    echo "$transport $pass"
    if [[ $pass == edited ]]; then printf 'edited' >> in; fi
    bazel --ignore_all_rc_files --batch --output_user_root="$root/u" --output_base="$root/$transport-$pass" build \
      --noenable_bzlmod --repository_disable_download --color=no --noshow_progress \
      --remote_cache="$url" --noexperimental_remote_cache_async //:copy 2>&1 | tee build.log
    cmp in bazel-bin/out
    if [[ $pass == warm ]]; then grep -q '1 remote cache hit' build.log
    else
      if grep -q 'remote cache hit' build.log; then exit 1; fi
      grep -Eq '1 (linux-sandbox|processwrapper-sandbox|local)' build.log
    fi
  done
done
