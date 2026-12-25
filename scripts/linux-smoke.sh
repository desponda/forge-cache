#!/usr/bin/env bash
set -euo pipefail

if (( $# < 1 || $# > 2 )) || [[ $# == 2 && ($2 != --frontend || $1 == --http) ]]; then
  echo "usage: $0 --http | PATH_TO_FORGE_SERVICE [--frontend]" >&2
  exit 2
fi
repo=$(cd -- "$(dirname -- "$0")/.." && pwd)
fixture=$(realpath -- "${FORGE_BAZEL_HTTP:-"$repo/native/target/debug/examples/bazel-http"}")
if [[ ! -x "$fixture" ]]; then
  echo "Build the bazel-http example or set FORGE_BAZEL_HTTP to its executable." >&2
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

ready() {
  local child=$1 log=$2 address
  for _ in {1..100}; do
    if kill -0 "$child" 2>/dev/null; then
      if [[ -s "$log" ]] && IFS= read -r address < "$log" \
        && [[ "$address" =~ ^127\.0\.0\.1:[1-9][0-9]{0,4}$ ]] \
        && (( ${address##*:} <= 65535 )); then
        printf '%s\n' "$address"
        return
      fi
    else
      break
    fi
    sleep .1
  done
  cat -- "$log" >&2
  echo 'cache did not announce a loopback address' >&2
  return 1
}

if [[ $1 == --http ]]; then
  "$fixture" > "$root/log" &
  pid=$!
  transport=http
else
  service=$(realpath -- "$1")
  mkdir "$root/store"
  if [[ $# == 2 ]]; then
    "$service" "$root/store" 0 > "$root/owner" &
    owner=$!
    owner_address=$(ready "$owner" "$root/owner")
    "$service" frontend "${owner_address##*:}" 0 > "$root/log" &
  else
    "$service" "$root/store" 0 > "$root/log" &
  fi
  pid=$!
  transport=grpc
fi

address=$(ready "$pid" "$root/log")
url="$transport://$address"
printf '%s\n' "$url"
cd -- "$root"
echo 'workspace(name="smoke")' > WORKSPACE
echo 'genrule(name="copy",srcs=["in"],outs=["out"],cmd="cp $< $@")' > BUILD
"$fixture" --payload "$transport" > in

for pass in cold warm edited; do
  echo "$transport $pass"
  if [[ $pass == edited ]]; then printf 'edited' >> in; fi
  timeout 120 bazel --ignore_all_rc_files --batch --output_user_root="$root/u" \
    --output_base="$root/$transport-$pass" build \
    --noenable_bzlmod --repository_disable_download --color=no --noshow_progress \
    --disk_cache= --remote_download_outputs=all \
    --remote_cache="$url" --noexperimental_remote_cache_async //:copy 2>&1 | tee build.log
  cmp in bazel-bin/out
  if [[ $pass == warm ]]; then
    grep -Eq '(^|[^0-9])1 remote cache hit\b' build.log
  else
    if grep -q 'remote cache hit' build.log; then exit 1; fi
    grep -Eq '(^|[^0-9])1 (linux-sandbox|processwrapper-sandbox|local)\b' build.log
  fi
done
