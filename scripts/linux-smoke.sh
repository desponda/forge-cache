#!/usr/bin/env bash
set -euo pipefail
# Give each background supervisor its own process group.
set -m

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

build_seconds=${FORGE_SMOKE_BUILD_SECONDS:-120}
if [[ ! "$build_seconds" =~ ^[1-9][0-9]{0,2}$ ]] || (( build_seconds > 120 )); then
  echo 'FORGE_SMOKE_BUILD_SECONDS must be an integer from 1 to 120' >&2
  exit 2
fi

root=$(mktemp -d)
pid=
owner=
build=
retain_root=false
launching=false
interrupted=0

interrupt() {
  if "$launching"; then interrupted=$1; else exit "$1"; fi
}

start_group() {
  local slot=$1 log=$2 status_file=$3
  shift 3
  launching=true
  (
    # The group leader stays alive even when its command exits, so any
    # lingering descendants still belong to an owned process group.
    set +m
    trap ':' TERM INT HUP
    result=0
    "$@" > "$log" || result=$?
    printf '%s\n' "$result" > "$status_file" || true
    while :; do sleep 1 || true; done
  ) &
  printf -v "$slot" '%s' "$!"
  launching=false
  if (( interrupted != 0 )); then exit "$interrupted"; fi
}

stop_groups() {
  local -a groups=()
  local group pending
  for group; do
    [[ -n "$group" ]] && groups+=("$group")
  done
  if (( ${#groups[@]} == 0 )); then return; fi
  for group in "${groups[@]}"; do
    kill -TERM -- "-$group" 2>/dev/null || true
  done
  sleep 1
  for group in "${groups[@]}"; do
    kill -KILL -- "-$group" 2>/dev/null || true
  done
  for _ in {1..20}; do
    pending=false
    for group in "${groups[@]}"; do
      if kill -0 "$group" 2>/dev/null; then pending=true; fi
    done
    if ! "$pending"; then
      for group in "${groups[@]}"; do wait "$group" 2>/dev/null || true; done
      return
    fi
    sleep .05
  done
  return 1
}

cleanup() {
  local result=$?
  trap - EXIT
  trap '' TERM INT HUP
  if ! stop_groups "$build" "$pid" "$owner" || "$retain_root"; then
    echo "Could not confirm smoke process exit. Preserved scratch at $root" >&2
    exit 1
  fi
  rm -rf -- "$root"
  exit "$result"
}
trap cleanup EXIT
trap 'interrupt 143' TERM
trap 'interrupt 130' INT
trap 'interrupt 129' HUP

ready() {
  local status_file=$1 log=$2 address
  for _ in {1..100}; do
    if [[ -s "$status_file" ]]; then break; fi
    if [[ -s "$log" ]] && IFS= read -r address < "$log" \
      && [[ "$address" =~ ^127\.0\.0\.1:[1-9][0-9]{0,4}$ ]] \
      && (( ${address##*:} <= 65535 )); then
      printf '%s\n' "$address"
      return
    fi
    sleep .1
  done
  cat -- "$log" >&2
  echo 'cache did not announce a loopback address' >&2
  return 1
}

if [[ $1 == --http ]]; then
  start_group pid "$root/log" "$root/serve.status" "$fixture"
  transport=http
else
  service=$(realpath -- "$1")
  mkdir "$root/store"
  if [[ $# == 2 ]]; then
    start_group owner "$root/owner" "$root/owner.status" "$service" "$root/store" 0
    owner_address=$(ready "$root/owner.status" "$root/owner")
    start_group pid "$root/log" "$root/serve.status" "$service" frontend "${owner_address##*:}" 0
  else
    start_group pid "$root/log" "$root/serve.status" "$service" "$root/store" 0
  fi
  transport=grpc
fi

address=$(ready "$root/serve.status" "$root/log")
url="$transport://$address"
printf '%s\n' "$url"
cd -- "$root"
echo 'workspace(name="smoke")' > WORKSPACE
echo 'genrule(name="copy",srcs=["in"],outs=["out"],cmd="cp $< $@")' > BUILD
"$fixture" --payload "$transport" > in

run_bazel() {
  # Keep Bazel and its children in the owned supervisor's group.
  timeout --foreground --kill-after=2s "${build_seconds}s" bazel "$@" 2>&1
}

for pass in cold warm edited; do
  echo "$transport $pass"
  if [[ $pass == edited ]]; then printf 'edited' >> in; fi
  status_file="$root/$pass.status"
  start_group build build.log "$status_file" run_bazel \
    --ignore_all_rc_files --batch --output_user_root="$root/u" \
    --output_base="$root/$transport-$pass" build \
    --noenable_bzlmod --repository_disable_download --color=no --noshow_progress \
    --disk_cache= --remote_download_outputs=all \
    --remote_cache="$url" --noexperimental_remote_cache_async //:copy
  deadline=$((SECONDS + build_seconds + 4))
  status=124
  while (( SECONDS < deadline )); do
    if [[ -s "$status_file" ]] && IFS= read -r finished < "$status_file"; then
      status=$finished
      break
    fi
    sleep .05
  done
  if ! stop_groups "$build"; then
    retain_root=true
    build=
    exit 1
  fi
  build=
  cat build.log
  if [[ "$status" != 0 ]]; then
    echo "Bazel $pass did not complete successfully (status $status)" >&2
    exit 1
  fi
  cmp in bazel-bin/out
  if [[ $pass == warm ]]; then
    grep -Eq '(^|[^0-9])1 remote cache hit\b' build.log
  else
    if grep -q 'remote cache hit' build.log; then exit 1; fi
    grep -Eq '(^|[^0-9])1 (linux-sandbox|processwrapper-sandbox|local)\b' build.log
  fi
done
