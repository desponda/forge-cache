#!/usr/bin/env bash
# Exercise only local synthetic children. No sockets, Bazel or service binary.
set -euo pipefail
here=$(cd -- "$(dirname -- "$0")" && pwd)
fixture=$(mktemp -d)

is_owned_live() {
  local pid=$1 marker=$2 args stat
  [[ "$pid" =~ ^[1-9][0-9]*$ ]] || return 1
  args=$(ps -o args= -p "$pid" 2>/dev/null) || return 1
  stat=$(ps -o stat= -p "$pid" 2>/dev/null) || return 1
  [[ "$args" == "$marker 60" && "$stat" != Z* ]]
}

cleanup() {
  local file child
  # On a failed assertion, stop only recorded synthetic children whose
  # command line still carries this fixture's unique marker.
  shopt -s nullglob
  for file in "$fixture"/*/children; do
    while IFS= read -r child; do
      if is_owned_live "$child" "forge-smoke-test:$file"; then
        kill -KILL "$child" 2>/dev/null || true
      fi
    done < "$file"
  done
  rm -rf -- "$fixture"
}
trap cleanup EXIT

mkdir "$fixture/bin"
cat > "$fixture/bin/stubborn" <<'STUB'
#!/usr/bin/env bash
trap '' TERM
printf '%s\n' "$$" >> "$FORGE_TEST_CHILDREN"
exec -a "forge-smoke-test:$FORGE_TEST_CHILDREN" sleep 60
STUB

cat > "$fixture/bin/start-stubborn" <<'STUB'
spawn_stubborn() {
  stubborn &
  local pid=$!
  for _ in {1..100}; do
    if grep -qFx "$pid" "$FORGE_TEST_CHILDREN" 2>/dev/null; then return; fi
    sleep .01
  done
  return 1
}
STUB

cat > "$fixture/bin/service" <<'STUB'
#!/usr/bin/env bash
set -eu
if [[ ${1:-} == --payload ]]; then
  printf 'synthetic input\n'
  exit 0
fi
source "$(dirname -- "$0")/start-stubborn"
spawn_stubborn
printf '127.0.0.1:19999\n'
exec stubborn
STUB

cat > "$fixture/bin/bazel" <<'STUB'
#!/usr/bin/env bash
set -eu
source "$(dirname -- "$0")/start-stubborn"
spawn_stubborn
if [[ "$FORGE_TEST_CASE" == hang ]]; then exec stubborn; fi
for arg in "$@"; do
  case "$arg" in --output_base=*) phase=${arg##*-} ;; esac
done
mkdir -p bazel-bin
cp in bazel-bin/out
if [[ "$phase" == warm ]]; then
  echo 'INFO: 1 remote cache hit'
else
  echo 'INFO: 1 local'
fi
STUB
chmod +x "$fixture"/bin/*

run_case() {
  local scenario=$1 case_dir="$fixture/$1" marker child code=0 count=0
  shift
  mkdir -p "$case_dir/tmp"
  marker="$case_dir/children"
  PATH="$fixture/bin:$PATH" TMPDIR="$case_dir/tmp" \
    FORGE_BAZEL_HTTP="$fixture/bin/service" FORGE_SMOKE_BUILD_SECONDS=1 \
    FORGE_TEST_CHILDREN="$marker" FORGE_TEST_CASE="$scenario" \
    timeout --kill-after=2s 25s bash "$here/linux-smoke.sh" "$@" \
    > "$case_dir/log" 2>&1 || code=$?
  if [[ "$scenario" == success ]]; then
    if [[ "$code" != 0 ]]; then cat "$case_dir/log" >&2; return 1; fi
    for phase in cold warm edited; do grep -q "^http $phase$" "$case_dir/log"; done
  else
    # A child deadline should fail the smoke before the outer watchdog.
    if [[ "$code" != 1 ]]; then cat "$case_dir/log" >&2; return 1; fi
    grep -q 'Bazel cold did not complete successfully' "$case_dir/log"
  fi
  while IFS= read -r child; do
    count=$((count + 1))
    if is_owned_live "$child" "forge-smoke-test:$marker"; then
      echo "$scenario left synthetic child $child running" >&2
      return 1
    fi
  done < "$marker"
  if [[ "$scenario" == success ]]; then [[ "$count" == 5 ]]; else [[ "$count" == 6 ]]; fi
  [[ -z $(find "$case_dir/tmp" -mindepth 1 -maxdepth 1 -print -quit) ]]
}

run_case success --http
run_case hang "$fixture/bin/service" --frontend
echo 'Linux smoke cleanup passed for normal exit and TERM-resistant hangs.'
