#!/usr/bin/env bash
set -euo pipefail
root=$(mktemp -d)
pid=
cleanup() {
  if [[ -n "$pid" ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" || true; fi
  rm -rf -- "$root"
}
trap cleanup EXIT
node server.mjs "$root/cache.db" 0 0 > "$root/log" &
pid=$!
cd "$root"
for i in {1..100}; do
  if grep -q 'grpc://' log && grep -q 'http://' log; then break; fi
  sleep .1
done
cat log
echo 'workspace(name="smoke")' > WORKSPACE
echo 'genrule(name="copy",srcs=["in"],outs=["out"],cmd="cp $< $@")' > BUILD
for transport in grpc http; do
  url=$(grep -oE "$transport://127.0.0.1:[0-9]+" log)
  head -c 5242880 /dev/urandom > in
  for pass in cold warm; do
    bazel --ignore_all_rc_files --batch --output_user_root="$root/u" --output_base="$root/$transport-$pass" build \
      --noenable_bzlmod --repository_disable_download --color=no --noshow_progress \
      --remote_cache="$url" --noexperimental_remote_cache_async //:copy 2>&1 | tee build.log
    cmp in bazel-bin/out
    if [[ $pass == warm ]]; then grep -q '1 remote cache hit' build.log
    elif grep -q 'remote cache hit' build.log; then exit 1; fi
  done
done
