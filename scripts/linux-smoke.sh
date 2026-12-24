#!/usr/bin/env bash
set -euo pipefail
if (( $# > 1 )); then
  echo "usage: $0 [path-to-forge-service]" >&2
  exit 2
fi
root=$(mktemp -d)
pid=
cleanup() {
  if [[ -n "$pid" ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" || true; fi
  rm -rf -- "$root"
}
trap cleanup EXIT
if [[ $# == 1 ]]; then
  mkdir "$root/store"
  "$1" "$root/store" 0 > "$root/log" &
  transports=(grpc)
else
  node "$(dirname "$0")/../src/server.mjs" "$root/cache.db" 0 0 > "$root/log" &
  transports=(grpc http)
fi
pid=$!
cd "$root"
for i in {1..100}; do
  if [[ $# == 1 ]] && grep -Eq '^127\.0\.0\.1:[0-9]+$' log; then break; fi
  if grep -q 'grpc://' log && grep -q 'http://' log; then break; fi
  sleep .1
done
cat log
echo 'workspace(name="smoke")' > WORKSPACE
echo 'genrule(name="copy",srcs=["in"],outs=["out"],cmd="cp $< $@")' > BUILD
for transport in "${transports[@]}"; do
  if [[ $# == 1 ]]; then
    url="grpc://$(cat log)"
  else
    url=$(grep -oE "$transport://127.0.0.1:[0-9]+" log)
  fi
  node -e 'const b=Buffer.alloc(5242880); let s=Number(process.argv[1]);
    for(let i=0;i<b.length;i++){s=(Math.imul(s,1664525)+1013904223)>>>0;b[i]=s>>>24}
    process.stdout.write(b)' "$([[ $transport == grpc ]] && echo 42 || echo 43)" > in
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
