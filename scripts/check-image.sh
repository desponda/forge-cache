#!/usr/bin/env bash
# Test a locally built image without publishing ports or contacting a cluster.
set -euo pipefail
image=${1:-forge-cache:rust-dev}
options=(--pull never --network none --rm --read-only --cap-drop ALL --security-opt no-new-privileges)
if docker run "${options[@]}" "$image" forge-service check; then
    echo "readiness succeeded without a listener" >&2
    exit 1
else
    [[ $? == 1 ]]
fi
id=$(docker run -d "${options[@]}" --tmpfs /data:rw,noexec,nosuid,nodev,size=64m,uid=1000,gid=1000,mode=0700 "$image")
trap 'docker stop -t 2 "$id" >/dev/null || true' EXIT
for attempt in {1..50}; do
    if docker exec "$id" forge-service check 2>/dev/null; then break; fi
    sleep 0.1
done
docker exec "$id" forge-service check
docker logs "$id" | grep -Fx '127.0.0.1:9092'
docker exec "$id" /bin/sh -ec '
    test "$(id -u):$(id -g)" = 1000:1000
    test -s /data/index.v1.redb
    test -f /data/payload.v1.seg
    test ! -e /run/secrets/cargo_ca
    for tool in node cargo sqlite3; do
        if command -v "$tool"; then exit 1; fi
    done
'
