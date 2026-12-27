#!/usr/bin/env bash
# Offline oracle tests. No services, signals or Bazel required.
set -euo pipefail
umask 077
here=$(cd -- "$(dirname -- "$0")" && pwd -P)
source "$here/rolling-traffic.sh"
dir=$(mktemp -d)
trap 'rm -rf -- "$dir"' EXIT

printf 'loss-healthy\tbegin\t120\nloss-healthy\tend\t150\nrefill\tbegin\t210\nrefill\tend\t250\n' >"$dir/marks"
# Fixed independently of the producer, including retry counts and bytes.
receipt='{"count":1,"first":17,"missing_records":0,"mode":"verify","port":19000,"refused_action_reads":0,"refused_action_updates":0,"refused_blob_writes":0,"refused_first":null,"retryable_presence_probes":0,"schema":"forge-quorum-probe-v1","verified_bytes":188805,"verified_records":1}'
{
    printf '1\t100\t110\tbaseline\tbaseline\t-\t-\t%s\n' "$receipt"
    printf '2\t121\t148\toutage\toutage\tloss-healthy:456:120\tloss-healthy:456:120\t%s\n' "$receipt"
    printf '3\t155\t161\tprepared\tprepared\t-\t-\t%s\n' "$receipt"
    printf '4\t166\t171\tmixed\tmixed\t-\t-\t%s\n' "$receipt"
    printf '5\t220\t240\tpromoted\tpromoted\trefill:457:210\trefill:457:210\t%s\n' "$receipt"
    printf '6\t260\t261\trefilled\trefilled\t-\t-\t%s\n' "$receipt"
} >"$dir/good"
rolling_traffic_audit "$dir/marks" "$dir/good" 19000 |
    grep -Fxq 'port=19000 verified_probes=6 outage_build_overlap=1 refill_build_overlap=1'

reject() {
    if rolling_traffic_audit "$1" "$2" "${3:-19000}" >"$dir/rejected.out" ||
        [[ -s $dir/rejected.out ]]; then
        printf 'Accepted invalid foreground evidence (%s, %s)\n' "${1##*/}" "${2##*/}" >&2
        exit 1
    fi
}
sed 's/188805/188804/' "$dir/good" >"$dir/wrong-bytes"
reject "$dir/marks" "$dir/wrong-bytes"
sed 's/probes":0/probes":1/' "$dir/good" >"$dir/retried"
reject "$dir/marks" "$dir/retried"
sed 's/^3.*//' "$dir/good" >"$dir/gap"
reject "$dir/marks" "$dir/gap"
sed $'s/220\t240/210\t240/' "$dir/good" >"$dir/boundary-only"
reject "$dir/marks" "$dir/boundary-only"
sed $'s/121\t148/121\t150/' "$dir/good" >"$dir/end-boundary"
reject "$dir/marks" "$dir/end-boundary"
sed $'s/^2\t/2e0\t/' "$dir/good" >"$dir/noncanonical-sequence"
reject "$dir/marks" "$dir/noncanonical-sequence"
sed $'s/\tprepared\tprepared/\toutage\tprepared/' "$dir/good" >"$dir/crossed"
reject "$dir/marks" "$dir/crossed"
sed $'s/refill:457:210\trefill:457:210/refill:457:210\trefill:458:211/' "$dir/good" >"$dir/changed-child"
reject "$dir/marks" "$dir/changed-child"
reject "$dir/marks" "$dir/good" 19001
cat "$dir/marks" "$dir/marks" >"$dir/repeated"
reject "$dir/repeated" "$dir/good"
for boundary in 1 2 3 4; do
    sed "${boundary}d" "$dir/marks" >"$dir/missing-$boundary"
    reject "$dir/missing-$boundary" "$dir/good"
done
: >"$dir/empty-marks"
reject "$dir/empty-marks" "$dir/good"
{ sed -n '2p' "$dir/marks"; sed -n '1p;3,4p' "$dir/marks"; } >"$dir/reordered"
reject "$dir/reordered" "$dir/good"
sed $'s/refill\tbegin\t210/refill\tbegin\t150/' "$dir/marks" >"$dir/tied"
reject "$dir/tied" "$dir/good"
sed $'s/loss-healthy\tbegin\t120/loss-healthy\tbegin\t-1/' "$dir/marks" >"$dir/bad-tick"
reject "$dir/bad-tick" "$dir/good"
printf 'rolling foreground evidence checks passed\n'
