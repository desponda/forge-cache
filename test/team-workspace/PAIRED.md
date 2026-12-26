# Accept paired weighted coverage after one edit

Use the existing [four-phase workspace rehearsal](README.md) to collect
`cold.json`, `warm.json`, `edit.json`, and `repeat.json`. Keep its
successful build and output-verification evidence. The cold phase records
local executions, the warm phase reads the original cache, the edit
changes two action identities, and the repeat reads the edited results.
Use disposable stores and fresh output bases as in that rehearsal. For
an offline replay of a trusted capture, preserve the original build logs
and hash receipts alongside the execution logs.

Set `EVIDENCE_DIR` to the private evidence directory, `SERVICE` to the
absolute path of a `forge-service` build with
`explain --weighted-compare`, and `AUDITOR` to the absolute path of
`bazel-evidence`. The original `workspace-weighted` auditor supplies
independent expectations for each phase. The paired checks below test
the intersection and the sign of the delta.

```bash
(
    set -euo pipefail
    umask 077
    output=$(mktemp -d "${TMPDIR:-/tmp}/forge-paired-edit.XXXXXXXX")
    for phase in cold warm edit repeat; do
        file="$EVIDENCE_DIR/$phase.json"
        [[ -f "$file" && ! -L "$file" ]]
    done
    # Allow the auditor to stage each original receipt, up to its 1 MiB limit.
    ulimit -f 2048
    timeout -k 2s 90s "$AUDITOR" workspace-weighted "$SERVICE" \
        "$EVIDENCE_DIR" >"$output/oracle.json"

    pair() {
        timeout -k 2s 15s "$SERVICE" explain --weighted-compare \
            "$EVIDENCE_DIR/$2.json" "$EVIDENCE_DIR/$3.json" \
            "$EVIDENCE_DIR/$4.json" >"$output/$1.json"
    }
    pair cold-to-edit cold cold edit
    pair edit-to-cold cold edit cold
    pair warm-to-edit cold warm edit
    pair edit-to-repeat cold edit repeat
    pair no-local-reference warm edit repeat
    printf 'Paired results and oracle in %s\n' "$output"
)
```

Verify the following before accepting the drill. Read `E` from the
oracle's `cold-cold.reference.eligible_execution_ns` under `comparisons`.
Read `M` from `cold-edit.matched.reference_execution_ns` and `N` from
`cold-edit.matched.actions`. The oracle requires an eligible changed
action and an eligible unchanged action, so `0 < M < E`. Use the captured
durations for each run.

| Output | Shared cohort | Paired hit time, baseline → candidate | Signed candidate delta |
| --- | --- | --- | --- |
| `cold-to-edit.json` | `N` actions, `M` ns | `0 → M` | `M` ns |
| `edit-to-cold.json` | Same cohort | `M → 0` | `−M` ns |
| `warm-to-edit.json` | Same cohort | `M → M` | `0` |
| `edit-to-repeat.json` | Same cohort | `M → M` | `0` |
| `no-local-reference.json` | Zero eligible actions and zero paired actions | Zero recorded weight in both arms | `null` |

The first four reports must show paired reference coverage
`floor(M × 1,000,000 / E)` ppm. In the cold control, the losing arm has
`M` ns of paired non-remote-hit reference time. When the arms swap, their
per-arm observations and exclusions swap too. In edit versus repeat the raw
remote-hit count moves from 11 to 13. The two edited action identities earn
no paired credit even when they hit on repeat. Retain both sides' exclusion
counts and the unpaired eligible weight `E − M`. An empty reference makes
paired coverage and both paired hit rates `null`. In the oracle's
`cold-warm-unknown` control, the removed hit marker reduces coverage and
is an unknown outcome. It cannot be interpreted as a known miss.

This drill uses one local reference and one edit. The paired comparison
describes only verified action-hit records. A zero delta at partial coverage
does not establish that the whole build was unchanged. Keep failed attempts,
seeding and rollback outside the paired hit comparison. Review them
separately when investigating admission, downloads or spend.
