# Accept paired weighted coverage after one edit

Use the existing [four-phase workspace rehearsal](README.md) to collect
`cold.json`, `warm.json`, `edit.json`, and `repeat.json`. Keep its
successful build and output-verification evidence. The cold phase records
local executions. The warm phase reads the original cache. The edit
changes two action identities, and the repeat reads the edited results.
For an offline replay of a trusted capture, keep the original build logs
and hash receipts alongside the execution logs.

Build `forge-service` and `bazel-evidence` from the same checkout. Set
`BIN` to their build output directory and `EVIDENCE_DIR` to the runner's
private evidence directory.

```bash
cargo build --offline --locked --jobs 1 --manifest-path native/service/Cargo.toml \
    --bin forge-service --example bazel-evidence
"$BIN/examples/bazel-evidence" workspace-paired "$BIN/forge-service" "$EVIDENCE_DIR"
```

The verifier checks the 13-action roster, outcomes and edit identities
before comparing reports. It stages the four logs and its controls in a
private temporary directory. It does not modify the original capture.
Each input is limited to 1 MiB. Each comparison has a 10-second execution
deadline and an 8 KiB report limit. The verifier checks every case in JSON
and in the offline `--html` view, including visible coverage, hit credit,
exclusions and the absence of billing claims. The command emits one
`forge-workspace-paired-acceptance-v1` JSON object after every case agrees
with the oracle.

Let `E` be eligible cold reference time and `M` the time of the
unchanged eligible actions. A valid capture has `0 < M < E`. Let `W`
be the positive duration of the unchanged action chosen for the controls.

| Case | Shared reference time | Paired hit time, baseline → candidate | Signed candidate delta |
| --- | --- | --- | --- |
| Cold to edit | `M` | `0 → M` | `M` |
| Edit to cold | `M` | `M → 0` | `−M` |
| Warm to edit and edit to repeat | `M` | `M → M` | `0` |
| Lost hit with a known local execution | `E` | `E → E − W` | `−W` |
| Missing hit marker or missing action row | `E − W` | `E − W → E − W` | `0` |
| Nonlocal reference or zero-duration local reference | `0` | `0 → 0` | `null` |

Raw remote hits can rise from 11 on edit to 13 on repeat while the paired
delta remains zero. The two edited action identities earn no paired credit.
The controls distinguish a known loss from incomplete evidence. A
missing hit marker is unknown and a missing action row is unmatched.
Both remove reference coverage while a known local execution keeps the
weight in the paired denominator and lowers hit weight.

Keep failed attempts, seeding and rollback outside the paired hit
comparison. Check admission, completed downloads, and spend using separate
evidence. A zero delta at partial coverage describes only the shared cohort.
