# Verification and benchmark protocol

## Existing baseline

On the REAPI branch use Linux x86-64, Node 24 and Bazel 7.6.1. The workflow pins the Linux Bazel binary by SHA-256.

    npm ci --ignore-scripts
    node --test
    node replay.mjs
    bash linux-smoke.sh

The replay compares SQLite database and WAL contents around verified reads. It cannot detect identical rewrites. The smoke test runs a 5 MiB fixture with separate Bazel output bases and checks both transports. On the original HTTP-only checkout use node --test and node replay.mjs without npm.

## M1 experiments to implement

Provide a single documented local command and a short CI mode. Generate fixtures from a fixed seed without network access. Include a versioned, small machine-readable result and a concise report. Keep large traces, databases and machine identifiers out of Git.

1. **Known answer.** Compare CDC and whole-object modes on the same 8 MiB payload, one-byte prefix edit, repeated content and unrelated pseudorandom objects. Verify every returned byte. Include tiny independent objects to expose chunk and index overhead.
2. **Pressure.** Warm to at least 90% of the payload cap. Ingest at least five times that cap while repeatedly requesting a fixed hot set. Replay identical ordered operations per policy. Track misses and actual rebuilds. Measure read-only and mixed phases separately.
3. **Independent accounting.** Derive live unique bytes from distinct reachable chunk IDs, including repeat references and AC replacements. Compare with the database and API at the same revision. Check failed writes, crash or rollback, reopening and stale action behavior.
4. **Real build.** Verify original cold, clean warm and edited builds over both protocols. Check cache evidence and bytes. Include compiler-produced artifacts when tools are available. Record toolchain versions.

## Reporting rules

Record Git SHA, dirty state, workload version, commands, seed, OS, CPU, RAM, filesystem, runtime, cache budget, concurrency, journal settings and warmup. Label shared cloud runners. Alternate comparison order, run at least five measured trials per variant outside CI, and publish all trials, median and range. For latency record the sample count, p50, p95 and p99. Flag insufficient samples. Do not compare independent machines as if paired.

| Measure | Definition |
| --- | --- |
| Deduplication savings | 1 minus unique live payload divided by live logical bytes at the same snapshot |
| Hit rate | Verified successful cache lookups divided by eligible lookups, split by CAS and AC |
| Refresh bytes | Payload bytes rewritten to retain an entry because it was read |
| Application write ratio | Measured application writes divided by new encoded payload admitted in the interval. Report raw bytes when denominator is zero. |
| Host writes | Isolated device counter delta with named counter and units. Report unavailable on shared hardware without attribution. |

Report insert, metadata, journal and maintenance writes separately where observable. Never sum overlapping layers. Explain how measurements are collected and what they omit. A noisy timing regression triggers investigation. Integrity violations, dangling references, quota violations and read refresh writes fail the run.
