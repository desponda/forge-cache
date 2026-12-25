# Audit the quorum drill catalog

Build on Linux with the locked dependencies available. Run against the disposable drill after the 24 acknowledged records have been written and a majority has recovered. Supply the canonical file written by `quorum-init` and the full JSON result from one linearizable prefix read. Keep the endpoint and configuration file from the same drill.

```sh
cargo build --release --locked --offline --manifest-path native/service/Cargo.toml \
  --example quorum-audit
set -o pipefail
etcdctl --endpoints="http://127.0.0.1:$CATALOG_PORT" --command-timeout=5s \
  get /forge/v1/ --prefix --consistency=l -w=json |
  native/service/target/release/examples/quorum-audit "$CONFIG"
```

The expected corpus is records 0 through 23 from the v1 quorum probe. It has 72 nonempty blob keys, 24 action keys and two catalog metadata keys. The auditor checks the binary keys and their declared sizes, the canonical configuration and its cluster and voter IDs, the checksums and configuration fingerprint on each receipt, and exact canonical action payloads. It reconciles usage counts with the observed keys and the 5,620 logical action bytes. All keys must be unleased. Blob and configuration revisions must show one creation and no modification. A partial read, duplicate, unknown key or extra key fails the audit, including any key from the drill's rejected writes.

The executable consumes at most 128 KiB of JSON and a 4 KiB configuration file. It waits for stdin EOF and makes no requests or writes. Use the command deadline on the producer and require both processes to exit successfully. Its result describes a single catalog revision. The drill's separate replica and REAPI probes check stored payloads and availability.
