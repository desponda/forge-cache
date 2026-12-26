use super::{CAPTURE, process};
use serde_json::Value;
use std::{
    collections::BTreeMap,
    env, fs,
    path::{Path, PathBuf},
    process::Command,
    time::Duration,
};

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Entry {
    pub(super) mod_revision: i64,
    value: String,
}

pub(super) type Rows = BTreeMap<String, Entry>;

pub(super) struct Ledger {
    client: PathBuf,
    endpoint: String,
}

impl Ledger {
    pub(super) fn new(config: &Path) -> Self {
        let bytes = fs::read(config).unwrap();
        // The bootstrap layout starts with the magic, cluster ID, generation,
        // then ordered (voter ID, client port) pairs. Only the first is needed
        // for a linearizable read in this healthy catalog.
        assert!(bytes.starts_with(b"forge-catalog-config-2a\0"));
        let port = u16::from_le_bytes(bytes[48..50].try_into().unwrap());
        let client = env::var_os("FORGE_TEST_ETCDCTL").expect("local etcdctl");
        Self {
            client: PathBuf::from(client),
            endpoint: format!("--endpoints=http://127.0.0.1:{port}"),
        }
    }

    fn read(&self, flags: &[&str], key: &str) -> Vec<u8> {
        let reply = process::output(
            Command::new(&self.client)
                .env_clear()
                .args([
                    &self.endpoint,
                    "--dial-timeout=1s",
                    "--command-timeout=3s",
                    "get",
                    key,
                ])
                .args(flags),
            Duration::from_secs(4),
            CAPTURE,
        )
        .expect("bounded etcdctl read");
        assert!(
            reply.status.success(),
            "etcdctl read {key}: {}",
            String::from_utf8_lossy(&reply.stderr)
        );
        reply.stdout
    }

    fn rows(&self, prefix: &str) -> Rows {
        let reply = self.read(&["--prefix", "--write-out=json"], prefix);
        let reply = serde_json::from_slice::<Value>(&reply).unwrap();
        let rows = reply.get("kvs").map_or(&[][..], |rows| {
            rows.as_array().expect("etcd range rows").as_slice()
        });
        let count = rows.len();
        let map: Rows = rows
            .iter()
            .map(|row| {
                let revision = row["mod_revision"]
                    .as_i64()
                    .expect("etcd modification revision");
                assert!(revision > 0);
                (
                    row["key"].as_str().expect("etcd row key").to_owned(),
                    Entry {
                        mod_revision: revision,
                        value: row["value"].as_str().expect("etcd row value").to_owned(),
                    },
                )
            })
            .collect();
        assert_eq!(map.len(), count, "duplicate etcd keys in range response");
        map
    }

    pub(super) fn actions(&self) -> Rows {
        self.rows("/forge/v1/a/")
    }

    pub(super) fn receipts(&self) -> Rows {
        self.rows("/forge/v1/b/")
    }

    pub(super) fn usage(&self) -> [u64; 3] {
        let value = self.read(&["--print-value-only"], "/forge/v1/usage");
        // One format byte, a 32-byte seal and three big-endian counters.
        let encoded = value.strip_suffix(b"\n").expect("etcdctl value terminator");
        assert_eq!(encoded.len(), 57);
        assert_eq!(encoded[0], 1);
        std::array::from_fn(|i| {
            u64::from_be_bytes(encoded[33 + i * 8..41 + i * 8].try_into().unwrap())
        })
    }
}
