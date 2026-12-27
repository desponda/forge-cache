use super::{Blob, CALL, CAPTURE, Catalog, Command, Result, Value, process};
use sha2::{Digest as _, Sha256};
use std::collections::{BTreeMap, BTreeSet};

const RECEIPT: &[u8] = b"/forge/v1/b/";
const REPAIR: &[u8] = b"/forge/v1/d/";
const ACTION: &[u8] = b"/forge/v1/a/";

fn base64(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for part in bytes.chunks(3) {
        let [a, b, c] = std::array::from_fn(|i| usize::from(*part.get(i).unwrap_or(&0)));
        out.push(ALPHABET[a >> 2] as char);
        out.push(ALPHABET[(a & 3) << 4 | b >> 4] as char);
        out.push(if part.len() > 1 {
            ALPHABET[(b & 15) << 2 | c >> 6] as char
        } else {
            '='
        });
        out.push(if part.len() > 2 {
            ALPHABET[c & 63] as char
        } else {
            '='
        });
    }
    out
}

fn blob_key(prefix: &[u8], blob: &Blob) -> String {
    let hash = Sha256::digest(&blob.bytes);
    let size = (blob.bytes.len() as u64).to_be_bytes();
    base64(&[prefix, &hash[..], &size].concat())
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Cut {
    pub(crate) revision: i64,
    rows: BTreeMap<String, Value>,
}

impl Cut {
    pub(super) fn sample(catalog: &Catalog) -> Result<Self> {
        let mut command = Command::new(std::env::var_os("FORGE_TEST_ETCDCTL").unwrap());
        command.env_clear().args([
            &format!("--endpoints=http://127.0.0.1:{}", catalog.endpoints[0]),
            "--dial-timeout=1s",
            "--command-timeout=3s",
            "--write-out=json",
            "get",
            "/forge/v1/",
            "--prefix",
            "--limit=16",
        ]);
        let output = process::output(&mut command, CALL, CAPTURE)?;
        assert!(output.status.success(), "{output:?}");
        Self::parse(&output.stdout)
    }

    pub(crate) fn parse(bytes: &[u8]) -> Result<Self> {
        let page: Value = serde_json::from_slice(bytes)?;
        let revision = page["header"]["revision"]
            .as_i64()
            .filter(|n| *n > 0)
            .unwrap();
        let entries = page["kvs"].as_array().unwrap();
        if let Some(more) = page.get("more") {
            assert_eq!(more.as_bool(), Some(false), "incomplete catalog snapshot");
        }
        assert_eq!(page["count"], entries.len());
        let rows: BTreeMap<_, _> = entries
            .iter()
            .map(|row| (row["key"].as_str().unwrap().to_owned(), row.clone()))
            .collect();
        assert_eq!(rows.len(), entries.len());
        Ok(Self { revision, rows })
    }

    pub(crate) fn check(&self, live: &[&Blob], pending: &[&Blob], actions: usize) {
        let keys = |prefix: &[u8]| {
            let encoded = base64(prefix);
            self.rows
                .keys()
                .filter(|key| key.starts_with(&encoded))
                .cloned()
                .collect::<BTreeSet<_>>()
        };
        for (prefix, expected) in [(RECEIPT, live), (REPAIR, pending)] {
            assert_eq!(
                keys(prefix),
                expected
                    .iter()
                    .map(|blob| blob_key(prefix, blob))
                    .collect::<BTreeSet<_>>(),
            );
        }
        let action_rows: BTreeSet<String> = keys(ACTION);
        assert_eq!(action_rows.len(), actions);
    }

    pub(crate) fn receipt(&self, blob: &Blob) -> &Value {
        &self.rows[&blob_key(RECEIPT, blob)]
    }

    pub(crate) fn created(&self, blob: &Blob) -> i64 {
        let row = self.receipt(blob);
        let created = row["create_revision"].as_i64().filter(|n| *n > 0).unwrap();
        assert_eq!(row["mod_revision"], created);
        assert_eq!(row["version"], 1);
        assert!(created <= self.revision);
        created
    }

    pub(super) fn debt_revision(&self, blob: &Blob) -> i64 {
        self.rows[&blob_key(REPAIR, blob)]["mod_revision"]
            .as_i64()
            .unwrap()
    }
}

#[cfg(feature = "guest-lab")]
impl Cut {
    pub(crate) fn has_debt(&self) -> bool {
        let prefix = base64(REPAIR);
        self.rows.keys().any(|key| key.starts_with(&prefix))
    }

    pub(crate) fn confirm_new_ticket(&self, blob: &Blob, bootstrap: &[u8]) {
        let created = self.created(blob);
        let ticket = &self.rows[&blob_key(REPAIR, blob)];
        assert_eq!(ticket["create_revision"], created);
        assert_eq!(ticket["mod_revision"], created);
        assert_eq!(ticket["version"], 1);

        let hash: [u8; 32] = Sha256::digest(&blob.bytes).into();
        let key = [REPAIR, &hash, &(blob.bytes.len() as u64).to_be_bytes()].concat();
        let fingerprint: [u8; 32] = Sha256::digest(bootstrap).into();
        let mut seal = Sha256::new().chain_update(b"forge-catalog-record\0\x01");
        for field in [key.as_slice(), fingerprint.as_slice()] {
            seal.update((field.len() as u64).to_be_bytes());
            seal.update(field);
        }
        let checksum: [u8; 32] = seal.finalize().into();
        let value = [&[1][..], &checksum, &fingerprint].concat();
        assert_eq!(ticket["value"], base64(&value));
    }
}
