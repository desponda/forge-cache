//! A bounded raw voter witness for CONFIG, the copy claim and immutable data.
use super::{Blob, CAPTURE, MAX_CONFIG, Result, Value, Voters, format};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;

const CONFIG: &[u8] = b"/forge/v1/config";
const USAGE: &[u8] = b"/forge/v1/usage";
const DEBT: &[u8] = b"/forge/v1/debt";
const WORKER: &[u8] = b"/forge/v1/worker";
const OBJECT: &[u8] = b"/forge/v1/b/";

#[derive(Debug, PartialEq, Eq)]
struct Row {
    created: i64,
    modified: i64,
    version: i64,
    data: Vec<u8>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Cut {
    revision: i64,
    rows: BTreeMap<Vec<u8>, Row>,
}

fn positive(value: &Value) -> i64 {
    value
        .as_i64()
        .filter(|n| *n > 0)
        .expect("positive voter revision")
}

fn key(blob: &Blob) -> Vec<u8> {
    [OBJECT, &blob.key, &(blob.size as u64).to_be_bytes()].concat()
}

impl Cut {
    pub(super) fn read(voters: &Voters) -> Result<Self> {
        let data = voters.snapshot()?;
        assert!(data.len() <= CAPTURE);
        let page: Value = serde_json::from_slice(&data)?;
        let revision = positive(&page["header"]["revision"]);
        if let Some(more) = page.get("more") {
            assert_eq!(more, false, "unexpected continuation in disposable catalog");
        }
        let entries = page["kvs"].as_array().expect("bounded voter catalog");
        assert_eq!(page["count"], entries.len());
        assert!(entries.len() < 12);
        let mut rows = BTreeMap::new();
        for entry in entries {
            let key = format::base64(entry["key"].as_str().unwrap(), 64)?;
            let row = Row {
                created: positive(&entry["create_revision"]),
                modified: positive(&entry["mod_revision"]),
                version: positive(&entry["version"]),
                data: format::base64(entry["value"].as_str().unwrap(), MAX_CONFIG)?,
            };
            assert!(row.created <= row.modified && row.modified <= revision);
            assert!(rows.insert(key, row).is_none(), "duplicate voter key");
        }
        Ok(Self { revision, rows })
    }

    pub(super) fn seed(
        &self,
        bootstrap: &[u8],
        config_revision: i64,
        blobs: &[&Blob],
    ) -> Result<()> {
        self.configuration(config_revision, config_revision, 1);
        assert_eq!(self.rows[CONFIG].data, bootstrap);
        assert_eq!(self.rows.len(), blobs.len() + 3);
        let usage = format::payload(USAGE, &self.rows[USAGE].data)?;
        let mut expected = [0; 24];
        expected[..8].copy_from_slice(&(blobs.len() as u64).to_be_bytes());
        assert_eq!(usage, expected);
        assert_eq!(format::payload(DEBT, &self.rows[DEBT].data)?, [0; 8]);
        let fingerprint: [u8; 32] = Sha256::digest(bootstrap).into();
        for blob in blobs {
            let key = key(blob);
            let row = &self.rows[&key];
            assert_eq!(row.version, 1);
            assert_eq!(row.created, row.modified);
            assert!(row.created > config_revision);
            assert_eq!(format::payload(&key, &row.data)?, fingerprint);
        }
        Ok(())
    }

    pub(super) fn configuration(&self, origin: i64, revision: i64, version: i64) {
        let row = &self.rows[CONFIG];
        assert_eq!(
            (row.created, row.modified, row.version),
            (origin, revision, version)
        );
    }

    pub(super) fn unchanged_data(&self, seed: &Self) {
        for (key, row) in &seed.rows {
            if key.as_slice() != CONFIG {
                assert_eq!(&self.rows[key], row, "mutation outside the copy state");
            }
        }
        assert_eq!(
            self.rows.len(),
            seed.rows.len() + usize::from(self.rows.contains_key(WORKER))
        );
        for key in self.rows.keys() {
            assert!(seed.rows.contains_key(key) || key.as_slice() == WORKER);
        }
    }

    pub(super) fn worker(
        &self,
        bootstrap: &[u8],
        placement: i64,
        previous: i64,
        claimed: i64,
        version: i64,
    ) -> Result<()> {
        let row = &self.rows[WORKER];
        assert_eq!((row.modified, row.version), (claimed, version));
        let origin = if previous == 0 { claimed } else { previous };
        assert_eq!(row.created, origin);
        let fingerprint: [u8; 32] = Sha256::digest(bootstrap).into();
        let expected = [
            fingerprint.as_slice(),
            &placement.to_be_bytes(),
            &previous.to_be_bytes(),
        ]
        .concat();
        assert_eq!(format::payload(WORKER, &row.data)?, expected);
        Ok(())
    }

    pub(super) fn same_worker(&self, previous: &Self) {
        assert_eq!(self.rows.get(WORKER), previous.rows.get(WORKER));
    }

    pub(super) fn last_claim(&self) -> i64 {
        self.rows[WORKER].modified
    }
}
