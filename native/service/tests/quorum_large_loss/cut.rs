//! Read one independently authenticated, linearizable catalog snapshot.
use super::{Result, format, protocol::Blob, voters::Voters};
use serde_json::Value;
use std::collections::BTreeMap;

const CONFIG: &[u8] = b"/forge/v1/config";
const USAGE: &[u8] = b"/forge/v1/usage";
const DEBT: &[u8] = b"/forge/v1/debt";
const OBJECT: &[u8] = b"/forge/v1/b/";
const TICKET: &[u8] = b"/forge/v1/d/";
const ACTION: &[u8] = b"/forge/v1/a/";

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Row {
    created: i64,
    modified: i64,
    version: i64,
    bytes: Vec<u8>,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) struct Cut {
    pub(super) revision: i64,
    rows: BTreeMap<Vec<u8>, Row>,
}

fn positive(value: &Value) -> i64 {
    value
        .as_i64()
        .filter(|n| *n > 0)
        .expect("positive MVCC field")
}

fn key(prefix: &[u8], bytes: &[u8; 32], size: usize) -> Vec<u8> {
    [prefix, bytes, &(size as u64).to_be_bytes()].concat()
}

impl Cut {
    pub(super) fn read(voters: &Voters) -> Result<Self> {
        let page: Value = serde_json::from_slice(&voters.snapshot()?)?;
        let revision = positive(&page["header"]["revision"]);
        if let Some(more) = page.get("more") {
            assert_eq!(more.as_bool(), Some(false), "incomplete catalog cut");
        }
        let values = page["kvs"].as_array().expect("bounded catalog rows");
        assert!(values.len() < 12);
        assert_eq!(page["count"], values.len());
        let mut rows = BTreeMap::new();
        for value in values {
            let row = Row {
                created: positive(&value["create_revision"]),
                modified: positive(&value["mod_revision"]),
                version: positive(&value["version"]),
                bytes: format::base64(value["value"].as_str().unwrap(), 4096)?,
            };
            assert!(row.created <= row.modified && row.modified <= revision);
            let key = format::base64(value["key"].as_str().unwrap(), 64)?;
            assert!(rows.insert(key, row).is_none(), "duplicate catalog key");
        }
        Ok(Self { revision, rows })
    }

    pub(super) fn config(&self) -> &Row {
        &self.rows[CONFIG]
    }

    pub(super) fn check(
        &self,
        objects: &[&Blob],
        ticket: Option<&Blob>,
        actions: &[&Blob],
        bootstrap: &[u8],
    ) -> Result<()> {
        use sha2::{Digest as _, Sha256};
        assert_eq!(&self.config().bytes, bootstrap);
        assert_eq!(
            self.rows.len(),
            3 + objects.len() + actions.len() + usize::from(ticket.is_some())
        );
        let usage = format::payload(USAGE, &self.rows[USAGE].bytes)?;
        assert_eq!(usage.len(), 24);
        assert_eq!(usage[..8], (objects.len() as u64).to_be_bytes());
        assert_eq!(usage[8..16], (actions.len() as u64).to_be_bytes());
        assert_eq!(
            format::payload(DEBT, &self.rows[DEBT].bytes)?,
            (u64::from(ticket.is_some())).to_be_bytes()
        );
        let fingerprint = Sha256::digest(bootstrap);
        for blob in objects {
            let key = key(OBJECT, &blob.key, blob.size);
            let row = &self.rows[&key];
            assert_eq!(row.version, 1);
            assert_eq!(row.created, row.modified);
            assert_eq!(format::payload(&key, &row.bytes)?, &fingerprint[..]);
        }
        for action in actions {
            let key = key(ACTION, &action.key, action.size);
            let row = &self.rows[&key];
            assert_eq!(row.version, 1);
            assert!(!format::payload(&key, &row.bytes)?.is_empty());
        }
        if let Some(blob) = ticket {
            let key = key(TICKET, &blob.key, blob.size);
            let debt = &self.rows[&key];
            let receipt = self.receipt(blob);
            assert_eq!(debt.version, 1);
            assert_eq!(debt.created, receipt.created);
            assert_eq!(debt.modified, receipt.modified);
            assert_eq!(format::payload(&key, &debt.bytes)?, &fingerprint[..]);
        }
        Ok(())
    }

    pub(super) fn receipt(&self, blob: &Blob) -> &Row {
        &self.rows[&key(OBJECT, &blob.key, blob.size)]
    }

    pub(super) fn action(&self, blob: &Blob) -> &Row {
        &self.rows[&key(ACTION, &blob.key, blob.size)]
    }

    pub(super) fn publication_revision(&self, blob: &Blob) -> i64 {
        self.receipt(blob).created
    }
}
