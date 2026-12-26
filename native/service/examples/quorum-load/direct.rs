//! Direct strict readback of the restored member of initial group zero.
use super::{BATCH, BYTES, Blob, MAX_ITEMS, Result, VERSION, corpus, rpc};
use serde_json::{Value, json};
use std::{collections::HashSet, time::Duration};
use tonic::{Code, metadata::MetadataValue};

pub(super) const USAGE: &str = "quorum-load verify-restored-owner PORT PIN FIRST COUNT (equal initial two-group corpus, group 0)";
const LIMIT: Duration = Duration::from_secs(30);

pub(super) async fn run(args: &[String]) -> Result<Value> {
    let [port, pin, first, count] = args else {
        return Err(USAGE.into());
    };
    let port: u16 = port.parse()?;
    let first: u64 = first.parse()?;
    let count: usize = count.parse()?;
    if port == 0
        || !(1..=MAX_ITEMS).contains(&count)
        || first.checked_add(count as u64 - 1).is_none()
        || pin.len() != 64
        || !pin.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    {
        return Err(USAGE.into());
    }
    let pin = MetadataValue::try_from(pin.as_str())?;
    tokio::time::timeout(LIMIT, async {
        let ids: Vec<_> = corpus::affected_ids(first, count).collect();
        if ids.is_empty() {
            return Err("outage corpus has no keys assigned to group 0".into());
        }
        let channel = rpc::channel(port).await?;
        let mut seen = HashSet::with_capacity(ids.len());
        for batch in ids.chunks(BATCH) {
            let blobs: Vec<_> = batch.iter().map(|&id| Blob::new(id)).collect();
            if !blobs
                .iter()
                .all(|blob| seen.insert(blob.digest.hash.clone()))
            {
                return Err("duplicate digest in restored-member audit".into());
            }
            let refs: Vec<_> = blobs.iter().collect();
            let reply = rpc::read_pinned(channel.clone(), &refs, &pin).await;
            if let Some(reason) = reply.fatal {
                return Err(format!(
                    "restored owner {port}, batch starting with ID {}: {reason}",
                    batch[0]
                )
                .into());
            }
            if reply.transport != Code::Ok
                || !reply.items.is_some_and(|items| {
                    items.len() == batch.len() && items.iter().all(|&code| code == Code::Ok)
                })
            {
                return Err(format!(
                    "restored owner {port}, batch starting with ID {}: incomplete readback ({})",
                    batch[0], reply.transport
                )
                .into());
            }
        }
        Ok(json!({
            "schema": "forge-quorum-restored-owner-v1",
            "corpus": VERSION,
            "port": port,
            "group": 0,
            "first": first,
            "count": count,
            "verified_ids": ids,
            "verified_items": seen.len(),
            "verified_bytes": seen.len() * BYTES,
            "passed": true,
        }))
    })
    .await
    .map_err(|_| "30-second direct restored-owner readback deadline")?
}
