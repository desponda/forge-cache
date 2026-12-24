//! Compare replicas by verifying their complete payloads independently.
use super::{
    reconcile::{ReplicaWalk, pace, replica_page},
    stream::read_peer,
};
use serde_json::{Value, json};
use std::{
    error::Error,
    io::{self, Write},
    time::Duration,
};
use tonic::Code;

type Result<T> = std::result::Result<T, Box<dyn Error>>;
const DEADLINE: Duration = Duration::from_secs(45);

#[derive(Default)]
struct ReplicaCounts {
    verified: usize,
    missing: usize,
    corrupt: usize,
}

pub(crate) async fn scrub(
    dir: &str,
    generation: u64,
    group: usize,
    budget: usize,
    cursor: &str,
) -> Result<()> {
    let report = tokio::time::timeout(DEADLINE, compare(dir, generation, group, budget, cursor))
        .await
        .map_err(|_| format!("scrub deadline exceeded for group {group}"))??;
    writeln!(io::stdout().lock(), "{report}")?;
    Ok(())
}

async fn compare(
    dir: &str,
    generation: u64,
    group: usize,
    budget: usize,
    cursor: &str,
) -> Result<Value> {
    let page = replica_page(ReplicaWalk::Scrub, dir, generation, group, budget, cursor).await?;
    let mut counts: [ReplicaCounts; 3] = std::array::from_fn(|_| ReplicaCounts::default());
    let mut findings = Vec::new();
    let mut bytes = Vec::new();
    for &(key, size) in &page.rows.current {
        pace(size).await;
        bytes.clear();
        bytes.reserve_exact(size as usize);
        let mut missing_ports = Vec::new();
        let mut corrupt_ports = Vec::new();
        for ((peer, port), count) in page.peers.iter().zip(page.ports).zip(&mut counts) {
            match read_peer(peer, key, size, &mut bytes).await {
                Ok(()) => count.verified += 1,
                Err(error) if error.code() == Code::NotFound => {
                    count.missing += 1;
                    missing_ports.push(port);
                }
                Err(error) if error.code() == Code::DataLoss => {
                    count.corrupt += 1;
                    corrupt_ports.push(port);
                }
                Err(error) => {
                    // A failed RPC cannot establish that a copy is missing or corrupt.
                    return Err(format!(
                        "scrub read RPC failed for group {group} port {port}: {:?}",
                        error.code()
                    )
                    .into());
                }
            }
        }
        if !missing_ports.is_empty() || !corrupt_ports.is_empty() {
            findings.push(json!({
                "hash": format!("{:x}", sha2::digest::Output::<sha2::Sha256>::from(key)),
                "size": size, "missing_ports": missing_ports, "corrupt_ports": corrupt_ports,
            }));
        }
    }
    let replicas: Vec<_> = page.ports.into_iter().zip(counts).map(|(port, count)| json!({
        "port": port, "verified": count.verified, "missing": count.missing, "corrupt": count.corrupt,
    })).collect();
    Ok(json!({
        "version": 1, "generation": generation.to_string(), "group": group,
        "scanned": page.rows.scanned, "checked": page.rows.current.len(),
        "historical": page.rows.scanned - page.rows.current.len(),
        "logical_bytes": page.rows.logical_bytes, "replicas": replicas,
        "findings": findings, "next_cursor": page.rows.next_cursor,
    }))
}
