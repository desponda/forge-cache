//! Reuse guest-load-v1 records for destination loss during a weight-one append.
//! The runner owns process supervision and captures `quorum-status` with the
//! enrolled two-copy policy. This probe never stops an owner or changes CONFIG.
use super::{
    BYTES, Record, Result, Router, emit, failure, json,
    placement::Placement,
    router_ports,
    rpc::{Network, Owner},
    wire::google::bytestream::{
        QueryWriteStatusRequest, ReadRequest, WriteRequest, byte_stream_client::ByteStreamClient,
    },
};
use serde_json::Value;
use std::{
    fs::{self, File},
    io::Read,
    path::{Path, PathBuf},
    time::Duration,
};
use tokio::time::timeout;
use tonic::{Request, transport::Endpoint};

const USAGE: &str = "pending-loss trigger|continue|audit|final batch-first|stream-first|guest-batch-first|guest-stream-first ROUTER_A ROUTER_B BEFORE_STATUS [AFTER_STATUS]";
const SEED: u64 = 255;
const FIRST: u64 = 256;
const COUNT: usize = 6;
const SOURCE: [u16; 3] = [19101, 19102, 19103];
const TARGET: [u16; 3] = [19104, 19105, 19106];
const STATUS_LIMIT: usize = 4096;
const FRAME: usize = 64 << 10;
const CONNECTION: Duration = Duration::from_secs(4);
const RPC: Duration = Duration::from_secs(10);
const RUN_LIMIT: Duration = Duration::from_secs(90);

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Protocol {
    Batch,
    Stream,
}

impl Protocol {
    fn name(self) -> &'static str {
        match self {
            Self::Batch => "batch",
            Self::Stream => "stream",
        }
    }

    fn offset(self) -> usize {
        usize::from(self == Self::Stream)
    }
}

#[derive(Debug)]
enum Phase {
    Trigger,
    Continue(PathBuf),
    Audit(PathBuf),
    Final(PathBuf),
}

#[derive(Debug)]
pub(super) struct Options {
    ports: [u16; 2],
    first: Protocol,
    network: Network,
    before: PathBuf,
    phase: Phase,
}

impl Options {
    pub(super) fn parse(args: &[&str]) -> Result<Self> {
        let [phase, order, a, b, before, rest @ ..] = args else {
            return Err(failure(USAGE).into());
        };
        let (network, first) = match *order {
            "batch-first" => (Network::Loopback, Protocol::Batch),
            "stream-first" => (Network::Loopback, Protocol::Stream),
            #[cfg(feature = "guest-lab")]
            "guest-batch-first" => (Network::Guest, Protocol::Batch),
            #[cfg(feature = "guest-lab")]
            "guest-stream-first" => (Network::Guest, Protocol::Stream),
            _ => return Err(failure(USAGE).into()),
        };
        let phase = match (*phase, rest) {
            ("trigger", []) => Phase::Trigger,
            ("continue", [path]) if !path.is_empty() => Phase::Continue(PathBuf::from(*path)),
            ("audit", [path]) if !path.is_empty() => Phase::Audit(PathBuf::from(*path)),
            ("final", [path]) if !path.is_empty() => Phase::Final(PathBuf::from(*path)),
            _ => return Err(failure(USAGE).into()),
        };
        let ports = router_ports(a, b)?;
        if before.is_empty()
            || ports
                .iter()
                .any(|p| SOURCE.contains(p) || TARGET.contains(p) || (19201..=19203).contains(p))
        {
            return Err(failure(USAGE).into());
        }
        Ok(Self {
            ports,
            first,
            network,
            before: PathBuf::from(*before),
            phase,
        })
    }
}

fn status(path: &Path) -> Result<Value> {
    // The runner creates regular files in its private evidence directory.
    let info = fs::symlink_metadata(path)?;
    if !info.is_file() || info.len() > STATUS_LIMIT as u64 {
        return Err(failure("expected a bounded quorum-status receipt file").into());
    }
    let mut bytes = Vec::new();
    File::open(path)?
        .take(STATUS_LIMIT as u64 + 1)
        .read_to_end(&mut bytes)?;
    if bytes.len() > STATUS_LIMIT {
        return Err(failure("quorum-status receipt exceeds the capture limit").into());
    }
    parse_status(&bytes)
}

fn parse_status(bytes: &[u8]) -> Result<Value> {
    let json = bytes.strip_suffix(b"\n").unwrap_or(bytes);
    let parsed: Value = serde_json::from_slice(json)?;
    // The CLI emits compact serde_json. Round-trip to reject duplicate keys.
    if serde_json::to_vec(&parsed)?.as_slice() != json {
        return Err(failure("expected one compact quorum-status receipt").into());
    }
    Ok(parsed)
}

fn revision(status: &Value) -> Result<i64> {
    status["revision"]
        .as_i64()
        .filter(|&r| r > 0)
        .ok_or_else(|| failure("expected a positive CONFIG revision").into())
}

fn check_before(before: &Value) -> Result<i64> {
    let rev = revision(before)?;
    let expected = json!({
        "state": "copying", "revision": rev, "generation": 1, "groups": [SOURCE],
        "aborts": 0, "destination": TARGET, "weight": 1, "worker_revision": null,
        "repairs": 0, "acks": 2, "objects": 1, "actions": 1,
    });
    if before != &expected {
        return Err(failure(format!("unexpected pending placement: {before}")).into());
    }
    Ok(rev)
}

fn check_after(before: i64, after: &Value, objects: usize) -> Result<i64> {
    let rev = revision(after)?;
    let expected = json!({
        "state": "active", "revision": rev, "generation": 1, "groups": [SOURCE],
        "aborts": 1, "destination": null, "weight": null, "worker_revision": null,
        "repairs": 0, "acks": 2, "objects": objects, "actions": 1,
    });
    if rev <= before || after != &expected {
        return Err(failure(format!(
            "expected one abort on the original placement: {after}"
        ))
        .into());
    }
    Ok(rev)
}

fn check_committed(before: i64, committed: &Value) -> Result<i64> {
    let rev = revision(committed)?;
    let expected = json!({
        "state": "active", "revision": rev, "generation": 2, "groups": [SOURCE, TARGET],
        "aborts": 1, "destination": null, "weight": null, "worker_revision": null,
        "repairs": 0, "acks": 2, "objects": 1 + COUNT, "actions": 1,
    });
    if rev <= before || committed != &expected {
        return Err(failure(format!("unexpected committed placement: {committed}")).into());
    }
    Ok(rev)
}

fn cohort() -> Result<[Record; COUNT]> {
    let placement = Placement::new(1).map_err(failure)?;
    let records = std::array::from_fn(|offset| Record::new(FIRST + offset as u64));
    for (offset, record) in records.iter().enumerate() {
        if placement.group(&record.digest_bytes) != 1 {
            return Err(failure(format!(
                "ID {} must move during prepare",
                FIRST + offset as u64
            ))
            .into());
        }
    }
    Ok(records)
}

async fn stream_client(port: u16) -> Result<ByteStreamClient<tonic::transport::Channel>> {
    let endpoint =
        Endpoint::from_shared(format!("http://127.0.0.1:{port}"))?.connect_timeout(CONNECTION);
    let channel = timeout(CONNECTION, endpoint.connect()).await??;
    Ok(ByteStreamClient::new(channel)
        .max_encoding_message_size(FRAME + 4096)
        .max_decoding_message_size(BYTES + 4096))
}

async fn write_stream(
    client: &mut ByteStreamClient<tonic::transport::Channel>,
    record: &Record,
) -> Result<()> {
    let (first, second) = record.data.split_at(FRAME);
    let mut upload = Request::new(tokio_stream::iter([
        WriteRequest {
            resource_name: record.upload(),
            write_offset: 0,
            finish_write: false,
            data: first.to_vec(),
        },
        WriteRequest {
            resource_name: String::new(),
            write_offset: FRAME as i64,
            finish_write: true,
            data: second.to_vec(),
        },
    ]));
    upload.set_timeout(RPC);
    let result = timeout(RPC, client.write(upload)).await??;
    if result.get_ref().committed_size != record.digest.size_bytes {
        return Err(failure("ByteStream acknowledgement has the wrong committed size").into());
    }
    Ok(())
}

async fn verify_stream(
    client: &mut ByteStreamClient<tonic::transport::Channel>,
    record: &Record,
) -> Result<()> {
    let mut request = Request::new(ReadRequest {
        resource_name: format!("blobs/{}/{}", record.digest.hash, record.digest.size_bytes),
        read_offset: 0,
        read_limit: 0,
    });
    request.set_timeout(RPC);
    timeout(RPC, async {
        let mut body = client.read(request).await?.into_inner();
        let mut remaining = record.data.as_slice();
        while let Some(frame) = body.message().await? {
            if frame.data.is_empty() {
                return Err(failure("empty ByteStream read frame").into());
            }
            remaining = remaining
                .strip_prefix(frame.data.as_ref())
                .ok_or_else(|| failure("wrong or excess ByteStream read payload"))?;
        }
        if !remaining.is_empty() {
            return Err(failure("incomplete ByteStream read payload").into());
        }
        Ok(())
    })
    .await?
}

async fn verify_write_status(
    client: &mut ByteStreamClient<tonic::transport::Channel>,
    record: &Record,
) -> Result<()> {
    let mut request = Request::new(QueryWriteStatusRequest {
        resource_name: record.upload(),
    });
    request.set_timeout(RPC);
    let reply = timeout(RPC, client.query_write_status(request))
        .await??
        .into_inner();
    if !reply.complete || reply.committed_size != record.digest.size_bytes {
        return Err(failure(format!(
            "incomplete or mis-sized ByteStream status for {}",
            record.digest.hash
        ))
        .into());
    }
    Ok(())
}

async fn transfer(
    options: &Options,
    records: &[Record; COUNT],
    before: i64,
    active: Option<i64>,
) -> Result<()> {
    let [a, b] = options.ports;
    let (mut writer, mut reader, mut stream) =
        tokio::try_join!(Router::connect(a), Router::connect(b), stream_client(a))?;
    let seed = Record::new(SEED);
    let leading = options.first.offset();
    let mut writes = Vec::new();
    let mut missing = Vec::new();
    for (offset, record) in records.iter().enumerate() {
        if active.is_none() || offset != leading {
            missing.push(record.digest.clone());
        }
        if (active.is_none() && offset == leading) || (active.is_some() && offset != leading) {
            writes.push((offset, record));
        }
    }
    tokio::try_join!(
        writer.require_missing(&missing),
        reader.require_missing(&missing)
    )?;
    tokio::try_join!(writer.verify(&seed), reader.verify(&seed))?;

    for (offset, record) in &writes {
        let protocol = if offset.is_multiple_of(2) {
            Protocol::Batch
        } else {
            Protocol::Stream
        };
        let result = match protocol {
            Protocol::Batch => writer.write_blob(record).await,
            Protocol::Stream => write_stream(&mut stream, record).await,
        };
        result.map_err(|err| {
            failure(format!(
                "pending-loss {} write ID {}: {err}",
                protocol.name(),
                FIRST + *offset as u64
            ))
        })?;
    }
    let ids: Vec<_> = writes
        .iter()
        .map(|(offset, _)| FIRST + *offset as u64)
        .collect();
    emit(json!({
        "event": "summary", "mode": "pending-loss",
        "phase": if active.is_none() { "trigger" } else { "continue" },
        "router_ports": options.ports, "first_protocol": options.first.name(),
        "pending_revision": before, "active_revision": active, "acknowledged_ids": ids,
        "acknowledged": writes.len(), "acknowledged_bytes": writes.len() * BYTES, "passed": true,
    }))
}

async fn audit(
    options: &Options,
    records: &[Record; COUNT],
    before: i64,
    after: i64,
) -> Result<()> {
    let [a, b] = options.ports;
    let [p, q, r] = SOURCE;
    let (mut writer, mut reader, mut stream, mut first, mut second, mut third) = tokio::try_join!(
        Router::connect(a),
        Router::connect(b),
        stream_client(b),
        Owner::connect(p, options.network),
        Owner::connect(q, options.network),
        Owner::connect(r, options.network),
    )?;
    let pins = [first.identity(), second.identity(), third.identity()];
    if pins[0] == pins[1] || pins[0] == pins[2] || pins[1] == pins[2] {
        return Err(failure("source audit requires three distinct pinned identities").into());
    }
    let seed = Record::new(SEED);
    for (offset, record) in std::iter::once(&seed).chain(records).enumerate() {
        tokio::try_join!(
            first.verify(record),
            second.verify(record),
            third.verify(record)
        )
        .map_err(|err| {
            failure(format!(
                "pending-loss direct audit ID {}: {err}",
                SEED + offset as u64
            ))
        })?;
    }
    tokio::try_join!(writer.verify(&seed), reader.verify(&seed))?;
    for (offset, record) in std::iter::once(&seed).chain(records).enumerate() {
        verify_stream(&mut stream, record).await.map_err(|err| {
            failure(format!(
                "pending-loss secondary audit ID {}: {err}",
                SEED + offset as u64
            ))
        })?;
    }
    for record in records.iter().skip(Protocol::Stream.offset()).step_by(2) {
        verify_write_status(&mut stream, record)
            .await
            .map_err(|err| failure(format!("pending-loss secondary upload status: {err}")))?;
    }
    emit(json!({
        "event": "summary", "mode": "pending-loss", "phase": "audit",
        "router_ports": options.ports, "first_protocol": options.first.name(),
        "source_audit": options.network.direct_mode(),
        "pending_revision": before, "active_revision": after, "generation": 1,
        "aborts": 1, "acks": 2, "repairs": 0, "source_ports": SOURCE, "source_owner_ids": pins,
        "first": SEED, "count": 1 + COUNT, "source_copies": 3 * (1 + COUNT),
        "secondary_verified_bytes": (1 + COUNT) * BYTES, "passed": true,
    }))
}

async fn verify_committed_router(
    port: u16,
    records: &[Record; COUNT],
    seed: &Record,
) -> Result<()> {
    let mut stream = stream_client(port).await?;
    for (offset, record) in std::iter::once(seed).chain(records).enumerate() {
        verify_stream(&mut stream, record).await.map_err(|err| {
            failure(format!(
                "router {port} final read ID {}: {err}",
                SEED + offset as u64
            ))
        })?;
        // The status is digest-scoped. Include objects written through batch.
        verify_write_status(&mut stream, record)
            .await
            .map_err(|err| {
                failure(format!(
                    "router {port} final upload status ID {}: {err}",
                    SEED + offset as u64
                ))
            })?;
    }
    Ok(())
}

async fn verify_committed(
    options: &Options,
    records: &[Record; COUNT],
    before: i64,
    committed: i64,
) -> Result<()> {
    let [a, b] = options.ports;
    let seed = Record::new(SEED);
    tokio::try_join!(
        verify_committed_router(a, records, &seed),
        verify_committed_router(b, records, &seed),
    )?;
    let checks = options.ports.len() * (1 + COUNT);
    emit(json!({
        "event": "summary", "mode": "pending-loss", "phase": "final",
        "router_ports": options.ports, "first_protocol": options.first.name(),
        "pending_revision": before, "committed_revision": committed,
        "first": SEED, "count": 1 + COUNT, "verified_routes": checks,
        "verified_bytes": checks * BYTES, "verified_write_statuses": checks, "passed": true,
    }))
}

pub(super) async fn run(options: Options) -> Result<()> {
    let before = check_before(&status(&options.before)?)?;
    let records = cohort()?;
    timeout(RUN_LIMIT, async {
        match &options.phase {
            Phase::Trigger => transfer(&options, &records, before, None).await,
            Phase::Continue(path) => {
                let active = check_after(before, &status(path)?, 2)?;
                transfer(&options, &records, before, Some(active)).await
            }
            Phase::Audit(path) => {
                let after = check_after(before, &status(path)?, 1 + COUNT)?;
                audit(&options, &records, before, after).await
            }
            Phase::Final(path) => {
                let committed = check_committed(before, &status(path)?)?;
                verify_committed(&options, &records, before, committed).await
            }
        }
    })
    .await
    .map_err(|_| failure("pending-loss probe exceeded its 90-second workload deadline"))?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requires_an_exact_prepared_then_aborted_catalog() {
        let before = json!({
            "state":"copying", "revision":2, "generation":1, "groups":[[19101,19102,19103]],
            "aborts":0, "destination":[19104,19105,19106], "weight":1, "worker_revision":null,
            "repairs":0, "acks":2, "objects":1, "actions":1,
        });
        assert_eq!(check_before(&before).unwrap(), 2);
        let after = json!({
            "state":"active", "revision":4, "generation":1, "groups":[[19101,19102,19103]],
            "aborts":1, "destination":null, "weight":null, "worker_revision":null,
            "repairs":0, "acks":2, "objects":7, "actions":1,
        });
        assert_eq!(check_after(2, &after, 7).unwrap(), 4);
        assert!(check_after(2, &after, 2).is_err());
        let mut intermediate = after.clone();
        intermediate["objects"] = json!(2);
        assert_eq!(check_after(2, &intermediate, 2).unwrap(), 4);
        assert!(check_after(2, &intermediate, 7).is_err());
        for (field, value) in [
            ("revision", json!(2)),
            ("aborts", json!(2)),
            ("acks", json!(3)),
            ("generation", json!(2)),
            ("repairs", json!(1)),
            ("worker_revision", json!(3)),
            ("groups", json!([[19101, 19103, 19102]])),
            ("objects", json!(6)),
        ] {
            let mut wrong = after.clone();
            wrong[field] = value;
            assert!(check_after(2, &wrong, 7).is_err(), "accepted wrong {field}");
        }
    }

    #[test]
    fn requires_the_full_committed_catalog_after_retry() {
        let committed = json!({
            "aborts":1, "acks":2, "actions":1, "destination":null, "generation":2,
            "groups":[[19101,19102,19103],[19104,19105,19106]], "objects":7,
            "repairs":0, "revision":15, "state":"active", "weight":null, "worker_revision":null,
        });
        assert_eq!(check_committed(5, &committed).unwrap(), 15);
        assert!(check_committed(15, &committed).is_err());
        for (field, value) in [
            (
                "groups",
                json!([[19101, 19102, 19103], [19105, 19104, 19106]]),
            ),
            ("destination", json!([19104, 19105, 19106])),
            ("weight", json!(1)),
            ("worker_revision", json!(14)),
            ("repairs", json!(1)),
        ] {
            let mut wrong = committed.clone();
            wrong[field] = value;
            assert!(
                check_committed(5, &wrong).is_err(),
                "accepted wrong {field}"
            );
        }
        let mut missing = committed.clone();
        missing.as_object_mut().unwrap().remove("worker_revision");
        assert!(check_committed(5, &missing).is_err());
    }

    #[test]
    fn rejects_a_duplicate_status_field() {
        assert!(parse_status(br#"{"revision":5,"revision":15}"#).is_err());
        assert_eq!(
            parse_status(b"{\"revision\":15}\n").unwrap(),
            json!({"revision":15})
        );
    }

    #[test]
    fn accepts_only_the_fixed_workload_and_disjoint_router_ports() {
        assert!(cohort().is_ok());
        let parsed =
            Options::parse(&["trigger", "batch-first", "19000", "19001", "before"]).unwrap();
        assert_eq!(parsed.first, Protocol::Batch);
        assert!(matches!(parsed.phase, Phase::Trigger));
        for phase in ["continue", "audit", "final"] {
            assert!(
                Options::parse(&[phase, "stream-first", "19000", "19001", "before", "after"])
                    .is_ok()
            );
            assert!(Options::parse(&[phase, "stream-first", "19000", "19001", "before"]).is_err());
        }
        for args in [
            ["trigger", "batch-first", "19000", "19000", "before"],
            ["trigger", "stream-first", "19103", "19001", "before"],
            ["trigger", "batch-first", "19000", "19201", "before"],
            ["trigger", "unknown", "19000", "19001", "before"],
        ] {
            assert!(Options::parse(&args).is_err());
        }
        assert!(
            Options::parse(&[
                "trigger",
                "stream-first",
                "19000",
                "19001",
                "before",
                "after"
            ])
            .is_err()
        );
    }
}
