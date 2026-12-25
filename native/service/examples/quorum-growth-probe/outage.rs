//! Fixed two-lane publication and cross-router readback after an equal-weight append.
use super::{BYTES, Record, Result, Router, emit, failure, json, micros, placement::Placement};
use std::{
    ops::Range,
    time::{Duration, Instant},
};

const FIRST: u64 = 256;
const COUNT: usize = 8;
const WEIGHTS: [u16; 2] = [1, 1];
const EXPECTED_GROUPS: [usize; COUNT] = [1, 1, 1, 1, 1, 1, 0, 0];
const LIMIT: Duration = Duration::from_secs(90);

fn cohort() -> Result<[Record; COUNT]> {
    let placement = Placement::new(WEIGHTS[1]).map_err(failure)?;
    let records = std::array::from_fn(|at| Record::new(FIRST + at as u64));
    for (at, (record, expected)) in records.iter().zip(EXPECTED_GROUPS).enumerate() {
        let actual = placement.group(&record.digest_bytes);
        if actual != expected {
            return Err(failure(format!(
                "outage ID {} expected group {expected}, oracle returned {actual}",
                FIRST + at as u64
            ))
            .into());
        }
    }
    Ok(records)
}

async fn precheck(
    router: &mut Router,
    digests: &[super::api::Digest],
    records: &[Record],
) -> Result<()> {
    router.require_missing(digests).await?;
    for (at, record) in records.iter().enumerate() {
        router
            .require_action_missing(record)
            .await
            .map_err(|err| failure(format!("outage precheck ID {}: {err}", FIRST + at as u64)))?;
    }
    Ok(())
}

pub(super) async fn run(ports: [u16; 2]) -> Result<()> {
    tokio::time::timeout(LIMIT, exercise(ports))
        .await
        .map_err(|_| failure("outage probe exceeded its 90-second workload deadline"))?
}

async fn exercise(ports: [u16; 2]) -> Result<()> {
    let started = Instant::now();
    let records = cohort()?;
    let digests: Vec<_> = records.iter().map(|record| record.digest.clone()).collect();
    let [port_a, port_b] = ports;
    let (mut a, mut b) = tokio::try_join!(Router::connect(port_a), Router::connect(port_b))?;
    tokio::try_join!(
        precheck(&mut a, &digests, &records),
        precheck(&mut b, &digests, &records),
    )?;

    // Do not cancel the other in-flight lane on the first failure. It can
    // still collect and flush a positive acknowledgement from its router.
    let (even, odd) = tokio::join!(
        lane(
            [a.clone(), b.clone()],
            [port_a, port_b],
            0,
            &records,
            started
        ),
        lane([b, a], [port_b, port_a], 1, &records, started),
    );
    let windows = [even?, odd?];
    let overlap = first_write_overlap(&windows)?;
    emit(json!({
        "event": "summary",
        "mode": "outage",
        "first": FIRST,
        "count": COUNT,
        "ports": ports,
        "weights": WEIGHTS,
        "group_counts": [2, 6],
        "cas_acknowledged": COUNT,
        "actions_acknowledged": COUNT,
        "verified_items": COUNT,
        "verified_routes": COUNT,
        "verified_bytes": COUNT * BYTES,
        "first_write_start_us": windows.each_ref().map(|window| window.start.as_micros() as u64),
        "first_cas_ack_us": windows.each_ref().map(|window| window.end.as_micros() as u64),
        "first_write_overlap_us": overlap.as_micros() as u64,
        "elapsed_us": micros(started),
        "passed": true,
    }))
}

fn first_write_overlap(windows: &[Range<Duration>; 2]) -> Result<Duration> {
    let start = windows[0].start.max(windows[1].start);
    let end = windows[0].end.min(windows[1].end);
    end.checked_sub(start)
        .filter(|duration| duration.as_micros() > 0)
        .ok_or_else(|| failure("both outage lanes must start before the first CAS reply").into())
}

async fn lane(
    [mut writer, mut reader]: [Router; 2],
    [write_port, read_port]: [u16; 2],
    parity: usize,
    records: &[Record; COUNT],
    started: Instant,
) -> Result<Range<Duration>> {
    let mut first_write = None;
    for (at, record) in records.iter().enumerate().skip(parity).step_by(2) {
        let id = FIRST + at as u64;
        let mut row = json!({
            "event": "outage_begin",
            "mode": "outage",
            "id": id,
            "expected_group": EXPECTED_GROUPS[at],
            "write_port": write_port,
            "read_port": read_port,
            "sha256": record.digest.hash,
            "action_sha256": record.action.hash,
            "size_bytes": record.digest.size_bytes,
            "begin_us": micros(started),
        });
        emit(row.clone())?;
        let write_start = started.elapsed();
        writer
            .write_blob(record)
            .await
            .map_err(|err| failure(format!("outage ID {id} CAS publication: {err}")))?;
        let cas_ack = started.elapsed();
        first_write.get_or_insert(write_start..cas_ack);
        row["event"] = json!("outage_cas_ack");
        row["write_start_us"] = json!(write_start.as_micros() as u64);
        row["cas_ack_us"] = json!(cas_ack.as_micros() as u64);
        emit(row.clone())?;

        writer
            .write_action(record)
            .await
            .map_err(|err| failure(format!("outage ID {id} action publication: {err}")))?;
        row["event"] = json!("outage_action_ack");
        row["action_ack_us"] = json!(micros(started));
        emit(row.clone())?;

        reader
            .verify(record)
            .await
            .map_err(|err| failure(format!("outage ID {id} cross-router readback: {err}")))?;
        row["event"] = json!("outage_verified");
        row["verified_us"] = json!(micros(started));
        emit(row)?;
    }
    first_write.ok_or_else(|| failure("empty outage lane").into())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outage_cohort_matches_independent_equal_weight_vectors() {
        let records = cohort().unwrap();
        // Guest-load-v1 SHA-256 values and group membership from an
        // independent corpus replay and full sort of the 65,536 bucket ranks.
        let expected = [
            (
                "45f2a87ec942aed73678caca327402cfc9674989df3abd1fa6dcb02abf376cd3",
                1,
            ),
            (
                "c9314b1e2f0a13348f9675b4aed0b384094c56f68e61a37dd9d2574272be1227",
                1,
            ),
            (
                "e3f2408a335014f5fedb5a48a142ac555dd5a31c3c2c5ea9d9d9e00fa2316eee",
                1,
            ),
            (
                "e950c6089665acf1f65ec77e5ea3718b252f294cd14511f9aea1d422a69c6157",
                1,
            ),
            (
                "b1729ece51b2ff46d6284e00e66f130d16dfcd83662b39e097d130813c402621",
                1,
            ),
            (
                "70264fd68ecceef4a6279a9f6b2674833e120f3c4ceae514d724b5fd818d060e",
                1,
            ),
            (
                "49d9f86c97f3e6b060a43908470d6c74b93e7bddad1859b796be274f16bf4fbe",
                0,
            ),
            (
                "a4cfd219936e9cc1d951f8c0eae0a9edc43fc3a53c42d8ed1575a0e27f1b58b9",
                0,
            ),
        ];
        for ((record, group), (expected_digest, expected_group)) in
            records.iter().zip(EXPECTED_GROUPS).zip(expected)
        {
            assert_eq!(record.digest.hash, expected_digest);
            assert_eq!(group, expected_group);
            assert_eq!(record.digest.size_bytes, 131072);
        }
    }

    #[test]
    fn requires_measured_overlap_before_either_first_cas_reply() {
        let interval = |start, end| Duration::from_micros(start)..Duration::from_micros(end);
        assert_eq!(
            first_write_overlap(&[interval(10, 15), interval(12, 18)]).unwrap(),
            Duration::from_micros(3)
        );
        assert!(first_write_overlap(&[interval(10, 15), interval(15, 18)]).is_err());
        assert!(first_write_overlap(&[interval(10, 15), interval(16, 18)]).is_err());
    }
}
