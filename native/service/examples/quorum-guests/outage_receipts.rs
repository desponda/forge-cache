//! Independent verifier for the fixed eight-item paired outage workload.
use crate::{Result, evidence, require};
use serde_json::{Value, json};

const FIRST: u64 = 256;
const ITEMS: usize = 8;
const SCHEMA: &str = "forge-quorum-growth-probe-v1";
const EVENTS: [&str; 4] = [
    "outage_begin",
    "outage_cas_ack",
    "outage_action_ack",
    "outage_verified",
];
const STAMPS: [&str; 5] = [
    "begin_us",
    "write_start_us",
    "cas_ack_us",
    "action_ack_us",
    "verified_us",
];
const WIDTHS: [usize; 4] = [1, 3, 4, 5];
// Fixed guest-load-v1 CAS and action vectors in ID order. Keep these
// independent of the producer to detect a consistent wrong digest.
const BLOBS: [&str; ITEMS] = [
    "45f2a87ec942aed73678caca327402cfc9674989df3abd1fa6dcb02abf376cd3",
    "c9314b1e2f0a13348f9675b4aed0b384094c56f68e61a37dd9d2574272be1227",
    "e3f2408a335014f5fedb5a48a142ac555dd5a31c3c2c5ea9d9d9e00fa2316eee",
    "e950c6089665acf1f65ec77e5ea3718b252f294cd14511f9aea1d422a69c6157",
    "b1729ece51b2ff46d6284e00e66f130d16dfcd83662b39e097d130813c402621",
    "70264fd68ecceef4a6279a9f6b2674833e120f3c4ceae514d724b5fd818d060e",
    "49d9f86c97f3e6b060a43908470d6c74b93e7bddad1859b796be274f16bf4fbe",
    "a4cfd219936e9cc1d951f8c0eae0a9edc43fc3a53c42d8ed1575a0e27f1b58b9",
];
const ACTIONS: [&str; ITEMS] = [
    "da991fb581ff807aba2a78807e63592a41794d0a56eb096c143ce5362430da3e",
    "fbe273539d391044385ee34851592569cf025ba915f506242d99d3d6ef2b105d",
    "de6a54c02565a33311fbecf0e6ecdd151f2d6703485ffcc500457795bf802197",
    "d50a8a0b0648664a76c60a7020d97bfc1230f4e46b994b20c4ac24134d89ca58",
    "b7c4768cf34ddff7939df502c4ccb642263c0ebc711d7c605806a13a62e89795",
    "1f1130d5687051dc2bcd3e431017838f1ae0267171bfc2f66109ee2c4055c397",
    "476bca135f5b879ad5aa612cebd82fb4005862b7303c7aec274b7756fa12a9be",
    "8d8674d666f2eeb604a896955ed774b735546c65f8cd1b5385b0fa7d34d3004f",
];

type Timings = [[u64; STAMPS.len()]; ITEMS];

#[cfg(test)]
fn check(rows: &[&str]) -> Result<u64> {
    check_ports(rows, [19000, 19001])
}

pub(crate) fn check_ports(rows: &[&str], ports: [u16; 2]) -> Result<u64> {
    require(rows.len() == 33, "expected exactly 33 outage receipt rows")?;
    require(
        rows.iter().all(|row| row.len() <= 1024)
            && rows.iter().map(|row| row.len() + 1).sum::<usize>() <= 32768,
        "outage receipts exceed the row or byte limit",
    )?;
    let mut progress = [0; 2];
    let mut times = [[0; STAMPS.len()]; ITEMS];
    let mut last = 0;
    for (at, line) in rows[..32].iter().enumerate() {
        last = parse(line)
            .and_then(|row| event(&row, &mut progress, &mut times, ports))
            .and_then(|stamp| {
                require(stamp >= last, "event timestamp goes backwards")?;
                Ok(stamp)
            })
            .map_err(|err| format!("outage receipt row {}: {err}", at + 1))?;
    }
    require(progress == [16, 16], "incomplete outage lanes")?;
    summary(&parse(rows[32])?, &times, last, ports)
}

fn parse(line: &str) -> Result<Value> {
    require(
        line.starts_with('{')
            && line.ends_with('}')
            && line
                .bytes()
                .all(|byte| byte.is_ascii_graphic() && byte != b'\\'),
        "expected compact unescaped outage JSON object",
    )?;
    evidence::parse(line).map_err(|err| err.to_string())
}

fn number(row: &Value, key: &str) -> Result<u64> {
    row[key]
        .as_u64()
        .filter(|&value| value <= 999_999_999)
        .ok_or_else(|| format!("invalid integer {key}"))
}

fn item(index: usize, step: usize, ports: [u16; 2]) -> Value {
    let lane = index % 2;
    json!({
        "schema": SCHEMA,
        "mode": "outage",
        "event": EVENTS[step],
        "id": FIRST + index as u64,
        "expected_group": usize::from(index < 6),
        "write_port": ports[lane],
        "read_port": ports[1 - lane],
        "size_bytes": 131072,
        "sha256": BLOBS[index],
        "action_sha256": ACTIONS[index],
    })
}

fn event(
    row: &Value,
    progress: &mut [usize; 2],
    times: &mut Timings,
    ports: [u16; 2],
) -> Result<u64> {
    let index = number(row, "id")?
        .checked_sub(FIRST)
        .filter(|&index| index < ITEMS as u64)
        .ok_or("ID outside the outage cohort")? as usize;
    let lane = index % 2;
    let step = progress[lane] % EVENTS.len();
    require(
        index == 2 * (progress[lane] / EVENTS.len()) + lane,
        "ID out of order in its outage lane",
    )?;
    let mut expected = item(index, step, ports);
    let previous = if step == 0 { 0 } else { WIDTHS[step - 1] };
    let width = WIDTHS[step];
    for (at, key) in STAMPS[..width].iter().enumerate() {
        if at >= previous {
            times[index][at] = number(row, key)?;
        }
        expected[*key] = json!(times[index][at]);
    }
    require(
        times[index][..width].is_sorted(),
        "outage timestamps are out of order within an ID",
    )?;
    require(
        row == &expected,
        "outage event, identity, route or carried timestamp mismatch",
    )?;
    progress[lane] += 1;
    Ok(times[index][width - 1])
}

fn summary(row: &Value, times: &Timings, last: u64, ports: [u16; 2]) -> Result<u64> {
    let elapsed = number(row, "elapsed_us")?;
    require(
        elapsed >= last,
        "summary predates the final outage readback",
    )?;
    let overlap = number(row, "first_write_overlap_us")?;
    let starts = [times[0][1], times[1][1]];
    let acks = [times[0][2], times[1][2]];
    let expected = json!({
        "schema": SCHEMA,
        "mode": "outage",
        "event": "summary",
        "passed": true,
        "first": FIRST,
        "count": ITEMS,
        "ports": ports,
        "weights": [1, 1],
        "group_counts": [2, 6],
        "cas_acknowledged": ITEMS,
        "actions_acknowledged": ITEMS,
        "verified_items": ITEMS,
        "verified_routes": ITEMS,
        "verified_bytes": 1048576,
        "first_write_start_us": starts,
        "first_cas_ack_us": acks,
        "first_write_overlap_us": overlap,
        "elapsed_us": elapsed,
    });
    require(
        row == &expected,
        "outage summary fields or first-write endpoints mismatch",
    )?;
    // Truncating endpoints independently can add one microsecond compared
    // with truncating the elapsed duration used by the producer.
    let span = acks[0]
        .min(acks[1])
        .saturating_sub(starts[0].max(starts[1]));
    require(
        overlap > 0 && overlap <= span && overlap >= span.saturating_sub(1),
        "summary does not prove positive first-write overlap",
    )?;
    Ok(overlap)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fixture() -> Vec<String> {
        let times = [
            [10, 20, 70, 100, 140],
            [30, 40, 90, 110, 130],
            [200, 210, 220, 230, 240],
            [135, 150, 160, 170, 180],
            [300, 310, 320, 330, 340],
            [400, 410, 420, 430, 440],
            [500, 510, 520, 530, 540],
            [600, 610, 620, 630, 640],
        ];
        let interleaved = [
            (0, 0),
            (1, 0),
            (0, 1),
            (1, 1),
            (0, 2),
            (1, 2),
            (1, 3),
            (3, 0),
            (0, 3),
            (3, 1),
            (3, 2),
            (3, 3),
        ];
        let rest = [2, 4, 5, 6, 7]
            .into_iter()
            .flat_map(|id| (0..4).map(move |step| (id, step)));
        let mut rows: Vec<_> = interleaved
            .into_iter()
            .chain(rest)
            .map(|(index, step)| {
                let mut row = item(index, step, [19000, 19001]);
                for (key, stamp) in STAMPS[..WIDTHS[step]].iter().zip(times[index]) {
                    row[*key] = json!(stamp);
                }
                row.to_string()
            })
            .collect();
        rows.push(concat!(
            r#"{"schema":"forge-quorum-growth-probe-v1","mode":"outage","event":"summary","passed":true,"first":256,"count":8,"#,
            r#""ports":[19000,19001],"weights":[1,1],"group_counts":[2,6],"cas_acknowledged":8,"actions_acknowledged":8,"#,
            r#""verified_items":8,"verified_routes":8,"verified_bytes":1048576,"first_write_start_us":[20,40],"#,
            r#""first_cas_ack_us":[70,90],"first_write_overlap_us":30,"elapsed_us":650}"#
        ).into());
        rows
    }

    fn run(rows: &[String]) -> Result<u64> {
        check(&rows.iter().map(String::as_str).collect::<Vec<_>>())
    }

    fn replace(rows: &mut [String], at: usize, field: &str, value: Value) {
        let mut row = parse(&rows[at]).unwrap();
        row[field] = value;
        rows[at] = row.to_string();
    }

    #[test]
    fn pooled_lanes_require_the_same_port_on_every_receipt() {
        let legacy = fixture();
        let pooled = legacy
            .iter()
            .map(|row| row.replace("19001", "19000"))
            .collect::<Vec<_>>();
        let read = |rows: &[String], ports| {
            check_ports(&rows.iter().map(String::as_str).collect::<Vec<_>>(), ports)
        };
        assert!(read(&legacy, [19000, 19001]).is_ok());
        assert!(read(&pooled, [19000; 2]).is_ok());
        assert!(read(&legacy, [19000; 2]).is_err());
        assert!(read(&pooled, [19000, 19001]).is_err());
        let mut mixed = pooled.clone();
        mixed[0] = legacy[0].clone();
        assert!(read(&mixed, [19000; 2]).is_err());
    }

    #[test]
    fn accepts_interleaved_lanes_and_one_microsecond_rounding() {
        let mut rows = fixture();
        assert_eq!(run(&rows).unwrap(), 30);
        replace(&mut rows, 32, "first_write_overlap_us", json!(29));
        assert_eq!(run(&rows).unwrap(), 29);
    }

    #[test]
    fn rejects_substitutions_and_invalid_timestamps() {
        for (at, field, bad) in [
            (0, "write_port", json!(19001)),
            (0, "expected_group", json!(0)),
            (0, "sha256", json!(BLOBS[1])),
            (0, "action_sha256", json!(ACTIONS[1])),
            (0, "extra", json!(true)),
            (1, "begin_us", json!(9)),
            (1, "begin_us", json!(30.0)),
            (2, "write_start_us", json!(71)),
            (4, "begin_us", json!(11)),
            (4, "cas_ack_us", json!(71)),
            (4, "action_ack_us", json!(69)),
            (6, "verified_us", json!(109)),
            (32, "first_cas_ack_us", json!([69, 90])),
            (32, "first_write_overlap_us", json!(0)),
            (32, "first_write_overlap_us", json!(28)),
            (32, "first_write_overlap_us", json!(31)),
            (32, "elapsed_us", json!(639)),
        ] {
            let mut rows = fixture();
            replace(&mut rows, at, field, bad);
            assert!(run(&rows).is_err(), "accepted changed {field} at row {at}");
        }
    }

    #[test]
    fn rejects_touching_first_writes_even_with_consistent_endpoints() {
        let mut rows = fixture();
        for at in [3, 5, 6] {
            replace(&mut rows, at, "write_start_us", json!(70));
        }
        replace(&mut rows, 32, "first_write_start_us", json!([20, 70]));
        replace(&mut rows, 32, "first_write_overlap_us", json!(1));
        assert!(
            run(&rows)
                .unwrap_err()
                .contains("positive first-write overlap")
        );
    }

    #[test]
    fn rejects_missing_replayed_disordered_or_oversized_rows_and_duplicate_keys() {
        let mut rows = fixture();
        rows.remove(6);
        assert!(run(&rows).is_err());
        let mut rows = fixture();
        rows[31] = rows[30].clone();
        assert!(run(&rows).is_err());
        let mut rows = fixture();
        rows.swap(4, 8);
        assert!(run(&rows).is_err());
        let mut rows = fixture();
        rows[0] = rows[0].replacen(r#""id":256"#, r#""id":256,"id":256"#, 1);
        assert!(run(&rows).unwrap_err().contains("duplicate JSON field"));
        let mut rows = fixture();
        rows[0] = "x".repeat(1025);
        assert!(run(&rows).unwrap_err().contains("row or byte limit"));
        let mut rows = vec!["x".repeat(1000); 33];
        rows[0].truncate(100);
        assert!(run(&rows).unwrap_err().contains("compact unescaped"));
        rows[0] = "x".repeat(1000);
        assert!(run(&rows).unwrap_err().contains("row or byte limit"));
    }
}
