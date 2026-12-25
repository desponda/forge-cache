//! Replay the fresh control console for the paired owner and voter outage.
//! Role logs and the second boot are checked separately by the caller.

use crate::{Result, boot_id, lower_hex, require};

const RECEIPT_ROWS: usize = 33;
const OVERLAP: &str = "outage evidence verified: items=8 first_write_overlap_us=";

struct Timeline<'a> {
    rows: &'a [&'a str],
    last_stamp: (u64, u8),
}

impl<'a> Timeline<'a> {
    fn line(&mut self) -> Result<&'a str> {
        let (&line, rest) = self
            .rows
            .split_first()
            .ok_or("missing outage control evidence")?;
        self.rows = rest;
        Ok(line)
    }

    fn event(&mut self) -> Result<&'a str> {
        let line = self.line()?;
        let (stamp, event) = line
            .strip_prefix("QUORUM_GROWTH ")
            .and_then(|rest| rest.split_once(' '))
            .ok_or("missing timed quorum growth event")?;
        let (whole, fraction) = stamp.split_once('.').ok_or("invalid guest uptime")?;
        require(
            fraction.len() == 2 && fraction.bytes().all(|byte| byte.is_ascii_digit()),
            "invalid guest uptime fraction",
        )?;
        let current = (
            number(whole, "invalid guest uptime")?,
            fraction
                .parse()
                .map_err(|_| "invalid guest uptime fraction")?,
        );
        require(
            current >= self.last_stamp,
            "outage control uptime regressed",
        )?;
        self.last_stamp = current;
        Ok(event)
    }

    fn expect(&mut self, expected: &str) -> Result<()> {
        require(self.event()? == expected, &format!("expected {expected}"))
    }

    fn debt(&mut self, label: &str, outstanding: u8) -> Result<u64> {
        let event = self.event()?;
        let prefix =
            format!("debt_verified label={label} outstanding={outstanding} receipts=6 revision=");
        let revision = event
            .strip_prefix(&prefix)
            .ok_or_else(|| format!("expected {label} debt and receipt audit"))?;
        let revision = number(revision, "invalid debt snapshot revision")?;
        require(
            (1..=i64::MAX as u64).contains(&revision),
            "debt snapshot revision is outside the catalog range",
        )?;
        Ok(revision)
    }
}

fn number(raw: &str, error: &str) -> Result<u64> {
    require(
        !raw.is_empty() && raw.bytes().all(|byte| byte.is_ascii_digit()),
        error,
    )?;
    raw.parse().map_err(|_| error.into())
}

pub(crate) fn check(events: &[&str]) -> Result<(String, String, u64)> {
    check_with(events, crate::outage_receipts::check)
}

fn check_with(
    events: &[&str],
    receipts: impl FnOnce(&[&str]) -> Result<u64>,
) -> Result<(String, String, u64)> {
    let mut trace = Timeline {
        rows: events,
        last_stamp: (0, 0),
    };
    let boot = trace
        .line()?
        .strip_prefix("CONTROL_READY phase=fresh boot=")
        .filter(|candidate| boot_id(candidate))
        .ok_or("missing fresh control readiness or invalid boot identity")?;
    for event in [
        "router_ready role=router-a-initial port=19000",
        "router_ready role=router-b-initial port=19001",
        "probe_complete role=seed mode=seed first=255 count=1",
        "direct_complete role=direct-before first=255 count=1 moved=1 copies=3",
        "fault_voter_fence stage=before voters=3",
        "fault_request stage=offline",
        "fault_voter_fence stage=disconnected voters=2",
        "fault_pair_disconnected owner=6 voter=3",
        "probe_complete role=available mode=verify first=255 count=1",
    ] {
        trace.expect(event)?;
    }
    let overlap_marker = number(
        trace
            .line()?
            .strip_prefix(OVERLAP)
            .ok_or("missing outage overlap marker")?,
        "invalid outage overlap marker",
    )?;
    trace.expect("outage_verified writes=8 actions=8 owed=6")?;
    let live = trace.debt("outage-live", 6)?;
    trace.expect("stopped role=router-a-initial signal=KILL status=137")?;
    trace.expect("stopped role=router-b-initial signal=KILL status=137")?;
    let stopped = trace.debt("outage-stopped", 6)?;
    trace.expect("router_ready role=router-a-reopen port=19000")?;
    trace.expect("router_ready role=router-b-reopen port=19001")?;
    trace.expect("probe_complete role=verify-degraded mode=verify first=255 count=9")?;
    let restarted = trace.debt("outage-restarted", 6)?;
    require(
        live == stopped && stopped == restarted,
        "debt snapshot revision changed while both peers were down",
    )?;
    trace.expect("outage_reopened receipts=9 actions=9 owed=6")?;
    trace.expect("fault_request stage=owner")?;
    trace.expect("fault_owner_rejoined owner=6 role=guest-owner-6 port=19106")?;

    let repaired = trace.debt("outage-repaired", 0)?;
    require(
        repaired > restarted,
        "repair retirement did not advance the catalog revision",
    )?;
    for event in [
        "direct_complete role=direct-all first=255 count=9 moved=7 copies=27",
        "outage_repaired copies=27 owed=0 voters=2",
        "fault_request stage=voter",
        "fault_voter_fence stage=rejoined voters=3",
        "fault_voter_rejoined voter=3 role=guest-voter-3 port=19203",
    ] {
        trace.expect(event)?;
    }
    require(
        trace.debt("outage-rejoined", 0)? == repaired,
        "debt snapshot revision changed on voter rejoin",
    )?;
    for event in [
        "probe_complete role=verify-final mode=verify first=255 count=9",
        "stopped role=router-a-reopen signal=TERM status=0",
        "stopped role=router-b-reopen signal=TERM status=0",
        "outage_complete objects=9 actions=9 routes=18 copies=27 repaired=6 owed=0",
    ] {
        trace.expect(event)?;
    }

    // boot.sh emits the saved probe output after the timeline has ended.
    let (rows, tail) = trace
        .rows
        .split_at_checked(RECEIPT_ROWS)
        .ok_or("missing saved outage receipt rows")?;
    let [fingerprint, growth, complete] = tail else {
        return Err("expected only the bootstrap hash, growth result and fresh completion after outage receipts".into());
    };
    let fingerprint = fingerprint
        .strip_suffix("  /data/catalog.conf")
        .filter(|hash| hash.len() == 64 && hash.bytes().all(lower_hex))
        .ok_or("invalid fresh bootstrap fingerprint")?;
    require(
        *growth == "state=active generation=2 covered=1 scanned=1 moving=1 logical_bytes=131072",
        "unexpected generation-two growth result",
    )?;
    require(
        *complete == format!("CONTROL_COMPLETE phase=fresh boot={boot}"),
        "fresh control completion differs from readiness",
    )?;
    let overlap = receipts(rows)?;
    require(
        overlap > 0 && overlap == overlap_marker,
        "outage overlap marker differs from the saved probe receipts",
    )?;
    Ok((boot.to_owned(), fingerprint.to_owned(), overlap))
}

#[cfg(test)]
mod tests {
    use super::*;

    const BOOT: &str = "11111111-2222-4333-8444-555555555555";
    const HASH: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    fn fixture() -> Vec<String> {
        let events = "\
router_ready role=router-a-initial port=19000
router_ready role=router-b-initial port=19001
probe_complete role=seed mode=seed first=255 count=1
direct_complete role=direct-before first=255 count=1 moved=1 copies=3
fault_voter_fence stage=before voters=3
fault_request stage=offline
fault_voter_fence stage=disconnected voters=2
fault_pair_disconnected owner=6 voter=3
probe_complete role=available mode=verify first=255 count=1
outage evidence verified: items=8 first_write_overlap_us=41
outage_verified writes=8 actions=8 owed=6
debt_verified label=outage-live outstanding=6 receipts=6 revision=31
stopped role=router-a-initial signal=KILL status=137
stopped role=router-b-initial signal=KILL status=137
debt_verified label=outage-stopped outstanding=6 receipts=6 revision=31
router_ready role=router-a-reopen port=19000
router_ready role=router-b-reopen port=19001
probe_complete role=verify-degraded mode=verify first=255 count=9
debt_verified label=outage-restarted outstanding=6 receipts=6 revision=31
outage_reopened receipts=9 actions=9 owed=6
fault_request stage=owner
fault_owner_rejoined owner=6 role=guest-owner-6 port=19106
debt_verified label=outage-repaired outstanding=0 receipts=6 revision=33
direct_complete role=direct-all first=255 count=9 moved=7 copies=27
outage_repaired copies=27 owed=0 voters=2
fault_request stage=voter
fault_voter_fence stage=rejoined voters=3
fault_voter_rejoined voter=3 role=guest-voter-3 port=19203
debt_verified label=outage-rejoined outstanding=0 receipts=6 revision=33
probe_complete role=verify-final mode=verify first=255 count=9
stopped role=router-a-reopen signal=TERM status=0
stopped role=router-b-reopen signal=TERM status=0
outage_complete objects=9 actions=9 routes=18 copies=27 repaired=6 owed=0";
        let mut lines = vec![format!("CONTROL_READY phase=fresh boot={BOOT}")];
        lines.extend(events.lines().enumerate().map(|(index, event)| {
            if event.starts_with("outage evidence verified: ") {
                event.to_owned()
            } else {
                format!("QUORUM_GROWTH 6.{index:02} {event}")
            }
        }));
        lines.extend((0..33).map(|index| format!("{{\"sample\":{index}}}")));
        lines.extend([
            format!("{HASH}  /data/catalog.conf"),
            "state=active generation=2 covered=1 scanned=1 moving=1 logical_bytes=131072".into(),
            format!("CONTROL_COMPLETE phase=fresh boot={BOOT}"),
        ]);
        lines
    }

    fn verdict(lines: &[String]) -> Result<(String, String, u64)> {
        check_with(
            &lines.iter().map(String::as_str).collect::<Vec<_>>(),
            |rows| {
                // The receipt module owns the content oracle. Here verify
                // that it receives the entire saved block in order.
                let expected: Vec<_> = (0..33).map(|n| format!("{{\"sample\":{n}}}")).collect();
                require(rows == expected, "wrong receipt block")?;
                Ok(41)
            },
        )
    }

    #[test]
    fn accepts_one_complete_control_trace() {
        assert_eq!(verdict(&fixture()).unwrap(), (BOOT.into(), HASH.into(), 41));
    }

    #[test]
    fn rejects_unfenced_or_incomplete_fresh_traces() {
        for (original, replacement) in [
            ("stage=disconnected voters=2", "stage=disconnected voters=3"),
            (
                "role=router-b-initial signal=KILL status=137",
                "role=router-b-initial signal=TERM status=0",
            ),
            (
                "label=outage-stopped outstanding=6 receipts=6 revision=31",
                "label=outage-stopped outstanding=6 receipts=6 revision=32",
            ),
            (
                "label=outage-restarted outstanding=6 receipts=6 revision=31",
                "label=outage-restarted outstanding=6 receipts=5 revision=31",
            ),
            (
                "label=outage-repaired outstanding=0 receipts=6 revision=33",
                "label=outage-repaired outstanding=0 receipts=6 revision=31",
            ),
            (
                "label=outage-rejoined outstanding=0 receipts=6 revision=33",
                "label=outage-rejoined outstanding=0 receipts=6 revision=34",
            ),
            (
                "role=direct-all first=255 count=9 moved=7 copies=27",
                "role=direct-all first=255 count=9 moved=6 copies=27",
            ),
            ("first_write_overlap_us=41", "first_write_overlap_us=40"),
            ("QUORUM_GROWTH 6.28", "QUORUM_GROWTH 5.28"),
            ("{\"sample\":32}", "{\"sample\":31}"),
            ("  /data/catalog.conf", "  /data/replacement.conf"),
            (
                "CONTROL_COMPLETE phase=fresh",
                "CONTROL_COMPLETE phase=reopen",
            ),
        ] {
            let mut lines = fixture();
            let line = lines
                .iter_mut()
                .find(|line| line.contains(original))
                .unwrap();
            *line = line.replace(original, replacement);
            assert!(verdict(&lines).is_err(), "accepted {replacement}");
        }
    }

    #[test]
    fn voter_return_must_follow_direct_audit_and_no_early_exit_is_allowed() {
        let mut lines = fixture();
        let direct = lines
            .iter()
            .position(|row| row.contains("role=direct-all"))
            .unwrap();
        let voter = lines
            .iter()
            .position(|row| row.contains("fault_request stage=voter"))
            .unwrap();
        // Keep timestamps in order to exercise the causal event checks.
        let (before, after) = (lines[direct].clone(), lines[voter].clone());
        lines[direct] = before.replace(
            "direct_complete role=direct-all first=255 count=9 moved=7 copies=27",
            "fault_request stage=voter",
        );
        lines[voter] = after.replace(
            "fault_request stage=voter",
            "direct_complete role=direct-all first=255 count=9 moved=7 copies=27",
        );
        assert!(verdict(&lines).is_err());

        let mut lines = fixture();
        lines.insert(lines.len() - 1, "FORGE_VM_EXIT=0".into());
        assert!(verdict(&lines).is_err());
    }
}
