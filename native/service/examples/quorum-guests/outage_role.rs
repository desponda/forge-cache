//! Owner and voter lifecycle evidence for the ten-guest drills.
use crate::{Phase, Result, boot_id, require};

type VoterIdentity = (u64, u64);
const ACTIVE_LIMIT: u64 = 8192;
const VOTER_SHUTDOWN_LIMIT: u64 = 16384;

pub(crate) fn check(
    events: &[&str],
    phase: Phase,
    id: usize,
) -> Result<(String, Option<VoterIdentity>)> {
    lifecycle(events, phase, id, phase.fresh() && matches!(id, 7 | 10))
}

pub(crate) fn traffic(events: &[&str], id: usize) -> Result<(String, Option<VoterIdentity>)> {
    lifecycle(events, Phase::Fresh, id, false)
}

fn lifecycle(
    mut events: &[&str],
    phase: Phase,
    id: usize,
    interrupted: bool,
) -> Result<(String, Option<VoterIdentity>)> {
    let (label, slot, endpoint) = match id {
        2..=7 => {
            let slot = id - 1;
            (
                "OWNER",
                slot,
                format!("192.0.2.{}:{}", 2 + 4 * (slot - 1), 19100 + slot),
            )
        }
        8..=10 => {
            let slot = id - 7;
            (
                "VOTER",
                slot,
                format!("http://198.51.100.{}:{}", slot + 1, 19200 + slot),
            )
        }
        _ => return Err("outage role requires node 2 through 10".into()),
    };
    let voter = label == "VOTER";
    let context = format!("slot={slot} phase={}", phase.name());
    let voter_identity = if voter {
        Some(identity(&mut events, &context)?)
    } else {
        None
    };

    let ready = row(&mut events, &format!("{label}_READY {context} boot="))?;
    let (boot, ready_endpoint) = ready
        .split_once(" endpoint=")
        .ok_or("missing role readiness endpoint")?;
    require(boot_id(boot), "invalid role boot ID")?;
    require(
        ready_endpoint == endpoint,
        "role readiness endpoint differs from its assigned endpoint",
    )?;

    let pinned = format!("{context} boot={boot}");
    if interrupted {
        let stopped = row(
            &mut events,
            &format!("{label}_OFFLINE {pinned} endpoint={endpoint} pid="),
        )?;
        let stopped = process(
            stopped
                .strip_suffix(" status=137")
                .ok_or("expected outage exit status 137")?,
        )?;
        if voter {
            require(
                Some(identity(&mut events, &context)?) == voter_identity,
                "voter cluster or member identity changed on rejoin",
            )?;
        }
        let rejoined = row(
            &mut events,
            &format!("{label}_REJOINED {pinned} endpoint={endpoint} pid="),
        )?;
        let rejoined = process(rejoined)?;
        // Linux can reuse a PID. The PID and birth ticks together identify
        // a process, and the second birth cannot precede the first.
        require(
            stopped != rejoined && rejoined.1 >= stopped.1,
            "invalid rejoined daemon identity",
        )?;
    }

    let logs = row(
        &mut events,
        &format!("{label}_LOG slot={slot} active_bytes="),
    )?;
    let (active, shutdown) = logs
        .split_once(" shutdown_bytes=")
        .ok_or("missing role shutdown byte count")?;
    let active = decimal(active)
        .filter(|&bytes| bytes <= ACTIVE_LIMIT)
        .ok_or("invalid active role log byte count")?;
    let shutdown = decimal(shutdown).ok_or("invalid role shutdown log byte count")?;
    if voter {
        require(
            shutdown <= VOTER_SHUTDOWN_LIMIT,
            "voter shutdown log exceeds its capture limit",
        )?;
    } else {
        require(
            shutdown <= ACTIVE_LIMIT - active,
            "owner log exceeds its capture limit",
        )?;
    }

    let status = row(&mut events, &format!("{label}_COMPLETE {pinned} status="))?;
    require(
        status == "0" || (voter && status == "143"),
        "unexpected role shutdown status",
    )?;
    require(events.is_empty(), "extra events after role completion")?;
    Ok((boot.into(), voter_identity))
}

fn row<'a>(events: &mut &[&'a str], prefix: &str) -> Result<&'a str> {
    let event = prefix.split(' ').next().unwrap_or(prefix);
    let (line, rest) = events
        .split_first()
        .ok_or_else(|| format!("missing {event} row"))?;
    let fields = line
        .strip_prefix(prefix)
        .ok_or_else(|| format!("unexpected or malformed {event} row"))?;
    *events = rest;
    Ok(fields)
}

fn decimal(text: &str) -> Option<u64> {
    if text.is_empty()
        || (text.len() > 1 && text.starts_with('0'))
        || !text.bytes().all(|b| b.is_ascii_digit())
    {
        return None;
    }
    text.parse().ok()
}

fn process(text: &str) -> Result<(u64, u64)> {
    let (pid, birth) = text
        .split_once(" birth=")
        .ok_or("missing daemon birth ticks")?;
    let pid = decimal(pid)
        .filter(|&id| (1..=i32::MAX as u64).contains(&id))
        .ok_or("invalid daemon PID")?;
    let birth = decimal(birth).ok_or("invalid daemon birth ticks")?;
    Ok((pid, birth))
}

fn identity(events: &mut &[&str], context: &str) -> Result<VoterIdentity> {
    let fields = row(events, &format!("VOTER_IDENTITY {context} cluster="))?;
    let (cluster, member) = fields
        .split_once(" member=")
        .ok_or("missing voter member identity")?;
    let cluster = decimal(cluster)
        .filter(|&id| id != 0)
        .ok_or("invalid voter cluster identity")?;
    let member = decimal(member)
        .filter(|&id| id != 0)
        .ok_or("invalid voter member identity")?;
    Ok((cluster, member))
}

#[cfg(test)]
mod tests {
    use super::*;

    const BOOT: &str = "00000000-0000-0000-0000-000000000001";
    const OTHER_BOOT: &str = "00000000-0000-0000-0000-000000000002";
    const OWNER: &str = "192.0.2.22:19106";
    const VOTER: &str = "http://198.51.100.4:19203";

    fn verify(
        lines: &[String],
        phase: Phase,
        id: usize,
    ) -> Result<(String, Option<VoterIdentity>)> {
        check(
            &lines.iter().map(String::as_str).collect::<Vec<_>>(),
            phase,
            id,
        )
    }

    fn owner() -> Vec<String> {
        vec![
            format!("OWNER_READY slot=6 phase=fresh boot={BOOT} endpoint={OWNER}"),
            format!(
                "OWNER_OFFLINE slot=6 phase=fresh boot={BOOT} endpoint={OWNER} pid=5 birth=1 status=137"
            ),
            format!("OWNER_REJOINED slot=6 phase=fresh boot={BOOT} endpoint={OWNER} pid=5 birth=2"),
            "OWNER_LOG slot=6 active_bytes=16 shutdown_bytes=8176".into(),
            format!("OWNER_COMPLETE slot=6 phase=fresh boot={BOOT} status=0"),
        ]
    }

    fn voter() -> Vec<String> {
        let identity = "VOTER_IDENTITY slot=3 phase=fresh cluster=18446744073709551615 member=153";
        vec![
            identity.into(),
            format!("VOTER_READY slot=3 phase=fresh boot={BOOT} endpoint={VOTER}"),
            format!(
                "VOTER_OFFLINE slot=3 phase=fresh boot={BOOT} endpoint={VOTER} pid=5 birth=1 status=137"
            ),
            identity.into(),
            format!("VOTER_REJOINED slot=3 phase=fresh boot={BOOT} endpoint={VOTER} pid=7 birth=2"),
            "VOTER_LOG slot=3 active_bytes=8192 shutdown_bytes=16384".into(),
            format!("VOTER_COMPLETE slot=3 phase=fresh boot={BOOT} status=143"),
        ]
    }

    #[test]
    fn accepts_interrupted_roles_and_orderly_cold_reopen() {
        assert_eq!(
            verify(&owner(), Phase::Fresh, 7).unwrap(),
            (BOOT.into(), None)
        );
        assert_eq!(
            verify(&voter(), Phase::Fresh, 10).unwrap(),
            (BOOT.into(), Some((u64::MAX, 153)))
        );
        let cold = [
            "VOTER_IDENTITY slot=1 phase=reopen cluster=628 member=43".into(),
            format!(
                "VOTER_READY slot=1 phase=reopen boot={OTHER_BOOT} endpoint=http://198.51.100.2:19201"
            ),
            "VOTER_LOG slot=1 active_bytes=0 shutdown_bytes=0".into(),
            format!("VOTER_COMPLETE slot=1 phase=reopen boot={OTHER_BOOT} status=0"),
        ];
        assert_eq!(
            verify(&cold, Phase::Reopen, 8).unwrap(),
            (OTHER_BOOT.into(), Some((628, 43)))
        );
    }

    #[test]
    fn traffic_requires_uninterrupted_fresh_owner_7_and_voter_10() {
        let cases = [
            (7, owner(), 1..3, (BOOT.into(), None)),
            (10, voter(), 2..5, (BOOT.into(), Some((u64::MAX, 153)))),
        ];
        for (id, mut rows, interrupted, expected) in cases {
            let events: Vec<_> = rows.iter().map(String::as_str).collect();
            assert_eq!(check(&events, Phase::Fresh, id).unwrap(), expected);
            assert!(
                traffic(&events, id).is_err(),
                "node {id}: accepted outage rows"
            );

            rows.drain(interrupted);
            let events: Vec<_> = rows.iter().map(String::as_str).collect();
            assert_eq!(traffic(&events, id).unwrap(), expected);
            assert!(
                check(&events, Phase::Fresh, id).is_err(),
                "node {id}: outage check accepted uninterrupted rows"
            );
        }
    }

    #[test]
    fn traffic_checks_the_same_pins_counts_and_terminal_statuses() {
        let mut rows = voter();
        rows.drain(2..5);
        for (index, old, new) in [
            (0, "cluster=18446744073709551615", "cluster=0"),
            (1, VOTER, "http://198.51.100.3:19202"),
            (1, "phase=fresh", "phase=reopen"),
            (2, "active_bytes=8192", "active_bytes=8193"),
            (2, "shutdown_bytes=16384", "shutdown_bytes=16385"),
            (3, BOOT, OTHER_BOOT),
            (3, "status=143", "status=137"),
        ] {
            let mut changed = rows.clone();
            changed[index] = changed[index].replace(old, new);
            let events: Vec<_> = changed.iter().map(String::as_str).collect();
            assert!(traffic(&events, 10).is_err(), "accepted {old} -> {new}");
        }
    }

    #[test]
    fn refuses_wrong_role_order_and_daemon_identity() {
        let mut wrong_order = voter();
        wrong_order.swap(3, 4);
        assert!(verify(&wrong_order, Phase::Fresh, 10).is_err());
        let mut wrong_identity = voter();
        wrong_identity[3] = wrong_identity[3].replace("member=153", "member=154");
        assert!(verify(&wrong_identity, Phase::Fresh, 10).is_err());
        let mut extra = voter();
        extra.insert(1, extra[0].clone());
        assert!(verify(&extra, Phase::Fresh, 10).is_err());
        for (index, old, new) in [
            (0, OWNER, "192.0.2.22:19105"),
            (1, BOOT, OTHER_BOOT),
            (1, "status=137", "status=0"),
            (2, "birth=2", "birth=1"),
            (2, "pid=5 birth=2", "pid=7 birth=0"),
            (2, "pid=5", "pid=2147483648"),
            (2, OWNER, "192.0.2.18:19105"),
            (4, BOOT, OTHER_BOOT),
        ] {
            let mut lines = owner();
            lines[index] = lines[index].replace(old, new);
            assert!(
                verify(&lines, Phase::Fresh, 7).is_err(),
                "accepted changed row {index}: {old} -> {new}"
            );
        }
        assert!(verify(&owner(), Phase::Reopen, 7).is_err());
        assert!(verify(&voter(), Phase::Fresh, 9).is_err());
    }

    #[test]
    fn rejects_out_of_range_capture_counts_and_terminal_statuses() {
        let mut too_large = owner();
        too_large[3] = "OWNER_LOG slot=6 active_bytes=16 shutdown_bytes=8177".into();
        assert!(verify(&too_large, Phase::Fresh, 7).is_err());
        for (index, old, new) in [
            (0, "18446744073709551615", "18446744073709551616"),
            (5, "8192", "8193"),
            (5, "16384", "16385"),
            (5, "16384", "-1"),
            (6, "143", "137"),
            (6, "143", "0 status=143"),
        ] {
            let mut lines = voter();
            lines[index] = lines[index].replace(old, new);
            assert!(
                verify(&lines, Phase::Fresh, 10).is_err(),
                "accepted {old} -> {new}"
            );
        }
        let mut trailing = owner();
        trailing.push(trailing.last().unwrap().clone());
        assert!(verify(&trailing, Phase::Fresh, 7).is_err());
    }
}
