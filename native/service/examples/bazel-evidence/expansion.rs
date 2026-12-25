//! Weighted growth with exact Bazel and returning-owner evidence.
use crate::{
    dashboard,
    evidence::{Report, Result},
    fleet::Fleet,
    growth::{self, InventoryProgress, Layout, LiveSet, OwnerReads, Phase, RepairInventory},
    runner::Replay,
};
use std::{
    fs::DirBuilder,
    net::{Ipv4Addr, SocketAddr, SocketAddrV4, TcpListener},
    os::unix::fs::DirBuilderExt,
    path::Path,
    thread,
    time::{Duration, Instant},
};

const OWNERS: [&str; 9] = [
    "owner-0", "owner-1", "owner-2", "owner-3", "owner-4", "owner-5", "owner-6", "owner-7",
    "owner-8",
];
const ROUTER: &str = "actions";
const RETURNING: usize = 6;
const FIRST_DASHBOARD_OWNER: usize = 7;
const DASHBOARD_TIMEOUT: Duration = Duration::from_secs(5);
const REPAIR_POLL: Duration = Duration::from_millis(100);

pub(crate) fn run(root: &Path, owner: &Path, bazel: &Path, jobs: u8) -> Result<()> {
    run_mode(root, owner, bazel, jobs, false)
}

pub(crate) fn run_live(root: &Path, owner: &Path, bazel: &Path, jobs: u8) -> Result<()> {
    run_mode(root, owner, bazel, jobs, true)
}

fn run_mode(root: &Path, owner: &Path, bazel: &Path, jobs: u8, live: bool) -> Result<()> {
    let mut fleet = Fleet::new(root, owner);
    let result = exercise(root, bazel, jobs, &mut fleet, live);
    let cleanup = fleet.stop_all();
    match (result, cleanup) {
        (Ok(()), result) | (result, Ok(())) => result,
        (Err(error), Err(cleanup)) => Err(format!("{error}; growth cleanup: {cleanup}")),
    }
}

fn exercise(root: &Path, bazel: &Path, jobs: u8, fleet: &mut Fleet<'_>, live: bool) -> Result<()> {
    let mut ports = [0; OWNERS.len()];
    for (&name, slot) in OWNERS[..RETURNING].iter().zip(&mut ports) {
        let endpoint = if live {
            fleet.start_source(name, 0, None)?
        } else {
            fleet.start(name, 0, None, &[], false)?
        };
        *slot = endpoint.port();
    }
    let mut shards = vec![triple(&ports[..3]), triple(&ports[3..RETURNING])];
    let router = fleet.start(ROUTER, 0, None, &shards, live)?;

    // Hold distinct future ports while all the old endpoints are bound.
    let new_owners = [
        ReservedPort::new()?,
        ReservedPort::new()?,
        ReservedPort::new()?,
    ];
    let dashboards = [ReservedPort::new()?, ReservedPort::new()?];
    let repair_dashboard = ReservedPort::new()?;
    for (slot, reservation) in ports[RETURNING..].iter_mut().zip(&new_owners) {
        *slot = reservation.address.port();
    }
    let dashboard_addresses = dashboards.each_ref().map(|port| port.address);
    let layout = Layout::new(ports, router.port())?;
    let replay = Replay::new(root, bazel, router, jobs);
    let cold = build(&replay, fleet, &layout, Phase::Cold)?;
    build(&replay, fleet, &layout, Phase::Warm)?;
    let moved_outputs = growth::moved_outputs(&cold)?;
    let continuity = if live {
        let client = crate::continuity::Canary::open(router, moved_outputs[0])?;
        client.check()?;
        Some(client)
    } else {
        None
    };

    require_running(fleet, &layout, LiveSet::Initial)?;
    let added = triple(&ports[RETURNING..]);
    let inspect = ["inspect-cluster".into(), ROUTER.into()];
    // Every new owner starts on its reserved, nonzero port. The fleet
    // requires a real directory before binding any explicit port.
    for name in &OWNERS[RETURNING..] {
        let dir = root.join(name);
        DirBuilder::new()
            .mode(0o700)
            .create(&dir)
            .map_err(|error| format!("{}: {error}", dir.display()))?;
    }
    if !live {
        fleet.stop(ROUTER)?;
        fleet.stop_all()?;
        require_running(fleet, &layout, LiveSet::Stopped)?;
        let mut grow = ["grow", ROUTER, "2", &added].map(str::to_owned).to_vec();
        grow.extend(OWNERS.map(str::to_owned));
        let moved = fleet.maintenance(&grow, 0)?;
        let placement = fleet.maintenance(&inspect, 0)?;
        layout.verify_growth(&moved, &placement)?;
        println!("{}", moved.trim());

        for (&name, &port) in OWNERS[..RETURNING].iter().zip(&ports) {
            fleet.start(name, port, None, &[], false)?;
        }
    }
    let [first_dashboard, second_dashboard] = dashboards;
    for ((&name, reservation), dashboard) in OWNERS[RETURNING..].iter().zip(new_owners).zip([
        None,
        Some(first_dashboard),
        Some(second_dashboard),
    ]) {
        // Release only the endpoints needed for this start. A contested
        // handoff must fail startup at the requested port.
        let inventory = dashboard.map(ReservedPort::release);
        let port = reservation.release();
        if live {
            fleet.start_source(name, port, inventory)?;
        } else {
            fleet.start(name, port, inventory, &[], false)?;
        }
    }
    // Bind every target to the identity it had before live activation.
    let [probe, second, third] = [
        crate::direct::Owner::capture(ports[RETURNING])?,
        crate::direct::Owner::capture(ports[RETURNING + 1])?,
        crate::direct::Owner::capture(ports[RETURNING + 2])?,
    ];
    if live {
        // Neither this branch nor the maintenance commands replace any
        // registered process. Fleet checks liveness throughout both commands.
        require_running(fleet, &layout, LiveSet::Expanded)?;
        let grow = ["grow-live", ROUTER, "1", "2", &added].map(str::to_owned);
        let moved = fleet.maintenance(&grow, 0)?;
        let placement = fleet.maintenance(&inspect, 0)?;
        layout.verify_live_growth(&moved, &placement)?;
        if let Some(client) = &continuity {
            client.check()?;
        }
        println!("{}", moved.trim());
    }
    shards.push(added);
    if !live {
        fleet.start(ROUTER, router.port(), None, &shards, true)?;
    }
    require_running(fleet, &layout, LiveSet::Expanded)?;

    for target in [&probe, &second, &third] {
        target.check(moved_outputs)?;
    }
    println!("verified both moved bundles directly on all three new owners");
    fleet.stop(OWNERS[RETURNING])?;
    require_running(fleet, &layout, LiveSet::Degraded)?;
    if let Some(client) = continuity {
        let before = metrics(dashboard_addresses)?;
        client.check()?;
        let after = metrics(dashboard_addresses)?;
        growth::verify_continuity_read(&layout, observations(&ports, &before, &after))?;
        println!(
            "verified a moved bundle on one router connection before and after growth and during outage"
        );
    }
    // Exclude the direct continuity check from the Bazel read counters.
    let before = metrics(dashboard_addresses)?;
    build(&replay, fleet, &layout, Phase::DegradedWarm)?;
    let after = metrics(dashboard_addresses)?;
    let reads = growth::verify_replay_reads(&layout, &cold, observations(&ports, &before, &after))?;
    println!(
        "{}: {} ByteStream origin attempts, {} batch hits and {} verified batch bytes on the new shard",
        Phase::DegradedWarm.name(),
        reads.origins,
        reads.batch_hits,
        reads.batch_bytes,
    );

    replay.edit("admin", "// admin edited during outage\n")?;
    let edited = build(&replay, fleet, &layout, Phase::DegradedEdit)?;
    let expected = growth::edited_outputs(&cold, &edited)?;
    build(&replay, fleet, &layout, Phase::DegradedEditedWarm)?;
    require_running(fleet, &layout, LiveSet::Degraded)?;
    let returning_dashboard = repair_dashboard.address;
    let returning_inventory = Some(repair_dashboard.release());
    if live {
        fleet.restart_existing(
            OWNERS[RETURNING],
            ports[RETURNING],
            returning_inventory,
            &[],
            false,
        )?;
    } else {
        fleet.start(
            OWNERS[RETURNING],
            ports[RETURNING],
            returning_inventory,
            &[],
            false,
        )?;
    }

    // Poll the returning owner directly. No Bazel call occurs between this
    // restart and observing both edited CAS rows in the same snapshot.
    let mut repair = RepairInventory::new(expected, Instant::now());
    loop {
        require_running(fleet, &layout, LiveSet::Expanded)?;
        let (path, timeout) = repair.request(Instant::now())?;
        let (status, body) = dashboard::get(returning_dashboard, &path, timeout)
            .map_err(|error| format!("owner-6 inventory at {returning_dashboard}: {error}"))?;
        match repair.observe(&path, status, &body, Instant::now())? {
            InventoryProgress::Ready => break,
            InventoryProgress::NextPage => {}
            InventoryProgress::Retry => {
                let (_, remaining) = repair.request(Instant::now())?;
                thread::sleep(REPAIR_POLL.min(remaining));
            }
        }
    }
    probe.check(expected.0)?;
    println!("verified both edited CAS payloads directly on the returning owner");
    build(&replay, fleet, &layout, Phase::RestartedWarm)?;
    if live {
        fleet.stop(ROUTER)?;
        fleet.stop_all()?;
        require_running(fleet, &layout, LiveSet::Stopped)?;
        let mut inventory_ports = [None; OWNERS.len()];
        inventory_ports[RETURNING] = returning_inventory;
        for (slot, address) in inventory_ports[FIRST_DASHBOARD_OWNER..]
            .iter_mut()
            .zip(dashboard_addresses)
        {
            *slot = Some(address.port());
        }
        for ((name, port), inventory) in OWNERS.into_iter().zip(ports).zip(inventory_ports) {
            fleet.restart_existing(name, port, inventory, &[], false)?;
        }
        // Pending repair work can resume as soon as the router starts.
        // Check the reopened owner first so repair cannot hide a lost copy.
        probe.check(expected.0)?;
        println!("verified both edited CAS payloads after strict owner reopen with router stopped");
        fleet.restart_existing(ROUTER, router.port(), None, &shards, true)?;
        build(&replay, fleet, &layout, Phase::ReopenedWarm)?;
    }
    Ok(())
}

fn observations<'a>(
    ports: &[u16; 9],
    before: &'a [String; 2],
    after: &'a [String; 2],
) -> [OwnerReads<'a>; 2] {
    std::array::from_fn(|i| OwnerReads {
        port: ports[FIRST_DASHBOARD_OWNER + i],
        before: &before[i],
        after: &after[i],
    })
}

fn require_running(fleet: &mut Fleet<'_>, layout: &Layout, live: LiveSet) -> Result<()> {
    layout.verify_running(live, &fleet.snapshot()?)
}

fn build(
    replay: &Replay<'_>,
    fleet: &mut Fleet<'_>,
    layout: &Layout,
    phase: Phase,
) -> Result<Report> {
    let mut check = || {
        let live = match phase {
            Phase::Cold | Phase::Warm => LiveSet::Initial,
            Phase::DegradedWarm | Phase::DegradedEdit | Phase::DegradedEditedWarm => {
                LiveSet::Degraded
            }
            Phase::RestartedWarm | Phase::ReopenedWarm => LiveSet::Expanded,
        };
        require_running(fleet, layout, live)
    };
    check()?;
    let report = replay.build(phase.name(), true, misses(phase), &mut check)?;
    check()?;
    Ok(report)
}

fn misses(phase: Phase) -> &'static [&'static str] {
    match phase {
        Phase::Cold => &[
            "admin.bundle",
            "admin.sources",
            "isolated.bundle",
            "isolated.sources",
            "shop.bundle",
            "shop.sources",
        ],
        Phase::DegradedEdit => &["admin.bundle", "admin.sources"],
        Phase::Warm
        | Phase::DegradedWarm
        | Phase::DegradedEditedWarm
        | Phase::RestartedWarm
        | Phase::ReopenedWarm => &[],
    }
}

fn triple(ports: &[u16]) -> String {
    ports
        .iter()
        .map(u16::to_string)
        .collect::<Vec<_>>()
        .join(",")
}

fn metrics([a, b]: [SocketAddrV4; 2]) -> Result<[String; 2]> {
    let read = |address| {
        let (status, body) = dashboard::get(address, "/metrics", DASHBOARD_TIMEOUT)
            .map_err(|error| format!("metrics at {address}: {error}"))?;
        if status != 200 {
            return Err(format!("metrics at {address} returned HTTP {status}"));
        }
        String::from_utf8(body).map_err(|error| format!("metrics at {address}: {error}"))
    };
    Ok([read(a)?, read(b)?])
}

struct ReservedPort {
    listener: TcpListener,
    address: SocketAddrV4,
}

impl ReservedPort {
    fn new() -> Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0))
            .map_err(|error| format!("reserve growth port: {error}"))?;
        let SocketAddr::V4(address) = listener.local_addr().map_err(|error| error.to_string())?
        else {
            return Err("expected IPv4 growth reservation".into());
        };
        Ok(Self { listener, address })
    }

    fn release(self) -> u16 {
        drop(self.listener);
        self.address.port()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::ErrorKind;

    #[test]
    fn reservations_release_only_the_selected_endpoint() {
        let first = ReservedPort::new().unwrap();
        let second = ReservedPort::new().unwrap();
        assert_eq!(*first.address.ip(), Ipv4Addr::LOCALHOST);
        assert_ne!(first.address, second.address);
        for address in [first.address, second.address] {
            assert_eq!(
                TcpListener::bind(address).unwrap_err().kind(),
                ErrorKind::AddrInUse
            );
        }
        let released = TcpListener::bind((Ipv4Addr::LOCALHOST, first.release())).unwrap();
        assert_ne!(
            released.local_addr().unwrap(),
            SocketAddr::V4(second.address)
        );
        assert_eq!(
            TcpListener::bind(second.address).unwrap_err().kind(),
            ErrorKind::AddrInUse
        );
    }

    #[test]
    fn phase_expectations_keep_the_two_edited_actions_and_all_warm_builds() {
        assert_eq!(misses(Phase::Cold).len(), 6);
        assert_eq!(
            misses(Phase::DegradedEdit),
            ["admin.bundle", "admin.sources"]
        );
        for phase in [
            Phase::Warm,
            Phase::DegradedWarm,
            Phase::DegradedEditedWarm,
            Phase::RestartedWarm,
            Phase::ReopenedWarm,
        ] {
            assert!(misses(phase).is_empty(), "{}", phase.name());
        }
    }
}
