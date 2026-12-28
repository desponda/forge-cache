//! Check a proposed first triple without opening sockets or storage.
//! Run once per process because the guest command selects its mode once.
#![forbid(unsafe_code)]

#[path = "../../native/service/src/guest.rs"]
pub mod guest;

use std::{
    collections::{HashMap, HashSet},
    io::{self, Read},
    net::SocketAddrV4,
    process::ExitCode,
};

type Check<T> = Result<T, &'static str>;

fn label(text: &str) -> bool {
    text.starts_with(|c: char| c.is_ascii_lowercase())
        && text.len() <= 63
        && text
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn endpoint(text: &str) -> Check<SocketAddrV4> {
    text.parse::<SocketAddrV4>()
        .ok()
        .filter(|addr| addr.ip().is_private() && addr.port() > 0)
        .ok_or("expected private IPv4 and a nonzero port")
}

struct Plan {
    owners: [SocketAddrV4; 3],
    voters: [SocketAddrV4; 3],
}

fn check_volume<'a>(
    role: &str,
    addr: SocketAddrV4,
    fields: &[&'a str],
    sockets: &mut HashSet<SocketAddrV4>,
    volumes: &mut HashSet<&'a str>,
) -> Check<()> {
    if !sockets.insert(addr) {
        return Err("duplicate peer socket");
    }
    let volume = if role == "voter" {
        let (peer, tail) = fields.split_first().ok_or("missing peer port")?;
        let port = peer
            .parse::<u16>()
            .ok()
            .filter(|&p| p != 0 && p.to_string() == *peer)
            .ok_or("invalid peer port")?;
        if !sockets.insert(SocketAddrV4::new(*addr.ip(), port)) {
            return Err("duplicate peer socket");
        }
        tail
    } else {
        fields
    };
    let ["durable", id] = volume else {
        return Err("expected durable volume and identifier");
    };
    if !label(id) {
        return Err("invalid volume identifier");
    }
    if !volumes.insert(*id) {
        return Err("duplicate volume");
    }
    Ok(())
}

fn parse(input: &str) -> Check<Plan> {
    let mut rows = input.split_terminator('\n');
    if rows.next() != Some("standard acks=3 quorum=2") {
        return Err("expected strict standard policy");
    }
    let client = endpoint(
        rows.next()
            .and_then(|s| s.strip_prefix("client "))
            .ok_or("expected client")?,
    )?;
    let mut hosts = HashMap::new();
    let mut ips = HashMap::new();
    let mut routers = HashSet::new();
    let mut ports = HashSet::new();
    let mut sockets = HashSet::new();
    let mut volumes = HashSet::new();
    let mut plan = Plan {
        owners: [client; 3],
        voters: [client; 3],
    };

    // Any single domain can remove at most one member of each role.
    // An owner and voter may share a host, but never a volume.
    for (role, count, missing) in [
        ("router", 2, "expected router"),
        ("owner", 3, "expected owner"),
        ("voter", 3, "expected voter"),
    ] {
        let mut role_hosts = HashSet::new();
        let mut domains = HashSet::new();
        for i in 0..count {
            let fields: Vec<_> = rows.next().ok_or(missing)?.split(' ').collect();
            let &[name, host, domain, address, ref rest @ ..] = fields.as_slice() else {
                return Err(missing);
            };
            if name != role || !label(host) || !label(domain) {
                return Err(missing);
            }
            if !role_hosts.insert(host) {
                return Err("repeated host within role");
            }
            if !domains.insert(domain) {
                return Err("repeated failure domain within role");
            }
            if hosts.insert(host, domain).is_some_and(|old| old != domain) {
                return Err("inconsistent host domain");
            }
            let addr = endpoint(address)?;
            let ip = *addr.ip();
            if ip == *client.ip() {
                return Err("client address must be independent of backends");
            }
            if ips.insert(ip, host).is_some_and(|old| old != host) {
                return Err("address belongs to another host");
            }
            // Config::validate compares bare ports across all voters and
            // owners, even when the planned addresses are different.
            if !ports.insert(addr.port()) && role != "router" {
                return Err("catalog port collision with another member or router");
            }
            if role == "router" {
                if !rest.is_empty() {
                    return Err("unexpected router fields");
                }
                routers.insert(ip);
                continue;
            }
            if routers.contains(&ip) {
                return Err("router address used for storage or metadata");
            }
            check_volume(role, addr, rest, &mut sockets, &mut volumes)?;
            if role == "voter" {
                plan.voters[i] = addr;
            } else {
                plan.owners[i] = addr;
            }
        }
    }
    if rows.next().is_some() {
        return Err("extra row");
    }
    Ok(plan)
}

fn runtime(plan: Plan) -> Check<ExitCode> {
    // Ordinary commands in a guest-enabled binary keep the local resolver.
    let owners = plan.owners.map(|a| a.port());
    let voters = plan.voters.map(|a| a.port());
    if !owners
        .iter()
        .all(|&p| guest::destination(p).is_ok_and(|ip| ip.is_loopback()))
        || !voters.iter().all(|&p| guest::metadata(p).is_loopback())
    {
        return Err("ordinary routing changed, recheck the host contract");
    }
    eprintln!("BLOCKED ordinary owner and voter destinations are loopback");
    guest::router(false);
    // Validate the ordered triples before calling the fixed voter resolver.
    if guest::validate_catalog(voters, &[owners]).is_err() {
        eprintln!("BLOCKED guest bootstrap rejects these ports");
    } else if plan
        .owners
        .iter()
        .all(|a| guest::destination(a.port()).is_ok_and(|ip| ip != *a.ip()))
        && plan
            .voters
            .iter()
            .all(|a| guest::metadata(a.port()) != *a.ip())
    {
        eprintln!("BLOCKED guest ports match but all six destinations differ");
    } else {
        return Err("guest routing changed, recheck the host contract");
    }
    Ok(ExitCode::FAILURE)
}

fn run() -> Check<ExitCode> {
    let args: Vec<_> = std::env::args_os().skip(1).take(2).collect();
    let plan_only = match args.as_slice() {
        [flag] if flag == "--plan-only" => true,
        [flag] if flag == "--runtime" => false,
        _ => return Err("usage: preflight --plan-only|--runtime < PLAN"),
    };
    let mut input = String::new();
    io::stdin()
        .take(4097)
        .read_to_string(&mut input)
        .map_err(|_| "invalid input")?;
    if input.len() > 4096 || !input.ends_with('\n') {
        return Err("expected newline-terminated plan of at most 4096 bytes");
    }
    let plan = parse(&input)?;
    if !plan_only {
        return runtime(plan);
    }
    println!("PLAN ONLY routers=2 owners=3 voters=3 acks=3 quorum=2 volumes=6");
    Ok(ExitCode::SUCCESS)
}

fn main() -> ExitCode {
    run().unwrap_or_else(|error| {
        eprintln!("{error}");
        ExitCode::from(2)
    })
}
