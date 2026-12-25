//! Read each synthetic CAS record from its three independently expected owners.
use super::{
    Result, USAGE,
    corpus::{BYTES, Record},
    decimal, emit, failure, micros,
    placement::Placement,
    rpc::{Network, Owner},
    valid_range,
};
use serde_json::json;
use std::{collections::HashSet, time::Instant};

#[derive(Debug)]
pub(super) struct Options {
    old_ports: [u16; 3],
    new_ports: [u16; 3],
    network: Network,
    weight: u16,
    first: u64,
    count: u64,
}

fn triple(raw: &str) -> Result<[u16; 3]> {
    let mut split = raw.split(',');
    let [Some(a), Some(b), Some(c), None] =
        [split.next(), split.next(), split.next(), split.next()]
    else {
        return Err(failure("owner ports must be a comma-separated triple").into());
    };
    let mut ports = [0; 3];
    for (port, value) in ports.iter_mut().zip([a, b, c]) {
        *port = u16::try_from(decimal(value)?)?;
        if *port == 0 {
            return Err(failure("owner ports must be nonzero").into());
        }
    }
    Ok(ports)
}

impl Options {
    pub(super) fn parse(args: &[&str]) -> Result<Self> {
        let &[old, new, weight, first, count] = args else {
            return Err(failure(USAGE).into());
        };
        let old_ports = triple(old)?;
        let new_ports = triple(new)?;
        if old_ports
            .into_iter()
            .chain(new_ports)
            .collect::<HashSet<_>>()
            .len()
            != 6
        {
            return Err(failure("direct audit requires six distinct owner ports").into());
        }
        Self::parse_range(
            old_ports,
            new_ports,
            Network::Loopback,
            [weight, first, count],
        )
    }

    #[cfg(feature = "guest-lab")]
    pub(super) fn parse_guest(args: &[&str]) -> Result<Self> {
        let &[weight, first, count] = args else {
            return Err(failure(USAGE).into());
        };
        let [old_ports, new_ports] = super::rpc::GUEST_PORTS;
        Self::parse_range(old_ports, new_ports, Network::Guest, [weight, first, count])
    }

    fn parse_range(
        old_ports: [u16; 3],
        new_ports: [u16; 3],
        network: Network,
        [weight, first, count]: [&str; 3],
    ) -> Result<Self> {
        let weight = u16::try_from(decimal(weight)?)?;
        if !(1..=256).contains(&weight) {
            return Err(failure("append weight must be within 1..=256").into());
        }
        let first = decimal(first)?;
        let count = decimal(count)?;
        if !valid_range(first, count) {
            return Err(failure("invalid direct audit ID range").into());
        }
        Ok(Self {
            old_ports,
            new_ports,
            network,
            weight,
            first,
            count,
        })
    }
}

async fn connect([a, b, c]: [u16; 3], network: Network) -> Result<[Owner; 3]> {
    let (a, b, c) = tokio::try_join!(
        Owner::connect(a, network),
        Owner::connect(b, network),
        Owner::connect(c, network)
    )?;
    Ok([a, b, c])
}

pub(super) async fn run(options: Options) -> Result<()> {
    let started = Instant::now();
    let placement = Placement::new(options.weight).map_err(failure)?;
    let (old, new) = tokio::try_join!(
        connect(options.old_ports, options.network),
        connect(options.new_ports, options.network)
    )?;
    let old_ids = old.each_ref().map(Owner::identity);
    let new_ids = new.each_ref().map(Owner::identity);
    if old_ids.iter().chain(&new_ids).collect::<HashSet<_>>().len() != 6 {
        return Err(failure("direct audit requires six distinct storage identities").into());
    }
    let mut owners = [old, new];
    let mut counts = [0u64; 2];
    for offset in 0..options.count {
        let id = options.first + offset;
        let record = Record::new(id);
        let group = placement.group(&record.digest_bytes);
        let [a, b, c] = &mut owners[group];
        tokio::try_join!(a.verify(&record), b.verify(&record), c.verify(&record))
            .map_err(|err| failure(format!("direct ID {id} group {group}: {err}")))?;
        counts[group] += 1;
    }

    let verified = counts.iter().sum::<u64>();
    let copies = 3 * verified;
    emit(json!({
        "event": "summary",
        "mode": options.network.direct_mode(),
        "first": options.first,
        "last": options.first + (options.count - 1),
        "count": options.count,
        "weight": options.weight,
        "old_ports": options.old_ports,
        "new_ports": options.new_ports,
        "old_owner_ids": old_ids,
        "new_owner_ids": new_ids,
        "verified_items": verified,
        "verified_copies": copies,
        "verified_bytes": copies * BYTES as u64,
        "moved_items": counts[1],
        "elapsed_us": micros(started),
        "passed": true,
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn direct_parser_checks_all_six_slots_and_full_range() {
        let old = "19101,19102,19103";
        let new = "19201,19202,19203";
        for args in [
            ["19101,19101,19103", new, "1", "0", "1"],
            [old, "19101,19202,19203", "1", "0", "1"],
            [old, "19201,19202", "1", "0", "1"],
            [old, "19201,19202,19203,", "1", "0", "1"],
            [old, "19201,19202,0", "1", "0", "1"],
            [old, "19201,19202,65536", "1", "0", "1"],
            [old, "19201,19202, 19203", "1", "0", "1"],
            [old, new, "0", "0", "1"],
            [old, new, "257", "0", "1"],
            [old, new, "1", "0", "0"],
            [old, new, "1", "0", "4097"],
            [old, new, "1", "18446744073709551615", "2"],
        ] {
            assert!(Options::parse(&args).is_err(), "{args:?}");
        }
        let options = Options::parse(&[old, new, "256", "18446744073709551615", "1"]).unwrap();
        assert_eq!(options.old_ports, [19101, 19102, 19103]);
        assert_eq!(options.new_ports, [19201, 19202, 19203]);
        assert_eq!(options.first + (options.count - 1), u64::MAX);
    }

    #[test]
    fn actual_corpus_keys_can_select_different_owner_triples() {
        let placement = Placement::new(2).unwrap();
        assert_eq!(placement.group(&Record::new(1024).digest_bytes), 1);
        assert_eq!(placement.group(&Record::new(1025).digest_bytes), 0);
    }

    #[cfg(feature = "guest-lab")]
    #[test]
    fn guest_options_report_fixed_triples_in_placement_order() {
        let options = Options::parse_guest(&["2", "1024", "2"]).unwrap();
        assert_eq!(options.network.direct_mode(), "guest-direct");
        assert_eq!(options.old_ports, [19101, 19102, 19103]);
        assert_eq!(options.new_ports, [19104, 19105, 19106]);
    }
}
