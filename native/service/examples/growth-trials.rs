//! Compare three matched paced and unpaced live-growth captures offline.
#![forbid(unsafe_code)]

#[path = "growth-trials/evidence.rs"]
mod evidence;
#[allow(dead_code)]
#[path = "support/guest_evidence.rs"]
mod guest_evidence;
#[allow(dead_code)]
#[path = "guest-cost/input.rs"]
mod input;
#[path = "growth-trials/logs.rs"]
mod logs;
#[allow(dead_code)]
#[path = "prefill-load/oracle.rs"]
mod oracle;
#[path = "guest-cost/usage.rs"]
mod usage;

use evidence::{Expansion, Expected, Timing};
use input::{invalid, number, require, text};
use logs::{Node, Phase};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    env, io,
    path::Path,
};

const TAGS: [&str; 6] = ["u1", "p1", "u2", "p2", "u3", "p3"];

fn schedule(log: &str) -> io::Result<Vec<(&str, &str)>> {
    // The runner puts truncated progress JSON in this console log. The
    // full records are only in the per-node logs.
    let mut lines = log
        .lines()
        .filter(|line| !line.is_empty() && !line.starts_with('{'));
    let mut order = Vec::with_capacity(TAGS.len());
    let mut seen = BTreeSet::new();
    let mut variants = BTreeMap::new();
    for _ in TAGS {
        let build = lines
            .next()
            .and_then(|line| line.strip_suffix("  bin/forge-service"))
            .filter(|sha| {
                sha.len() == 64
                    && sha
                        .bytes()
                        .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            })
            .ok_or_else(|| invalid("missing service build fingerprint in trial schedule"))?;
        let tag = lines
            .next()
            .and_then(|line| line.strip_suffix("exp complete"))
            .filter(|tag| TAGS.contains(tag))
            .ok_or_else(|| invalid("expected a completed expansion in trial schedule"))?;
        require(seen.insert(tag), "duplicate trial in schedule")?;
        require(
            lines.next() == Some(format!("{tag}re complete").as_str())
                && lines.next() == Some(format!("{tag}au complete").as_str()),
            "trial schedule is missing reopen or audit completion",
        )?;
        require(
            *variants.entry(tag.as_bytes()[0]).or_insert(build) == build,
            "service build changed within one variant",
        )?;
        order.push((tag, build));
    }
    require(
        lines.next().is_none(),
        "unexpected trailing trial schedule records",
    )?;
    require(
        variants[&b'u'] != variants[&b'p'],
        "paced and unpaced binaries have the same fingerprint",
    )?;
    for pair in order.as_chunks::<2>().0 {
        let a = pair[0].0.as_bytes();
        let b = pair[1].0.as_bytes();
        require(
            a[1] == b[1] && a[0] != b[0],
            "expected adjacent paced and unpaced trials within each pair",
        )?;
    }
    Ok(order)
}

fn counters(nodes: &[Node]) -> io::Result<Value> {
    let sum = |field: fn(&Node) -> u64| input::byte_sum(nodes.iter().map(field));
    let flushes = if nodes.iter().all(|node| node.flushes.is_some()) {
        Some(sum(|node| node.flushes.unwrap())?)
    } else {
        None
    };
    Ok(json!({
        "guest_block_write_bytes": sum(|node| node.block_writes)?,
        "guest_process_write_bytes": sum(|node| node.process_writes)?,
        "guest_block_flushes": flushes,
    }))
}

fn phase_cost(nodes: &[Node], bridge: [u64; 3]) -> io::Result<Value> {
    let [sent, dropped, retries] = bridge;
    Ok(json!({
        "router": counters(&nodes[..1])?,
        "original_owners": counters(&nodes[1..4])?,
        "incoming_owners": counters(&nodes[4..])?,
        "all_owners": counters(&nodes[1..])?,
        "bridge": {"sent": sent, "dropped": dropped, "retries": retries},
    }))
}

fn paired_owner_writes(baseline: &Value, paced: &Value) -> Value {
    let owners = |run: &Value, field: &str| run["cost"]["expansion"]["all_owners"][field].clone();
    json!({
        "guest_block": {
            "unpaced":owners(baseline, "guest_block_write_bytes"),
            "paced":owners(paced, "guest_block_write_bytes"),
        },
        "guest_process": {
            "unpaced":owners(baseline, "guest_process_write_bytes"),
            "paced":owners(paced, "guest_process_write_bytes"),
        },
    })
}

struct Trial {
    report: Value,
    publish_ms: u64,
    foreground: [Timing; 3],
    reopen: Timing,
}

fn trial(
    root: &Path,
    tag: &str,
    build: &str,
    expected: &mut Option<Expected>,
    boots: &mut BTreeSet<String>,
) -> io::Result<Trial> {
    let (exp, exp_bridge) = logs::phase(&root.join(format!("{tag}exp")), Phase::Expansion)?;
    let (re, re_bridge) = logs::phase(&root.join(format!("{tag}re")), Phase::Reopen)?;
    let (au, au_bridge) = logs::phase(&root.join(format!("{tag}au")), Phase::Audit)?;
    for node in exp.iter().chain(&re).chain(&au) {
        require(
            boots.insert(node.boot.clone()),
            "guest boot reused across nodes, phases or trials",
        )?;
    }
    require(
        exp[1..]
            .iter()
            .chain(&re[1..])
            .all(|node| node.events.is_empty()),
        "unexpected load or control records on a serving owner",
    )?;
    let expansion = Expansion::read(&exp[0].events)?;
    if expected.is_none() {
        *expected = Some(Expected::new(expansion.profile)?);
    }
    let expected = expected.as_ref().unwrap();
    let (seed, foreground, verified) = expansion.validate(expected)?;
    let reopen = evidence::reopened(&re[0].events, expected.profile)?;
    let audits = au[1..]
        .iter()
        .enumerate()
        .map(|(index, node)| {
            let (present, absent) = expected.audit(&node.events, index / 3)?;
            Ok(json!({"guest": index + 2, "verified": present, "expected_absent": absent}))
        })
        .collect::<io::Result<Vec<_>>>()?;
    let [begin, witness, foreground_complete, published, end] = expansion.milestones;
    let [scanned, moved, logical_bytes, destination_writes] = expansion.counters;
    let publish_ms = published - begin;
    Ok(Trial {
        report: json!({
            "trial": tag, "service_sha256": build,
            "marks_ms": {
                "append_to_publication": publish_ms,
                "append_to_copy_witness": witness - begin,
                "copy_witness_to_foreground_complete": foreground_complete - witness,
                "append_to_verified": end - begin,
            },
            "copy": {"scanned":scanned,"moved":moved,"logical_bytes":logical_bytes,"destination_writes":destination_writes},
            "seed": seed.report(),
            "foreground": {"read":foreground[0].report(),"write":foreground[1].report(),"readback":foreground[2].report()},
            "post_publication_verify": verified.report(),
            "reopened_verify": reopen.report(),
            "direct_audit": audits,
            "cost": {
                "expansion": phase_cost(&exp, exp_bridge)?,
                "reopen": phase_cost(&re, re_bridge)?,
                "audit": phase_cost(&au, au_bridge)?,
            },
        }),
        publish_ms,
        foreground,
        reopen,
    })
}

fn report(root: &Path) -> io::Result<Value> {
    let schedule_text = logs::read(&root.join("trials.log"))?;
    let order = schedule(&schedule_text)?;
    let mut boots = BTreeSet::new();
    let mut expected = None;
    let mut trials = BTreeMap::new();
    for &(tag, build) in &order {
        let result = trial(root, tag, build, &mut expected, &mut boots)
            .map_err(|err| invalid(format!("trial {tag}: {err}")))?;
        trials.insert(tag, result);
    }
    let pairs: Vec<_> = (1..=3).map(|pair| {
        let baseline = &trials[format!("u{pair}").as_str()];
        let paced = &trials[format!("p{pair}").as_str()];
        json!({
            "pair": pair,
            "publication_delta_ms": paced.publish_ms as i64 - baseline.publish_ms as i64,
            "publication_paced_over_unpaced": paced.publish_ms as f64 / baseline.publish_ms as f64,
            "foreground_p99_delta_ms": {
                "read": paced.foreground[0].p99_ms - baseline.foreground[0].p99_ms,
                "write": paced.foreground[1].p99_ms - baseline.foreground[1].p99_ms,
                "readback": paced.foreground[2].p99_ms - baseline.foreground[2].p99_ms,
            },
            "reopen_elapsed_delta_ms": paced.reopen.elapsed_ms - baseline.reopen.elapsed_ms,
            "expansion_owner_writes_bytes": paired_owner_writes(&baseline.report, &paced.report),
        })
    }).collect();
    let maxima = |variant: u8| {
        let peak = |sample: fn(&Trial) -> f64| {
            trials
                .iter()
                .filter(|(tag, _)| tag.as_bytes()[0] == variant)
                .map(|(_, trial)| sample(trial))
                .fold(0.0, f64::max)
        };
        json!({
            "read": peak(|trial| trial.foreground[0].p99_ms),
            "write": peak(|trial| trial.foreground[1].p99_ms),
            "readback": peak(|trial| trial.foreground[2].p99_ms),
            "reopened_verify": peak(|trial| trial.reopen.p99_ms),
        })
    };
    let profile = expected.unwrap().profile;
    Ok(json!({
        "schema": "forge-growth-trials-v1",
        "workload": {"seed_objects":profile.seed,"foreground_read_objects":profile.reads,
            "foreground_write_objects":profile.writes,"post_publication_seed_objects":profile.after,
            "blob_bytes":evidence::BLOB_BYTES},
        "matched_pairs": pairs,
        "max_observed_rpc_p99_ms": {"unpaced":maxima(b'u'),"paced":maxima(b'p')},
        "runs_in_capture_order": order.iter().map(|(tag, _)| &trials[tag].report).collect::<Vec<_>>(),
    }))
}

fn main() -> io::Result<()> {
    let mut args = env::args_os().skip(1);
    let (Some(root), None) = (args.next(), args.next()) else {
        return Err(invalid("usage: growth-trials CAPTURE_ROOT"));
    };
    println!("{}", report(Path::new(&root))?);
    Ok(())
}

#[cfg(test)]
#[path = "growth-trials/tests.rs"]
mod tests;
