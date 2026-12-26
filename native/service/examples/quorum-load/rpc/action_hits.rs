//! Serial, bounded ActionCache hit replay against a disposable shared router pair.
use super::{Blob, MAX_MESSAGE, Result, SHA256, api, strict};
use crate::{BATCH, BYTES, corpus, wave};
use prost::Message as _;
use serde_json::{Value, json};
use std::collections::BTreeSet;
use tokio::time::Instant;
use tonic::Code;

pub(crate) const USAGE: &str = "usage: quorum-load action-hits PORT_A PORT_B [--split-22]";
const GET: &str = "/build.bazel.remote.execution.v2.ActionCache/GetActionResult";
const PUT: &str = "/build.bazel.remote.execution.v2.ActionCache/UpdateActionResult";
const WIDTHS: [usize; 3] = [1, 8, 64];
const SPLIT: [usize; 2] = [17, 5];
const FIRST: u64 = 100000;
const WARM: usize = 4;
const CALLS: usize = 32;

struct Action {
    key: api::Digest,
    result: api::ActionResult,
    width: usize,
}

impl Action {
    fn new(key: api::Digest, blobs: &[Blob]) -> Self {
        let first = blobs[0].digest.clone();
        Self {
            key,
            width: blobs.len(),
            result: api::ActionResult {
                output_files: blobs
                    .iter()
                    .enumerate()
                    .map(|(index, blob)| api::OutputFile {
                        path: format!("out-{index:02}.bin"),
                        digest: Some(blob.digest.clone()),
                        ..Default::default()
                    })
                    .collect(),
                stdout_digest: Some(first.clone()),
                stderr_digest: Some(first),
                ..Default::default()
            },
        }
    }

    fn check(&self, observed: &api::ActionResult) -> Result<()> {
        if *observed != self.result {
            return Err(format!("width {} returned a different ActionResult", self.width).into());
        }
        Ok(())
    }

    fn lookup(&self) -> api::GetActionResultRequest {
        api::GetActionResultRequest {
            action_digest: Some(self.key.clone()),
            digest_function: SHA256,
            ..Default::default()
        }
    }

    fn update(&self) -> api::UpdateActionResultRequest {
        api::UpdateActionResultRequest {
            action_digest: Some(self.key.clone()),
            action_result: Some(self.result.clone()),
            digest_function: SHA256,
            ..Default::default()
        }
    }
}

fn split_fixture() -> Result<Vec<Blob>> {
    let mut groups = [Vec::new(), Vec::new()];
    for id in 0_u8..128 {
        let data = vec![id; BYTES];
        let hash = corpus::digest(&data);
        let group = usize::from(hash[0] & 1);
        if groups[group].len() < SPLIT[group] {
            groups[group].push(Blob {
                digest: api::Digest {
                    hash: format!("{hash:x}"),
                    size_bytes: BYTES as i64,
                },
                data,
            });
        }
    }
    if groups.each_ref().map(Vec::len) != SPLIT {
        return Err("fixture does not cover both initial groups".into());
    }
    Ok(groups.into_iter().flatten().collect())
}

fn split_action(blobs: &[Blob]) -> Action {
    let key = b"two-group small action proof acceptance";
    let hash = corpus::digest(key);
    let key = api::Digest {
        hash: format!("{hash:x}"),
        size_bytes: key.len() as i64,
    };
    let mut action = Action::new(key, blobs);
    action.result.stderr_digest = Some(blobs[SPLIT[0]].digest.clone());
    for (index, file) in action.result.output_files.iter_mut().enumerate() {
        file.path = format!("out/{index}.bin");
    }
    action
}

fn ports(args: &[String]) -> Result<[u16; 2]> {
    let [first, second] = args else {
        return Err(USAGE.into());
    };
    let ports = [first.parse()?, second.parse()?];
    if ports.contains(&0) || ports[0] == ports[1] {
        return Err(USAGE.into());
    }
    Ok(ports)
}

fn refuse(
    reply: std::result::Result<api::ActionResult, strict::Failure>,
    expected: Code,
) -> Result<()> {
    match reply {
        Err(strict::Failure::Before(status)) if status.code() == expected => Ok(()),
        Err(error) => Err(format!("expected {expected}, got {error}").into()),
        Ok(_) => Err(format!("expected {expected}, got an ActionCache hit").into()),
    }
}

fn successful(observation: super::Observation, count: usize) -> Result<()> {
    if observation.transport != Code::Ok
        || observation.fatal.is_some()
        || !observation
            .items
            .as_ref()
            .is_some_and(|items| items.len() == count && items.iter().all(|&code| code == Code::Ok))
    {
        return Err(format!(
            "CAS proof failed for {count} items: {:?} {:?} {:?}",
            observation.transport, observation.items, observation.fatal
        )
        .into());
    }
    Ok(())
}

pub(crate) async fn run(args: &[String]) -> Result<Value> {
    let (split, port_args) = match args.split_last() {
        Some((flag, rest)) if flag == "--split-22" => (true, rest),
        _ => (false, args),
    };
    let ports = ports(port_args)?;
    let (a, b) = tokio::try_join!(super::connect(ports[0]), super::connect(ports[1]))?;
    let blobs: Vec<_> = if split {
        split_fixture()?
    } else {
        (FIRST..FIRST + 64).map(Blob::new).collect()
    };
    let unseeded = [Blob::new(FIRST + 64)];
    let actions: Vec<_> = if split {
        vec![split_action(&blobs)]
    } else {
        WIDTHS
            .iter()
            .enumerate()
            .map(|(slot, &width)| {
                Action::new(Blob::new(FIRST + 65 + slot as u64).digest, &blobs[..width])
            })
            .collect()
    };
    let negative = Action::new(Blob::new(FIRST + 68).digest, &unseeded);
    let distinct: BTreeSet<_> = blobs
        .iter()
        .chain(&unseeded)
        .map(|blob| &blob.digest.hash)
        .collect();
    if distinct.len() != blobs.len() + 1 {
        return Err("fixture has repeated CAS objects".into());
    }
    for channel in [&a, &b] {
        super::require_routed_missing(channel.clone(), &blobs).await?;
        super::require_routed_missing(channel.clone(), &unseeded).await?;
    }
    for action in actions.iter().chain(std::iter::once(&negative)) {
        for channel in [&a, &b] {
            refuse(
                strict::unary(channel.clone(), GET, action.lookup(), MAX_MESSAGE).await,
                Code::NotFound,
            )?;
        }
    }
    let batches: Vec<_> = blobs
        .chunks(BATCH)
        .map(|chunk| chunk.iter().collect::<Vec<_>>())
        .collect();
    for batch in &batches {
        successful(super::write(a.clone(), batch).await, batch.len())?;
        successful(super::read(b.clone(), batch).await, batch.len())?;
    }
    for action in &actions {
        action.check(&strict::unary(a.clone(), PUT, action.update(), MAX_MESSAGE).await?)?;
    }
    refuse(
        strict::unary(a.clone(), PUT, negative.update(), MAX_MESSAGE).await,
        Code::FailedPrecondition,
    )?;

    let mut samples = vec![Vec::with_capacity(CALLS); actions.len()];
    let mut first_hit_ns = None;
    for pass in 0..WARM + CALLS {
        // Rotate the order without concurrent requests or a fixed warm-cache
        // advantage for one width. Repeat the same action key in each cell.
        for step in 0..actions.len() {
            let index = (pass + step) % actions.len();
            let action = &actions[index];
            let channel = b.clone();
            let query = action.lookup();
            let started = Instant::now();
            let result: api::ActionResult = strict::unary(channel, GET, query, MAX_MESSAGE)
                .await
                .map_err(|error| {
                format!("width {} lookup {}: {error}", action.width, pass + 1)
            })?;
            let elapsed = u64::try_from(started.elapsed().as_nanos())?;
            action.check(&result)?;
            if split && pass == 0 {
                first_hit_ns = Some(elapsed);
            }
            if pass >= WARM {
                samples[index].push(elapsed);
            }
        }
    }
    for channel in [&a, &b] {
        for batch in &batches {
            successful(super::read(channel.clone(), batch).await, batch.len())?;
        }
        refuse(
            strict::unary(channel.clone(), GET, negative.lookup(), MAX_MESSAGE).await,
            Code::NotFound,
        )?;
        super::require_routed_missing(channel.clone(), &unseeded).await?;
    }
    let cells: Vec<_> = actions
        .iter()
        .zip(samples)
        .map(|(action, mut samples)| {
            samples.sort_unstable();
            json!({
                "action_sha256": action.key.hash,
                "distinct_dependencies": action.width,
                "references": action.width + 2,
                "logical_dependency_bytes": action.width * BYTES,
                "warm_calls": WARM, "successful_timed_calls": samples.len(),
                "rpc_ns": wave::percentiles(&samples),
                "samples_ns_sorted": samples,
            })
        })
        .collect();
    let mut report = json!({
        "schema": "forge-quorum-action-hits-v1", "passed": true, "ports": ports,
        "payload_bytes": BYTES, "seeded_objects": blobs.len(), "published_actions": actions.len(),
        "missing_dependency_update": "FAILED_PRECONDITION", "missing_action_on_both": true,
        "exact_cas_readback_on_both": true, "cells": cells,
    });
    if split {
        let action = &actions[0];
        report["split_22"] = json!({
            "dependencies_by_group": SPLIT,
            "action_result_sha256": format!("{:x}", corpus::digest(&action.result.encode_to_vec())),
            "first_hit_rpc_ns": first_hit_ns.ok_or("missing first-hit timing")?,
        });
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn split_fixture_matches_the_process_test_widths_and_exact_group_payloads() {
        // Independently derived first IDs for each initial group.
        let ids = [
            1, 2, 6, 8, 9, 10, 17, 18, 22, 23, 24, 29, 31, 32, 36, 37, 40, 0, 3, 4, 5, 7,
        ];
        let blobs = split_fixture().unwrap();
        let expected = ids.iter().map(|&id| vec![id; BYTES]).collect::<Vec<_>>();
        assert!(blobs.iter().map(|blob| &blob.data).eq(expected.iter()));
        let action = split_action(&blobs);
        assert_eq!(action.width, 22);
        assert_eq!(action.result.stdout_digest.as_ref(), Some(&blobs[0].digest));
        assert_eq!(
            action.result.stderr_digest.as_ref(),
            Some(&blobs[17].digest)
        );
        for (index, (file, blob)) in action.result.output_files.iter().zip(&blobs).enumerate() {
            assert_eq!(file.path, format!("out/{index}.bin"));
            assert_eq!(file.digest.as_ref(), Some(&blob.digest));
        }
    }

    #[test]
    fn each_width_binds_real_files_and_repeats_the_first_digest_only() {
        let blobs: Vec<_> = (FIRST..FIRST + 64).map(Blob::new).collect();
        for width in WIDTHS {
            let action = Action::new(Blob::new(FIRST + 65).digest, &blobs[..width]);
            let result = &action.result;
            assert_eq!(result.output_files.len(), width);
            let mut hashes = BTreeSet::new();
            for (file, blob) in result.output_files.iter().zip(&blobs) {
                assert_eq!(file.digest.as_ref(), Some(&blob.digest));
                assert_eq!(blob.digest.size_bytes, BYTES as i64);
                assert!(hashes.insert(&blob.digest.hash));
            }
            assert_eq!(result.stdout_digest.as_ref(), Some(&blobs[0].digest));
            assert_eq!(result.stderr_digest.as_ref(), Some(&blobs[0].digest));
            assert!(action.check(result).is_ok());
            let mut wrong = result.clone();
            wrong.output_files[0].digest = Some(blobs[1].digest.clone());
            assert!(action.check(&wrong).is_err());
            assert!(action.check(&api::ActionResult::default()).is_err());
        }
    }
}
