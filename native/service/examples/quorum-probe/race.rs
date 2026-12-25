//! Two-router publication races with independent, quiescent observations.

use super::{
    Client, Record, Result, Visibility, api, check_action, count_number, expect_error, failure,
    port_number,
};
use serde_json::{Value, json};
use std::error::Error as _;
use tonic::{Code, Status};

const FIRSTS: [u64; 3] = [10_000, 20_000, 30_000];
const RETRIES: u64 = 2;

#[derive(Debug)]
pub(super) struct Options {
    ports: [u16; 2],
    count: u64,
}

impl Options {
    pub(super) fn parse(first: &str, second: &str, count: &str) -> Result<Self> {
        let ports = [port_number(first)?, port_number(second)?];
        if ports[0] == ports[1] {
            return Err(failure("race requires two distinct router ports").into());
        }
        Ok(Self {
            ports,
            count: count_number(count)?,
        })
    }
}

fn contention(status: &Status) -> bool {
    // The ingress layer can also emit ABORTED for a cancelled body. Require
    // an explicit contention reason and a remote response before replaying.
    status.code() == Code::Aborted
        && status.source().is_none()
        && matches!(
            status.message(),
            "contention"
                | "concurrent metadata publication"
                | "catalog contention"
                | "catalog transaction contention"
                | "catalog publication contention"
                | "metadata contention"
                | "metadata transaction contention"
        )
}

async fn retry<T>(
    label: &str,
    mut call: impl AsyncFnMut() -> Result<std::result::Result<T, Status>>,
) -> Result<(T, u64)> {
    for refused in 0..=RETRIES {
        match call().await? {
            Ok(reply) => return Ok((reply, refused)),
            Err(status) if contention(&status) && refused < RETRIES => {
                tokio::task::yield_now().await
            }
            Err(status) => {
                return Err(failure(format!(
                    "{label} after {refused} contention retries: {status}"
                ))
                .into());
            }
        }
    }
    unreachable!("the last attempt returns even after contention")
}

fn records(round: u64) -> [Record; 3] {
    FIRSTS.map(|base| Record::new(base + round))
}

async fn require_fresh(client: &mut Client, data: &[Record; 3]) -> Result<()> {
    let digests = data
        .iter()
        .flat_map(Record::blobs)
        .map(|blob| blob.digest.clone())
        .collect();
    client.require_missing(digests).await?;
    expect_error(
        "race preflight action",
        client.action(&data[2].action).await?,
        &[Code::NotFound],
    )
}

async fn publish(client: &mut Client, record: &Record, writer: &str) -> Result<u64> {
    let mut retries = 0;
    for blob in [&record.output, &record.stderr] {
        let (_, refused) = retry("singleton BatchUpdateBlobs", async || {
            client.write_single_batch(blob).await
        })
        .await?;
        retries += refused;
    }
    let stdout = &record.stdout;
    let name = format!(
        "uploads/race-{writer}-{}/{}",
        stdout.digest.hash,
        stdout.resource()
    );
    let (_, refused) = retry("ByteStream.Write", async || {
        client.write_stream(stdout, name.clone()).await
    })
    .await?;
    Ok(retries + refused)
}

async fn overwrite(
    client: &mut Client,
    key: &api::Digest,
    candidate: &api::ActionResult,
) -> Result<u64> {
    let (acknowledged, refused) = retry("UpdateActionResult", async || {
        client.update(key, candidate).await
    })
    .await?;
    check_action("race update acknowledgement", Ok(acknowledged), candidate)?;
    Ok(refused)
}

async fn publish_round(left: &mut Client, right: &mut Client, data: &[Record; 3]) -> Result<u64> {
    let [a, b, shared] = data;
    // Join both mutation results before handling an error, so a failed call
    // does not cancel its peer or leave an in-flight client future behind.
    let (a_write, b_write) = tokio::join!(publish(left, a, "left"), publish(right, b, "right"));
    let mut retries = a_write? + b_write?;
    let (a_duplicate, b_duplicate) = tokio::join!(
        publish(left, shared, "left"),
        publish(right, shared, "right")
    );
    retries += a_duplicate? + b_duplicate?;

    let before = shared.result(true);
    retries += overwrite(left, &shared.action, &before).await?;
    let (from_left, from_right) =
        tokio::try_join!(left.action(&shared.action), right.action(&shared.action))?;
    check_action(
        "action before racing overwrites on first router",
        from_left,
        &before,
    )?;
    check_action(
        "action before racing overwrites on second router",
        from_right,
        &before,
    )?;
    let first = a.result(false);
    let second = b.result(false);
    let (a_action, b_action) = tokio::join!(
        overwrite(left, &shared.action, &first),
        overwrite(right, &shared.action, &second)
    );
    Ok(retries + a_action? + b_action?)
}

fn agreed_winners(
    left: &api::ActionResult,
    right: &api::ActionResult,
    candidates: [&api::ActionResult; 2],
) -> Result<[u8; 2]> {
    let winner = |actual: &api::ActionResult| {
        candidates
            .iter()
            .zip([1, 2])
            .find_map(|(&candidate, choice)| (candidate == actual).then_some(choice))
            .ok_or_else(|| failure("router action is not either exact overwrite"))
    };
    let [first, second] = [winner(left)?, winner(right)?];
    if first != second {
        return Err(failure("routers disagree on the action after quiescence").into());
    }
    Ok([first, second])
}

async fn verify_data(client: &mut Client, key: &api::Digest, data: &[Record; 3]) -> Result<()> {
    let mut wrong = key.clone();
    wrong.size_bytes += 1;
    expect_error(
        "mis-sized GetActionResult",
        client.action(&wrong).await?,
        &[Code::NotFound],
    )?;
    // All acknowledged payloads are checked, including the losing action's
    // closure and the shared payloads that were written through both routers.
    for record in data {
        client.check_blobs(record, Visibility::Present).await?;
        client.check_wrong_size(&record.output).await?;
    }
    Ok(())
}

pub(super) async fn run(options: Options) -> Result<Value> {
    let [first, second] = options.ports;
    let (mut left, mut right) = tokio::try_join!(Client::connect(first), Client::connect(second))?;
    for round in 0..options.count {
        let data = records(round);
        tokio::try_join!(
            require_fresh(&mut left, &data),
            require_fresh(&mut right, &data)
        )
        .map_err(|error| failure(format!("race round {round} preflight: {error}")))?;
    }
    let mut retries = 0;
    for round in 0..options.count {
        retries += publish_round(&mut left, &mut right, &records(round))
            .await
            .map_err(|error| failure(format!("race round {round} publication: {error}")))?;
    }
    drop((left, right));

    // Start observers on fresh channels after all mutations have returned.
    let (mut left, mut right) = tokio::try_join!(Client::connect(first), Client::connect(second))?;
    let mut winners: [Vec<u8>; 2] =
        std::array::from_fn(|_| Vec::with_capacity(options.count as usize));
    for round in 0..options.count {
        let data = records(round);
        let [a, b, shared] = &data;
        tokio::try_join!(
            verify_data(&mut left, &shared.action, &data),
            verify_data(&mut right, &shared.action, &data)
        )
        .map_err(|error| failure(format!("race round {round} readback: {error}")))?;
        let (from_left, from_right) =
            tokio::try_join!(left.action(&shared.action), right.action(&shared.action))?;
        let observed = agreed_winners(
            &from_left?,
            &from_right?,
            [&a.result(false), &b.result(false)],
        )
        .map_err(|error| failure(format!("race round {round} action: {error}")))?;
        for (sequence, winner) in winners.iter_mut().zip(observed) {
            sequence.push(winner);
        }
    }

    let first_wins = winners[0].iter().filter(|&&winner| winner == 1).count() as u64;
    Ok(json!({
        "schema": "forge-quorum-probe-v1",
        "mode": "race",
        "port": first,
        "second_port": second,
        "count": options.count,
        "record_starts": FIRSTS,
        "verified_records": options.count * 3,
        "agreed_actions": options.count,
        "first_router_action_wins": first_wins,
        "second_router_action_wins": options.count - first_wins,
        "router_winners": winners,
        "contention_retries": retries,
    }))
}

#[cfg(test)]
#[path = "race_tests.rs"]
mod tests;
