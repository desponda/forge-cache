//! The client consumes one verified frame, observes source death, and drains the
//! remaining buffered bytes through clean EOF. Router counters must show one attempt.
use super::{CALL, Result, START, api, catalog::Catalog, connect, rpc, service};
use crate::{support::TestRoot, wire::google::bytestream as bs};
use std::{os::unix::process::ExitStatusExt, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpStream,
    time::timeout,
};
use tonic::{Request, transport::Channel};

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires trusted local etcd and etcdctl binaries on Linux"]
async fn deferred_download_finishes_exactly_after_its_owner_is_lost_after_progress() -> Result<()> {
    timeout(Duration::from_secs(120), async {
        let root = TestRoot::new()?;
        let mut catalog = Catalog::start_with_restart_ports(&root).await;
        let mut unreopened = None;
        let result = exercise(&root, &mut catalog, &mut unreopened).await;
        let cleanup = if let Some(slot) = unreopened {
            catalog
                .stop_with_dead_owner(slot)
                .await
                .map_err(|error| -> Box<dyn std::error::Error> { error.into() })
        } else {
            catalog.stop().await;
            Ok(())
        };
        match (result, cleanup) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(test), Ok(())) => Err(test),
            (Ok(()), Err(cleanup)) => Err(cleanup),
            (Err(test), Err(cleanup)) => Err(format!("{test}; cleanup failed: {cleanup}").into()),
        }
    })
    .await?
}

fn request<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(CALL);
    request
}

async fn route_reads(router: &crate::support::Service) -> Result<[(u64, u64); 3]> {
    let address = router
        .ready
        .inventory
        .ok_or("router inventory listener missing")?;
    let mut socket = TcpStream::connect(address).await?;
    socket
        .write_all(
            format!("GET /metrics HTTP/1.1\r\nHost: {address}\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await?;
    let mut response = Vec::new();
    socket.take(32 << 10).read_to_end(&mut response).await?;
    let response = std::str::from_utf8(&response)?;
    let (_, body) = response
        .split_once("\r\n\r\n")
        .ok_or("metrics response lacked body")?;
    let metric = |name: &str| -> Result<u64> {
        let mut rows = body.lines().filter_map(|line| line.strip_prefix(name));
        let value = rows
            .next()
            .and_then(|value| value.strip_prefix(' '))
            .ok_or_else(|| format!("router metric missing: {name}"))?
            .parse()?;
        if rows.next().is_some() {
            return Err(format!("duplicate router metric: {name}").into());
        }
        Ok(value)
    };
    let peer = |peer: usize| -> Result<(u64, u64)> {
        let attempts = metric(&format!(
            "forge_mirror_read_attempts_total{{group=\"0\",peer=\"{peer}\"}}"
        ))?;
        let selected = metric(&format!(
            "forge_mirror_read_selected_items_total{{group=\"0\",peer=\"{peer}\"}}"
        ))?;
        Ok((attempts, selected))
    };
    Ok([peer(0)?, peer(1)?, peer(2)?])
}

fn unique_source(before: &[(u64, u64); 3], after: &[(u64, u64); 3]) -> Result<usize> {
    let deltas: Vec<_> = before
        .iter()
        .zip(after)
        .enumerate()
        .map(
            |(slot, (&(attempts_before, selected_before), &(attempts_after, selected_after)))| {
                let attempts = attempts_after
                    .checked_sub(attempts_before)
                    .ok_or("attempt counter reset")?;
                let selected = selected_after
                    .checked_sub(selected_before)
                    .ok_or("selected counter reset")?;
                Ok((slot, attempts, selected))
            },
        )
        .collect::<Result<Vec<_>>>()?;
    let changed: Vec<_> = deltas
        .iter()
        .filter(|(_, attempts, selected)| *attempts != 0 || *selected != 0)
        .collect();
    if changed.len() != 1 || changed[0].1 != 1 || changed[0].2 != 1 {
        return Err(format!(
            "expected one successful single-peer read, got {before:?} -> {after:?}"
        )
        .into());
    }
    Ok(changed[0].0)
}

async fn publish(channel: &Channel, bytes: Vec<u8>) -> Result<rpc::Blob> {
    let blob = rpc::Blob::new(bytes);
    let action = rpc::digest(b"midstream owner loss action key");
    let expected = api::ActionResult {
        exit_code: 0,
        output_files: vec![api::OutputFile {
            path: "artifact.bin".into(),
            digest: Some(blob.digest.clone()),
            ..Default::default()
        }],
        ..Default::default()
    };
    let mut cas = api::content_addressable_storage_client::ContentAddressableStorageClient::new(
        channel.clone(),
    );
    let reply = cas
        .batch_update_blobs(request(api::BatchUpdateBlobsRequest {
            digest_function: 1,
            requests: vec![api::batch_update_blobs_request::Request {
                digest: Some(blob.digest.clone()),
                data: blob.bytes.clone(),
                ..Default::default()
            }],
            ..Default::default()
        }))
        .await?
        .into_inner();
    let [write]: [_; 1] = reply
        .responses
        .try_into()
        .map_err(|_| "wrong CAS write count")?;
    if write.digest.as_ref() != Some(&blob.digest)
        || write.status.as_ref().is_some_and(|status| status.code != 0)
    {
        return Err(format!("CAS write was not acknowledged: {write:?}").into());
    }

    let mut actions = api::action_cache_client::ActionCacheClient::new(channel.clone());
    let echoed = actions
        .update_action_result(request(api::UpdateActionResultRequest {
            action_digest: Some(action.clone()),
            action_result: Some(expected.clone()),
            digest_function: 1,
            ..Default::default()
        }))
        .await?
        .into_inner();
    if echoed != expected {
        return Err("ActionCache update changed its result".into());
    }
    let hit = actions
        .get_action_result(request(api::GetActionResultRequest {
            action_digest: Some(action.clone()),
            digest_function: 1,
            ..Default::default()
        }))
        .await?
        .into_inner();
    if hit != expected {
        return Err("expected exact ActionCache hit before the deferred download".into());
    }
    Ok(blob)
}

async fn exercise(
    root: &TestRoot,
    catalog: &mut Catalog,
    unreopened: &mut Option<usize>,
) -> Result<()> {
    let mut command = service("quorum-router");
    command
        .arg(&catalog.config)
        .arg("0")
        .env("FORGE_MIRROR_ACKS", "2")
        .env("FORGE_INVENTORY_PORT", "0")
        .env_remove("FORGE_FRONTEND_RAM_BYTES");
    let mut router = root.start(command, START)?;
    let result = run_download(root, catalog, &router, unreopened).await;
    let stopped = router.terminate(START);
    match (result, stopped) {
        (Ok(()), Ok(exit)) if exit.status.success() => Ok(()),
        (Err(error), _) => Err(error),
        (_, Err(error)) => Err(error.into()),
        (_, Ok(exit)) => Err(format!("router shutdown failed: {exit:?}").into()),
    }
}

async fn run_download(
    root: &TestRoot,
    catalog: &mut Catalog,
    router: &crate::support::Service,
    unreopened: &mut Option<usize>,
) -> Result<()> {
    let mut bytes = Vec::with_capacity(1 << 20);
    for index in 0..(1 << 20) {
        bytes.push(((index * 37 + (index >> 8) * 19 + 11) % 251) as u8);
    }
    let ledger = bytes.clone();
    let channel = connect(router.ready.address).await?;
    let blob = publish(&channel, bytes).await?;
    let before = route_reads(router).await?;

    let mut stream = bs::byte_stream_client::ByteStreamClient::new(channel)
        .max_decoding_message_size((64 << 10) + 64)
        .read(request(bs::ReadRequest {
            resource_name: format!("blobs/{}/{}", blob.digest.hash, blob.digest.size_bytes),
            ..Default::default()
        }))
        .await?
        .into_inner();
    let first = timeout(CALL, stream.message())
        .await??
        .ok_or("empty ByteStream response")?;
    if first.data.is_empty()
        || first.data.len() >= ledger.len()
        || first.data.as_ref() != &ledger[..first.data.len()]
    {
        return Err("first real response frame did not match the independent ledger".into());
    }
    let after_first = route_reads(router).await?;
    let source = unique_source(&before, &after_first)?;
    let address = catalog.owners[source].ready.address;
    let pin = super::replace::pin(&catalog.owners[source], None).await?;
    let dead = catalog.owners[source].crash(START)?;
    let expected_kill =
        dead.status.signal() == Some(rustix::process::Signal::KILL.as_raw_nonzero().get() as i32);

    // The router emits frames only after its source is completely verified.
    // The client drains after observing death. Transport may already have
    // buffered the remaining frames and trailers before the owner died.
    let download = async {
        let mut offset = first.data.len();
        while let Some(frame) = timeout(CALL, stream.message()).await?? {
            let end = offset
                .checked_add(frame.data.len())
                .ok_or("download offset overflow")?;
            if frame.data.is_empty() || ledger.get(offset..end) != Some(frame.data.as_ref()) {
                return Err(format!("wrong response bytes at offset {offset}").into());
            }
            offset = end;
        }
        if offset != ledger.len() {
            return Err(format!(
                "short response: received {offset} of {} bytes",
                ledger.len()
            )
            .into());
        }
        if rpc::digest(&ledger) != blob.digest {
            return Err("independent expected-byte ledger did not match its digest".into());
        }
        if route_reads(router).await? != after_first {
            return Err("owner loss caused another router replica read during stream drain".into());
        }
        Ok::<_, Box<dyn std::error::Error>>(())
    }
    .await;

    // Restore the killed process before normal Catalog cleanup. This is a
    // strict reopen of its original owner directory and pinned port.
    let mut command = root.owner(&root.path().join(format!("owner-{source}")), address.port());
    command
        .env("FORGE_REQUIRE_EXISTING_STORE", "1")
        .env("FORGE_INVENTORY_PORT", "0");
    let reopened = root.start(command, START);
    match (download, reopened) {
        (Ok(()), Ok(owner)) if expected_kill => {
            catalog.owners[source] = owner;
            let reopened = &catalog.owners[source];
            assert_eq!(reopened.ready.address, address);
            assert_eq!(super::replace::pin(reopened, Some(&pin)).await?, pin);
            Ok(())
        }
        (Ok(()), Ok(owner)) => {
            catalog.owners[source] = owner;
            Err(format!("owner did not exit by SIGKILL: {dead:?}").into())
        }
        (Err(error), Ok(owner)) => {
            catalog.owners[source] = owner;
            if expected_kill {
                Err(error)
            } else {
                Err(format!("{error}; owner did not exit by SIGKILL: {dead:?}").into())
            }
        }
        (Ok(()), Err(error)) => {
            *unreopened = Some(source);
            Err(format!("owner reopen failed after exact download: {error:?}").into())
        }
        (Err(read), Err(reopen)) => {
            *unreopened = Some(source);
            Err(format!("{read}; owner reopen failed: {reopen:?}").into())
        }
    }
}
