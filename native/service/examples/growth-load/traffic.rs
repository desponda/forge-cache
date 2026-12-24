use crate::{
    api::{
        BatchReadBlobsRequest, BatchUpdateBlobsRequest, batch_update_blobs_request,
        content_addressable_storage_client::ContentAddressableStorageClient,
    },
    fixture::{Blob, Fixture},
};
use serde_json::{Value, json};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use tokio::{
    sync::watch,
    time::{Instant, MissedTickBehavior, interval, timeout},
};
use tonic::{
    Request, Status,
    transport::{Channel, Endpoint},
};

const RPC_LIMIT: Duration = Duration::from_secs(2);
type Client = ContentAddressableStorageClient<Channel>;

#[derive(Debug)]
pub enum Fault {
    Rpc(tonic::Code),
    Item(i32),
    Invalid(&'static str),
}

impl std::fmt::Display for Fault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self:?}")
    }
}

impl std::error::Error for Fault {}

impl From<Status> for Fault {
    fn from(error: Status) -> Self {
        Self::Rpc(error.code())
    }
}

pub fn client(port: u16) -> Client {
    assert_ne!(port, 0);
    let endpoint = Endpoint::from_shared(format!("http://127.0.0.1:{port}")).unwrap();
    Client::new(endpoint.connect_timeout(RPC_LIMIT).connect_lazy())
        .max_decoding_message_size(128 << 10)
}

pub async fn put(client: &mut Client, blob: &Blob) -> Result<(), Fault> {
    let mut request = Request::new(BatchUpdateBlobsRequest {
        requests: vec![batch_update_blobs_request::Request {
            digest: Some(blob.digest.clone()),
            data: blob.bytes.clone(),
            ..Default::default()
        }],
        ..Default::default()
    });
    request.set_timeout(RPC_LIMIT);
    let reply = timeout(RPC_LIMIT, client.batch_update_blobs(request))
        .await
        .map_err(|_| Fault::Rpc(tonic::Code::DeadlineExceeded))??
        .into_inner();
    let [item] = reply.responses.as_slice() else {
        return Err(Fault::Invalid("write response count"));
    };
    if item.digest.as_ref() != Some(&blob.digest) {
        return Err(Fault::Invalid("write digest"));
    }
    check_status(item.status.as_ref().map(|status| status.code))
}

fn check_status(code: Option<i32>) -> Result<(), Fault> {
    match code {
        None | Some(0) => Ok(()),
        Some(code) => Err(Fault::Item(code)),
    }
}

pub async fn get(client: &mut Client, blob: &Blob) -> Result<(), Fault> {
    let mut request = Request::new(BatchReadBlobsRequest {
        digests: vec![blob.digest.clone()],
        ..Default::default()
    });
    request.set_timeout(RPC_LIMIT);
    let reply = timeout(RPC_LIMIT, client.batch_read_blobs(request))
        .await
        .map_err(|_| Fault::Rpc(tonic::Code::DeadlineExceeded))??
        .into_inner();
    let [item] = reply.responses.as_slice() else {
        return Err(Fault::Invalid("read response count"));
    };
    if item.digest.as_ref() != Some(&blob.digest) || item.compressor != 0 {
        return Err(Fault::Invalid("read digest or compressor"));
    }
    if item.status.as_ref().is_some_and(|status| status.code != 0) && !item.data.is_empty() {
        return Err(Fault::Invalid("unexpected data in failed read"));
    }
    check_status(item.status.as_ref().map(|status| status.code))?;
    if item.data.as_ref() != blob.bytes.as_slice() {
        return Err(Fault::Invalid("read bytes"));
    }
    Ok(())
}

pub struct Sample {
    start: Instant,
    end: Instant,
    outcome: Result<(), Fault>,
}

pub struct Lane {
    pub group: usize,
    pub writes: bool,
    samples: Vec<Sample>,
}

impl Lane {
    pub fn acknowledged(&self) -> impl Iterator<Item = usize> + '_ {
        assert!(self.writes);
        self.samples
            .iter()
            .enumerate()
            .filter_map(|(i, s)| s.outcome.is_ok().then_some(i))
    }

    pub fn attempts(&self) -> usize {
        self.samples.len()
    }

    pub fn report(&self, start: Instant, end: Instant) -> Value {
        let mut success_ns: Vec<_> = Vec::new();
        let mut errors = BTreeMap::new();
        for sample in self
            .samples
            .iter()
            .filter(|sample| sample.start >= start && sample.end <= end)
        {
            match &sample.outcome {
                Ok(()) => {
                    success_ns.push(sample.end.duration_since(sample.start).as_nanos() as u64)
                }
                Err(Fault::Rpc(code)) => {
                    *errors.entry(format!("rpc:{code:?}")).or_insert(0u32) += 1
                }
                Err(Fault::Item(code)) => {
                    *errors.entry(format!("item:{code}")).or_insert(0u32) += 1
                }
                Err(Fault::Invalid(reason)) => unreachable!("{reason}"),
            }
        }
        success_ns.sort_unstable();
        let percentile = |p: usize| {
            (!success_ns.is_empty()).then(|| success_ns[(p * success_ns.len()).div_ceil(100) - 1])
        };
        let bytes = if self.writes {
            crate::fixture::FRESH_BYTES
        } else {
            crate::fixture::SEED_BYTES
        };
        json!({
            "group": self.group,
            "operation": if self.writes { "write" } else { "read" },
            "successes": success_ns.len(),
            "successful_bytes": success_ns.len() * bytes,
            "errors": errors,
            "p50_ns": percentile(50),
            "p95_ns": percentile(95),
            "p99_ns": percentile(99),
        })
    }
}

pub async fn lane(
    port: u16,
    fixture: Arc<Fixture>,
    group: usize,
    writes: bool,
    mut stop: watch::Receiver<bool>,
) -> Result<Lane, Fault> {
    let mut client = client(port);
    let mut samples = Vec::new();
    let mut clock = interval(Duration::from_millis(if writes { 80 } else { 10 }));
    clock.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let limit = if writes {
        fixture.fresh[group].len()
    } else {
        6144
    };
    loop {
        tokio::select! {
            biased;
            _ = stop.changed() => break,
            _ = clock.tick() => {}
        }
        let index = samples.len();
        if index == limit {
            return Err(Fault::Invalid(
                "foreground lane exhausted its operation budget",
            ));
        }
        let start = Instant::now();
        let outcome = if writes {
            put(&mut client, &fixture.fresh[group][index]).await
        } else {
            get(&mut client, &fixture.hot[group]).await
        };
        let end = Instant::now();
        if let Err(Fault::Invalid(reason)) = outcome {
            return Err(Fault::Invalid(reason));
        }
        samples.push(Sample {
            start,
            end,
            outcome,
        });
    }
    Ok(Lane {
        group,
        writes,
        samples,
    })
}
