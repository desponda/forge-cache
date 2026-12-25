use crate::{Result, wire::build::bazel::remote::execution::v2 as api};
use api::content_addressable_storage_client::ContentAddressableStorageClient;
use sha2::{Digest, Sha256};
use std::{
    net::{Ipv4Addr, SocketAddrV4},
    time::{Duration, Instant},
};
use tonic::{
    Request,
    transport::{Channel, Endpoint},
};

const DEADLINE: Duration = Duration::from_secs(10);
const MESSAGE_BYTES: usize = 2 << 20;
pub type Cas = ContentAddressableStorageClient<Channel>;

pub struct Blob {
    pub digest: api::Digest,
    data: Vec<u8>,
}

fn sha(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub fn blob(state: &mut u32, size: usize) -> Blob {
    let data: Vec<_> = (0..size)
        .map(|_| {
            *state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
            (*state >> 24) as u8
        })
        .collect();
    Blob {
        digest: api::Digest {
            hash: sha(&data),
            size_bytes: size as i64,
        },
        data,
    }
}

pub fn connect(port: u16) -> Result<Cas> {
    let address = SocketAddrV4::new(Ipv4Addr::LOCALHOST, port);
    let channel = Endpoint::from_shared(format!("http://{address}"))?
        .connect_timeout(DEADLINE)
        .connect_lazy();
    Ok(Cas::new(channel)
        .max_encoding_message_size(MESSAGE_BYTES)
        .max_decoding_message_size(MESSAGE_BYTES))
}

fn request<T>(message: T) -> Request<T> {
    let mut request = Request::new(message);
    request.set_timeout(DEADLINE);
    request
}

pub async fn call(cas: &mut Cas, items: &[Blob], put: bool, explicit_sha256: bool) -> Result<f64> {
    let digest_function = if explicit_sha256 { 1 } else { 0 };
    if put {
        let request = request(api::BatchUpdateBlobsRequest {
            requests: items
                .iter()
                .map(|item| api::batch_update_blobs_request::Request {
                    digest: Some(item.digest.clone()),
                    data: item.data.clone(),
                    compressor: 0,
                })
                .collect(),
            digest_function,
            ..Default::default()
        });
        let start = Instant::now();
        let response = tokio::time::timeout(DEADLINE, cas.batch_update_blobs(request))
            .await??
            .into_inner();
        let elapsed = milliseconds(start.elapsed());
        verify(
            items,
            response.responses.iter().map(|row| {
                (
                    row.digest.as_ref(),
                    row.status.as_ref().map_or(0, |status| status.code),
                    None,
                )
            }),
            false,
        )?;
        Ok(elapsed)
    } else {
        let request = request(api::BatchReadBlobsRequest {
            digests: items.iter().map(|item| item.digest.clone()).collect(),
            digest_function,
            ..Default::default()
        });
        let start = Instant::now();
        let response = tokio::time::timeout(DEADLINE, cas.batch_read_blobs(request))
            .await??
            .into_inner();
        let elapsed = milliseconds(start.elapsed());
        verify(
            items,
            response.responses.iter().map(|row| {
                (
                    row.digest.as_ref(),
                    row.status.as_ref().map_or(0, |status| status.code),
                    Some((row.data.as_ref(), row.compressor)),
                )
            }),
            !explicit_sha256,
        )?;
        Ok(elapsed)
    }
}

type ReplyItem<'a> = (Option<&'a api::Digest>, i32, Option<(&'a [u8], i32)>);

fn verify<'a>(
    items: &[Blob],
    rows: impl ExactSizeIterator<Item = ReplyItem<'a>>,
    hash_read: bool,
) -> Result<()> {
    if rows.len() != items.len() {
        return Err("wrong RPC response item count".into());
    }
    let mut seen = 0u32;
    for (digest, code, read) in rows {
        let index = items
            .iter()
            .position(|item| Some(&item.digest) == digest)
            .ok_or("unexpected RPC response digest or size")?;
        let bit = 1u32 << index;
        if code != 0 {
            return Err(format!("item status={code} at request item {index}").into());
        }
        if seen & bit != 0 {
            return Err(format!("duplicate RPC response for request item {index}").into());
        }
        seen |= bit;
        if let Some((data, compressor)) = read
            && (compressor != 0
                || data != items[index].data.as_slice()
                || (hash_read && sha(data) != items[index].digest.hash))
        {
            return Err("wrong RPC response payload or compressor".into());
        }
    }
    Ok(())
}

pub fn milliseconds(duration: Duration) -> f64 {
    duration.as_secs_f64() * 1000.0
}

pub fn percentile(sorted: &[f64], percent: usize) -> f64 {
    sorted[(sorted.len() * percent).div_ceil(100) - 1]
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_response_verification_is_order_independent_and_fail_closed() {
        let mut state = 42;
        let items = [blob(&mut state, 32), blob(&mut state, 32)];
        let [a, b] = &items;
        let row_a = (Some(&a.digest), 0, Some((a.data.as_slice(), 0)));
        let row_b = (Some(&b.digest), 0, Some((b.data.as_slice(), 0)));
        assert!(verify(&items, [row_b, row_a].into_iter(), true).is_ok());
        assert!(verify(&items, [row_a, row_a].into_iter(), false).is_err());
        let mut size = b.digest.clone();
        size.size_bytes -= 1;
        for bad in [
            (Some(&size), 0, row_b.2),
            (row_b.0, 8, row_b.2),
            (row_b.0, 0, Some((a.data.as_slice(), 0))),
            (row_b.0, 0, Some((b.data.as_slice(), 1))),
        ] {
            assert!(verify(&items, [row_a, bad].into_iter(), false).is_err());
        }
        assert!(verify(&items, [row_a].into_iter(), false).is_err());
    }

    #[test]
    fn every_nonzero_item_status_is_a_failure() {
        let mut state = 42;
        let items = [blob(&mut state, 16)];
        for code in (-1..=17).filter(|&code| code != 0) {
            let row = (Some(&items[0].digest), code, None);
            let error = verify(&items, [row].into_iter(), false).unwrap_err();
            assert_eq!(
                error.to_string(),
                format!("item status={code} at request item 0")
            );
        }
    }
}
