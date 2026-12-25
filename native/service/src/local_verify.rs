//! Pinned owner confirmation of freshly verified CAS content.
use crate::{
    Backend, Cache, incoming, parse_hash, storage_error,
    wire::forge::migration::v1::{Entry, content_verifier_server::ContentVerifier},
};
use forge_service::store::OBJECT_LIMIT;
use hyper::header::HeaderValue;
use std::io::ErrorKind;
use tonic::{Request, Response, Status};

#[derive(Clone)]
pub(crate) struct Verifier {
    cache: Cache,
    identity: HeaderValue,
}

impl Verifier {
    pub(crate) fn new(cache: Cache, identity: HeaderValue) -> Self {
        Self { cache, identity }
    }
}

#[tonic::async_trait]
impl ContentVerifier for Verifier {
    async fn verify(&self, request: Request<Entry>) -> Result<Response<Entry>, Status> {
        let pins = request.metadata().get_all(incoming::REPLICA);
        let mut pins = pins.iter();
        let pin = pins
            .next()
            .ok_or_else(|| Status::failed_precondition("expected a pinned verification request"))?;
        if pin.as_encoded_bytes() != self.identity.as_bytes() || pins.next().is_some() {
            return Err(Status::unavailable(crate::incoming::WRONG_MEMBER));
        }
        let invalid_identity =
            || Status::failed_precondition("invalid verification owner identity");
        let member = parse_hash(self.identity.to_str().map_err(|_| invalid_identity())?)
            .map_err(|_| invalid_identity())?;
        let pin = pin.clone();
        let entry = request.into_inner();
        let key: [u8; 32] = entry
            .digest
            .as_slice()
            .try_into()
            .map_err(|_| Status::invalid_argument("expected SHA-256 digest"))?;
        if entry.size > OBJECT_LIMIT as u64 {
            return Err(Status::not_found("blob exceeds owner limit"));
        }

        // Cache::run holds the worker slot until the blocking verification
        // completes, including after the client drops the response future.
        let mut response = self
            .cache
            .run(move |db| {
                let db = db
                    .read()
                    .map_err(|_| Status::internal("store unavailable"))?;
                let Backend::Standard(store) = &*db else {
                    return Err(Status::failed_precondition(
                        "verification requires a standard owner",
                    ));
                };
                if store.member_id().map_err(storage_error)? != Some(member) {
                    return Err(invalid_identity());
                }
                let found = store.verify(key, entry.size).map_err(|error| {
                    if error.kind() == ErrorKind::UnexpectedEof {
                        Status::data_loss("corrupt blob")
                    } else {
                        storage_error(error)
                    }
                })?;
                if !found {
                    return Err(Status::not_found("missing blob"));
                }
                Ok(entry)
            })
            .await?;
        response.metadata_mut().insert(incoming::REPLICA, pin);
        Ok(response)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        Store, cas_dir::Dir,
        wire::forge::migration::v1::content_verifier_server::ContentVerifierServer,
    };
    use forge_service::store::RetentionPolicy;
    use http_body_util::{BodyExt, Full};
    use hyper::HeaderMap;
    use prost::{Message, bytes::Bytes};
    use sha2::{Digest, Sha256};
    use std::{
        fs::OpenOptions,
        future::{Future, poll_fn},
        os::unix::fs::FileExt,
        sync::Arc,
        task::Poll,
        time::Duration,
    };
    use tokio::{
        sync::{Notify, oneshot},
        time::timeout,
    };
    use tonic::{Code, body::Body, service::Routes};
    use tower::{Layer, ServiceExt};

    const WAIT: Duration = Duration::from_secs(5);

    fn open(dir: &Dir) -> Store {
        Store::open(&dir.0, 1 << 20, 32, 64).unwrap()
    }

    fn owner(mut store: Store) -> (Verifier, HeaderValue) {
        let pin = incoming::member_header(&store.ensure_member_id().unwrap());
        (Verifier::new(Cache::new(store), pin.clone()), pin)
    }

    fn entry(bytes: &[u8]) -> Entry {
        Entry {
            digest: Sha256::digest(bytes).to_vec(),
            size: bytes.len() as u64,
        }
    }

    fn pinned(entry: Entry, pin: &HeaderValue) -> Request<Entry> {
        let mut request = Request::new(entry);
        request.metadata_mut().insert(
            incoming::REPLICA,
            tonic::metadata::AsciiMetadataValue::try_from(pin.as_bytes()).unwrap(),
        );
        request
    }

    // Exercise the generated route and the same admission layer as an owner,
    // without opening a listener or using the generated client as an oracle.
    async fn call(
        service: &Verifier,
        owner: Option<&HeaderValue>,
        pins: &[HeaderValue],
        input: &Entry,
    ) -> Result<(Entry, HeaderMap), Status> {
        let message = input.encode_to_vec();
        let mut frame = vec![0];
        frame.extend_from_slice(&(message.len() as u32).to_be_bytes());
        frame.extend(message);
        let mut request = hyper::Request::post("/forge.migration.v1.ContentVerifier/Verify")
            .header("content-type", "application/grpc")
            .body(Body::new(Full::new(Bytes::from(frame))))
            .unwrap();
        for pin in pins {
            request.headers_mut().append(incoming::REPLICA, pin.clone());
        }
        let routes = Routes::new(
            ContentVerifierServer::new(service.clone())
                .max_decoding_message_size(64)
                .max_encoding_message_size(64),
        )
        .map_request(incoming::preserve_request_errors);
        let response = timeout(
            WAIT,
            incoming::AdmissionLayer::new(owner.cloned())
                .layer(routes)
                .oneshot(request),
        )
        .await
        .unwrap()
        .unwrap();
        let (parts, body) = response.into_parts();
        assert_eq!(parts.status, hyper::StatusCode::OK);
        let body = timeout(WAIT, body.collect()).await.unwrap().unwrap();
        let grpc_status = parts
            .headers
            .get("grpc-status")
            .or_else(|| {
                body.trailers()
                    .and_then(|trailers| trailers.get("grpc-status"))
            })
            .expect("gRPC status");
        let status = Code::from_bytes(grpc_status.as_bytes());
        let error = Status::from_header_map(&parts.headers)
            .or_else(|| body.trailers().and_then(Status::from_header_map));
        assert!(
            body.trailers()
                .is_none_or(|trailers| !trailers.contains_key(incoming::REPLICA))
        );
        let bytes = body.to_bytes();
        if status != Code::Ok {
            assert!(bytes.is_empty(), "failed verification sent a payload");
            assert!(!parts.headers.contains_key(incoming::REPLICA));
            return Err(error.expect("non-OK gRPC status"));
        }
        let (header, message) = bytes.split_at(5);
        assert_eq!(header[0], 0, "expected an uncompressed reply");
        assert_eq!(
            u32::from_be_bytes(header[1..].try_into().unwrap()) as usize,
            message.len()
        );
        Ok((Entry::decode(message).unwrap(), parts.headers))
    }

    #[tokio::test]
    async fn verify_route_requires_one_pinned_owner_and_echoes_exact_entry() {
        let dir = Dir::new();
        let mut store = open(&dir);
        let value = entry(b"verified payload");
        store
            .put(
                value.digest.as_slice().try_into().unwrap(),
                b"verified payload",
            )
            .unwrap();
        let (service, pin) = owner(store);
        let mut wrong_id = parse_hash(pin.to_str().unwrap()).unwrap();
        wrong_id[0] ^= 1;
        let wrong = incoming::member_header(&wrong_id);

        for (owner, pins, expected) in [
            (Some(&pin), vec![], Code::FailedPrecondition),
            (Some(&pin), vec![wrong.clone()], Code::Unavailable),
            (
                Some(&pin),
                vec![pin.clone(), pin.clone()],
                Code::Unavailable,
            ),
            (None, vec![pin.clone()], Code::Unavailable),
        ] {
            assert_eq!(
                call(&service, owner, &pins, &value)
                    .await
                    .unwrap_err()
                    .code(),
                expected
            );
        }
        let (reply, headers) = call(&service, Some(&pin), std::slice::from_ref(&pin), &value)
            .await
            .unwrap();
        assert_eq!(reply, value);
        assert_eq!(
            headers
                .get_all(incoming::REPLICA)
                .iter()
                .collect::<Vec<_>>(),
            [&pin]
        );

        let mut request = pinned(value, &pin);
        request.metadata_mut().append(
            incoming::REPLICA,
            tonic::metadata::AsciiMetadataValue::try_from(wrong.as_bytes()).unwrap(),
        );
        assert_eq!(
            service.verify(request).await.unwrap_err().code(),
            Code::Unavailable
        );
    }

    #[tokio::test]
    async fn invalid_digest_missing_object_and_wrong_size_have_distinct_statuses() {
        let dir = Dir::new();
        let mut store = open(&dir);
        let bytes = b"data";
        let present = entry(bytes);
        store
            .put(present.digest.as_slice().try_into().unwrap(), bytes)
            .unwrap();
        let (service, pin) = owner(store);
        let cases = [
            (
                Entry {
                    digest: vec![0; 31],
                    size: 4,
                },
                Code::InvalidArgument,
            ),
            (
                Entry {
                    digest: vec![0; 33],
                    size: 4,
                },
                Code::InvalidArgument,
            ),
            (entry(b"missing"), Code::NotFound),
            (
                Entry {
                    size: 3,
                    ..present.clone()
                },
                Code::NotFound,
            ),
            (
                Entry {
                    size: OBJECT_LIMIT as u64 + 1,
                    ..present
                },
                Code::NotFound,
            ),
            (
                Entry {
                    digest: vec![0; 32],
                    size: 0,
                },
                Code::NotFound,
            ),
        ];
        for (value, expected) in cases {
            let error = call(&service, Some(&pin), std::slice::from_ref(&pin), &value)
                .await
                .unwrap_err();
            assert_eq!(error.code(), expected);
        }
        let empty = entry(b"");
        let (reply, _) = call(&service, Some(&pin), std::slice::from_ref(&pin), &empty)
            .await
            .unwrap();
        assert_eq!(reply, empty);
    }

    #[tokio::test]
    async fn verification_rechecks_warm_content_and_rejects_damage_outside_a_slice() {
        let dir = Dir::new();
        let mut store = open(&dir);
        let bytes = [vec![7; 256 << 10], vec![8; 256 << 10]].concat();
        let value = entry(&bytes);
        let key: [u8; 32] = value.digest.as_slice().try_into().unwrap();
        store.put(key, &bytes).unwrap();
        assert_eq!(store.get(key, value.size).unwrap().unwrap(), bytes);
        let (service, pin) = owner(store);
        let path = dir.0.join("payload.v1.seg");
        let payload = OpenOptions::new().write(true).open(path).unwrap();
        payload.write_all_at(&[0], value.size - 1).unwrap();
        assert_eq!(
            service
                .cache
                .store
                .read()
                .unwrap()
                .get_range(key, value.size, 0..1)
                .unwrap(),
            Some(vec![7])
        );
        for truncate in [false, true] {
            if truncate {
                payload.set_len(value.size - 1).unwrap();
            }
            let error = call(&service, Some(&pin), std::slice::from_ref(&pin), &value)
                .await
                .unwrap_err();
            assert_eq!(error.code(), Code::DataLoss);
        }
    }

    #[tokio::test]
    async fn retaining_or_misbound_owners_cannot_confirm_content() {
        let dir = Dir::new();
        let mut store = open(&dir);
        let pin = incoming::member_header(&store.ensure_member_id().unwrap());
        let backend =
            Backend::retaining(store, RetentionPolicy::Fifo, Arc::new(Notify::new())).unwrap();
        let unsupported = Verifier::new(Cache::new(backend), pin.clone());
        assert_eq!(
            unsupported
                .verify(pinned(entry(b""), &pin))
                .await
                .unwrap_err()
                .code(),
            Code::FailedPrecondition
        );

        let dir = Dir::new();
        let mut store = open(&dir);
        let mut id = store.ensure_member_id().unwrap();
        id[0] ^= 1;
        let wrong = incoming::member_header(&id);
        let cache = Cache::new(store);
        let malformed = HeaderValue::from_static("not-a-lowercase-replica-id");
        for identity in [wrong, malformed] {
            let verifier = Verifier::new(cache.clone(), identity.clone());
            assert_eq!(
                verifier
                    .verify(pinned(entry(b""), &identity))
                    .await
                    .unwrap_err()
                    .code(),
                Code::FailedPrecondition
            );
        }
    }

    #[tokio::test]
    async fn cancellation_keeps_the_shared_worker_slot_until_the_read_finishes() {
        let dir = Dir::new();
        let (service, pin) = owner(open(&dir));
        let slots = service.cache.slots.clone();
        let other_slots = slots
            .clone()
            .try_acquire_many_owned((slots.available_permits() - 1) as u32)
            .unwrap();
        let cache = service.cache.clone();
        let (locked, held) = oneshot::channel();
        let (release, wait) = oneshot::channel();
        let writer = tokio::task::spawn_blocking(move || {
            let _guard = cache.store.write().unwrap();
            locked.send(()).unwrap();
            let _ = wait.blocking_recv();
        });
        timeout(WAIT, held).await.unwrap().unwrap();

        let mut verify = Box::pin(service.verify(pinned(entry(b""), &pin)));
        poll_fn(|cx| {
            assert!(verify.as_mut().poll(cx).is_pending());
            Poll::Ready(())
        })
        .await;
        drop(verify);
        assert_eq!(slots.available_permits(), 0);
        assert_eq!(
            service
                .verify(pinned(entry(b""), &pin))
                .await
                .unwrap_err()
                .code(),
            Code::ResourceExhausted,
        );

        release.send(()).unwrap();
        timeout(WAIT, writer).await.unwrap().unwrap();
        let finished = timeout(WAIT, slots.acquire()).await.unwrap().unwrap();
        drop((finished, other_slots));
        assert!(service.verify(pinned(entry(b""), &pin)).await.is_ok());
    }
}
