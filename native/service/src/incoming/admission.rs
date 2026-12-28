use http_body_util::BodyExt;
use hyper::{
    Request, Response,
    body::{Body as HttpBody, Frame, SizeHint},
    header::HeaderValue,
};
use prost::bytes::Bytes;
use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::{Status, body::Body};
use tower::{Layer, Service};

const REGISTER: &str =
    "/build.bazel.remote.execution.v2.ContentAddressableStorage/RegisterChunkMapping";
const GET_CAPABILITIES: &str = "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities";
const GET_ACTION: &str = "/build.bazel.remote.execution.v2.ActionCache/GetActionResult";
const UPDATE_ACTION: &str = "/build.bazel.remote.execution.v2.ActionCache/UpdateActionResult";

const STREAM_READ: &str = "/google.bytestream.ByteStream/Read";
const BATCH_READ: &str =
    "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs";
const WAIT_LIMIT: std::time::Duration = std::time::Duration::from_millis(50);

#[derive(Clone)]
struct ReadBacklog {
    stream: Arc<Semaphore>,
    batch: Arc<Semaphore>,
    batch_active: Arc<Semaphore>,
}

impl ReadBacklog {
    fn reserve(&self, method: &str) -> Option<OwnedSemaphorePermit> {
        let pool = match method {
            STREAM_READ => &self.stream,
            BATCH_READ => &self.batch,
            _ => return None,
        };
        pool.clone().try_acquire_owned().ok()
    }
}

#[derive(Clone)]
pub(crate) struct AdmissionLayer {
    identity: Option<HeaderValue>,
    replica: Option<HeaderValue>,
    advertise: &'static str,
    disposable_owner: bool,
    follower_pin: Option<tokio::sync::watch::Sender<Option<HeaderValue>>>,
    action_pin: Option<tokio::sync::watch::Sender<HeaderValue>>,
    unary: Arc<Semaphore>,
    reads: Arc<Semaphore>,
    // Only unpinned public one-copy endpoints opt in. An undecoded read
    // waits in one of two small queues, outside the active payload budget.
    backlog: Option<ReadBacklog>,
}

impl Default for AdmissionLayer {
    fn default() -> Self {
        Self::new(None)
    }
}

impl AdmissionLayer {
    pub(crate) fn public_reads() -> Self {
        Self {
            // Limit active batches to three so that reads alone cannot
            // claim all four outbound unary slots. Other calls can borrow
            // unused batch slots, up to the original eight active responses.
            unary: Arc::new(Semaphore::new(5)),
            backlog: Some(ReadBacklog {
                stream: Arc::new(Semaphore::new(8)),
                batch: Arc::new(Semaphore::new(13)),
                batch_active: Arc::new(Semaphore::new(3)),
            }),
            ..Self::default()
        }
    }

    pub(crate) fn new(replica: Option<HeaderValue>) -> Self {
        Self {
            identity: replica.clone(),
            replica,
            advertise: super::REPLICA,
            disposable_owner: false,
            action_pin: None,
            follower_pin: None,
            unary: Arc::new(Semaphore::new(8)),
            reads: Arc::new(Semaphore::new(8)),
            backlog: None,
        }
    }

    pub(crate) fn for_large_owner(mut self) -> Self {
        self.advertise = super::LARGE_REPLICA;
        self.replica = self.identity.as_ref().map(super::large_member_pin);
        self
    }

    #[cfg(target_os = "linux")]
    pub(crate) fn for_cycle_owner(mut self) -> Self {
        self.advertise = super::CYCLE_REPLICA;
        self.replica = self.identity.as_ref().map(super::cycle_member_pin);
        self
    }

    pub(crate) fn for_disposable_owner(mut self) -> Self {
        self.advertise = super::DISPOSABLE_REPLICA;
        self.replica = self.identity.as_ref().map(super::disposable_member_pin);
        self.disposable_owner = true;
        self
    }

    pub(crate) fn with_follower_pin(mut self, pin: Option<HeaderValue>) -> Self {
        self.follower_pin = Some(tokio::sync::watch::channel(pin).0);
        self
    }

    /// Appends retain this epoch. Same-slot replacements explicitly
    /// suspend it while masked and bind a fresh one after publication.
    pub(crate) fn replace_follower_pin(&self, pin: Option<HeaderValue>) {
        if let Some(sender) = &self.follower_pin {
            sender.send_replace(pin);
        }
    }

    pub(crate) fn replace_action_pin(&self, pin: HeaderValue) {
        self.action_pin
            .as_ref()
            .expect("local action authority")
            .send_replace(pin);
    }

    pub(crate) fn with_action_pin(mut self, pin: Option<HeaderValue>) -> Self {
        self.action_pin = pin.map(|value| tokio::sync::watch::channel(value).0);
        self
    }
}

impl<S> Layer<S> for AdmissionLayer {
    type Service = Admission<S>;

    fn layer(&self, inner: S) -> Admission<S> {
        Admission {
            inner,
            limits: self.clone(),
        }
    }
}

#[derive(Clone)]
pub(crate) struct Admission<S> {
    inner: S,
    limits: AdmissionLayer,
}

impl<S> Service<Request<Body>> for Admission<S>
where
    S: Service<Request<Body>, Response = Response<Body>> + Clone + Send + 'static,
    S::Future: Send + 'static,
    S::Error: 'static,
{
    type Response = Response<Body>;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, mut request: Request<Body>) -> Self::Future {
        let path = request.uri().path();
        let capabilities = path == GET_CAPABILITIES;
        if self.limits.disposable_owner {
            let data_path = matches!(
                path,
                "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs"
                    | "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs"
                    | "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs"
                    | "/build.bazel.remote.execution.v2.ContentAddressableStorage/GetTree"
                    | "/google.bytestream.ByteStream/Read"
                    | "/google.bytestream.ByteStream/Write"
                    | "/google.bytestream.ByteStream/QueryWriteStatus"
                    | "/forge.migration.v1.Migration/GetCapacity"
            );
            if !data_path && !capabilities {
                return Box::pin(async {
                    Ok(Status::unavailable(crate::incoming::WRONG_MEMBER).into_http())
                });
            }
            if data_path {
                let mut pins = request.headers().get_all(super::REPLICA).iter();
                if self
                    .limits
                    .replica
                    .as_ref()
                    .is_none_or(|expected| pins.next() != Some(expected) || pins.next().is_some())
                {
                    return Box::pin(async {
                        Ok(Status::unavailable(crate::incoming::WRONG_MEMBER).into_http())
                    });
                }
            }
        }

        // Reject the wrong owner or action authority before acquiring capacity
        // or dispatching the request. Direct clients may omit the header.
        let mut requested = request.headers().get_all(super::REPLICA).iter();
        if let Some(id) = requested.next() {
            let replica = self.limits.replica.as_ref();
            let pin;
            let expected = match request.uri().path() {
                GET_ACTION | UPDATE_ACTION => {
                    pin = self
                        .limits
                        .action_pin
                        .as_ref()
                        .map(|sender| sender.borrow());
                    pin.as_deref().or(replica)
                }
                _ => replica,
            };
            if (Some(id) != expected
                && !self
                    .limits
                    .follower_pin
                    .as_ref()
                    .is_some_and(|sender| sender.borrow().as_ref() == Some(id)))
                || requested.next().is_some()
            {
                return Box::pin(async {
                    Ok(Status::unavailable(crate::incoming::WRONG_MEMBER).into_http())
                });
            }
        } else if self.limits.advertise == super::CYCLE_REPLICA && !capabilities {
            return Box::pin(async {
                Ok(
                    Status::failed_precondition("expected a pinned cycle owner request")
                        .into_http(),
                )
            });
        }
        let peer = request.extensions_mut().remove::<super::drain::Peer>();
        if let Some(peer) = &peer {
            request.extensions_mut().insert(peer.address.clone());
        }
        let identity = if capabilities {
            self.limits
                .identity
                .clone()
                .map(|pin| (self.limits.advertise, pin))
        } else if self.limits.advertise == super::CYCLE_REPLICA {
            // All admitted cycle RPCs echo their type-bound pin, including
            // protocol-level absence. A rejected request never echoes it.
            self.limits.replica.clone().map(|pin| (super::REPLICA, pin))
        } else {
            None
        };
        let (pool, spare) = match (request.uri().path(), &self.limits.backlog) {
            // Streaming uploads acquire transfer capacity before polling messages.
            // Keep both transfer holders and queued uploads out of the
            // unary pool so ordinary lookups can still be admitted.
            ("/google.bytestream.ByteStream/Write" | REGISTER, _) => {
                let call = self.inner.call(request);
                return Box::pin(async move {
                    let mut response = call.await?;
                    if let Some((header, id)) = identity {
                        response.headers_mut().insert(header, id);
                    }
                    Ok(response)
                });
            }
            (STREAM_READ, _) => (&self.limits.reads, None),
            (BATCH_READ, Some(queue)) => (&queue.batch_active, None),
            (_, Some(queue)) => (&self.limits.unary, Some(&queue.batch_active)),
            (_, None) => (&self.limits.unary, None),
        };
        let permit = pool
            .clone()
            .try_acquire_owned()
            .ok()
            .or_else(|| spare?.clone().try_acquire_owned().ok());
        let Some(permit) = permit else {
            let Some(waiter) = self
                .limits
                .backlog
                .as_ref()
                .and_then(|q| q.reserve(request.uri().path()))
            else {
                return Box::pin(async { Ok(overloaded()) });
            };
            let deadline = tokio::time::Instant::now() + WAIT_LIMIT;
            let pool = pool.clone();
            // poll_ready reserved the current service. Move that instance
            // with this request, keeping a fresh clone for the next poll.
            let next = self.inner.clone();
            let mut ready = std::mem::replace(&mut self.inner, next);
            return Box::pin(async move {
                let permit = tokio::time::timeout_at(deadline, pool.acquire_owned()).await;
                drop(waiter);
                // timeout_at can poll its inner future first, even after
                // expiry. No late call may reach the decoder.
                let Ok(Ok(permit)) = permit else {
                    return Ok(overloaded());
                };
                if tokio::time::Instant::now() >= deadline {
                    return Ok(overloaded());
                }
                let response = ready.call(request).await?;
                Ok(track(response, permit, peer))
            });
        };
        let call = self.inner.call(request);
        Box::pin(async move {
            let mut response = call.await?;
            if let Some((header, id)) = identity {
                response.headers_mut().insert(header, id);
            }
            Ok(track(response, permit, peer))
        })
    }
}

fn overloaded() -> Response<Body> {
    Status::resource_exhausted("RPC capacity exhausted").into_http()
}

fn track(
    response: Response<Body>,
    permit: OwnedSemaphorePermit,
    peer: Option<super::drain::Peer>,
) -> Response<Body> {
    let permit = Arc::new(permit);
    if let Some(peer) = peer {
        peer.track(&permit);
    }
    response.map(|body| charge_response(body, permit))
}

fn charge_response(body: Body, permit: Arc<OwnedSemaphorePermit>) -> Body {
    Body::new(ChargedResponse {
        active: Some((body, permit)),
    })
}

struct ChargedResponse {
    active: Option<(Body, Arc<OwnedSemaphorePermit>)>,
}

impl HttpBody for ChargedResponse {
    type Data = Bytes;
    type Error = Status;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        let this = self.get_mut();
        let Some((body, permit)) = this.active.as_mut() else {
            return Poll::Ready(None);
        };
        let frame = std::task::ready!(Pin::new(&mut *body).poll_frame(cx));
        match frame {
            Some(Ok(frame)) if frame.is_data() => {
                let frame = frame.map_data(|bytes| {
                    Bytes::from_owner(QueuedData {
                        bytes,
                        _permit: permit.clone(),
                    })
                });
                // A final DATA frame can signal EOF without another poll.
                if body.is_end_stream() {
                    this.active = None;
                }
                Poll::Ready(Some(Ok(frame)))
            }
            terminal => {
                // HTTP/2 may retain the wrapper after the peer can observe
                // the trailers. Only the queued DATA should remain charged.
                this.active = None;
                Poll::Ready(terminal)
            }
        }
    }

    fn is_end_stream(&self) -> bool {
        self.active
            .as_ref()
            .is_none_or(|(body, _)| body.is_end_stream())
    }

    fn size_hint(&self) -> SizeHint {
        self.active
            .as_ref()
            .map_or_else(|| SizeHint::with_exact(0), |(body, _)| body.size_hint())
    }
}

pub(crate) fn charge_body(body: Body, permit: Arc<OwnedSemaphorePermit>) -> Body {
    Body::new(body.map_frame(move |frame| {
        frame.map_data(|bytes| {
            Bytes::from_owner(QueuedData {
                bytes,
                _permit: permit.clone(),
            })
        })
    }))
}

// HTTP/2 can keep slices of DATA after dropping the body. Charge
// those buffers until their final reference goes away without copying payloads.
struct QueuedData {
    bytes: Bytes,
    _permit: Arc<OwnedSemaphorePermit>,
}

impl AsRef<[u8]> for QueuedData {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::incoming::REPLICA;
    use std::{
        convert::Infallible,
        future::ready,
        sync::atomic::{AtomicBool, Ordering},
    };
    use tower::service_fn;

    const CAPABILITIES: &str = "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities";
    const CAS: &str = "/build.bazel.remote.execution.v2.ContentAddressableStorage/FindMissingBlobs";
    const WRITE: &str = "/google.bytestream.ByteStream/Write";
    const ACTION_PIN: &str = "action-authority";
    const REPLICA_PIN: &str = "storage-owner";

    async fn check(
        layer: &AdmissionLayer,
        path: &str,
        pins: &[&'static str],
        expected_status: Option<&str>,
        advertised: Option<&str>,
    ) -> Response<Body> {
        let called = Arc::new(AtomicBool::new(false));
        let marker = called.clone();
        let inner = service_fn(move |_: Request<Body>| {
            marker.store(true, Ordering::Relaxed);
            ready(Ok::<_, Infallible>(Response::new(Body::empty())))
        });
        let mut admission = layer.layer(inner);
        let mut request = Request::builder().uri(path).body(Body::empty()).unwrap();
        for &pin in pins {
            request
                .headers_mut()
                .append(REPLICA, HeaderValue::from_static(pin));
        }
        let response = admission.call(request).await.unwrap();
        assert_eq!(
            called.load(Ordering::Relaxed),
            expected_status.is_none(),
            "{path} {pins:?}"
        );
        let header = |name| {
            response
                .headers()
                .get(name)
                .map(|value| value.to_str().unwrap())
        };
        assert_eq!(header("grpc-status"), expected_status, "{path} {pins:?}");
        assert_eq!(header(REPLICA), advertised, "{path} {pins:?}");
        response
    }

    #[tokio::test]
    async fn follower_routes_stay_bound_during_publication() {
        let layer = AdmissionLayer::default()
            .with_action_pin(Some(HeaderValue::from_static(ACTION_PIN)))
            .with_follower_pin(Some(HeaderValue::from_static("follower")));
        for path in [
            GET_ACTION,
            UPDATE_ACTION,
            CAS,
            CAPABILITIES,
            "/google.bytestream.ByteStream/Write",
        ] {
            check(&layer, path, &["follower"], None, None).await;
            check(&layer, path, &["follower", "follower"], Some("14"), None).await;
            check(&layer, path, &[REPLICA_PIN], Some("14"), None).await;
            check(
                &AdmissionLayer::default(),
                path,
                &["follower"],
                Some("14"),
                None,
            )
            .await;
        }
        layer.replace_action_pin(HeaderValue::from_static("next"));
        check(&layer, GET_ACTION, &["follower"], None, None).await;
        check(&layer, GET_ACTION, &[ACTION_PIN], Some("14"), None).await;
        check(&layer, CAS, &["next"], Some("14"), None).await;
    }

    #[tokio::test]
    async fn replacement_blocks_the_old_epoch_on_existing_channels() {
        let layer = AdmissionLayer::default()
            .with_action_pin(Some(HeaderValue::from_static(ACTION_PIN)))
            .with_follower_pin(None);
        let channel = layer.clone();
        check(&channel, CAS, &["old"], Some("14"), None).await;
        layer.replace_follower_pin(Some(HeaderValue::from_static("old")));
        check(&channel, CAS, &["old"], None, None).await;
        layer.replace_follower_pin(None);
        check(&channel, CAS, &["old"], Some("14"), None).await;
        layer.replace_action_pin(HeaderValue::from_static("next"));
        layer.replace_follower_pin(Some(HeaderValue::from_static("new")));
        for path in [CAS, UPDATE_ACTION, GET_ACTION] {
            check(&channel, path, &["old"], Some("14"), None).await;
            check(&channel, path, &["new"], None, None).await;
        }
        check(&channel, GET_ACTION, &[ACTION_PIN], Some("14"), None).await;
    }

    #[tokio::test]
    async fn only_exact_action_routes_accept_the_authority_pin() {
        let layer =
            AdmissionLayer::default().with_action_pin(Some(HeaderValue::from_static(ACTION_PIN)));
        for path in [GET_ACTION, UPDATE_ACTION] {
            check(&layer, path, &[], None, None).await;
            check(&layer, path, &[ACTION_PIN], None, None).await;
            for rejected in [
                &[REPLICA_PIN][..],
                &[ACTION_PIN, ACTION_PIN],
                &[ACTION_PIN, REPLICA_PIN],
                &[REPLICA_PIN, ACTION_PIN],
                &["action-authority,action-authority"],
            ] {
                check(&layer, path, rejected, Some("14"), None).await;
            }
        }
        for path in [
            CAS,
            CAPABILITIES,
            WRITE,
            "/build.bazel.remote.execution.v2.ActionCache/GetActionResult/",
            "/other.ActionCache/UpdateActionResult",
        ] {
            check(&layer, path, &[ACTION_PIN], Some("14"), None).await;
            check(&layer, path, &[], None, None).await;
        }

        let _held = layer.unary.clone().try_acquire_many_owned(8).unwrap();
        check(&layer, GET_ACTION, &[REPLICA_PIN], Some("14"), None).await;
        check(&layer, GET_ACTION, &[ACTION_PIN], Some("8"), None).await;
    }

    #[tokio::test]
    async fn replica_headers_keep_their_storage_semantics_and_advertisement() {
        let owner =
            AdmissionLayer::new(Some(HeaderValue::from_static(REPLICA_PIN))).with_action_pin(None);
        for path in [CAS, WRITE, GET_ACTION, UPDATE_ACTION] {
            check(&owner, path, &[REPLICA_PIN], None, None).await;
            check(&owner, path, &[], None, None).await;
            check(&owner, path, &[REPLICA_PIN, REPLICA_PIN], Some("14"), None).await;
            check(&owner, path, &[ACTION_PIN], Some("14"), None).await;
        }
        check(&owner, CAPABILITIES, &[], None, Some(REPLICA_PIN)).await;
        check(
            &owner,
            CAPABILITIES,
            &[REPLICA_PIN],
            None,
            Some(REPLICA_PIN),
        )
        .await;

        let both = owner.with_action_pin(Some(HeaderValue::from_static(ACTION_PIN)));
        check(&both, CAPABILITIES, &[], None, Some(REPLICA_PIN)).await;
        check(&both, CAS, &[REPLICA_PIN], None, None).await;
        check(&both, CAS, &[ACTION_PIN], Some("14"), None).await;
        check(&both, GET_ACTION, &[ACTION_PIN], None, None).await;
        check(&both, UPDATE_ACTION, &[REPLICA_PIN], Some("14"), None).await;
    }

    #[tokio::test]
    async fn matching_identity_cannot_cross_storage_profiles() {
        const LARGE_PIN: &str = "large-v1.storage-owner";
        const WRONG_LARGE_PIN: &str = "large-v1.other-owner";
        let standard = AdmissionLayer::new(Some(HeaderValue::from_static(REPLICA_PIN)));
        let large = standard.clone().for_large_owner();
        for path in [
            CAS,
            WRITE,
            "/google.bytestream.ByteStream/Read",
            "/google.bytestream.ByteStream/QueryWriteStatus",
            CAPABILITIES,
            "/forge.migration.v1.Migration/ListCas",
        ] {
            check(&large, path, &[REPLICA_PIN], Some("14"), None).await;
            check(&large, path, &[WRONG_LARGE_PIN], Some("14"), None).await;
            check(&large, path, &[LARGE_PIN, LARGE_PIN], Some("14"), None).await;
            check(&standard, path, &[LARGE_PIN], Some("14"), None).await;
            let response = check(&large, path, &[LARGE_PIN], None, None).await;
            assert_eq!(
                response.headers().get(crate::incoming::LARGE_REPLICA),
                (path == CAPABILITIES).then_some(&HeaderValue::from_static(REPLICA_PIN))
            );
        }
        let discovery = check(&large, CAPABILITIES, &[], None, None).await;
        assert_eq!(
            discovery.headers().get(crate::incoming::LARGE_REPLICA),
            Some(&HeaderValue::from_static(REPLICA_PIN))
        );
        check(&large, WRITE, &[], None, None).await;
    }

    #[tokio::test]
    async fn disposable_owner_requires_its_typed_pin_on_cas_and_capacity_paths() {
        const DISPOSABLE_PIN: &str = "disposable-v1-storage-owner";
        const LARGE_PIN: &str = "large-v1.storage-owner";
        let standard = AdmissionLayer::new(Some(HeaderValue::from_static(REPLICA_PIN)));
        let large = standard.clone().for_large_owner();
        let disposable = standard.clone().for_disposable_owner();
        for path in [
            "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchReadBlobs",
            "/build.bazel.remote.execution.v2.ContentAddressableStorage/BatchUpdateBlobs",
            CAS,
            "/build.bazel.remote.execution.v2.ContentAddressableStorage/GetTree",
            "/google.bytestream.ByteStream/Read",
            WRITE,
            "/google.bytestream.ByteStream/QueryWriteStatus",
            "/forge.migration.v1.Migration/GetCapacity",
        ] {
            check(&disposable, path, &[DISPOSABLE_PIN], None, None).await;
            for pins in [
                &[][..],
                &[REPLICA_PIN][..],
                &[LARGE_PIN][..],
                &["disposable-v1.other-owner"][..],
                &[DISPOSABLE_PIN, DISPOSABLE_PIN][..],
            ] {
                check(&disposable, path, pins, Some("14"), None).await;
            }
            check(&standard, path, &[DISPOSABLE_PIN], Some("14"), None).await;
            check(&large, path, &[DISPOSABLE_PIN], Some("14"), None).await;
        }
    }

    #[tokio::test]
    async fn disposable_owner_advertises_identity_but_rejects_other_routes() {
        const DISPOSABLE_PIN: &str = "disposable-v1-storage-owner";
        let disposable =
            AdmissionLayer::new(Some(HeaderValue::from_static(REPLICA_PIN))).for_disposable_owner();
        let response = check(&disposable, CAPABILITIES, &[], None, None).await;
        assert_eq!(
            response.headers().get(crate::incoming::DISPOSABLE_REPLICA),
            Some(&HeaderValue::from_static(REPLICA_PIN))
        );
        assert!(
            response
                .headers()
                .get(crate::incoming::LARGE_REPLICA)
                .is_none()
        );
        assert!(response.headers().get(REPLICA).is_none());

        for path in [
            GET_ACTION,
            UPDATE_ACTION,
            REGISTER,
            "/forge.migration.v1.Migration/ListCas",
        ] {
            check(&disposable, path, &[], Some("14"), None).await;
            check(&disposable, path, &[DISPOSABLE_PIN], Some("14"), None).await;
        }

        let unpinned = AdmissionLayer::default().for_disposable_owner();
        check(&unpinned, CAPABILITIES, &[], None, None).await;
        check(&unpinned, CAS, &[DISPOSABLE_PIN], Some("14"), None).await;
    }

    #[tokio::test]
    async fn disposable_pin_rejection_precedes_rpc_capacity() {
        const DISPOSABLE_PIN: &str = "disposable-v1-storage-owner";
        let layer =
            AdmissionLayer::new(Some(HeaderValue::from_static(REPLICA_PIN))).for_disposable_owner();
        let _held_unary = layer.unary.clone().try_acquire_many_owned(8).unwrap();
        check(&layer, CAS, &[], Some("14"), None).await;
        check(&layer, CAS, &[DISPOSABLE_PIN], Some("8"), None).await;
        drop(_held_unary);

        let _held_reads = layer.reads.clone().try_acquire_many_owned(8).unwrap();
        check(
            &layer,
            "/google.bytestream.ByteStream/Read",
            &[REPLICA_PIN],
            Some("14"),
            None,
        )
        .await;
        check(
            &layer,
            "/google.bytestream.ByteStream/Read",
            &[DISPOSABLE_PIN],
            Some("8"),
            None,
        )
        .await;
    }
}

#[cfg(test)]
mod response_tests;

#[cfg(test)]
mod burst_tests;
#[cfg(test)]
mod deadline_tests;
