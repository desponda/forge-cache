use http_body_util::BodyExt;
use hyper::{Request, Response};
use prost::bytes::Bytes;
use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::{Status, body::Body};
use tower::{Layer, Service};

#[derive(Clone)]
pub(crate) struct AdmissionLayer {
    replica: Option<hyper::header::HeaderValue>,
    unary: Arc<Semaphore>,
    reads: Arc<Semaphore>,
}

impl Default for AdmissionLayer {
    fn default() -> Self {
        Self::new(None)
    }
}

impl AdmissionLayer {
    pub(crate) fn new(replica: Option<hyper::header::HeaderValue>) -> Self {
        Self {
            replica,
            unary: Arc::new(Semaphore::new(8)),
            reads: Arc::new(Semaphore::new(8)),
        }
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
    S: Service<Request<Body>, Response = Response<Body>>,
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
        // Reject accidental forwarding loops and stores that can evict
        // outputs while a cluster action is being published.
        let mut requested = request.headers().get_all(super::REPLICA).iter();
        if let Some(id) = requested.next()
            && (Some(id) != self.limits.replica.as_ref() || requested.next().is_some())
        {
            return Box::pin(async { Ok(Status::unavailable("wrong storage member").into_http()) });
        }
        let peer = request.extensions_mut().remove::<super::drain::Peer>();
        if let Some(peer) = &peer {
            request.extensions_mut().insert(peer.address.clone());
        }
        let pool = match request.uri().path() {
            // Streaming uploads acquire transfer capacity before polling messages.
            "/google.bytestream.ByteStream/Write" => return Box::pin(self.inner.call(request)),
            "/google.bytestream.ByteStream/Read" => &self.limits.reads,
            _ => &self.limits.unary,
        };
        let Ok(permit) = pool.clone().try_acquire_owned() else {
            return Box::pin(async {
                Ok(Status::resource_exhausted("RPC capacity exhausted").into_http())
            });
        };
        let identity = if request.uri().path()
            == "/build.bazel.remote.execution.v2.Capabilities/GetCapabilities"
        {
            self.limits.replica.clone()
        } else {
            None
        };
        let call = self.inner.call(request);
        Box::pin(async move {
            let mut response = call.await?;
            if let Some(id) = identity {
                response.headers_mut().insert(super::REPLICA, id);
            }
            let permit = Arc::new(permit);
            if let Some(peer) = peer {
                peer.track(&permit);
            }
            Ok(response.map(|body| charge_body(body, permit)))
        })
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
