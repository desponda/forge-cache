use crate::Backend;
use crate::metrics::BatchReads;
use forge_service::store::inventory::{
    FileObservation, Kind, Quota, Snapshot, StorageObservation, Summary,
};
use http_body_util::Full;
use hyper::{
    Method, Request, Response, StatusCode as Code,
    body::{Bytes, Incoming},
    server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use serde_json::{Value, json};
use std::{
    convert::Infallible,
    hash::{BuildHasher, RandomState},
    sync::atomic::{AtomicU64, Ordering},
    sync::{Arc, Mutex, PoisonError, RwLock},
    time::{Duration, Instant},
};
use tokio::{
    net::TcpListener,
    sync::{OwnedSemaphorePermit, Semaphore, watch},
};

const TTL: Duration = Duration::from_secs(30);
struct Session {
    id: String,
    page: usize,
    expires: Instant,
    snapshot: Snapshot,
    files: StorageObservation,
}
impl Session {
    fn cursor(&self) -> String {
        format!("{}-{}", self.id, self.page)
    }
}

type ActiveSession = Arc<Mutex<Option<Session>>>;

async fn reap_idle(active: ActiveSession, mut deadlines: watch::Receiver<Option<Instant>>) {
    loop {
        let deadline = *deadlines.borrow_and_update();
        if let Some(deadline) = deadline {
            tokio::select! {
                changed = deadlines.changed() => {
                    if changed.is_err() {
                        return;
                    }
                    continue;
                }
                _ = tokio::time::sleep_until(deadline.into()) => {
                    // Recheck the active deadline in case a refresh replaced
                    // the session while this timer was ready.
                    let expired = active
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .take_if(|session| Instant::now() >= session.expires);
                    drop(expired);
                }
            }
        }
        if deadlines.changed().await.is_err() {
            return;
        }
    }
}

struct Dashboard {
    host: String,
    owner_slot: Arc<Semaphore>,
    sample_slot: Arc<Semaphore>,
    page_slot: Arc<Semaphore>,
    metrics: Arc<BatchReads>,
    uploads: Arc<crate::metrics::Uploads>,
    retention: Option<forge_service::store::RetentionMonitor>,
    flights: Arc<crate::flights::Flights>,
    nonce: u64,
    sequence: AtomicU64,
    store: Arc<RwLock<Backend>>,
    active: ActiveSession,
    deadline: watch::Sender<Option<Instant>>,
}

fn quota(q: Quota) -> Value {
    json!({
        "limit": q.limit.to_string(),
        "used": q.used.to_string(),
        "remaining": q.remaining.to_string(),
    })
}

fn observed_storage(file: FileObservation) -> Value {
    json!({
        "allocatedBytes": file.allocated_bytes.map(|n| n.to_string()),
        "filesystemAvailableBytes": file.filesystem_available_bytes.map(|n| n.to_string()),
    })
}

fn capacity(s: &Summary, files: StorageObservation) -> Result<Value, Code> {
    let indexed = s.indexed_bytes.ok_or(Code::INTERNAL_SERVER_ERROR)?;
    let gaps = s.committed_end - indexed;
    Ok(json!({
        "admission": {
            "bytes": quota(s.bytes_quota),
            "objects": quota(s.objects_quota),
            "parts": quota(s.parts_quota),
            "segmentWritable": s.segment_writable,
        },
        "counts": {
            "casObjects": s.objects.to_string(),
            "actions": s.actions.to_string(),
            "uniqueChunks": s.chunks.to_string(),
            "casParts": s.cas_parts.to_string(),
        },
        "charges": {
            "indexedChunkBytes": indexed.to_string(),
            "committedEndBytes": s.committed_end.to_string(),
            "gapBytes": gaps.to_string(),
            "tailBytes": s.tail_bytes.to_string(),
            "actionResultBytes": s.action_bytes.to_string(),
        },
        "observedFileLengths": {
            "segmentBytes": files.segment.apparent_bytes.map(|n| n.to_string()),
            "indexBytes": files.index.apparent_bytes.map(|n| n.to_string()),
        },
        "observedStorage": {
            "segment": observed_storage(files.segment),
            "index": observed_storage(files.index),
            "totalAllocatedBytes": files.total_allocated_bytes().map(|n| n.to_string()),
        },
    }))
}

impl Dashboard {
    fn page_permit(&self) -> Result<OwnedSemaphorePermit, Code> {
        self.page_slot
            .clone()
            .try_acquire_owned()
            .map_err(|_| Code::SERVICE_UNAVAILABLE)
    }

    fn sample_permit(&self) -> Result<OwnedSemaphorePermit, Code> {
        self.sample_slot
            .clone()
            .try_acquire_owned()
            .map_err(|_| Code::SERVICE_UNAVAILABLE)
    }

    fn observe_files(&self) -> Result<StorageObservation, Code> {
        let files = self
            .store
            .try_read()
            .map_err(|_| Code::SERVICE_UNAVAILABLE)?
            .inventory_files()
            .clone();
        Ok(files.observe())
    }

    fn capacity(&self) -> Result<String, Code> {
        let files = self.observe_files()?;
        let summary = {
            let store = self
                .store
                .try_read()
                .map_err(|_| Code::SERVICE_UNAVAILABLE)?;
            store
                .inventory_summary()
                .map_err(|_| Code::INTERNAL_SERVER_ERROR)?
        };
        Ok(capacity(&summary, files)?.to_string())
    }

    fn take_cursor(&self, cursor: &str) -> Result<Session, Code> {
        let mut active = self.active.lock().map_err(|_| Code::SERVICE_UNAVAILABLE)?;
        let expired = active.take_if(|session| Instant::now() >= session.expires);
        let session = active.take_if(|session| session.cursor() == cursor);
        drop(active);
        drop(expired);
        session.ok_or(Code::GONE)
    }

    fn open_cursor(&self) -> Result<Session, Code> {
        // A slow file observation must not hold the store lock or a revision.
        let files = self.observe_files()?;
        let store = self
            .store
            .try_read()
            .map_err(|_| Code::SERVICE_UNAVAILABLE)?;
        let replaced = self
            .active
            .lock()
            .map_err(|_| Code::SERVICE_UNAVAILABLE)?
            .take();
        drop(replaced);
        let expires = Instant::now() + TTL;
        let snapshot = store.inventory().map_err(|_| Code::INTERNAL_SERVER_ERROR)?;
        let sequence = self.sequence.fetch_add(1, Ordering::Relaxed);
        Ok(Session {
            id: format!("{:016x}-{sequence:x}", self.nonce),
            page: 0,
            expires,
            snapshot,
            files,
        })
    }

    fn finish_page(&self, session: Session, more: bool) -> Result<(), Code> {
        let mut active = self.active.lock().map_err(|_| Code::SERVICE_UNAVAILABLE)?;
        let expires = session.expires;
        if Instant::now() >= expires {
            return Err(Code::GONE);
        }
        if more {
            *active = Some(session);
            drop(active);
            self.deadline.send_replace(Some(expires));
        }
        Ok(())
    }

    fn page(&self, query: Option<String>) -> Result<String, Code> {
        let mut session = if let Some(cursor) = query {
            self.take_cursor(&cursor)?
        } else {
            self.open_cursor()?
        };
        if Instant::now() >= session.expires {
            return Err(Code::GONE);
        }
        let page = session.snapshot.page(32);
        if Instant::now() >= session.expires {
            return Err(Code::GONE);
        }
        let page = page.map_err(|_| Code::INTERNAL_SERVER_ERROR)?;
        session.page += 1;
        let s = session.snapshot.summary();
        let items: Vec<_> = page
            .entries
            .into_iter()
            .map(|e| {
                let action = e.kind == Kind::Action;
                let hash = format!("{:x}", sha2::digest::Output::<sha2::Sha256>::from(e.digest));
                json!({
                    "kind": if action { "action" } else { "cas" },
                    "hash": hash,
                    "sizeBytes": e.bytes,
                    "parts": (!action).then_some(e.parts),
                    "actionSizeBytes": action.then(|| e.size.to_string())
                })
            })
            .collect();
        let indexed = s.indexed_bytes.ok_or(Code::INTERNAL_SERVER_ERROR)?;
        let gaps = s.committed_end - indexed;
        let result = json!({
            "snapshot": session.id,
            "nextCursor": page.more.then(|| session.cursor()),
            "items": items,
            "capacity": capacity(s, session.files)?,
            "totals": {
                "objects": s.objects,
                "actions": s.actions,
                "chunks": s.chunks,
                "segmentBytes": s.committed_end,
                "indexedBytes": indexed,
                "gapBytes": gaps,
                "actionBytes": s.action_bytes
            }
        });
        let result = result.to_string();
        self.finish_page(session, page.more)?;
        Ok(result)
    }

    async fn route(self: Arc<Self>, req: Request<Incoming>) -> Result<(&'static str, Bytes), Code> {
        if ["host", "origin", "sec-fetch-site"]
            .iter()
            .any(|name| req.headers().get_all(*name).iter().count() > 1)
            || req.headers().get("host").and_then(|h| h.to_str().ok()) != Some(&self.host)
            || req
                .headers()
                .get("sec-fetch-site")
                .is_some_and(|v| v != "none" && v != "same-origin")
            || req
                .headers()
                .get("origin")
                .is_some_and(|v| v != format!("http://{}", self.host).as_str())
        {
            return Err(Code::FORBIDDEN);
        }
        if req.method() != Method::GET {
            return Err(Code::METHOD_NOT_ALLOWED);
        }
        match req.uri().path() {
            "/" => Ok((
                "text/html; charset=utf-8",
                Bytes::from_static(include_bytes!("../ui/index.html")),
            )),
            "/app.css" => Ok((
                "text/css",
                Bytes::from_static(include_bytes!("../ui/app.css")),
            )),
            "/app.js" => Ok((
                "text/javascript",
                Bytes::from_static(include_bytes!("../ui/app.js")),
            )),
            "/metrics" => Ok(("text/plain; version=0.0.4; charset=utf-8", {
                let mut text = self.metrics.render(self.flights.counts());
                self.uploads.render(&mut text);
                if let Some(monitor) = &self.retention {
                    crate::metrics::render_retention(&mut text, monitor);
                }
                if let Ok(parked) = self.active.lock().map(|active| active.is_some()) {
                    use std::fmt::Write;
                    text.push_str("# TYPE forge_cache_inventory_idle_pins gauge\n");
                    writeln!(text, "forge_cache_inventory_idle_pins {}", u8::from(parked)).unwrap();
                }
                text.into()
            })),
            "/api/ownership" => {
                let hash = req
                    .uri()
                    .query()
                    .and_then(|q| q.strip_prefix("hash="))
                    .ok_or(Code::BAD_REQUEST)?;
                let key = crate::parse_hash(hash).map_err(|_| Code::BAD_REQUEST)?;
                // Retain the slot through blocking work even if the client disconnects.
                let slot = self
                    .owner_slot
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| Code::SERVICE_UNAVAILABLE)?;
                let data = tokio::task::spawn_blocking(move || {
                    let _slot = slot;
                    let store = self
                        .store
                        .try_read()
                        .map_err(|_| Code::SERVICE_UNAVAILABLE)?;
                    let owner = store
                        .ownership(key)
                        .map_err(|err| match err.kind() {
                            std::io::ErrorKind::Unsupported => Code::NOT_IMPLEMENTED,
                            _ => Code::INTERNAL_SERVER_ERROR,
                        })?
                        .ok_or(Code::NOT_FOUND)?;
                    Ok::<_, Code>(
                        json!({
                            "parts": owner.parts,
                            "exclusiveChunks": owner.exclusive_chunks,
                            "exclusiveBytes": owner.exclusive_bytes,
                            "dependentActions": owner.dependent_actions,
                        })
                        .to_string(),
                    )
                })
                .await
                .map_err(|_| Code::INTERNAL_SERVER_ERROR)??;
                Ok(("application/json", data.into()))
            }
            "/api/inventory" => {
                let cursor = match req.uri().query() {
                    None => None,
                    Some(q) => Some(
                        q.strip_prefix("cursor=")
                            .ok_or(Code::BAD_REQUEST)?
                            .to_owned(),
                    ),
                };
                let page_permit = self.page_permit()?;
                let sample_permit = cursor.is_none().then(|| self.sample_permit()).transpose()?;
                let data = tokio::task::spawn_blocking(move || {
                    let _page_permit = page_permit;
                    let _sample_permit = sample_permit;
                    self.page(cursor)
                })
                .await
                .map_err(|_| Code::INTERNAL_SERVER_ERROR)??;
                Ok(("application/json", data.into()))
            }
            "/api/capacity" => {
                if req.uri().query().is_some() {
                    return Err(Code::BAD_REQUEST);
                }
                let permit = self.sample_permit()?;
                let data = tokio::task::spawn_blocking(move || {
                    let _permit = permit;
                    self.capacity()
                })
                .await
                .map_err(|_| Code::INTERNAL_SERVER_ERROR)??;
                Ok(("application/json", data.into()))
            }
            _ => Err(Code::NOT_FOUND),
        }
    }
    async fn handle(
        self: Arc<Self>,
        req: Request<Incoming>,
    ) -> Result<Response<Full<Bytes>>, Infallible> {
        let (code, mime, body) = match self.route(req).await {
            Ok((mime, body)) => (Code::OK, mime, body),
            Err(code) => (code, "text/plain", Bytes::new()),
        };
        Ok(Response::builder()
            .status(code)
            .header("content-type", mime)
            .header("cache-control", "no-store")
            .header("x-content-type-options", "nosniff")
            .header(
                "content-security-policy",
                "default-src 'self'; frame-ancestors 'none'; base-uri 'none'; form-action 'none'",
            )
            .body(Full::new(body))
            .unwrap())
    }
}

pub async fn serve(
    listener: TcpListener,
    store: Arc<RwLock<Backend>>,
    metrics: Arc<BatchReads>,
    uploads: Arc<crate::metrics::Uploads>,
    retention: Option<forge_service::store::RetentionMonitor>,
    flights: Arc<crate::flights::Flights>,
) {
    let (deadline, deadlines) = watch::channel(None);
    let state = Arc::new(Dashboard {
        host: match listener.local_addr().unwrap() {
            addr if addr.port() == 80 => addr.ip().to_string(),
            addr => addr.to_string(),
        },
        owner_slot: Arc::new(Semaphore::new(1)),
        sample_slot: Arc::new(Semaphore::new(1)),
        page_slot: Arc::new(Semaphore::new(1)),
        nonce: RandomState::new().hash_one("inventory"),
        sequence: AtomicU64::new(0),
        store,
        metrics,
        uploads,
        retention,
        flights,
        active: Arc::new(Mutex::new(None)),
        deadline,
    });
    tokio::spawn(reap_idle(state.active.clone(), deadlines));
    let slots = Arc::new(Semaphore::new(4));
    loop {
        let Ok((stream, _)) = listener.accept().await else {
            tokio::time::sleep(Duration::from_millis(100)).await;
            continue;
        };
        let Ok(slot) = slots.clone().try_acquire_owned() else {
            continue;
        };
        let dashboard = state.clone();
        tokio::spawn(async move {
            let _slot = slot;
            let service = service_fn(move |req| dashboard.clone().handle(req));
            let connection = http1::Builder::new()
                .keep_alive(false)
                .max_buf_size(8192)
                .serve_connection(TokioIo::new(stream), service);
            let _ = tokio::time::timeout(Duration::from_secs(5), connection).await;
        });
    }
}

#[cfg(test)]
mod tests;
