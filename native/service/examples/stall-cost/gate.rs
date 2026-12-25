use crate::{
    HOLD, Result,
    wire::google::bytestream::{
        ReadRequest, ReadResponse,
        byte_stream_client::ByteStreamClient,
        byte_stream_server::{ByteStream, ByteStreamServer},
    },
};
use std::{
    net::{Ipv4Addr, SocketAddrV4},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::{
    net::TcpListener,
    sync::mpsc,
    task::JoinHandle,
    time::{Instant, sleep_until},
};
use tokio_stream::wrappers::TcpListenerStream;
use tonic::{
    Request, Response, Status,
    codegen::BoxStream,
    transport::{Channel, Endpoint, Server},
};

#[derive(Clone)]
struct Gate {
    backend: Channel,
    resource: String,
    pin: String,
    entered: Arc<AtomicBool>,
    events: mpsc::Sender<Instant>,
}

#[tonic::async_trait]
impl ByteStream for Gate {
    async fn read(
        &self,
        request: Request<ReadRequest>,
    ) -> std::result::Result<Response<BoxStream<ReadResponse>>, Status> {
        if request
            .metadata()
            .get("x-forge-static-replica-v1")
            .and_then(|value| value.to_str().ok())
            != Some(&self.pin)
        {
            return Err(Status::unavailable("wrong storage member"));
        }
        if request.get_ref().resource_name == self.resource
            && !self.entered.swap(true, Ordering::Relaxed)
        {
            let start = Instant::now();
            self.events
                .try_send(start)
                .map_err(|_| Status::internal("gate observer missing"))?;
            sleep_until(start + HOLD).await;
            self.events
                .try_send(Instant::now())
                .map_err(|_| Status::internal("gate observer missing"))?;
        }
        let reply = ByteStreamClient::new(self.backend.clone())
            .read(request)
            .await?
            .into_inner();
        Ok(Response::new(Box::pin(reply)))
    }
}

pub struct Proxy {
    addr: SocketAddrV4,
    task: JoinHandle<()>,
    pub events: mpsc::Receiver<Instant>,
}

impl Proxy {
    pub async fn start(backend: SocketAddrV4, resource: String, pin: String) -> Result<Self> {
        let backend = Endpoint::from_shared(format!("http://{backend}"))?.connect_lazy();
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let std::net::SocketAddr::V4(addr) = listener.local_addr()? else {
            return Err("expected IPv4".into());
        };
        let (send, events) = mpsc::channel(2);
        let gate = Gate {
            backend,
            resource,
            pin,
            events: send,
            entered: Arc::new(AtomicBool::new(false)),
        };
        let task = tokio::spawn(async move {
            Server::builder()
                .add_service(ByteStreamServer::new(gate))
                .serve_with_incoming(TcpListenerStream::new(listener))
                .await
                .expect("serve loopback gate");
        });
        Ok(Self { addr, task, events })
    }

    pub fn port(&self) -> u16 {
        self.addr.port()
    }
}

impl Drop for Proxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}
