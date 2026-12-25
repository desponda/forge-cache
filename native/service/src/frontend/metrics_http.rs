//! Bounded operator HTTP transport for trusted IPv4 loopback listeners.
use super::cluster::dashboard::Dashboard;
use http_body_util::Full;
use hyper::{
    Method, Request, Response, StatusCode, body::Bytes, http::uri::PathAndQuery,
    server::conn::http1, service::service_fn,
};
use hyper_util::rt::TokioIo;
use std::{convert::Infallible, fmt, io, net::SocketAddr, sync::Arc, time::Duration};
use tokio::{net::TcpListener, task::JoinSet, time};

const CONNECTIONS: usize = 4;
const HEADERS: usize = 8192;
pub(super) const MAX_REPORT_BYTES: usize = 16 * 1024;
const MAX_PAGE_BYTES: usize = 64 * 1024;
const DEADLINE: Duration = Duration::from_secs(5);

#[derive(Default)]
struct Report {
    text: String,
    overflowed: bool,
}

impl fmt::Write for Report {
    fn write_str(&mut self, text: &str) -> fmt::Result {
        if self.text.len().saturating_add(text.len()) > MAX_REPORT_BYTES {
            self.overflowed = true;
            return Err(fmt::Error);
        }
        self.text.push_str(text);
        Ok(())
    }
}

fn loopback_host(address: SocketAddr) -> io::Result<String> {
    match address {
        SocketAddr::V4(address) if address.ip().is_loopback() => Ok(if address.port() == 80 {
            address.ip().to_string()
        } else {
            address.to_string()
        }),
        _ => Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "expected IPv4 loopback metrics listener",
        )),
    }
}

enum Target {
    Metrics,
    Page(PathAndQuery),
}

fn route<B>(request: &Request<B>, host: &str, pages: bool) -> Result<Target, StatusCode> {
    let headers = request.headers();
    if ["host", "sec-fetch-site"]
        .iter()
        .any(|name| headers.get_all(*name).iter().count() > 1)
        || headers.get("host").and_then(|value| value.to_str().ok()) != Some(host)
        || headers.contains_key("origin")
        || headers
            .get("sec-fetch-site")
            .is_some_and(|value| value != "none" && value != "same-origin")
    {
        return Err(StatusCode::FORBIDDEN);
    }
    if request.method() != Method::GET {
        return Err(StatusCode::METHOD_NOT_ALLOWED);
    }
    let uri = request.uri();
    if uri.authority().is_some() || uri.scheme().is_some() {
        return Err(StatusCode::NOT_FOUND);
    }
    let target = uri.path_and_query().ok_or(StatusCode::NOT_FOUND)?;
    if target.as_str() == "/metrics" {
        return Ok(Target::Metrics);
    }
    if pages && Dashboard::accepts_path(target.path()) {
        return Ok(Target::Page(target.clone()));
    }
    Err(StatusCode::NOT_FOUND)
}

pub(super) type Rendered = Result<(StatusCode, &'static str, String), StatusCode>;

fn metrics_report(render: impl FnOnce(&mut dyn fmt::Write) -> Result<(), StatusCode>) -> Rendered {
    let mut report = Report::default();
    render(&mut report)?;
    if report.overflowed {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }
    Ok((
        StatusCode::OK,
        "text/plain; version=0.0.4; charset=utf-8",
        report.text,
    ))
}

fn page_report(result: Rendered) -> Rendered {
    let (code, mime, body) = result?;
    if body.len() > MAX_PAGE_BYTES {
        return Err(StatusCode::INTERNAL_SERVER_ERROR);
    }
    Ok((code, mime, body))
}

fn response(result: Rendered) -> Response<Full<Bytes>> {
    let (code, mime, body) = match result {
        Ok((code, mime, body)) => (code, mime, Bytes::from(body)),
        Err(code) => (code, "text/plain", Bytes::new()),
    };
    let mut response = Response::builder()
        .status(code)
        .header("content-type", mime)
        .header("cache-control", "no-store")
        .header("x-content-type-options", "nosniff");
    if code == StatusCode::METHOD_NOT_ALLOWED {
        response = response.header("allow", "GET");
    }
    response.body(Full::new(body)).unwrap()
}

/// Serve the already bound IPv4 loopback listener until the future is dropped.
/// The renderer runs synchronously for a valid scrape and must not block.
/// Write directly to the bounded sink. Return 503 for an unavailable sample or
/// 500 for a formatting error. Error responses discard partial output.
pub(super) async fn serve(
    listener: TcpListener,
    render: impl Fn(&mut dyn fmt::Write) -> Result<(), StatusCode> + Send + Sync + 'static,
) -> io::Result<()> {
    serve_with_pages(listener, render, None).await
}

pub(super) async fn serve_with_pages(
    listener: TcpListener,
    render: impl Fn(&mut dyn fmt::Write) -> Result<(), StatusCode> + Send + Sync + 'static,
    pages: Option<Dashboard>,
) -> io::Result<()> {
    let host: Arc<str> = loopback_host(listener.local_addr()?)?.into();
    let render = Arc::new(render);
    let mut scrapes = JoinSet::new();
    loop {
        tokio::select! {
            _ = scrapes.join_next(), if !scrapes.is_empty() => {}
            incoming = listener.accept() => {
                let Ok((stream, _)) = incoming else {
                    time::sleep(Duration::from_millis(100)).await;
                    continue;
                };
                while scrapes.try_join_next().is_some() {}
                if scrapes.len() >= CONNECTIONS {
                    continue;
                }
                let host = host.clone();
                let render = render.clone();
                let pages = pages.clone();
                scrapes.spawn(async move {
                    let service = service_fn(move |request| {
                        let target = route(&request, &host, pages.is_some());
                        let render = render.clone();
                        let pages = match &target {
                            Ok(Target::Page(_)) => pages.clone(),
                            _ => None,
                        };
                        // The async renderer owns only a validated target.
                        // Request headers and body are dropped by this callback.
                        async move {
                            let result = match target {
                                Ok(Target::Metrics) => metrics_report(&*render),
                                Ok(Target::Page(target)) => match pages {
                                    Some(pages) => page_report(pages.render(target.as_str()).await),
                                    None => Err(StatusCode::NOT_FOUND),
                                },
                                Err(code) => Err(code),
                            };
                            Ok::<_, Infallible>(response(result))
                        }
                    });
                    let connection = http1::Builder::new()
                        .keep_alive(false)
                        .max_buf_size(HEADERS)
                        .serve_connection(TokioIo::new(stream), service);
                    let _ = time::timeout(DEADLINE, connection).await;
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http_body_util::BodyExt;

    const HOST: &str = "127.0.0.1:9093";

    fn get(target: &str) -> Request<()> {
        Request::get(target).header("host", HOST).body(()).unwrap()
    }

    fn respond<B>(
        request: &Request<B>,
        host: &str,
        render: impl FnOnce(&mut dyn fmt::Write) -> Result<(), StatusCode>,
    ) -> Response<Full<Bytes>> {
        response(route(request, host, false).and_then(|_| metrics_report(render)))
    }

    #[test]
    fn metrics_http_requires_a_loopback_listener_and_strict_request_target() {
        assert_eq!(loopback_host(HOST.parse().unwrap()).unwrap(), HOST);
        assert_eq!(
            loopback_host("127.0.0.1:80".parse().unwrap()).unwrap(),
            "127.0.0.1"
        );
        for address in ["0.0.0.0:9093", "192.0.2.1:9093", "[::1]:9093"] {
            assert_eq!(
                loopback_host(address.parse().unwrap()).unwrap_err().kind(),
                io::ErrorKind::PermissionDenied
            );
        }
        assert!(matches!(
            route(&get("/metrics"), HOST, false),
            Ok(Target::Metrics)
        ));
        for target in ["/", "/metrics?query=x", "http://127.0.0.1:9093/metrics"] {
            let reply = respond(&get(target), HOST, |_| {
                panic!("invalid target reached renderer")
            });
            assert_eq!(reply.status(), StatusCode::NOT_FOUND);
        }
        let post = Request::post("/metrics")
            .header("host", HOST)
            .body(())
            .unwrap();
        let reply = respond(&post, HOST, |_| panic!("POST reached renderer"));
        assert_eq!(reply.status(), StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(reply.headers()["allow"], "GET");
    }

    #[test]
    fn metrics_http_rejects_ambiguous_host_and_browser_origins_before_rendering() {
        let bad_host = Request::get("/metrics")
            .header("host", "other.example")
            .body(())
            .unwrap();
        let missing_host = Request::get("/metrics").body(()).unwrap();
        let mut duplicate_host = get("/metrics");
        duplicate_host
            .headers_mut()
            .append("host", HOST.parse().unwrap());
        let mut origin = get("/metrics");
        origin
            .headers_mut()
            .insert("origin", "http://127.0.0.1:9093".parse().unwrap());
        let mut cross_site = get("/metrics");
        cross_site
            .headers_mut()
            .insert("sec-fetch-site", "cross-site".parse().unwrap());
        let mut duplicate_site = get("/metrics");
        duplicate_site
            .headers_mut()
            .append("sec-fetch-site", "none".parse().unwrap());
        duplicate_site
            .headers_mut()
            .append("sec-fetch-site", "same-origin".parse().unwrap());
        for request in [
            bad_host,
            missing_host,
            duplicate_host,
            origin,
            cross_site,
            duplicate_site,
        ] {
            let reply = respond(&request, HOST, |_| {
                panic!("forbidden request reached renderer")
            });
            assert_eq!(reply.status(), StatusCode::FORBIDDEN);
        }
    }

    #[test]
    fn lookup_targets_preserve_the_query_and_require_dashboard_access() {
        for path in ["/lookup", "/api/lookup"] {
            let url = format!("{path}?hash={}", "0".repeat(64));
            let mut request = get(&url);
            assert!(matches!(
                route(&request, HOST, false),
                Err(StatusCode::NOT_FOUND)
            ));
            let Ok(Target::Page(target)) = route(&request, HOST, true) else {
                panic!("expected dashboard route for {url}");
            };
            assert_eq!(target.as_str(), url);
            assert!(matches!(
                route(&request, "127.0.0.1:9094", true),
                Err(StatusCode::FORBIDDEN)
            ));
            *request.method_mut() = Method::HEAD;
            assert!(matches!(
                route(&request, HOST, true),
                Err(StatusCode::METHOD_NOT_ALLOWED)
            ));
        }
        for target in [
            "/lookup/?hash=0",
            "/api/%6cookup?hash=0",
            "http://127.0.0.1:9093/api/lookup?hash=0",
        ] {
            assert!(matches!(
                route(&get(target), HOST, true),
                Err(StatusCode::NOT_FOUND)
            ));
        }
    }

    #[test]
    fn dashboard_targets_are_opt_in_and_pass_only_validated_paths() {
        for path in [
            "/",
            "/api/cluster?group=0&after=abc",
            "/hot",
            "/api/hot",
            "/actions",
            "/api/actions",
        ] {
            assert!(matches!(
                route(&get(path), HOST, false),
                Err(StatusCode::NOT_FOUND)
            ));
            let Ok(Target::Page(target)) = route(&get(path), HOST, true) else {
                panic!("expected dashboard route for {path}");
            };
            assert_eq!(target.as_str(), path);
        }
        for path in [
            "/metrics?query=x",
            "/api/cluster/",
            "/api/%63luster",
            "http://127.0.0.1:9093/api/cluster",
        ] {
            assert!(matches!(
                route(&get(path), HOST, true),
                Err(StatusCode::NOT_FOUND)
            ));
        }
        let mut origin = get("/api/actions");
        origin
            .headers_mut()
            .insert("origin", "null".parse().unwrap());
        assert!(matches!(
            route(&origin, HOST, true),
            Err(StatusCode::FORBIDDEN)
        ));
        let post = Request::post("/actions")
            .header("host", HOST)
            .body(())
            .unwrap();
        assert!(matches!(
            route(&post, HOST, true),
            Err(StatusCode::METHOD_NOT_ALLOWED)
        ));
    }

    #[tokio::test]
    async fn dashboard_response_cap_counts_bytes_and_discards_overflow() {
        let data = "é".repeat(MAX_PAGE_BYTES / 2);
        for code in [StatusCode::OK, StatusCode::SERVICE_UNAVAILABLE] {
            let reply = response(page_report(Ok((
                code,
                "text/html; charset=utf-8",
                data.clone(),
            ))));
            assert_eq!(reply.status(), code);
            assert_eq!(reply.headers()["content-type"], "text/html; charset=utf-8");
            assert_eq!(reply.headers()["cache-control"], "no-store");
            assert_eq!(reply.headers()["x-content-type-options"], "nosniff");
            assert_eq!(reply.into_body().collect().await.unwrap().to_bytes(), data);
        }

        let overflow = response(page_report(Ok((
            StatusCode::SERVICE_UNAVAILABLE,
            "text/html; charset=utf-8",
            data + "!",
        ))));
        assert_eq!(overflow.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert!(
            overflow
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .is_empty()
        );
    }

    #[tokio::test]
    async fn metrics_http_caps_the_body_and_discards_partial_reports() {
        let request = get("/metrics");
        let at_limit = "x".repeat(MAX_REPORT_BYTES);
        let ok = respond(&request, HOST, |out| {
            out.write_str(&at_limit)
                .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)
        });
        assert_eq!(ok.status(), StatusCode::OK);
        assert_eq!(
            ok.headers()["content-type"],
            "text/plain; version=0.0.4; charset=utf-8"
        );
        assert_eq!(ok.headers()["cache-control"], "no-store");
        assert_eq!(ok.headers()["x-content-type-options"], "nosniff");
        assert_eq!(ok.into_body().collect().await.unwrap().to_bytes(), at_limit);

        let overflow = respond(&request, HOST, |out| {
            out.write_str(&at_limit).unwrap();
            assert!(out.write_str("!").is_err());
            Ok(())
        });
        assert_eq!(overflow.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert!(
            overflow
                .into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .is_empty()
        );

        let busy = respond(&request, HOST, |out| {
            out.write_str("partial data").unwrap();
            Err(StatusCode::SERVICE_UNAVAILABLE)
        });
        assert_eq!(busy.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert!(
            busy.into_body()
                .collect()
                .await
                .unwrap()
                .to_bytes()
                .is_empty()
        );
    }
}
