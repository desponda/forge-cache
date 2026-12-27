//! A dedicated local CAS that may reclaim unreferenced one-copy outputs.
//! Never advertise a pin that a non-evicting placement could accept.
use super::{Cache, Result, incoming};
use crate::{OwnerServices, backend::Backend, migration, shutdown::Shutdown};
use forge_service::store::{RetentionPolicy, Store};
use std::{net::Ipv4Addr, path::Path, sync::Arc};
use tokio::{net::TcpListener, sync::Notify};

fn limit(raw: &str, maximum: u64) -> Result<u64> {
    let n = raw.parse::<u64>()?;
    if n == 0 || n > maximum || raw != n.to_string() {
        return Err(format!("expected a canonical limit in 1..={maximum}").into());
    }
    Ok(n)
}

pub(super) async fn run(
    dir: &str,
    port: u16,
    bytes: &str,
    objects: &str,
    parts: &str,
) -> Result<()> {
    let mut shutdown = Shutdown::install()?;
    let mut store = Store::open_disposable(
        Path::new(dir),
        limit(bytes, 1 << 40)?,
        limit(objects, 65_536)?,
        limit(parts, 262_144)?,
        true,
    )?;
    let id = store.member_id()?.ok_or("missing disposable member")?;
    let (failed, failure) = tokio::sync::oneshot::channel();
    store.on_commit_failure(move || {
        let _ = failed.send(());
    });
    let fenced = Arc::new(Notify::new());
    let backend = Backend::retaining(store, RetentionPolicy::SecondChance, fenced.clone())?;
    let mut cache = Cache::new(backend);
    cache.cas_only = true;
    let services = OwnerServices {
        catalog: Some(migration::Catalog::turnover_capacity(cache.clone())),
        verifier: None,
    };
    let admission =
        incoming::AdmissionLayer::new(Some(incoming::member_header(&id))).for_disposable_owner();
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
    if shutdown.requested().await {
        return Ok(());
    }
    println!("{}", listener.local_addr()?);
    tokio::select! {
        result = crate::serve(shutdown, listener, cache, admission, Some(services)) => result,
        _ = fenced.notified() => Err("retention state unavailable, restart required".into()),
        Ok(()) = failure => Err("uncertain index commit, restart required".into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn canonical_bounded_limits() {
        for invalid in [
            "",
            "0",
            "01",
            "+1",
            " 1",
            "-1",
            "17",
            "18446744073709551616",
        ] {
            assert!(limit(invalid, 16).is_err());
        }
        assert_eq!(limit("1", 16).unwrap(), 1);
        assert_eq!(limit("16", 16).unwrap(), 16);
    }
}
