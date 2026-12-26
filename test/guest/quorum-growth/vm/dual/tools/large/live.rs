//! Prove that the outputs named by a hit are readable on the very same
//! client connection after losing an active owner. The host independently
//! requires a router-side payload witness before it cuts power to that owner.
use super::{
    FILE, Phase, ROUTERS, Result, SIDECAR, action_on, invalid, pins, read_on, rpc::Session,
};
use std::{
    fs,
    io::{self, Write},
    path::Path,
    time::Duration,
};
use tokio::time::{sleep, timeout};

const WARM: &str = "large-live-warm";
const HELD: &str = "large-live-held";

pub(super) fn marked(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(meta) if meta.is_file() && meta.len() == 0 => Ok(true),
        Ok(_) => Err(invalid("expected an empty regular live-loss marker").into()),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

pub(crate) async fn run(bootstrap: &Path, route: &Path) -> Result<()> {
    let cut = Path::new("/host/owner4-cut");
    let closed = Path::new("/host/owner4-routes-closed");
    timeout(Duration::from_secs(54), async {
        pins::read(Phase::Cold, bootstrap, route)?
            .ok_or_else(|| invalid("missing active roster"))?;
        if marked(cut)? || marked(closed)? {
            return Err(invalid("stale live-loss marker").into());
        }
        let session = timeout(Duration::from_secs(20), async {
            let session = Session::open(ROUTERS[0]).await?;
            // One connection pins these requests to one pool worker. Three
            // full reads advance past all three replicas even when the last
            // owner's turn on a previous connection was a small sidecar.
            for _ in 0..3 {
                read_on(WARM, &session, FILE, 0).await?;
            }
            action_on(WARM, &session, false).await?;
            io::stdout().flush()?;
            Ok::<_, Box<dyn std::error::Error>>(session)
        })
        .await
        .map_err(|_| invalid("live-loss warm probe exceeded its deadline"))??;

        while !marked(closed)? {
            sleep(Duration::from_millis(25)).await;
        }
        if !marked(cut)? {
            return Err(invalid("routes closed without a confirmed owner cut").into());
        }
        for blob in [FILE, SIDECAR] {
            read_on(HELD, &session, blob, 0).await?;
        }
        Ok(())
    })
    .await
    .map_err(|_| invalid("live-loss stream exceeded its deadline"))?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn markers_must_be_empty_regular_files() {
        let dir = std::env::temp_dir().join(format!("forge-live-markers-{}", std::process::id()));
        fs::create_dir(&dir).unwrap();
        let path = dir.join("cut");
        assert!(!marked(&path).unwrap());
        assert!(marked(&dir).is_err());
        fs::write(&path, b"stale").unwrap();
        assert!(marked(&path).is_err());
        fs::write(&path, b"").unwrap();
        assert!(marked(&path).unwrap());
        #[cfg(unix)]
        {
            let link = dir.join("alias");
            std::os::unix::fs::symlink(&path, &link).unwrap();
            assert!(marked(&link).is_err());
            fs::remove_file(link).unwrap();
        }
        fs::remove_file(path).unwrap();
        fs::remove_dir(dir).unwrap();
    }
}
