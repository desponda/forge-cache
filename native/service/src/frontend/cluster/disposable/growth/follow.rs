//! Keep the two adoption guards outside the serving task's RPC snapshots.
//! An edge that still needs the old destinations for writes cannot prevent
//! other edges from serving. It can prevent an unobserved promotion.
use super::{
    super::{Disposable, large, records::Records},
    Layout, Phase, Placement, Profile, Result, Roster, Routes, State, Switch, unchanged,
};
use std::{
    fs::File,
    future::pending,
    net::Ipv4Addr,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{net::TcpListener, time::sleep};

struct Control {
    map: Layout,
    path: PathBuf,
    state: State,
}

struct Edge {
    control: Arc<Control>,
    base: Routes,
    port: u16,
    switch: Arc<Switch>,
    // Before prepare this guards the directory. Before activation it
    // guards the stage. Once active the edge no longer polls or holds locks.
    guard: Option<File>,
    prepared: bool,
}

impl Edge {
    fn install(&mut self, phase: Phase) -> Result<()> {
        match phase {
            Phase::Base if !self.prepared => {}
            Phase::Base => return Err("missing previously installed growth stage".into()),
            Phase::Prepared(stage) => {
                // Acquire the second lock before releasing the first. The
                // activator can never observe a gap between these guards.
                let hold = self.control.state.adoption()?;
                hold.try_lock_shared()?;
                self.switch.install(&self.base, &stage, self.port)?;
                self.prepared = true;
                self.guard = Some(hold);
            }
            Phase::Active(stage) => {
                // Includes reopening a listener on a completed plan.
                self.switch.install(&self.base, &stage, self.port)?;
                self.switch.activate(stage.id)?;
                self.guard = None;
            }
        }
        Ok(())
    }

    async fn poll(&mut self) -> Result<()> {
        let control = self.control.clone();
        let prepared = self.prepared;
        let phase = tokio::task::spawn_blocking(move || {
            control.next(prepared).map_err(|err| err.to_string())
        })
        .await??;
        if let Some(phase) = phase {
            self.install(phase)?;
        }
        Ok(())
    }

    async fn follow(mut self) {
        let mut reported = false;
        while self.guard.is_some() {
            sleep(Duration::from_millis(200)).await;
            match self.poll().await {
                Ok(()) => reported = false,
                Err(error) if !reported => {
                    // Keep serving the last verified pins. Never drop an
                    // adoption guard on failed control I/O or malformed data.
                    eprintln!("disposable live growth paused: {error}");
                    reported = true;
                }
                Err(_) => {}
            }
        }
        // The new view lives in the service. Stop touching the state directory.
        drop(self);
        pending().await
    }
}

impl Control {
    fn next(&self, prepared: bool) -> Result<Option<Phase>> {
        if !self.state.advanced(prepared)? {
            return Ok(None);
        }
        unchanged(&self.path, &self.map)?;
        self.state.phase(&self.map).map(Some)
    }
}

pub(super) async fn serve(
    map: Layout,
    path: &Path,
    state: State,
    port: u16,
    scratch: Option<&Path>,
) -> Result<()> {
    let local_verify = crate::local_verification()?;
    let ram = crate::frontend::ram::Cache::from_env(false)?;
    map.profile
        .check_read_options(local_verify, ram.is_some())?;
    let mut shutdown = crate::shutdown::Shutdown::install()?;
    let handoff = super::super::configured_handoff(map.profile)?;
    let spool = large::scratch(map.profile == Profile::Large, scratch)?;
    let handoff = handoff.then(|| super::super::handoff::Handoff::with_spool(spool.clone()));
    let fixed = if state.rolling() {
        None
    } else {
        let guard = state.share()?;
        Some((guard, state.phase(&map)?))
    };
    let actions = Records::remote(&map)?;
    let blobs = Roster::checked(map.blobs.clone())?;
    let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
    let addr = listener.local_addr()?;
    if blobs.contains_port(addr.port()) || map.actions.iter().any(|&(p, _)| p == addr.port()) {
        return Err("live edge cannot listen on a storage or action port".into());
    }
    let switch = Arc::new(Switch::default());
    let service = Disposable {
        owners: map.profile.connect(&blobs)?.into(),
        placement: Arc::new(Placement::initial(blobs.len())?),
        actions,
        growth: Some(switch.clone()),
        local_verify,
        spool,
        ram,
        handoff,
    };
    unchanged(path, &map)?;
    let follow: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> =
        if let Some((guard, phase)) = fixed {
            let mut edge = Edge {
                base: service.routes(),
                control: Arc::new(Control {
                    map,
                    path: path.into(),
                    state,
                }),
                port: addr.port(),
                switch,
                prepared: false,
                guard: Some(guard),
            };
            edge.install(phase)?;
            Box::pin(edge.follow())
        } else {
            Box::pin(super::rolling::watch::attach(
                map,
                path,
                state,
                service.routes(),
                addr.port(),
                switch,
            )?)
        };
    if shutdown.requested().await {
        return Ok(());
    }
    let admission = service.admission();
    println!("{addr}");
    tokio::select! {
        result = crate::serve(shutdown, listener, service, admission, None) => result,
        () = follow => unreachable!("the edge watcher never terminates"),
    }
}
