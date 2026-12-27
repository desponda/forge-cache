//! A shared phase guard covers the entire time an edge can admit new
//! requests on that view. Take the next guard before releasing this one.
//! A stopped watcher can delay an operation but cannot endorse it.
use super::super::{Placement, Routes, Switch, paths::Paths, switch::connect_members};
use super::{Change, Epoch, Layout, Profile, Result, State, unchanged};
use std::{
    fs::File,
    future::Future,
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};

struct Root {
    map: Layout,
    initial: Arc<Placement>,
    path: PathBuf,
    state: State,
}

struct Installed {
    epoch: Epoch,
    paths: Paths,
    file: Arc<File>,
    _guard: File,
}

impl Root {
    fn load(&self) -> Result<Installed> {
        unchanged(&self.path, &self.map)?;
        let (epoch, file) = self.state.current(&self.map)?;
        let guard = self.state.guard(epoch.prepared)?;
        guard.try_lock_shared()?;
        // A late opener could have sampled the old inode on the other
        // side of a rename. Never serve it, even for a single request.
        if self.state.changed(&file)? {
            return Err("rolling CAS changed while acquiring the adoption guard".into());
        }
        let paths = Paths::replay(
            self.initial.clone(),
            &epoch.widths,
            epoch.prepared && epoch.change == Change::Append,
        )?;
        Ok(Installed {
            paths,
            epoch,
            file: Arc::new(file),
            _guard: guard,
        })
    }

    async fn poll(self: &Arc<Self>, current: &Installed) -> Result<Option<Installed>> {
        let root = self.clone();
        let observed = current.file.clone();
        let candidate = tokio::task::spawn_blocking(move || -> std::result::Result<_, String> {
            if !root.state.changed(&observed).map_err(|e| e.to_string())? {
                return Ok(None);
            }
            root.load().map(Some).map_err(|e| e.to_string())
        })
        .await??;
        if let Some(view) = &candidate {
            let fleet = self.state.fleet().ok_or("missing rolling membership")?;
            if !view.epoch.follows(&current.epoch, &self.map, fleet) {
                return Err("rolling CAS skipped or rewound an adoption step".into());
            }
        }
        Ok(candidate)
    }
}

struct Listener {
    base: Routes,
    profile: Profile,
    port: u16,
    switch: Arc<Switch>,
}

impl Listener {
    fn install(&self, current: &Installed, previous: Option<&Epoch>) -> Result<()> {
        let view = &current.epoch;
        if view.owners.iter().any(|&(p, _)| p == self.port) {
            return Err("rolling replacement and edge share a port".into());
        }
        let prior = self.switch.routes().unwrap_or_else(|| self.base.clone());
        let mut peers = Vec::with_capacity(view.owners.len());
        for (slot, member) in view.owners.iter().enumerate() {
            if previous.is_some_and(|old| old.owners.get(slot) == Some(member)) {
                peers.push(prior.owners[slot].clone());
            } else {
                peers.extend(connect_members(
                    std::slice::from_ref(member),
                    self.base.owners.first(),
                    self.profile,
                )?);
            }
        }
        let blocked = match view.change {
            Change::Replace { slot, .. } if view.prepared => Some(slot),
            _ => None,
        };
        self.switch
            .install_roster(peers, current.paths.clone(), blocked)
    }
}

pub(in super::super) fn attach(
    map: Layout,
    path: &Path,
    state: State,
    base: Routes,
    port: u16,
    switch: Arc<Switch>,
) -> Result<impl Future<Output = ()> + Send + 'static> {
    let profile = map.profile;
    let root = Arc::new(Root {
        initial: base.paths.base()?,
        map,
        path: path.to_owned(),
        state,
    });
    let listener = Listener {
        base,
        profile,
        port,
        switch,
    };
    let mut current = root.load()?;
    listener.install(&current, None)?;
    Ok(async move {
        let mut reported = false;
        loop {
            tokio::time::sleep(Duration::from_millis(200)).await;
            let observation = root.poll(&current).await.and_then(|next| {
                if let Some(next) = next {
                    listener.install(&next, Some(&current.epoch))?;
                    current = next;
                }
                Ok(())
            });
            match observation {
                Ok(()) => reported = false,
                Err(error) if !reported => {
                    eprintln!("rolling CAS adoption paused: {error}");
                    reported = true;
                }
                Err(_) => {}
            }
        }
    })
}
