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
    file: File,
    _guard: File,
}

impl Root {
    fn load(&self, previous: Option<&Installed>) -> Result<Installed> {
        unchanged(&self.path, &self.map)?;
        let (epoch, file) = self.state.current(&self.map)?;
        let guard = self.state.guard(epoch.prepared)?;
        guard.try_lock_shared()?;
        // A late opener could have sampled the old inode on the other
        // side of a rename. Never serve it, even for a single request.
        if self.state.changed(&file)? {
            return Err("rolling CAS changed while acquiring the adoption guard".into());
        }
        let promoted = if let Some(previous) = previous {
            let fleet = self.state.fleet().ok_or("missing rolling membership")?;
            if !epoch.follows(&previous.epoch, &self.map, fleet) {
                return Err("rolling CAS skipped or rewound an adoption step".into());
            }
            if previous.epoch.prepared && previous.epoch.change == Change::Append {
                previous
                    .paths
                    .activate_wide_append(previous.epoch.before_append())
            } else {
                None
            }
        } else {
            None
        };
        let paths = match promoted {
            Some(paths) => paths,
            None => Paths::replay(
                self.initial.clone(),
                &epoch.widths,
                epoch.prepared && epoch.change == Change::Append,
            )?,
        };
        Ok(Installed {
            paths,
            epoch,
            file,
            _guard: guard,
        })
    }

    async fn poll(self: &Arc<Self>, current: &Arc<Installed>) -> Result<Option<Installed>> {
        let root = self.clone();
        let observed = current.clone();
        let candidate = tokio::task::spawn_blocking(move || -> std::result::Result<_, String> {
            if !root
                .state
                .changed(&observed.file)
                .map_err(|e| e.to_string())?
            {
                return Ok(None);
            }
            root.load(Some(&observed))
                .map(Some)
                .map_err(|e| e.to_string())
        })
        .await??;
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
    let mut current = Arc::new(root.load(None)?);
    listener.install(&current, None)?;
    Ok(async move {
        let mut reported = false;
        loop {
            tokio::time::sleep(Duration::from_millis(200)).await;
            let observation = root.poll(&current).await.and_then(|next| {
                if let Some(next) = next {
                    listener.install(&next, Some(&current.epoch))?;
                    current = Arc::new(next);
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

#[cfg(test)]
mod tests {
    use super::super::{super::Identity, hex};
    use super::*;
    use crate::cas_dir::Dir;

    #[tokio::test]
    async fn wide_activation_retains_prepared_view_and_refuses_repeated_adoption() -> Result<()> {
        let scratch = Dir::new();
        let path = scratch.0.join("layout");
        let directory = scratch.0.join("root");
        let members = (1..=8u8)
            .map(|i| format!("{}={}", 19000 + u16::from(i), hex([i; 32])))
            .collect::<Vec<_>>()
            .join(",");
        Layout::create(
            &path,
            &members,
            &format!("19201={},19202={}", hex([10; 32]), hex([11; 32])),
        )?;
        let map = Layout::load(&path)?;
        State::create_rolling(
            &map,
            &directory,
            &Identity {
                local: [12; 32],
                count: 2,
            },
        )?;
        State::bind(
            &map,
            &directory,
            &format!("{},{}", hex([12; 32]), hex([13; 32])),
        )?;
        let state = State::open(&map, &directory)?;
        let root = Arc::new(Root {
            map,
            initial: Arc::new(Placement::initial(8)?),
            path,
            state,
        });
        let fleet = root.state.fleet().unwrap();
        let genesis = Arc::new(root.load(None)?);
        assert!(root.poll(&genesis).await?.is_none());
        let prepared =
            genesis
                .epoch
                .append(&root.map, fleet, &format!("19009={}", hex([9; 32])))?;
        root.state.commit(&root.map, &genesis.epoch, &prepared)?;
        let before = Arc::new(root.poll(&genesis).await?.unwrap());
        let retained = before.paths.clone();
        drop(genesis);

        let mut next = prepared.clone();
        next.prepared = false;
        root.state.commit(&root.map, &prepared, &next)?;
        let activated = Arc::new(root.poll(&before).await?.unwrap());
        assert_eq!(activated.epoch, next);
        assert!(!activated.paths.same_map(&retained));
        assert!(retained.same_map(&before.paths));
        assert!(root.poll(&activated).await?.is_none());
        assert!(root.load(Some(&activated)).is_err());

        let cold = root.load(None)?;
        let expected_before = Paths::replay(root.initial.clone(), &[8, 9], true)?;
        for i in 0..=u16::MAX {
            let mut key = [0; 32];
            key[..2].copy_from_slice(&i.to_le_bytes());
            assert_eq!(activated.paths.index(&key), cold.paths.index(&key));
            assert!(
                activated
                    .paths
                    .alternatives(&key)
                    .eq(cold.paths.alternatives(&key))
            );
            assert_eq!(retained.index(&key), expected_before.index(&key));
            assert!(
                retained
                    .alternatives(&key)
                    .eq(expected_before.alternatives(&key))
            );
        }
        Ok(())
    }
}
