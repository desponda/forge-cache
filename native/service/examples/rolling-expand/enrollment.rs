//! Test-only in-process bridge to the normal rolling command implementation.
use super::*;
#[path = "enrollment/adoption.rs"]
mod adoption;
#[path = "enrollment/lib.rs"]
pub(crate) mod core;
pub(crate) use adoption::{RotationCustody, RotationIdentity};
#[cfg(test)]
#[path = "enrollment/discovery.rs"]
pub(crate) mod discovery;
use self::core::{
    Epoch, Error, Executor, Guard, Mapping, Plan, Progress, Provider, Scope, Snapshot, Step,
};

type TickResult<T> = std::result::Result<T, Error>;

pub(crate) struct Link {
    forge: PathBuf,
    map: PathBuf,
    roots: [PathBuf; 2],
    state: PathBuf,
    scope: Scope,
}

impl Link {
    pub(crate) fn new(
        forge: &str,
        map: &Path,
        roots: &[PathBuf; 2],
        state: &Path,
        scope: Scope,
    ) -> Result<Self> {
        let roots = [
            canonical(path_text(&roots[0])?, true)?,
            canonical(path_text(&roots[1])?, true)?,
        ];
        let state = canonical(path_text(state)?, true)?;
        if !valid_roots(&[roots[0].clone(), roots[1].clone(), state.clone()]) {
            return Err("enrollment state and control roots must be disjoint".into());
        }
        let link = Self {
            forge: canonical(forge, false)?,
            map: canonical(path_text(map)?, false)?,
            roots,
            state,
            scope,
        };
        link.actions()?;
        Ok(link)
    }

    // The caller provisions one private state directory per scope and excludes
    // all direct control commands and route changes during a controller tick.
    pub(crate) fn initialize(&self, mapping: Mapping, snapshot: &Snapshot) -> TickResult<Executor> {
        Executor::initialize(
            &self.state,
            mapping,
            &mut self.session(snapshot, |_, _| Ok(())),
        )
    }

    pub(crate) fn reopen(&self) -> TickResult<Executor> {
        Executor::open(&self.state)
    }

    pub(crate) fn tick(
        &self,
        executor: &mut Executor,
        snapshot: &Snapshot,
        after_commit: impl FnMut(&str, usize) -> Result<()>,
    ) -> TickResult<Step> {
        if executor.directory() != self.state.as_path() {
            return Err(Error::Unsafe);
        }
        executor.tick(&mut self.session(snapshot, after_commit))
    }

    pub(crate) fn journal(&self, head: &[u8; 32]) -> PathBuf {
        self.state.join(format!("append-{}", hex(head)))
    }

    fn session<'a, H>(&'a self, snapshot: &'a Snapshot, after_commit: H) -> Session<'a, H>
    where
        H: FnMut(&str, usize) -> Result<()>,
    {
        Session {
            link: self,
            snapshot,
            after_commit,
        }
    }

    fn actions(&self) -> Result<Vec<(u16, core::Digest)>> {
        let layout = durable::read(&self.map, RECEIPT_LIMIT)?.ok_or("missing layout")?;
        if sha(&layout) != hex(&self.scope.layout) {
            return Err("enrollment layout identity changed".into());
        }
        let (_, actions) = layout_rosters(&layout)?;
        actions.split(',').map(parse_member).collect()
    }
}

struct Session<'a, H> {
    link: &'a Link,
    snapshot: &'a Snapshot,
    after_commit: H,
}

impl<H> Session<'_, H> {
    fn arguments(&self, plan: &Plan) -> Result<Vec<String>> {
        let head = hex(&plan.base.epoch.head);
        let journal = self.link.journal(&plan.base.epoch.head);
        Ok(vec![
            path_text(&self.link.forge)?.into(),
            path_text(&self.link.map)?.into(),
            head,
            plan.desired_csv(),
            path_text(&journal)?.into(),
            path_text(&self.link.roots[0])?.into(),
            path_text(&self.link.roots[1])?.into(),
        ])
    }
}

impl<H: FnMut(&str, usize) -> Result<()>> Provider for Session<'_, H> {
    type Session<'a>
        = &'a mut Self
    where
        Self: 'a;

    fn acquire(&mut self, scope: Scope) -> TickResult<Self::Session<'_>> {
        if scope != self.link.scope || scope != self.snapshot.scope {
            return Err(Error::Stale);
        }
        if self.snapshot.actions != self.link.actions().map_err(rolling)? {
            return Err(Error::Unsafe);
        }
        Ok(self)
    }
}

impl<H: FnMut(&str, usize) -> Result<()>> Guard for &mut Session<'_, H> {
    fn snapshot(&mut self) -> TickResult<Snapshot> {
        if self.snapshot.pods.len() > core::MAX {
            return Err(Error::Capacity);
        }
        Ok(self.snapshot.clone())
    }

    fn active(&mut self) -> TickResult<[core::Receipt; 2]> {
        let service = Service {
            deadline: Instant::now() + Duration::from_secs(25),
        };
        let (roots, rows) = ordered_statuses(
            &service,
            &self.link.forge,
            &self.link.map,
            self.link.roots.to_vec(),
        )
        .map_err(rolling)?;
        check_predecessor(&self.link.map, &roots, &rows, &rows[0].head).map_err(rolling)?;
        scoped_receipts(self.link.scope, &rows).map_err(rolling)
    }

    fn preflight(&mut self, plan: &Plan) -> TickResult<[core::Receipt; 2]> {
        let args = self.arguments(plan).map_err(rolling)?;
        converge::check_fresh_tail(&args, |rows| {
            let roots = scoped_receipts(plan.base.scope, rows)?;
            plan.check_base(&roots)
                .map_err(|_| "live predecessor differs from fresh enrollment intent")?;
            Ok(roots)
        })
        .map_err(rolling)
    }

    fn progress(&mut self, plan: &Plan) -> TickResult<Progress> {
        let args = self.arguments(plan).map_err(rolling)?;
        let scope = plan.base.scope;
        converge::observe_with(&args, |report, start, fleet, rows| {
            if start.count != plan.base.enrolled.len()
                || start.generation != plan.base.epoch.generation
                || start.head != hex(&plan.base.epoch.head)
                || fleet != hex(&scope.fleet)
                || !plan.target.starts_with(&plan.base.enrolled)
            {
                return Err("convergence predecessor differs from enrollment intent".into());
            }
            let roots = scoped_receipts(scope, rows)?;
            match (string(&report["phase"])?, string(&report["reason"])?) {
                ("pending", "no_journal") => Ok(Progress::AtBase),
                (
                    "recovery",
                    "append_incomplete"
                    | "checkpoint_missing"
                    | "verification_incomplete"
                    | "next_append_pending",
                ) => Ok(Progress::Resumable),
                ("active", "verified") => Ok(Progress::Finished {
                    journal_head: parse_digest(string(&report["head_sha256"])?)?,
                    roots,
                }),
                _ => Err("convergence status cannot promote or resume this enrollment".into()),
            }
        })
        .map_err(rolling)
    }

    fn converge(&mut self, plan: &Plan) -> TickResult<()> {
        let args = self.arguments(plan).map_err(rolling)?;
        converge::run(&args, &mut self.after_commit).map_err(rolling)?;
        Ok(())
    }
}

fn rolling(error: Box<dyn std::error::Error>) -> Error {
    Error::Rolling(error.to_string())
}

fn scoped_receipts(scope: Scope, rows: &[Receipt]) -> Result<[core::Receipt; 2]> {
    let [first, second] = rows else {
        return Err("expected two enrollment receipts".into());
    };
    let convert = |(row, expected): (&Receipt, core::Digest)| -> Result<core::Receipt> {
        let root = parse_digest(&row.root)?;
        let fleet = parse_digest(&row.fleet)?;
        let layout = parse_digest(string(&row.info["base_sha256"])?)?;
        if (root, fleet, layout) != (expected, scope.fleet, scope.layout) {
            return Err("receipt is outside the enrollment scope".into());
        }
        Ok(core::Receipt {
            root,
            fleet,
            layout,
            epoch: Epoch {
                head: parse_digest(&row.head)?,
                generation: row.generation,
            },
            phase: if row.active() {
                core::Phase::Active
            } else {
                core::Phase::Prepared
            },
            roster: row
                .roster
                .iter()
                .map(|entry| parse_member(entry))
                .collect::<Result<_>>()?,
        })
    };
    Ok([
        convert((first, scope.roots[0]))?,
        convert((second, scope.roots[1]))?,
    ])
}

pub(crate) fn parse_member(member: &str) -> Result<(u16, core::Digest)> {
    let (alias, pin) = member.split_once('=').ok_or("missing pinned alias")?;
    Ok((alias.parse()?, parse_digest(pin)?))
}

pub(crate) fn parse_digest(value: &str) -> Result<core::Digest> {
    if !digest(value) {
        return Err("invalid enrollment digest".into());
    }
    let mut bytes = [0; 32];
    for (i, byte) in bytes.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&value[2 * i..2 * i + 2], 16)?;
    }
    Ok(bytes)
}

fn hex(bytes: &core::Digest) -> String {
    use std::fmt::Write;
    let mut text = String::with_capacity(64);
    for byte in bytes {
        write!(&mut text, "{byte:02x}").expect("write to String");
    }
    text
}

#[test]
fn bridge_refuses_foreign_writer_and_layout_drift() -> super::super::Result<()> {
    use super::super::enrollment::Link;
    let scratch = core::tests::directory();
    let map = scratch.0.join("layout");
    let roots = ["a", "b"].map(|name| scratch.0.join(name));
    let state = scratch.0.join("controller");
    let other = scratch.0.join("other");
    for path in roots.iter().chain([&state, &other]) {
        fs::create_dir(path)?;
    }
    let layout = format!(
        "forge-disposable-layout-v1\ncas 19001={}\nactions 19201={},19202={}\n",
        hex(&[1; 32]),
        hex(&[201; 32]),
        hex(&[202; 32]),
    );
    fs::write(&map, &layout)?;
    let mut mapping = core::tests::mapping();
    mapping.scope.layout = parse_digest(&sha(layout.as_bytes()))?;
    let link = Link::new(
        path_text(&std::env::current_exe()?)?,
        &map,
        &roots,
        &state,
        mapping.scope,
    )?;
    let (mut foreign, mut snapshot) = core::tests::model_writer(&other, mapping.clone());
    snapshot.scope = mapping.scope;
    assert!(matches!(link.reopen(), Err(Error::Unknown)));
    assert!(matches!(
        link.tick(&mut foreign, &snapshot, |_, _| unreachable!()),
        Err(Error::Unsafe)
    ));

    let mut stale = snapshot.clone();
    stale.scope.deployment[0] ^= 1;
    let refusal = link.initialize(mapping.clone(), &stale).err();
    assert!(matches!(refusal, Some(Error::Stale)), "{refusal:?}");
    assert!(!state.join("state").exists());
    let (writer, _) = core::tests::model_writer(&state, mapping);
    drop(writer);
    let mut reopened = link.reopen().unwrap();
    let before = fs::read(state.join("state"))?;
    struct NoCustody;
    impl RotationCustody for NoCustody {
        fn verify_and_observe(
            &mut self,
            _: Scope,
            _: Epoch,
            _: Epoch,
            _: usize,
            _: (u16, core::Digest),
            _: (u16, core::Digest),
        ) -> TickResult<RotationIdentity> {
            panic!("missing rotation evidence must refuse before consulting custody")
        }
    }
    let op = scratch.0.join("missing-rotation");
    let mut custody = NoCustody;
    let mut session = link.rotation_session(&op, &mut custody);
    assert!(matches!(
        reopened.adopt_rotation(&mut session),
        Err(Error::Rolling(_))
    ));
    assert_eq!(fs::read(state.join("state"))?, before);

    fs::write(&map, b"changed layout")?;
    assert!(matches!(
        link.tick(&mut reopened, &snapshot, |_, _| unreachable!()),
        Err(Error::Rolling(message)) if message == "enrollment layout identity changed"
    ));
    assert_eq!(fs::read(state.join("state"))?, before);
    Ok(())
}
