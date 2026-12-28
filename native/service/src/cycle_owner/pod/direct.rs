//! A local operator grant for one exact disposable owner incarnation.
use super::*;
use forge_service::store::LargeCycle;
use std::os::unix::fs::PermissionsExt;

const RECORD: &str = "first-use.v1";
const STAGE: &str = ".first-use.v1";
const CAP: u64 = 512;

enum State {
    Authorized,
    Spent,
    Committed([u8; 32]),
}

struct Directory<'a> {
    path: &'a Path,
    file: File,
    id: Metadata,
}

impl<'a> Directory<'a> {
    fn open(path: &'a Path) -> Startup<Self> {
        let (file, id) = private_directory(path)?;
        if id.permissions().mode() & 0o7777 != 0o700 || path.canonicalize()?.as_path() != path {
            return Err("expected canonical service-owned 0700 directory".into());
        }
        Ok(Self { path, file, id })
    }

    fn check(&self) -> io::Result<()> {
        check_directory(self.path, &self.id)
    }

    fn entries(&self) -> io::Result<fs::ReadDir> {
        fs::read_dir(pinned_directory(&self.file))
    }
}

struct Custody<'a> {
    control: Directory<'a>,
    media: Directory<'a>,
    prefix: String,
}

impl<'a> Custody<'a> {
    fn lock(
        control: &'a Path,
        media: &'a Path,
        uid: &str,
        [bytes, objects, parts]: [u64; 3],
    ) -> Startup<Self> {
        check_uid(uid)?;
        if control.starts_with(media) || media.starts_with(control) {
            return Err("expected separate control and owner directories".into());
        }
        let control = Directory::open(control)?;
        let media = Directory::open(media)?;
        let prefix = format!(
            "forge-local-cycle-first-use-v1\n{uid}\n{bytes} {objects} {parts}\n{} {} {} {}\n",
            control.id.dev(),
            control.id.ino(),
            media.id.dev(),
            media.id.ino()
        );
        Ok(Self {
            control,
            media,
            prefix,
        })
    }

    fn check(&self) -> io::Result<()> {
        self.control.check()?;
        self.media.check()
    }

    fn read(&self) -> Startup<State> {
        self.check()?;
        for entry in self.control.entries()? {
            if entry?.file_name() != RECORD {
                return Err("incomplete or unexpected first-use control record".into());
            }
        }
        let file = pin_file(&self.control.file, RECORD, self.control.id.uid())?;
        let meta = file.metadata()?;
        if meta.dev() != self.control.id.dev() || meta.permissions().mode() & 0o7777 != 0o600 {
            return Err("invalid first-use control record identity".into());
        }
        let mut text = String::new();
        (&file).take(CAP + 1).read_to_string(&mut text)?;
        if text.len() as u64 > CAP {
            return Err("oversized first-use control record".into());
        }
        let state = match text.strip_prefix(&self.prefix) {
            Some("authorized\n") => State::Authorized,
            Some("spent\n") => State::Spent,
            Some(s) => {
                let hex = s
                    .strip_prefix("committed ")
                    .and_then(|s| s.strip_suffix('\n'))
                    .ok_or("invalid first-use phase")?;
                let pin = crate::parse_hash(hex)?;
                if pin == [0; 32] {
                    return Err("invalid committed owner pin".into());
                }
                State::Committed(pin)
            }
            None => return Err("first-use identity or quotas changed".into()),
        };
        // Complete publication may have survived a lost directory sync reply.
        file.sync_all()?;
        self.control.file.sync_all()?;
        Ok(state)
    }

    fn publish(&self, state: State) -> Startup<()> {
        self.check()?;
        let (suffix, flags) = match state {
            State::Authorized => ("authorized\n".into(), RenameFlags::NOREPLACE),
            State::Spent => ("spent\n".into(), RenameFlags::empty()),
            State::Committed(pin) => (
                format!("committed {:x}\n", Output::<Sha256>::from(pin)),
                RenameFlags::empty(),
            ),
        };
        let root = &self.control.file;
        let mut stage = File::from(openat(
            root,
            STAGE,
            OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::NOFOLLOW | OFlags::CLOEXEC,
            Mode::from_raw_mode(0o600),
        )?);
        stage.write_all(self.prefix.as_bytes())?;
        stage.write_all(suffix.as_bytes())?;
        stage.sync_all()?;
        self.check()?;
        renameat_with(root, STAGE, root, RECORD, flags)?;
        root.sync_all()?;
        Ok(())
    }

    fn authorize(&self) -> Startup<()> {
        if self.control.entries()?.next().transpose()?.is_some()
            || self.media.entries()?.next().transpose()?.is_some()
        {
            return Err("first-use authorization requires empty control and owner roots".into());
        }
        self.publish(State::Authorized)
    }

    fn prepare(&self, uid: &str, limits: [u64; 3]) -> Startup<[u8; 32]> {
        let pin = match self.read()? {
            State::Authorized => {
                if self.media.entries()?.next().transpose()?.is_some() {
                    return Err("first-use owner media must be empty".into());
                }
                self.publish(State::Spent)?;
                let pin = init_held(
                    self.media.path,
                    uid,
                    limits,
                    &self.media.file,
                    &self.media.id,
                )?;
                let _verified = verify_bound(
                    self.media.path,
                    uid,
                    pin,
                    limits,
                    &self.media.file,
                    &self.media.id,
                )?;
                self.publish(State::Committed(pin))?;
                pin
            }
            State::Spent => {
                return Err("spent first-use authorization requires reconciliation".into());
            }
            State::Committed(pin) => {
                verify_bound(
                    self.media.path,
                    uid,
                    pin,
                    limits,
                    &self.media.file,
                    &self.media.id,
                )?;
                pin
            }
        };
        Ok(pin)
    }
}

pub(crate) async fn run(args: &[String]) -> Startup<()> {
    let Some(verb) = args.first().map(String::as_str) else {
        return Err("missing direct cycle operation".into());
    };
    let consume =
        verb == "pod-cycle-direct-owner" && args.len() == 6 && args[5] == "--consume-authorized";
    let settings = match verb {
        "pod-cycle-direct-authorize" | "pod-cycle-direct-init" if args.len() == 4 => false,
        "pod-cycle-direct-owner"
            if (args.len() == 5 || consume) && std::env::var_os(PIN_ENV).is_none() =>
        {
            true
        }
        _ => return Err("invalid direct cycle arguments or environment pin".into()),
    };
    let limits = validate_settings(settings)?;
    // Refuse bad serving settings and store quotas before the grant can be
    // spent. Port binding itself remains after a durable commitment.
    let consumed_port = if consume {
        let port: u16 = args[4].parse()?;
        LargeCycle::validate_quotas(limits)?;
        crate::limit("FORGE_MIN_FREE_BYTES", 0)?;
        crate::local_verification()?;
        Some(port)
    } else {
        None
    };
    let uid = &args[3];
    let custody = Custody::lock(Path::new(&args[1]), Path::new(&args[2]), uid, limits)?;
    match verb {
        "pod-cycle-direct-authorize" => custody.authorize(),
        "pod-cycle-direct-init" => print_pin(custody.prepare(uid, limits)?),
        "pod-cycle-direct-owner" => {
            let (pin, port) = if let Some(port) = consumed_port {
                (custody.prepare(uid, limits)?, port)
            } else {
                let pin = match custody.read()? {
                    State::Committed(pin) => pin,
                    State::Spent => {
                        return Err("spent first-use authorization requires reconciliation".into());
                    }
                    State::Authorized => {
                        return Err("first-use owner has not been explicitly initialized".into());
                    }
                };
                (pin, args[4].parse()?)
            };
            serve_held(
                custody.media.path,
                uid,
                pin,
                port,
                limits,
                &custody.media.file,
                &custody.media.id,
            )
            .await
        }
        _ => unreachable!(),
    }
}
