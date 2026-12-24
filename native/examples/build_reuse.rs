//! Compile a fixed Rust crate and model CDC v1 reuse across build generations.
use forge_storage::split;
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::ffi::OsString;
use std::fs::{self, DirBuilder, File};
use std::io::{self, ErrorKind, Read};
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

const ARTIFACT_LIMIT: usize = 16 * 1024 * 1024;
const COMPILER_LIMIT: Duration = Duration::from_secs(30);
const RUN_LIMIT: Duration = Duration::from_secs(120);
const LIB: &str = r#"pub fn evaluate(bank: usize, offset: usize) -> u8 {
    let data = match bank & 3 {
        0 => include_bytes!("bank0.bin"),
        1 => include_bytes!("bank1.bin"),
        2 => include_bytes!("bank2.bin"),
        _ => include_bytes!("bank3.bin"),
    };
    data[offset & 65535].wrapping_add(SALT)
}
"#;
const MAIN: &str = r#"fn main() {
    let input = std::hint::black_box(std::env::args_os().count());
    println!("{}", reuse_fixture::evaluate(input, input.rotate_left(11)) ^ MASK);
}
"#;

#[derive(Clone, Copy)]
struct Step {
    name: &'static str,
    salt: u8,
    data_edit: bool,
    mask: u8,
    same_as_previous: [bool; 2],
}

const STEPS: [Step; 5] = [
    Step {
        name: "base",
        salt: 5,
        data_edit: false,
        mask: 3,
        same_as_previous: [false; 2],
    },
    Step {
        name: "repeat",
        salt: 5,
        data_edit: false,
        mask: 3,
        same_as_previous: [true; 2],
    },
    Step {
        name: "code-edit",
        salt: 7,
        data_edit: false,
        mask: 3,
        same_as_previous: [false; 2],
    },
    Step {
        name: "data-edit",
        salt: 7,
        data_edit: true,
        mask: 3,
        same_as_previous: [false; 2],
    },
    Step {
        name: "caller-edit",
        salt: 7,
        data_edit: true,
        mask: 6,
        same_as_previous: [true, false],
    },
];

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> io::Result<Self> {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let parent = std::env::temp_dir().canonicalize()?;
        for _ in 0..64 {
            let id = NEXT.fetch_add(1, Ordering::Relaxed);
            let root = parent.join(format!("forge-build-reuse-{}-{id}", std::process::id()));
            let mut builder = DirBuilder::new();
            #[cfg(unix)]
            {
                use std::os::unix::fs::DirBuilderExt;
                builder.mode(0o700);
            }
            match builder.create(&root) {
                Ok(()) => return Ok(Self(root)),
                Err(e) if e.kind() == ErrorKind::AlreadyExists => {}
                Err(e) => return Err(e),
            }
        }
        Err(io::Error::other(
            "could not reserve a private scratch directory",
        ))
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if let Err(error) = fs::remove_dir_all(&self.0) {
            eprintln!("could not clean {}: {error}", self.0.display());
        }
    }
}

fn write_inputs(dir: &Path, step: Step) -> io::Result<()> {
    fs::create_dir(dir)?;
    fs::write(
        dir.join("lib.rs"),
        format!("const SALT: u8 = {};\n{LIB}", step.salt),
    )?;
    fs::write(
        dir.join("main.rs"),
        format!("const MASK: u8 = {};\n{MAIN}", step.mask),
    )?;
    for bank in 0..4 {
        let mut state = 42 + bank as u32;
        let mut data: Vec<_> = (0..65_536)
            .map(|_| {
                state ^= state << 13;
                state ^= state >> 17;
                state ^= state << 5;
                (state >> 24) as u8
            })
            .collect();
        if step.data_edit && bank == 2 {
            data[8192] ^= 1;
        }
        fs::write(dir.join(format!("bank{bank}.bin")), data)?;
    }
    fs::create_dir(dir.join("tmp"))
}

fn compiler(
    dir: &Path,
    deadline: Instant,
    args: &[OsString],
    capture: bool,
) -> io::Result<Vec<u8>> {
    let remaining = deadline
        .saturating_duration_since(Instant::now())
        .min(COMPILER_LIMIT);
    let ms = remaining.as_millis();
    if ms == 0 {
        return Err(io::Error::new(
            ErrorKind::TimedOut,
            "build reuse deadline expired",
        ));
    }
    // The system timeout runs rustc and its linker in a process group.
    // SIGKILL makes the deadline independent of compiler signal handling.
    let mut command = Command::new("timeout");
    command
        .args([
            "--signal=KILL",
            &format!("{}.{:03}s", ms / 1000, ms % 1000),
            "rustc",
        ])
        .args(args)
        .current_dir(dir)
        .env("LC_ALL", "C")
        .env("TZ", "UTC")
        .env("SOURCE_DATE_EPOCH", "1")
        .env("TMPDIR", dir.join("tmp"))
        .env_remove("RUSTC_BOOTSTRAP")
        .stdin(Stdio::null())
        .stdout(if capture {
            Stdio::piped()
        } else {
            Stdio::null()
        });
    let mut child = command.spawn()?;
    let mut output = Vec::new();
    let read = if let Some(stdout) = child.stdout.take() {
        stdout.take(8193).read_to_end(&mut output).map(|_| ())
    } else {
        Ok(())
    };
    let status = child.wait()?;
    read?;
    if !status.success() {
        return Err(io::Error::other(format!(
            "bounded rustc {args:?} failed: {status}"
        )));
    }
    if output.len() > 8192 {
        return Err(io::Error::other("rustc version output exceeds 8 KiB"));
    }
    Ok(output)
}

fn compile(dir: &Path, deadline: Instant, debug: u8, executable: &str) -> io::Result<()> {
    let mut remap = OsString::from("--remap-path-prefix=");
    remap.push(dir);
    remap.push("=/forge-build-reuse");
    let mut common = [
        "--edition=2024",
        "-C",
        "opt-level=2",
        "-C",
        "codegen-units=1",
        "-C",
        "split-debuginfo=off",
    ]
    .map(OsString::from)
    .to_vec();
    common.extend([
        OsString::from("-C"),
        OsString::from(format!("debuginfo={debug}")),
        remap,
    ]);
    for kind in ["rlib", "bin"] {
        let mut args = common.clone();
        if kind == "rlib" {
            args.extend(
                [
                    "--crate-name",
                    "reuse_fixture",
                    "--crate-type",
                    "rlib",
                    "lib.rs",
                    "-o",
                    "libreuse_fixture.rlib",
                ]
                .map(OsString::from),
            );
        } else {
            args.extend(
                [
                    "--crate-name",
                    "reuse_program",
                    "--crate-type",
                    "bin",
                    "main.rs",
                    "--extern",
                    "reuse_fixture=libreuse_fixture.rlib",
                    "-o",
                    executable,
                ]
                .map(OsString::from),
            );
            if cfg!(target_os = "macos") {
                // rustc remaps the source paths. The Mach-O linker separately
                // records paths to the object files in its debug map.
                let mut prefix = OsString::from("link-arg=");
                prefix.push(dir);
                prefix.push("/");
                args.extend(
                    [
                        "-C",
                        "link-arg=-Xlinker",
                        "-C",
                        "link-arg=-oso_prefix",
                        "-C",
                        "link-arg=-Xlinker",
                        "-C",
                    ]
                    .map(OsString::from),
                );
                args.push(prefix);
            }
        }
        compiler(dir, deadline, &args, false)?;
    }
    Ok(())
}

type Hash = [u8; 32];
type Chunk = (Hash, usize);

struct Artifact {
    hash: Hash,
    bytes: usize,
    chunks: Vec<Chunk>,
}

fn inspect(path: &Path) -> io::Result<Artifact> {
    let metadata = fs::symlink_metadata(path)?;
    if !metadata.is_file() || metadata.len() == 0 || metadata.len() > ARTIFACT_LIMIT as u64 {
        return Err(io::Error::other(format!(
            "invalid artifact size or type at {}",
            path.display()
        )));
    }
    let mut data = Vec::new();
    File::open(path)?
        .take(ARTIFACT_LIMIT as u64 + 1)
        .read_to_end(&mut data)?;
    if data.len() as u64 != metadata.len() {
        return Err(io::Error::other("artifact size changed while reading"));
    }
    let chunks: Vec<_> = split(&data)
        .map(|chunk| (Sha256::digest(chunk).into(), chunk.len()))
        .collect();
    assert_eq!(
        data.len(),
        chunks.iter().map(|chunk| chunk.1).sum::<usize>()
    );
    Ok(Artifact {
        hash: Sha256::digest(&data).into(),
        bytes: data.len(),
        chunks,
    })
}

#[derive(Default)]
struct Ledger {
    raw: usize,
    whole: usize,
    global: usize,
    grouped: usize,
    objects: HashSet<Hash>,
    shared_chunks: HashSet<Chunk>,
    shard_chunks: [HashSet<Chunk>; 8],
}

#[derive(Debug, PartialEq, Eq)]
struct Observation {
    shard: usize,
    exact: bool,
    global_prior: usize,
    group_prior: usize,
    global_new: usize,
    group_new: usize,
}

impl Ledger {
    fn record(&mut self, artifact: &Artifact) -> Observation {
        let shard = usize::from(artifact.hash[0]) % self.shard_chunks.len();
        let local = &mut self.shard_chunks[shard];
        let exact = !self.objects.insert(artifact.hash);
        self.raw += artifact.bytes;
        if !exact {
            self.whole += artifact.bytes;
        }
        let prior = |index: &HashSet<Chunk>| {
            artifact
                .chunks
                .iter()
                .filter(|chunk| index.contains(chunk))
                .map(|chunk| chunk.1)
                .sum()
        };
        let global_prior = prior(&self.shared_chunks);
        let group_prior = prior(local);
        let mut global_new = 0;
        let mut group_new = 0;
        for &chunk in &artifact.chunks {
            if self.shared_chunks.insert(chunk) {
                global_new += chunk.1;
            }
            if local.insert(chunk) {
                group_new += chunk.1;
            }
        }
        self.global += global_new;
        self.grouped += group_new;
        assert!(group_prior <= global_prior && global_prior <= artifact.bytes);
        assert!(
            global_new <= group_new && self.global <= self.grouped && self.grouped <= self.whole
        );
        Observation {
            shard,
            exact,
            global_prior,
            group_prior,
            global_new,
            group_new,
        }
    }

    fn print(&self, debug: u8, kind: &str) {
        println!(
            "total debug={debug} kind={kind} logical={} whole_unique={} global={} grouped1={} grouped8={} placement_penalty={}",
            self.raw,
            self.whole,
            self.global,
            self.global,
            self.grouped,
            self.grouped - self.global
        );
    }
}

fn run() -> io::Result<()> {
    if !cfg!(unix) {
        return Err(io::Error::new(
            ErrorKind::Unsupported,
            "requires a Unix host and timeout",
        ));
    }
    let scratch = Scratch::new()?;
    let deadline = Instant::now() + RUN_LIMIT;
    let version = compiler(&scratch.0, deadline, &["-vV".into()], true)?;
    println!(
        "workload=rust-artifact-reuse-v1 target_os={} arch={} step_limit_s={} run_limit_s={}",
        std::env::consts::OS,
        std::env::consts::ARCH,
        COMPILER_LIMIT.as_secs(),
        RUN_LIMIT.as_secs()
    );
    print!("{}", String::from_utf8(version).map_err(io::Error::other)?);
    let executable = format!("reuse_program{}", std::env::consts::EXE_SUFFIX);
    for debug in [0, 2] {
        let mut models = [Ledger::default(), Ledger::default()];
        let mut combined = Ledger::default();
        let mut previous = [None; 2];
        for step in STEPS {
            let dir = scratch.0.join(format!("debug{debug}-{}", step.name));
            write_inputs(&dir, step)?;
            compile(&dir, deadline, debug, &executable)?;
            for (i, (kind, file)) in [("rlib", "libreuse_fixture.rlib"), ("exe", &executable)]
                .into_iter()
                .enumerate()
            {
                let artifact = inspect(&dir.join(file))?;
                let same = previous[i] == Some(artifact.hash);
                let observed = models[i].record(&artifact);
                let pooled = combined.record(&artifact);
                println!(
                    "build debug={debug} step={} kind={kind} bytes={} sha256={:x} chunks={} group8={} same_previous={same} exact_prior={} global_prior={} grouped8_prior={} global_new={} grouped8_new={} pooled_global_new={} pooled_grouped8_new={}",
                    step.name,
                    artifact.bytes,
                    sha2::digest::Output::<Sha256>::from(artifact.hash),
                    artifact.chunks.len(),
                    observed.shard,
                    observed.exact,
                    observed.global_prior,
                    observed.group_prior,
                    observed.global_new,
                    observed.group_new,
                    pooled.global_new,
                    pooled.group_new
                );
                if same != step.same_as_previous[i] {
                    return Err(io::Error::other(format!(
                        "unexpected repeatability: debug={debug} step={} kind={kind} same_previous={same}",
                        step.name
                    )));
                }
                previous[i] = Some(artifact.hash);
            }
            fs::remove_dir_all(dir)?;
        }
        models[0].print(debug, "rlib");
        models[1].print(debug, "exe");
        combined.print(debug, "combined");
    }
    Ok(())
}

fn main() -> ExitCode {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args == ["--help"] {
        println!(
            "Usage: build_reuse\nCompile the fixed Rust fixture with rustc and a system timeout on PATH."
        );
        return ExitCode::SUCCESS;
    }
    if !args.is_empty() {
        eprintln!("build_reuse accepts no input or compiler options");
        return ExitCode::FAILURE;
    }
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("build_reuse: {error}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn generated_steps_change_only_the_intended_file() {
        let scratch = Scratch::new().unwrap();
        for step in STEPS {
            write_inputs(&scratch.0.join(step.name), step).unwrap();
        }
        let changed = |a: &str, b: &str| {
            [
                "lib.rs",
                "main.rs",
                "bank0.bin",
                "bank1.bin",
                "bank2.bin",
                "bank3.bin",
            ]
            .into_iter()
            .filter(|file| {
                fs::read(scratch.0.join(a).join(file)).unwrap()
                    != fs::read(scratch.0.join(b).join(file)).unwrap()
            })
            .collect::<Vec<_>>()
        };
        assert!(changed("base", "repeat").is_empty());
        assert_eq!(changed("repeat", "code-edit"), ["lib.rs"]);
        assert_eq!(changed("code-edit", "data-edit"), ["bank2.bin"]);
        assert_eq!(changed("data-edit", "caller-edit"), ["main.rs"]);
        let a = fs::read(scratch.0.join("code-edit/bank2.bin")).unwrap();
        let b = fs::read(scratch.0.join("data-edit/bank2.bin")).unwrap();
        assert_eq!(
            a.iter()
                .zip(&b)
                .enumerate()
                .filter(|(_, (a, b))| a != b)
                .map(|(i, _)| i)
                .collect::<Vec<_>>(),
            [8192]
        );
    }

    #[test]
    fn counts_only_prior_chunks_and_charges_repeated_chunks_once() {
        let a = ([10; 32], 4);
        let b = ([11; 32], 7);
        let make = |id, chunks: Vec<Chunk>| Artifact {
            hash: [id; 32],
            bytes: chunks.iter().map(|chunk| chunk.1).sum(),
            chunks,
        };
        let first = make(1, vec![a, a, b]);
        let other_shard = make(2, vec![a]);
        let same_shard = make(9, vec![b]);
        let mut ledger = Ledger::default();
        assert_eq!(
            ledger.record(&first),
            Observation {
                shard: 1,
                exact: false,
                global_prior: 0,
                group_prior: 0,
                global_new: 11,
                group_new: 11,
            }
        );
        assert_eq!(
            ledger.record(&other_shard),
            Observation {
                shard: 2,
                exact: false,
                global_prior: 4,
                group_prior: 0,
                global_new: 0,
                group_new: 4,
            }
        );
        assert_eq!(
            ledger.record(&same_shard),
            Observation {
                shard: 1,
                exact: false,
                global_prior: 7,
                group_prior: 7,
                global_new: 0,
                group_new: 0,
            }
        );
        assert_eq!(
            ledger.record(&first),
            Observation {
                shard: 1,
                exact: true,
                global_prior: 15,
                group_prior: 15,
                global_new: 0,
                group_new: 0,
            }
        );
        assert_eq!(
            (ledger.raw, ledger.whole, ledger.global, ledger.grouped),
            (41, 26, 11, 15)
        );
    }
}
