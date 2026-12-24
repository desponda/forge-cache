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
const GROUP_COUNT: usize = 8;
const ANCHOR_OBJECTS: u8 = 64;
const ANCHOR_CHUNK_BYTES: usize = 64 * 1024;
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
struct Group {
    chunks: HashSet<Chunk>,
    bytes: usize,
    objects: usize,
}

#[derive(Default)]
struct Placement {
    groups: [Group; GROUP_COUNT],
    bytes: usize,
}

#[derive(Debug, PartialEq, Eq)]
struct GroupObservation {
    shard: usize,
    prior: usize,
    new: usize,
}

fn prior_bytes(index: &HashSet<Chunk>, chunks: &[Chunk]) -> usize {
    chunks
        .iter()
        .filter(|chunk| index.contains(chunk))
        .map(|chunk| chunk.1)
        .sum()
}

fn insert_chunks(index: &mut HashSet<Chunk>, chunks: &[Chunk]) -> usize {
    chunks
        .iter()
        .filter(|&&chunk| index.insert(chunk))
        .map(|chunk| chunk.1)
        .sum()
}

fn affinity_shard(chunks: &[Chunk]) -> usize {
    let anchor = chunks
        .iter()
        .map(|(digest, _)| digest)
        .min()
        .expect("a nonempty artifact has at least one chunk");
    // For eight groups, the low byte of a big-endian digest suffices.
    usize::from(anchor[31]) % GROUP_COUNT
}

impl Placement {
    fn record(&mut self, shard: usize, chunks: &[Chunk], exact: bool) -> GroupObservation {
        let group = &mut self.groups[shard];
        let prior = prior_bytes(&group.chunks, chunks);
        let new = insert_chunks(&mut group.chunks, chunks);
        group.bytes += new;
        group.objects += usize::from(!exact);
        self.bytes += new;
        GroupObservation { shard, prior, new }
    }

    fn print(&self, workload: &str, policy: &str) {
        let bytes = self.groups.each_ref().map(|group| group.bytes);
        let objects = self.groups.each_ref().map(|group| group.objects);
        let series_fanout = objects.iter().filter(|&&count| count != 0).count();
        let peak_bytes = bytes.iter().max().unwrap();
        let peak_objects = objects.iter().max().unwrap();
        println!(
            "placement {workload} policy={policy} groups={GROUP_COUNT} bytes={} group_bytes={bytes:?} group_objects={objects:?} peak_bytes={peak_bytes} peak_objects={peak_objects} object_fanout=1 series_fanout={series_fanout}",
            self.bytes
        );
    }
}

#[derive(Default)]
struct Ledger {
    raw: usize,
    whole: usize,
    global: usize,
    objects: HashSet<Hash>,
    shared_chunks: HashSet<Chunk>,
    whole_digest: Placement,
    affinity: Placement,
}

#[derive(Debug, PartialEq, Eq)]
struct Observation {
    exact: bool,
    global_prior: usize,
    global_new: usize,
    whole_digest: GroupObservation,
    affinity: GroupObservation,
}

impl Ledger {
    fn record(&mut self, artifact: &Artifact) -> Observation {
        let exact = !self.objects.insert(artifact.hash);
        self.raw += artifact.bytes;
        if !exact {
            self.whole += artifact.bytes;
        }
        let global_prior = prior_bytes(&self.shared_chunks, &artifact.chunks);
        let global_new = insert_chunks(&mut self.shared_chunks, &artifact.chunks);
        self.global += global_new;
        let whole_digest = self.whole_digest.record(
            usize::from(artifact.hash[0]) % GROUP_COUNT,
            &artifact.chunks,
            exact,
        );
        let affinity =
            self.affinity
                .record(affinity_shard(&artifact.chunks), &artifact.chunks, exact);
        assert!(global_prior <= artifact.bytes);
        for (placement, observation) in [
            (&self.whole_digest, &whole_digest),
            (&self.affinity, &affinity),
        ] {
            assert!(observation.prior <= global_prior && global_new <= observation.new);
            assert!(self.global <= placement.bytes && placement.bytes <= self.whole);
        }
        Observation {
            exact,
            global_prior,
            global_new,
            whole_digest,
            affinity,
        }
    }

    fn print(&self, debug: u8, kind: &str) {
        println!(
            "total debug={debug} kind={kind} logical={} whole_unique={} global={} grouped1={} grouped8={} placement_penalty={}",
            self.raw,
            self.whole,
            self.global,
            self.global,
            self.whole_digest.bytes,
            self.whole_digest.bytes - self.global
        );
        let workload = format!("debug={debug} kind={kind}");
        self.whole_digest.print(&workload, "whole_digest");
        self.affinity.print(&workload, "min_chunk_digest");
    }
}

fn shared_anchor() -> Ledger {
    let mut ledger = Ledger::default();
    for id in 0..ANCHOR_OBJECTS {
        // Controlled digest evidence isolates a shared minimum from the
        // whole-object distribution without depending on a compiler layout.
        ledger.record(&Artifact {
            hash: [id; 32],
            bytes: 2 * ANCHOR_CHUNK_BYTES,
            chunks: vec![
                ([1; 32], ANCHOR_CHUNK_BYTES),
                ([id + 64; 32], ANCHOR_CHUNK_BYTES),
            ],
        });
    }
    ledger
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
    println!("placement_model=rust-artifact-affinity-v1");
    let executable = format!("reuse_program{}", std::env::consts::EXE_SUFFIX);
    for debug in [0, 2] {
        let mut models = [Ledger::default(), Ledger::default()];
        let mut combined = Ledger::default();
        let mut previous = [None; 2];
        for step in STEPS {
            let dir = scratch.0.join(format!("debug{debug}-{}", step.name));
            write_inputs(&dir, step)?;
            compile(&dir, deadline, debug, &executable)?;
            let mut whole_groups = 0u8;
            let mut affinity_groups = 0u8;
            for (i, (kind, file)) in [("rlib", "libreuse_fixture.rlib"), ("exe", &executable)]
                .into_iter()
                .enumerate()
            {
                let artifact = inspect(&dir.join(file))?;
                let same = previous[i] == Some(artifact.hash);
                let observed = models[i].record(&artifact);
                let pooled = combined.record(&artifact);
                whole_groups |= 1 << observed.whole_digest.shard;
                affinity_groups |= 1 << observed.affinity.shard;
                println!(
                    "build debug={debug} step={} kind={kind} bytes={} sha256={:x} chunks={} group8={} same_previous={same} exact_prior={} global_prior={} grouped8_prior={} global_new={} grouped8_new={} pooled_global_new={} pooled_grouped8_new={}",
                    step.name,
                    artifact.bytes,
                    sha2::digest::Output::<Sha256>::from(artifact.hash),
                    artifact.chunks.len(),
                    observed.whole_digest.shard,
                    observed.exact,
                    observed.global_prior,
                    observed.whole_digest.prior,
                    observed.global_new,
                    observed.whole_digest.new,
                    pooled.global_new,
                    pooled.whole_digest.new
                );
                println!(
                    "affinity debug={debug} step={} kind={kind} group8={} prior={} new={} pooled_new={}",
                    step.name,
                    observed.affinity.shard,
                    observed.affinity.prior,
                    observed.affinity.new,
                    pooled.affinity.new
                );
                if same != step.same_as_previous[i] {
                    return Err(io::Error::other(format!(
                        "unexpected repeatability: debug={debug} step={} kind={kind} same_previous={same}",
                        step.name
                    )));
                }
                previous[i] = Some(artifact.hash);
            }
            println!(
                "build_fanout debug={debug} step={} whole_digest={} min_chunk_digest={}",
                step.name,
                whole_groups.count_ones(),
                affinity_groups.count_ones()
            );
            fs::remove_dir_all(dir)?;
        }
        models[0].print(debug, "rlib");
        models[1].print(debug, "exe");
        combined.print(debug, "combined");
    }
    let anchor = shared_anchor();
    println!(
        "shared_anchor objects={ANCHOR_OBJECTS} chunk_bytes={ANCHOR_CHUNK_BYTES} logical={} global={}",
        anchor.raw, anchor.global
    );
    anchor
        .whole_digest
        .print("case=shared_anchor", "whole_digest");
    anchor
        .affinity
        .print("case=shared_anchor", "min_chunk_digest");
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
                exact: false,
                global_prior: 0,
                global_new: 11,
                whole_digest: GroupObservation {
                    shard: 1,
                    prior: 0,
                    new: 11,
                },
                affinity: GroupObservation {
                    shard: 2,
                    prior: 0,
                    new: 11,
                },
            }
        );
        assert_eq!(
            ledger.record(&other_shard),
            Observation {
                exact: false,
                global_prior: 4,
                global_new: 0,
                whole_digest: GroupObservation {
                    shard: 2,
                    prior: 0,
                    new: 4,
                },
                affinity: GroupObservation {
                    shard: 2,
                    prior: 4,
                    new: 0,
                },
            }
        );
        assert_eq!(
            ledger.record(&same_shard),
            Observation {
                exact: false,
                global_prior: 7,
                global_new: 0,
                whole_digest: GroupObservation {
                    shard: 1,
                    prior: 7,
                    new: 0,
                },
                affinity: GroupObservation {
                    shard: 3,
                    prior: 0,
                    new: 7,
                },
            }
        );
        assert_eq!(
            ledger.record(&first),
            Observation {
                exact: true,
                global_prior: 15,
                global_new: 0,
                whole_digest: GroupObservation {
                    shard: 1,
                    prior: 15,
                    new: 0,
                },
                affinity: GroupObservation {
                    shard: 2,
                    prior: 15,
                    new: 0,
                },
            }
        );
        assert_eq!(
            (
                ledger.raw,
                ledger.whole,
                ledger.global,
                ledger.whole_digest.bytes,
                ledger.affinity.bytes
            ),
            (41, 26, 11, 15, 18)
        );
    }

    #[test]
    fn chooses_full_minimum_digest_before_taking_modulo() {
        let mut minimum = [0x21; 32];
        minimum[31] = 0x47;
        let mut other = minimum;
        other[12] += 1;
        other[31] = 0;
        assert_eq!(affinity_shard(&[(other, 9), (minimum, 3)]), 7);
        assert_eq!(affinity_shard(&[(minimum, 3), (other, 9)]), 7);
        assert_eq!(affinity_shard(&[(other, 9)]), 0);
    }

    #[test]
    fn shared_anchor_concentrates_every_object_and_byte() {
        let ledger = shared_anchor();
        assert_eq!(
            (ledger.raw, ledger.whole, ledger.global),
            (8_388_608, 8_388_608, 4_259_840)
        );
        assert_eq!(ledger.whole_digest.bytes, 4_718_592);
        assert_eq!(
            ledger
                .whole_digest
                .groups
                .each_ref()
                .map(|group| group.bytes),
            [589_824; 8]
        );
        assert_eq!(
            ledger
                .whole_digest
                .groups
                .each_ref()
                .map(|group| group.objects),
            [8; 8]
        );
        assert_eq!(ledger.affinity.bytes, ledger.global);
        assert_eq!(
            ledger
                .affinity
                .groups
                .each_ref()
                .map(|group| (group.bytes, group.objects)),
            [
                (0, 0),
                (4_259_840, 64),
                (0, 0),
                (0, 0),
                (0, 0),
                (0, 0),
                (0, 0),
                (0, 0)
            ]
        );
    }
}
