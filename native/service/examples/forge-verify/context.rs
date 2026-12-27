use crate::{Options, process::run};
use serde_json::Value;
use std::{
    collections::BTreeSet,
    fs::{self, DirBuilder, File, FileTimes},
    io::{self, Read},
    path::{Path, PathBuf},
    process::Command,
    sync::atomic::{AtomicU64, Ordering},
    time::Duration,
};

const IGNORE_FILE: &str = "deploy/Dockerfile.dockerignore";
const DOCKERFILE: &str = "deploy/Dockerfile";
const MANIFEST: &str = "native/service/Cargo.toml";
const CONTROL_FILE_LIMIT: u64 = 64 * 1024;
const COPY_LIMIT: u64 = 256 * 1024 * 1024;
const REQUIRED_PREFIXES: [&str; 4] = [
    "native/src/segment/",
    "native/service/src/",
    "native/service/protocol/",
    "proto/",
];
const REQUIRED_FILES: [&str; 18] = [
    "native/Cargo.toml",
    "native/src/lib.rs",
    "native/src/segment.rs",
    "native/src/segment/stream.rs",
    MANIFEST,
    "native/service/Cargo.lock",
    "native/service/build.rs",
    "native/service/src/lib.rs",
    "native/service/src/main.rs",
    "native/service/protocol/action_records.proto",
    "native/service/protocol/migration.proto",
    "native/service/ui/index.html",
    "native/service/ui/app.js",
    "native/service/ui/app.css",
    "native/service/src/economics/report.css",
    "native/service/src/frontend/cluster/dashboard/dashboard.css",
    "proto/build/bazel/remote/execution/v2/remote_execution.proto",
    "proto/google/bytestream/bytestream.proto",
];
const CONTEXT_COPIES: [(&str, &str); 2] = [("native/", "native/"), ("proto/", "proto/")];
const STAGE_COPY: [&str; 3] = [
    "--from=build",
    "/forge-service",
    "/usr/local/bin/forge-service",
];

enum Report {
    Static,
    Rejected(String),
    Compiled { copied: usize, target: String },
}

pub fn verify(options: Options) -> Result<bool, String> {
    let isolated = Scratch::new().map_err(|error| format!("create scratch checkout: {error}"))?;
    let report = check(&options, &isolated.0);
    match isolated.finish(report)? {
        Report::Compiled { copied, target } => {
            println!(
                "offline build-context check passed: {copied} tracked COPY inputs; Rust target={target}"
            );
            println!(
                "Cargo metadata and cargo check --offline --locked passed in an isolated temporary tree"
            );
        }
        Report::Static => {
            println!("service Docker build context includes all tracked production inputs");
        }
        Report::Rejected(problems) => {
            println!("{problems}");
            return Ok(false);
        }
    }
    Ok(true)
}

fn check(options: &Options, isolated: &Path) -> Result<Report, String> {
    let root = fs::canonicalize(&options.root)
        .map_err(|error| format!("open checkout {}: {error}", options.root.display()))?;
    let tracked_bytes = run(
        Command::new("git")
            .args(["ls-files", "-z"])
            .current_dir(&root)
            .env("TMPDIR", isolated),
        Duration::from_secs(30),
    )?;
    let tracked = std::str::from_utf8(&tracked_bytes)
        .map_err(|error| format!("Git returned a non-UTF-8 tracked path: {error}"))?;
    let tracked: BTreeSet<_> = tracked.split_terminator('\0').collect();
    let ignore = root.join(
        options
            .ignore
            .as_deref()
            .unwrap_or_else(|| Path::new(IGNORE_FILE)),
    );
    let rules = parse_rules(&read_control_file(&ignore)?)?;
    if let Err(problems) = check_required(&tracked, &rules) {
        return if options.check_only {
            Ok(Report::Rejected(problems))
        } else {
            Err(problems)
        };
    }
    if options.check_only {
        return Ok(Report::Static);
    }

    check_copy_layout(&read_control_file(&root.join(DOCKERFILE))?)?;
    let copied = reconstruct(&root, isolated, &tracked, &rules)?;
    let target = compile(isolated, options)?;
    Ok(Report::Compiled { copied, target })
}

fn control_lines(text: &str) -> impl Iterator<Item = &str> {
    // Match the line boundaries used by the Python baseline's splitlines().
    text.split([
        '\n', '\r', '\x0b', '\x0c', '\x1c', '\x1d', '\x1e', '\u{85}', '\u{2028}', '\u{2029}',
    ])
    .map(str::trim)
}

fn read_control_file(path: &Path) -> Result<String, String> {
    let read = || -> io::Result<String> {
        let mut text = String::new();
        File::open(path)?
            .take(CONTROL_FILE_LIMIT + 1)
            .read_to_string(&mut text)?;
        if text.len() as u64 > CONTROL_FILE_LIMIT {
            return Err(io::Error::other("exceeds the 64 KiB control file limit"));
        }
        Ok(text)
    };
    read().map_err(|error| format!("read {}: {error}", path.display()))
}

#[derive(Clone, Copy)]
enum Atom {
    Literal(char),
    Any,
    Star,
    GlobStar,
    GlobDirectories,
}

struct Rule {
    include: bool,
    atoms: Vec<Atom>,
}

fn parse_rules(text: &str) -> Result<Vec<Rule>, String> {
    let mut rules = Vec::new();
    for line in control_lines(text) {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let include = line.starts_with('!');
        let pattern = line.strip_prefix('!').unwrap_or(line).trim_matches('/');
        if pattern.is_empty() {
            return Err("empty Docker ignore pattern".into());
        }
        let mut chars = pattern.chars().peekable();
        let mut atoms = Vec::new();
        while let Some(ch) = chars.next() {
            atoms.push(match ch {
                '*' if chars.next_if_eq(&'*').is_some() => {
                    if chars.next_if_eq(&'/').is_some() {
                        Atom::GlobDirectories
                    } else {
                        Atom::GlobStar
                    }
                }
                '*' => Atom::Star,
                '?' => Atom::Any,
                '[' | ']' | '{' | '}' | '\\' => {
                    return Err(format!("unsupported Docker ignore syntax in {pattern:?}"));
                }
                ch => Atom::Literal(ch),
            });
        }
        rules.push(Rule { include, atoms });
    }
    Ok(rules)
}

fn matches(atoms: &[Atom], path: &str) -> bool {
    let chars: Vec<_> = path.chars().collect();
    let mut reaches = vec![false; chars.len() + 1];
    reaches[0] = true;
    // Each entry records whether the atoms processed so far match that prefix.
    // A wildcard can extend its own previous prefix without backtracking.
    for atom in atoms {
        match atom {
            Atom::Star | Atom::GlobStar => {
                for (index, &ch) in chars.iter().enumerate() {
                    let accepts = match atom {
                        Atom::Star => ch != '/',
                        _ => ch != '\n',
                    };
                    reaches[index + 1] |= accepts && reaches[index];
                }
            }
            Atom::GlobDirectories => {
                // '**/' can leave a prefix unchanged or consume through a slash.
                let mut started = false;
                for (index, &ch) in chars.iter().enumerate() {
                    started |= reaches[index];
                    if ch == '/' {
                        reaches[index + 1] |= started;
                    } else if ch == '\n' {
                        started = false;
                    }
                }
            }
            Atom::Any | Atom::Literal(_) => {
                for (index, &ch) in chars.iter().enumerate().rev() {
                    let accepts = match atom {
                        Atom::Literal(literal) => ch == *literal,
                        _ => ch != '/',
                    };
                    reaches[index + 1] = accepts && reaches[index];
                }
                reaches[0] = false;
            }
        }
    }
    reaches[chars.len()]
}

fn included(path: &str, rules: &[Rule]) -> bool {
    // The last matching rule wins, including matches on ancestor directories.
    rules
        .iter()
        .rev()
        .find(|rule| {
            matches(&rule.atoms, path)
                || path
                    .match_indices('/')
                    .any(|(index, _)| matches(&rule.atoms, &path[..index]))
        })
        .is_none_or(|rule| rule.include)
}

fn check_required(tracked: &BTreeSet<&str>, rules: &[Rule]) -> Result<(), String> {
    let mut missing: Vec<_> = REQUIRED_FILES
        .into_iter()
        .filter(|path| !tracked.contains(path))
        .collect();
    missing.sort_unstable();
    let excluded: Vec<_> = tracked
        .iter()
        .copied()
        .filter(|path| {
            (REQUIRED_FILES.contains(path)
                || REQUIRED_PREFIXES
                    .iter()
                    .any(|prefix| path.starts_with(prefix)))
                && !included(path, rules)
        })
        .collect();
    let mut problems = Vec::new();
    if !missing.is_empty() {
        problems.push(format!(
            "missing required tracked build inputs:\n  {}",
            missing.join("\n  ")
        ));
    }
    if !excluded.is_empty() {
        problems.push(format!(
            "excluded required Docker build inputs:\n  {}",
            excluded.join("\n  ")
        ));
    }
    if problems.is_empty() {
        Ok(())
    } else {
        Err(problems.join("\n"))
    }
}

fn docker_words(line: &str) -> Result<Vec<String>, String> {
    let mut words = Vec::new();
    let mut word = String::new();
    let mut chars = line.chars().peekable();
    let mut quote = None;
    let mut started = false;
    while let Some(ch) = chars.next() {
        match (quote, ch) {
            (None, '#') => break,
            (None, ' ' | '\t' | '\r' | '\n') => {
                if started {
                    words.push(std::mem::take(&mut word));
                }
                started = false;
                continue;
            }
            (Some(open), close) if open == close => quote = None,
            (None, '\'' | '"') => quote = Some(ch),
            (None, '\\') => {
                word.push(
                    chars
                        .next()
                        .ok_or_else(|| format!("invalid Dockerfile instruction: {line}"))?,
                );
            }
            (Some('"'), '\\') if matches!(chars.peek(), Some('"' | '\\')) => {
                word.push(chars.next().expect("peeked escape"));
            }
            _ => word.push(ch),
        }
        started = true;
    }
    if quote.is_some() {
        return Err(format!("invalid Dockerfile instruction: {line}"));
    }
    if started {
        words.push(word);
    }
    Ok(words)
}

fn check_copy_layout(text: &str) -> Result<(), String> {
    let mut context = Vec::new();
    let mut stage_copies = Vec::new();
    let mut stage = 0;
    let mut build_run = false;
    let mut pending = String::new();
    for line in control_lines(text) {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some(prefix) = line.strip_suffix('\\') {
            pending.push_str(prefix);
            pending.push(' ');
            continue;
        }
        pending.push_str(line);
        let words = docker_words(&pending)?;
        let mut words = words.into_iter();
        if let Some(instruction) = words.next() {
            if instruction.eq_ignore_ascii_case("from") {
                stage += 1;
                if stage == 1 {
                    let args: Vec<_> = words.collect();
                    if args.len() < 3
                        || !args[args.len() - 2].eq_ignore_ascii_case("as")
                        || !args[args.len() - 1].eq_ignore_ascii_case("build")
                    {
                        return Err("the first Dockerfile stage must be named build".into());
                    }
                }
                pending.clear();
                continue;
            }
            if instruction.eq_ignore_ascii_case("add") {
                return Err(
                    "ADD is unsupported; build inputs must use the reviewed COPY layout".into(),
                );
            }
            if stage == 1 && instruction.eq_ignore_ascii_case("run") {
                if context.len() != CONTEXT_COPIES.len() {
                    return Err(
                        "both context COPY inputs must precede RUN in the build stage".into(),
                    );
                }
                build_run = true;
            }
            if instruction.eq_ignore_ascii_case("copy") {
                let args: Vec<_> = words.collect();
                match args.len() {
                    2 => {
                        if stage != 1 || build_run {
                            return Err("context COPY must precede RUN in the build stage".into());
                        }
                        context.push(args);
                    }
                    3 if args[0].starts_with("--from=") => {
                        if stage != 2 {
                            return Err("stage COPY must be in the final stage".into());
                        }
                        stage_copies.push(args);
                    }
                    _ => return Err(format!("unsupported COPY syntax: {pending}")),
                }
            }
        }
        pending.clear();
    }
    if !pending.is_empty() {
        return Err("Dockerfile ends with an incomplete continuation".into());
    }
    if stage != 2 || !build_run {
        return Err("expected a build stage with RUN and a final runtime stage".into());
    }
    let context_matches = context
        .iter()
        .map(|args| (args[0].as_str(), args[1].as_str()))
        .eq(CONTEXT_COPIES);
    if !context_matches {
        return Err(format!(
            "context COPY layout changed: expected {CONTEXT_COPIES:?}, got {context:?}"
        ));
    }
    if stage_copies.len() != 1 || stage_copies[0] != STAGE_COPY {
        return Err(format!(
            "stage COPY layout changed: expected {STAGE_COPY:?}, got {stage_copies:?}"
        ));
    }
    Ok(())
}

fn reconstruct(
    root: &Path,
    destination: &Path,
    tracked: &BTreeSet<&str>,
    rules: &[Rule],
) -> Result<usize, String> {
    let mut bytes = 0;
    let mut count = 0;
    for (source, target) in CONTEXT_COPIES {
        let before = count;
        for relative in tracked
            .range(source..)
            .take_while(|path| path.starts_with(source))
        {
            if !included(relative, rules) {
                continue;
            }
            let copied = copy_input(
                root,
                destination,
                relative,
                source,
                target,
                COPY_LIMIT - bytes,
            )
            .map_err(|error| format!("{relative}: {error}"))?;
            bytes += copied;
            count += 1;
        }
        if count == before {
            return Err(format!(
                "COPY source has no tracked allowlisted files: {source}"
            ));
        }
    }
    Ok(count)
}

fn copy_input(
    root: &Path,
    destination: &Path,
    relative: &str,
    source: &str,
    target: &str,
    remaining: u64,
) -> io::Result<u64> {
    let mut path = root.to_path_buf();
    for part in relative.split('/') {
        if matches!(part, "" | "." | "..") || (cfg!(windows) && part.contains(['\\', ':'])) {
            return Err(io::Error::other("unsafe tracked path in build context"));
        }
        path.push(part);
        if fs::symlink_metadata(&path)?.is_symlink() {
            return Err(io::Error::other("symlink in build input is unsupported"));
        }
    }
    let entry = fs::metadata(&path)?;
    if !entry.is_file() {
        return Err(io::Error::other(
            "tracked build input is not a regular file",
        ));
    }
    if entry.len() > remaining {
        return Err(io::Error::other(
            "tracked inputs exceed the 256 MiB copy limit",
        ));
    }
    let target = destination.join(target).join(&relative[source.len()..]);
    fs::create_dir_all(target.parent().expect("target has parent"))?;
    let input = File::open(path)?;
    let mut output = File::create_new(target)?;
    let copied = io::copy(&mut input.take(remaining + 1), &mut output)?;
    if copied > remaining {
        return Err(io::Error::other(
            "tracked inputs exceed the 256 MiB copy limit",
        ));
    }
    output.set_times(
        FileTimes::new()
            .set_accessed(entry.accessed()?)
            .set_modified(entry.modified()?),
    )?;
    output.set_permissions(entry.permissions())?;
    Ok(copied)
}

fn rust_command(program: impl AsRef<std::ffi::OsStr>, directory: &Path) -> Command {
    let mut command = Command::new(program);
    command
        .current_dir(directory)
        .env("TMPDIR", directory)
        .env("RUSTUP_AUTO_INSTALL", "0")
        .env("CARGO_NET_OFFLINE", "true");
    command
}

fn select_target(
    explicit: Option<&str>,
    mut tool: impl FnMut(&str, &[&str]) -> Result<String, String>,
) -> Result<(String, bool), String> {
    let host = match explicit {
        Some(_) => None,
        None => {
            let version = tool("rustc", &["-vV"])?;
            let host = version
                .lines()
                .find_map(|line| line.strip_prefix("host: "))
                .filter(|host| !host.is_empty())
                .ok_or("rustc -vV did not report the host target")?;
            if host.contains("-linux-") {
                return Ok((host.to_owned(), false));
            }
            Some(host.to_owned())
        }
    };
    let target = match (explicit, &host) {
        (Some(target), _) => target.to_owned(),
        (None, Some(host)) => format!("{}-unknown-linux-gnu", host.split('-').next().unwrap()),
        (None, None) => unreachable!(),
    };
    let targets = tool("rustup", &["target", "list", "--installed"])?;
    if targets.lines().any(|installed| installed == target) {
        return Ok((target, true));
    }
    let reason = format!("{target:?} is not installed locally; no target will be downloaded");
    match host {
        Some(host) => Err(format!("host target {host:?} is not Linux and {reason}")),
        None => Err(format!("Rust target {reason}")),
    }
}

fn compile(directory: &Path, options: &Options) -> Result<String, String> {
    let (target, pass_target_flag) = select_target(options.target.as_deref(), |program, args| {
        let output = run(
            rust_command(program, directory).args(args),
            Duration::from_secs(10),
        )?;
        String::from_utf8(output)
            .map_err(|error| format!("{program} did not return UTF-8: {error}"))
    })?;
    let cargo = || {
        let mut command = rust_command(&options.cargo, directory);
        command
            .env("CARGO_TARGET_DIR", directory.join("target"))
            .env("CARGO_BUILD_BUILD_DIR", directory.join("build"));
        command
    };
    let manifest = directory.join(MANIFEST);
    let output = run(
        cargo()
            .args([
                "metadata",
                "--offline",
                "--locked",
                "--format-version",
                "1",
                "--filter-platform",
                &target,
            ])
            .arg("--manifest-path")
            .arg(&manifest),
        options.timeout,
    )?;
    let metadata: Value = serde_json::from_slice(&output)
        .map_err(|error| format!("invalid Cargo metadata: {error}"))?;
    let has_service = metadata["packages"].as_array().is_some_and(|packages| {
        packages
            .iter()
            .any(|package| package["name"] == "forge-service")
    });
    if !has_service {
        return Err("Cargo metadata did not resolve the forge-service package".into());
    }
    let mut check = cargo();
    check
        .args(["check", "--offline", "--locked", "--manifest-path"])
        .arg(manifest)
        .args(["--bin", "forge-service"]);
    if pass_target_flag {
        check.args(["--target", &target]);
    }
    run(&mut check, options.timeout)?;
    Ok(target)
}

struct Scratch(PathBuf);

impl Scratch {
    fn new() -> io::Result<Self> {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let base = fs::canonicalize(std::env::temp_dir())?;
        let mut builder = DirBuilder::new();
        #[cfg(unix)]
        std::os::unix::fs::DirBuilderExt::mode(&mut builder, 0o700);
        for _ in 0..128 {
            let directory = base.join(format!(
                "forge-build-context-{}-{}",
                std::process::id(),
                NEXT.fetch_add(1, Ordering::Relaxed),
            ));
            match builder.create(&directory) {
                Ok(()) => return Ok(Self(directory)),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(error),
            }
        }
        Err(io::Error::other(
            "unable to allocate a unique scratch directory",
        ))
    }

    fn finish<T>(mut self, result: Result<T, String>) -> Result<T, String> {
        let directory = std::mem::take(&mut self.0);
        match fs::remove_dir_all(&directory) {
            Ok(()) => result,
            Err(error) => {
                let cleanup = format!("remove scratch checkout {}: {error}", directory.display());
                Err(match result {
                    Ok(_) => cleanup,
                    Err(original) => format!("{original}\n{cleanup}"),
                })
            }
        }
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        if !self.0.as_os_str().is_empty() {
            let _ = fs::remove_dir_all(&self.0);
        }
    }
}

#[cfg(test)]
mod tests;
