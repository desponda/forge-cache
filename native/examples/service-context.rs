//! Check the Git index against the Docker ignore rules for the Rust service.
//! This preserves the standalone Python checker’s glob subset.
#![deny(unsafe_code)]

#[allow(dead_code, unsafe_code)] // Reuse bounded, local subprocess capture.
#[path = "../service/examples/forge-verify/process.rs"]
mod process;

use regex::{Regex, RegexSet};
use std::{
    collections::BTreeSet,
    env,
    ffi::{OsStr, OsString},
    fs::{self, File},
    io::{self, Read, Write},
    path::{Path, PathBuf},
    process::{Command, ExitCode},
    sync::OnceLock,
    time::Duration,
};

type Result<T> = std::result::Result<T, String>;
const USAGE: &str = "Usage: service-context [--root CHECKOUT] [--ignore FILE]";
const HELP: &str = "Check that the Docker build context contains tracked Rust service inputs.
  -h, --help       Show this help
  --root CHECKOUT  Git checkout (default: current directory)
  --ignore FILE    Ignore file relative to the checkout or an absolute path
                   (default: deploy/Dockerfile.dockerignore)";
const DEFAULT_IGNORE: &str = "deploy/Dockerfile.dockerignore";
const IGNORE_LIMIT: u64 = 64 << 10;

const REQUIRED_PREFIXES: [&str; 4] = [
    "native/src/segment/",
    "native/service/src/",
    "native/service/protocol/",
    "proto/",
];
const REQUIRED_FILES: [&str; 17] = [
    "native/Cargo.toml",
    "native/src/lib.rs",
    "native/src/segment.rs",
    "native/src/segment/stream.rs",
    "native/service/Cargo.toml",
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

#[derive(Debug, Eq, PartialEq)]
struct Options {
    root: PathBuf,
    ignore: PathBuf,
}

// The offset follows an ASCII flag and its equals sign. Preserve the native
// path encoding on both platforms when the value is supplied inline.
fn inline_path(arg: &OsStr, offset: usize) -> PathBuf {
    #[cfg(unix)]
    {
        use std::os::unix::ffi::OsStrExt;
        OsStr::from_bytes(&arg.as_bytes()[offset..]).into()
    }
    #[cfg(windows)]
    {
        use std::os::windows::ffi::{OsStrExt, OsStringExt};
        OsString::from_wide(&arg.encode_wide().skip(offset).collect::<Vec<_>>()).into()
    }
    #[cfg(not(any(unix, windows)))]
    {
        (&arg.to_string_lossy()[offset..]).into()
    }
}

fn looks_like_option(value: &OsStr) -> bool {
    static NEGATIVE_NUMBER: OnceLock<Regex> = OnceLock::new();
    let bytes = value.as_encoded_bytes();
    bytes.len() > 1
        && bytes[0] == b'-'
        && !bytes.contains(&b' ')
        && !value.to_str().is_some_and(|text| {
            NEGATIVE_NUMBER
                .get_or_init(|| Regex::new(r"\A-(\d+|\d*\.\d+)\z").unwrap())
                .is_match(text)
        })
}

impl Options {
    fn parse(args: impl Iterator<Item = OsString>) -> Result<Option<Self>> {
        let mut args = args.peekable();
        let mut options = Self {
            root: PathBuf::from("."),
            ignore: PathBuf::from(DEFAULT_IGNORE),
        };
        let mut unknown = None;
        while let Some(arg) = args.next() {
            let bytes = arg.as_encoded_bytes();
            let equals = bytes.iter().position(|&byte| byte == b'=');
            let flag = &bytes[..equals.unwrap_or(bytes.len())];
            let long = std::str::from_utf8(flag)
                .ok()
                .filter(|flag| flag.starts_with("--") && flag.len() > 2);
            if bytes == b"--" {
                return Err("unexpected argument --".into());
            }
            if bytes.starts_with(b"-h") && bytes != b"-h" {
                return Err("-h takes no value".into());
            }
            if flag == b"-h" || long.is_some_and(|prefix| "--help".starts_with(prefix)) {
                return if equals.is_none() {
                    Ok(None)
                } else {
                    Err("--help takes no value".into())
                };
            }
            let field = match long {
                Some(prefix) if "--root".starts_with(prefix) => &mut options.root,
                Some(prefix) if "--ignore".starts_with(prefix) => &mut options.ignore,
                _ => {
                    unknown.get_or_insert(arg);
                    continue;
                }
            };
            *field = if let Some(equals) = equals {
                inline_path(&arg, equals + 1)
            } else if args.peek().is_some_and(|value| !looks_like_option(value)) {
                args.next().expect("peeked option value").into()
            } else {
                return Err(format!("{} requires a path", String::from_utf8_lossy(flag)));
            };
        }
        if let Some(arg) = unknown {
            return Err(format!("unexpected argument {}", arg.to_string_lossy()));
        }
        if options.root.as_os_str().is_empty() {
            options.root = PathBuf::from(".");
        }
        Ok(Some(options))
    }
}

struct Rules {
    patterns: RegexSet,
    include: Vec<bool>,
}

fn pattern_regex(pattern: &str) -> Result<String> {
    let mut out = String::from(r"\A");
    let mut chars = pattern.chars().peekable();
    while let Some(ch) = chars.next() {
        match ch {
            '*' if chars.next_if_eq(&'*').is_some() => out.push_str(".*"),
            '*' => out.push_str("[^/]*"),
            '?' => out.push_str("[^/]"),
            '[' | ']' | '{' | '}' | '\\' => {
                return Err(format!("unsupported Docker ignore syntax in {pattern:?}"));
            }
            ch => out.push_str(&regex::escape(&ch.to_string())),
        }
    }
    out.push_str(r"\z");
    Ok(out)
}

impl Rules {
    fn parse(text: &str) -> Result<Self> {
        let mut patterns = Vec::new();
        let mut include = Vec::new();
        // Python splitlines() and strip() also recognize these control
        // separators and the extra U+001F whitespace character.
        for raw in text.split([
            '\n', '\r', '\x0b', '\x0c', '\x1c', '\x1d', '\x1e', '\u{85}', '\u{2028}', '\u{2029}',
        ]) {
            let line =
                raw.trim_matches(|ch: char| ch.is_whitespace() || ('\x1c'..='\x1f').contains(&ch));
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            let negated = line.strip_prefix('!');
            let pattern = negated.unwrap_or(line).trim_matches('/');
            if pattern.is_empty() {
                return Err("empty Docker ignore pattern".into());
            }
            patterns.push(pattern_regex(pattern)?);
            include.push(negated.is_some());
        }
        let patterns =
            RegexSet::new(patterns).map_err(|error| format!("compile ignore rules: {error}"))?;
        Ok(Self { patterns, include })
    }

    fn includes(&self, path: &str) -> bool {
        // Pick the latest matching rule across the complete path and all
        // ancestors. A later rule can restore a descendant of an excluded path.
        let candidates = path
            .match_indices('/')
            .map(|(offset, _)| &path[..offset])
            .chain([path]);
        candidates
            .filter_map(|candidate| self.patterns.matches(candidate).iter().next_back())
            .max()
            .is_none_or(|index| self.include[index])
    }
}

#[derive(Debug, Eq, PartialEq)]
struct Findings<'a> {
    missing: Vec<&'a str>,
    excluded: Vec<&'a str>,
}

fn check<'a>(ignore: &str, tracked: &'a str) -> Result<Findings<'a>> {
    let rules = Rules::parse(ignore)?;
    let tracked: BTreeSet<_> = tracked
        .split('\0')
        .filter(|path| !path.is_empty())
        .collect();
    let mut missing: Vec<_> = REQUIRED_FILES
        .into_iter()
        .filter(|path| !tracked.contains(path))
        .collect();
    missing.sort_unstable();
    let excluded = tracked
        .into_iter()
        .filter(|path| {
            (REQUIRED_FILES.contains(path)
                || REQUIRED_PREFIXES
                    .iter()
                    .any(|&prefix| path.starts_with(prefix)))
                && !rules.includes(path)
        })
        .collect();
    Ok(Findings { missing, excluded })
}

impl Findings<'_> {
    fn write(&self, mut out: impl Write) -> io::Result<ExitCode> {
        if self.missing.is_empty() && self.excluded.is_empty() {
            writeln!(
                out,
                "service Docker build context includes all tracked production inputs"
            )?;
            return Ok(ExitCode::SUCCESS);
        }
        for (header, paths) in [
            ("missing required tracked build inputs:", &self.missing),
            ("excluded required Docker build inputs:", &self.excluded),
        ] {
            if !paths.is_empty() {
                writeln!(out, "{header}")?;
                for path in paths {
                    writeln!(out, "  {path}")?;
                }
            }
        }
        Ok(ExitCode::FAILURE)
    }
}

fn read_ignore(path: &Path) -> Result<String> {
    let read = || -> io::Result<String> {
        if !fs::metadata(path)?.is_file() {
            return Err(io::Error::other("expected a regular file"));
        }
        let mut text = String::new();
        File::open(path)?
            .take(IGNORE_LIMIT + 1)
            .read_to_string(&mut text)?;
        if text.len() as u64 > IGNORE_LIMIT {
            return Err(io::Error::other("exceeds the 64 KiB ignore file limit"));
        }
        Ok(text)
    };
    read().map_err(|error| format!("read {}: {error}", path.display()))
}

fn run(options: Options) -> Result<ExitCode> {
    let root = fs::canonicalize(&options.root)
        .map_err(|error| format!("open checkout {}: {error}", options.root.display()))?;
    let ignore = read_ignore(&root.join(options.ignore))?;
    let tracked = process::run(
        Command::new("git")
            .args(["ls-files", "-z"])
            .current_dir(&root),
        Duration::from_secs(30),
    )?;
    let tracked = std::str::from_utf8(&tracked)
        .map_err(|error| format!("Git returned a non-UTF-8 tracked path: {error}"))?;
    check(&ignore, tracked)?
        .write(io::stdout().lock())
        .map_err(|error| format!("write result: {error}"))
}

fn main() -> ExitCode {
    match Options::parse(env::args_os().skip(1)) {
        Ok(Some(options)) => match run(options) {
            Ok(code) => code,
            Err(error) => {
                eprintln!("service context check: {error}");
                ExitCode::from(2)
            }
        },
        Ok(None) => {
            println!("{USAGE}\n\n{HELP}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("{USAGE}\nservice context check: {error}");
            ExitCode::from(2)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // Separate fixed Git fixture. Every required singleton is represented,
    // plus non-Rust tracked paths under each required prefix.
    const TRACKED: &str = concat!(
        "proto/google/rpc/test dependency.proto\0",
        "native/service/src/main.rs\0",
        "native/src/segment.rs\0",
        "native/service/Cargo.lock\0",
        "native/service/ui/app.js\0",
        "native/Cargo.toml\0",
        "native/service/src/lib.rs\0",
        "native/service/protocol/action_records.proto\0",
        "native/service/protocol/migration.proto\0",
        "proto/build/bazel/remote/execution/v2/remote_execution.proto\0",
        "native/src/segment/stream.rs\0",
        "native/service/protocol/extra.notes\0",
        "native/service/src/embedded/data.txt\0",
        "native/src/segment/embedded/corpus.txt\0",
        "native/src/lib.rs\0",
        "native/service/build.rs\0",
        "native/service/ui/app.css\0",
        "native/service/src/economics/report.css\0",
        "native/service/src/frontend/cluster/dashboard/dashboard.css\0",
        "native/service/ui/index.html\0",
        "native/service/Cargo.toml\0",
        "proto/google/bytestream/bytestream.proto\0",
        "native/service/src-extra/not-required.rs\0",
        "native/service/ui/optional.svg\0",
        "native/examples/service-context.rs\0",
        "native/service/protocols/optional.proto\0",
    );

    #[test]
    fn exact_required_and_excluded_paths_and_messages() {
        let tracked = TRACKED.replace("native/service/ui/app.js\0", "");
        let result = check(
            "proto/google/rpc\nnative/service/src/embedded\n\
             native/service/src/economics/report.css\n\
             native/src/segment/embedded\nnative/service/protocol/extra.notes\n\
             native/service/ui/optional.svg\nnative/examples\nnative/service/src-extra\n\
             native/service/protocols/",
            &tracked,
        )
        .unwrap();
        assert_eq!(
            result,
            Findings {
                missing: vec!["native/service/ui/app.js"],
                excluded: vec![
                    "native/service/protocol/extra.notes",
                    "native/service/src/economics/report.css",
                    "native/service/src/embedded/data.txt",
                    "native/src/segment/embedded/corpus.txt",
                    "proto/google/rpc/test dependency.proto",
                ],
            }
        );

        let mut output = Vec::new();
        assert_eq!(result.write(&mut output).unwrap(), ExitCode::FAILURE);
        assert_eq!(
            String::from_utf8(output).unwrap(),
            "\
missing required tracked build inputs:
  native/service/ui/app.js
excluded required Docker build inputs:
  native/service/protocol/extra.notes
  native/service/src/economics/report.css
  native/service/src/embedded/data.txt
  native/src/segment/embedded/corpus.txt
  proto/google/rpc/test dependency.proto
"
        );
    }

    #[test]
    fn empty_index_fails_and_empty_ignore_keeps_every_input() {
        let empty = check("", "").unwrap();
        assert_eq!(empty.missing.len(), REQUIRED_FILES.len());
        for file in TRACKED.split_terminator('\0').filter(|name| {
            !name.contains("optional")
                && !name.contains("embedded")
                && !name.contains("extra")
                && !name.contains("test dependency")
                && !name.contains("service-context")
        }) {
            assert!(empty.missing.contains(&file), "{file}");
        }
        assert!(empty.excluded.is_empty());
        let mut output = Vec::new();
        assert_eq!(empty.write(&mut output).unwrap(), ExitCode::FAILURE);
        let mut success = Vec::new();
        assert_eq!(
            check("", TRACKED).unwrap().write(&mut success).unwrap(),
            ExitCode::SUCCESS
        );
        assert_eq!(
            success.as_slice(),
            b"service Docker build context includes all tracked production inputs\n"
        );
    }

    #[test]
    fn ignore_matching_agrees_with_the_python_glob_subset() {
        for (rules, path, included) in [
            ("root/**/main.rs", "root/main.rs", true),
            ("root/**/main.rs", "root/a/b/main.rs", false),
            ("root/**/*.rs", "root/b/main.rs.keep", true),
            ("root/*.rs", "root/sub/main.rs", true),
            ("root/*.rs", "root/child.rs/file", false),
            ("root/?.rs", "root/é.rs", false),
            ("root/?.rs", "root/ab.rs", true),
            ("root/*.rs", "prefix/root/main.rs", true),
            (
                "root/**\r!/root/\rroot/x?\r!root/x1/keep",
                "root/x1/keep/a",
                true,
            ),
            (
                "root/**\r!/root/\rroot/x?\r!root/x1/keep",
                "root/x1/lost/a",
                false,
            ),
            (
                "root/**\r!/root/\rroot/x?\r!root/x1/keep\rroot/x1",
                "root/x1/keep/a",
                false,
            ),
            ("root/+^$.txt", "root/+^$.txt", false),
            ("root/+^$.txt", "root/extra.txt", true),
            ("  # comment\u{2028}\x1f /root/ \x1f", "root/x", false),
            ("root/**.rs", "root/line\nend.rs", true),
            ("root/*.rs", "root/line\nend.rs", false),
        ] {
            assert_eq!(
                Rules::parse(rules).unwrap().includes(path),
                included,
                "{rules:?}, {path:?}"
            );
        }
        for invalid in ["!/", "/", "!", "root/[ab]", "root/{ab}", r"root/\a"] {
            assert!(Rules::parse(invalid).is_err(), "{invalid}");
        }
    }

    fn args<'a>(items: &'a [&'a str]) -> impl Iterator<Item = OsString> + 'a {
        items.iter().copied().map(OsString::from)
    }

    #[test]
    fn accepts_python_option_forms_and_rejects_missing_values() {
        let default = Options::parse(args(&[])).unwrap().unwrap();
        assert_eq!(default.root, Path::new("."));
        assert_eq!(default.ignore, Path::new(DEFAULT_IGNORE));
        let options = Options::parse(args(&[
            "--r=old",
            "--root",
            "new root",
            "--i",
            "custom rules",
            "--ignore=final rules",
        ]))
        .unwrap()
        .unwrap();
        assert_eq!(options.root, Path::new("new root"));
        assert_eq!(options.ignore, Path::new("final rules"));

        let absolute = env::temp_dir().join("explicit ignore file");
        let args = ["--ignore".into(), absolute.as_os_str().to_owned()];
        let parsed = Options::parse(args.into_iter()).unwrap().unwrap();
        assert_eq!(Path::new("some-root").join(parsed.ignore), absolute);

        for help in [["-h"], ["--help"], ["--he"]] {
            assert!(Options::parse(self::args(&help)).unwrap().is_none());
        }
        for invalid in [
            &["--root"][..],
            &["--root", "--ignore=rules"],
            &["--"],
            &["tracking-list"],
            &["--check-only"],
            &["--help=now"],
            &["-hnow"],
        ] {
            assert!(Options::parse(self::args(invalid)).is_err(), "{invalid:?}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn inline_path_can_contain_non_utf8_bytes() {
        use std::os::unix::ffi::{OsStrExt, OsStringExt};
        let arg = OsString::from_vec(b"--root=check\xffout".to_vec());
        let options = Options::parse([arg].into_iter()).unwrap().unwrap();
        assert_eq!(options.root.as_os_str().as_bytes(), b"check\xffout");
    }
}
