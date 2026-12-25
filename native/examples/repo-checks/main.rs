//! Portable repository checks for Markdown, CLI examples and configuration.
#![forbid(unsafe_code)]

mod config;
mod links;
mod maintenance;

use regex::Regex;
use serde_json::Value;
use std::{
    env,
    ffi::OsString,
    fs::{self, File},
    io::Read,
    path::{Component, Path, PathBuf},
    process::ExitCode,
};

type Result<T> = std::result::Result<T, String>;
const MAX_INPUT: u64 = 2 << 20;
const MAX_ENTRIES: usize = 8192;
const MAX_DEPTH: usize = 32;

fn main() -> ExitCode {
    match run(env::args_os().skip(1)) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error}");
            ExitCode::FAILURE
        }
    }
}

fn run(args: impl Iterator<Item = OsString>) -> Result<()> {
    let args: Vec<_> = args.take(3).collect();
    let root = match args.as_slice() {
        [] => PathBuf::from(env!("CARGO_MANIFEST_DIR")).join(".."),
        [flag, path] if flag == "--root" => path.into(),
        _ => return Err("usage: repo-checks [--root CHECKOUT]".into()),
    };
    let root = fs::canonicalize(&root)
        .map_err(|error| format!("open checkout {}: {error}", root.display()))?;
    let mut failures = Vec::new();
    for check in [links::check, maintenance::check, config::check] {
        match check(&root) {
            Ok(report) => println!("{report}"),
            Err(error) => failures.push(error),
        }
    }
    finish(failures)
}

fn finish(errors: Vec<String>) -> Result<()> {
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("\n"))
    }
}

fn read(path: &Path) -> Result<String> {
    let read = || -> std::io::Result<String> {
        if !fs::metadata(path)?.is_file() {
            return Err(std::io::Error::other("expected a regular file"));
        }
        let mut text = String::new();
        File::open(path)?
            .take(MAX_INPUT + 1)
            .read_to_string(&mut text)?;
        if text.len() as u64 > MAX_INPUT {
            return Err(std::io::Error::other("input exceeds 2 MiB"));
        }
        Ok(text)
    };
    read().map_err(|error| format!("{}: {error}", path.display()))
}

fn walk(root: &Path, extension: &str, excluded: &[&str]) -> Result<Vec<PathBuf>> {
    fn collect(
        root: &Path,
        extension: &str,
        excluded: &[&str],
        depth: usize,
        entries: &mut usize,
        files: &mut Vec<PathBuf>,
    ) -> Result<()> {
        if depth > MAX_DEPTH {
            return Err(format!(
                "directory depth exceeds {MAX_DEPTH}: {}",
                root.display()
            ));
        }
        let list = fs::read_dir(root).map_err(|error| format!("{}: {error}", root.display()))?;
        for entry in list {
            *entries += 1;
            if *entries > MAX_ENTRIES {
                return Err(format!("directory scan exceeds {MAX_ENTRIES} entries"));
            }
            let entry = entry.map_err(|error| format!("{}: {error}", root.display()))?;
            let kind = entry.file_type().map_err(|error| error.to_string())?;
            if kind.is_dir() && !excluded.iter().any(|name| entry.file_name() == *name) {
                collect(
                    &entry.path(),
                    extension,
                    excluded,
                    depth + 1,
                    entries,
                    files,
                )?;
            } else if kind.is_file() && entry.path().extension().is_some_and(|ext| ext == extension)
            {
                files.push(entry.path());
            }
        }
        Ok(())
    }
    let mut files = Vec::new();
    collect(root, extension, excluded, 0, &mut 0, &mut files)?;
    files.sort();
    Ok(files)
}

fn show(path: &Path) -> String {
    path.display()
        .to_string()
        .replace(std::path::MAIN_SEPARATOR, "/")
}

fn inventory(doc: &str, marker: &str, missing: &str) -> Result<(Value, String)> {
    let pattern = Regex::new(&format!(
        r"(?s)```json {}\s*(.*?)\s*```",
        regex::escape(marker)
    ))
    .expect("inventory pattern");
    let block = pattern.captures(doc).ok_or(missing)?;
    let data = serde_json::from_str(&block[1]).map_err(|error| format!("{marker}: {error}"))?;
    Ok((data, pattern.replace(doc, "").into_owned()))
}

fn relative_file(root: &Path, name: &str) -> Result<PathBuf> {
    let path = Path::new(name);
    if path.as_os_str().is_empty()
        || !path
            .components()
            .all(|part| matches!(part, Component::Normal(_)))
    {
        return Err(format!("invalid repository pathname {name}"));
    }
    let path = root.join(path);
    if let Ok(canonical) = fs::canonicalize(&path)
        && !canonical.starts_with(root)
    {
        return Err(format!("repository pathname escapes checkout: {name}"));
    }
    Ok(path)
}

fn list<'a>(inventory: &'a Value, key: &str) -> Result<&'a [Value]> {
    inventory[key]
        .as_array()
        .map(Vec::as_slice)
        .ok_or_else(|| format!("missing inventory array {key}"))
}

fn field<'a>(item: &'a Value, key: &str) -> Result<&'a str> {
    item[key]
        .as_str()
        .ok_or_else(|| format!("missing inventory string {key}"))
}
