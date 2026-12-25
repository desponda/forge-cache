use super::{Result, finish, read, show, walk};
use regex::Regex;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::{Component, Path, PathBuf},
    sync::LazyLock,
};

static FENCE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^\s{0,3}(`{3,}|~{3,})").unwrap());
static HEADING: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^\s{0,3}#{1,6}\s+(.+?)\s*#*\s*$").unwrap());
static TAG: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"<[^>]*>").unwrap());
static SLUG: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"[^\p{L}\p{N}\s-]").unwrap());
static SPACE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"\s+").unwrap());
static HYPHENS: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"-+").unwrap());
static LINK: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"!?\[[^\]]*\]\(\s*(?:<([^>]+)>|([^\s)]+))(?:\s+[^)]*)?\)").unwrap()
});
static EXTERNAL: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"(?i)^(?:[a-z][a-z\d+.-]*:|//)").unwrap());

type Headings = BTreeSet<String>;

fn slug(text: &str) -> String {
    let lower = text.trim().to_lowercase();
    let plain = TAG
        .replace_all(&lower, "")
        .replace(['`', '*', '_', '~'], "");
    let clean = SLUG.replace_all(&plain, "");
    let spaced = SPACE.replace_all(&clean, "-");
    HYPHENS.replace_all(&spaced, "-").into_owned()
}

fn without_code(mut line: &str, output: &mut String) {
    while let Some(start) = line.find('`') {
        output.push_str(&line[..start]);
        line = &line[start..];
        let opening = line.bytes().take_while(|&b| b == b'`').count();
        let inline = &line[opening..];
        if let Some(end) = inline.find('`') {
            let closing = inline[end..].bytes().take_while(|&b| b == b'`').count();
            if closing >= opening {
                line = &inline[end + opening..];
                continue;
            }
        }
        // The original inline matcher could also consume an empty span
        // when one contiguous run supplies both delimiters.
        if opening >= 2 {
            line = &line[2 * (opening / 2)..];
            continue;
        }
        output.push_str(&line[..opening]);
        line = inline;
    }
    output.push_str(line);
}

fn inspect(source: &str) -> (String, Headings) {
    let mut text = String::new();
    let mut headings = Headings::new();
    let mut counts = BTreeMap::<String, usize>::new();
    let mut fence = None;
    for line in source.lines() {
        if let Some(mark) = FENCE.captures(line) {
            let marker = mark[1].as_bytes()[0];
            if fence == Some(marker) {
                fence = None;
            } else if fence.is_none() {
                fence = Some(marker);
            }
            // Preserve the old checker's treatment of fence delimiter lines.
            text.push_str(line);
        } else if fence.is_none() {
            if let Some(found) = HEADING.captures(line) {
                let base = slug(&found[1]);
                let count = counts.entry(base.clone()).or_default();
                headings.insert(if *count == 0 {
                    base
                } else {
                    format!("{base}-{count}")
                });
                *count += 1;
            }
            without_code(line, &mut text);
        }
        text.push('\n');
    }
    (text, headings)
}

fn decode(value: &str) -> Option<String> {
    let mut bytes = value.bytes();
    let mut decoded = Vec::new();
    while let Some(byte) = bytes.next() {
        if byte == b'%' {
            decoded.push(
                (bytes.next()? as char).to_digit(16)? as u8 * 16
                    + (bytes.next()? as char).to_digit(16)? as u8,
            );
        } else {
            decoded.push(byte);
        }
    }
    String::from_utf8(decoded).ok()
}

fn normalized(path: &Path) -> PathBuf {
    let mut out = PathBuf::new();
    for part in path.components() {
        match part {
            Component::CurDir => {}
            Component::ParentDir => {
                out.pop();
            }
            other => out.push(other.as_os_str()),
        }
    }
    out
}

pub(super) fn check(root: &Path) -> Result<String> {
    let mut files = vec![root.join("README.md")];
    files.extend(walk(&root.join("docs"), "md", &[])?);
    let mut cache = BTreeMap::<PathBuf, Headings>::new();
    let mut errors = Vec::new();
    let mut bytes = 0;
    let mut read_markdown = |path: &Path| -> Result<String> {
        if fs::canonicalize(path).is_ok_and(|actual| !actual.starts_with(root)) {
            return Err(format!(
                "Markdown file escapes checkout: {}",
                path.display()
            ));
        }
        let source = read(path)?;
        bytes += source.len();
        if bytes > 16 << 20 {
            return Err("Markdown scan exceeds 16 MiB".into());
        }
        Ok(source)
    };
    for file in &files {
        let relative = show(file.strip_prefix(root).unwrap());
        let (text, headings) = inspect(&read_markdown(file)?);
        cache.insert(file.clone(), headings);
        for found in LINK.captures_iter(&text) {
            let target = found.get(1).or_else(|| found.get(2)).unwrap().as_str();
            if EXTERNAL.is_match(target) {
                continue;
            }
            let mut parts = target.split('#');
            let Some(pathname) = parts.next().and_then(decode) else {
                errors.push(format!("{relative}: invalid link encoding: {target}"));
                continue;
            };
            let dest = if pathname.is_empty() {
                file.clone()
            } else {
                normalized(&file.parent().unwrap().join(pathname))
            };
            let Ok(dest_name) = dest.strip_prefix(root) else {
                errors.push(format!("{relative}: link escapes repository: {target}"));
                continue;
            };
            let missing = || format!("{relative}: missing local target: {target}");
            if fs::canonicalize(&dest).is_ok_and(|actual| !actual.starts_with(root)) {
                errors.push(format!("{relative}: link escapes repository: {target}"));
                continue;
            }
            let Ok(info) = fs::metadata(&dest) else {
                errors.push(missing());
                continue;
            };
            if let Some(fragment) = parts.next().filter(|part| !part.is_empty())
                && info.is_file()
                && dest.extension().is_some_and(|ext| ext == "md")
            {
                if !cache.contains_key(&dest) {
                    // The target may be a Markdown file outside docs/.
                    if cache.len() >= super::MAX_ENTRIES {
                        return Err("too many local Markdown targets".into());
                    }
                    cache.insert(dest.clone(), inspect(&read_markdown(&dest)?).1);
                }
                if let Some(fragment_decoded) = decode(fragment) {
                    if !cache[&dest].contains(&fragment_decoded.to_lowercase()) {
                        errors.push(format!(
                            "{relative}: missing heading #{fragment} in {}",
                            show(dest_name)
                        ));
                    }
                } else {
                    errors.push(missing());
                }
            }
        }
    }
    finish(errors)?;
    Ok(format!(
        "Checked {} Markdown files; local links and heading anchors are valid.",
        files.len()
    ))
}

#[cfg(test)]
#[path = "../../../../tests/support/cas_dir.rs"]
mod cas_dir;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn recognizes_duplicate_unicode_slugs_and_ignores_fenced_or_inline_examples() {
        let (text, headings) = inspect(
            "## A <i>Café</i> -- ①! ##\r\n## A Café -- ①\r\n~~~bash\n## Hidden\n[a](missing)\n~~~\n``[a](also-missing)`` [ok](<file with spaces.md#A>)",
        );
        assert_eq!(
            headings,
            ["a-café-①", "a-café-①-1"].map(String::from).into()
        );
        assert_eq!(LINK.captures_iter(&text).count(), 1);
        assert_eq!(decode("caf%C3%A9"), Some("café".into()));
        assert_eq!(decode("%ff"), None);
        assert_eq!(decode("%"), None);
    }

    #[test]
    fn distinguishes_missing_targets_anchors_encoding_and_escapes() {
        let fixture = cas_dir::Dir::new();
        let root = fs::canonicalize(&fixture.0).unwrap();
        fs::create_dir(root.join("docs")).unwrap();
        fs::write(root.join("docs/Has Spaces.md"), "## Café\n## Café\n").unwrap();
        fs::write(
            root.join("README.md"),
            "[ok](<docs/Has Spaces.md#caf%C3%A9-1>)\n[a](#missing)\n[b](absent.md)\n[c](%ZZ)\n[d](../escape.md)\n",
        ).unwrap();
        assert_eq!(
            check(&root).unwrap_err(),
            "README.md: missing heading #missing in README.md\nREADME.md: missing local target: absent.md\nREADME.md: invalid link encoding: %ZZ\nREADME.md: link escapes repository: ../escape.md"
        );
    }
}
