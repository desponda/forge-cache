use super::{Result, field, finish, inventory, list, read, show, walk};
use regex::Regex;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::LazyLock,
};

const DOC: &str = "docs/NATIVE_CONFIG.md";
const MAIN: &str = "native/service/src/main.rs";
const EXCLUDED: &[&str] = &[
    "examples",
    "benches",
    "benchmark",
    "benchmarks",
    "test",
    "tests",
    "target",
];
static NAME: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?-u:\bFORGE_[A-Z0-9_]+\b)").unwrap());

fn compare(
    sources: &BTreeMap<String, String>,
    doc: &str,
    entries: &[Value],
    usage: &str,
    commands: &[Value],
    errors: &mut Vec<String>,
) -> Result<usize> {
    let names: BTreeSet<_> = sources
        .iter()
        .filter(|(path, _)| {
            !path
                .split('/')
                .any(|component| EXCLUDED.contains(&component))
        })
        .flat_map(|(_, text)| NAME.find_iter(text).map(|name| name.as_str()))
        .filter(|name| !name.starts_with("FORGE_TEST_") && !name.starts_with("FORGE_BENCH_"))
        .collect();
    let mut refs = BTreeSet::new();
    for item in entries {
        let name = field(item, "name")?;
        if !refs.insert(name) {
            errors.push(format!("duplicate reference for {name}"));
        }
        if ["role", "default", "accepted", "restrictions", "source"]
            .iter()
            .any(|key| item[key].as_str().is_none_or(str::is_empty))
        {
            errors.push(format!(
                "incomplete role/default/accepted/restrictions/source for {name}"
            ));
        }
        if !doc.contains(&format!("`{name}`")) {
            errors.push(format!("missing operator table entry for {name}"));
        }
        let source = item["source"].as_str().unwrap_or("");
        if !sources.get(source).is_some_and(|text| text.contains(name)) {
            errors.push(format!("configured source {source} does not read {name}"));
        }
        if !item["rejections"].is_null() {
            for rejection in list(item, "rejections")? {
                let file = field(rejection, "file")?;
                let text = field(rejection, "text")?;
                let setting = rejection["setting"].as_str().unwrap_or(name);
                if !sources
                    .get(file)
                    .is_some_and(|found| found.contains(text) && found.contains(setting))
                {
                    errors.push(format!(
                        "role rejection for {name} drifted in {file}: {text}"
                    ));
                }
            }
        }
    }
    for name in names.difference(&refs) {
        errors.push(format!("native setting {name} has no operator reference"));
    }
    for name in refs.difference(&names) {
        errors.push(format!("stale operator reference {name}"));
    }
    for command in commands {
        let command = command
            .as_str()
            .ok_or("invalid inventoried usage command")?;
        if !usage.contains(command) {
            errors.push(format!("usage text is missing {command}"));
        }
    }
    if names.len() != entries.len() {
        errors.push("inventory has duplicate or missing native settings".into());
    }
    Ok(names.len())
}

pub(super) fn check(root: &Path) -> Result<String> {
    let reference = read(&root.join(DOC))?;
    let (inventory, doc) = inventory(
        &reference,
        "native-config-inventory",
        &format!("missing native configuration inventory in {DOC}"),
    )?;
    let commands = list(&inventory, "usageCommands")?;
    let files = walk(&root.join("native"), "rs", EXCLUDED)?;
    let mut bytes = 0;
    let mut sources = BTreeMap::new();
    for path in files {
        let text = read(&path)?;
        bytes += text.len();
        if bytes > 16 << 20 {
            return Err("native configuration scan exceeds 16 MiB".into());
        }
        sources.insert(show(path.strip_prefix(root).unwrap()), text);
    }
    let usage = sources
        .get(MAIN)
        .and_then(|main| main.split_once("usage: forge-service "))
        .and_then(|(_, rest)| rest.split_once('"'))
        .map_or("", |(usage, _)| usage);
    let mut errors = Vec::new();
    let names = compare(
        &sources,
        &doc,
        list(&inventory, "variables")?,
        usage,
        commands,
        &mut errors,
    )?;
    finish(errors)?;
    Ok(format!(
        "Checked {names} native FORGE_ settings, role errors and {} usage commands against {} Rust files.",
        commands.len(),
        sources.len()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn catches_missing_references_and_ignores_test_hooks_and_paths() {
        let files = BTreeMap::from([
            (
                MAIN.into(),
                "FORGE_NEW_LIMIT FORGE_TEST_HOOK FORGE_BENCH_TRACE".into(),
            ),
            (
                "native/service/examples/bench.rs".into(),
                "FORGE_BENCH_ONLY".into(),
            ),
            (
                "native/service/tests/config.rs".into(),
                "FORGE_FIXTURE_ONLY".into(),
            ),
        ]);
        let mut errors = Vec::new();
        assert_eq!(compare(&files, "", &[], "", &[], &mut errors).unwrap(), 1);
        assert!(
            errors
                .iter()
                .any(|e| e == "native setting FORGE_NEW_LIMIT has no operator reference")
        );
    }

    #[test]
    fn detects_role_and_usage_drift_and_ignores_inventory_mentions() {
        let name = "FORGE_MIN_FREE_BYTES";
        let entries = [json!({
            "name": name, "role":"owner", "default":"0", "accepted":"unsigned",
            "restrictions":"owner only", "source":MAIN,
            "rejections":[{"file":MAIN, "text":"applies only to storage"}]
        })];
        let mut files = BTreeMap::from([(MAIN.into(), format!("{name} applies only to storage"))]);
        let commands = [json!("repair-status")];
        let mut errors = Vec::new();
        compare(
            &files,
            &format!("`{name}`"),
            &entries,
            "repair-status",
            &commands,
            &mut errors,
        )
        .unwrap();
        assert!(errors.is_empty());
        files.insert(MAIN.into(), format!("{name} is unsupported"));
        compare(&files, "", &entries, "check", &commands, &mut errors).unwrap();
        assert_eq!(errors.len(), 3);
        assert!(errors.iter().any(|e| e.contains("role rejection")));
        assert!(errors.iter().any(|e| e.contains("usage text is missing")));
        assert!(
            errors
                .iter()
                .any(|e| e.contains("missing operator table entry"))
        );
    }
}
