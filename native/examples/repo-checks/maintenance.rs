use super::{Result, field, finish, inventory, list, read, relative_file};
use regex::Regex;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    path::Path,
    sync::LazyLock,
};

const DOC: &str = "docs/MAINTENANCE_COMMANDS.md";
const DISPOSABLE_CYCLE_GUIDE: &str = "docs/DISPOSABLE_CYCLE.md";
const DISPOSABLE_LARGE_GUIDE: &str = "docs/DISPOSABLE_LARGE.md";
const DISPOSABLE_GUIDE: &str = "docs/DISPOSABLE_CACHE.md";
const DISPOSABLE_GROWTH_GUIDE: &str = "docs/DISPOSABLE_GROWTH.md";
const DISPOSABLE_ROLLING_GUIDE: &str = "docs/OWNER_ROTATION.md";
const ACTION_PRESSURE_GUIDE: &str = "docs/LARGE_ACTION_PRESSURE.md";
const RECEIPT_PRESSURE_GUIDE: &str = "docs/LARGE_RECEIPT_PRESSURE.md";
const GUIDES: &[&str] = &[
    "README.md",
    "docs/HEALTH.md",
    "docs/CAPACITY.md",
    "docs/QUORUM_CAPACITY.md",
    "docs/QUORUM_POOL.md",
    "docs/QUORUM_REPLACE.md",
    "docs/QUORUM_RECLAIM.md",
    "docs/TEAM_RESTORE.md",
    "docs/QUORUM_TURNOVER.md",
    RECEIPT_PRESSURE_GUIDE,
    "docs/QUORUM_INVENTORY.md",
    "docs/QUORUM_ACTION_RETIRE.md",
    ACTION_PRESSURE_GUIDE,
    "docs/OPERATIONS.md",
    "docs/RECLAIM.md",
    "docs/RECLAIM_BATCH.md",
    "docs/RECONCILE.md",
    "docs/SCRUB.md",
    "docs/REPAIR_STATUS.md",
    "docs/ESTIMATE.md",
    "docs/CACHE_COST.md",
    DOC,
    "docs/LIVE_GROWTH.md",
    "docs/LOCAL_CLUSTER.md",
    DISPOSABLE_GUIDE,
    DISPOSABLE_CYCLE_GUIDE,
    DISPOSABLE_GROWTH_GUIDE,
    DISPOSABLE_LARGE_GUIDE,
    DISPOSABLE_ROLLING_GUIDE,
];
// Standalone operator verbs. Keep recognition independent
// of the usage and inventory so removing both still exposes stale examples.
const BARE_COMMANDS: &[&str] = &[
    "maintenance",
    "explain",
    "economics",
    "scrub",
    "reconcile",
    "reclaim",
    "reclaim-batch",
    "inspect-cluster",
    "cluster-health",
    "cluster-capacity",
    "repair-status",
    "plan-growth",
    "estimate-growth",
    "replacement-preflight",
    "prefill",
    "grow-live",
    "quorum-init",
    "quorum-init-striped",
    "quorum-router",
    "quorum-pool",
    "quorum-status",
    "quorum-capacity",
    "quorum-summary",
    "quorum-replace",
    "quorum-rebuild",
    "quorum-reclaim",
    "team-copy",
    "quorum-turnover",
    "quorum-large-turnover",
    "quorum-sweep",
    "quorum-large-sweep",
    "quorum-inventory",
    "quorum-retire-action",
    "quorum-action-pressure",
    "quorum-prepare",
    "quorum-grow",
    "quorum-abort",
    "quorum-resume",
    "cluster-current",
    "local-cluster",
    "disposable-init",
    "disposable-router",
    "disposable-capacity",
    "disposable-replace",
    "disposable-layout",
    "disposable-large-layout",
    "disposable-turnover-layout",
    "disposable-owner",
    "disposable-bind",
    "disposable-actions",
    "disposable-edge",
    "disposable-edge-capacity",
    "disposable-live-init",
    "disposable-live-id",
    "disposable-live-bind",
    "disposable-live-edge",
    "disposable-live-prepare",
    "disposable-live-replace",
    "disposable-live-activate",
    "disposable-live-verify",
    "disposable-live-status",
    "disposable-live-forecast",
    "disposable-live-check-destinations",
    "disposable-live-capacity",
    "grow",
    "finish-growth",
    "enroll",
    "repair",
    "rebuild",
    "check",
];
static TOKENS: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#""([^"]*)"|'([^']*)'|(2>&1)|([;&|]+)|([^\s;&|]+)"#).unwrap());
static ASSIGNMENT: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^([A-Za-z_][A-Za-z0-9_]*)=(.*)$").unwrap());
static PATH: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?-u:(?:^|\b)((?:scripts|deploy|native|docs)/[\w./-]+)$)").unwrap()
});
static FENCE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^ {0,3}(`{3,}|~{3,})(.*)$").unwrap());
static SHELL: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"(?i)^(sh|bash|shell)\b").unwrap());
static INLINE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"`([^`\n]+)`").unwrap());

fn tokenize(line: &str) -> Vec<&str> {
    shell_words(line).flatten().collect()
}

// A separator ends the current invocation. Quoted separators are words.
fn shell_words(line: &str) -> impl Iterator<Item = Option<&str>> {
    let mut output_path = false;
    TOKENS
        .captures_iter(line)
        .filter(|m| m.get(3).is_none())
        .filter(move |m| {
            // A separate unquoted stdout redirect and its filename are not
            // command arguments. Keep checking all arguments that follow.
            if output_path {
                output_path = false;
                return m.get(4).is_some();
            }
            output_path = m.get(5).is_some_and(|word| word.as_str() == ">");
            !output_path
        })
        .map_while(|m| {
            if m.get(5).is_some_and(|word| word.as_str().starts_with('#')) {
                return None;
            }
            Some(
                m.get(1)
                    .or_else(|| m.get(2))
                    .or_else(|| m.get(5))
                    .map(|word| word.as_str()),
            )
        })
}

fn basename(path: &str) -> &str {
    path.rsplit('/').next().unwrap_or(path)
}

fn executable<'a>(word: &'a str, aliases: &BTreeMap<&str, &'a str>) -> &'a str {
    if word.starts_with('-') || ASSIGNMENT.is_match(word) {
        return word;
    }
    let Some(name) = word.strip_prefix('$') else {
        return basename(word);
    };
    let name = name
        .strip_prefix('{')
        .and_then(|name| name.strip_suffix('}'))
        .unwrap_or(name);
    basename(aliases.get(name).copied().unwrap_or(word))
}

fn binary_argument(prefix: &[&str], aliases: &BTreeMap<&str, &str>) -> bool {
    if let [.., companion, "converge", "--check-tail"] = prefix
        && executable(companion, aliases) == "rolling-expand"
    {
        return true;
    }
    if let [.., replay, mode] = prefix
        && matches!(
            (executable(replay, aliases), *mode),
            ("rpc-replay", "bursts")
                | ("reclaim-replay", "batch")
                | ("forge-verify", "native-health" | "native-inventory-pins")
                | (
                    "rolling-expand",
                    "preview"
                        | "apply"
                        | "reconcile"
                        | "converge"
                        | "converge-status"
                        | "owner-count"
                )
        )
    {
        return true;
    }
    let Some((&"--bin", before_flag)) = prefix.split_last() else {
        return false;
    };
    let cargo_args = before_flag
        .rsplit(|&word| word == "--")
        .next()
        .unwrap_or_default();
    cargo_args.iter().enumerate().any(|(i, word)| {
        if executable(word, aliases) != "cargo" {
            return false;
        }
        let rest = &cargo_args[i + 1..];
        let action = rest.iter().find(|word| !word.starts_with('+'));
        matches!(
            action,
            Some(&("build" | "check" | "clippy" | "run" | "test"))
        )
    })
}

fn matches(list: &Value, candidate: &str) -> bool {
    list.as_array()
        .is_some_and(|items| items.iter().any(|item| item == candidate))
}

fn named(form: &Value, name: &str) -> bool {
    form["prefix"][0] == name || matches(&form["aliases"], name)
}

fn form<'a>(forms: &'a [Value], args: &[&str]) -> Result<&'a Value> {
    let first = args.first().copied().unwrap_or("(missing)");
    let second = args.get(1).copied().unwrap_or("(missing)");
    let mut stale = None;
    for form in forms.iter().filter(|form| named(form, first)) {
        // Fleet and rolling variants precede their local forms in the
        // inventory. Keep local arity checks when no variant is selected.
        let selected = match form["id"].as_str() {
            Some("disposable-live-init-rolling") => args.get(3) == Some(&"--rolling"),
            Some("disposable-live-prepare-rolling") => args.len() >= 6,
            Some("disposable-live-init-fleet") => {
                args.len() >= 5 || args.get(3) == Some(&"--fleet")
            }
            Some("disposable-live-activate-fleet") => args.len() >= 6,
            Some("disposable-live-capacity-page") => args.get(3) == Some(&"--page"),
            _ => true,
        };
        if !selected {
            continue;
        }
        let prefix = list(form, "prefix")?;
        if args.len() < prefix.len()
            || prefix
                .iter()
                .skip(1)
                .zip(args.iter().skip(1))
                .any(|(token, arg)| token != *arg)
        {
            stale = Some("subcommand");
        } else if !form["modes"].is_null() && !matches(&form["modes"], second) {
            stale = Some("mode");
        } else {
            return Ok(form);
        }
    }
    if let Some(kind) = stale {
        return Err(format!("stale {first} {kind} {second}"));
    }
    if (first.starts_with('$') || first.starts_with('.') || first.contains('/'))
        && let Some(owner) = forms.iter().find(|form| form["default"] == true)
    {
        return Ok(owner);
    }
    Err(format!("unknown forge-service command {first}"))
}

struct Scan<'a> {
    root: &'a Path,
    forms: &'a [Value],
    usage: &'a str,
    documented: BTreeSet<&'a str>,
    errors: Vec<String>,
}

impl<'a> Scan<'a> {
    fn in_service_usage(&self, command: &str) -> bool {
        self.usage
            .split(" | ")
            .skip(1)
            .filter_map(|form| form.split_whitespace().next())
            .any(|names| names.split('/').any(|name| name == command))
    }

    fn issue(&mut self, file: &str, error: &str) {
        self.errors.push(format!("{file}: {error}"));
    }

    fn invocation(&mut self, args: &[&str], file: &str) {
        let form = match form(self.forms, args) {
            Ok(form) => form,
            Err(error) => {
                self.issue(file, &error);
                return;
            }
        };
        let id = form["id"].as_str().unwrap_or("(missing id)");
        let fenced = match id {
            "disposable-live-prepare-rolling"
            | "disposable-live-replace"
            | "disposable-live-activate-fleet" => {
                args.iter().position(|&arg| arg == "--finish-fenced")
            }
            _ => None,
        };
        let count = if let Some(index) = fenced {
            if index + 2 != args.len() || args[index + 1].starts_with("--") {
                self.issue(file, &format!("unsupported {id} option"));
                return;
            }
            index as u64
        } else if matches!(args, ["disposable-actions", _, _, _, "--turnover", _, _]) {
            4
        } else {
            args.len() as u64
        };
        let min = form["minArgs"].as_u64().map(|count| {
            count + u64::from(fenced.is_some() && id != "disposable-live-activate-fleet")
        });
        let max = form["maxArgs"].as_u64();
        let invalid_option = match (id, count) {
            ("disposable-capacity" | "disposable-edge-capacity", 3)
            | ("disposable-live-capacity", 4) => args.last() != Some(&"--require-writable"),
            ("disposable-live-status", 4) => args[3] != "--roster",
            ("disposable-live-check-destinations", 5) => {
                args[1..].iter().any(|arg| arg.starts_with("--"))
            }
            ("disposable-live-init-fleet", 5) => args[3] != "--fleet",
            ("disposable-live-edge", 6) => !matches!(args[4], "--fleet" | "--spool"),
            ("disposable-live-edge", 8) => args[4] != "--fleet" || args[6] != "--spool",
            ("disposable-edge", 5) => args[3] != "--spool",
            ("pod-cycle-direct-owner", 5 | 6) => {
                args[1..5].iter().any(|arg| arg.starts_with("--"))
                    || (count == 6 && args[5] != "--consume-authorized")
            }
            _ => false,
        };
        if let Some(min) = min.filter(|&min| count < min) {
            self.issue(
                file,
                &format!("missing arguments for {id}: got {count}, need {min}"),
            );
        } else if let Some(max) = max.filter(|&max| count > max) {
            self.issue(
                file,
                &format!("extra arguments for {id}: got {count}, max {max}"),
            );
        } else if id == "prepare-member"
            && ((count == 3)
                != matches!(
                    args.get(1).copied(),
                    Some("--large" | "--disposable" | "--large-cycle")
                ))
        {
            self.issue(file, "invalid prepare-member arguments");
        } else if invalid_option {
            self.issue(file, &format!("unsupported {id} option"));
        } else if let Some(counts) = form["argCounts"].as_array()
            && !counts.iter().any(|allowed| allowed.as_u64() == Some(count))
        {
            self.issue(
                file,
                &format!("unsupported argument count for {id}: got {count}"),
            );
        } else if let (Some(min), Some(width)) = (min, form["argGroupSize"].as_u64())
            && width > 1
            && !(count - min).is_multiple_of(width)
        {
            self.issue(
                file,
                &format!("incomplete group of {width} arguments for {id}"),
            );
        }
        self.documented.insert(id);
    }

    fn path(&mut self, token: &str, file: &str) {
        let token = token
            .trim_start_matches(['(', '{', '['])
            .trim_end_matches([')', '}', ',', ';']);
        let token = token.split('=').nth(1).unwrap_or(token);
        if token.is_empty()
            || token.contains('$')
            || token.starts_with('<')
            || token == "..."
            || token.starts_with("native/service/target/")
        {
            return;
        }
        if let Some(m) = PATH.captures(token)
            && !relative_file(self.root, &m[1]).is_ok_and(|path| path.exists())
        {
            self.issue(file, &format!("broken repository path {}", &m[1]));
        }
    }

    fn line<'s>(&mut self, line: &'s str, file: &str, aliases: &mut BTreeMap<&'s str, &'s str>) {
        let mut words = Vec::new();
        for word in shell_words(line.trim_end().strip_suffix('\\').unwrap_or(line)) {
            if let Some(word) = word {
                words.push(word);
            } else {
                self.command(&words, file, aliases);
                words.clear();
            }
        }
        self.command(&words, file, aliases);
    }

    fn command<'s>(
        &mut self,
        tokens: &[&'s str],
        file: &str,
        aliases: &mut BTreeMap<&'s str, &'s str>,
    ) {
        // A standalone assignment changes only later invocations, including
        // later commands on the same line. A command prefix is temporary.
        if let [word] | ["export", word] = tokens
            && let Some(assignment) = ASSIGNMENT.captures(word)
        {
            let name = assignment.get(1).unwrap().as_str();
            let value = assignment
                .get(2)
                .unwrap()
                .as_str()
                .trim_matches(['\'', '"']);
            self.path(value, file);
            aliases.remove(name);
            if matches!(
                basename(value),
                "forge-service"
                    | "rpc-replay"
                    | "reclaim-replay"
                    | "forge-verify"
                    | "cargo"
                    | "rolling-expand"
            ) {
                aliases.insert(name, value);
            }
            return;
        }
        for token in tokens {
            self.path(token, file);
        }
        // Validate service words after any wrapper. Only exempt known
        // argument positions that receive a binary or Cargo target name.
        if let Some((i, _)) = tokens.iter().enumerate().find(|&(i, token)| {
            executable(token, aliases) == "forge-service" && !binary_argument(&tokens[..i], aliases)
        }) {
            self.invocation(&tokens[i + 1..], file);
        } else if tokens.first().is_some_and(|first| {
            BARE_COMMANDS.contains(first)
                || self.in_service_usage(first)
                || self.forms.iter().any(|form| named(form, first))
        }) {
            self.invocation(tokens, file);
        }
    }

    fn shell(&mut self, source: &str, file: &str) {
        let mut aliases = BTreeMap::new();
        // These procedures take the service path from their setup.
        match file {
            ACTION_PRESSURE_GUIDE
            | DISPOSABLE_GUIDE
            | DISPOSABLE_CYCLE_GUIDE
            | DISPOSABLE_GROWTH_GUIDE
            | DISPOSABLE_LARGE_GUIDE
            | DISPOSABLE_ROLLING_GUIDE => aliases.insert("FORGE", "forge-service"),
            RECEIPT_PRESSURE_GUIDE => aliases.insert("service", "forge-service"),
            _ => None,
        };
        let mut joined: Vec<String> = Vec::new();
        for line in source
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty() && !line.starts_with('#'))
        {
            if let Some(previous) = joined.last_mut()
                && previous.ends_with('\\')
            {
                previous.pop();
                previous.push(' ');
                previous.push_str(line);
            } else {
                joined.push(line.into());
            }
        }
        for line in &joined {
            self.line(line, file, &mut aliases);
        }
    }

    fn guide(&mut self, source: &str, file: &str) {
        let mut rest = String::new();
        let lines: Vec<_> = source.lines().collect();
        let mut i = 0;
        while i < lines.len() {
            if let Some(open) = FENCE.captures(lines[i])
                && let Some(end) = lines[i + 1..]
                    .iter()
                    .position(|line| fence_end(line, &open[1]))
            {
                let close = i + 1 + end;
                if SHELL.is_match(open[2].trim()) {
                    self.shell(&lines[i + 1..close].join("\n"), file);
                }
                i = close + 1;
            } else {
                rest.push_str(lines[i]);
                rest.push('\n');
                i += 1;
            }
        }
        let mut block = String::new();
        let mut prose = String::new();
        for line in rest.lines() {
            if let Some(line) = line
                .strip_prefix("    ")
                .or_else(|| line.strip_prefix('\t'))
            {
                block.push_str(line);
                block.push('\n');
            } else {
                if !block.is_empty() {
                    self.shell(&block, file);
                    block.clear();
                }
                prose.push_str(line);
                prose.push('\n');
            }
        }
        if !block.is_empty() {
            self.shell(&block, file);
        }

        for code in INLINE.captures_iter(&prose) {
            let line = code[1].trim();
            let tokens = tokenize(line);
            let Some(&first) = tokens.first() else {
                continue;
            };
            let is_inline_invocation = if basename(first) == "forge-service"
                || tokens
                    .windows(2)
                    .any(|words| basename(words[0]) == "forge-service")
            {
                tokens.len() > 1
            } else {
                let mut matching = self
                    .forms
                    .iter()
                    .filter(|form| named(form, first))
                    .peekable();
                if matching.peek().is_none() {
                    let prefix_len = if first == "maintenance" { 2 } else { 1 };
                    tokens.len() > prefix_len
                        && (BARE_COMMANDS.contains(&first) || self.in_service_usage(first))
                } else {
                    // Ignore prose mentions without arguments.
                    matching.any(|form| {
                        form["prefix"]
                            .as_array()
                            .is_some_and(|prefix| tokens.len() > prefix.len())
                    })
                }
            };
            if is_inline_invocation {
                self.line(line, file, &mut BTreeMap::new());
            }
        }
    }

    fn validate(&mut self, usage_source: &str, usage: &str) -> Result<()> {
        let mut ids = BTreeSet::new();
        for form in self.forms {
            let id = field(form, "id")?;
            let required = field(form, "usage")?;
            if !ids.insert(id) {
                self.issue(usage_source, &format!("duplicate inventory id {id}"));
            }
            if !usage.contains(required) {
                self.issue(
                    usage_source,
                    &format!("usage no longer contains {required}"),
                );
            }
            let min = form["minArgs"].as_u64();
            let max = form["maxArgs"].as_u64();
            if min.is_none_or(|value| value == 0)
                || (!form["maxArgs"].is_null() && max.is_none_or(|max| Some(max) < min))
                || form.get("maxArgs").is_none()
            {
                self.issue(DOC, &format!("invalid arity for {id}"));
            }
            if let Some(group) = form.get("argGroupSize")
                && !matches!(
                    (min, max, group.as_u64()),
                    (Some(min), Some(max), Some(width))
                        if width > 1 && min >= width && max >= min
                            && (max - min).is_multiple_of(width)
                )
            {
                self.issue(
                    DOC,
                    &format!("invalid argument group size or bounds for {id}"),
                );
            }
            if let Some(counts) = form.get("argCounts") {
                let valid = counts.as_array().is_some_and(|counts| {
                    let first = counts.first().and_then(Value::as_u64);
                    let last = counts.last().and_then(Value::as_u64);
                    first.is_some()
                        && first == min
                        && last == max
                        && counts.iter().all(|count| count.as_u64().is_some())
                        && counts
                            .windows(2)
                            .all(|pair| pair[0].as_u64() < pair[1].as_u64())
                        && form.get("argGroupSize").is_none()
                });
                if !valid {
                    self.issue(DOC, &format!("invalid discrete argument counts for {id}"));
                }
            }
            for evidence in list(form, "evidence")? {
                let name = field(evidence, "file")?;
                let expected = field(evidence, "text")?;
                let path = relative_file(self.root, name)?;
                if !path.exists() {
                    self.issue(name, &format!("missing fixture for {id}"));
                } else if !read(&path)?.contains(expected) {
                    self.issue(name, &format!("fixture no longer exercises {id}"));
                }
            }
        }
        if ids.len() < 6 {
            self.issue(DOC, "inventory must cover at least six CLI operations");
        }
        Ok(())
    }
}

fn fence_end(line: &str, marker: &str) -> bool {
    let trimmed = line.trim_start_matches(' ');
    line.len() - trimmed.len() <= 3 && trimmed.starts_with(marker)
}

pub(super) fn service_usage(source: &str) -> Option<&str> {
    // A verb-specific usage error can precede the complete command list.
    source
        .split("usage: forge-service ")
        .skip(1)
        .find(|text| text.starts_with("DIR PORT | "))?
        .split_once('"')
        .map(|(usage, _)| usage)
}

pub(super) fn check(root: &Path) -> Result<String> {
    let doc = read(&root.join(DOC))?;
    let (data, _) = inventory(
        &doc,
        "maintenance-cli-inventory",
        "missing machine-readable CLI inventory",
    )?;
    let usage_source = field(&data, "usageSource")?;
    let usage = read(&relative_file(root, usage_source)?)?;
    let usage = service_usage(&usage)
        .ok_or_else(|| format!("could not read usage text from {usage_source}"))?;
    let mut scan = Scan {
        root,
        forms: list(&data, "forms")?,
        usage,
        documented: BTreeSet::new(),
        errors: Vec::new(),
    };
    scan.validate(usage_source, usage)?;
    for file in GUIDES {
        scan.guide(&read(&root.join(file))?, file);
    }
    let count = scan.documented.len();
    if count < 6 {
        scan.issue(
            DOC,
            &format!("only {count} CLI forms found in active guides"),
        );
    }
    finish(scan.errors)?;
    Ok(format!(
        "Checked {count} active CLI forms in {} operator guides; inventory and paths are valid.",
        GUIDES.len()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn disposable_cli_checks_exact_usage_and_roster_arity() {
        let doc = include_str!("../../../docs/MAINTENANCE_COMMANDS.md");
        let (data, _) = inventory(doc, "maintenance-cli-inventory", "missing inventory").unwrap();
        let usage = service_usage(include_str!("../../service/src/main.rs")).unwrap();
        let mut scan = Scan {
            root: Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap(),
            forms: list(&data, "forms").unwrap(),
            usage,
            documented: BTreeSet::new(),
            errors: Vec::new(),
        };
        for expected in [
            "disposable-init ACTION_DIR OWNER_PORT...",
            "disposable-router ACTION_DIR PORT",
            "disposable-capacity ACTION_DIR [--require-writable]",
            "disposable-replace ACTION_DIR GENERATION ROSTER_SHA256 SLOT OLD_PIN NEW_PIN",
            "disposable-layout FILE CAS_MEMBERS ACTION_MEMBERS",
            "disposable-large-layout FILE CAS_MEMBERS ACTION_MEMBERS",
            "disposable-turnover-layout FILE CAS_MEMBERS ACTION_MEMBERS",
            "disposable-owner DIR PORT MAX_BYTES MAX_OBJECTS MAX_PARTS",
            "disposable-bind FILE PORT ACTION_DIR",
            "disposable-actions FILE PORT ACTION_DIR [--turnover MAX_ACTIONS MAX_BYTES]",
            "disposable-edge FILE PORT [--spool DIR]",
            "disposable-edge-capacity FILE [--require-writable]",
            "prepare-member [--large|--disposable|--large-cycle] DIR",
            "pod-cycle-init ROOT POD_UID",
            "pod-cycle-owner ROOT POD_UID PIN PORT",
        ] {
            assert!(usage.split(" | ").any(|command| command == expected));
        }
        let (config, _) = inventory(
            include_str!("../../../docs/NATIVE_CONFIG.md"),
            "native-config-inventory",
            "missing native configuration inventory",
        )
        .unwrap();
        for expected in [
            "disposable-layout FILE CAS_MEMBERS ACTION_MEMBERS",
            "disposable-large-layout FILE CAS_MEMBERS ACTION_MEMBERS",
            "disposable-turnover-layout FILE CAS_MEMBERS ACTION_MEMBERS",
            "disposable-owner DIR PORT MAX_BYTES MAX_OBJECTS MAX_PARTS",
            "disposable-bind FILE PORT ACTION_DIR",
            "disposable-actions FILE PORT ACTION_DIR [--turnover MAX_ACTIONS MAX_BYTES]",
            "disposable-edge FILE PORT [--spool DIR]",
            "disposable-edge-capacity FILE [--require-writable]",
            "prepare-member [--large|--disposable|--large-cycle] DIR",
            "pod-cycle-init ROOT POD_UID",
            "pod-cycle-owner ROOT POD_UID PIN PORT",
        ] {
            assert!(matches(&config["usageCommands"], expected), "{expected}");
        }
        scan.guide(doc, DOC);
        assert!(scan.errors.is_empty(), "{:?}", scan.errors);
        for id in [
            "disposable-init",
            "disposable-router",
            "disposable-capacity",
            "disposable-replace",
            "disposable-turnover-layout",
            "disposable-owner",
            "disposable-edge-capacity",
            "prepare-member",
        ] {
            assert!(scan.documented.contains(id), "{id}");
        }
        scan.shell(
            "prepare-member DIR\n\
             prepare-member --large DIR\n\
             prepare-member --disposable DIR\n\
             prepare-member --large-cycle DIR",
            DOC,
        );
        assert!(scan.errors.is_empty(), "{:?}", scan.errors);
        assert!(GUIDES.contains(&DISPOSABLE_CYCLE_GUIDE));
        let cycle = include_str!("../../../docs/DISPOSABLE_CYCLE.md");
        scan.documented.clear();
        scan.guide(cycle, DISPOSABLE_CYCLE_GUIDE);
        assert!(scan.errors.is_empty(), "{:?}", scan.errors);
        for id in [
            "prepare-member",
            "pod-cycle-init",
            "pod-cycle-owner",
            "pod-cycle-direct-owner",
            "disposable-turnover-layout",
            "disposable-live-edge",
            "disposable-live-capacity",
        ] {
            assert!(scan.documented.contains(id), "{id}");
        }
        for (line, expected) in [
            ("pod-cycle-direct-owner CONTROL MEDIA UID PORT", None),
            (
                "pod-cycle-direct-owner CONTROL MEDIA UID PORT --consume-authorized",
                None,
            ),
            (
                "pod-cycle-direct-owner CONTROL MEDIA UID PORT --unknown",
                Some("unsupported pod-cycle-direct-owner option"),
            ),
            (
                "pod-cycle-direct-owner CONTROL MEDIA UID --consume-authorized",
                Some("unsupported pod-cycle-direct-owner option"),
            ),
            (
                "pod-cycle-direct-owner --consume-authorized CONTROL MEDIA UID PORT",
                Some("unsupported pod-cycle-direct-owner option"),
            ),
            (
                "pod-cycle-direct-owner CONTROL MEDIA UID PORT --consume-authorized extra",
                Some("extra arguments for pod-cycle-direct-owner: got 7, max 6"),
            ),
        ] {
            let mut direct = Scan {
                root: scan.root,
                forms: scan.forms,
                usage: scan.usage,
                documented: BTreeSet::new(),
                errors: Vec::new(),
            };
            direct.invocation(
                &line.split_whitespace().collect::<Vec<_>>(),
                DISPOSABLE_CYCLE_GUIDE,
            );
            assert_eq!(
                direct.errors,
                expected
                    .map(|message| format!("{DISPOSABLE_CYCLE_GUIDE}: {message}"))
                    .into_iter()
                    .collect::<Vec<_>>(),
                "{line}"
            );
        }
        assert!(GUIDES.contains(&DISPOSABLE_LARGE_GUIDE));
        scan.documented.clear();
        scan.guide(
            r#"```sh
FORGE=/absolute/path/to/forge-service
"$FORGE" prepare-member --large "$CAS"
"$FORGE" disposable-large-layout "$MAP" "$CAS_MEMBERS" "$ACTION_MEMBERS"
```

```sh
"$FORGE" disposable-edge "$MAP" 19000 --spool "$SCRATCH"
"$FORGE" prepare-member --large
```"#,
            DISPOSABLE_LARGE_GUIDE,
        );
        for id in [
            "prepare-member",
            "disposable-large-layout",
            "disposable-edge",
        ] {
            assert!(scan.documented.contains(id), "{id}");
        }
        assert_eq!(
            std::mem::take(&mut scan.errors),
            [format!(
                "{DISPOSABLE_LARGE_GUIDE}: invalid prepare-member arguments"
            )],
        );

        assert!(GUIDES.contains(&DISPOSABLE_GUIDE));
        let guide = include_str!("../../../docs/DISPOSABLE_CACHE.md");
        scan.documented.clear();
        scan.guide(guide, DISPOSABLE_GUIDE);
        assert!(scan.errors.is_empty(), "{:?}", scan.errors);
        for id in [
            "prepare-member",
            "owner",
            "disposable-init",
            "disposable-router",
            "disposable-capacity",
            "disposable-replace",
        ] {
            assert!(scan.documented.contains(id), "{id}");
        }

        // The executable assignment is in the setup fence. The malformed
        // router invocation must still be checked in the later fence.
        let router = r#""$FORGE" disposable-router "$ROOT/authority" 19000"#;
        assert!(guide.contains(router));
        let malformed = guide.replacen(router, &format!("{router} EXTRA"), 1);
        scan.guide(&malformed, DISPOSABLE_GUIDE);
        assert_eq!(
            std::mem::take(&mut scan.errors),
            [format!(
                "{DISPOSABLE_GUIDE}: extra arguments for disposable-router: got 4, max 3"
            )],
        );

        scan.shell(
            "disposable-actions FILE PORT ACTION_DIR --turnover 65536 1073741824",
            DISPOSABLE_GUIDE,
        );
        assert!(scan.errors.is_empty(), "{:?}", scan.errors);

        for owner_count in 0..=9 {
            scan.shell(
                &format!(
                    "disposable-init ACTION_DIR{}",
                    (1..=owner_count)
                        .map(|port| format!(" {port}"))
                        .collect::<String>()
                ),
                DISPOSABLE_GUIDE,
            );
            assert_eq!(
                std::mem::take(&mut scan.errors).len(),
                usize::from(![1, 2, 4, 8].contains(&owner_count)),
                "owner count {owner_count}",
            );
        }
        scan.shell(
            "forge-service disposable-router ACTION_DIR\n\
             disposable-router ACTION_DIR 0 EXTRA\n\
             disposable-capacity\n\
             disposable-capacity ACTION_DIR EXTRA\n\
             disposable-capacity ACTION_DIR --require-writable EXTRA\n\
             disposable-replace ACTION_DIR 1 HASH 0 OLD\n\
             disposable-replace ACTION_DIR 1 HASH 0 OLD NEW EXTRA\n\
             disposable-layout FILE CAS_MEMBERS\n\
             disposable-layout FILE CAS_MEMBERS ACTION_MEMBERS EXTRA\n\
             disposable-turnover-layout FILE CAS_MEMBERS\n\
             disposable-turnover-layout FILE CAS_MEMBERS ACTION_MEMBERS EXTRA\n\
             disposable-owner DIR PORT MAX_BYTES MAX_OBJECTS\n\
             disposable-owner DIR PORT MAX_BYTES MAX_OBJECTS MAX_PARTS EXTRA\n\
             prepare-member --large-cycle\n\
             prepare-member --disposable\n\
             prepare-member DIR --disposable\n\
             prepare-member --unknown DIR\n\
             prepare-member --large --disposable DIR\n\
             disposable-bind FILE PORT\n\
             disposable-bind FILE PORT ACTION_DIR EXTRA\n\
             disposable-actions FILE PORT\n\
             disposable-actions FILE PORT ACTION_DIR EXTRA\n\
             disposable-actions FILE PORT ACTION_DIR --turnover 1\n\
             disposable-actions FILE PORT ACTION_DIR --other 1 1\n\
             disposable-actions FILE PORT ACTION_DIR --turnover 1 1 EXTRA\n\
             disposable-edge FILE\n\
             disposable-edge FILE PORT EXTRA\n\
             disposable-edge FILE PORT --bogus DIR\n\
             disposable-edge FILE PORT --spool DIR EXTRA\n\
             disposable-edge-capacity\n\
             disposable-edge-capacity FILE --writable\n\
             disposable-edge-capacity FILE --require-writable EXTRA",
            DISPOSABLE_GUIDE,
        );
        assert_eq!(
            scan.errors,
            [
                "missing arguments for disposable-router: got 2, need 3",
                "extra arguments for disposable-router: got 4, max 3",
                "missing arguments for disposable-capacity: got 1, need 2",
                "unsupported disposable-capacity option",
                "extra arguments for disposable-capacity: got 4, max 3",
                "missing arguments for disposable-replace: got 6, need 7",
                "extra arguments for disposable-replace: got 8, max 7",
                "missing arguments for disposable-layout: got 3, need 4",
                "extra arguments for disposable-layout: got 5, max 4",
                "missing arguments for disposable-turnover-layout: got 3, need 4",
                "extra arguments for disposable-turnover-layout: got 5, max 4",
                "missing arguments for disposable-owner: got 5, need 6",
                "extra arguments for disposable-owner: got 7, max 6",
                "invalid prepare-member arguments",
                "invalid prepare-member arguments",
                "invalid prepare-member arguments",
                "invalid prepare-member arguments",
                "extra arguments for prepare-member: got 4, max 3",
                "missing arguments for disposable-bind: got 3, need 4",
                "extra arguments for disposable-bind: got 5, max 4",
                "missing arguments for disposable-actions: got 3, need 4",
                "extra arguments for disposable-actions: got 5, max 4",
                "extra arguments for disposable-actions: got 6, max 4",
                "extra arguments for disposable-actions: got 7, max 4",
                "extra arguments for disposable-actions: got 8, max 4",
                "missing arguments for disposable-edge: got 2, need 3",
                "unsupported argument count for disposable-edge: got 4",
                "unsupported disposable-edge option",
                "extra arguments for disposable-edge: got 6, max 5",
                "missing arguments for disposable-edge-capacity: got 1, need 2",
                "unsupported disposable-edge-capacity option",
                "extra arguments for disposable-edge-capacity: got 4, max 3",
            ]
            .map(|error| format!("{DISPOSABLE_GUIDE}: {error}")),
        );
    }

    #[test]
    fn disposable_growth_checks_exact_cli_and_guide_aliases() {
        assert!(GUIDES.contains(&DISPOSABLE_GROWTH_GUIDE));
        let doc = include_str!("../../../docs/MAINTENANCE_COMMANDS.md");
        let (data, _) = inventory(doc, "maintenance-cli-inventory", "missing inventory").unwrap();
        let (config, _) = inventory(
            include_str!("../../../docs/NATIVE_CONFIG.md"),
            "native-config-inventory",
            "missing native configuration inventory",
        )
        .unwrap();
        let usage = service_usage(include_str!("../../service/src/main.rs")).unwrap();
        let mut scan = Scan {
            root: Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap(),
            forms: list(&data, "forms").unwrap(),
            usage,
            documented: BTreeSet::new(),
            errors: Vec::new(),
        };
        scan.guide(
            include_str!("../../../docs/DISPOSABLE_GROWTH.md"),
            DISPOSABLE_GROWTH_GUIDE,
        );
        assert!(scan.errors.is_empty(), "{:?}", scan.errors);
        for (expected, required, max) in [
            ("disposable-live-init FILE ROOT", 3, 3),
            (
                "disposable-live-prepare FILE ROOT PORT=PIN[,PORT=PIN...]",
                4,
                4,
            ),
            ("disposable-live-activate FILE ROOT STAGE_SHA256", 4, 4),
            ("disposable-live-status FILE ROOT [--roster]", 3, 4),
            (
                "disposable-live-capacity FILE ROOT [--require-writable]",
                3,
                4,
            ),
        ] {
            assert!(usage.split(" | ").any(|command| command == expected));
            assert!(matches(&config["usageCommands"], expected), "{expected}");
            let mut words: Vec<_> = expected.split_ascii_whitespace().collect();
            let id = words[0];
            assert!(scan.documented.contains(id), "{id}");
            if max > required {
                *words.last_mut().unwrap() = if id == "disposable-live-status" {
                    "--roster"
                } else {
                    "--require-writable"
                };
            }
            let accepted = words.join(" ");
            let missing = words[..required - 1].join(" ");
            let fixture = format!(
                r#"```sh
FORGE=/absolute/path/to/forge-service
"$FORGE" {accepted}
```

```sh
FORGE=/another/path/to/forge-service
"${{FORGE}}" {accepted} EXTRA
```

```sh
"$FORGE" {missing}
```"#
            );
            scan.guide(&fixture, DISPOSABLE_GROWTH_GUIDE);
            assert_eq!(
                std::mem::take(&mut scan.errors),
                [
                    format!(
                        "{DISPOSABLE_GROWTH_GUIDE}: extra arguments for {id}: got {}, max {max}",
                        max + 1,
                    ),
                    format!(
                        "{DISPOSABLE_GROWTH_GUIDE}: missing arguments for {id}: got {}, need {required}",
                        required - 1,
                    ),
                ],
            );
        }

        let page = "disposable-live-capacity FILE ROOT --page HEAD START_SLOT";
        assert!(usage.split(" | ").any(|command| command == page));
        assert!(matches(&config["usageCommands"], page));
        let words: Vec<_> = page.split_ascii_whitespace().collect();
        assert_eq!(
            form(scan.forms, &words).unwrap()["id"],
            "disposable-live-capacity-page"
        );
        assert!(scan.documented.contains("disposable-live-capacity-page"));
        scan.shell(
            r#""$FORGE" disposable-live-capacity FILE ROOT --page HEAD
"$FORGE" disposable-live-capacity FILE ROOT --page HEAD 0 --require-writable"#,
            DISPOSABLE_GROWTH_GUIDE,
        );
        assert_eq!(
            std::mem::take(&mut scan.errors),
            [
                format!(
                    "{DISPOSABLE_GROWTH_GUIDE}: missing arguments for disposable-live-capacity-page: got 5, need 6"
                ),
                format!(
                    "{DISPOSABLE_GROWTH_GUIDE}: extra arguments for disposable-live-capacity-page: got 7, max 6"
                ),
            ],
        );

        scan.shell(
            r#""$FORGE" disposable-live-capacity FILE ROOT
"$FORGE" disposable-live-capacity FILE ROOT --writable
"$FORGE" disposable-live-status FILE ROOT --rosters"#,
            DISPOSABLE_GROWTH_GUIDE,
        );
        assert_eq!(
            scan.errors,
            [
                format!("{DISPOSABLE_GROWTH_GUIDE}: unsupported disposable-live-capacity option"),
                format!("{DISPOSABLE_GROWTH_GUIDE}: unsupported disposable-live-status option")
            ],
        );
    }

    #[test]
    fn disposable_live_edge_checks_spool_and_fleet_options() {
        let doc = include_str!("../../../docs/MAINTENANCE_COMMANDS.md");
        let (data, _) = inventory(doc, "maintenance-cli-inventory", "missing inventory").unwrap();
        let (config, _) = inventory(
            include_str!("../../../docs/NATIVE_CONFIG.md"),
            "native-config-inventory",
            "missing native configuration inventory",
        )
        .unwrap();
        let usage = service_usage(include_str!("../../service/src/main.rs")).unwrap();
        let expected = "disposable-live-edge FILE ROOT PORT [--fleet FLEET_SHA256] [--spool DIR]";
        assert!(usage.split(" | ").any(|command| command == expected));
        assert!(matches(&config["usageCommands"], expected));

        let forms = list(&data, "forms").unwrap();
        let mut scan = Scan {
            root: Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap(),
            forms,
            usage,
            documented: BTreeSet::new(),
            errors: Vec::new(),
        };
        let edge = form(forms, &["disposable-live-edge", "FILE", "ROOT", "PORT"]).unwrap();
        assert_eq!(edge["usage"], expected);
        scan.guide(doc, DOC);
        assert!(scan.errors.is_empty(), "{:?}", scan.errors);
        assert!(scan.documented.contains("disposable-live-edge"));

        for suffix in [
            "",
            " --fleet FLEET_SHA256",
            " --spool DIR",
            " --fleet FLEET_SHA256 --spool DIR",
        ] {
            let fixture = format!(
                r#"```sh
FORGE=/absolute/path/to/forge-service
"$FORGE" disposable-live-edge FILE ROOT PORT{suffix}
```"#
            );
            scan.guide(&fixture, DISPOSABLE_GROWTH_GUIDE);
            assert!(scan.errors.is_empty(), "{fixture}: {:?}", scan.errors);
        }
        for (tail, error) in [
            (
                "FILE ROOT",
                "missing arguments for disposable-live-edge: got 3, need 4",
            ),
            (
                "FILE ROOT PORT --fleet",
                "unsupported argument count for disposable-live-edge: got 5",
            ),
            (
                "FILE ROOT PORT --spool",
                "unsupported argument count for disposable-live-edge: got 5",
            ),
            (
                "FILE ROOT PORT --group FLEET_SHA256",
                "unsupported disposable-live-edge option",
            ),
            (
                "FILE ROOT PORT --fleet FLEET_SHA256 --spool",
                "unsupported argument count for disposable-live-edge: got 7",
            ),
            (
                "FILE ROOT PORT --spool DIR --fleet FLEET_SHA256",
                "unsupported disposable-live-edge option",
            ),
            (
                "FILE ROOT PORT --spool DIR --spool OTHER",
                "unsupported disposable-live-edge option",
            ),
            (
                "FILE ROOT PORT --fleet FLEET_SHA256 --fleet OTHER",
                "unsupported disposable-live-edge option",
            ),
            (
                "FILE ROOT PORT --fleet FLEET_SHA256 --scratch DIR",
                "unsupported disposable-live-edge option",
            ),
            (
                "FILE ROOT PORT --fleet FLEET_SHA256 --spool DIR EXTRA",
                "extra arguments for disposable-live-edge: got 9, max 8",
            ),
        ] {
            scan.shell(
                &format!("disposable-live-edge {tail}"),
                DISPOSABLE_GROWTH_GUIDE,
            );
            assert_eq!(
                std::mem::take(&mut scan.errors),
                [format!("{DISPOSABLE_GROWTH_GUIDE}: {error}")],
                "{tail}",
            );
        }
    }

    #[test]
    fn disposable_rolling_checks_cli_and_fenced_receipts() {
        let doc = include_str!("../../../docs/MAINTENANCE_COMMANDS.md");
        let (data, _) = inventory(doc, "maintenance-cli-inventory", "missing inventory").unwrap();
        let usage = service_usage(include_str!("../../service/src/main.rs")).unwrap();
        let mut scan = Scan {
            root: Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap(),
            forms: list(&data, "forms").unwrap(),
            usage,
            documented: BTreeSet::new(),
            errors: Vec::new(),
        };
        scan.guide(
            include_str!("../../../docs/OWNER_ROTATION.md"),
            DISPOSABLE_ROLLING_GUIDE,
        );
        assert!(scan.errors.is_empty(), "{:?}", scan.errors);
        for (id, expected) in [
            (
                "disposable-live-forecast",
                "disposable-live-forecast FILE HEAD WIDTHS ROOT ROOT [ROOT ...]",
            ),
            (
                "disposable-live-check-destinations",
                "disposable-live-check-destinations FILE ROOT HEAD ADDITIONS",
            ),
            (
                "disposable-live-init-rolling",
                "disposable-live-init FILE ROOT --rolling COUNT",
            ),
            (
                "disposable-live-prepare-rolling",
                "disposable-live-prepare FILE ROOT HEAD ADDITIONS REPORT...",
            ),
            (
                "disposable-live-replace",
                "disposable-live-replace FILE ROOT HEAD SLOT OLD_PIN PORT=PIN REPORT...",
            ),
        ] {
            assert!(scan.documented.contains(id), "{id}");
            assert!(
                usage.split(" | ").any(|command| command == expected),
                "{expected}"
            );
        }

        scan.shell(
            "disposable-live-activate MAP ROOT HEAD A B --finish-fenced HEAD",
            DISPOSABLE_ROLLING_GUIDE,
        );
        assert!(scan.errors.is_empty(), "{:?}", scan.errors);
        scan.shell(
            r#"EXPAND=./rolling-expand
"$EXPAND" converge-status "$FORGE" "$MAP" "$ORIGINAL_HEAD" "$DESIRED" "$OP" "$ROOT_A" "$ROOT_B"
"$FORGE" disposable-live-status MAP ROOT --roster
"$FORGE" disposable-live-status MAP ROOT --rosters"#,
            DISPOSABLE_ROLLING_GUIDE,
        );
        assert_eq!(
            std::mem::take(&mut scan.errors),
            [format!(
                "{DISPOSABLE_ROLLING_GUIDE}: unsupported disposable-live-status option"
            )]
        );
        scan.shell(
            r#"EXPAND=./rolling-expand
"$EXPAND" converge --check-tail "$FORGE" MAP HEAD DESIRED OP A B; "$FORGE" disposable-live-check-destinations MAP ROOT HEAD
disposable-live-check-destinations MAP ROOT HEAD ADDITIONS"#,
            DISPOSABLE_ROLLING_GUIDE,
        );
        assert_eq!(
            std::mem::take(&mut scan.errors),
            [format!(
                "{DISPOSABLE_ROLLING_GUIDE}: missing arguments for disposable-live-check-destinations: got 4, need 5"
            )]
        );
        for invalid in [
            "rolling-expand converge-status --check-tail forge-service MAP HEAD DESIRED OP A B",
            "rolling-expand --check-tail converge forge-service MAP HEAD DESIRED OP A B",
            "rolling-expand converge --check-tail --check-tail forge-service MAP HEAD DESIRED OP A B",
            "disposable-live-check-destinations MAP ROOT HEAD ADDITIONS --finish-fenced",
            "disposable-live-check-destinations MAP ROOT HEAD --check-tail",
            "disposable-live-forecast MAP HEAD 16,19 A",
            "disposable-live-forecast MAP HEAD 16,19 A B C D E F G H I",
            "disposable-live-init MAP ROOT --rolling",
            "disposable-live-prepare MAP ROOT HEAD ADDITIONS A",
            "disposable-live-replace MAP ROOT HEAD SLOT OLD NEW A",
            "disposable-live-replace MAP ROOT HEAD SLOT OLD NEW A B --finish-fenced HEAD",
            "disposable-live-activate MAP ROOT HEAD A --finish-fenced HEAD B",
            "disposable-live-activate MAP ROOT HEAD A B --finish-fenced",
        ] {
            scan.shell(invalid, DISPOSABLE_ROLLING_GUIDE);
            assert_eq!(std::mem::take(&mut scan.errors).len(), 1, "{invalid}");
        }
    }

    #[test]
    fn disposable_fleet_checks_flags_and_receipt_counts() {
        let doc = include_str!("../../../docs/MAINTENANCE_COMMANDS.md");
        let (data, _) = inventory(doc, "maintenance-cli-inventory", "missing inventory").unwrap();
        let (config, _) = inventory(
            include_str!("../../../docs/NATIVE_CONFIG.md"),
            "native-config-inventory",
            "missing native configuration inventory",
        )
        .unwrap();
        let forms = list(&data, "forms").unwrap();
        let mut scan = Scan {
            root: Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap(),
            forms,
            usage: "",
            documented: BTreeSet::new(),
            errors: Vec::new(),
        };
        scan.guide(doc, DOC);
        assert!(scan.errors.is_empty(), "{:?}", scan.errors);
        for (id, usage) in [
            (
                "disposable-live-init-fleet",
                "disposable-live-init FILE ROOT --fleet COUNT",
            ),
            (
                "disposable-live-bind",
                "disposable-live-bind FILE ROOT ROOT_IDS",
            ),
            ("disposable-live-id", "disposable-live-id FILE ROOT"),
            (
                "disposable-live-activate-fleet",
                "disposable-live-activate FILE ROOT STAGE_SHA256 RECEIPT...",
            ),
            (
                "disposable-live-verify",
                "disposable-live-verify FILE ROOT STAGE_SHA256 RECEIPT...",
            ),
        ] {
            assert!(scan.documented.contains(id), "{id}");
            assert!(matches(&config["usageCommands"], usage), "{usage}");
            assert!(
                forms
                    .iter()
                    .any(|form| form["id"] == id && form["usage"] == usage)
            );
        }

        scan.shell(
            "disposable-live-init FILE ROOT --fleet
             disposable-live-init FILE ROOT --group 2
             disposable-live-bind FILE ROOT
             disposable-live-bind FILE ROOT ROOT_IDS EXTRA
             disposable-live-id FILE
             disposable-live-id FILE ROOT EXTRA",
            DISPOSABLE_GROWTH_GUIDE,
        );
        assert_eq!(
            std::mem::take(&mut scan.errors),
            [
                "missing arguments for disposable-live-init-fleet: got 4, need 5",
                "unsupported disposable-live-init-fleet option",
                "missing arguments for disposable-live-bind: got 3, need 4",
                "extra arguments for disposable-live-bind: got 5, max 4",
                "missing arguments for disposable-live-id: got 2, need 3",
                "extra arguments for disposable-live-id: got 4, max 3",
            ]
            .map(|error| format!("{DISPOSABLE_GROWTH_GUIDE}: {error}")),
        );
        for verb in ["disposable-live-activate", "disposable-live-verify"] {
            for receipts in 0..=9 {
                let command = format!(
                    "{verb} FILE ROOT STAGE_SHA256{}",
                    " RECEIPT".repeat(receipts)
                );
                scan.shell(&command, DISPOSABLE_GROWTH_GUIDE);
                let valid = (2..=8).contains(&receipts)
                    || (verb == "disposable-live-activate" && receipts == 0);
                assert_eq!(
                    std::mem::take(&mut scan.errors).len(),
                    usize::from(!valid),
                    "{command}",
                );
            }
        }
    }

    #[test]
    fn selects_full_usage_after_launcher_specific_error() {
        let launcher = "local-cluster DIR PORT OWNER_PORT1 OWNER_PORT2 OWNER_PORT3";
        let full = format!("DIR PORT | {launcher} | check");
        let launcher_error = format!(r#""usage: forge-service {launcher}""#);
        let source = format!("{launcher_error}\n\"usage: forge-service {full}\"");
        assert_eq!(service_usage(&source), Some(full.as_str()));
        assert_eq!(service_usage(&launcher_error), None);
    }

    #[test]
    fn report_redirection_preserves_following_arguments_and_quoted_words() {
        assert_eq!(
            tokenize("economics window.json --html > report.html extra"),
            ["economics", "window.json", "--html", "extra"]
        );
        assert_eq!(
            tokenize(r#"economics compare ">" candidate --html > "$REPORT""#),
            ["economics", "compare", ">", "candidate", "--html"]
        );
        assert_eq!(
            tokenize("economics input > out; forge-service explain previous current"),
            [
                "economics",
                "input",
                "forge-service",
                "explain",
                "previous",
                "current"
            ]
        );
    }

    #[test]
    fn explain_inventory_checks_exact_usage_and_documented_arity() {
        let (data, _) = inventory(
            include_str!("../../../docs/MAINTENANCE_COMMANDS.md"),
            "maintenance-cli-inventory",
            "missing machine-readable CLI inventory",
        )
        .unwrap();
        let forms = list(&data, "forms").unwrap();
        let expected = "explain BEFORE.json AFTER.json";
        let usage = service_usage(include_str!("../../service/src/main.rs")).unwrap();
        let entry = form(forms, &["explain", "before", "after"]).unwrap();
        assert_eq!(entry["usage"], expected);
        assert!(usage.split(" | ").any(|command| command == expected));

        let mut scan = Scan {
            root: Path::new(env!("CARGO_MANIFEST_DIR")),
            forms,
            usage,
            documented: BTreeSet::new(),
            errors: Vec::new(),
        };
        scan.shell(
            "forge-service explain before.json after.json",
            "build guide",
        );
        assert!(scan.errors.is_empty());
        assert_eq!(scan.documented, ["explain"].into());
        scan.shell(
            "explain before.json\nforge-service explain before.json after.json extra.json",
            "build guide",
        );
        assert_eq!(
            scan.errors,
            [
                "build guide: missing arguments for explain: got 2, need 3",
                "build guide: extra arguments for explain: got 4, max 3",
            ]
        );
    }

    #[test]
    fn quorum_pool_checks_the_operator_form_and_rejects_stale_examples() {
        let (data, _) = inventory(
            include_str!("../../../docs/MAINTENANCE_COMMANDS.md"),
            "maintenance-cli-inventory",
            "missing machine-readable CLI inventory",
        )
        .unwrap();
        let forms = list(&data, "forms").unwrap();
        let usage = service_usage(include_str!("../../service/src/main.rs")).unwrap();
        let expected = "quorum-pool CONFIG PORT";
        assert!(usage.split(" | ").any(|command| command == expected));
        let entry = form(forms, &["quorum-pool", "config", "19000"]).unwrap();
        assert_eq!(entry["usage"], expected);
        assert!(!forms.iter().any(|form| named(form, "quorum-pool-worker")));

        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .canonicalize()
            .unwrap();
        let mut scan = Scan {
            root: &root,
            forms,
            usage,
            documented: BTreeSet::new(),
            errors: Vec::new(),
        };
        assert!(GUIDES.contains(&"docs/QUORUM_POOL.md"));
        scan.guide(
            include_str!("../../../docs/QUORUM_POOL.md"),
            "docs/QUORUM_POOL.md",
        );
        assert!(scan.errors.is_empty(), "{:?}", scan.errors);
        assert!(scan.documented.contains("quorum-pool"));

        scan.guide(
            r#"Use `quorum-pool CONFIG`.

```sh
FORGE=native/service/target/release/forge-service
FORGE_MIRROR_ACKS=2 "$FORGE" quorum-pool "$CONFIG" 19000 extra
./forge-service quorum-pool-worker parent config 19000 inode pin
```"#,
            "stale pool guide",
        );
        assert_eq!(
            scan.errors,
            [
                "stale pool guide: extra arguments for quorum-pool: got 4, max 3",
                "stale pool guide: unknown forge-service command quorum-pool-worker",
                "stale pool guide: missing arguments for quorum-pool: got 2, need 3",
            ]
        );
    }

    #[test]
    fn quorum_summary_checks_the_guide_and_exact_arity() {
        let (data, _) = inventory(
            include_str!("../../../docs/MAINTENANCE_COMMANDS.md"),
            "maintenance-cli-inventory",
            "missing machine-readable CLI inventory",
        )
        .unwrap();
        let usage = service_usage(include_str!("../../service/src/main.rs")).unwrap();
        assert!(
            usage
                .split(" | ")
                .any(|form| form == "quorum-summary CONFIG")
        );

        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .canonicalize()
            .unwrap();
        let guide = "docs/QUORUM_CAPACITY.md";
        assert!(GUIDES.contains(&guide));
        let mut scan = Scan {
            root: &root,
            forms: list(&data, "forms").unwrap(),
            usage,
            documented: BTreeSet::new(),
            errors: Vec::new(),
        };
        scan.guide(include_str!("../../../docs/QUORUM_CAPACITY.md"), guide);
        assert!(scan.errors.is_empty(), "{:?}", scan.errors);
        assert!(scan.documented.contains("quorum-summary"));
        scan.shell(
            "forge-service quorum-summary\nquorum-summary CONFIG EXTRA",
            guide,
        );
        assert_eq!(
            scan.errors,
            [
                "docs/QUORUM_CAPACITY.md: missing arguments for quorum-summary: got 1, need 2",
                "docs/QUORUM_CAPACITY.md: extra arguments for quorum-summary: got 3, max 2",
            ],
        );
    }

    #[test]
    fn action_pressure_checks_all_modes_usage_arity_and_guide() {
        let doc = include_str!("../../../docs/MAINTENANCE_COMMANDS.md");
        let (data, _) = inventory(doc, "maintenance-cli-inventory", "missing inventory").unwrap();
        let forms = list(&data, "forms").unwrap();
        let usage = service_usage(include_str!("../../service/src/main.rs")).unwrap();
        let command = "quorum-action-pressure";
        let expected =
            "quorum-action-pressure preview/once/watch CONFIG GENERATION PLACEMENT_REVISION";
        assert!(usage.split(" | ").any(|form| form == expected));
        let (config, _) = inventory(
            include_str!("../../../docs/NATIVE_CONFIG.md"),
            "native-config-inventory",
            "missing configuration inventory",
        )
        .unwrap();
        assert!(matches(&config["usageCommands"], expected));
        assert_eq!(forms.iter().filter(|form| named(form, command)).count(), 3);
        assert!(GUIDES.contains(&ACTION_PRESSURE_GUIDE));

        let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        let mut scan = Scan {
            root,
            forms,
            usage,
            documented: BTreeSet::new(),
            errors: Vec::new(),
        };
        scan.guide(
            include_str!("../../../docs/LARGE_ACTION_PRESSURE.md"),
            ACTION_PRESSURE_GUIDE,
        );
        assert!(scan.errors.is_empty(), "{:?}", scan.errors);
        for mode in ["preview", "once", "watch"] {
            let id = format!("{command}-{mode}");
            let entry = form(forms, &[command, mode]).unwrap();
            assert_eq!(entry["id"], id);
            assert_eq!(entry["prefix"], json!([command, mode]));
            assert_eq!(entry["usage"], expected);
            assert_eq!(
                (entry["minArgs"].as_u64(), entry["maxArgs"].as_u64()),
                (Some(5), Some(5))
            );
            assert!(scan.documented.contains(id.as_str()));
            scan.shell(
                &format!("{command} {mode} CONFIG 1\n{command} {mode} CONFIG 1 15 EXTRA"),
                ACTION_PRESSURE_GUIDE,
            );
            assert_eq!(
                std::mem::take(&mut scan.errors),
                [
                    format!("{ACTION_PRESSURE_GUIDE}: missing arguments for {id}: got 4, need 5"),
                    format!("{ACTION_PRESSURE_GUIDE}: extra arguments for {id}: got 6, max 5"),
                ],
            );
        }
        scan.shell(
            r#"env -i FORGE_MIRROR_ACKS=2 "$FORGE" quorum-action-pressure CONFIG watch 1 15"#,
            ACTION_PRESSURE_GUIDE,
        );
        assert_eq!(
            scan.errors,
            ["docs/LARGE_ACTION_PRESSURE.md: stale quorum-action-pressure subcommand CONFIG"],
        );
    }

    #[test]
    fn quorum_replacement_checks_both_operator_forms() {
        let (data, _) = inventory(
            include_str!("../../../docs/MAINTENANCE_COMMANDS.md"),
            "maintenance-cli-inventory",
            "missing machine-readable CLI inventory",
        )
        .unwrap();
        let forms = list(&data, "forms").unwrap();
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .canonicalize()
            .unwrap();
        let guide = "docs/QUORUM_REPLACE.md";
        assert!(GUIDES.contains(&guide));
        let mut scan = Scan {
            root: &root,
            forms,
            usage: "",
            documented: BTreeSet::new(),
            errors: Vec::new(),
        };
        scan.guide(include_str!("../../../docs/QUORUM_REPLACE.md"), guide);
        assert!(scan.errors.is_empty(), "{:?}", scan.errors);
        assert_eq!(
            scan.documented,
            [
                "prepare-member",
                "quorum-capacity",
                "quorum-rebuild",
                "quorum-replace",
                "quorum-status",
            ]
            .into(),
        );

        scan.shell(
            "forge-service quorum-replace CONFIG 1 PORT NEW_PIN\n\
             quorum-replace CONFIG 1 PORT OLD_PIN NEW_PIN EXTRA\n\
             quorum-rebuild CONFIG 2 PORT NEW_PIN\n\
             forge-service quorum-rebuild CONFIG 2 PORT OLD_PIN NEW_PIN 0",
            guide,
        );
        assert_eq!(
            scan.errors,
            [
                "docs/QUORUM_REPLACE.md: missing arguments for quorum-replace: got 5, need 6",
                "docs/QUORUM_REPLACE.md: extra arguments for quorum-replace: got 7, max 6",
                "docs/QUORUM_REPLACE.md: missing arguments for quorum-rebuild: got 5, need 6",
                "docs/QUORUM_REPLACE.md: extra arguments for quorum-rebuild: got 7, max 6",
            ],
        );
    }

    #[test]
    fn quorum_reclaim_examples_require_a_source_pin_cursor_and_directory() {
        let (data, _) = inventory(
            include_str!("../../../docs/MAINTENANCE_COMMANDS.md"),
            "maintenance-cli-inventory",
            "missing machine-readable CLI inventory",
        )
        .unwrap();
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        let guide = "docs/QUORUM_RECLAIM.md";
        assert!(GUIDES.contains(&guide));
        let mut scan = Scan {
            root,
            forms: list(&data, "forms").unwrap(),
            usage: "",
            documented: BTreeSet::new(),
            errors: Vec::new(),
        };
        scan.guide(include_str!("../../../docs/QUORUM_RECLAIM.md"), guide);
        assert!(scan.errors.is_empty(), "{:?}", scan.errors);
        assert!(scan.documented.contains("quorum-reclaim"));
        scan.shell(
            "forge-service quorum-reclaim preview CONFIG 2 PORT PIN 8 2 -\n\
             quorum-reclaim apply CONFIG 2 PORT PIN 8 2 - OWNER_DIR EXTRA",
            guide,
        );
        assert_eq!(
            scan.errors,
            [
                "docs/QUORUM_RECLAIM.md: missing arguments for quorum-reclaim: got 9, need 10",
                "docs/QUORUM_RECLAIM.md: extra arguments for quorum-reclaim: got 11, max 10",
            ]
        );
    }

    #[test]
    fn turnover_command_examples_require_complete_bounded_groups() {
        let doc = include_str!("../../../docs/MAINTENANCE_COMMANDS.md");
        let (data, _) = inventory(doc, "maintenance-cli-inventory", "missing inventory").unwrap();
        let usage = service_usage(include_str!("../../service/src/main.rs")).unwrap();
        assert!(usage.split(" | ").any(|form| {
            form == "quorum-large-sweep CONFIG GENERATION REVISION PORT DIRECTORY HASH SIZE ..."
        }));
        let guide = "docs/QUORUM_TURNOVER.md";
        assert!(GUIDES.contains(&guide));
        let forms = list(&data, "forms").unwrap();
        let root = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join("..")
            .canonicalize()
            .unwrap();
        let mut scan = Scan {
            root: &root,
            forms,
            usage,
            documented: BTreeSet::new(),
            errors: Vec::new(),
        };
        scan.validate("native/service/src/main.rs", usage).unwrap();
        scan.guide(doc, DOC);
        scan.guide(include_str!("../../../docs/QUORUM_TURNOVER.md"), guide);
        for id in [
            "quorum-turnover-enable",
            "quorum-turnover-protect",
            "quorum-turnover-candidates",
            "quorum-turnover-plan",
            "quorum-turnover-mark",
            "quorum-turnover-cancel",
            "quorum-turnover-retire",
            "quorum-sweep",
            "quorum-large-sweep",
        ] {
            assert!(scan.documented.contains(id), "{id}");
            assert!(
                forms.iter().any(|form| {
                    form["id"] == id
                        && list(form, "evidence")
                            .unwrap()
                            .iter()
                            .any(|evidence| !field(evidence, "text").unwrap().trim().is_empty())
                }),
                "{id}"
            );
        }

        for (head, group) in [
            ("quorum-turnover mark CONFIG 1 15", " HASH SIZE CREATED"),
            ("quorum-sweep CONFIG 1 15 PORT DIRECTORY", " HASH SIZE"),
            (
                "quorum-large-sweep CONFIG 1 15 PORT DIRECTORY",
                " HASH SIZE",
            ),
        ] {
            for count in 1..=16 {
                scan.shell(&format!("{head}{}", group.repeat(count)), guide);
            }
        }
        scan.shell(
            "quorum-turnover candidates CONFIG 1\n\
             forge-service quorum-turnover candidates CONFIG 16\n\
             forge-service quorum-turnover plan CONFIG 16",
            guide,
        );
        assert!(scan.errors.is_empty(), "{:?}", scan.errors);

        scan.shell(
            "quorum-turnover enable CONFIG 1\n\
             quorum-turnover protect CONFIG 1\n\
             quorum-turnover protect CONFIG 1 15 60\n\
             quorum-turnover candidates CONFIG\n\
             quorum-turnover plan CONFIG\n\
             quorum-turnover plan CONFIG 16 EXTRA\n\
             forge-service quorum-turnover candidates CONFIG 16 EXTRA\n\
             quorum-turnover retire CONFIG 1 15 HASH SIZE CREATED\n\
             quorum-turnover old CONFIG 1 15\n\
             quorum-turnover mark CONFIG 1 15\n\
             quorum-turnover mark CONFIG 1 15 H1 N1 C1 H2 N2\n\
             quorum-sweep CONFIG 1 15 PORT DIRECTORY\n\
             quorum-sweep CONFIG 1 15 PORT DIRECTORY H1 N1 H2\n\
             quorum-large-sweep CONFIG 1 15 PORT DIRECTORY\n\
             forge-service quorum-large-sweep CONFIG 1 15 PORT DIRECTORY H1 N1 H2",
            guide,
        );
        scan.shell(
            &format!(
                "quorum-turnover mark CONFIG 1 15{}\nquorum-sweep CONFIG 1 15 PORT DIRECTORY{}\nquorum-large-sweep CONFIG 1 15 PORT DIRECTORY{}",
                " HASH SIZE CREATED".repeat(17),
                " HASH SIZE".repeat(17),
                " HASH SIZE".repeat(17),
            ),
            guide,
        );
        assert_eq!(
            scan.errors,
            [
                "missing arguments for quorum-turnover-enable: got 4, need 5",
                "missing arguments for quorum-turnover-protect: got 4, need 5",
                "extra arguments for quorum-turnover-protect: got 6, max 5",
                "missing arguments for quorum-turnover-candidates: got 3, need 4",
                "missing arguments for quorum-turnover-plan: got 3, need 4",
                "extra arguments for quorum-turnover-plan: got 5, max 4",
                "extra arguments for quorum-turnover-candidates: got 5, max 4",
                "extra arguments for quorum-turnover-retire: got 8, max 5",
                "stale quorum-turnover subcommand old",
                "missing arguments for quorum-turnover-mark: got 5, need 8",
                "incomplete group of 3 arguments for quorum-turnover-mark",
                "missing arguments for quorum-sweep: got 6, need 8",
                "incomplete group of 2 arguments for quorum-sweep",
                "missing arguments for quorum-large-sweep: got 6, need 8",
                "incomplete group of 2 arguments for quorum-large-sweep",
                "extra arguments for quorum-turnover-mark: got 56, max 53",
                "extra arguments for quorum-sweep: got 40, max 38",
                "extra arguments for quorum-large-sweep: got 40, max 38",
            ]
            .map(|error| format!("{guide}: {error}"))
        );
    }

    #[test]
    fn turnover_verbs_remain_reserved_without_inventory_or_usage() {
        let mut scan = Scan {
            root: Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap(),
            forms: &[],
            usage: "",
            documented: BTreeSet::new(),
            errors: Vec::new(),
        };
        scan.shell(
            "quorum-turnover enable CONFIG 1 15\n\
             quorum-sweep CONFIG 1 16 PORT DIRECTORY HASH SIZE\n\
             quorum-large-sweep CONFIG 1 16 PORT DIRECTORY HASH SIZE",
            DOC,
        );
        assert_eq!(
            scan.errors,
            [
                "docs/MAINTENANCE_COMMANDS.md: unknown forge-service command quorum-turnover",
                "docs/MAINTENANCE_COMMANDS.md: unknown forge-service command quorum-sweep",
                "docs/MAINTENANCE_COMMANDS.md: unknown forge-service command quorum-large-sweep",
            ],
        );
    }

    #[test]
    fn large_turnover_checks_the_receipt_guide_and_rejects_stale_syntax() {
        let doc = include_str!("../../../docs/MAINTENANCE_COMMANDS.md");
        let (data, _) = inventory(doc, "maintenance-cli-inventory", "missing inventory").unwrap();
        let forms = list(&data, "forms").unwrap();
        let usage = service_usage(include_str!("../../service/src/main.rs")).unwrap();
        let command = "quorum-large-turnover";
        let preview = "quorum-large-turnover candidates/plan CONFIG LIMIT";
        let mutation = "quorum-large-turnover protect/mark/cancel/retire CONFIG GENERATION REVISION [HASH SIZE CREATED ...]";
        for expected in [preview, mutation] {
            assert!(usage.split(" | ").any(|form| form == expected));
        }

        let guide = RECEIPT_PRESSURE_GUIDE;
        let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
        let mut scan = Scan {
            root,
            forms,
            usage,
            documented: BTreeSet::new(),
            errors: Vec::new(),
        };
        assert!(GUIDES.contains(&guide));
        scan.guide(&read(&root.join(guide)).unwrap(), guide);
        assert!(scan.errors.is_empty(), "{:?}", scan.errors);
        assert_eq!(forms.iter().filter(|form| named(form, command)).count(), 6);
        for (mode, usage, min, max, group) in [
            ("protect", mutation, 5, 5, None),
            ("candidates", preview, 4, 4, None),
            ("plan", preview, 4, 4, None),
            ("mark", mutation, 8, 53, Some(3)),
            ("retire", mutation, 5, 5, None),
            ("cancel", mutation, 5, 5, None),
        ] {
            let id = format!("{command}-{mode}");
            let entry = form(forms, &[command, mode]).unwrap();
            assert_eq!(entry["id"], id);
            assert_eq!(entry["prefix"], json!([command, mode]));
            assert_eq!(entry["usage"], usage);
            assert_eq!(entry["minArgs"].as_u64(), Some(min));
            assert_eq!(entry["maxArgs"].as_u64(), Some(max));
            assert_eq!(entry["argGroupSize"].as_u64(), group);
            assert!(scan.documented.contains(id.as_str()), "{id}");
        }
        for count in 1..=16 {
            scan.shell(
                &format!(
                    "{command} mark CONFIG 1 15{}",
                    " HASH SIZE CREATED".repeat(count)
                ),
                guide,
            );
        }
        assert!(scan.errors.is_empty(), "{:?}", scan.errors);

        scan.shell(
            r#""$service" quorum-large-turnover enable CONFIG 1 15
               "$service" quorum-large-turnover sweep CONFIG 1 15
               "$service" quorum-large-turnover protect CONFIG 1 15 60
               "$service" quorum-large-turnover candidates CONFIG
               "$service" quorum-large-turnover plan CONFIG 16 EXTRA
               "$service" quorum-large-turnover mark CONFIG 1 15
               "$service" quorum-large-turnover mark CONFIG 1 15 H1 N1 C1 H2 N2
               "$service" quorum-large-turnover retire CONFIG 1 15 HASH SIZE CREATED
               "$service" quorum-large-turnover cancel CONFIG 1"#,
            guide,
        );
        scan.shell(
            &format!(
                "{command} mark CONFIG 1 15{}",
                " HASH SIZE CREATED".repeat(17)
            ),
            guide,
        );
        assert_eq!(
            std::mem::take(&mut scan.errors),
            [
                "stale quorum-large-turnover subcommand enable",
                "stale quorum-large-turnover subcommand sweep",
                "extra arguments for quorum-large-turnover-protect: got 6, max 5",
                "missing arguments for quorum-large-turnover-candidates: got 3, need 4",
                "extra arguments for quorum-large-turnover-plan: got 5, max 4",
                "missing arguments for quorum-large-turnover-mark: got 5, need 8",
                "incomplete group of 3 arguments for quorum-large-turnover-mark",
                "extra arguments for quorum-large-turnover-retire: got 8, max 5",
                "missing arguments for quorum-large-turnover-cancel: got 4, need 5",
                "extra arguments for quorum-large-turnover-mark: got 56, max 53",
            ]
            .map(|error| format!("{guide}: {error}"))
        );

        scan.forms = &[];
        scan.usage = "";
        scan.shell("quorum-large-turnover protect CONFIG 1 15", guide);
        assert_eq!(
            scan.errors,
            [format!("{guide}: unknown forge-service command {command}")]
        );
    }

    #[test]
    fn distinguishes_build_targets_and_replay_inputs_from_commands() {
        let mut scan = Scan {
            root: Path::new(env!("CARGO_MANIFEST_DIR")),
            forms: &[],
            usage: "",
            documented: BTreeSet::new(),
            errors: Vec::new(),
        };
        scan.shell(
            r#"service=native/service/target/release/forge-service
               replay=native/service/target/release/examples/rpc-replay
               cargo build --bin forge-service --example rpc-replay
               native/service/target/debug/examples/forge-verify native-inventory-pins "$service"
               FORGE_SHARE_READS=1 "$replay" bursts "$service"
               timeout 10 "$replay" bursts "$service" && timeout 10 "$service" stale-after-replay
               SERVICE_INPUT=./forge-service true
               env FORGE_SHARE_READS=1 "$service" stale
               kubectl exec pod -- forge-service stale
               wrapper --bin ./forge-service stale-noncargo
               if timeout 10 cargo +stable build --bin forge-service; then ./forge-service stale-after-build; fi"#,
            "guide.md",
        );
        assert_eq!(
            scan.errors,
            [
                "guide.md: unknown forge-service command stale-after-replay",
                "guide.md: unknown forge-service command stale",
                "guide.md: unknown forge-service command stale",
                "guide.md: unknown forge-service command stale-noncargo",
                "guide.md: unknown forge-service command stale-after-build",
            ]
        );
    }

    #[test]
    fn rolling_owner_count_recognizes_service_binary_argument() {
        let aliases = BTreeMap::from([("EXPAND", "/fixture/rolling-expand")]);
        assert!(binary_argument(&["$EXPAND", "owner-count"], &aliases));
        assert!(!binary_argument(&["$EXPAND", "unknown"], &aliases));
        assert!(!binary_argument(
            &["/fixture/other", "owner-count"],
            &aliases
        ));
    }

    #[test]
    fn rolling_owner_count_guide_checks_fence_local_aliases_and_real_owner_commands() {
        let forms = [json!({"id":"owner", "default":true, "prefix":[], "minArgs":2, "maxArgs":2})];
        let mut scan = Scan {
            root: Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap(),
            forms: &forms,
            usage: "DIR PORT",
            documented: BTreeSet::new(),
            errors: Vec::new(),
        };
        let guide = include_str!("../../../docs/OWNER_ROTATION.md");
        let count = guide
            .split("## Count verified owners after growth")
            .nth(1)
            .unwrap();
        scan.guide(count, DISPOSABLE_ROLLING_GUIDE);
        assert!(scan.errors.is_empty(), "{:?}", scan.errors);

        scan.guide(
            r#"```sh
EXPAND="$PWD/native/service/target/release/examples/rolling-expand"
"$EXPAND" owner-count "$FORGE" "$MAP" "$HEAD" "$ROOT_A" "$ROOT_B"
"$FORGE" "$OWNER_DIR"
"$FORGE" "$OWNER_DIR" 19101 extra
```

```sh
"$EXPAND" owner-count "$FORGE" "$MAP" "$HEAD" "$ROOT_A" "$ROOT_B"
```"#,
            DISPOSABLE_ROLLING_GUIDE,
        );
        assert_eq!(
            scan.errors,
            [
                "missing arguments for owner: got 1, need 2",
                "extra arguments for owner: got 3, max 2",
                "extra arguments for owner: got 4, max 2",
            ]
            .map(|error| format!("{DISPOSABLE_ROLLING_GUIDE}: {error}")),
        );
    }

    #[test]
    fn checks_wrapped_aliases_and_paths_with_shell_terminators() {
        let forms = [
            json!({"id":"check", "prefix":["check"], "minArgs":1,"maxArgs":1}),
            json!({"id":"scrub", "prefix":["scrub"], "minArgs":6,"maxArgs":6}),
        ];
        let mut scan = Scan {
            root: Path::new(env!("CARGO_MANIFEST_DIR")),
            forms: &forms,
            usage: "",
            documented: BTreeSet::new(),
            errors: Vec::new(),
        };
        scan.shell(
            r#"service=native/service/target/release/forge-service
               timeout -k 2 30 "$service" stale-alias
               if "$service" stale-condition; then :; fi
               timeout -k 2 30 ./forge-service stale-path
               if env FORGE_MIRROR_ACKS=3 "$service" check; then :; fi
               timeout -k 2 30 ./forge-service scrub "$ACTION_DIR" 1 0 128 start | cat"#,
            "guide.md",
        );
        scan.guide("Use `timeout 30 ./forge-service stale-inline`.", "guide.md");
        assert_eq!(
            scan.errors,
            [
                "guide.md: unknown forge-service command stale-alias",
                "guide.md: unknown forge-service command stale-condition",
                "guide.md: unknown forge-service command stale-path",
                "guide.md: unknown forge-service command stale-inline",
            ]
        );
        assert_eq!(scan.documented, ["check", "scrub"].into());
    }

    #[test]
    fn shell_applies_executable_bindings_in_command_order() {
        let mut scan = Scan {
            root: Path::new(env!("CARGO_MANIFEST_DIR")),
            forms: &[],
            usage: "",
            documented: BTreeSet::new(),
            errors: Vec::new(),
        };
        scan.shell(
            r#"
            service=./other
            "$service" ignored
            service=./forge-service
            timeout -k 2 30 "$service" first
            service=./other
            "$service" ignored
            service=./forge-service; "$service" second; service=./other
            "$service" ignored
        "#,
            "guide.md",
        );
        assert_eq!(
            scan.errors,
            [
                "guide.md: unknown forge-service command first",
                "guide.md: unknown forge-service command second",
            ]
        );
    }

    #[test]
    fn recognizes_stale_bare_commands_without_usage_or_inventory_entries() {
        let mut scan = Scan {
            root: Path::new(env!("CARGO_MANIFEST_DIR")),
            forms: &[],
            usage: "DIR PORT | cluster-health ACTION_DIR",
            documented: BTreeSet::new(),
            errors: Vec::new(),
        };
        scan.guide(
            "Read with `scrub ACTION_DIR 1 0 128 start`. Mention `scrub` and `maintenance preview`.\n\n```sh\nscrub ACTION_DIR 1 0 128 start\nquorum-resume CONFIG 1 2 19104,19105,19106 42\nquorum-pool CONFIG PORT\nquorum-replace CONFIG 1 PORT OLD_PIN NEW_PIN\nquorum-rebuild CONFIG 2 PORT NEW_PIN 0\n```",
            "guide.md",
        );
        assert_eq!(
            scan.errors,
            [
                "guide.md: unknown forge-service command scrub",
                "guide.md: unknown forge-service command quorum-resume",
                "guide.md: unknown forge-service command quorum-pool",
                "guide.md: unknown forge-service command quorum-replace",
                "guide.md: unknown forge-service command quorum-rebuild",
                "guide.md: unknown forge-service command scrub",
            ]
        );
    }

    #[test]
    fn finds_stale_forms_short_commands_and_broken_paths() {
        let forms = [
            json!({"id":"reclaim", "prefix":["reclaim"], "modes":["preview","apply"], "minArgs":13,"maxArgs":null}),
            json!({"id":"reconcile","prefix":["reconcile"],"minArgs":6,"maxArgs":6}),
            json!({"id":"maintenance-preview","prefix":["maintenance","preview"],"minArgs":4,"maxArgs":4}),
        ];
        assert!(
            form(&forms, &["maintenance", "wrong"])
                .unwrap_err()
                .contains("stale maintenance")
        );
        assert!(
            form(&forms, &["reclaim", "delete"])
                .unwrap_err()
                .contains("stale reclaim")
        );
        let mut scan = Scan {
            root: Path::new(env!("CARGO_MANIFEST_DIR")),
            forms: &forms,
            usage: "",
            documented: BTreeSet::new(),
            errors: Vec::new(),
        };
        scan.guide(
            "```sh\nservice=native/service/target/release/forge-service\n\"$service\" reconcile A 1 \\\n  0 32\nnode scripts/not-present.mjs\n```\n```json\nforge-service not-a-command\n```\n\n    reclaim preview A 2 9101 8 start OWNER1\n",
            "self-test",
        );
        scan.path("\"$ACTION_DIR\"", "self-test");
        scan.path("native/service/target/release/forge-service", "self-test");
        assert_eq!(scan.errors.len(), 3, "{:?}", scan.errors);
        assert!(
            scan.errors
                .iter()
                .any(|line| line.contains("missing arguments for reconcile"))
        );
        assert!(
            scan.errors
                .iter()
                .any(|line| line.contains("missing arguments for reclaim"))
        );
        assert!(
            scan.errors
                .iter()
                .any(|line| line.contains("broken repository path scripts/not-present.mjs"))
        );
        assert!(!GUIDES.contains(&"docs/VERIFICATION.md"));
    }

    #[test]
    fn live_growth_and_current_restart_are_recognized_from_the_inventory() {
        let forms = [
            json!({"id":"grow-live","prefix":["grow-live"],"minArgs":5,"maxArgs":5}),
            json!({"id":"cluster-current","prefix":["cluster-current"],"minArgs":3,"maxArgs":3}),
        ];
        let mut scan = Scan {
            root: Path::new(env!("CARGO_MANIFEST_DIR")),
            forms: &forms,
            usage: "",
            documented: BTreeSet::new(),
            errors: Vec::new(),
        };
        scan.guide(
            "`cluster-current` restarts a committed layout.\n\n```sh\ngrow-live A 1 2 3,4,5\ncluster-current A 9092\n```\n",
            "live guide",
        );
        assert!(scan.errors.is_empty(), "{:?}", scan.errors);
        assert_eq!(scan.documented, ["cluster-current", "grow-live"].into());

        scan.guide(
            "```sh\ngrow-live A 1 2\ncluster-current A 9092 3,4,5\n```\n",
            "live guide",
        );
        assert_eq!(
            scan.errors,
            [
                "live guide: missing arguments for grow-live: got 4, need 5",
                "live guide: extra arguments for cluster-current: got 4, max 3",
            ]
        );
    }

    #[test]
    fn missing_inventory_form_is_found_from_service_usage() {
        let forms =
            [json!({"id":"cluster-current","prefix":["cluster-current"],"minArgs":3,"maxArgs":3})];
        let mut scan = Scan {
            root: Path::new(env!("CARGO_MANIFEST_DIR")),
            forms: &forms,
            usage: "DIR PORT | grow-live ACTION_DIR GENERATION WEIGHT PORTS | cluster-current ACTION_DIR PORT",
            documented: BTreeSet::new(),
            errors: Vec::new(),
        };
        scan.guide(
            "`grow-live` is also mentioned in prose.\n\n```sh\ngrow-live A 1 2 3,4,5\n```\n",
            "growth guide",
        );
        assert_eq!(
            scan.errors,
            ["growth guide: unknown forge-service command grow-live"]
        );
    }
}
