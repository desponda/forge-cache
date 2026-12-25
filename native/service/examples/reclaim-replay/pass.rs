//! Independent scan and victim oracle for the two legacy timing protocols.
use super::{
    Profile,
    fixture::{Corpus, Files, Sample, Topology, hashes},
    require,
};
use crate::Result;
use serde_json::{Value, json};
use std::{collections::BTreeSet, time::Instant};

const PAGE: usize = 128;

#[derive(Clone, Copy)]
pub(super) enum Strategy {
    Budget(usize),
    OnePage,
    Batch,
}

impl Strategy {
    fn limits(self) -> (usize, usize) {
        match self {
            Self::Budget(n) => (n, 1),
            Self::OnePage => (8, 1),
            Self::Batch => (64, 16),
        }
    }

    fn command(self) -> &'static str {
        if matches!(self, Self::Batch) {
            "reclaim-batch"
        } else {
            "reclaim"
        }
    }

    fn name(self) -> &'static str {
        if matches!(self, Self::Batch) {
            "batch"
        } else {
            "onePage"
        }
    }
}

struct Scan<'a> {
    keys: Vec<&'a str>,
    next_row: usize,
    scanned: usize,
    pages: usize,
    boundary: Option<&'a str>,
}

fn plan<'a>(
    keys: &'a [String],
    moved: &BTreeSet<String>,
    strategy: Strategy,
    from: usize,
) -> Scan<'a> {
    let (victims, max_pages) = strategy.limits();
    let mut row = from;
    let mut pages = 0;
    let mut selected = Vec::new();
    loop {
        let end = (row + PAGE).min(keys.len());
        while row < end && selected.len() < victims {
            let key = &keys[row];
            row += 1;
            if moved.contains(key) {
                selected.push(key.as_str());
            }
        }
        pages += 1;
        if pages == max_pages || row == keys.len() || selected.len() == victims {
            break;
        }
    }
    let boundary = (row < keys.len()).then(|| keys[row - 1].as_str());
    Scan {
        keys: selected,
        next_row: row,
        scanned: row - from,
        pages,
        boundary,
    }
}

fn digest(text: &str) -> bool {
    text.len() == 64
        && text
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

fn report(
    sample: &Sample,
    scan: &Scan<'_>,
    strategy: Strategy,
    port: u16,
    mode: &str,
    bytes: usize,
    scope: Option<&str>,
) -> Result<String> {
    let mut lines = sample.output.lines();
    for hash in &scan.keys {
        let row = format!("digest={hash} size={bytes}");
        require(
            lines.next() == Some(row.as_str()),
            "wrong victim digest, order or logical size",
        )?;
    }
    let mut expected = format!(
        "mode={mode} generation=2 source_port={port} scanned={} victims={} logical_bytes={}",
        scan.scanned,
        scan.keys.len(),
        scan.keys.len() * bytes
    );
    if matches!(strategy, Strategy::Batch) {
        expected.push_str(&format!(
            " pages={} source_audits={}",
            scan.pages,
            usize::from(!scan.keys.is_empty())
        ));
    }
    expected.push_str(" next_cursor=");
    let cursor = lines
        .next()
        .and_then(|line| line.strip_prefix(&expected))
        .ok_or("invalid reclaim summary")?;
    require(lines.next().is_none(), "extra reclaim report data")?;
    if let Some(boundary) = scan.boundary {
        let (actual, key) = cursor.split_once(':').ok_or("missing reclaim scope")?;
        require(
            digest(actual) && key == boundary && scope.is_none_or(|scope| actual == scope),
            "wrong reclaim cursor scope or digest",
        )?;
    } else {
        require(cursor == "done", "reclaim cursor should be exhausted")?;
    }
    Ok(cursor.to_owned())
}

pub(super) struct Pass<'a> {
    topology: &'a Topology<'a>,
    corpus: &'a Corpus,
    source: Vec<String>,
    moved: BTreeSet<String>,
}

pub(super) struct Measurement {
    pub(super) report: Value,
    pub(super) before: Files,
    pub(super) after: Files,
}

impl<'a> Pass<'a> {
    pub(super) fn new(topology: &'a Topology<'a>, corpus: &'a Corpus) -> Self {
        Self {
            topology,
            corpus,
            source: hashes(corpus.source()),
            moved: hashes(&corpus.moved).into_iter().collect(),
        }
    }

    fn call(&self, strategy: Strategy, mode: &str, cursor: &str) -> Result<Sample> {
        let (victims, pages) = strategy.limits();
        let mut command = self.topology.command();
        command
            .arg(strategy.command())
            .arg(mode)
            .arg(&self.topology.action)
            .arg("2")
            .arg(self.topology.ports[0].to_string())
            .arg(victims.to_string());
        if matches!(strategy, Strategy::Batch) {
            command.arg(pages.to_string());
        }
        command.arg(cursor).args(&self.topology.paths);
        self.topology.sample(&mut command)
    }

    fn checked(
        &self,
        strategy: Strategy,
        mode: &str,
        cursor: &str,
        scan: &Scan<'_>,
        scope: Option<&str>,
    ) -> Result<(Sample, String)> {
        let sample = self.call(strategy, mode, cursor)?;
        let next = report(
            &sample,
            scan,
            strategy,
            self.topology.ports[0],
            mode,
            self.corpus.object_bytes(),
            scope,
        )?;
        Ok((sample, next))
    }

    fn probe(&self) -> Result<String> {
        let strategy = Strategy::Budget(1);
        let scan = plan(&self.source, &self.moved, strategy, 0);
        let (_, cursor) = self.checked(strategy, "preview", "start", &scan, None)?;
        let (scope, _) = cursor.split_once(':').ok_or("probe returned no scope")?;
        Ok(scope.to_owned())
    }

    fn no_rows_control(&self, strategy: Strategy, scope: &str, rows: usize) -> Result<f64> {
        let first = self.source.len() - rows;
        let last = if rows == 0 {
            "f".repeat(64)
        } else {
            self.source[first - 1].clone()
        };
        let expected = plan(&self.source, &self.moved, strategy, first);
        require(
            expected.keys.is_empty() && expected.scanned == rows && expected.boundary.is_none(),
            "control suffix contains a victim or spans more than one page",
        )?;
        let (sample, _) = self.checked(
            strategy,
            "apply",
            &format!("{scope}:{last}"),
            &expected,
            Some(scope),
        )?;
        Ok(sample.wall)
    }

    fn walk(
        &self,
        strategy: Strategy,
        from: usize,
        mut cursor: String,
        mut scope: Option<String>,
        small_controls: bool,
    ) -> Result<Value> {
        let mut at = from;
        let mut removed = Vec::new();
        let mut commands = Vec::new();
        let mut source_objects = 0;
        let mut audits = 0;
        let mut pages = 0;
        let mut child_wall = 0.0;
        let started = Instant::now();
        loop {
            let scan = plan(&self.source, &self.moved, strategy, at);
            let controls = if small_controls && !scan.keys.is_empty() {
                let bound_scope = scope
                    .as_deref()
                    .ok_or("matched controls lack cursor scope")?;
                let fetched = PAGE.min(self.source.len() - at);
                let empty_first = commands.len() % 2 == 0;
                let (empty, scan_time, fetch) = if empty_first {
                    let empty = self.no_rows_control(strategy, bound_scope, 0)?;
                    let visited = self.no_rows_control(strategy, bound_scope, scan.scanned)?;
                    let fetched_time = if scan.scanned == fetched {
                        visited
                    } else {
                        self.no_rows_control(strategy, bound_scope, fetched)?
                    };
                    (empty, visited, fetched_time)
                } else {
                    let fetched_time = self.no_rows_control(strategy, bound_scope, fetched)?;
                    let visited = if scan.scanned == fetched {
                        fetched_time
                    } else {
                        self.no_rows_control(strategy, bound_scope, scan.scanned)?
                    };
                    let empty = self.no_rows_control(strategy, bound_scope, 0)?;
                    (empty, visited, fetched_time)
                };
                let (preview, preview_cursor) =
                    self.checked(strategy, "preview", &cursor, &scan, Some(bound_scope))?;
                Some((
                    preview_cursor,
                    json!({"emptyMs": empty, "scanMs": scan_time, "fetchMs": fetch,
                    "fetchedRows": fetched, "previewMs": preview.wall, "emptyFirst": empty_first}),
                ))
            } else {
                None
            };
            let (sample, next) =
                self.checked(strategy, "apply", &cursor, &scan, scope.as_deref())?;
            if scope.is_none() {
                scope = next.split_once(':').map(|(scope, _)| scope.to_owned());
            }
            let audited = if scan.keys.is_empty() {
                0
            } else {
                audits += 1;
                self.source.len() - removed.len()
            };
            source_objects += audited;
            child_wall += sample.wall;
            pages += scan.pages;
            let mut evidence = json!({"elapsedMs": sample.wall, "scanned": scan.scanned, "victims": scan.keys.len(),
                "auditedSourceObjects": audited});
            if !matches!(strategy, Strategy::Budget(_)) {
                evidence["pages"] = json!(scan.pages);
            }
            if let Some((preview, times)) = controls {
                require(preview == next, "apply continuation differs from preview")?;
                evidence["controls"] = times;
            }
            commands.push(evidence);
            removed.extend(scan.keys);
            at = scan.next_row;
            if next == "done" {
                break;
            }
            require(
                scan.scanned > 0 && commands.len() <= self.source.len(),
                "reclaim made no cursor progress",
            )?;
            cursor = next;
        }
        let mut result = json!({"wallMs": started.elapsed().as_secs_f64() * 1000.0, "childWallMs": child_wall,
            "sourceAudits": audits, "modeledSourceAuditLogicalBytes": source_objects * self.corpus.object_bytes(),
            "logicalBytesRemoved": removed.len() * self.corpus.object_bytes()});
        if matches!(strategy, Strategy::Budget(_)) {
            require(
                removed
                    .iter()
                    .copied()
                    .eq(self.moved.iter().map(String::as_str)),
                "removed digest ledger differs",
            )?;
            result["pages"] = json!(commands);
        } else {
            result["commands"] = json!(commands);
            result["scanned"] = json!(at - from);
            result["inventoryPages"] = json!(pages);
            result["removed"] = json!(removed);
        }
        Ok(result)
    }

    pub(super) fn measure(&self, strategy: Strategy) -> Result<Measurement> {
        let path = &self.topology.paths[0];
        let mut empty = Value::Null;
        let mut suffix = Value::Null;
        let scope = match strategy {
            Strategy::Budget(_) if self.corpus.profile == Profile::Shared => None,
            _ => Some(self.probe()?),
        };
        if !matches!(strategy, Strategy::Budget(_)) {
            let scope = scope.as_deref().ok_or("missing batch trial scope")?;
            empty = self.walk(
                strategy,
                self.source.len(),
                format!("{scope}:{}", "f".repeat(64)),
                Some(scope.into()),
                false,
            )?;
            let last = self.moved.last().ok_or("missing last victim")?;
            let from = self
                .source
                .binary_search(last)
                .map_err(|_| "last victim missing from source")?
                + 1;
            suffix = self.walk(
                strategy,
                from,
                format!("{scope}:{last}"),
                Some(scope.into()),
                false,
            )?;
            require(
                empty["scanned"] == 0
                    && empty["commands"]
                        .as_array()
                        .is_some_and(|commands| commands.len() == 1)
                    && empty["removed"] == json!([])
                    && suffix["sourceAudits"] == 0
                    && suffix["removed"] == json!([])
                    && suffix["scanned"] == json!(self.source.len() - from),
                "scan control included a victim or scanned wrong rows",
            )?;
        }
        let before = Files::observe(path)?;
        let reclamation = self.walk(
            strategy,
            0,
            "start".into(),
            scope,
            matches!(strategy, Strategy::Budget(_)) && self.corpus.profile == Profile::Small,
        )?;
        let after = Files::observe(path)?;
        let report = if let Strategy::Budget(budget) = strategy {
            let kept: Vec<_> = self
                .source
                .iter()
                .filter(|hash| !self.moved.contains(*hash))
                .cloned()
                .collect();
            let scan = plan(&kept, &BTreeSet::new(), strategy, 0);
            let (no_victim, _) = self.checked(strategy, "apply", "start", &scan, None)?;
            json!({"budget": budget, "reclamation": reclamation, "noVictimControlMs": no_victim.wall})
        } else {
            require(
                reclamation["removed"] == json!(self.moved)
                    && reclamation["scanned"] == json!(self.source.len()),
                "reclaim did not visit the entire source and remove exact keys",
            )?;
            if matches!(strategy, Strategy::Batch) {
                require(
                    reclamation["commands"]
                        .as_array()
                        .is_some_and(|commands| commands.len() == 1)
                        && reclamation["sourceAudits"] == 1
                        && reclamation["inventoryPages"]
                            == if self.corpus.profile == Profile::Small {
                                2
                            } else {
                                1
                            },
                    "batch report differs from exact command, page or audit count",
                )?;
            }
            let (victims, pages) = strategy.limits();
            json!({"strategy": strategy.name(), "limits": {"command": strategy.command(), "maxVictims": victims, "maxPages": pages},
                "reclamation": reclamation, "controls": {"empty": empty, "scanOnly": suffix}})
        };
        Ok(Measurement {
            report,
            before,
            after,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scan_distinguishes_fetched_and_visited_rows_and_pins_cursor() {
        let keys: Vec<_> = (0..256).map(|n| format!("{n:064x}")).collect();
        let moved: BTreeSet<_> = keys[12..28].iter().cloned().collect();
        let one = plan(&keys, &moved, Strategy::Budget(1), 0);
        assert_eq!((one.scanned, one.pages, one.next_row), (13, 1, 13));
        let batch = plan(&keys, &moved, Strategy::Batch, 0);
        assert_eq!((batch.scanned, batch.pages, batch.keys.len()), (256, 2, 16));
        let scope = "f".repeat(64);
        let good = format!(
            "digest={} size=4096\nmode=apply generation=2 source_port=9001 scanned=13 victims=1 logical_bytes=4096 next_cursor={scope}:{}\n",
            keys[12], keys[12]
        );
        let checked = |output| {
            report(
                &Sample { output, wall: 1.0 },
                &one,
                Strategy::Budget(1),
                9001,
                "apply",
                4096,
                Some(&scope),
            )
        };
        assert!(checked(good.clone()).is_ok());
        for wrong in [
            good.replace("scanned=13", "scanned=128"),
            good.replace(&scope, &"e".repeat(64)),
            good.replace("size=4096", "size=0"),
            format!("{good}extra=1\n"),
        ] {
            assert!(checked(wrong).is_err());
        }
    }
}
