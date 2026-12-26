//! Optional bounded phase evidence. Build exit and evidence coverage are independent.
use super::{Phase, proof};
use crate::evidence::Result;
use serde_json::{Value, json};
use std::{
    fs::{File, OpenOptions},
    io::Write,
    os::unix::fs::OpenOptionsExt,
    path::Path,
};

pub(super) struct Journal(Option<File>);

impl Journal {
    pub(super) fn open(path: Option<&Path>, selected: usize) -> Result<Self> {
        let file = path
            .map(|path| {
                OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(path)
            })
            .transpose()
            .map_err(|error| format!("cannot create migration evidence: {error}"))?;
        let mut journal = Self(file);
        journal.record(json!({
            "schema": "forge-bazel-migration-evidence-v1",
            "kind": "plan",
            "planned_build_phases": Phase::ALL.len(),
            "selected_outputs": selected,
        }))?;
        Ok(journal)
    }

    fn record(&mut self, value: Value) -> Result<()> {
        if let Some(file) = &mut self.0 {
            let mut bytes = serde_json::to_vec(&value).map_err(|error| error.to_string())?;
            bytes.push(b'\n');
            if let Err(error) = file.write_all(&bytes).and_then(|()| file.sync_data()) {
                // The last line may be torn. Never append a verdict after a
                // failed write, even if the caller can still clean up.
                self.0 = None;
                return Err(format!("cannot record migration evidence: {error}"));
            }
        }
        Ok(())
    }

    pub(super) fn phase_start(&mut self, phase: Phase) -> Result<()> {
        self.record(json!({"kind":"phase_start","phase":phase.name()}))
    }

    pub(super) fn build_exit(&mut self, phase: Phase, success: bool) -> Result<()> {
        self.record(json!({
            "kind": "build_exit",
            "phase": phase.name(),
            "outcome": if success { "success" } else { "failed" },
        }))
    }

    pub(super) fn phase_result(
        &mut self,
        phase: Phase,
        stage: Option<&str>,
        observation: Option<&proof::Observation>,
    ) -> Result<()> {
        self.record(json!({
            "kind": "phase_result",
            "phase": phase.name(),
            "outcome": if stage.is_some() { "failed" } else { "verified" },
            "stage": stage,
            "remote_hits": observation.map(|row| if phase == Phase::Seed { 0 } else { row.actions.len() }),
            "local_executions": observation.map(|row| if phase == Phase::Seed { row.actions.len() } else { 0 }),
            "verified_outputs": observation.map(|row| row.outputs.len()),
        }))
    }

    pub(super) fn terminal(&mut self, pass: bool) -> Result<()> {
        self.record(json!({"kind":"terminal","outcome":if pass { "pass" } else { "failed" }}))
    }
}
