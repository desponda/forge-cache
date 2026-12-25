use crate::{Result, process, rpc::Client, support::TestRoot};
use serde_json::{Value, json};
use std::{
    path::Path,
    time::{Duration, Instant},
};

#[path = "fixture.rs"]
mod fixture;
#[path = "observations.rs"]
mod observations;

pub(crate) use fixture::Corpus;
use fixture::{BLOCK, CYCLES, command, stop};
use observations::{Files, Inventory, allocation_summary, timings};

const START: Duration = Duration::from_secs(10);
const OFFLINE: Duration = Duration::from_secs(10);
const WORKLOAD: &str = "owner-allocation-v1";

struct Records {
    mode: &'static str,
    rows: Vec<Value>,
}

impl Records {
    fn add(&mut self, phase: &str, mut fields: Value) {
        fields["workload"] = json!(WORKLOAD);
        fields["mode"] = json!(self.mode);
        fields["phase"] = json!(phase);
        self.rows.push(fields);
    }
}

fn ms(started: Instant) -> f64 {
    started.elapsed().as_secs_f64() * 1000.0
}

pub(crate) async fn run(binary: &Path, corpus: &Corpus, pinned: bool) -> Result<Vec<Value>> {
    let started = Instant::now();
    let root = TestRoot::new()?;
    let dir = root.store("owner")?;
    let start = || {
        let mut command = command(binary, &dir);
        command.arg(&dir).arg("0");
        root.start(command, START)
    };
    let mut records = Records {
        mode: if pinned { "pinned" } else { "unpinned" },
        rows: Vec::with_capacity(CYCLES + 7),
    };
    let mut puts = [0.0; CYCLES];
    let mut updates = [0.0; CYCLES];
    let mut churn = Vec::with_capacity(CYCLES + 1);
    let earlier: Vec<_> = corpus.cold[..CYCLES].iter().collect();
    let survivor = &corpus.cold[CYCLES];
    let hot = &corpus.hot;

    {
        let owner = start()?;
        let client = Client::connect(&owner).await?;
        let inventory = Inventory::new(&owner)?;
        corpus.seed(&client).await?;
        let unseeded: Vec<_> = corpus.cold[1..].iter().collect();
        client.verify(&[hot, &corpus.cold[0]], &unseeded).await?;
        corpus.verify_actions(&client, 0, true).await?;
        let (files, report) = inventory.sample(&dir, 2).await?;
        churn.push(files);
        records.add("seeded", report);

        // Capacity polls leave this revision parked while CAS tail
        // replacement continues. The old cursor is not a payload lease.
        let pin = if pinned {
            Some(inventory.pin(&corpus.cold[0].digest.hash).await?)
        } else {
            None
        };
        for turn in 1..=CYCLES {
            let replacement = Instant::now();
            client.put(&[&corpus.cold[turn]]).await?;
            let replacement_ms = ms(replacement);
            let overwrite = Instant::now();
            corpus.update(&client, turn).await?;
            let update_ms = ms(overwrite);
            puts[turn - 1] = replacement_ms;
            updates[turn - 1] = update_ms;

            client
                .verify(&[hot, &corpus.cold[turn]], &[&corpus.cold[turn - 1]])
                .await?;
            corpus.verify_actions(&client, turn, false).await?;
            let (files, mut report) = inventory.sample(&dir, 2).await?;
            churn.push(files);
            report["turn"] = json!(turn);
            report["replacementMs"] = json!(replacement_ms);
            report["actionUpdateMs"] = json!(update_ms);
            records.add("replacement", report);
        }
        inventory.verify_retention().await?;
        client.verify(&[hot, survivor], &earlier).await?;
        if let Some(pin) = pin {
            inventory.complete(pin).await?;
        }
        records.add(
            "churn-verified",
            json!({"tailReplacements": CYCLES, "pinnedCursor": pinned}),
        );
        drop(client);
        stop(owner).await?;
    }

    let stopped = Files::read(&dir)?;
    records.add("stopped", json!({"files": stopped.json()}));

    let reopen_start = Instant::now();
    let owner = start()?;
    let ready_ms = ms(reopen_start);
    let client = Client::connect(&owner).await?;
    client.verify(&[hot, survivor], &earlier).await?;
    corpus.verify_actions(&client, CYCLES, true).await?;
    let (reopened, mut report) = Inventory::new(&owner)?.sample(&dir, 2).await?;
    report["readyMs"] = json!(ready_ms);
    records.add("reopened", report);
    drop(client);
    stop(owner).await?;

    let before_evict = Files::read(&dir)?;
    let evict_started = Instant::now();
    let stdout = process::run_with_limit(
        command(binary, &dir)
            .args(["maintenance", "evict"])
            .arg(&dir)
            .arg(&survivor.digest.hash),
        OFFLINE,
        8192,
    )?;
    let expected = format!("evicted=1 invalidations=0 reclaimed_bytes={BLOCK}\n");
    if stdout != expected.as_bytes() {
        return Err(format!(
            "unexpected offline eviction receipt: {}",
            String::from_utf8_lossy(&stdout)
        )
        .into());
    }
    let evict_ms = ms(evict_started);
    let after_evict = Files::read(&dir)?;
    if before_evict.end().checked_sub(after_evict.end()) != Some(BLOCK) {
        return Err("offline eviction did not shrink the segment by exactly one block".into());
    }
    records.add(
        "offline-evict",
        json!({
            "evictMs": evict_ms,
            "reclaimedSegmentEndBytes": BLOCK.to_string(),
            "before": before_evict.json(),
            "after": after_evict.json(),
        }),
    );

    let reopen_start = Instant::now();
    let owner = start()?;
    let ready_ms = ms(reopen_start);
    let client = Client::connect(&owner).await?;
    let all_cold: Vec<_> = corpus.cold.iter().collect();
    client.verify(&[hot], &all_cold).await?;
    corpus.verify_actions(&client, CYCLES, true).await?;
    let (_, mut report) = Inventory::new(&owner)?.sample(&dir, 1).await?;
    report["readyMs"] = json!(ready_ms);
    records.add("reopened-after-evict", report);
    drop(client);
    stop(owner).await?;

    let summarize =
        |bytes| allocation_summary(&churn, stopped, reopened, before_evict, after_evict, bytes);
    records.add(
        "summary",
        json!({
            "cycles": CYCLES,
            "throughFinalVerificationMs": ms(started),
            "indexAllocatedBytes": summarize(Files::index_bytes),
            "totalAllocatedBytes": summarize(Files::total_bytes),
            "timingsMs": {
                "replacement": timings(&mut puts),
                "actionUpdate": timings(&mut updates),
                "evictCommand": evict_ms,
            },
        }),
    );
    Ok(records.rows)
}
