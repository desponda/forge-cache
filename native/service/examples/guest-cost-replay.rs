//! Deterministic CLI replay for the offline guest evidence tools.
//! Each child has three seconds and up to 1 MiB of output per stream.
#![deny(unsafe_code)]

// The shared harness uses a Unix process-group signal for cleanup.
#[allow(dead_code, unsafe_code)]
#[path = "forge-verify/process.rs"]
mod process;

use serde_json::{Value, json};
use std::{
    env, fs, io,
    path::{Path, PathBuf},
    process::{Command, Output},
    time::{Duration, SystemTime, UNIX_EPOCH},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
const COMMAND_TIMEOUT: Duration = Duration::from_secs(3);
const CAPTURE_LIMIT: usize = 1 << 20;

struct Scratch(PathBuf);

impl Scratch {
    fn create() -> io::Result<Self> {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(io::Error::other)?;
        let dir = env::temp_dir().join(format!(
            "forge-cost-replay-{}-{}",
            std::process::id(),
            now.as_nanos()
        ));
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&dir)?;
        Ok(Self(dir))
    }

    fn save(&self, name: &str, value: impl AsRef<[u8]>) -> io::Result<PathBuf> {
        let file = self.0.join(name);
        fs::write(&file, value)?;
        Ok(file)
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn run(program: &Path, args: &[&Path]) -> io::Result<Output> {
    process::output(
        Command::new(program).args(args),
        COMMAND_TIMEOUT,
        CAPTURE_LIMIT,
    )
    .map_err(io::Error::other)
}

fn read(program: &Path, args: &[&Path]) -> Result<Value> {
    let output = run(program, args)?;
    if !output.status.success() {
        return Err(format!(
            "{}: {}",
            program.display(),
            String::from_utf8_lossy(&output.stderr)
        )
        .into());
    }
    Ok(serde_json::from_slice(&output.stdout)?)
}

fn refuse(program: &Path, args: &[&Path], reason: &str) -> Result<()> {
    let output = run(program, args)?;
    if output.status.success()
        || !output.stdout.is_empty()
        || !String::from_utf8_lossy(&output.stderr).contains(reason)
    {
        return Err(format!(
            "{}: expected refusal for {reason}: {output:?}",
            program.display()
        )
        .into());
    }
    Ok(())
}

fn disk_row(read: u64, write: u64, flush: u64) -> String {
    format!("1 0 {read} 0 1 0 {write} 0 0 0 0 0 0 0 0 {flush} 0\n")
}

fn boot(groups: u64, trial: u64, guest: u64) -> String {
    format!("12345678-abcd-4abc-8abc-{groups:04x}{trial:04x}{guest:04x}")
}

fn process_snapshot(boot_id: &str, step: u64, guest: u64) -> Value {
    json!({
        "schema":"forge-guest-usage-v1", "pid":100+guest, "start_ticks":12, "boot_id":boot_id,
        "user_ticks":10+step, "system_ticks":3+step, "read_bytes":1024+step*guest,
        "write_bytes":2048+step*guest*2, "hwm_kib":40+step, "rss_kib":35-step
    })
}

fn health(groups: u64) -> Value {
    let layout: Vec<_> = (0..groups)
        .map(|group| {
            let first = 19101 + 3 * group;
            let ports = [first, first + 1, first + 2];
            json!({
                "group":group, "ports":ports, "weight":1, "buckets":65536/groups,
                "status":"full", "responding_members":3,
                "owners":ports.map(|port| json!({"port":port, "status":"ok"})),
            })
        })
        .collect();
    json!({"generation":1,"groups":layout})
}

fn load(mode: &str, elapsed: u64) -> Value {
    json!({
        "workload":"guest-load-scale-v1", "mode":mode, "port":19000, "first":0,
        "count":16, "requestedCount":16, "clients":2, "batchItems":16, "blobBytes":131072,
        "totalBytes":2097152, "elapsedMs":elapsed,
        "itemsPerSecond":16000.0/elapsed as f64, "bytesPerSecond":2097152000.0/elapsed as f64,
        "rpcCalls":1, "successfulRpcCalls":1, "failedRpcCalls":0,
        "rpcMs":{"samples":1, "p50":2, "p95":2, "p99":2},
        "completedItemsByInitialGroup":{"1":[16], "2":[8,8], "4":[4,4,4,4]},
        "passed":true, "failures":[],
    })
}

struct Tools<'a> {
    disk: &'a Path,
    usage: &'a Path,
    cost: &'a Path,
    summary: &'a Path,
}

fn device(
    scratch: &Scratch,
    tools: &Tools<'_>,
    groups: u64,
    trial: u64,
    guest: u64,
    measured: u64,
) -> Result<Value> {
    let read_start = 100 + measured * guest;
    let write_start = 100 + measured * 512 * guest;
    let written = if measured == 0 {
        512 * guest
    } else {
        2 * guest
    };
    let before = scratch.save(
        "disk-before",
        disk_row(read_start, write_start, 5 + measured),
    )?;
    let after = scratch.save(
        "disk-after",
        disk_row(read_start + guest, write_start + written, 6 + measured),
    )?;
    let zero = Path::new("0");
    let disk = read(tools.disk, &[&before, &after, zero])?;
    assert_eq!(
        disk,
        json!({
            "read_bytes":guest*512, "write_bytes":written*512, "flushes":1,
            "logical_bytes":0, "write_amplification":null
        })
    );
    let id = boot(groups, trial, guest);
    let first_linked_phase = (groups, trial, measured) == (1, 1, 1);
    let before_process = process_snapshot(&id, measured, guest);
    let mut after_process = process_snapshot(&id, measured + 1, guest);
    let growth = match (first_linked_phase, guest) {
        (true, 1) => {
            after_process["hwm_kib"] = json!(40);
            Value::Null
        }
        (true, 2) => {
            after_process["hwm_kib"] = before_process["hwm_kib"].clone();
            json!(0)
        }
        _ => json!(1),
    };
    let before_usage = scratch.save("usage-before", before_process.to_string())?;
    let after_usage = scratch.save("usage-after", after_process.to_string())?;
    let usage = read(tools.usage, &[&before_usage, &after_usage])?;
    assert_eq!(usage["pid"], 100 + guest);
    assert_eq!(usage["start_ticks"], 12);
    assert_eq!(usage["boot_id"], id);
    assert_eq!(usage["user_ticks"], 1);
    assert_eq!(usage["system_ticks"], 1);
    assert_eq!(usage["read_bytes"], guest);
    assert_eq!(usage["write_bytes"], guest * 2);
    assert_eq!(usage["rss_delta_kib"], -1);
    assert_eq!(usage["before_hwm_kib"], before_process["hwm_kib"]);
    assert_eq!(usage["after_hwm_kib"], after_process["hwm_kib"]);
    assert_eq!(usage["hwm_growth_kib"], growth);
    if growth.is_null() {
        for (field, replacement, diagnostic) in [
            (
                "user_ticks",
                json!(1),
                "cumulative counter moved backwards: user_ticks",
            ),
            (
                "system_ticks",
                json!(1),
                "cumulative counter moved backwards: system_ticks",
            ),
            (
                "start_ticks",
                json!(13),
                "snapshots identify different processes",
            ),
            (
                "boot_id",
                json!(boot(groups, trial + 1, guest)),
                "different guest boots",
            ),
        ] {
            let mut bad = after_process.clone();
            bad[field] = replacement;
            let path = scratch.save("bad-usage-with-hwm-regression", bad.to_string())?;
            refuse(tools.usage, &[&before_usage, &path], diagnostic)?;
        }
    }
    if (groups, trial, guest, measured) == (1, 1, 1, 0) {
        let reset = scratch.save("disk-reset", disk_row(99, 101, 6))?;
        refuse(
            tools.disk,
            &[&before, &reset, zero],
            "sectors_read decreased",
        )?;
        let other_boot = scratch.save(
            "usage-reboot",
            process_snapshot(&boot(groups, trial + 1, guest), 1, guest).to_string(),
        )?;
        refuse(
            tools.usage,
            &[&before_usage, &other_boot],
            "different guest boots",
        )?;
    }
    Ok(json!({
        "guest":guest, "role":if guest == 1 {"router"} else {"owner"}, "device":"vda",
        "boot_id":id, "disk":disk, "usage":usage,
    }))
}

fn replay_trial(scratch: &Scratch, tools: &Tools<'_>, groups: u64, trial: u64) -> Result<PathBuf> {
    let guests = 1 + 3 * groups;
    let devices = |measured| {
        (1..=guests)
            .map(|guest| device(scratch, tools, groups, trial, guest, measured))
            .collect::<Result<Vec<_>>>()
    };
    let seed_devices = devices(0)?;
    let hit_devices = devices(1)?;
    let verify = load("verify", 400 / groups);
    let mut manifest = json!({
        "schema":"forge-guest-cost-input-v1", "baseline":[],
        "phases":[{
            "phase":"seed", "kind":"seed", "groups":groups, "loads":[load("seed", 400)],
            "devices":seed_devices
        },{
            "phase":"verify", "kind":"hits", "groups":groups, "loads":[verify],
            "devices":hit_devices, "scaleEvidence":{
                "schema":"guest-scale-evidence-v1", "series":"synthetic-cli-replay",
                "source":"capture", "serviceBuild":"a".repeat(64), "clientBuild":"b".repeat(64),
                "trial":trial, "pass":1, "routerBootId":boot(groups, trial, 1),
                "health":health(groups), "verify":verify
            },
        }],
    });
    let raw = scratch.save("manifest", manifest.to_string())?;
    let cost = read(tools.cost, &[&raw])?;
    let seed = &cost["phases"][0];
    let phase = &cost["phases"][1];
    let sum = guests * (guests + 1) / 2;
    assert_eq!(seed["nominal_three_copy_payload_bytes"], 6_291_456);
    assert_eq!(seed["unique_seed_bytes"], 2_097_152);
    assert_eq!(seed["owners"]["write_bytes"], (sum - 1) * 262_144);
    assert_eq!(
        seed["all_guests"]["write_bytes_per_unique_seed_byte"],
        sum as f64 / 8.0
    );
    assert_eq!(phase["all_guests"]["read_bytes"], sum * 512);
    assert_eq!(phase["owners"]["write_bytes"], (sum - 1) * 1024);
    assert_eq!(phase["router"]["write_bytes"], 1024);
    assert_eq!(phase["owners"]["flushes"], guests - 1);
    assert_eq!(phase["verified_bytes"], 2097152);
    assert_eq!(phase["stable_hit_items"], 16);
    assert!(phase["all_guests"]["write_bytes_per_unique_seed_byte"].is_null());
    for (captured, reported) in hit_devices.iter().zip(phase["devices"].as_array().unwrap()) {
        assert_eq!(reported["usage"], captured["usage"]);
        assert_eq!(reported["boot_id"], captured["boot_id"]);
    }
    if (groups, trial) == (1, 1) {
        assert_eq!(phase["devices"][0]["usage"]["before_hwm_kib"], 41);
        assert_eq!(phase["devices"][0]["usage"]["after_hwm_kib"], 40);
        assert!(phase["devices"][0]["usage"]["hwm_growth_kib"].is_null());
        assert_eq!(phase["devices"][1]["usage"]["hwm_growth_kib"], 0);
        assert_eq!(phase["devices"][2]["usage"]["hwm_growth_kib"], 1);

        for (device, replacement) in [(0, json!(0)), (1, Value::Null), (2, Value::Null)] {
            let mut bad = manifest.clone();
            bad["phases"][1]["devices"][device]["usage"]["hwm_growth_kib"] = replacement;
            let path = scratch.save("bad-hwm-growth", bad.to_string())?;
            refuse(tools.cost, &[&path], "guest-usage memory counters disagree")?;
        }

        let mut impossible = manifest.clone();
        let mut verify = load("verify", 400);
        verify["count"] = json!(33);
        verify["requestedCount"] = json!(33);
        verify["clients"] = json!(1);
        verify["totalBytes"] = json!(33 * 131072);
        verify["itemsPerSecond"] = json!(33.0 / 0.4);
        verify["bytesPerSecond"] = json!((33 * 131072) as f64 / 0.4);
        verify["rpcCalls"] = json!(3);
        verify["successfulRpcCalls"] = json!(3);
        verify["rpcMs"] = json!({"samples":3, "p50":201, "p95":201, "p99":201});
        verify["completedItemsByInitialGroup"] = json!({"1":[33], "2":[17,16], "4":[9,8,8,8]});
        impossible["phases"][0]["loads"][0] = verify.clone();
        impossible["phases"][0]["loads"][0]["mode"] = json!("seed");
        let path = scratch.save("impossible-lane-timing", impossible.to_string())?;
        refuse(
            tools.cost,
            &[&path],
            "RPC percentiles exceed client lane time",
        )?;

        manifest["phases"][1]["devices"][0]["usage"]["boot_id"] = json!(boot(groups, trial + 1, 1));
        let other_trial = scratch.save("wrong-process", manifest.to_string())?;
        refuse(tools.cost, &[&other_trial], "device boot ID differs")?;
        manifest["phases"][1]["devices"][0]["boot_id"] = json!(boot(groups, trial + 1, 1));
        let relabeled = scratch.save("wrong-router", manifest.to_string())?;
        refuse(
            tools.cost,
            &[&relabeled],
            "router boot ID differs from scale evidence",
        )?;
    }
    Ok(scratch.save(&format!("cost-{groups}-{trial}"), cost.to_string())?)
}

fn check_repeated_boots(scratch: &Scratch, summary: &Path, inputs: [&Path; 3]) -> Result<()> {
    let mut repeated = Vec::with_capacity(6);
    for (width, input) in inputs.into_iter().enumerate() {
        let mut cost: Value = serde_json::from_slice(&fs::read(input)?)?;
        for pass in [2, 3] {
            cost["phases"][1]["scaleEvidence"]["pass"] = json!(pass);
            repeated.push(scratch.save(&format!("width-{width}-pass-{pass}"), cost.to_string())?);
        }
    }
    let paths: Vec<_> = repeated.iter().map(PathBuf::as_path).collect();
    assert_eq!(read(summary, &paths)?["pairedPasses"], 2);

    // Both fields still agree in pass 3. Only comparison with pass 2
    // reveals that this owner boot differs within one trial and width.
    let mut changed: Value = serde_json::from_slice(&fs::read(&repeated[1])?)?;
    let owner = &mut changed["phases"][1]["devices"][1];
    let fresh_boot = boot(1, 3, 2);
    owner["boot_id"] = json!(fresh_boot);
    owner["usage"]["boot_id"] = json!(fresh_boot);
    repeated[1] = scratch.save("owner-restarted-before-pass-3", changed.to_string())?;
    let paths: Vec<_> = repeated.iter().map(PathBuf::as_path).collect();
    refuse(
        summary,
        &paths,
        "owner boot IDs changed within a trial topology",
    )
}

fn main() -> Result<()> {
    let args: Vec<_> = env::args_os().skip(1).take(5).map(PathBuf::from).collect();
    let [disk, usage, cost, summary] = args.as_slice() else {
        return Err(
            "usage: guest-cost-replay DISK_DELTAS GUEST_USAGE GUEST_COST GUEST_SUMMARY".into(),
        );
    };
    let tools = Tools {
        disk,
        usage,
        cost,
        summary,
    };
    let scratch = Scratch::create()?;
    let baseline = replay_trial(&scratch, &tools, 1, 1)?;
    let middle = replay_trial(&scratch, &tools, 2, 1)?;
    let widest = replay_trial(&scratch, &tools, 4, 1)?;
    let evidence = read(tools.summary, &[&widest, &baseline, &middle])?;
    assert_eq!(evidence["pairedPasses"], 1);
    assert_eq!(evidence["evidence"]["costLinked"], true);
    assert_eq!(evidence["results"][2]["medianSpeedupVs3OwnerGuests"], 4.0);
    assert_eq!(
        evidence["results"][2]["medianEfficiencyVs3OwnerGuests"],
        1.0
    );
    let cost: Value = serde_json::from_slice(&fs::read(&baseline)?)?;
    for (device, replacement) in [(0, json!(0)), (1, Value::Null), (2, Value::Null)] {
        let mut tampered = cost.clone();
        tampered["phases"][1]["devices"][device]["usage"]["hwm_growth_kib"] = replacement;
        let wrong_growth = scratch.save("substituted-hwm-growth", tampered.to_string())?;
        refuse(
            tools.summary,
            &[&wrong_growth, &middle, &widest],
            "guest-usage memory counters disagree",
        )?;
    }
    let mut tampered = cost.clone();
    tampered["phases"][1]["loads"][0]["first"] = json!(1);
    let wrong_range = scratch.save("substituted-load-range", tampered.to_string())?;
    refuse(
        tools.summary,
        &[&wrong_range, &middle, &widest],
        "cost phase disagrees with linked scale evidence",
    )?;
    let mut tampered = cost.clone();
    tampered["phases"][1]["devices"][1]
        .as_object_mut()
        .unwrap()
        .remove("usage");
    let missing_owner = scratch.save("missing-owner-usage", tampered.to_string())?;
    refuse(
        tools.summary,
        &[&missing_owner, &middle, &widest],
        "expected a complete guest-usage delta",
    )?;
    let other_trial = replay_trial(&scratch, &tools, 1, 2)?;
    let other_cost: Value = serde_json::from_slice(&fs::read(&other_trial)?)?;
    let mut tampered = cost;
    tampered["phases"][1]["devices"][1]["usage"] =
        other_cost["phases"][1]["devices"][1]["usage"].clone();
    let wrong_owner = scratch.save("substituted-owner-usage", tampered.to_string())?;
    refuse(
        tools.summary,
        &[&wrong_owner, &middle, &widest],
        "device boot ID differs",
    )?;
    refuse(
        tools.summary,
        &[&other_trial, &middle, &widest],
        "each trial and pass requires exactly one",
    )?;
    check_repeated_boots(&scratch, tools.summary, [&baseline, &middle, &widest])?;
    println!("Verified disk, process, phase cost and paired scale CLI fixtures");
    Ok(())
}

#[cfg(all(test, any(target_os = "linux", target_os = "macos")))]
mod tests {
    use super::*;

    fn shell(script: &str, arg: &Path) -> io::Result<Output> {
        run(
            Path::new("/bin/sh"),
            &[
                Path::new("-c"),
                Path::new(script),
                Path::new("capture"),
                arg,
            ],
        )
    }

    #[test]
    fn rejects_a_finite_oversized_capture_on_either_stream() {
        let scratch = Scratch::create().unwrap();
        let path = scratch.save("payload", []).unwrap();
        let payload = fs::OpenOptions::new().write(true).open(&path).unwrap();
        payload.set_len(1 << 20).unwrap();
        let at_limit = shell("exec /bin/cat \"$1\"", &path).unwrap();
        assert!(at_limit.status.success());
        assert_eq!(at_limit.stdout.len(), 1 << 20);

        payload.set_len((1 << 20) + 1).unwrap();
        for script in ["exec /bin/cat \"$1\"", "exec /bin/cat \"$1\" >&2"] {
            let result = shell(script, &path);
            let Err(error) = result else {
                panic!("accepted capture exceeding 1 MiB");
            };
            assert!(
                error
                    .to_string()
                    .contains("exceeded the 1 MiB output limit"),
                "{error}"
            );
        }
    }

    #[test]
    fn times_out_and_reaps_the_child() {
        let scratch = Scratch::create().unwrap();
        let pid_file = scratch.0.join("pid");
        let result = shell(
            "printf '%s\\n' \"$$\" > \"$1\"; exec /bin/sleep 5",
            &pid_file,
        );
        let Err(error) = result else {
            panic!("accepted a child that ran past the deadline");
        };
        assert!(error.to_string().contains("command exceeded 3s"), "{error}");
        let pid: u32 = fs::read_to_string(pid_file)
            .unwrap()
            .trim()
            .parse()
            .unwrap();
        assert!(pid > 1);
        let poll = shell("kill -0 \"$1\" 2>/dev/null", Path::new(&pid.to_string())).unwrap();
        assert!(
            !poll.status.success(),
            "timed out child {pid} was still present"
        );
    }
}
