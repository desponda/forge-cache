//! Assign complete Cargo targets to independent Linux CI runners.
use std::{
    collections::{BTreeMap, BTreeSet},
    env, fs,
    process::{Command, ExitCode},
    time::Instant,
};

type Result<T> = std::result::Result<T, String>;
const SHARDS: usize = 10;

#[derive(Clone, Copy, Debug, Eq, Ord, PartialEq, PartialOrd)]
enum Role {
    Lib,
    Bin,
    Test,
    ExampleTest,
    ExampleBuild,
    Doc,
}

impl Role {
    fn key(self) -> &'static str {
        match self {
            Self::Lib => "lib",
            Self::Bin => "bin",
            Self::Test => "test",
            Self::ExampleTest => "example",
            Self::ExampleBuild => "build-example",
            Self::Doc => "doc",
        }
    }

    // Planning allowances, not measured per-target compile time. Warm
    // shared/dependency artifacts and a separate runner for each shard.
    fn compile_ms(self) -> u64 {
        match self {
            Self::Lib => 12_000,
            Self::Bin => 22_000,
            Self::Test | Self::ExampleTest => 1_000,
            Self::ExampleBuild => 600,
            Self::Doc => 0,
        }
    }
}

#[derive(Clone, Debug, Eq, Ord, PartialEq, PartialOrd)]
struct Target {
    role: Role,
    name: String,
}

impl Target {
    fn key(&self) -> String {
        format!("{}:{}", self.role.key(), self.name)
    }
}

fn valid_name(name: &str) -> bool {
    let mut bytes = name.bytes();
    bytes
        .next()
        .is_some_and(|c| c.is_ascii_alphanumeric() || c == b'_')
        && bytes.all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
}

fn targets(inventory: &str) -> Result<Vec<Target>> {
    let mut seen = BTreeSet::new();
    let mut units = Vec::new();
    let mut libs = 0;
    let mut build_scripts = 0;
    for line in inventory.lines() {
        let fields: Vec<_> = line.split('\t').collect();
        let [kind, name, test, doctest] = fields.as_slice() else {
            return Err(format!("malformed inventory row {line:?}"));
        };
        if !valid_name(name) || !seen.insert((*kind, *name)) {
            return Err(format!("invalid or duplicate target {kind}:{name}"));
        }
        let flag = |value: &str| {
            value
                .parse::<bool>()
                .map_err(|_| format!("invalid flag {value:?}"))
        };
        let test = flag(test)?;
        let doctest = flag(doctest)?;
        let mut add = |role| {
            units.push(Target {
                role,
                name: (*name).to_owned(),
            })
        };
        match (*kind, test, doctest) {
            ("lib", true, true) => {
                libs += 1;
                add(Role::Lib);
                add(Role::Doc);
            }
            ("lib", true, false) => {
                libs += 1;
                add(Role::Lib);
            }
            ("bin", true, false) => add(Role::Bin),
            // With integration tests Cargo builds ordinary binaries, even
            // when they have no default test harness.
            ("bin", false, false) | ("test", false, false) => {}
            ("test", true, false) => add(Role::Test),
            ("example", true, false) => add(Role::ExampleTest),
            ("example", false, false) => add(Role::ExampleBuild),
            ("custom-build", false, false) => build_scripts += 1,
            _ => return Err(format!("unsupported default selection for {line:?}")),
        }
    }
    if libs != 1 || build_scripts != 1 {
        return Err("expected one tested library and one automatic build script".into());
    }
    for role in [Role::Bin, Role::Test, Role::ExampleBuild, Role::Doc] {
        if !units.iter().any(|target| target.role == role) {
            return Err(format!("missing default {} coverage", role.key()));
        }
    }
    Ok(units)
}

fn timings(text: &str, targets: &[Target]) -> Result<BTreeMap<String, u64>> {
    let known: BTreeSet<_> = targets
        .iter()
        .filter(|target| target.role != Role::ExampleBuild)
        .map(Target::key)
        .collect();
    let mut times = BTreeMap::new();
    for line in text.lines().filter(|line| !line.starts_with('#')) {
        let (key, value) = line.split_once('\t').ok_or("malformed timing row")?;
        let ms: u64 = value.parse().map_err(|_| "invalid timing milliseconds")?;
        if !known.contains(key) || ms > 1_800_000 || times.insert(key.to_owned(), ms).is_some() {
            return Err(format!("unknown, invalid or repeated timing {key}"));
        }
    }
    if times.is_empty() {
        return Err("empty timing profile".into());
    }
    Ok(times)
}

struct Work {
    target: Target,
    test_ms: u64,
}

impl Work {
    fn ms(&self) -> u64 {
        self.test_ms + self.target.role.compile_ms()
    }
}

#[derive(Default)]
struct Shard {
    total_ms: u64,
    work: Vec<Work>,
}

fn partition(
    targets: Vec<Target>,
    times: &BTreeMap<String, u64>,
    count: usize,
) -> Result<Vec<Shard>> {
    if count == 0 || targets.len() < count {
        return Err("too few targets for nonempty shards".into());
    }
    let mut work: Vec<_> = targets
        .into_iter()
        .map(|target| {
            let test_ms = if target.role == Role::ExampleBuild {
                0
            } else {
                // Unknown test targets participate immediately. Raise this
                // conservative initial allowance when new timings are recorded.
                times.get(&target.key()).copied().unwrap_or(5_000)
            };
            Work { target, test_ms }
        })
        .collect();
    work.sort_unstable_by(|a, b| b.ms().cmp(&a.ms()).then_with(|| a.target.cmp(&b.target)));
    let expected: BTreeSet<_> = work.iter().map(|item| item.target.clone()).collect();
    if expected.len() != work.len() {
        return Err("duplicate work in partition input".into());
    }
    let mut shards: Vec<_> = (0..count).map(|_| Shard::default()).collect();
    for item in work {
        let (_, shard) = shards
            .iter_mut()
            .enumerate()
            .min_by_key(|(index, shard)| (shard.total_ms, shard.work.len(), *index))
            .expect("nonempty shard vector");
        shard.total_ms += item.ms();
        shard.work.push(item);
    }
    let mut placed = BTreeSet::new();
    for shard in &mut shards {
        if shard.work.is_empty() {
            return Err("empty shard".into());
        }
        shard.work.sort_unstable_by(|a, b| a.target.cmp(&b.target));
        for item in &shard.work {
            if !placed.insert(item.target.clone()) {
                return Err("overlapping shard inventory".into());
            }
        }
    }
    if placed != expected {
        return Err("incomplete shard inventory".into());
    }
    Ok(shards)
}

fn commands(shard: &Shard) -> Vec<Vec<&str>> {
    let mut build = vec!["build", "--locked", "--profile", "test"];
    let mut test = vec!["test", "--locked"];
    let mut doc = false;
    for item in &shard.work {
        let name = item.target.name.as_str();
        match item.target.role {
            Role::Lib => test.push("--lib"),
            Role::Bin => test.extend(["--bin", name]),
            Role::Test => test.extend(["--test", name]),
            Role::ExampleTest => test.extend(["--example", name]),
            Role::ExampleBuild => build.extend(["--example", name]),
            Role::Doc => doc = true,
        }
    }

    let mut calls = Vec::new();
    if build.len() > 4 {
        calls.push(build);
    }
    if test.len() > 2 {
        test.extend(["--", "--show-output"]);
        calls.push(test);
    }
    if doc {
        calls.push(vec!["test", "--locked", "--doc", "--", "--show-output"]);
    }
    calls
}

fn self_test() -> Result<()> {
    const INPUT: &str = "lib\tlibrary\ttrue\ttrue\nbin\tbin\ttrue\tfalse\ncustom-build\tbuild\tfalse\tfalse\ntest\twire\ttrue\tfalse\nexample\tregular\tfalse\tfalse\nexample\texecutable_test\ttrue\tfalse\n";
    let fixture = targets(INPUT)?;
    let times = timings("bin:bin\t34000\n", &fixture)?;
    let shards = partition(fixture.clone(), &times, 2)?;
    let commands: Vec<_> = shards.iter().flat_map(commands).collect();
    let doc = vec!["test", "--locked", "--doc", "--", "--show-output"];
    let build = vec![
        "build",
        "--locked",
        "--profile",
        "test",
        "--example",
        "regular",
    ];
    if fixture.len() != 6
        || shards[0].work.len() != 1
        || !commands.contains(&doc)
        || !commands.contains(&build)
        || targets(&format!("{INPUT}{INPUT}")).is_ok()
        || timings("test:missing\t4\n", &fixture).is_ok()
        || partition(fixture, &times, 7).is_ok()
    {
        return Err("internal service planner self-test failed".into());
    }
    Ok(())
}

fn run() -> Result<()> {
    self_test()?;
    let args: Vec<_> = env::args().skip(1).collect();
    let [inventory, profile, selection] = args.as_slice() else {
        return Err("usage: service-plan INVENTORY.tsv TIMINGS.tsv SHARD|plan".into());
    };
    let read = |name: &str| fs::read_to_string(name).map_err(|error| format!("{name}: {error}"));
    let units = targets(&read(inventory)?)?;
    let times = timings(&read(profile)?, &units)?;
    let plan = partition(units, &times, SHARDS)?;
    if selection == "plan" {
        for (index, shard) in plan.iter().enumerate() {
            for item in &shard.work {
                println!(
                    "{}\t{}\t{}\t{}",
                    index + 1,
                    item.target.key(),
                    item.test_ms,
                    item.target.role.compile_ms()
                );
            }
        }
        return Ok(());
    }
    let shard: usize = selection.parse().map_err(|_| "invalid shard")?;
    let index = shard
        .checked_sub(1)
        .filter(|&i| i < SHARDS)
        .ok_or("invalid shard")?;
    if shard.to_string() != *selection {
        return Err("noncanonical shard".into());
    }
    let shard_plan = &plan[index];
    println!(
        "service shard {shard}/{SHARDS}: {} targets, estimated {} ms",
        shard_plan.work.len(),
        shard_plan.total_ms
    );
    for item in &shard_plan.work {
        println!(
            "  {} (test {} ms, warm build {} ms)",
            item.target.key(),
            item.test_ms,
            item.target.role.compile_ms()
        );
    }
    for args in commands(shard_plan) {
        println!("+ cargo {}", args.join(" "));
        let started = Instant::now();
        let result = Command::new("cargo")
            .args(&args)
            .status()
            .map_err(|e| format!("could not start cargo: {e}"))?;
        println!(
            "cargo exited {result} in {:.2} s",
            started.elapsed().as_secs_f64()
        );
        if !result.success() {
            return Err(format!("cargo {} failed: {result}", args.join(" ")));
        }
    }
    Ok(())
}

fn main() -> ExitCode {
    if let Err(error) = run() {
        eprintln!("service-plan: {error}");
        return ExitCode::FAILURE;
    }
    ExitCode::SUCCESS
}
