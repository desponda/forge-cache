#[cfg(target_os = "linux")]
mod continuity;
mod cost_fixture;
mod cost_verify;
#[cfg(target_os = "linux")]
mod dashboard;
#[cfg(target_os = "linux")]
mod direct;
#[path = "../support/evidence_json.rs"]
mod evidence_json;
#[cfg(target_os = "linux")]
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}
#[cfg(target_os = "linux")]
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
mod evidence;
#[cfg(target_os = "linux")]
mod expansion;
#[cfg(target_os = "linux")]
mod fleet;
#[cfg(any(target_os = "linux", all(unix, test)))]
#[cfg_attr(not(test), allow(dead_code))]
// Retain the independent phase-verification entrypoint for fixtures.
mod growth;
#[cfg(all(test, target_os = "linux"))]
mod live_tests;
#[cfg(any(target_os = "linux", all(unix, test)))]
mod migration;
#[cfg(unix)]
mod process;
#[cfg(target_os = "linux")]
mod rebuild;
#[cfg(target_os = "linux")]
mod recovery;
#[cfg(target_os = "linux")]
mod replacement;
#[cfg(target_os = "linux")]
mod rolling;
#[cfg(unix)]
mod runner;
#[cfg(unix)]
mod tree_fixture;
#[cfg(target_os = "linux")]
mod tree_runner;
#[cfg(target_os = "linux")]
mod workspace;
#[cfg(unix)]
mod workspace_paired;
#[cfg(unix)]
mod workspace_weighted;

use std::borrow::Borrow;
use std::path::Path;
use std::process::ExitCode;

const USAGE: &str = concat!(
    "bazel-evidence fixture ROOT\n",
    "bazel-evidence verify ROOT PHASE [--index] [MISS ...]\n",
    "bazel-evidence cost-fixture ROOT\n",
    "bazel-evidence cost-edit ROOT\n",
    "bazel-evidence cost-verify ROOT control|cold|warm|edit|reopen\n",
    "bazel-evidence tree-fixture ROOT\n",
    "bazel-evidence tree-edit ROOT\n",
    "bazel-evidence tree-verify ROOT control|cold|warm|edit|reopen\n",
    "bazel-evidence workspace FORGE_SERVICE BAZEL RUSTC RUNNER\n",
    "bazel-evidence migrate [--evidence PATH] BAZEL WORKSPACE PREVIOUS_URL DESTINATION_URL TARGET OUTPUT [OUTPUT ...]\n",
    "bazel-evidence workspace-weighted FORGE_SERVICE EVIDENCE_DIR\n",
    "bazel-evidence workspace-paired FORGE_SERVICE EVIDENCE_DIR\n",
    "bazel-evidence run FORGE_SERVICE BAZEL [--jobs=1|--jobs=3] ",
    "[--cluster|--rolling-restart|--weighted-growth|--live-growth|--live-recovery|--rebuild|--tree-outputs|--tree-shards]",
);

#[cfg(unix)]
fn parse_run_options(args: &[String]) -> evidence::Result<(u8, runner::Mode)> {
    use runner::Mode;

    let mut jobs = None;
    let mut mode = None;
    for arg in args {
        let scenario = match arg.as_str() {
            "--jobs=1" | "--jobs=3" => {
                if jobs
                    .replace(if arg == "--jobs=1" { 1 } else { 3 })
                    .is_some()
                {
                    return Err("specify --jobs at most once".into());
                }
                continue;
            }
            "--cluster" => Mode::Cluster,
            "--rolling-restart" => Mode::RollingRestart,
            "--weighted-growth" => Mode::WeightedGrowth,
            "--live-growth" => Mode::LiveGrowth,
            "--live-recovery" => Mode::LiveRecovery,
            "--rebuild" => Mode::Rebuild,
            "--tree-outputs" => Mode::TreeOutputs,
            "--tree-shards" => Mode::TreeShards,
            _ => return Err(USAGE.into()),
        };
        if mode.replace(scenario).is_some() {
            return Err("specify at most one replay mode".into());
        }
    }
    let mode = mode.unwrap_or(Mode::Standalone);
    let default_jobs = if matches!(mode, Mode::TreeOutputs | Mode::TreeShards) {
        1
    } else {
        3
    };
    Ok((jobs.unwrap_or(default_jobs), mode))
}

fn run(args: &[String]) -> evidence::Result<()> {
    match args {
        [command, root] if command == "cost-fixture" => cost_fixture::create(Path::new(root)),
        [command, root] if command == "cost-edit" => cost_fixture::edit(Path::new(root)),
        [command, root, phase] if command == "cost-verify" => {
            print_report(phase, cost_verify::verify(Path::new(root), phase)?);
            Ok(())
        }
        #[cfg(unix)]
        [command, root] if command == "tree-fixture" => {
            tree_fixture::fixture(Path::new(root)).map_err(|error| error.to_string())
        }
        #[cfg(unix)]
        [command, root] if command == "tree-edit" => {
            tree_fixture::edit(Path::new(root)).map_err(|error| error.to_string())
        }
        #[cfg(unix)]
        [command, root, phase] if command == "tree-verify" => {
            print_report(phase, tree_fixture::verify(Path::new(root), phase)?);
            Ok(())
        }
        [command, root] if command == "fixture" => evidence::create_fixture(Path::new(root)),
        [command, root, phase, rest @ ..] if command == "verify" => {
            let (index, misses) = match rest {
                [option, misses @ ..] if option == "--index" => (true, misses),
                _ => (false, rest),
            };
            let report = evidence::verify(Path::new(root), phase, index, misses)?;
            print_report(phase, &report);
            Ok(())
        }
        #[cfg(any(target_os = "linux", all(unix, test)))]
        [command, rest @ ..] if command == "migrate" => migration::run(rest),
        #[cfg(target_os = "linux")]
        [command, owner, bazel, rustc, runner] if command == "workspace" => workspace::run(
            Path::new(owner),
            Path::new(bazel),
            Path::new(rustc),
            Path::new(runner),
        ),
        #[cfg(unix)]
        [command, service, evidence] if command == "workspace-weighted" => {
            workspace_weighted::run(Path::new(service), Path::new(evidence))
        }
        #[cfg(unix)]
        [command, service, evidence] if command == "workspace-paired" => {
            workspace_paired::run(Path::new(service), Path::new(evidence))
        }
        #[cfg(unix)]
        [command, owner, bazel, rest @ ..] if command == "run" => {
            let (jobs, mode) = parse_run_options(rest)?;
            runner::run(Path::new(owner), Path::new(bazel), jobs, mode)
        }
        _ => Err(USAGE.into()),
    }
}

fn print_report(phase: &str, report: impl Borrow<evidence::Report>) {
    let report = report.borrow();
    println!(
        "{phase}: {} remote hits, {} local executions",
        report.hits, report.misses
    );
    for (name, artifact) in &report.artifacts {
        println!("{name} {} {}", artifact.bytes, artifact.sha256);
    }
}

fn main() -> ExitCode {
    let args: Vec<_> = std::env::args().skip(1).collect();
    if args == ["--help"] {
        println!("{USAGE}");
        return ExitCode::SUCCESS;
    }
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("bazel-evidence: {error}");
            ExitCode::FAILURE
        }
    }
}
