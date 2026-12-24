mod evidence;
#[cfg(all(unix, test))]
mod growth;
#[cfg(unix)]
mod process;
#[cfg(unix)]
mod runner;

use std::path::Path;
use std::process::ExitCode;

const USAGE: &str = "bazel-evidence fixture ROOT\nbazel-evidence verify ROOT PHASE [--index] [MISS ...]\nbazel-evidence run FORGE_SERVICE BAZEL [--jobs=1|--jobs=3]";

fn run(args: &[String]) -> evidence::Result<()> {
    match args {
        [command, root] if command == "fixture" => evidence::create_fixture(Path::new(root)),
        [command, root, phase, rest @ ..] if command == "verify" => {
            let (index, misses) = match rest {
                [option, misses @ ..] if option == "--index" => (true, misses),
                _ => (false, rest),
            };
            let report = evidence::verify(Path::new(root), phase, index, misses)?;
            print_report(phase, report);
            Ok(())
        }
        #[cfg(unix)]
        [command, owner, bazel, rest @ ..] if command == "run" => {
            let jobs = match rest {
                [] => 3,
                [option] if option == "--jobs=3" => 3,
                [option] if option == "--jobs=1" => 1,
                _ => return Err(USAGE.into()),
            };
            runner::run(Path::new(owner), Path::new(bazel), jobs)
        }
        _ => Err(USAGE.into()),
    }
}

fn print_report(phase: &str, report: evidence::Report) {
    println!(
        "{phase}: {} remote hits, {} local executions",
        report.hits, report.misses
    );
    for (name, artifact) in report.artifacts {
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
