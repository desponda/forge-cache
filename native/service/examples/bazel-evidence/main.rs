mod evidence;

use std::path::Path;
use std::process::ExitCode;

const USAGE: &str =
    "bazel-evidence fixture ROOT\nbazel-evidence verify ROOT PHASE [--index] [MISS ...]";

fn run(args: &[String]) -> evidence::Result<()> {
    match args {
        [command, root] if command == "fixture" => evidence::create_fixture(Path::new(root)),
        [command, root, phase, rest @ ..] if command == "verify" => {
            let (index, misses) = match rest {
                [option, misses @ ..] if option == "--index" => (true, misses),
                _ => (false, rest),
            };
            let report = evidence::verify(Path::new(root), phase, index, misses)?;
            println!(
                "{phase}: {} remote hits, {} local executions",
                report.hits, report.misses
            );
            for (name, artifact) in report.artifacts {
                println!("{name} {} {}", artifact.bytes, artifact.sha256);
            }
            Ok(())
        }
        _ => Err(USAGE.into()),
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
