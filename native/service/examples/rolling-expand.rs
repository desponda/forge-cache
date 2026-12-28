//! Resumable local operator workflow for rolling CAS appends and replacements.
#![forbid(unsafe_code)]

#[cfg(target_os = "linux")]
#[path = "rolling-expand/control.rs"]
mod control;

#[cfg(all(test, target_os = "linux"))]
pub(crate) use control::{Result, enrollment};

const USAGE: &str = "usage: rolling-expand preview|apply FORGE MAP HEAD ADDITIONS OP_DIR ROOT ROOT [ROOT ...]\n       rolling-expand reconcile FORGE MAP HEAD DESIRED OP_DIR ROOT ROOT [ROOT ...]\n       rolling-expand converge [--check-tail] FORGE MAP HEAD DESIRED OP_DIR ROOT ROOT [ROOT ...]\n       rolling-expand converge-status FORGE MAP HEAD DESIRED OP_DIR ROOT ROOT [ROOT ...]\n       rolling-expand owner-count FORGE MAP HEAD ROOT ROOT [ROOT ...]\n       rolling-expand resume OP_DIR\n       rolling-expand rotate FORGE MAP OLD_HEAD SLOT OLD_PIN PORT=PIN --old-owner-fenced OP_DIR ROOT ROOT [ROOT ...]\n       rolling-expand rotate-resume OP_DIR";

#[cfg(target_os = "linux")]
pub(crate) fn run(
    args: &[String],
    after_commit: impl FnMut(&str, usize) -> control::Result<()>,
) -> control::Result<String> {
    control::run(args, after_commit)
}

#[cfg_attr(test, allow(dead_code))]
fn main() -> std::process::ExitCode {
    use std::process::ExitCode;
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    if args.as_slice() == ["--help"] {
        println!("{USAGE}");
        return ExitCode::SUCCESS;
    }
    #[cfg(target_os = "linux")]
    let result = args
        .into_iter()
        .map(|arg| {
            arg.into_string()
                .map_err(|_| "expected UTF-8 arguments".into())
        })
        .collect::<control::Result<Vec<_>>>()
        .and_then(|args| run(&args, |_, _| Ok(())));
    #[cfg(not(target_os = "linux"))]
    let result: Result<String, &str> = Err("rolling-expand requires Linux");
    match result {
        Ok(report) => {
            println!("{report}");
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("rolling-expand: {error}");
            ExitCode::FAILURE
        }
    }
}
