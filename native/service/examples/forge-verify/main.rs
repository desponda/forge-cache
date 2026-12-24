mod context;
mod process;

use std::{env, ffi::OsString, path::PathBuf, process::ExitCode, time::Duration};

const USAGE: &str = "Usage: forge-verify context [--check-only] [--root CHECKOUT] [--ignore FILE] \
                     [--cargo EXECUTABLE] [--target TRIPLE] [--timeout SECONDS]";

struct Options {
    root: PathBuf,
    ignore: Option<PathBuf>,
    cargo: OsString,
    target: Option<String>,
    timeout: Duration,
    check_only: bool,
}

impl Options {
    fn parse(mut args: impl Iterator<Item = OsString>) -> Result<Option<Self>, String> {
        let command = args.next();
        if matches!(
            command.as_deref().and_then(|arg| arg.to_str()),
            Some("--help" | "-h")
        ) {
            return Ok(None);
        }
        if command.as_deref().and_then(|arg| arg.to_str()) != Some("context") {
            return Err("expected the context subcommand".into());
        }
        let mut options = Self {
            root: PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../.."),
            ignore: None,
            cargo: env::var_os("CARGO").unwrap_or_else(|| "cargo".into()),
            target: None,
            timeout: Duration::from_secs(1800),
            check_only: false,
        };
        while let Some(arg) = args.next() {
            let flag = arg.to_str().ok_or("option is not valid UTF-8")?;
            match flag {
                "--help" | "-h" => return Ok(None),
                "--check-only" => options.check_only = true,
                "--root" | "--ignore" | "--cargo" | "--target" | "--timeout" => {
                    let value = args
                        .next()
                        .ok_or_else(|| format!("{flag} requires a value"))?;
                    match flag {
                        "--root" => options.root = value.into(),
                        "--ignore" => options.ignore = Some(value.into()),
                        "--cargo" => options.cargo = value,
                        "--target" => {
                            let value = value
                                .into_string()
                                .map_err(|_| "target is not valid UTF-8")?;
                            if value.is_empty() {
                                return Err("target must not be empty".into());
                            }
                            options.target = Some(value);
                        }
                        "--timeout" => {
                            let seconds: u64 = value
                                .to_str()
                                .and_then(|text| text.parse().ok())
                                .filter(|seconds| *seconds > 0)
                                .ok_or("--timeout must be a positive integer number of seconds")?;
                            options.timeout = Duration::from_secs(seconds);
                        }
                        _ => unreachable!(),
                    }
                }
                _ => return Err(format!("unknown option {flag}")),
            }
        }
        if options.ignore.is_some() && !options.check_only {
            return Err("--ignore requires --check-only".into());
        }
        Ok(Some(options))
    }
}

fn main() -> ExitCode {
    let options = match Options::parse(env::args_os().skip(1)) {
        Ok(Some(options)) => options,
        Ok(None) => {
            println!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Err(error) => {
            eprintln!("{error}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    match context::verify(options) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("context check failed: {error}");
            ExitCode::FAILURE
        }
    }
}
