mod context;
#[cfg(target_os = "linux")]
mod native_cli;
#[cfg(target_os = "linux")]
mod operator;
mod process;
#[cfg(target_os = "linux")]
#[allow(dead_code)]
#[path = "../../tests/support/mod.rs"]
mod support;
#[cfg(target_os = "linux")]
#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}
#[cfg(target_os = "linux")]
mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

use std::{env, ffi::OsString, path::PathBuf, process::ExitCode, time::Duration};

const USAGE: &str = "Usage: forge-verify context [--check-only] [--root CHECKOUT] [--ignore FILE] \
                     [--cargo EXECUTABLE] [--target TRIPLE] [--timeout SECONDS]\n       \
                     forge-verify native-cli FORGE_SERVICE\n       \
                     forge-verify native-config FORGE_SERVICE\n       \
                     forge-verify native-health FORGE_SERVICE\n       \
                     forge-verify native-space FORGE_SERVICE\n       \
                     forge-verify native-shutdown FORGE_SERVICE\n       \
                     forge-verify native-maintenance-fences FORGE_SERVICE\n       \
                     forge-verify native-inventory-pins FORGE_SERVICE";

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
            let arg = arg.to_str().ok_or("option is not valid UTF-8")?;
            let (flag, inline) = match arg.split_once('=') {
                Some((flag, value)) => (flag, Some(value)),
                None => (arg, None),
            };
            match flag {
                "--help" | "-h" if inline.is_none() => return Ok(None),
                "--check-only" if inline.is_none() => options.check_only = true,
                "--root" | "--ignore" | "--cargo" | "--target" | "--timeout" => {
                    let value = inline
                        .map(OsString::from)
                        .or_else(|| args.next())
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
    let mut args = env::args_os().skip(1).peekable();
    let result = match args.peek().and_then(|arg| arg.to_str()) {
        #[cfg(target_os = "linux")]
        Some("--native-cli-worker") => {
            args.next();
            Some(native_cli::run_worker(args.by_ref()))
        }
        Some("native-cli") => {
            args.next();
            #[cfg(target_os = "linux")]
            let result = native_cli::run(args.by_ref());
            #[cfg(not(target_os = "linux"))]
            let result = Err("native-cli requires Linux".into());
            Some(result)
        }
        Some(
            command @ ("native-config"
            | "native-health"
            | "native-space"
            | "native-shutdown"
            | "native-maintenance-fences"
            | "native-inventory-pins"),
        ) => {
            let command = command.to_owned();
            args.next();
            #[cfg(target_os = "linux")]
            let result = operator::run(&command, args.by_ref()).map_err(|error| error.to_string());
            #[cfg(not(target_os = "linux"))]
            let result = Err(format!("{command} requires Linux"));
            Some(result)
        }
        _ => None,
    };
    if let Some(result) = result {
        return match result {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                eprintln!("{error}");
                ExitCode::FAILURE
            }
        };
    }
    let options = match Options::parse(args) {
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
    let check_only = options.check_only;
    match context::verify(options) {
        Ok(true) => ExitCode::SUCCESS,
        Ok(false) => ExitCode::FAILURE,
        Err(error) if check_only => {
            eprintln!("service context check: {error}");
            ExitCode::from(2)
        }
        Err(error) => {
            eprintln!("offline build-context check failed: {error}");
            ExitCode::FAILURE
        }
    }
}
