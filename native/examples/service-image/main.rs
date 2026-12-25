//! Offline runtime smoke check for a locally built Forge service image.
#![forbid(unsafe_code)]

#[cfg(unix)]
#[path = "../tooling/capture.rs"]
mod capture;
mod docker;
mod fixture;
mod smoke;

use std::{process::ExitCode, time::Duration};

const USAGE: &str = "usage: service-image [--startup-timeout SECONDS] [--stop-timeout SECONDS] IMAGE\n       service-image --self-test";

#[derive(Debug)]
enum Mode {
    Help,
    SelfTest,
    Run(String, smoke::Settings),
}

fn parse(args: Vec<String>) -> Result<Mode, String> {
    if args.as_slice() == ["--self-test"] {
        return Ok(Mode::SelfTest);
    }
    let mut args = args.into_iter();
    let mut settings = smoke::Settings::default();
    let mut image = None;
    let mut positional = false;
    while let Some(arg) = args.next() {
        if !positional {
            let (flag, inline) = arg
                .split_once('=')
                .map_or((arg.as_str(), None), |(key, val)| (key, Some(val)));
            match flag {
                "--help" | "-h" if inline.is_none() => return Ok(Mode::Help),
                "--" => {
                    positional = true;
                    continue;
                }
                "--startup-timeout" | "--stop-timeout" => {
                    let val = inline
                        .map(str::to_owned)
                        .or_else(|| args.next())
                        .ok_or("timeout requires seconds")?;
                    if flag == "--startup-timeout" {
                        settings.startup = val
                            .parse::<f64>()
                            .ok()
                            .and_then(|n| Duration::try_from_secs_f64(n).ok())
                            .filter(|n| !n.is_zero())
                            .ok_or("startup timeout must be positive and finite")?;
                    } else {
                        settings.stop = val
                            .parse::<u64>()
                            .ok()
                            .filter(|&n| n != 0 && n <= u64::MAX - 5)
                            .ok_or("stop timeout must be a positive integer")?;
                    }
                    continue;
                }
                _ if arg.starts_with('-') => return Err(format!("unrecognized option {arg:?}")),
                _ => {}
            }
        }
        if arg.is_empty() || image.replace(arg).is_some() {
            return Err("expected one local image tag or ID".into());
        }
    }
    let image = image.ok_or("image is required unless --self-test is used")?;
    Ok(Mode::Run(image, settings))
}

#[cfg(unix)]
fn runtime(image: &str, settings: &smoke::Settings) -> Result<(), String> {
    let names = smoke::Names::random()?;
    let mut docker = docker::Cli::local()?;
    let report = smoke::run(&mut docker, image, settings, &names, |msg| {
        eprintln!("{msg}")
    })?;
    println!(
        "PASS: local image {} ran nonroot with read-only rootfs",
        &report.image_id[..19]
    );
    println!("PASS: network-isolated loopback service and named volume marker survived restart");
    println!(
        "PASS: docker stop returned before timeout ({:.2}s)",
        report.stopped_in.as_secs_f64()
    );
    println!("NOTE: this checks bounded process exit; it does not prove in-flight RPC draining");
    Ok(())
}

#[cfg(not(unix))]
fn runtime(_image: &str, _settings: &smoke::Settings) -> Result<(), String> {
    Err("the Docker runtime check requires a Unix host".into())
}

fn main() -> ExitCode {
    let mode = match std::env::args_os()
        .skip(1)
        .map(|arg| {
            arg.into_string()
                .map_err(|_| "arguments must be UTF-8".to_owned())
        })
        .collect::<Result<Vec<_>, _>>()
        .and_then(parse)
    {
        Ok(mode) => mode,
        Err(err) => {
            eprintln!("{err}\n{USAGE}");
            return ExitCode::from(2);
        }
    };
    match mode {
        Mode::Help => println!("{USAGE}"),
        Mode::SelfTest => {
            fixture::self_test();
            println!("PASS: offline full-sequence, timeout, rootfs, ID, and cleanup checks");
        }
        Mode::Run(image, settings) => {
            if let Err(err) = runtime(&image, &settings) {
                eprintln!("service image check failed: {err}");
                return ExitCode::FAILURE;
            }
        }
    }
    ExitCode::SUCCESS
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cli_accepts_local_image_and_validated_timeouts() {
        let args = |args: &[&str]| parse(args.iter().map(|arg| (*arg).to_owned()).collect());
        let Mode::Run(tag, settings) =
            args(&["local:tag", "--startup-timeout=1.25", "--stop-timeout", "5"]).unwrap()
        else {
            panic!("expected runtime mode");
        };
        assert_eq!(tag, "local:tag");
        assert_eq!(settings.startup, Duration::from_millis(1250));
        assert_eq!(settings.stop, 5);
        assert!(matches!(args(&["--self-test"]), Ok(Mode::SelfTest)));
        for invalid in [
            &[][..],
            &["--self-test", "local:tag"],
            &["local:tag", "--startup-timeout=NaN"],
            &["local:tag", "--startup-timeout=0"],
            &["local:tag", "--stop-timeout=0"],
            &["local:tag", "--stop-timeout=18446744073709551615"],
            &["a", "b"],
        ] {
            assert!(args(invalid).is_err(), "{invalid:?}");
        }
    }
}
