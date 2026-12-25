use super::{Fixture, Output, Result};
use std::{ffi::OsStr, fs, io, path::Path, time::Duration};

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_signal_success_wrong_diagnostic_and_early_output() {
        assert!(
            validate(
                &reply(Some(1), "", "expected error"),
                "expected error",
                Some("")
            )
            .is_ok()
        );
        for output in [
            reply(None, "", "expected error"),
            reply(Some(0), "", "expected error"),
            reply(Some(1), "127.0.0.1:9\n", "expected error"),
            reply(Some(1), "", "another error"),
        ] {
            assert!(validate(&output, "expected error", Some("")).is_err());
        }
        assert!(
            validate(
                &reply(Some(1), "metrics=127.0.0.1:9", "expected error"),
                "expected error",
                Some("metrics=")
            )
            .is_err()
        );
    }

    #[test]
    fn usage_requires_each_operator_command() {
        let usage =
            "quorum-init quorum-router repair-status estimate-growth reconcile reclaim-batch";
        assert!(validate_usage(&reply(Some(1), "", usage)).is_ok());
        for command in usage.split_whitespace() {
            assert!(validate_usage(&reply(Some(1), "", &usage.replace(command, ""))).is_err());
        }
    }

    fn reply(code: Option<i32>, stdout: &str, stderr: &str) -> Output {
        Output {
            code,
            stdout: stdout.into(),
            stderr: stderr.into(),
        }
    }
}

const TIMEOUT: Duration = Duration::from_secs(10);

fn validate_usage(output: &Output) -> Result<()> {
    output.require_code(1)?;
    for command in [
        "quorum-init",
        "quorum-router",
        "repair-status",
        "estimate-growth",
        "reconcile",
        "reclaim-batch",
    ] {
        if !output
            .stderr
            .split_ascii_whitespace()
            .any(|word| word == command)
        {
            return Err(format!("usage text is missing {command}: {output:?}").into());
        }
    }
    Ok(())
}

fn validate(output: &Output, message: &str, forbidden_stdout: Option<&str>) -> Result<()> {
    output.require_code(1)?;
    let premature_output = match forbidden_stdout {
        Some("") => !output.stdout.is_empty(),
        Some(marker) => output.stdout.contains(marker),
        None => false,
    };
    if !output.stderr.contains(message) || premature_output {
        return Err(format!(
            "expected diagnostic {message:?} without premature output: {output:?}"
        )
        .into());
    }
    Ok(())
}

fn no_entries(dir: &Path) -> Result<()> {
    match fs::read_dir(dir) {
        Ok(mut entries) => {
            if let Some(entry) = entries.next() {
                return Err(format!("rejected command created {}", entry?.path().display()).into());
            }
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    Ok(())
}

fn cluster(dir: &OsStr) -> [&OsStr; 4] {
    [
        OsStr::new("cluster"),
        dir,
        OsStr::new("0"),
        OsStr::new("1,2,3"),
    ]
}

fn edge(dir: &OsStr) -> [&OsStr; 4] {
    [
        OsStr::new("cluster-edge"),
        dir,
        OsStr::new("0"),
        OsStr::new("1"),
    ]
}

fn reject_quorum_shape(fixture: &Fixture) -> Result<()> {
    let dir = fixture.root.path().join("invalid-quorum");
    fs::create_dir(&dir)?;
    let config = dir.join("catalog.conf");
    let voters = "19201,19202,19203";
    let owners = "19101,19102,19103";
    for (args, diagnostic) in [
        (&["19201,19202", owners][..], "expected three replica ports"),
        (
            &[voters, "19101,19102,19103,19104"],
            "expected exactly three replica ports",
        ),
        (&["0.0.0.0:19201,19202,19203", owners], "InvalidDigit"),
        (
            &[voters, "http://127.0.0.1:19101,19102,19103"],
            "InvalidDigit",
        ),
        (
            &[voters, owners, "19104,19105,19106", "19107,19108,19109"],
            "expected 1, 2, 4 or 8 initial groups",
        ),
    ] {
        let command: Vec<_> = [OsStr::new("quorum-init"), config.as_os_str()]
            .into_iter()
            .chain(args.iter().copied().map(OsStr::new))
            .collect();
        validate(
            &fixture.capture(&command, &[], TIMEOUT)?,
            diagnostic,
            Some(""),
        )
        .map_err(|error| format!("{command:?}: {error}"))?;
        no_entries(&dir)?;
    }
    let command = [
        OsStr::new("quorum-router"),
        config.as_os_str(),
        OsStr::new("0.0.0.0:19000"),
    ];
    validate(
        &fixture.capture(&command, &[], TIMEOUT)?,
        "InvalidDigit",
        Some(""),
    )
    .map_err(|error| format!("{command:?}: {error}"))?;
    no_entries(&dir)
}

pub(super) fn exercise(fixture: &Fixture) -> Result<()> {
    validate_usage(&fixture.capture(&[], &[], TIMEOUT)?)?;
    reject_quorum_shape(fixture)?;
    let reject =
        |args: &[&OsStr], env: &[(&str, &str)], diagnostic: &str, forbidden_stdout| -> Result<()> {
            validate(
                &fixture.capture(args, env, TIMEOUT)?,
                diagnostic,
                forbidden_stdout,
            )
            .map_err(|error| format!("{args:?} with {env:?}: {error}").into())
        };
    let owner = fixture.root.path().join("invalid-owner");
    reject(
        &[owner.as_os_str(), "0".as_ref()],
        &[("FORGE_MIN_FREE_BYTES", "not-a-number")],
        "FORGE_MIN_FREE_BYTES must be an unsigned byte count",
        None,
    )?;
    no_entries(&owner)?;

    let frontend = ["frontend", "1", "0"].map(OsStr::new);
    reject(
        &frontend,
        &[("FORGE_MIN_FREE_BYTES", "1")],
        "FORGE_MIN_FREE_BYTES applies only to storage",
        Some("metrics="),
    )?;
    reject(
        &frontend,
        &[
            ("FORGE_FRONTEND_RAM_BYTES", "0"),
            ("FORGE_FRONTEND_RAM_COALESCE", "2"),
        ],
        "FORGE_FRONTEND_RAM_COALESCE must be 0 or 1",
        Some(""),
    )?;

    for (dir, setting) in [
        ("bad-budget", "FORGE_CLUSTER_READ_FALLBACK"),
        ("bad-parallel", "FORGE_CLUSTER_PARALLEL"),
        ("bad-verify", "FORGE_LOCAL_VERIFY"),
    ] {
        reject(
            &cluster(fixture.root.path().join(dir).as_os_str()),
            &[(setting, "2")],
            &format!("{setting} must be 0 or 1"),
            None,
        )?;
    }
    reject(
        &edge(fixture.root.path().join("absent-edge").as_os_str()),
        &[("FORGE_MIRROR_ACKS", "2")],
        "edge requires strict acknowledgements",
        None,
    )?;
    let scratch = fixture.root.path().as_os_str();
    for args in [&frontend[..], &edge(scratch)] {
        reject(
            args,
            &[("FORGE_LOCAL_VERIFY", "1")],
            "local verification requires an owner or cluster authority",
            None,
        )?;
    }
    for args in [cluster(scratch), edge(scratch)] {
        reject(
            &args,
            &[("FORGE_EDGE_REPAIR", "1")],
            "edge repair requires FORGE_MIRROR_ACKS=2",
            None,
        )?;
        reject(
            &args,
            &[("FORGE_EDGE_REPAIR", "2")],
            "FORGE_EDGE_REPAIR must be 0 or 1",
            None,
        )?;
    }
    let router = fixture.root.path().join("invalid-router");
    reject(
        &cluster(router.as_os_str()),
        &[("FORGE_MIN_FREE_BYTES", "1")],
        "FORGE_MIN_FREE_BYTES is unsupported on cluster routers",
        None,
    )?;
    no_entries(&router)?;
    println!(
        "Checked usage, malformed owner and quorum config, and frontend/router role rejection."
    );
    Ok(())
}
