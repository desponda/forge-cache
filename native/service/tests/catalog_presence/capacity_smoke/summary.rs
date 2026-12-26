use super::*;

fn report(root: &TestRoot, config: &Path, expected_exit: i32) -> String {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command.env_clear().arg("quorum-summary").arg(config);
    let (reader, writer) = io::pipe().unwrap();
    let child = root.start_report(command, writer).unwrap();
    let result = child.wait(START).expect("quorum-summary deadline");
    let mut stdout = String::new();
    reader.take(4097).read_to_string(&mut stdout).unwrap();
    assert!(stdout.len() <= 4096, "unexpectedly large summary");
    assert_eq!(
        result.status.code(),
        Some(expected_exit),
        "{result:?}: {stdout:?}"
    );
    assert_eq!(result.stderr.is_empty(), expected_exit == 0, "{result:?}");
    stdout
}

fn field<'a>(output: &'a str, label: &str) -> &'a str {
    let mut lines = output
        .lines()
        .filter_map(|line| line.trim_start().strip_prefix(label));
    let value = lines
        .next()
        .unwrap_or_else(|| panic!("missing {label:?} in {output}"));
    assert!(lines.next().is_none(), "duplicate {label:?} in {output}");
    value.trim()
}

fn numbers(text: &str) -> Vec<u64> {
    text.split(|c: char| !c.is_ascii_digit() && c != '-')
        .filter(|word| !word.is_empty())
        .map(|word| word.parse().unwrap())
        .collect()
}

fn filesystem(text: &str) -> [u64; 2] {
    let (payload, index) = text
        .split_once(", index")
        .expect("distinct payload and index readings");
    assert!(payload.contains("payload"), "{text}");
    let [payload] = numbers(payload)
        .try_into()
        .expect("one payload filesystem reading");
    let [index] = numbers(index)
        .try_into()
        .expect("one index filesystem reading");
    [payload, index]
}

pub(super) fn expect(
    root: &TestRoot,
    config: &Path,
    ports: [u16; 3],
    missing: Option<u16>,
    quota: [u64; 3],
) {
    let stdout = report(root, config, i32::from(missing.is_some()));
    let quorum = field(&stdout, "Quorum:");
    for invariant in [
        "active",
        "generation 1",
        "CONFIG revision 1",
        "required ACKs: 3",
    ] {
        assert!(quorum.contains(invariant), "{stdout}");
    }
    let observation = field(&stdout, "Capacity observation:");
    let quality = if missing.is_some() {
        "incomplete"
    } else {
        "complete"
    };
    assert_eq!(observation.split_whitespace().next(), Some(quality));
    let group = field(&stdout, "Group 0 ");
    assert!(group.contains("active"), "{stdout}");
    assert_eq!(
        numbers(group),
        [1, 65_536],
        "weight and bucket count: {stdout}"
    );
    // These remainders come from the small independent catalog ledger.
    // They are unrelated to the underlying owners' physical headroom.
    assert_eq!(
        numbers(field(&stdout, "Catalog headroom:")),
        [1, 2, 4],
        "{stdout}"
    );
    let policies = field(&stdout, "Pending repairs and replacement slots:");
    assert!(policies.contains("three-ACK mode"), "{stdout}");
    assert!(
        matches!(
            policies.split_whitespace().next(),
            Some("disabled" | "unavailable")
        ),
        "{stdout}"
    );

    let mut minima = [u64::MAX; 2];
    for port in ports {
        let owner = field(&stdout, &format!("Port {port}:"));
        if Some(port) == missing {
            assert!(owner.contains("transport error"), "{stdout}");
            assert!(owner.contains("capacity unknown"), "{stdout}");
        } else {
            assert!(owner.contains("pinned sample"), "{stdout}");
            let (_, readings) = owner
                .split_once("filesystem")
                .expect("per-owner filesystem readings");
            for (minimum, value) in minima.iter_mut().zip(filesystem(readings)) {
                *minimum = (*minimum).min(value);
            }
        }
    }
    let quota_report = field(&stdout, "Group quota minima:");
    if missing.is_some() {
        assert_eq!(quota_report, "unknown", "{stdout}");
        assert_eq!(
            field(&stdout, "Group filesystem samples:"),
            "incomplete",
            "{stdout}"
        );
        assert!(!stdout.contains("Group filesystem minima:"), "{stdout}");
    } else {
        assert_eq!(numbers(quota_report), quota, "{stdout}");
        assert_eq!(
            filesystem(field(&stdout, "Group filesystem minima:")),
            minima,
            "{stdout}"
        );
    }
}
