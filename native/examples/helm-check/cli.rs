use super::{manifest, quantity::Quantity, resources, storage};
use serde_json::Value;
use std::{
    ffi::{OsStr, OsString},
    fs::File,
    io::{self, Read, Write},
    path::Path,
};

const MAX_MANIFEST_BYTES: usize = 1 << 20;
const TARGETS: [&str; 4] = [
    "--cpu-target",
    "--memory-target",
    "--pvc-capacity",
    "--disk-overhead",
];

pub(super) fn run(args: &[OsString]) -> Result<bool, String> {
    execute(args, io::stdin().lock(), io::stdout().lock())
}

fn execute(args: &[OsString], input: impl Read, mut output: impl Write) -> Result<bool, String> {
    let Some((command, args)) = args.split_first() else {
        return Err("expected a resources or storage command".into());
    };
    match command.to_str() {
        Some("resources") => run_resources(args, input, &mut output)
            .map_err(|error| format!("Owner resource check failed: {error}")),
        Some("storage") => run_storage(args, &mut output)
            .map_err(|error| format!("Storage preflight failed: {error}")),
        _ => Err(format!("unknown Helm check command {command:?}")),
    }
}

fn option_like(arg: &OsStr) -> bool {
    let Some(rest) = arg.as_encoded_bytes().strip_prefix(b"-") else {
        return false;
    };
    if rest.is_empty() {
        return false;
    }
    // The legacy argument parser treats negative integers and decimals as
    // operands. Quantity validation still rejects them when selected.
    let negative_number = rest.iter().all(|byte| byte.is_ascii_digit())
        || rest
            .iter()
            .position(|&byte| byte == b'.')
            .is_some_and(|point| {
                rest[..point].iter().all(|byte| byte.is_ascii_digit())
                    && !rest[point + 1..].is_empty()
                    && rest[point + 1..].iter().all(|byte| byte.is_ascii_digit())
            });
    !negative_number
}

fn resource_arguments(args: &[OsString]) -> Result<(&OsStr, resources::Targets), String> {
    let mut options = true;
    let mut arguments = args.iter().map(OsString::as_os_str);
    let mut manifest = None;
    let mut quantities = [None; TARGETS.len()];
    while let Some(arg) = arguments.next() {
        if options && arg == "--" {
            options = false;
        } else if options && option_like(arg) {
            let text = arg.to_str().ok_or("resource option must be UTF-8")?;
            let (name, inline) = text
                .split_once('=')
                .map_or((text, None), |(name, raw)| (name, Some(OsStr::new(raw))));
            let index = TARGETS
                .iter()
                .position(|&flag| name == flag)
                .ok_or_else(|| format!("unknown resource option {name}"))?;
            let value = inline
                .or_else(|| arguments.next().filter(|next| !option_like(next)))
                .ok_or_else(|| format!("{name} requires a quantity"))?;
            quantities[index] = Some(value);
        } else if manifest.replace(arg).is_some() {
            return Err("expected one rendered manifest path or -".into());
        }
    }
    let input = manifest.ok_or("expected one rendered manifest path or -")?;
    let [cpu_target, memory_target, pvc_capacity, disk_overhead] =
        quantities.map(|raw| raw.map(parse_quantity).transpose());
    Ok((
        input,
        resources::Targets {
            cpu_target: cpu_target?,
            memory_target: memory_target?,
            pvc_capacity: pvc_capacity?,
            disk_overhead: disk_overhead?,
        },
    ))
}

fn parse_quantity(raw: &OsStr) -> Result<Quantity, String> {
    Quantity::parse(raw.to_str().ok_or("quantity must be UTF-8")?)
}

fn storage_paths(args: &[OsString]) -> Result<[&OsStr; 2], String> {
    let mut options = true;
    let mut paths = Vec::with_capacity(2);
    for arg in args.iter().map(OsString::as_os_str) {
        if options && arg == "--" {
            options = false;
        } else if options && option_like(arg) {
            return Err(format!("unknown storage option {arg:?}"));
        } else if paths.len() < 2 {
            paths.push(arg);
        } else {
            return Err("expected current and target manifest paths".into());
        }
    }
    paths
        .try_into()
        .map_err(|_| "expected current and target manifest paths".into())
}

fn read_manifest(input: impl Read, lexical: bool) -> Result<Vec<Value>, String> {
    let mut bytes = Vec::new();
    input
        .take(MAX_MANIFEST_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|error| error.to_string())?;
    if bytes.len() > MAX_MANIFEST_BYTES {
        return Err("rendered manifest exceeds 1 MiB".into());
    }
    let text =
        std::str::from_utf8(&bytes).map_err(|error| format!("manifest is not UTF-8: {error}"))?;
    manifest::parse(text, lexical)
}

fn read_path(path: &OsStr, lexical: bool) -> Result<Vec<Value>, String> {
    let path = Path::new(path);
    let file = File::open(path).map_err(|error| format!("{}: {error}", path.display()))?;
    read_manifest(file, lexical).map_err(|error| format!("{}: {error}", path.display()))
}

fn run_resources(
    args: &[OsString],
    input: impl Read,
    output: &mut impl Write,
) -> Result<bool, String> {
    let (path, targets) = resource_arguments(args)?;
    let documents = if path == "-" {
        read_manifest(input, true)?
    } else {
        read_path(path, true)?
    };
    let report = resources::plan(&documents, &targets)?;
    let passed = report["errors"]
        .as_array()
        .ok_or("sizing report is missing its errors list")?
        .is_empty();
    serde_json::to_writer_pretty(&mut *output, &report).map_err(|error| error.to_string())?;
    output
        .write_all(b"\n")
        .and_then(|()| output.flush())
        .map_err(|error| error.to_string())?;
    Ok(passed)
}

fn run_storage(args: &[OsString], output: &mut impl Write) -> Result<bool, String> {
    let [current, target] = storage_paths(args)?;
    let current = read_path(current, false)?;
    let target = read_path(target, false)?;
    report_storage(&current, &target, output)?;
    Ok(true)
}

fn report_storage(
    current: &[Value],
    target: &[Value],
    output: &mut impl Write,
) -> Result<(), String> {
    storage::compare(current, target)?;
    let name = current
        .iter()
        .find(|document| document["kind"] == "StatefulSet")
        .and_then(|owner| owner["metadata"]["name"].as_str())
        .ok_or("expected a StatefulSet name")?;
    writeln!(output, "Storage selection is unchanged for {name}")
        .and_then(|()| output.flush())
        .map_err(|error| error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    const OWNER: &str = "\
kind: StatefulSet
metadata:
  name: forge-fixture
  labels:
    app.kubernetes.io/name: forge-cache
spec:
  replicas: 1
  template:
    spec:
      containers:
        - name: cache
          command:
            - forge-service
          args:
            - /data
            - '9092'
          volumeMounts:
            - name: data
              mountPath: /data
          env:
            - name: FORGE_MAX_BYTES
              value: '1073741824'
            - name: FORGE_MAX_OBJECTS
              value: '20'
            - name: FORGE_MAX_PARTS
              value: '30'
      volumes:
        - name: data
          persistentVolumeClaim:
            claimName: bound-cache
            readOnly: false
";

    fn arguments<const N: usize>(args: [&str; N]) -> [OsString; N] {
        args.map(OsString::from)
    }

    #[test]
    fn resource_flags_interleave_with_paths_and_the_last_value_wins() {
        let args = arguments([
            "--cpu-target=invalid",
            "--disk-overhead=2Gi",
            "-",
            "--cpu-target",
            "250.5m",
            "--memory-target=64Mi",
            "--pvc-capacity",
            "8Gi",
        ]);
        let (path, targets) = resource_arguments(&args).unwrap();
        assert_eq!(path, "-");
        assert_eq!(targets.cpu_target.unwrap().ceil(1000), 251);
        assert_eq!(targets.memory_target.unwrap().ceil(1), 64 << 20);
        assert_eq!(targets.pvc_capacity.unwrap().ceil(1), 8 << 30);
        assert_eq!(targets.disk_overhead.unwrap().ceil(1), 2 << 30);
        let args = arguments(["--", "--manifest"]);
        assert_eq!(resource_arguments(&args).unwrap().0, "--manifest");
        assert_eq!(
            storage_paths(&arguments(["--", "--current", "--next"])).unwrap(),
            ["--current", "--next"].map(OsStr::new)
        );
    }

    #[test]
    fn argument_errors_precede_input_and_emit_no_report() {
        for args in [
            arguments(["resources", "-", "--memory-target", "--pvc-capacity=8Gi"]),
            arguments(["resources", "-", "--unrecognized=1", "--cpu-target=250m"]),
            arguments([
                "resources",
                "-",
                "--cpu-target=broken",
                "--pvc-capacity=8Gi",
            ]),
            arguments(["storage", "current", "next", "unexpected"]),
        ] {
            let mut output = Vec::new();
            assert!(execute(&args, &b""[..], &mut output).is_err());
            assert!(output.is_empty());
        }
    }

    #[test]
    fn resource_stdin_reports_failures_as_json_and_invalid_input_as_errors() {
        let mut output = Vec::new();
        for (capacity, pass) in [("8Gi", true), ("1Gi", false)] {
            let args = arguments(["resources", "--pvc-capacity", capacity, "-"]);
            output.clear();
            assert_eq!(execute(&args, OWNER.as_bytes(), &mut output).unwrap(), pass);
            assert_eq!(output.last(), Some(&b'\n'));
            let report: Value = serde_json::from_slice(&output).unwrap();
            assert_eq!(report["owner"], "forge-fixture");
            assert_eq!(report["errors"].as_array().unwrap().is_empty(), pass);
            assert_eq!(report["pvc"]["claim"], "bound-cache");
        }
        output.clear();
        let error = execute(&arguments(["resources", "-"]), &b"\xff"[..], &mut output).unwrap_err();
        assert!(error.starts_with("Owner resource check failed: manifest is not UTF-8"));
        assert!(output.is_empty());
    }

    #[test]
    fn input_limit_applies_before_manifest_parsing() {
        let mut data = Cursor::new(vec![b' '; MAX_MANIFEST_BYTES + 20]);
        for lexical in [false, true] {
            data.set_position(0);
            assert_eq!(
                read_manifest(&mut data, lexical).unwrap_err(),
                "rendered manifest exceeds 1 MiB"
            );
            assert_eq!(data.position(), MAX_MANIFEST_BYTES as u64 + 1);
        }
    }

    #[test]
    fn storage_reports_unchanged_selection_only_after_comparing_both_manifests() {
        let current = manifest::parse(OWNER, false).unwrap();
        let mut target = current.clone();
        let mut output = Vec::new();
        report_storage(&current, &target, &mut output).unwrap();
        assert_eq!(
            output,
            b"Storage selection is unchanged for forge-fixture\n"
        );
        output.clear();
        target[0]["spec"]["template"]["spec"]["volumes"][0]["persistentVolumeClaim"]["claimName"] =
            Value::from("replacement");
        let error = report_storage(&current, &target, &mut output).unwrap_err();
        assert!(error.starts_with("storage selection changed."));
        assert!(output.is_empty());
    }
}
