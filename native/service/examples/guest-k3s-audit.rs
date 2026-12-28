//! With Helm on PATH: cargo run --offline --locked --manifest-path native/service/Cargo.toml --example guest-k3s-audit
//! Renders the actual audit and chart templates offline and exercises the lab
//! shell guards with local kubectl stand-ins.

#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;
#[allow(dead_code)]
#[path = "forge-verify/process.rs"]
mod process;

use serde_json::{Map, Value, json};
use std::{
    collections::BTreeMap,
    env, fs,
    io::{self, Read, Write},
    path::Path,
    process::{Command, ExitCode},
    time::{Duration, Instant},
};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const RUNNER: &str = include_str!("../../../test/k3s/smoke.sh");
const CHART_RUNNER: &str = include_str!("../../../test/k3s/chart/smoke.sh");
const UID: &str = "audit-uid";
const POD: &str = "pod/forge-owner3-audit";
const OUTPUT_LIMIT: usize = 8192;
const RENDER_LIMIT: Duration = Duration::from_secs(5);
const TRACE_LIMIT: u64 = 256;
const TRACE_HEADER: &[u8] = b"forge-k3s-audit-fixture\n";
const CASES: [&str; 15] = [
    "normal",
    "explicit-writable",
    "subPath",
    "subPathExpr",
    "wrong-volume",
    "wrong-claim",
    "mount-readonly",
    "claim-readonly",
    "ambiguous-mount",
    "sidecar",
    "changed-after-read",
    "create-timeout",
    "delete-conflict",
    "delete-stuck",
    "delete-wait-timeout",
];
const HARNESS: &str = r#"
set -efu
scratch=$PWD/scratch
audit_pod=forge-owner3-audit
audit_create_pending=no
audit_uid=
audit_restore=no
owner3=forge-owner3
after_owner3='old-uid data-forge-owner3-0 claim-uid pv-name pv-uid'
generation=1
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
kc() { "$AUDIT_EXEC" fake-kc "$@"; }
assert_volume() { [ "$1" = "$after_owner3" ]; }
assert_replaced() { [ "${1%% *}" != "${2%% *}" ] && [ "${1#* }" = "${2#* }" ]; }
scale_down() { :; }
scale_up() {
    touch restore-attempted
    [ ! -f present ] && touch restored
}
rollout() { :; }
pod_identity() { printf '%s\n' 'restored-uid data-forge-owner3-0 claim-uid pv-name pv-uid'; }
validate() { cat >/dev/null; }
wait_health() { :; }
"#;

fn require(condition: bool, message: &str) -> Result<()> {
    if !condition {
        return Err(message.into());
    }
    Ok(())
}

fn audit_functions() -> Result<&'static str> {
    let start = RUNNER
        .find("\nprint_receipt()")
        .ok_or("missing audit functions")?;
    let (body, _) = RUNNER[start..]
        .split_once("\nkc 15 get nodes")
        .ok_or("missing runner entrypoint")?;
    Ok(body)
}

fn audit_template() -> Result<&'static str> {
    go_template(audit_functions()?)
}

fn go_template(source: &str) -> Result<&str> {
    let (_, rest) = source
        .split_once("'go-template=")
        .ok_or("missing kubectl template")?;
    Ok(rest.split_once('\'').ok_or("unclosed kubectl template")?.0)
}

fn pod(case: &str) -> Value {
    let mut mount = json!({"name":"data","mountPath":"/data"});
    let mut claim = json!({"claimName":"data-forge-owner3-0"});
    match case {
        "subPath" | "subPathExpr" => mount[case] = json!("wrong"),
        "wrong-volume" => mount["name"] = json!("other"),
        "wrong-claim" => claim["claimName"] = json!("wrong"),
        "mount-readonly" => mount["readOnly"] = json!(true),
        "claim-readonly" => claim["readOnly"] = json!(true),
        "explicit-writable" => {
            mount["readOnly"] = json!(false);
            claim["readOnly"] = json!(false);
        }
        _ => {}
    }
    let mut mounts = vec![mount.clone()];
    if case == "ambiguous-mount" {
        mounts.push(mount);
    }
    let mut containers = vec![json!({"name":"cache","volumeMounts":mounts})];
    if case == "sidecar" {
        containers.push(json!({"name":"other"}));
    }
    json!({
        "metadata":{"uid":UID,"name":"forge-owner3-audit","namespace":"default"},
        "spec":{"nodeName":"forge-node4","containers":containers,
            "volumes":[{"name":"data","persistentVolumeClaim":claim}]}
    })
}

fn write_chart(chart: &Path, template: &str) -> Result<()> {
    fs::create_dir_all(chart.join("templates"))?;
    fs::write(
        chart.join("Chart.yaml"),
        "apiVersion: v2\nname: audit\nversion: 0.0.0\n",
    )?;
    fs::write(chart.join("templates/result.yaml"), template)?;
    Ok(())
}

fn helm_template(root: &Path, chart: &Path, release: &str, values: &Path) -> Result<Command> {
    let path = env::var_os("PATH").ok_or("Helm must be on PATH")?;
    let mut helm = Command::new("helm");
    helm.env_clear()
        .env("PATH", path)
        .env("HELM_CACHE_HOME", root.join("helm-cache"))
        .env("HELM_CONFIG_HOME", root.join("helm-config"))
        .env("HELM_DATA_HOME", root.join("helm-data"))
        .arg("template")
        .arg(release)
        .arg(chart)
        .arg("-f")
        .arg(values);
    Ok(helm)
}

// The first invocation may borrow one render slot for cold startup. Charge
// only time in Helm, leaving the separate shell guard deadlines unchanged.
fn render(helm: &mut Command, remaining: &mut Duration, limit: Duration) -> Result<Vec<u8>> {
    let timeout = limit.min(*remaining);
    require(!timeout.is_zero(), "Helm render budget exhausted")?;
    let start = Instant::now();
    let bytes = process::run_with_limit(helm, timeout, OUTPUT_LIMIT)?;
    let elapsed = start.elapsed();
    // The process helper can observe completed pipes on its last poll.
    require(elapsed < timeout, "Helm render deadline exceeded")?;
    *remaining -= elapsed;
    require(!bytes.is_empty(), "empty Helm render")?;
    Ok(bytes)
}

fn render_witnesses(root: &Path, remaining: &mut Duration) -> Result<BTreeMap<String, String>> {
    let chart = root.join("chart");
    write_chart(
        &chart,
        &format!(
            "apiVersion: v1\nkind: ConfigMap\nmetadata:\n  name: result\ndata:\n\
             {{{{ range $case, $pod := .Values.pods }}}}  {{{{ $case }}}}: \"{{{{ with $pod }}}}{}{{{{ end }}}}\"\n{{{{ end }}}}",
            audit_template()?
        ),
    )?;
    let pods = CASES
        .into_iter()
        .map(|case| (case.to_owned(), pod(case)))
        .collect::<Map<_, _>>();
    let values = root.join("pods.json");
    fs::write(&values, serde_json::to_vec(&json!({"pods":pods}))?)?;
    let mut helm = helm_template(root, &chart, "audit", &values)?;
    let out = render(&mut helm, remaining, RENDER_LIMIT * 2)?;
    let mut result = BTreeMap::new();
    for line in std::str::from_utf8(&out)?.lines() {
        let Some((key, value)) = line
            .strip_prefix("  ")
            .and_then(|line| line.split_once(": "))
        else {
            continue;
        };
        if CASES.contains(&key) {
            require(
                result
                    .insert(key.to_owned(), serde_json::from_str(value)?)
                    .is_none(),
                "duplicate Helm witness",
            )?;
        }
    }
    require(result.len() == CASES.len(), "missing Helm witnesses")?;
    Ok(result)
}

fn fake_kc(args: &[String]) -> Result<ExitCode> {
    let case = env::var("AUDIT_CASE")?;
    require(CASES.contains(&case.as_str()), "unknown fixture case")?;
    let [limit, command, target, options @ ..] = args else {
        return Err("invalid fake kubectl arguments".into());
    };
    let timeout = match command.as_str() {
        "get" => "15",
        "create" => "30",
        "wait" => "65",
        "exec" => "60",
        "delete" => "20",
        _ => return Err("unexpected fake kubectl command".into()),
    };
    require(limit == timeout, "incorrect kubectl deadline")?;
    let mut trace = fs::OpenOptions::new()
        .read(true)
        .append(true)
        .open("trace")?;
    let mut header = [0; TRACE_HEADER.len()];
    trace.read_exact(&mut header)?;
    require(
        header.as_slice() == TRACE_HEADER,
        "fake kubectl must run in a fixture directory",
    )?;
    require(
        trace.metadata()?.len() < TRACE_LIMIT,
        "too many fake kubectl calls",
    )?;
    writeln!(&trace, "{command}")?;
    let present = Path::new("present");
    let read = Path::new("read");
    let timeout = ExitCode::from(124);
    let mut stdin = io::stdin().take(OUTPUT_LIMIT as u64 + 1);
    match (command.as_str(), target.as_str()) {
        ("get", POD) => match options.last().map(String::as_str) {
            Some("name") if present.exists() => println!("{POD}"),
            Some("jsonpath={.metadata.uid}") if present.exists() => println!("{UID}"),
            Some("name" | "jsonpath={.metadata.uid}") => {}
            Some(format) if format.strip_prefix("go-template=") == Some(audit_template()?) => {
                require(present.exists(), "mount lookup for a missing audit pod")?;
                let file = if read.exists() {
                    "witness-after"
                } else {
                    "witness-before"
                };
                print!("{}", fs::read_to_string(file)?);
            }
            _ => return Err("unexpected audit pod lookup".into()),
        },
        ("get", "statefulset/forge-owner3") => println!("0"),
        ("create", "-f") => {
            let mut manifest = String::new();
            stdin.read_to_string(&mut manifest)?;
            require(
                options == ["-", "-o", "jsonpath={.metadata.uid}"]
                    && manifest.len() <= OUTPUT_LIMIT
                    && manifest.lines().next() == Some("apiVersion: v1"),
                "invalid audit create request",
            )?;
            fs::File::create(present)?;
            if case == "create-timeout" {
                return Ok(timeout);
            }
            println!("{UID}");
        }
        ("wait", POD) => {
            if options == ["--for=delete", "--timeout=60s"] {
                if matches!(case.as_str(), "delete-wait-timeout" | "delete-stuck") {
                    return Ok(timeout);
                }
                require(!present.exists(), "delete wait preceded removal")?;
            } else {
                require(
                    options == ["--for=condition=Ready", "--timeout=60s"] && present.exists(),
                    "readiness wait did not follow a confirmed create",
                )?;
                fs::File::create("ready")?;
            }
        }
        ("exec", POD) => {
            require(
                options
                    == [
                        "-c",
                        "cache",
                        "--",
                        "/usr/local/bin/guest-load",
                        "verify",
                        "9092",
                        "0",
                        "48",
                    ]
                    && present.exists()
                    && Path::new("ready").exists(),
                "unexpected direct workload command",
            )?;
            fs::File::create(read)?;
            println!("{{}}");
        }
        ("delete", "--raw") => {
            let mut bytes = Vec::new();
            stdin.read_to_end(&mut bytes)?;
            require(
                options
                    == [
                        "/api/v1/namespaces/default/pods/forge-owner3-audit",
                        "-f",
                        "-",
                    ]
                    && bytes.len() <= OUTPUT_LIMIT
                    && serde_json::from_slice::<Value>(&bytes)?
                        == json!({"apiVersion":"v1","kind":"DeleteOptions","preconditions":{"uid":UID}}),
                "missing audit delete UID precondition",
            )?;
            if case == "delete-conflict" {
                return Ok(ExitCode::FAILURE);
            }
            if case != "delete-stuck" {
                fs::remove_file(present)?;
            }
        }
        _ => return Err("unexpected fake kubectl request".into()),
    }
    Ok(ExitCode::SUCCESS)
}

fn check_chart_rollout(root: &Path, remaining: &mut Duration) -> Result<()> {
    let (preflight, _) = CHART_RUNNER
        .split_once("\nstarted=yes\nkc 60 create ")
        .ok_or("missing initial chart create boundary")?;
    let start = preflight
        .find("\ncheck_chart_manifest()")
        .ok_or("missing chart render guard")?;
    let (guard, _) = preflight[start..]
        .split_once("\nclaim_identity()")
        .ok_or("missing chart render guard boundary")?;
    let projection = go_template(guard)?;
    let cwd = env::current_dir()?;
    let checkout = cwd
        .ancestors()
        .find(|path| path.join("test/k3s/chart/values.yaml").is_file())
        .ok_or("run the fixture from the Forge Cache checkout")?;
    let chart = checkout.join("deploy/helm/forge-cache");
    let values = checkout.join("test/k3s/chart/values.yaml");
    let projector = root.join("chart-projection");
    write_chart(
        &projector,
        &format!(
            r#"{{{{- define "project" -}}}}{projection}{{{{- end -}}}}
{{{{- $result := "" -}}}}
{{{{- range .Values.objects -}}}}
    {{{{- $result = printf "%s%s" $result (include "project" (fromYaml .)) -}}}}
{{{{- end -}}}}
apiVersion: v1
kind: ConfigMap
metadata:
  name: result
data:
  projection: {{{{ $result | toJson }}}}
"#
        ),
    )?;
    let inputs = root.join("rendered.json");
    let mut project = |strict| -> Result<String> {
        let mut helm = helm_template(root, &chart, "guest", &values)?;
        helm.args(["--namespace", "default", "--kube-version", "1.32.0"]);
        if strict {
            helm.args(["--set", "storage.requireExistingStore=true"]);
        }
        let rendered = render(&mut helm, remaining, RENDER_LIMIT)?;
        let documents = std::str::from_utf8(&rendered)?
            .strip_prefix("---\n")
            .ok_or("missing Helm document separator")?
            .split("\n---\n")
            .collect::<Vec<_>>();
        require(
            documents.len() == 2,
            "expected one Service and StatefulSet render",
        )?;
        fs::write(&inputs, serde_json::to_vec(&json!({"objects": documents}))?)?;
        let mut helm = helm_template(root, &projector, "projection", &inputs)?;
        let result = render(&mut helm, remaining, RENDER_LIMIT)?;
        let output = std::str::from_utf8(&result)?
            .lines()
            .find_map(|line| line.strip_prefix("  projection: "))
            .ok_or("missing rendered chart projection")?;
        Ok(serde_json::from_str(output)?)
    };
    let fresh = project(false)?;
    let retained = project(true)?;
    fs::write(root.join("template"), format!("go-template={projection}"))?;
    let harness = format!(
        r#"/bin/sh <<'CHART_GUARD' 2>&1 || printf 'CHART_EXIT=%s\n' "$?"
set -efu
sts=forge-guest
artifact=.
fail() {{ printf 'FAIL: %s\n' "$*" >&2; exit 1; }}
kc() {{
    [ "$#" -eq 7 ] && [ "$1 $2 $3 $4 $6" = '30 create --dry-run=client -f -o' ] &&
        [ "$7" = "$(cat template)" ] || fail 'Unexpected chart preflight command.'
    case "$5" in
        ./initial.yaml) cat initial-projection ;;
        ./reopen.yaml) cat reopen-projection ;;
        *) fail 'Unexpected chart render.' ;;
    esac
}}
{guard}
printf 'CHART_READY\n'
CHART_GUARD
"#
    );
    let script = root.join("chart-guard.sh");
    fs::write(&script, harness)?;
    for (case, initial, reopen, rejection) in [
        ("chart-retained-restart", &fresh, &retained, None),
        (
            "chart-strict-on-fresh",
            &retained,
            &retained,
            Some("initial"),
        ),
        ("chart-loose-on-reopen", &fresh, &fresh, Some("reopen")),
    ] {
        fs::write(root.join("initial-projection"), initial)?;
        fs::write(root.join("reopen-projection"), reopen)?;
        let mut sh = Command::new("/bin/sh");
        sh.current_dir(root)
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .arg(&script);
        let result = process::run_with_limit(&mut sh, Duration::from_secs(5), OUTPUT_LIMIT)?;
        let expected = rejection.map_or_else(|| "CHART_READY\n".to_owned(), |phase| {
            format!("FAIL: Unexpected objects or restart mode in the {phase} manifest.\nCHART_EXIT=1\n")
        });
        require(
            result == expected.as_bytes(),
            &format!("{case}: {}", String::from_utf8_lossy(&result)),
        )?;
        println!("{case}: passed");
    }
    Ok(())
}

fn run_cases() -> Result<()> {
    let root = cas_dir::Dir::new();
    // One witness render, then the chart and its projection in both modes.
    let mut remaining = RENDER_LIMIT * 5;
    let witnesses = render_witnesses(&root.0, &mut remaining)?;
    let script = root.0.join("audit.sh");
    fs::write(
        &script,
        format!(
            "{HARNESS}{}\ntrap 'on_exit \"$?\"' EXIT\naudit_owner\n",
            audit_functions()?
        ),
    )?;
    let executable = env::current_exe()?;
    for case in CASES {
        let directory = root.0.join(case);
        fs::create_dir_all(directory.join("scratch"))?;
        fs::write(directory.join("trace"), TRACE_HEADER)?;
        fs::write(directory.join("witness-before"), &witnesses[case])?;
        let after = if case == "changed-after-read" {
            "subPath"
        } else {
            case
        };
        fs::write(directory.join("witness-after"), &witnesses[after])?;
        // The wrapper reports shell status as data so expected negative cases
        // still use the same bounded process capture as successful cases.
        let mut sh = Command::new("/bin/sh");
        sh.current_dir(&directory)
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("AUDIT_CASE", case)
            .env("AUDIT_EXEC", &executable)
            .args([
                "-c",
                "/bin/sh \"$1\" 2>&1; printf 'AUDIT_EXIT=%s\\n' \"$?\"",
                "audit",
            ])
            .arg(&script);
        let out = process::run_with_limit(&mut sh, Duration::from_secs(15), OUTPUT_LIMIT)?;
        let out = std::str::from_utf8(&out)?;
        let trace = fs::read_to_string(directory.join("trace"))?;
        let success = matches!(case, "normal" | "explicit-writable" | "delete-wait-timeout");
        let stuck = matches!(case, "delete-conflict" | "delete-stuck");
        let pending = case == "create-timeout";
        require(
            directory.join("restore-attempted").exists() == (!pending && !stuck),
            &format!("audit case {case}: unexpected restoration attempt state\n{out}"),
        )?;
        let count = |command| trace.lines().filter(|line| *line == command).count();
        require(
            out.lines().last()
                == Some(if success {
                    "AUDIT_EXIT=0"
                } else {
                    "AUDIT_EXIT=1"
                })
                && out
                    .lines()
                    .any(|line| line.starts_with("owner-audit-workload "))
                    == (success || stuck)
                && directory.join("restored").exists() == (!pending && !stuck)
                && !directory.join("scratch").exists()
                && count("exec") == usize::from(success || stuck || case == "changed-after-read")
                && count("delete")
                    == if pending {
                        0
                    } else if stuck {
                        2
                    } else {
                        1
                    }
                && (!pending
                    || (trace.lines().last() == Some("create")
                        && out.contains("creation is unresolved"))),
            &format!("audit case {case} failed:\n{out}\ncommands:\n{trace}"),
        )?;
        println!("{case}: passed");
    }
    check_chart_rollout(&root.0, &mut remaining)
}

fn main() -> Result<ExitCode> {
    let args = env::args().skip(1).take(12).collect::<Vec<_>>();
    match args.as_slice() {
        [] => {
            run_cases()?;
            Ok(ExitCode::SUCCESS)
        }
        [mode, commands @ ..] if mode == "fake-kc" => fake_kc(commands),
        _ => Err("usage: guest-k3s-audit".into()),
    }
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn charge_success_and_reject_missing_or_failed_renders() {
        let mut remaining = RENDER_LIMIT;
        let run = |script: &str, budget: &mut Duration| {
            render(
                Command::new("/bin/sh").args(["-c", script]),
                budget,
                RENDER_LIMIT,
            )
        };
        assert_eq!(run("printf ok", &mut remaining).unwrap(), b"ok");
        assert!(remaining < RENDER_LIMIT);
        assert!(run("exit 0", &mut remaining).is_err());
        assert!(run("printf partial; exit 17", &mut remaining).is_err());
        remaining = Duration::ZERO;
        assert_eq!(
            run("printf ok", &mut remaining).unwrap_err().to_string(),
            "Helm render budget exhausted"
        );
    }

    #[cfg(any(target_os = "linux", target_os = "macos"))]
    #[test]
    fn inherited_pipe_cannot_outlast_the_smaller_render_limit() {
        let short = Duration::from_millis(100);
        for (mut remaining, limit) in [(short, RENDER_LIMIT), (RENDER_LIMIT, short)] {
            let mut command = Command::new("/bin/sh");
            command.args(["-c", "sleep 10 & printf partial"]);
            let error = render(&mut command, &mut remaining, limit).unwrap_err();
            assert!(
                error.to_string().contains("command exceeded 100ms"),
                "{error}"
            );
        }
    }
}
