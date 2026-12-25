//! A strict in-memory Docker command transcript shared by tests and --self-test.
use crate::{
    docker::{Docker, Failure, Output},
    smoke,
};
use serde_json::{Value, json};
use std::{collections::VecDeque, time::Duration};

const IMAGE: &str = "sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa";
const ID: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
const NAME: &str = "forge-image-smoke-7-owner";
const LABEL: &str = "org.forge-cache.image-smoke=owner";
const MOUNT: &str = "type=volume,source=forge-image-smoke-7-owner,target=/data";
const MARKER: &str = "image-smoke-fixture";

struct Step {
    args: &'static [&'static str],
    seconds: u64,
    result: Result<Output, Failure>,
}

fn out(code: i32, stdout: &str, stderr: &str) -> Output {
    Output {
        code: Some(code),
        stdout: stdout.into(),
        stderr: stderr.into(),
    }
}

fn step(args: &'static [&'static str], seconds: u64, stdout: &str) -> Step {
    Step {
        args,
        seconds,
        result: Ok(out(0, stdout, "")),
    }
}

fn line(args: &'static [&'static str], seconds: u64, stdout: &str) -> Step {
    step(args, seconds, &format!("{stdout}\n"))
}

struct Fixture(VecDeque<Step>);

impl Docker for Fixture {
    fn invoke(&mut self, args: &[&str], timeout: Duration) -> Result<Output, Failure> {
        let expected = self
            .0
            .pop_front()
            .unwrap_or_else(|| panic!("extra Docker call {args:?}"));
        assert_eq!(args, expected.args);
        if args == ["exec", ID, "forge-service", "check"] {
            assert!(!timeout.is_zero() && timeout <= Duration::from_secs(expected.seconds));
        } else if args == ["inspect", "--type", "container", ID] && expected.seconds == 20 {
            assert!(!timeout.is_zero() && timeout <= Duration::from_secs(20));
        } else {
            assert_eq!(timeout, Duration::from_secs(expected.seconds), "{args:?}");
        }
        expected.result
    }
}

fn local_image() -> Value {
    json!([{"Id": IMAGE, "Config": {"Entrypoint": null, "Cmd": ["forge-service", "/data", "9092"], "User": "1000:1000"}}])
}

fn inspected_container() -> Value {
    json!([{
        "Id": ID, "Image": IMAGE, "Name": "/forge-image-smoke-7-owner",
        "Config": {"Labels": {"org.forge-cache.image-smoke": "owner"}},
        "State": {"Running": false, "OOMKilled": false, "ExitCode": 0},
        "HostConfig": {"ReadonlyRootfs": true, "NetworkMode": "none"},
        "Mounts": [{"Type": "volume", "Name": NAME, "Destination": "/data", "RW": true}]
    }])
}

fn inspected_volume(label: &str) -> String {
    json!([{"Name": NAME, "Labels": {"org.forge-cache.image-smoke": label}}]).to_string()
}

fn create(container: &Value) -> Vec<Step> {
    vec![
        line(
            &["image", "inspect", "--", "local:tag"],
            30,
            &local_image().to_string(),
        ),
        line(&["volume", "create", "--label", LABEL, NAME], 30, NAME),
        line(&["volume", "inspect", NAME], 30, &inspected_volume("owner")),
        line(
            &[
                "create",
                "--name",
                NAME,
                "--label",
                LABEL,
                "--pull=never",
                "--read-only",
                "--network=none",
                "--stop-timeout=45",
                "--mount",
                MOUNT,
                IMAGE,
            ],
            30,
            ID,
        ),
        line(
            &["inspect", "--type", "container", ID],
            30,
            &container.to_string(),
        ),
    ]
}

fn ready() -> [Step; 2] {
    [
        line(
            &["inspect", "--type", "container", ID],
            20,
            r#"[{"State":{"Running":true}}]"#,
        ),
        step(&["exec", ID, "forge-service", "check"], 3, ""),
    ]
}

fn root_probe(result: Result<Output, Failure>) -> Step {
    Step {
        args: &[
            "exec",
            "--user",
            "0",
            ID,
            "sh",
            "-c",
            "touch /.forge-image-smoke-rootfs-probe",
        ],
        seconds: 5,
        result,
    }
}

fn cleanup(label: &str) -> Vec<Step> {
    let mut steps = vec![
        line(&["rm", "--force", ID], 10, ID),
        line(&["volume", "inspect", NAME], 10, &inspected_volume(label)),
    ];
    if label == "owner" {
        steps.push(line(&["volume", "rm", NAME], 10, NAME));
    }
    steps
}

fn run(steps: Vec<Step>) -> (Result<smoke::Report, String>, Vec<String>) {
    let mut fixture = Fixture(steps.into());
    let names = smoke::Names::new(7, "owner".into(), "fixture".into());
    let mut warnings = Vec::new();
    let result = smoke::run(
        &mut fixture,
        "local:tag",
        &smoke::Settings::default(),
        &names,
        |msg| warnings.push(msg),
    );
    assert!(
        fixture.0.is_empty(),
        "missing Docker call {:?}",
        fixture.0.front().map(|step| step.args)
    );
    (result, warnings)
}

fn fails(steps: Vec<Step>, expected: &str) -> Vec<String> {
    let (result, warnings) = run(steps);
    let err = result.err().expect("fixture should fail");
    assert!(err.contains(expected), "expected {expected:?} in {err:?}");
    warnings
}

fn start_and_ready() -> Vec<Step> {
    let mut steps = create(&inspected_container());
    steps.push(line(&["start", ID], 30, ID));
    steps.extend(ready());
    steps
}

fn through_restart() -> Vec<Step> {
    let mut steps = start_and_ready();
    steps.extend([
        line(&["exec", ID, "id", "-u"], 30, "1000"),
        root_probe(Ok(out(1, "", "touch: Read-only file system"))),
        step(
            &[
                "exec",
                ID,
                "sh",
                "-c",
                "printf '%s' \"$1\" > /data/.forge-image-smoke",
                "sh",
                MARKER,
            ],
            30,
            "",
        ),
        line(&["restart", "--time", "45", ID], 50, ID),
    ]);
    steps.extend(ready());
    steps
}

fn successful_sequence_and_stop_failure() {
    for (state, pass) in [
        (
            json!({"Running": false, "OOMKilled": false, "ExitCode": 0}),
            true,
        ),
        (
            json!({"Running": false, "OOMKilled": false, "ExitCode": 137}),
            false,
        ),
        (
            json!({"Running": false, "OOMKilled": true, "ExitCode": 0}),
            false,
        ),
        (
            json!({"Running": "false ", "OOMKilled": false, "ExitCode": 0}),
            false,
        ),
        (
            json!({"Running": false, "OOMKilled": "false ", "ExitCode": 0}),
            false,
        ),
        (
            json!({"Running": false, "OOMKilled": false, "ExitCode": "0 "}),
            false,
        ),
    ] {
        let mut steps = through_restart();
        steps.extend([
            step(&["exec", ID, "cat", "/data/.forge-image-smoke"], 30, MARKER),
            line(&["stop", "--time", "45", ID], 50, ID),
            line(
                &["inspect", "--type", "container", ID],
                30,
                &json!([{"State": state}]).to_string(),
            ),
        ]);
        steps.extend(cleanup("owner"));
        if pass {
            let (result, warnings) = run(steps);
            let report = result.expect("complete good sequence");
            assert_eq!(report.image_id, IMAGE);
            assert!(report.stopped_in < Duration::from_secs(45));
            assert!(warnings.is_empty());
        } else {
            fails(steps, "did not stop cleanly");
        }
    }
    for bad in [
        "wrong marker".to_owned(),
        format!(" {MARKER}"),
        format!("{MARKER} "),
        format!("{MARKER}\n"),
        format!("{MARKER}\r\n"),
        format!("{MARKER}\t"),
        format!("{MARKER}\0"),
    ] {
        let mut steps = through_restart();
        steps.push(step(
            &["exec", ID, "cat", "/data/.forge-image-smoke"],
            30,
            &bad,
        ));
        steps.extend(cleanup("owner"));
        fails(steps, "marker did not survive");
    }
}

fn line_refusals() {
    for bad in [
        ID.to_owned(),
        format!(" {ID}\n"),
        format!("{ID} \n"),
        format!("{ID}\n\n"),
        format!("{ID}\r\n"),
        format!("{ID}\n{ID}\n"),
    ] {
        let mut steps = create(&inspected_container());
        let mut recovery = steps.pop().unwrap();
        steps.last_mut().unwrap().result = Ok(out(0, &bad, ""));
        recovery.args = &["inspect", "--type", "container", NAME];
        recovery.seconds = 10;
        steps.push(recovery);
        steps.extend(cleanup("owner"));
        fails(steps, "no immutable container ID");
    }

    for bad in [
        "1000",
        " 1000\n",
        "1000 \n",
        "1000\r\n",
        "1000\n\n",
        "4294967296\n",
    ] {
        let mut steps = start_and_ready();
        steps.push(step(&["exec", ID, "id", "-u"], 30, bad));
        steps.extend(cleanup("owner"));
        fails(steps, "expected nonroot");
    }
}

fn image_and_runtime_refusals() {
    for (field, value) in [("Cmd", json!(["sh"])), ("Entrypoint", json!(["sh", "-c"]))] {
        let mut image = local_image();
        image[0]["Config"][field] = value;
        fails(
            vec![step(
                &["image", "inspect", "--", "local:tag"],
                30,
                &image.to_string(),
            )],
            "command does not match",
        );
    }
    for (result, expected) in [
        (
            Err(Failure::Other("Docker CLI is not installed".into())),
            "Docker CLI is not installed",
        ),
        (Err(Failure::Timeout), "exceeded 30s"),
        (Ok(out(1, "", "No such image")), "No such image"),
    ] {
        fails(
            vec![Step {
                args: &["image", "inspect", "--", "local:tag"],
                seconds: 30,
                result,
            }],
            expected,
        );
    }
    for (field, value, expected) in [
        (
            "ReadonlyRootfs",
            json!(false),
            "does not report a read-only",
        ),
        (
            "NetworkMode",
            json!("bridge"),
            "does not report network mode none",
        ),
    ] {
        let mut image = inspected_container();
        image[0]["HostConfig"][field] = value;
        let mut steps = create(&image);
        steps.extend(cleanup("owner"));
        fails(steps, expected);
    }
    let mut container = inspected_container();
    container[0]["Mounts"][0]["Name"] = json!("another-volume");
    let mut steps = create(&container);
    steps.extend(cleanup("owner"));
    fails(steps, "not the owned writable volume");

    let mut steps = create(&inspected_container());
    steps.extend([
        line(&["start", ID], 30, ID),
        line(
            &["inspect", "--type", "container", ID],
            20,
            r#"[{"State":{"Running":false}}]"#,
        ),
    ]);
    steps.extend(cleanup("owner"));
    fails(steps, "exited during startup");

    let mut steps = start_and_ready();
    steps.push(line(&["exec", ID, "id", "-u"], 30, "0"));
    steps.extend(cleanup("owner"));
    fails(steps, "expected nonroot");
}

fn cleanup_and_root_probe_refusals() {
    for (result, expected) in [
        (
            Ok(out(1, "", "Operation not permitted")),
            "unexpected reason",
        ),
        (Ok(out(0, "", "")), "accepted a write"),
        (Err(Failure::Timeout), "exceeded 5s"),
    ] {
        let mut steps = start_and_ready();
        steps.push(line(&["exec", ID, "id", "-u"], 30, "1000"));
        steps.push(root_probe(result));
        steps.extend(cleanup("replaced"));
        let warnings = fails(steps, expected);
        assert!(
            warnings
                .iter()
                .any(|line| line.contains("relabeled volume"))
        );
    }

    let mut steps = create(&inspected_container());
    let inspect = steps.pop().unwrap();
    steps.last_mut().unwrap().result = Err(Failure::Timeout);
    let mut recovery = inspect;
    recovery.args = &["inspect", "--type", "container", NAME];
    recovery.seconds = 10;
    steps.push(recovery);
    steps.extend(cleanup("owner"));
    fails(steps, "exceeded 30s");

    let mut steps = create(&inspected_container());
    steps.pop().unwrap();
    steps.last_mut().unwrap().result = Ok(out(0, "", ""));
    steps.push(Step {
        args: &["inspect", "--type", "container", NAME],
        seconds: 10,
        result: Ok(out(
            0,
            &json!([{"Id": ID, "Name": "/forge-image-smoke-7-owner",
                "Config": {"Labels": {"org.forge-cache.image-smoke": "someone-else"}}}])
            .to_string(),
            "",
        )),
    });
    steps.extend([
        step(&["volume", "inspect", NAME], 10, &inspected_volume("owner")),
        step(&["volume", "rm", NAME], 10, NAME),
    ]);
    fails(steps, "no immutable container ID");

    let mut steps = create(&inspected_container());
    steps.truncate(2);
    steps.extend([
        step(
            &["volume", "inspect", NAME],
            30,
            &inspected_volume("someone-else"),
        ),
        step(
            &["volume", "inspect", NAME],
            10,
            &inspected_volume("someone-else"),
        ),
    ]);
    fails(steps, "refusing to use unowned volume");
}

pub(crate) fn self_test() {
    successful_sequence_and_stop_failure();
    line_refusals();
    image_and_runtime_refusals();
    cleanup_and_root_probe_refusals();
}

#[cfg(test)]
mod tests {
    #[test]
    fn offline_docker_contract() {
        super::self_test();
    }
}
