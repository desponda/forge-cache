//! Check typed Helm output for the serving, maintenance, and strict reopen profiles.
use serde_json::{Value, json};
use std::collections::BTreeMap;

struct Chart {
    spec: Value,
    env: BTreeMap<String, String>,
}

impl Chart {
    fn pod(&self) -> &Value {
        &self.spec["template"]["spec"]
    }

    fn container(&self) -> &Value {
        &self.pod()["containers"][0]
    }

    fn expect_env(&self, expected: &[(&str, &str)]) -> Result<(), String> {
        for &(name, value) in expected {
            require(
                self.env.get(name).map(String::as_str) == Some(value),
                || format!("expected environment variable {name}={value}"),
            )?;
        }
        Ok(())
    }

    fn absent_env(&self, name: &str) -> Result<(), String> {
        require(!self.env.contains_key(name), || {
            format!("unexpected environment variable {name}")
        })
    }

    fn exact_env(&self, expected: &[(&str, &str)]) -> Result<(), String> {
        self.expect_env(expected)?;
        require(self.env.len() == expected.len(), || {
            "unexpected entries in the container environment".into()
        })
    }
}

fn require(condition: bool, explain: impl FnOnce() -> String) -> Result<(), String> {
    if condition { Ok(()) } else { Err(explain()) }
}

fn field<'a>(root: &'a Value, path: &str) -> Result<&'a Value, String> {
    root.pointer(path).ok_or_else(|| format!("missing {path}"))
}

fn object<'a>(root: &'a Value, path: &str) -> Result<&'a Value, String> {
    let value = field(root, path)?;
    require(value.is_object(), || format!("{path} must be an object"))?;
    Ok(value)
}

fn only<'a>(root: &'a Value, path: &str) -> Result<&'a Value, String> {
    match field(root, path)?.as_array().map(Vec::as_slice) {
        Some([item]) => Ok(item),
        _ => Err(format!("{path} must contain exactly one item")),
    }
}

fn expect(root: &Value, checks: &[(&str, Value)]) -> Result<(), String> {
    for (path, expected) in checks {
        require(field(root, path)? == expected, || {
            format!("expected {path} to equal {expected}")
        })?;
    }
    Ok(())
}

fn absent(root: &Value, path: &str) -> Result<(), String> {
    require(root.pointer(path).is_none(), || {
        format!("unexpected {path}")
    })
}

fn load(args: &[&str], replicas: u64) -> Result<Chart, String> {
    let docs = super::render(args)?;
    check(&docs, replicas).map_err(|err| format!("helm template {args:?}: {err}"))
}

fn check(docs: &[Value], replicas: u64) -> Result<Chart, String> {
    let [first, second] = docs else {
        return Err("expected exactly one Service and one StatefulSet".into());
    };
    let (service, workload) = match (first["kind"].as_str(), second["kind"].as_str()) {
        (Some("Service"), Some("StatefulSet")) => (first, second),
        (Some("StatefulSet"), Some("Service")) => (second, first),
        _ => return Err("expected exactly one Service and one StatefulSet".into()),
    };
    let service_spec = object(service, "/spec")?;
    let spec = object(workload, "/spec")?;
    absent(service_spec, "/ports")?;
    require(
        service_spec
            .get("type")
            .is_none_or(|kind| kind.as_str() == Some("ClusterIP")),
        || "expected Service type ClusterIP or the default".into(),
    )?;
    expect(service_spec, &[("/clusterIP", json!("None"))])?;
    expect(spec, &[("/replicas", json!(replicas))])?;
    let service_name = field(service, "/metadata/name")?;
    require(
        service_name.is_string() && service_name == field(spec, "/serviceName")?,
        || "StatefulSet serviceName must match the Service name".into(),
    )?;
    let labels = object(service_spec, "/selector")?;
    require(
        labels == object(spec, "/selector/matchLabels")?
            && labels == object(spec, "/template/metadata/labels")?,
        || "Service, StatefulSet and pod selectors must agree".into(),
    )?;

    let pod = object(spec, "/template/spec")?;
    for flag in ["hostNetwork", "hostPID", "hostIPC"] {
        require(
            pod.get(flag)
                .is_none_or(|value| value.as_bool() == Some(false)),
            || format!("pod {flag} must be absent or false"),
        )?;
    }
    expect(
        pod,
        &[
            ("/enableServiceLinks", json!(false)),
            ("/securityContext/runAsNonRoot", json!(true)),
            ("/securityContext/runAsUser", json!(1000)),
            ("/securityContext/fsGroup", json!(1000)),
            (
                "/securityContext/seccompProfile/type",
                json!("RuntimeDefault"),
            ),
            ("/automountServiceAccountToken", json!(false)),
            ("/nodeSelector/kubernetes.io~1os", json!("linux")),
        ],
    )?;

    let container = only(pod, "/containers")?;
    if let Some(lifecycle) = container.get("lifecycle") {
        require(
            lifecycle.is_object() && lifecycle.get("preStop").is_none(),
            || "container lifecycle must be an object without preStop".into(),
        )?;
    }
    for path in ["/ports", "/livenessProbe"] {
        absent(container, path)?;
    }
    expect(
        container,
        &[
            ("/command", json!(["forge-service"])),
            ("/args", json!(["/data", "9092"])),
            (
                "/readinessProbe",
                json!({
                    "exec": {"command": ["forge-service", "check"]},
                    "timeoutSeconds": 5, "periodSeconds": 15
                }),
            ),
            ("/securityContext/capabilities/drop", json!(["ALL"])),
            ("/securityContext/readOnlyRootFilesystem", json!(true)),
            ("/securityContext/allowPrivilegeEscalation", json!(false)),
            (
                "/volumeMounts",
                json!([{"name": "data", "mountPath": "/data"}]),
            ),
        ],
    )?;
    let mut env = BTreeMap::new();
    let items = field(container, "/env")?
        .as_array()
        .ok_or("container env must be an array")?;
    for item in items {
        let name = field(item, "/name")?
            .as_str()
            .ok_or("environment name must be a string")?;
        let value = field(item, "/value")?
            .as_str()
            .ok_or_else(|| format!("environment value for {name} must be a string"))?;
        require(
            env.insert(name.to_owned(), value.to_owned()).is_none(),
            || format!("duplicate environment variable {name}"),
        )?;
    }
    Ok(Chart {
        spec: spec.clone(),
        env,
    })
}

fn same_in_maintenance(active: &Chart, maintenance: &Chart) -> Result<(), String> {
    let mut expected = active.spec.clone();
    *expected
        .pointer_mut("/replicas")
        .ok_or("active spec lacks replicas")? = json!(0);
    require(maintenance.spec == expected, || {
        "maintenance rendering must change only the replica count".into()
    })
}

pub(super) fn verify() -> Result<(), String> {
    let active = load(&["--kube-version", "1.27.0"], 1)?;
    expect(
        active.container(),
        &[
            ("/image", json!("forge-cache:rust-dev")),
            ("/imagePullPolicy", json!("Never")),
            ("/terminationMessagePolicy", json!("FallbackToLogsOnError")),
        ],
    )?;
    expect(
        active.pod(),
        &[("/terminationGracePeriodSeconds", json!(45))],
    )?;
    absent(active.container(), "/startupProbe")?;
    absent(active.pod(), "/initContainers")?;
    expect(
        &active.spec,
        &[(
            "/persistentVolumeClaimRetentionPolicy",
            json!({"whenDeleted": "Retain", "whenScaled": "Retain"}),
        )],
    )?;
    active.exact_env(&[
        ("FORGE_MAX_BYTES", "1073741824"),
        ("FORGE_MAX_OBJECTS", "65536"),
        ("FORGE_MAX_PARTS", "262144"),
    ])?;
    let claim = only(&active.spec, "/volumeClaimTemplates")?;
    absent(claim, "/spec/storageClassName")?;
    expect(
        claim,
        &[
            ("/spec/accessModes", json!(["ReadWriteOnce"])),
            ("/spec/resources/requests/storage", json!("8Gi")),
        ],
    )?;

    let maintenance = load(&["--set", "lifecycle.maintenance=true"], 0)?;
    same_in_maintenance(&active, &maintenance)?;
    expect(
        maintenance.pod(),
        &[("/terminationGracePeriodSeconds", json!(45))],
    )?;
    for seconds in [35, 75] {
        let setting = format!("lifecycle.terminationGracePeriodSeconds={seconds}");
        let chart = load(&["--set", &setting], 1)?;
        expect(
            chart.pod(),
            &[("/terminationGracePeriodSeconds", json!(seconds))],
        )?;
    }

    let custom = load(
        &[
            "--set",
            "cache.maxMiB=8192,cache.maxObjects=500000,cache.maxParts=2000000",
            "--set",
            "storage.className=local-nvme,storage.size=32Gi",
            "--set",
            "resources.requests.cpu=2,nodeSelector.disk=nvme",
            "--set",
            "tolerations[0].key=disk,tolerations[0].operator=Exists,tolerations[0].effect=NoSchedule",
        ],
        1,
    )?;
    custom.exact_env(&[
        ("FORGE_MAX_BYTES", "8589934592"),
        ("FORGE_MAX_OBJECTS", "500000"),
        ("FORGE_MAX_PARTS", "2000000"),
    ])?;
    expect(
        &custom.spec,
        &[(
            "/volumeClaimTemplates/0/spec/storageClassName",
            json!("local-nvme"),
        )],
    )?;
    expect(
        custom.pod(),
        &[
            ("/nodeSelector/disk", json!("nvme")),
            (
                "/tolerations",
                json!([{"key": "disk", "operator": "Exists", "effect": "NoSchedule"}]),
            ),
        ],
    )?;
    expect(custom.container(), &[("/resources/requests/cpu", json!(2))])?;

    let supplied = load(&["--set", "storage.existingClaim=private-cache"], 1)?;
    absent(&supplied.spec, "/volumeClaimTemplates")?;
    expect(
        supplied.pod(),
        &[(
            "/volumes/0/persistentVolumeClaim/claimName",
            json!("private-cache"),
        )],
    )?;
    let maintenance = load(
        &[
            "--set",
            "storage.existingClaim=private-cache,lifecycle.maintenance=true",
        ],
        0,
    )?;
    same_in_maintenance(&supplied, &maintenance)?;

    // The runtime brake can stop writes before the logical quota.
    load(
        &["--set", "storage.minFreeMiB=7680,cache.retention=fifo"],
        1,
    )?
    .expect_env(&[
        ("FORGE_MAX_BYTES", "1073741824"),
        ("FORGE_MIN_FREE_BYTES", "8053063680"),
        ("FORGE_RETENTION", "fifo"),
    ])?;
    let brake = load(
        &[
            "--set",
            "storage.existingClaim=private-cache,storage.size=1024Mi,storage.minFreeMiB=2048",
        ],
        1,
    )?;
    absent(&brake.spec, "/volumeClaimTemplates")?;
    brake.expect_env(&[("FORGE_MIN_FREE_BYTES", "2147483648")])?;
    load(
        &[
            "--set",
            "storage.existingClaim=private-cache,storage.minFreeMiB=8796093022207",
        ],
        1,
    )?
    .expect_env(&[("FORGE_MIN_FREE_BYTES", "9223372036853727232")])?;
    load(&["--set", "storage.minFreeMiB=0"], 1)?.absent_env("FORGE_MIN_FREE_BYTES")?;

    load(
        &[
            "--set",
            "inventory.enabled=true,inventory.port=9094,cache.maxParts=262145",
        ],
        1,
    )?
    .exact_env(&[
        ("FORGE_MAX_BYTES", "1073741824"),
        ("FORGE_MAX_OBJECTS", "65536"),
        ("FORGE_MAX_PARTS", "262145"),
        ("FORGE_INVENTORY_PORT", "9094"),
    ])?;
    let tracked = load(
        &["--set", "inventory.enabled=true,inventory.trackOwners=true"],
        1,
    )?;
    tracked.expect_env(&[
        ("FORGE_TRACK_OWNERS", "1"),
        ("FORGE_INVENTORY_PORT", "9093"),
    ])?;
    tracked.absent_env("FORGE_RETENTION")?;
    let fifo = load(&["--set", "cache.retention=fifo"], 1)?;
    fifo.expect_env(&[("FORGE_RETENTION", "fifo")])?;
    fifo.absent_env("FORGE_INVENTORY_PORT")?;
    let second_chance = load(
        &[
            "--set",
            "cache.retention=second-chance,inventory.enabled=true",
        ],
        1,
    )?;
    second_chance.expect_env(&[
        ("FORGE_RETENTION", "second-chance"),
        ("FORGE_INVENTORY_PORT", "9093"),
    ])?;
    second_chance.absent_env("FORGE_TRACK_OWNERS")?;

    let upgrade = load(
        &[
            "--kube-version",
            "1.29.3-gke.100",
            "--is-upgrade",
            "--set",
            "storage.accessMode=ReadWriteOncePod,storage.requireExistingStore=true,storage.size=2Gi,storage.reserveMiB=1024,probes.startupFailureThreshold=30",
            "--set",
            "image.ref=forge-cache:verified,image.pullPolicy=IfNotPresent,image.pullSecrets[0]=registry",
        ],
        1,
    )?;
    expect(
        &upgrade.spec,
        &[(
            "/volumeClaimTemplates/0/spec/accessModes",
            json!(["ReadWriteOncePod"]),
        )],
    )?;
    expect(
        upgrade.pod(),
        &[("/imagePullSecrets", json!([{"name": "registry"}]))],
    )?;
    let service = upgrade.container();
    expect(
        service,
        &[
            ("/image", json!("forge-cache:verified")),
            ("/imagePullPolicy", json!("IfNotPresent")),
            (
                "/startupProbe",
                json!({
                    "exec": {"command": ["forge-service", "check"]},
                    "timeoutSeconds": 5, "periodSeconds": 5, "failureThreshold": 30,
                }),
            ),
        ],
    )?;
    upgrade.expect_env(&[("FORGE_REQUIRE_EXISTING_STORE", "1")])?;
    let guard = only(upgrade.pod(), "/initContainers")?;
    if let Some(env) = guard.get("env") {
        for item in env.as_array().ok_or("guard env must be an array")? {
            let name = field(item, "/name")?
                .as_str()
                .ok_or("guard environment name must be a string")?;
            require(name != "FORGE_REQUIRE_EXISTING_STORE", || {
                "guard inherits FORGE_REQUIRE_EXISTING_STORE".into()
            })?;
        }
    }
    let mounts = json!([{"name": "data", "mountPath": "/data", "readOnly": true}]);
    expect(
        guard,
        &[
            ("/name", json!("require-existing-store")),
            ("/image", json!("forge-cache:verified")),
            ("/imagePullPolicy", json!("IfNotPresent")),
            (
                "/securityContext",
                field(service, "/securityContext")?.clone(),
            ),
            ("/resources", field(service, "/resources")?.clone()),
            ("/terminationMessagePolicy", json!("FallbackToLogsOnError")),
            ("/volumeMounts", mounts.clone()),
        ],
    )?;
    require(
        field(guard, "/args")?
            .as_array()
            .and_then(|args| args.last())
            .and_then(Value::as_str)
            == Some("/data"),
        || "guard command must end with /data".into(),
    )?;
    super::guard::verify(guard)?;

    let supplied = load(
        &[
            "--set",
            "storage.existingClaim=private-cache,storage.requireExistingStore=true",
        ],
        1,
    )?;
    absent(&supplied.spec, "/volumeClaimTemplates")?;
    absent(&supplied.spec, "/persistentVolumeClaimRetentionPolicy")?;
    expect(
        supplied.pod(),
        &[("/initContainers/0/volumeMounts", mounts)],
    )?;
    supplied.expect_env(&[("FORGE_REQUIRE_EXISTING_STORE", "1")])?;
    let maintenance = load(
        &[
            "--set",
            "storage.requireExistingStore=true,lifecycle.maintenance=true",
        ],
        0,
    )?;
    expect(
        maintenance.pod(),
        &[("/initContainers/0/name", json!("require-existing-store"))],
    )?;
    maintenance.expect_env(&[("FORGE_REQUIRE_EXISTING_STORE", "1")])?;
    let disabled = load(
        &[
            "--set",
            "storage.existingClaim=private-cache,storage.requireExistingStore=false",
        ],
        1,
    )?;
    absent(disabled.pod(), "/initContainers")?;
    disabled.absent_env("FORGE_REQUIRE_EXISTING_STORE")
}
