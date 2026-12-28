use super::super::core::{Epoch, Scope};
use super::*;
use serde_json::json;

const DEP: &str = "00000000-0000-0000-0000-000000000001";
const RS: &str = "00000000-0000-0000-0000-000000000002";

fn ident(id: usize) -> String {
    format!("00000000-0000-0000-0000-{id:012x}")
}

fn metadata(label: &str, id: &str) -> Value {
    json!({"name":label,"namespace":"kiln","uid":id,"resourceVersion":"10","generation":3})
}

fn reference(kind: &str, name: &str, uid: &str) -> Value {
    json!([{"apiVersion":"apps/v1","kind":kind,"name":name,"uid":uid,"controller":true}])
}

struct Fixture {
    docs: [Value; 3],
    mapping: Mapping,
    selector: Labels,
    owners: Vec<Owner>,
    names: Vec<String>,
}

impl Fixture {
    fn new() -> Self {
        let selector: Labels = [("app".into(), "kiln-storage".into())].into();
        let labels = json!(selector);
        let revision = json!({"app":"kiln-storage","pod-template-hash":"abc"});
        let disk = json!({
            "volumes":[{"name":"cache","emptyDir":{"sizeLimit":"64Mi"}}],
            "containers":[{"name":"cache","image":"example.invalid/local:fixed",
                "volumeMounts":[{"name":"cache","mountPath":"/data"}]}]
        });
        let rollout = json!({"observedGeneration":3,"replicas":19,"readyReplicas":19});
        let dep = json!({"apiVersion":"apps/v1","kind":"Deployment","metadata":metadata("kiln-storage",DEP),
            "spec":{"replicas":19,"selector":{"matchLabels":labels},
                "template":{"metadata":{"labels":labels},"spec":disk}},"status":rollout});
        let mut rs_meta = metadata("kiln-storage-abc", RS);
        rs_meta["labels"] = revision.clone();
        rs_meta["ownerReferences"] = reference("Deployment", "kiln-storage", DEP);
        let sets = json!({"apiVersion":"apps/v1","kind":"ReplicaSetList","metadata":{"resourceVersion":"11"},
            "items":[{"apiVersion":"apps/v1","kind":"ReplicaSet","metadata":rs_meta,
                "spec":{"replicas":19,"selector":{"matchLabels":revision},
                    "template":{"metadata":{"labels":revision},"spec":disk}},"status":rollout}]});
        let mut rows = Vec::new();
        let mut owners = Vec::new();
        let mut names = Vec::new();
        for i in 10..29 {
            let name = format!("kiln-storage-abc-{i}");
            let mut m = metadata(&name, &ident(i));
            m["labels"] = revision.clone();
            m["ownerReferences"] = reference("ReplicaSet", "kiln-storage-abc", RS);
            let mut spec = disk.clone();
            spec["nodeName"] = json!("node-a");
            rows.push(
                json!({"apiVersion":"v1","kind":"Pod","metadata":m,"spec":spec,
                "status":{"phase":"Running","conditions":[{"type":"Ready","status":"True"}]}}),
            );
            owners.push(Owner {
                uid: uid(&json!(ident(i))).unwrap(),
                alias: 19000 + i as u16,
                pin: [i as u8; 32],
            });
            names.push(name);
        }
        let pods = json!({"apiVersion":"v1","kind":"PodList","metadata":{"resourceVersion":"12"},"items":rows});
        let enrolled: Vec<_> = owners[..8].iter().rev().copied().collect();

        let mapping = Mapping {
            scope: Scope {
                deployment: uid(&json!(DEP)).unwrap(),
                replica_set: uid(&json!(RS)).unwrap(),
                fleet: [1; 32],
                roots: [[2; 32], [3; 32]],
                layout: [4; 32],
            },
            epoch: Epoch {
                head: [5; 32],
                generation: 1,
            },
            enrolled,
            observation: 5,
        };
        Self {
            docs: [dep, sets, pods],
            mapping,
            selector,
            owners,
            names,
        }
    }

    fn bindings(&self) -> Vec<Binding<'_>> {
        self.owners
            .iter()
            .zip(&self.names)
            .map(|(owner, pod_name)| Binding {
                owner: *owner,
                pod_name,
                disk: owner.uid,
                volume: "cache",
                store_path: "/data/store",
                witnesses: [*owner; 3],
            })
            .collect()
    }

    fn trust<'a>(&'a self, bindings: &'a [Binding<'a>]) -> Trust<'a> {
        Trust {
            mapping: &self.mapping,
            intent: ScaleIntent {
                namespace: "kiln",
                deployment: "kiln-storage",
                deployment_uid: self.mapping.scope.deployment,
                selector: &self.selector,
                generation: 3,
                desired: 19,
            },
            store: StoreMount {
                container: "cache",
                volume: "cache",
                mount_path: "/data",
                store_path: "/data/store",
            },
            sequence: 6,
            observation_floor: 5,
            bindings,
            actions: &[(21000, [60; 32]), (21001, [61; 32])],
            reserved_aliases: &[21002],
            retired_pins: &[[62; 32]],
        }
    }
}

fn capture(bytes: &[Vec<u8>; 3]) -> Capture<'_> {
    Capture {
        deployment: &bytes[0],
        replica_sets: &bytes[1],
        pods: &bytes[2],
    }
}

fn encode(value: &[Value; 3]) -> [Vec<u8>; 3] {
    value.each_ref().map(|v| serde_json::to_vec(v).unwrap())
}

fn run(a: &[Value; 3], b: &[Value; 3], t: &Trust<'_>) -> Result<Snapshot> {
    project_observation(capture(&encode(a)), capture(&encode(b)), t)
}

#[test]
fn shuffled_eight_to_nineteen_keeps_ordered_prefix() {
    let f = Fixture::new();
    let mut shuffled = f.docs.clone();
    shuffled[2]["items"].as_array_mut().unwrap().reverse();
    let mut bindings = f.bindings();
    bindings.rotate_left(7);
    let s = run(&f.docs, &shuffled, &f.trust(&bindings)).unwrap();
    assert_eq!(s.desired, 19);
    let ordered: Vec<_> = s
        .pods
        .into_iter()
        .map(|p| match p {
            Pod::Verified { owner, .. } => owner.uid,
            _ => panic!("expected route proof"),
        })
        .collect();
    assert_eq!(
        ordered[..8],
        f.mapping.enrolled.iter().map(|o| o.uid).collect::<Vec<_>>()
    );
    assert_eq!(
        ordered[8..],
        f.owners[8..].iter().map(|o| o.uid).collect::<Vec<_>>()
    );
}

#[test]
fn pending_and_ready_without_proofs_are_not_enrolled() {
    let f = Fixture::new();
    let mut docs = f.docs.clone();
    docs[2]["items"][18]["status"] = json!({"phase":"Pending"});
    docs[0]["status"]["readyReplicas"] = json!(18);
    docs[1]["items"][0]["status"]["readyReplicas"] = json!(18);
    let mut bindings = f.bindings();
    bindings.remove(17); // Running and Ready, but has no independent proof.
    let s = run(&docs, &docs, &f.trust(&bindings)).unwrap();
    assert!(matches!(s.pods[17],Pod::Pending(id) if id==f.owners[17].uid));
    assert!(matches!(s.pods[18],Pod::Pending(id) if id==f.owners[18].uid));
}

#[test]
fn stale_ownership_storage_and_surplus_hold() {
    let f = Fixture::new();
    let b = f.bindings();
    let t = f.trust(&b);
    let mut docs = f.docs.clone();
    docs[0]["metadata"]["resourceVersion"] = json!("20");
    docs[1]["metadata"]["resourceVersion"] = json!("21");
    docs[1]["items"][0]["metadata"]["resourceVersion"] = json!("22");
    docs[2]["metadata"]["resourceVersion"] = json!("23");
    docs[2]["items"][0]["metadata"]["resourceVersion"] = json!("24");
    assert!(run(&f.docs, &docs, &t).is_ok());
    docs[0]["status"]["availableReplicas"] = json!(18);
    assert!(run(&f.docs, &docs, &t).is_ok());
    docs[2]["items"][0]["spec"]["nodeName"] = json!("node-b");
    assert!(matches!(run(&f.docs, &docs, &t), Err(Error::Stale)));
    for (doc, path, value) in [
        (0, "/status/observedGeneration", json!(2)),
        (1, "/items/0/status/observedGeneration", json!(2)),
        (
            1,
            "/items/0/metadata/ownerReferences/0/uid",
            json!(ident(5)),
        ),
        (1, "/items/0/spec/selector/matchLabels/app", json!("other")),
        (
            2,
            "/items/0/metadata/ownerReferences/0/uid",
            json!(ident(6)),
        ),
        (2, "/items/0/metadata/uid", json!(ident(8))),
        (
            2,
            "/items/0/spec/volumes/0/emptyDir",
            json!({"medium":"Memory"}),
        ),
        (
            2,
            "/items/0/spec/containers/0/volumeMounts/0/readOnly",
            json!(true),
        ),
        (
            2,
            "/items/0/status/conditions",
            json!([{"type":"Ready","status":"True"},{"type":"Ready","status":"True"}]),
        ),
    ] {
        let mut docs = f.docs.clone();
        if let Some(field) = docs[doc].pointer_mut(path) {
            *field = value;
        } else {
            let (parent, key) = path.rsplit_once('/').unwrap();
            docs[doc].pointer_mut(parent).unwrap()[key] = value;
        }
        assert!(run(&docs, &docs, &t).is_err(), "{path}");
    }
    for key in ["continue", "remainingItemCount"] {
        let mut docs = f.docs.clone();
        docs[2]["metadata"][key] = if key == "continue" {
            json!("next")
        } else {
            json!(1)
        };
        assert!(matches!(run(&docs, &docs, &t), Err(Error::Stale)));
    }
    let mut docs = f.docs.clone();
    docs[2]["items"].as_array_mut().unwrap().pop();
    assert!(matches!(run(&docs, &docs, &t), Err(Error::Stale)));
    let mut docs = f.docs.clone();
    let extra = docs[2]["items"][0].clone();
    docs[2]["items"].as_array_mut().unwrap().push(extra);
    assert!(matches!(run(&docs, &docs, &t), Err(Error::Surge)));
    let mut docs = f.docs.clone();
    docs[2]["items"][0]["metadata"]["deletionTimestamp"] = json!("now");
    assert!(matches!(run(&docs, &docs, &t), Err(Error::Terminating)));
}

#[test]
fn independent_pin_scope_and_sequence_are_required() {
    let f = Fixture::new();
    let mut b = f.bindings();
    b[0].witnesses[0].pin = [99; 32];
    assert!(matches!(
        run(&f.docs, &f.docs, &f.trust(&b)),
        Err(Error::RouteMismatch)
    ));
    b = f.bindings();
    b[0].owner.pin = [99; 32];
    b[0].witnesses = [b[0].owner; 3];
    assert!(matches!(
        run(&f.docs, &f.docs, &f.trust(&b)),
        Err(Error::Unsafe)
    ));
    b = f.bindings();
    b[18].disk = b[17].disk;
    assert!(matches!(
        run(&f.docs, &f.docs, &f.trust(&b)),
        Err(Error::Duplicate)
    ));
    b = f.bindings();
    let mut t = f.trust(&b);
    t.intent.deployment_uid = [20; 16];
    assert!(matches!(run(&f.docs, &f.docs, &t), Err(Error::Unsafe)));
    t.intent.deployment_uid = t.mapping.scope.deployment;
    t.sequence = t.mapping.observation;
    assert!(matches!(run(&f.docs, &f.docs, &t), Err(Error::Stale)));
    t.sequence = 6;
    t.intent.desired = 7;
    t.bindings = &b[..7];
    assert!(matches!(
        run(&f.docs, &f.docs, &t),
        Err(Error::Capacity | Error::Unsafe)
    ));
}

#[test]
fn rejects_duplicate_json_at_any_depth_and_bounded_inputs() {
    for raw in [
        br#"{"kind":"Pod","kind":"Pod"}"#.as_slice(),
        br#"{"metadata":{"uid":"x","\u0075id":"x"}}"#.as_slice(),
        br#"{} {}"#.as_slice(),
    ] {
        assert!(strict_json::parse(raw).is_err());
    }
    let long = vec![b' '; DEPLOYMENT_LIMIT + 1];
    assert!(matches!(
        read(&long, DEPLOYMENT_LIMIT),
        Err(Error::Capacity)
    ));
    for (nesting, allowed) in [(31, true), (32, false)] {
        let deep = "[".repeat(nesting) + "0" + &"]".repeat(nesting);
        assert_eq!(strict_json::parse(deep.as_bytes()).is_ok(), allowed);
    }
    let mut collection = json!({
        "apiVersion":"v1", "kind":"PodList", "metadata":{"resourceVersion":"v1"},
        "items": vec![Value::Null; MAX]
    });
    let bytes = serde_json::to_vec(&collection).unwrap();
    let parsed = read(&bytes, BODY_LIMIT).unwrap();
    assert_eq!(list(&parsed, "v1", "PodList").unwrap().len(), MAX);
    collection["items"]
        .as_array_mut()
        .unwrap()
        .push(Value::Null);
    let bytes = serde_json::to_vec(&collection).unwrap();
    assert!(matches!(read(&bytes, BODY_LIMIT), Err(Error::Invalid)));
    assert!(matches!(
        list(&collection, "v1", "PodList"),
        Err(Error::Capacity)
    ));
    let long = vec![b' '; BODY_LIMIT + 1];
    assert!(matches!(read(&long, BODY_LIMIT), Err(Error::Capacity)));
}

#[test]
fn typed_item_metadata_cannot_contradict_the_envelope() {
    let f = Fixture::new();
    let b = f.bindings();
    let t = f.trust(&b);
    for (doc, key, wrong) in [
        (1, "kind", json!("Deployment")),
        (1, "apiVersion", json!(null)),
        (2, "kind", json!("ReplicaSet")),
        (2, "apiVersion", json!("apps/v1")),
    ] {
        let mut docs = f.docs.clone();
        docs[doc]["items"][0][key] = wrong;
        assert!(matches!(run(&docs, &docs, &t), Err(Error::Invalid)));
    }
    let mut docs = f.docs.clone();
    docs[2].as_object_mut().unwrap().remove("kind");
    assert!(matches!(run(&docs, &docs, &t), Err(Error::Invalid)));
    let mut docs = f.docs.clone();
    docs[0].as_object_mut().unwrap().remove("apiVersion");
    assert!(matches!(run(&docs, &docs, &t), Err(Error::Invalid)));
}

#[test]
fn approved_mount_excludes_overlapping_and_ambiguous_paths() {
    let f = Fixture::new();
    let b = f.bindings();
    let t = f.trust(&b);
    for (path, allowed) in [
        ("/", false),
        ("/data/store", false),
        ("/data/store/segments", false),
        ("/data/cache/../store", false),
        ("/data//store", false),
        ("/data/store-sibling", true),
    ] {
        let mut docs = f.docs.clone();
        let spec = &mut docs[2]["items"][0]["spec"];
        spec["volumes"]
            .as_array_mut()
            .unwrap()
            .push(json!({"name":"shadow","emptyDir":{"medium":"Memory"}}));
        spec["containers"][0]["volumeMounts"]
            .as_array_mut()
            .unwrap()
            .push(json!({"name":"shadow","mountPath":path}));
        assert_eq!(run(&docs, &docs, &t).is_ok(), allowed, "{path}");
    }

    let mut b = f.bindings();
    b[18].store_path = "/data/store-sibling";
    assert!(matches!(
        run(&f.docs, &f.docs, &f.trust(&b)),
        Err(Error::Unsafe)
    ));
}

#[test]
fn controller_status_lag_and_extra_live_or_terminating_owners_hold() {
    let f = Fixture::new();
    let b = f.bindings();
    let t = f.trust(&b);
    let mut docs = f.docs.clone();
    docs[1]["items"][0]["status"]["replicas"] = json!(18);
    assert!(matches!(run(&docs, &docs, &t), Err(Error::Stale)));
    let mut docs = f.docs.clone();
    docs[1]["items"][0]["spec"]["replicas"] = json!(18);
    assert!(matches!(run(&docs, &docs, &t), Err(Error::Stale)));
    let mut docs = f.docs.clone();
    docs[0]["status"]["terminatingReplicas"] = json!(1);
    assert!(matches!(run(&docs, &docs, &t), Err(Error::Terminating)));
    let mut docs = f.docs.clone();
    docs[1]["items"][0]["status"]["terminatingReplicas"] = json!(1);
    assert!(matches!(run(&docs, &docs, &t), Err(Error::Terminating)));
    let mut docs = f.docs.clone();
    let mut rs = docs[1]["items"][0].clone();
    rs["metadata"]["uid"] = json!(ident(133));
    rs["metadata"]["name"] = json!("kiln-storage-other");
    docs[1]["items"].as_array_mut().unwrap().push(rs);
    assert!(matches!(run(&docs, &docs, &t), Err(Error::Surge)));
}
