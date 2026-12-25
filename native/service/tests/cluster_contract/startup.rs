use super::*;
use std::fs;

fn no_members(actions: &Path) {
    for file in ["members.v1", "members.pending"] {
        assert!(!actions.join(file).try_exists().unwrap(), "{file}");
    }
}

fn reject(root: &TestRoot, actions: &Path, groups: &[[u16; 3]], case: &str) -> String {
    refused(output(&mut root.router(actions, 0, groups)), case)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_enrollment_and_recovery_preserve_the_original_layout() {
    run_case(enrollment()).await;
}

async fn enrollment() {
    let root = TestRoot::new().unwrap();
    let paths: [_; 6] = dirs(&root, "owner");
    let mut owners = paths
        .each_ref()
        .map(|dir| Some(start(&root, root.owner(dir, 0))));
    let ports = owners.each_ref().map(|node| port(node.as_ref().unwrap()));
    let [a, b, c, d, e, f] = ports;
    let groups = [[a, b, c], [d, e, f]];
    let actions = root.store("actions").unwrap();
    let invalid = root.store("invalid").unwrap();
    assert!(reject(&root, &invalid, &[groups[0]; 2], "duplicate ports").contains("distinct"));
    assert!(!invalid.join("placement.v1").exists());

    // Choose a router port while all owners are still bound.
    let reserved = reserve();
    stop(owners[0].take().unwrap());
    let mut first_attempt = root.router(&actions, bind_port(&reserved), &groups);
    drop(reserved);
    refused(
        output(&mut first_attempt),
        "first startup with a missing owner",
    );
    no_members(&actions);
    let placement = actions.join("placement.v1");
    let original = fs::read(&placement).unwrap();

    let clone_dir = root.store("clone").unwrap();
    for file in ["index.v1.redb", "payload.v1.seg"] {
        fs::copy(paths[0].join(file), clone_dir.join(file)).unwrap();
    }
    owners[0] = Some(start(&root, root.owner(&paths[0], a)));
    let clone = start(&root, root.owner(&clone_dir, 0));
    let duplicate = root.store("duplicate").unwrap();
    assert!(
        reject(
            &root,
            &duplicate,
            &[[a, port(&clone), c]],
            "copied identity"
        )
        .contains("member identities")
    );
    no_members(&duplicate);
    stop(clone);

    let reversed = [groups[1], groups[0]];
    assert!(
        reject(
            &root,
            &actions,
            &reversed,
            "changed layout after failed discovery"
        )
        .contains("initial cluster placement changed")
    );
    no_members(&actions);
    assert_eq!(fs::read(&placement).unwrap(), original);
    let route = router(&root, &actions, 0, &groups);

    let retaining_dir = root.store("retaining").unwrap();
    let mut retaining = root.owner(&retaining_dir, 0);
    retaining.env("FORGE_RETENTION", "fifo");
    let retaining = start(&root, retaining);
    for (name, ineligible) in [
        ("recursive", port(&route)),
        ("retaining-router", port(&retaining)),
    ] {
        let dir = root.store(name).unwrap();
        assert!(
            reject(&root, &dir, &[[ineligible, b, c]], name)
                .contains("expected a standard storage member")
        );
        no_members(&dir);
    }
    stop(retaining);
    stop(route);

    let enroll = || output(command(&root).arg("enroll").arg(&actions));
    let members = actions.join("members.v1");
    let accepted = fs::read(&members).unwrap();
    refused(enroll(), "enrolling an already bound authority");
    fs::write(&members, [0; 8]).unwrap();
    reject(&root, &actions, &groups, "torn membership");
    refused(enroll(), "enrolling over torn membership");
    assert_eq!(fs::read(&members).unwrap(), [0; 8]);
    fs::remove_file(&members).unwrap();
    reject(&root, &actions, &groups, "missing accepted membership");
    assert!(
        refused(enroll(), "re-enrollment after a missing receipt file")
            .contains("missing previously accepted membership")
    );
    no_members(&actions);
    fs::write(&members, &accepted).unwrap();

    let mut damaged = original.clone();
    let last = damaged.len() - 2;
    damaged[last] ^= 1;
    fs::write(&placement, &damaged).unwrap();
    let repair = output(
        command(&root)
            .arg("repair")
            .arg(&actions)
            .arg(wire_client::digest(b"left").hash)
            .arg("4"),
    );
    refused(repair, "repair against corrupt placement");
    reject(&root, &actions, &groups, "corrupt placement");
    assert_eq!(fs::read(&placement).unwrap(), damaged);
    assert_eq!(fs::read(&members).unwrap(), accepted);
    fs::write(&placement, &original).unwrap();
    reject(&root, &actions, &reversed, "reordered accepted groups");
    stop(router(&root, &actions, 0, &groups));
    assert_eq!(fs::read(&members).unwrap(), accepted);
    assert_eq!(fs::read(&placement).unwrap(), original);
    for owner in owners.into_iter().flatten() {
        stop(owner);
    }
}
