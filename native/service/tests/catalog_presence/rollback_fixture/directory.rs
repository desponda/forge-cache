//! Tree ActionCache closure checks against one shared catalog and pinned owners.

use super::*;
use forge_service::store::Store;

struct DirectoryOutput {
    action_id: api::Digest,
    result: api::ActionResult,
    descriptor: Vec<u8>,
    descendant: &'static [u8],
}

impl DirectoryOutput {
    fn new(descendant: &'static [u8]) -> Self {
        let child = api::Directory {
            files: vec![api::FileNode {
                name: "result.bin".into(),
                digest: Some(api_digest(descendant)),
                ..Default::default()
            }],
            ..Default::default()
        };
        let root = api::Directory {
            directories: vec![api::DirectoryNode {
                name: "nested".into(),
                digest: Some(api_digest(&child.encode_to_vec())),
            }],
            ..Default::default()
        };
        let descriptor = api::Tree {
            root: Some(root),
            children: vec![child],
        }
        .encode_to_vec();
        let result = api::ActionResult {
            output_directories: vec![api::OutputDirectory {
                path: "outputs".into(),
                tree_digest: Some(api_digest(&descriptor)),
                is_topologically_sorted: true,
                ..Default::default()
            }],
            ..Default::default()
        };
        let action_id = api_digest(&[b"quorum-tree-action/".as_slice(), descendant].concat());
        Self {
            action_id,
            result,
            descriptor,
            descendant,
        }
    }

    async fn publish(&self, address: SocketAddrV4) -> Result<api::ActionResult, Status> {
        unary(
            address,
            UPDATE_ACTION,
            api::UpdateActionResultRequest {
                action_digest: Some(self.action_id.clone()),
                action_result: Some(self.result.clone()),
                digest_function: 1,
                ..Default::default()
            },
        )
        .await
        .map(Response::into_inner)
    }

    async fn read(&self, address: SocketAddrV4) -> Result<api::ActionResult, Status> {
        unary(
            address,
            GET_ACTION,
            api::GetActionResultRequest {
                action_digest: Some(self.action_id.clone()),
                digest_function: 1,
                ..Default::default()
            },
        )
        .await
        .map(Response::into_inner)
    }
}

fn start_ram_reader(fixture: &Fixture) -> Service {
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("FORGE_MIRROR_ACKS", "3")
        .env("FORGE_FRONTEND_RAM_BYTES", "65536")
        .env("FORGE_FRONTEND_RAM_ADMISSION", "first-hit")
        .arg("quorum-router")
        .arg(&fixture.config)
        .arg("0");
    fixture.root.start(command, START).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn quorum_directory_requires_receipts_and_live_owner_bytes() {
    let mut fixture = Fixture::start_with_policy(3).await;
    let outputs = [
        DirectoryOutput::new(b"quorum-tree-first-descendant"),
        DirectoryOutput::new(b"quorum-tree-second-descendant"),
    ];
    stop(&mut fixture.routers[0]);
    let mut command = Command::new(env!("CARGO_BIN_EXE_forge-service"));
    command
        .env_clear()
        .env("FORGE_MIRROR_ACKS", "3")
        .env("FORGE_DIRECTORY_OUTPUTS", "1")
        .arg("quorum-router")
        .arg(&fixture.config)
        .arg("0");
    fixture.routers[0] = fixture.root.start(command, START).unwrap();
    stop(&mut fixture.routers[1]);
    fixture.routers[1] = start_ram_reader(&fixture);
    let writer = fixture.routers[0].ready.address;
    let warm_reader = fixture.routers[1].ready.address;
    let ports = fixture.groups[0];

    // Check the actual enrolled endpoints before stopping them. This
    // deterministically catches a return to port-zero owner startup.
    let ephemeral = fs::read_to_string("/proc/sys/net/ipv4/ip_local_port_range").unwrap();
    let bounds: Vec<u16> = ephemeral
        .split_ascii_whitespace()
        .map(|value| value.parse().unwrap())
        .collect();
    let [first, last] = bounds.as_slice() else {
        panic!("expected two ephemeral range endpoints");
    };
    assert!(ports.iter().all(|port| !(*first..=*last).contains(port)));

    // A valid Tree receipt and every physical leaf copy are insufficient.
    let first = &outputs[0];
    write_blob(writer, &first.descriptor).await.unwrap();
    for owner in fixture.owners[..3].iter().flatten() {
        let address = owner.ready.address;
        write_blob(address, first.descendant).await.unwrap();
        assert_blob(address, first.descendant, Code::Ok).await;
    }
    assert_blob(warm_reader, &first.descriptor, Code::Ok).await;
    assert_blob(warm_reader, first.descendant, Code::NotFound).await;
    assert_eq!(
        first.publish(writer).await.unwrap_err().code(),
        Code::FailedPrecondition
    );
    assert_eq!(
        first.read(warm_reader).await.unwrap_err().code(),
        Code::NotFound
    );
    let refused = fixture.status();
    assert_eq!(refused["objects"], 2);
    assert_eq!(refused["actions"], 1);

    // The exact same action succeeds once its descendant has a receipt.
    write_blob(writer, first.descendant).await.unwrap();
    write_blob(writer, &outputs[1].descriptor).await.unwrap();
    write_blob(writer, outputs[1].descendant).await.unwrap();
    for output in &outputs {
        assert_eq!(output.publish(writer).await.unwrap(), output.result);
        assert_eq!(output.read(warm_reader).await.unwrap(), output.result);
        assert_blob(warm_reader, &output.descriptor, Code::Ok).await;
        assert_blob(warm_reader, output.descendant, Code::Ok).await;
    }
    // The publication setting belongs to each action authority process.
    // A read-capable router with the gate closed cannot replace a Tree row.
    assert_eq!(
        first.publish(warm_reader).await.unwrap_err().code(),
        Code::Unimplemented
    );
    assert_eq!(first.read(warm_reader).await.unwrap(), first.result);
    let committed = fixture.status();
    assert_eq!(committed["objects"], 5);
    assert_eq!(committed["actions"], 3);
    assert_eq!(committed["generation"], 1);

    let mut pins = [[0; 32]; 3];
    for (slot, enrolled) in pins.iter_mut().enumerate() {
        let owner = fixture.owners[slot].as_mut().unwrap();
        *enrolled = pin(owner).await;
        stop(owner);
    }
    // Both complete closures still read from RAM through the public CAS.
    // ActionCache must require fresh physical checks even for this router.
    for output in &outputs {
        assert_blob(warm_reader, &output.descriptor, Code::Ok).await;
        assert_blob(warm_reader, output.descendant, Code::Ok).await;
        assert_eq!(
            output.read(warm_reader).await.unwrap_err().code(),
            Code::Unavailable
        );
    }

    // Lose different parts of the two closures on each same-pinned owner.
    // The mock catalog retains the original receipts and action rows.
    let absent = [first.descriptor.as_slice(), outputs[1].descendant];
    let present = [first.descendant, outputs[1].descriptor.as_slice()];
    for (slot, (port, enrolled)) in ports.into_iter().zip(pins).enumerate() {
        let path = fixture.root.path().join(format!("rollback-owner-{slot}"));
        {
            let mut store = Store::open_existing(&path, 16 << 20, 1024, 4096).unwrap();
            for bytes in absent {
                let (actions, _) = store
                    .evict(Sha256::digest(bytes).into(), |_| {
                        panic!("owner has no actions")
                    })
                    .unwrap()
                    .expect("evict a previously acknowledged blob");
                assert_eq!(actions, 0);
            }
        }
        let mut command = fixture.root.owner(&path, port);
        command.env("FORGE_REQUIRE_EXISTING_STORE", "1");
        let owner = fixture.root.start(command, START).unwrap();
        assert_eq!(owner.ready.address.port(), port);
        assert_eq!(pin(&owner).await, enrolled);
        for bytes in absent {
            assert_blob(owner.ready.address, bytes, Code::NotFound).await;
        }
        for bytes in present {
            assert_blob(owner.ready.address, bytes, Code::Ok).await;
        }
        fixture.owners[slot] = Some(owner);
    }

    // A fresh router gives a clean independent absence check after restart.
    // The old reader still serves the absent bytes from its verified cache.
    stop(&mut fixture.routers[0]);
    fixture.routers[0] = start_router(&fixture.root, &fixture.config);
    let cold_reader = fixture.routers[0].ready.address;
    fixture.assert_seed_on_opposite_router().await;
    for (output, bytes) in outputs.iter().zip(absent) {
        assert_blob(warm_reader, bytes, Code::Ok).await;
        let error = output.read(warm_reader).await.unwrap_err();
        // The existing router can still be retiring a pre-restart channel.
        // The cold router below must observe an actual absence.
        assert!(
            matches!(error.code(), Code::NotFound | Code::Unavailable),
            "{error}"
        );
        assert_eq!(
            output.read(cold_reader).await.unwrap_err().code(),
            Code::NotFound
        );
    }
    assert_eq!(fixture.status(), committed);
    fixture.shutdown().await;
}
