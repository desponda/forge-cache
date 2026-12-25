//! Source-quorum guarantees when a prepared destination is unavailable.

use super::*;

fn stop_active(fixture: &mut Fixture, slot: usize) {
    assert!(slot < 3);
    stop(&mut fixture.owners[slot].take().expect("running active owner"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_active_owner_down_preserves_ack_with_exactly_one_repair() {
    let mut fixture = Fixture::start().await;
    let writer = fixture.routers[0].ready.address;
    let reader = fixture.routers[1].ready.address;
    assert_blob(reader, MOVING, Code::NotFound).await;
    let before = fixture.prepare();
    assert_eq!(before["objects"], 1);
    assert_eq!(before["actions"], 1);
    assert_eq!(before["aborts"], 0);
    fixture.stop_target(1);
    stop_active(&mut fixture, 1);

    write_blob(writer, MOVING)
        .await
        .expect("acknowledge moving upload on two active owners after abort");

    let after = fixture.status();
    assert_eq!(after["state"], "active");
    assert_eq!(after["generation"], 1);
    assert_eq!(after["groups"], serde_json::json!([fixture.groups[0]]));
    assert_eq!(after["acks"], 2);
    assert!(after["revision"].as_i64().unwrap() > before["revision"].as_i64().unwrap());
    assert_eq!(after["aborts"], 1);
    for field in ["destination", "weight", "worker_revision"] {
        assert_eq!(after.get(field), Some(&Value::Null), "{field}");
    }
    assert_eq!(after["objects"], 2);
    assert_eq!(after["actions"], 1);
    assert_eq!(after["repairs"], 1);

    for slot in [0, 2] {
        let owner = fixture.owners[slot].as_ref().unwrap().ready.address;
        assert_blob(owner, MOVING, Code::Ok).await;
    }
    for address in [writer, reader] {
        assert_blob(address, MOVING, Code::Ok).await;
    }
    fixture.assert_seed_on_opposite_router().await;
    assert_eq!(fixture.status(), after);
    fixture.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_active_owners_down_refuse_and_leave_local_bytes_unpublished() {
    let mut fixture = Fixture::start().await;
    let writer = fixture.routers[0].ready.address;
    let reader = fixture.routers[1].ready.address;
    let survivor = fixture.owners[0].as_ref().unwrap().ready.address;
    // Seed one owner directly so the negative case requires a catalog miss
    // even when a valid copy remains readable on the active placement.
    write_blob(survivor, MOVING)
        .await
        .expect("seed one local copy");
    assert_blob(reader, MOVING, Code::NotFound).await;
    let before = fixture.prepare();
    assert_eq!(before["objects"], 1);
    assert_eq!(before["actions"], 1);
    fixture.stop_target(1);
    for slot in [1, 2] {
        stop_active(&mut fixture, slot);
    }

    let error = write_blob(writer, MOVING)
        .await
        .expect_err("one active copy must never acknowledge a two-copy upload");
    assert_eq!(error.code(), Code::Unavailable, "{error}");

    assert_blob(survivor, MOVING, Code::Ok).await;
    assert_blob(survivor, SEED, Code::Ok).await;
    for address in [writer, reader] {
        assert_blob(address, MOVING, Code::NotFound).await;
    }

    // The publication invariant holds whether the failed upload has already
    // aborted the append or the operator still has to cancel it.
    let after = fixture.status();
    for field in [
        "generation",
        "groups",
        "acks",
        "objects",
        "actions",
        "repairs",
        "worker_revision",
    ] {
        assert_eq!(after[field], before[field], "{field}");
    }
    fixture.shutdown().await;
}
