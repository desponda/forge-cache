#![cfg(target_os = "linux")]
#![forbid(unsafe_code)]

//! Reject partial authority volumes without losing committed actions or CAS.
#[allow(dead_code)]
mod support;

mod codec {
    pub type BatchCodec<T, U> = tonic_prost::ProstCodec<T, U>;
}

#[allow(dead_code, clippy::doc_lazy_continuation)]
mod wire {
    tonic::include_proto!("api");
}

use sha2::{Digest as _, Sha256};
use std::{fs, net::SocketAddrV4, time::Duration};
use support::{Service, TestRoot};
use tonic::transport::{Channel, Endpoint};
use wire::build::bazel::remote::execution::v2::{
    ActionResult, BatchReadBlobsRequest, BatchUpdateBlobsRequest, Digest, GetActionResultRequest,
    UpdateActionResultRequest, action_cache_client::ActionCacheClient, batch_update_blobs_request,
    content_addressable_storage_client::ContentAddressableStorageClient,
};

const START: Duration = Duration::from_secs(5);
const RPC: Duration = Duration::from_secs(3);
const PAYLOAD: [u8; 4096] = [0x57; 4096];

fn channel(address: SocketAddrV4) -> Channel {
    Endpoint::from_shared(format!("http://{address}"))
        .unwrap()
        .connect_timeout(RPC)
        .timeout(RPC)
        .connect_lazy()
}

fn digest(bytes: &[u8]) -> Digest {
    Digest {
        hash: format!("{:x}", Sha256::digest(bytes)),
        size_bytes: bytes.len() as i64,
    }
}

fn stop(mut service: Service) {
    let exit = service.terminate(START).expect("stop fixture service");
    assert!(exit.status.success(), "{exit:?}");
}

async fn read_exact(address: SocketAddrV4, key: &Digest) {
    let reply = ContentAddressableStorageClient::new(channel(address))
        .batch_read_blobs(BatchReadBlobsRequest {
            digests: vec![key.clone()],
            digest_function: 1,
            ..Default::default()
        })
        .await
        .expect("read committed blob")
        .into_inner();
    let [item] = reply.responses.as_slice() else {
        panic!("expected one read result: {reply:?}");
    };
    assert_eq!(item.digest.as_ref(), Some(key));
    assert_eq!(item.status.as_ref().map_or(0, |status| status.code), 0);
    assert_eq!(item.compressor, 0);
    assert_eq!(item.data.as_ref(), PAYLOAD.as_slice());
}

#[tokio::test]
async fn partial_authority_volume_refuses_start_and_original_pair_restores_action() {
    let root = TestRoot::new().unwrap();
    let authority = root.store("authority").unwrap();
    let saved = root.store("detached").unwrap();
    let dirs = std::array::from_fn::<_, 3, _>(|i| root.store(&format!("owner-{i}")).unwrap());
    let owners = dirs
        .each_ref()
        .map(|dir| root.start(root.owner(dir, 0), START).expect("start owner"));
    let ports = owners.each_ref().map(|owner| owner.ready.address.port());
    let router = || {
        let mut command = root.router(&authority, 0, &[ports]);
        command.env("FORGE_MIRROR_ACKS", "3");
        command
    };
    let service = root.start(router(), START).expect("start strict router");
    let address = service.ready.address;
    let payload_key = digest(&PAYLOAD);
    let reply = ContentAddressableStorageClient::new(channel(address))
        .batch_update_blobs(BatchUpdateBlobsRequest {
            digest_function: 1,
            requests: vec![batch_update_blobs_request::Request {
                digest: Some(payload_key.clone()),
                data: PAYLOAD.to_vec(),
                ..Default::default()
            }],
            ..Default::default()
        })
        .await
        .expect("write through strict router")
        .into_inner();
    let [item] = reply.responses.as_slice() else {
        panic!("expected one write result: {reply:?}");
    };
    assert_eq!(item.digest.as_ref(), Some(&payload_key));
    assert_eq!(item.status.as_ref().map_or(0, |status| status.code), 0);

    let action_key = digest(b"authority recovery fixture action");
    let action = ActionResult {
        exit_code: 7,
        stdout_digest: Some(payload_key.clone()),
        ..Default::default()
    };
    let mut actions = ActionCacheClient::new(channel(address));
    assert_eq!(
        actions
            .update_action_result(UpdateActionResultRequest {
                action_digest: Some(action_key.clone()),
                action_result: Some(action.clone()),
                digest_function: 1,
                ..Default::default()
            })
            .await
            .expect("commit action referencing the mirrored blob")
            .into_inner(),
        action
    );
    drop(actions);
    stop(service);
    owners.into_iter().for_each(stop);

    // Every direct read now comes from an owner that reopened its original store.
    let owners = std::array::from_fn::<_, 3, _>(|i| {
        root.start(root.owner(&dirs[i], ports[i]), START)
            .expect("reopen owner at its enrolled port")
    });
    let members = authority.join("members.v1");
    let expected_members = fs::read(&members).unwrap();
    for name in ["index.v1.redb", "payload.v1.seg"] {
        let path = authority.join(name);
        let detached = saved.join(name);
        fs::rename(&path, &detached).unwrap();
        let result = root.start(router(), START);
        let Err(error) = result else {
            panic!("router reported readiness with {name} absent");
        };
        let exit = error.exit.expect("router must exit before readiness");
        assert!(error.cleanup_error.is_none());
        assert_eq!(exit.status.code(), Some(1), "{exit:?}");
        assert!(exit.stdout.is_empty(), "{exit:?}");
        assert!(
            exit.stderr.contains("inconsistent CAS index or payload"),
            "unexpected rejection with {name} absent: {exit:?}"
        );
        assert!(!path.try_exists().unwrap());
        assert_eq!(fs::read(&members).unwrap(), expected_members);
        for owner in &owners {
            read_exact(owner.ready.address, &payload_key).await;
        }
        fs::rename(detached, path).unwrap();
    }

    let service = root.start(router(), START).expect("restore authority pair");
    read_exact(service.ready.address, &payload_key).await;
    assert_eq!(
        ActionCacheClient::new(channel(service.ready.address))
            .get_action_result(GetActionResultRequest {
                action_digest: Some(action_key),
                digest_function: 1,
                ..Default::default()
            })
            .await
            .expect("read committed action from restored authority")
            .into_inner(),
        action
    );
    stop(service);
    owners.into_iter().for_each(stop);
}
