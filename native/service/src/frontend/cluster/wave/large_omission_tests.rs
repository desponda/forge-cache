use super::*;
use crate::{
    Cache, Store,
    cas_dir::Dir,
    frontend::{
        cluster::{Authority, Placement, connect_owner, rotation::Rotation},
        disconnected, owner_unavailable,
        spool_lease::SpoolLease,
    },
    incoming::{large_member_pin, member_header},
};
use std::{
    io::ErrorKind,
    sync::atomic::{AtomicBool, Ordering::Relaxed},
};
use tonic::Code;

struct Fixture {
    cluster: Cluster,
    _dir: Dir,
}

impl Fixture {
    fn new(large: bool, two_ack: bool, parallel: bool) -> Self {
        let dir = Dir::new();
        let spool = large.then(|| {
            let scratch = dir.0.join("scratch");
            std::fs::create_dir(&scratch).unwrap();
            SpoolLease::open(&scratch, 2, 8192).unwrap()
        });
        let first = Frontend::new(connect_owner(19101).unwrap(), false);
        let peers = std::array::from_fn(|slot| {
            let identity = member_header(&[slot as u8 + 1; 32]);
            let pin = if large {
                large_member_pin(&identity)
            } else {
                identity
            };
            Frontend {
                owner: connect_owner(19101 + slot as u16).unwrap(),
                replica: Some(pin),
                ..first.clone()
            }
        });
        let cluster = Cluster {
            staging: None,
            ledger_generation: None,
            shards: Arc::new(vec![peers]),
            actions: Authority::Local(Cache::new(Store::open(&dir.0, 4096, 16, 16).unwrap())),
            debt: None,
            tolerate_one: two_ack,
            early_fallback: false,
            local_verify: false,
            spool,
            ram: None,
            proofs: Arc::default(),
            waves: parallel.then(Arc::default),
            rotation: Arc::new(Rotation::new(1)),
            placement: Arc::new(Placement::initial(1).unwrap()),
            metrics: None,
        };
        Self { cluster, _dir: dir }
    }

    async fn wave(
        &self,
        kind: WaveKind,
        failures: [Option<Status>; 3],
    ) -> ([bool; 3], Result<[Option<usize>; 3], Status>) {
        let visited: [AtomicBool; 3] = Default::default();
        let result = self
            .cluster
            .mirror_wave(0, kind, async |channel| {
                // Inspect the selected pin without sending an RPC.
                let slot = self.cluster.shards[0]
                    .iter()
                    .position(|peer| peer.replica == channel.replica)
                    .expect("wave chose exactly one fixture owner");
                assert!(!visited[slot].swap(true, Relaxed), "retried mirror call");
                match &failures[slot] {
                    Some(failure) => Err(failure.clone()),
                    None => Ok(slot),
                }
            })
            .await;
        (visited.map(AtomicBool::into_inner), result)
    }
}

#[test]
fn large_mirror_does_not_accept_an_unattempted_member() {
    let error = decide_with_policy(true, true, [Some(Ok(())), None, Some(Ok(()))]).unwrap_err();
    assert_eq!(error.code(), Code::Internal);
}

fn lost(kind: ErrorKind) -> Status {
    let mut error = Status::unknown("connector failed");
    error.set_source(Arc::new(std::io::Error::from(kind)));
    let error = owner_unavailable(&error);
    assert!(disconnected(&error));
    error
}

#[tokio::test]
async fn large_mirror_contacts_the_cooling_pin_on_every_wave() {
    for parallel in [false, true] {
        let fixture = Fixture::new(true, true, parallel);
        fixture.cluster.rotation.cool_down(0, 1);
        for kind in [WaveKind::Lookup, WaveKind::Upload] {
            let wrong = Status::unavailable(crate::incoming::WRONG_MEMBER);
            let (visited, result) = fixture.wave(kind, [None, Some(wrong), None]).await;
            assert!(visited[1], "cooldown hid the wrong owner pin");
            assert_eq!(result.unwrap_err().message(), crate::incoming::WRONG_MEMBER);
            let (visited, result) = fixture.wave(kind, [None, None, None]).await;
            assert_eq!(visited, [true; 3]);
            assert_eq!(result.unwrap(), [Some(0), Some(1), Some(2)]);
        }
    }
}

#[tokio::test]
async fn large_mirror_omits_only_one_locally_classified_socket_error() {
    let reset = lost(ErrorKind::ConnectionReset);
    let response = reset.clone().into_http::<()>();
    let wire = Status::from_header_map(response.headers()).unwrap();
    assert_eq!(
        (wire.code(), wire.message()),
        (reset.code(), reset.message())
    );
    assert!(!disconnected(&wire));
    let refused = lost(ErrorKind::ConnectionRefused);

    for parallel in [false, true] {
        let fixture = Fixture::new(true, true, parallel);
        for kind in [WaveKind::Lookup, WaveKind::Upload] {
            for outage in [reset.clone(), refused.clone()] {
                let (visited, result) = fixture.wave(kind, [None, Some(outage), None]).await;
                assert_eq!(visited, [true; 3]);
                assert_eq!(result.unwrap(), [Some(0), None, Some(2)]);
            }
            for hard in [
                wire.clone(),
                Status::unavailable("owner channel retiring"),
                Status::deadline_exceeded("local deadline"),
                Status::resource_exhausted("upload pool busy"),
            ] {
                let (_, result) = fixture.wave(kind, [None, Some(hard.clone()), None]).await;
                let error = result.unwrap_err();
                assert_eq!(
                    (error.code(), error.message()),
                    (hard.code(), hard.message())
                );
                assert!(!disconnected(&error));
            }
            let (_, result) = fixture
                .wave(kind, [Some(reset.clone()), None, Some(refused.clone())])
                .await;
            assert!(disconnected(&result.unwrap_err()));
        }
    }
}

#[tokio::test]
async fn large_mirror_preserves_standard_two_ack_and_large_strict_controls() {
    for parallel in [false, true] {
        let standard = Fixture::new(false, true, parallel);
        standard.cluster.rotation.cool_down(0, 1);
        let (visited, result) = standard.wave(WaveKind::Lookup, [None, None, None]).await;
        assert_eq!(visited, [true, false, true]);
        assert_eq!(result.unwrap(), [Some(0), None, Some(2)]);
        let standard = Fixture::new(false, true, parallel);
        let (_, result) = standard
            .wave(
                WaveKind::Upload,
                [
                    None,
                    Some(Status::unavailable("standard transient failure")),
                    None,
                ],
            )
            .await;
        assert_eq!(result.unwrap(), [Some(0), None, Some(2)]);
        let strict = Fixture::new(true, false, parallel);
        strict.cluster.rotation.cool_down(0, 1);
        let (visited, result) = strict
            .wave(
                WaveKind::Lookup,
                [None, Some(lost(ErrorKind::ConnectionRefused)), None],
            )
            .await;
        assert!(visited[1]);
        assert_eq!(result.unwrap_err().code(), Code::Unavailable);
    }
}
