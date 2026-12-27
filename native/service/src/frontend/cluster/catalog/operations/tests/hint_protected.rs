//! Warm file-only hints must retain protected withdrawal and proof fences.
use super::*;

async fn prime(lab: &Lab) {
    // Install protected CONFIG independently so the cold action lookup
    // cannot appear more expensive merely because the router needed a reload.
    let snapshot = lab.router.catalog().unwrap().snapshot(&[]).await.unwrap();
    assert!(snapshot.epoch.routes.protected_turnover());
    assert!(snapshot.epoch.routes.marked().is_empty());
    let initial_calls = lab.fixture.ledger().calls.reads;
    let initial_writes = lab.writes();
    assert_eq!(lab.lookup().await.unwrap(), lab.result);
    let cold_calls = lab.fixture.ledger().calls.reads - initial_calls;
    assert_eq!(*lab.owner.visits.lock().unwrap(), [blob(FILE)]);

    let before = lab.fixture.ledger().calls.reads;
    assert_eq!(lab.lookup().await.unwrap(), lab.result);
    let warm_calls = lab.fixture.ledger().calls.reads - before;
    assert_eq!(warm_calls + 1, cold_calls, "expected the warmed hint path");
    assert_eq!(
        *lab.owner.visits.lock().unwrap(),
        [blob(FILE), blob(FILE)],
        "a metadata hint still needs a fresh owner proof"
    );
    assert_eq!(lab.writes(), initial_writes);
}

#[tokio::test]
async fn warm_hint_does_not_read_marked_dependency_and_cas_remains_eligible() {
    timeout(WAIT, async {
        let lab = Lab::start(Mode::Protected, false).await;
        prime(&lab).await;
        lab.mark(blob(FILE)).await;
        let writes = lab.writes();

        assert_eq!(lab.lookup().await.unwrap_err().code(), Code::NotFound);
        assert_eq!(
            *lab.owner.visits.lock().unwrap(),
            [blob(FILE), blob(FILE)],
            "marked dependency reached an owner before the lookup was refused"
        );

        lab.assert_cas_read(FILE).await;
        assert_eq!(*lab.owner.visits.lock().unwrap(), [blob(FILE); 3]);
        assert_eq!(lab.writes(), writes);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn warm_hint_fences_a_config_change_after_the_last_owner_payload() {
    for mark_dependency in [true, false] {
        timeout(WAIT, async {
            let lab = Lab::start(Mode::Protected, false).await;
            prime(&lab).await;
            let (entered, witness) = oneshot::channel();
            let (resume, release) = oneshot::channel();
            *lab.owner.gate.lock().unwrap() = Some((entered, release));
            let before = lab.writes();

            let (reply, writes) = tokio::join!(lab.lookup(), async {
                witness.await.unwrap();
                assert_eq!(*lab.owner.visits.lock().unwrap(), [blob(FILE); 3]);
                assert_eq!(lab.writes(), before);
                // The owner has yielded the full payload but is still holding
                // EOF. Change CONFIG before this exact proof can complete.
                lab.mark(if mark_dependency {
                    blob(FILE)
                } else {
                    lab.other
                })
                .await;
                let writes = lab.writes();
                resume.send(()).unwrap();
                writes
            });
            let code = reply
                .expect_err("warmed lookup crossed a CONFIG change")
                .code();
            assert_eq!(*lab.owner.visits.lock().unwrap(), [blob(FILE); 3]);
            if mark_dependency {
                assert!(matches!(code, Code::Aborted | Code::NotFound), "{code:?}");
                assert_eq!(lab.lookup().await.unwrap_err().code(), Code::NotFound);
                assert_eq!(*lab.owner.visits.lock().unwrap(), [blob(FILE); 3]);
            } else {
                assert_eq!(code, Code::Aborted, "an unrelated mark also changes CONFIG");
                assert_eq!(lab.lookup().await.unwrap(), lab.result);
                assert_eq!(*lab.owner.visits.lock().unwrap(), [blob(FILE); 4]);
            }
            assert_eq!(lab.writes(), writes);
        })
        .await
        .unwrap();
    }
}
