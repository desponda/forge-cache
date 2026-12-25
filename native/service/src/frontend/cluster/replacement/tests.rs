use super::*;

#[tokio::test]
async fn replacement_refuses_a_missing_owner_that_returns_during_observation() {
    let reserve = tokio::net::TcpSocket::new_v4().unwrap();
    reserve.bind((Ipv4Addr::LOCALHOST, 0).into()).unwrap();
    let port = reserve.local_addr().unwrap().port();
    let error = timeout(
        DEADLINE,
        while_missing(port, async {
            // Hold the listener through the second probe by returning it as the
            // observation. A pre-probe alone would report success in this case.
            Ok(reserve.listen(1).unwrap())
        }),
    )
    .await
    .unwrap()
    .unwrap_err();
    assert_eq!(
        error.to_string(),
        "selected missing owner has a listening endpoint"
    );
}

#[test]
fn replacement_cursor_is_exclusive_and_bound_to_the_membership_and_port() {
    let cursor = Cursor::new(b"generation one and its members", 9102);
    let key = [0xab; 32];
    let token = cursor.encode(key);
    assert_eq!(cursor.after("start").unwrap(), None);
    assert_eq!(cursor.after(&token).unwrap(), Some(key));
    assert!(cursor.after("done").is_err());
    assert!(cursor.after(&token.to_uppercase()).is_err());
    assert!(
        Cursor::new(b"generation two and its members", 9102)
            .after(&token)
            .is_err()
    );
    assert!(
        Cursor::new(b"generation one and its members", 9101)
            .after(&token)
            .is_err()
    );
    let (check, _) = token.split_once(':').unwrap();
    assert!(
        cursor
            .after(&format!("{check}:{}", "00".repeat(32)))
            .is_err()
    );
}

#[test]
fn count_present_and_one_sided_rows_with_no_historical_bytes() {
    let prior = Placement::initial(2).unwrap();
    let current = prior.append(2).unwrap();
    let key = |old, new| {
        (0..=u16::MAX)
            .find_map(|bucket| {
                let mut key = [0; 32];
                key[..2].copy_from_slice(&bucket.to_le_bytes());
                (prior.route(&key) == old && current.route(&key) == new).then_some(key)
            })
            .unwrap()
    };
    let resident = key(0, 0);
    let mut left = resident;
    left[31] = 1;
    let mut right = resident;
    right[31] = 2;
    let moved = key(0, 2);
    let wrong = key(1, 1);
    let [both, only_a, only_b] = [
        [Some(true), Some(true), None],
        [Some(true), Some(false), None],
        [Some(false), Some(true), None],
    ];
    let mut page = union::Observation {
        rows: vec![
            (resident, 263, both),
            (left, 25, only_a),
            (right, 37, only_b),
            (moved, 900, both),
        ],
        available: [true, true, false],
        more: false,
    };
    let previous = [prior];
    let summary = summarize(&page, 0, &current, &previous).unwrap();
    assert_eq!(
        summary.observed.json(),
        json!({"rows":3,"logical_bytes":325})
    );
    assert_eq!(summary.both.json(), json!({"rows":1,"logical_bytes":263}));
    assert_eq!(summary.only[0].json(), json!({"rows":1,"logical_bytes":25}));
    assert_eq!(summary.only[1].json(), json!({"rows":1,"logical_bytes":37}));
    assert_eq!(summary.historical_rows, 1);

    page.rows.push((wrong, 1, only_b));
    assert!(summarize(&page, 0, &current, &previous).is_err());
    page.rows = vec![(resident, 1, [Some(true), None, None])];
    assert!(summarize(&page, 0, &current, &previous).is_err());
    page.rows.clear();
    assert_eq!(
        summarize(&page, 0, &current, &previous)
            .unwrap()
            .observed
            .rows,
        0
    );
}
