use super::super::cas_dir::Dir;
use super::*;

#[test]
fn replacements_charge_net_edges_and_enforce_fanout_independently() {
    let dir = Dir::new();
    let db = Database::create(dir.0.join("fixture.redb")).unwrap();
    let tx = db.begin_write().unwrap();
    let mut objects = tx.open_table(OBJECTS).unwrap();
    let data: Vec<_> = (0..=64u8).map(|n| [n]).collect();
    for b in &data {
        let key = digest(b);
        objects.insert(&key, (1, key.as_slice())).unwrap();
    }
    let mut index =
        Dependencies::new(|bytes| Ok(bytes.iter().map(|&n| (digest(&[n]), 1)).collect()));

    // 4,096 action keys × 64 outputs. One uncommitted redb fixture.
    let action = |n| ([99; 32], n);
    let full: Vec<_> = (0..64).collect();
    for n in 0..4096 {
        let change = index.stage(&objects, action(n), None, &full).unwrap();
        index.apply(change);
    }
    let counts = |index: &Dependencies| {
        let mut actual = BTreeMap::new();
        for (key, _) in &index.edges {
            *actual.entry(*key).or_insert(0) += 1;
        }
        assert_eq!(index.counts, actual);
        data.iter()
            .map(|b| index.count(&digest(b)))
            .collect::<Vec<_>>()
    };
    let mut expected = vec![4096; 65];
    expected[64] = 0;
    assert_eq!(counts(&index), expected);

    // Replace 0 with 64 at capacity, retaining 63 saturated edges.
    let swapped: Vec<_> = (1..=64).collect();
    let change = index
        .stage(&objects, action(0), Some(&full), &swapped)
        .unwrap();
    assert_eq!(counts(&index), expected);
    index.apply(change);
    expected[0] -= 1;
    expected[64] += 1;
    assert_eq!(counts(&index), expected);

    // Adding 0 back fits its fanout but exceeds the total by one.
    let all: Vec<_> = (0..=64).collect();
    assert!(
        index
            .stage(&objects, action(0), Some(&swapped), &all)
            .is_err_and(|e| e.kind() == ErrorKind::StorageFull)
    );
    assert_eq!(counts(&index), expected);

    // Free one slot. A 4,097th reference to 1 still fails, while 0 fits.
    let change = index
        .stage(&objects, action(0), Some(&swapped), &full[1..])
        .unwrap();
    index.apply(change);
    expected[64] -= 1;
    assert!(
        index
            .stage(&objects, action(4096), None, &[1])
            .is_err_and(|e| e.kind() == ErrorKind::StorageFull)
    );
    assert_eq!(counts(&index), expected);
    let change = index.stage(&objects, action(4096), None, &[0]).unwrap();
    index.apply(change);
    expected[0] += 1;
    assert_eq!(counts(&index), expected);
}
