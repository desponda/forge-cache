//! Independent prefix and accounting oracle for the rebuild group selector.

use crate::frontend::cluster::catalog::growth::group_len;

type Receipt = ([u8; 32], u64);
const MIB: u64 = 1 << 20;

fn receipt(index: usize, size: u64) -> Receipt {
    let mut key = [0; 32];
    key[..8].copy_from_slice(&(index as u64).to_be_bytes());
    (key, size)
}

fn oracle(items: &[Receipt]) -> usize {
    if items
        .first()
        .is_some_and(|item| item.1 == 0 || item.1 > MIB)
    {
        return 1;
    }
    // Try every candidate prefix, counting in u128 independently of the
    // selector's running sum and stopping rule.
    (1..=items.len().min(16))
        .rev()
        .find(|&count| {
            let bytes: u128 = items[..count]
                .iter()
                .map(|&(_, size)| u128::from(size))
                .sum();
            bytes <= u128::from(MIB) && items[..count].iter().all(|item| item.1 != 0)
        })
        .unwrap_or(0)
}

#[test]
fn groups_exact_maximal_prefixes_and_accounts_for_each_page_in_order() {
    for (sizes, expected) in [
        (&[][..], 0),
        (&[0, 1][..], 1),
        (&[MIB + 1, 1][..], 1),
        (&[u64::MAX, u64::MAX][..], 1),
        (&[1][..], 1),
        (&[MIB][..], 1),
        (&[1, MIB - 1, 1][..], 2),
        (&[1, MIB, 1][..], 1),
        (&[1, 0, 1][..], 1),
        (&[1, u64::MAX, 1][..], 1),
        (&[MIB / 16; 16][..], 16),
        (&[1; 17][..], 16),
    ] {
        let items = sizes
            .iter()
            .enumerate()
            .map(|(i, &size)| receipt(i, size))
            .collect::<Vec<_>>();
        assert_eq!(oracle(&items), expected);
        assert_eq!(group_len(&items), expected, "sizes {sizes:?}");
    }

    const ROWS: usize = 8_205;
    const PAGE: usize = 64;
    // A spread of positive sizes near both caps, with occasional scalar
    // receipts and runs long enough to hit the item limit.
    let catalog = (0..ROWS)
        .map(|i| {
            let size = match i % 127 {
                0 => 0,
                1 => 128 * MIB,
                2 => MIB,
                3 => MIB - 1,
                4 => 1,
                5..=24 => MIB / 16,
                25..=81 => 63,
                _ => MIB / 3 + (i as u64 % 9),
            };
            receipt(i, size)
        })
        .collect::<Vec<_>>();
    let selected = |index: usize| index % 11 != 6;
    let expected = catalog
        .iter()
        .copied()
        .enumerate()
        .filter_map(|(i, row)| selected(i).then_some(row))
        .collect::<Vec<_>>();

    let mut visited = Vec::with_capacity(expected.len());
    let mut accounted_bytes = 0u128;
    for (page_index, page) in catalog.chunks(PAGE).enumerate() {
        let items = page
            .iter()
            .copied()
            .enumerate()
            .filter_map(|(i, row)| selected(page_index * PAGE + i).then_some(row))
            .collect::<Vec<_>>();
        let mut pending = items.as_slice();
        let mut page_bytes = 0u128;
        let start = visited.len();
        for _ in 0..items.len() {
            if pending.is_empty() {
                break;
            }
            let count = group_len(pending);
            assert_eq!(
                count,
                oracle(pending),
                "page {page_index}, consumed {}",
                visited.len() - start
            );
            assert!(
                (1..=pending.len()).contains(&count),
                "stalled or crossed page {page_index}"
            );
            let (group, tail) = pending.split_at(count);
            visited.extend_from_slice(group);
            page_bytes += group.iter().map(|item| u128::from(item.1)).sum::<u128>();
            pending = tail;
        }
        assert!(pending.is_empty());
        assert_eq!(&visited[start..], items.as_slice(), "page {page_index}");
        assert_eq!(
            page_bytes,
            items.iter().map(|item| u128::from(item.1)).sum::<u128>()
        );
        accounted_bytes += page_bytes;
    }

    assert_eq!(visited, expected);
    assert_eq!(
        accounted_bytes,
        expected.iter().map(|item| u128::from(item.1)).sum::<u128>()
    );
}
