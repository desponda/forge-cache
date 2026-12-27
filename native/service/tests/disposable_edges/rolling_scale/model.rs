//! Independent all-bucket oracle for the published equal-weight rules.
//! Legacy placement sorts full ranks. Wide placement uses indexed vectors
//! and explicitly models the published last-element exchange.
pub(super) const BUCKETS: usize = 65_536;

pub(super) type Homes = (u16, Option<u16>);

pub(super) struct Cut {
    pub(super) active: Vec<Homes>,
    pub(super) prepared: Vec<Homes>,
}

fn mix(mut input: u64) -> u64 {
    input = input.wrapping_add(0x9e3779b97f4a7c15);
    for (shift, multiplier) in [(30, 0xbf58476d1ce4e5b9), (27, 0x94d049bb133111eb)] {
        input = (input ^ (input >> shift)).wrapping_mul(multiplier);
    }
    input ^ (input >> 31)
}

pub(super) fn quota(width: usize, slot: usize) -> usize {
    BUCKETS / width + usize::from(slot < BUCKETS % width)
}

fn legacy_append(primary: &mut [u16], width: usize) {
    for donor in 0..width - 1 {
        let mut ranked = primary
            .iter()
            .enumerate()
            .filter(|&(_, &slot)| usize::from(slot) == donor)
            .map(|(bucket, _)| bucket)
            .collect::<Vec<_>>();
        ranked.sort_unstable_by_key(|&bucket| mix((width as u64) << 32 | bucket as u64));
        for bucket in ranked.into_iter().skip(quota(width, donor)) {
            primary[bucket] = (width - 1) as u16;
        }
    }
}

fn wide_append(primary: &mut [u16], buckets: &mut Vec<Vec<u16>>, width: usize) {
    let existing = buckets.len();
    let mut released = Vec::new();
    for (donor, ids) in buckets.iter_mut().enumerate() {
        while ids.len() > quota(width, donor) {
            let end = ids.len() - 1;
            let seed = ((width as u64) << 32) | ((donor as u64) << 16) | end as u64;
            let selected = (mix(seed) % ids.len() as u64) as usize;
            ids.swap(selected, end);
            released.push(ids.pop().unwrap());
        }
    }
    let mut next = released.into_iter();
    for slot in existing..width {
        let ids = next.by_ref().take(quota(width, slot)).collect::<Vec<_>>();
        assert_eq!(ids.len(), quota(width, slot));
        for &bucket in &ids {
            primary[usize::from(bucket)] = slot as u16;
        }
        buckets.push(ids);
    }
    assert_eq!(next.next(), None, "unassigned donor surplus");
}

pub(super) fn walk(widths: &[usize], mut check: impl FnMut(usize, &Cut)) {
    let initial = widths[0];
    assert!(matches!(initial, 1 | 2 | 4 | 8));
    let mut primary = (0..BUCKETS)
        .map(|bucket| (bucket % initial) as u16)
        .collect::<Vec<_>>();
    let mut active = primary.iter().map(|&slot| (slot, None)).collect::<Vec<_>>();
    let mut prepared = active.clone();
    let mut members = Vec::new();
    let mut prior = initial;
    for &width in &widths[1..] {
        assert!((prior + 1..=1024).contains(&width));
        if width <= 8 {
            for step in prior + 1..=width {
                legacy_append(&mut primary, step);
            }
        }
        if width > 8 {
            if members.is_empty() {
                members.resize_with(prior, Vec::new);
                for (bucket, &slot) in active.iter().map(|(slot, _)| slot).enumerate() {
                    members[usize::from(slot)].push(bucket as u16);
                }
                // A crossing applies only the published target, including
                // when its starting width is below eight.
            }
            wide_append(&mut primary, &mut members, width);
        }
        for (bucket, &new) in primary.iter().enumerate() {
            let (old, fallback) = active[bucket];
            if new != old {
                assert!(usize::from(new) >= prior);
                prepared[bucket] = (old, Some(new));
                active[bucket] = (new, Some(old));
            } else {
                prepared[bucket] = (old, fallback);
            }
        }
        prior = width;
        let cut = Cut { active, prepared };
        check(width, &cut);
        (active, prepared) = (cut.active, cut.prepared);
    }
}

pub(super) fn cut(widths: &[usize]) -> Cut {
    let width = *widths.last().unwrap();
    let mut output = None;
    walk(widths, |w, cut| {
        if w == width {
            output = Some(Cut {
                active: cut.active.clone(),
                prepared: cut.prepared.clone(),
            });
        }
    });
    output.unwrap()
}
