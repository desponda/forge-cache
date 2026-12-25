use super::{BatchInput, Dir, Store, digest, failed_sync};
use std::{fs, io::ErrorKind};

#[test]
fn earlier_quota_refusal_survives_later_fresh_stream_index_failure() {
    const PAGE: usize = 4096;
    const CAPACITY: u64 = (2 * PAGE) as u64;
    let prior = [7; PAGE];
    let too_big = [8; 2 * PAGE];
    let fits = [9; PAGE];
    let mut inputs = [&too_big[..], &fits].map(|data| BatchInput::new(digest(data), data.to_vec()));
    for input in &mut inputs {
        input.prevalidate();
    }

    for try_group in [false, true] {
        let dir = Dir::new();
        let payload = dir.0.join("payload.v1.seg");
        let mut store = Store::open(&dir.0, CAPACITY, 4, 4).unwrap();
        store.put(digest(&prior), &prior).unwrap();
        let fault = failed_sync::inject(&mut store, &dir.0);
        // Refusing the first input must require no write. The second fits
        // exactly and hits the error only after its payload has been appended.
        fault.arm_post_payload_write(&payload, CAPACITY);
        let group = if try_group {
            store.try_group_fresh(&[&inputs[0], &inputs[1]])
        } else {
            Ok(None)
        };
        let kinds: Vec<_> = match group {
            Ok(None) => inputs
                .iter()
                .map(|input| store.put_input(input).unwrap_err().kind())
                .collect(),
            Ok(Some(outcomes)) => outcomes
                .into_iter()
                .map(|result| result.unwrap_err().kind())
                .collect(),
            // Queue::streams delivers an outer Store error to every caller.
            Err(error) => vec![error.kind(); inputs.len()],
        };
        assert!(fault.write_failed());
        assert_eq!(fs::read(&payload).unwrap(), [&prior[..], &fits].concat());
        drop(store);

        let reopened = Store::open_existing(&dir.0, CAPACITY, 4, 4).unwrap();
        assert_eq!(
            reopened
                .get(digest(&prior), PAGE as u64)
                .unwrap()
                .as_deref(),
            Some(prior.as_slice())
        );
        assert!(reopened.get(digest(&too_big), CAPACITY).unwrap().is_none());
        assert!(reopened.get(digest(&fits), PAGE as u64).unwrap().is_none());
        assert_eq!(
            reopened.inventory_summary().unwrap().tail_bytes,
            PAGE as u64
        );
        assert_eq!(
            kinds,
            [ErrorKind::StorageFull, ErrorKind::Other],
            "try_group={try_group}"
        );
    }
}
