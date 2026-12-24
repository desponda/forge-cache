// Local synchronous append timings. Excludes creation, validation and cleanup.
#[cfg(target_os = "linux")]
fn main() -> std::io::Result<()> {
    use forge_storage::segment::Segment;
    use std::time::Instant;

    const SEED: u32 = 42;
    const SIZE: usize = 60 * 1024;
    const GROUP: usize = 16;
    const GROUPS: usize = 8;
    const COUNT: usize = GROUP * GROUPS;

    let mut state = SEED;
    let mut data = vec![0_u8; COUNT * SIZE];
    for byte in &mut data {
        state = state.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
        *byte = (state >> 24) as u8;
    }
    let chunks: Vec<_> = data.chunks(SIZE).collect();
    let mut trials = Vec::new();
    for pair in 1..=5 {
        for batch in [pair % 2 == 0, pair % 2 != 0] {
            let width = if batch { GROUP } else { 1 };
            let path = std::env::temp_dir()
                .join(format!("forge-group-{}-{pair}-{width}", std::process::id()));
            let mut segment = Segment::create(&path, data.len() as u64)?;
            let mut locations = Vec::with_capacity(COUNT);
            let mut ack_ns = Vec::with_capacity(COUNT / width);
            let mut group_ns = Vec::with_capacity(GROUPS);
            let start = Instant::now();
            for group in chunks.chunks(GROUP) {
                let group_start = Instant::now();
                if batch {
                    let locs = segment.append_batch(group)?;
                    ack_ns.push(group_start.elapsed().as_nanos());
                    locations.extend(locs);
                } else {
                    for chunk in group {
                        let call = Instant::now();
                        let loc = segment.append(chunk)?;
                        ack_ns.push(call.elapsed().as_nanos());
                        locations.push(loc);
                    }
                }
                group_ns.push(group_start.elapsed().as_nanos());
            }
            let elapsed_ns = start.elapsed().as_nanos();

            assert_eq!(locations.len(), COUNT);
            assert_eq!(segment.len(), data.len() as u64);
            drop(segment);
            let reopened = Segment::open(&path, data.len() as u64)?;
            for (i, loc) in locations.iter().enumerate() {
                assert_eq!(loc.offset, (i * SIZE) as u64);
                assert!(reopened.read(loc)? == chunks[i], "wrong chunk {i}");
            }
            drop(reopened);
            std::fs::remove_file(path)?;
            trials.push(format!(
                r#"{{"pair":{pair},"chunksPerAck":{width},"elapsedNs":{elapsed_ns},"ackNs":{ack_ns:?},"groupNs":{group_ns:?}}}"#
            ));
        }
    }
    println!(
        r#"{{"version":1,"seed":{SEED},"chunkBytes":{SIZE},"groupSize":{GROUP},"groups":{GROUPS},"trials":[{}]}}"#,
        trials.join(",")
    );
    Ok(())
}

#[cfg(not(target_os = "linux"))]
fn main() {
    panic!("group_bench requires Linux");
}
