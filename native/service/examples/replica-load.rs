//! Compare ordinary triple writes with shared preparation across replicas.
#![forbid(unsafe_code)]

#[cfg(target_os = "linux")]
fn main() -> bench::Result<()> {
    bench::launch()
}

#[cfg(not(target_os = "linux"))]
fn main() -> std::io::Result<()> {
    Err(std::io::Error::other("replica-load requires Linux"))
}

#[cfg(target_os = "linux")]
mod bench {
    use forge_service::store::{OBJECT_LIMIT, Store};
    use serde_json::json;
    use sha2::{Digest, Sha256};
    use std::{
        collections::{BTreeMap, BTreeSet},
        env, fs, io,
        os::unix::fs::DirBuilderExt,
        path::{Path, PathBuf},
        process::{Child, Command, ExitStatus, Stdio},
        time::{Duration, Instant, SystemTime, UNIX_EPOCH},
    };
    use tokio::{
        signal::unix::{SignalKind, signal},
        time::{sleep, timeout},
    };

    pub type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;
    type Key = [u8; 32];
    type Item<'a> = (Key, &'a [u8]);
    const MIB: usize = 1 << 20;
    const MAX_BATCH: usize = 3 * MIB;
    const MAX_ITEMS: usize = 128;
    const STORE_BYTES: u64 = (24 * MIB) as u64;
    const STORE_OBJECTS: u64 = 1024;
    const STORE_PARTS: u64 = 8192;
    const SEED: u64 = 42;
    const RUN_LIMIT: Duration = Duration::from_secs(56);
    const REAP_LIMIT: Duration = Duration::from_secs(2);
    const POLL: Duration = Duration::from_millis(10);

    struct Scratch {
        path: PathBuf,
        safe_to_remove: bool,
    }

    impl Scratch {
        fn new() -> Result<Self> {
            let parent = env::temp_dir().canonicalize()?;
            let nonce = SystemTime::now().duration_since(UNIX_EPOCH)?.as_nanos();
            let path = parent.join(format!("forge-replica-load-{}-{nonce}", std::process::id()));
            fs::DirBuilder::new().mode(0o700).create(&path)?;
            Ok(Self {
                path,
                safe_to_remove: true,
            })
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            if self.safe_to_remove {
                if let Err(error) = fs::remove_dir_all(&self.path) {
                    eprintln!("remove {}: {error}", self.path.display());
                }
            } else {
                eprintln!("worker not reaped, preserving {}", self.path.display());
            }
        }
    }

    struct Worker<'a> {
        child: Child,
        scratch: &'a mut Scratch,
    }

    impl Worker<'_> {
        async fn wait(&mut self) -> io::Result<ExitStatus> {
            loop {
                if let Some(status) = self.child.try_wait()? {
                    self.scratch.safe_to_remove = true;
                    return Ok(status);
                }
                sleep(POLL).await;
            }
        }
    }

    impl Drop for Worker<'_> {
        fn drop(&mut self) {
            if self.scratch.safe_to_remove {
                return;
            }
            let _ = self.child.kill();
            let until = Instant::now() + REAP_LIMIT;
            loop {
                match self.child.try_wait() {
                    Ok(Some(_)) => {
                        self.scratch.safe_to_remove = true;
                        return;
                    }
                    Ok(None) if Instant::now() < until => std::thread::sleep(POLL),
                    _ => return,
                }
            }
        }
    }

    struct Blob {
        key: Key,
        data: Vec<u8>,
    }

    impl Blob {
        fn new(data: Vec<u8>) -> Self {
            Self {
                key: digest(&data),
                data,
            }
        }

        fn item(&self) -> Item<'_> {
            (self.key, &self.data)
        }
    }

    fn digest(bytes: &[u8]) -> Key {
        Sha256::digest(bytes).into()
    }

    fn payload(id: u64, bytes: usize) -> Vec<u8> {
        let mut random = SEED ^ (id << 32);
        let mut data = vec![0; bytes];
        for word in data.as_chunks_mut::<8>().0 {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            *word = random.to_le_bytes();
        }
        data
    }

    struct Fixture {
        name: &'static str,
        seed: Vec<Blob>,
        writes: Vec<Blob>,
    }

    fn fixtures(quick: bool) -> [Fixture; 3] {
        let small = (0..if quick { 128 } else { 512 })
            .map(|id| Blob::new(payload(id, 4096)))
            .collect();
        let sizes = if quick {
            vec![MIB, 4 * MIB]
        } else {
            [vec![MIB; 6], vec![4 * MIB; 2]].concat()
        };
        let large = sizes
            .into_iter()
            .enumerate()
            .map(|(id, size)| Blob::new(payload(id as u64 + 1024, size)))
            .collect();
        let seed: Vec<_> = (0..if quick { 2 } else { 6 })
            .map(|id| Blob::new(payload(id + 2048, MIB)))
            .collect();
        let edits = seed
            .iter()
            .enumerate()
            .map(|(id, original)| {
                let mut data = vec![0xa0 + id as u8; 17];
                data.extend_from_slice(&original.data);
                Blob::new(data)
            })
            .collect();
        [
            Fixture {
                name: "unique-small",
                seed: Vec::new(),
                writes: small,
            },
            Fixture {
                name: "large-cdc",
                seed: Vec::new(),
                writes: large,
            },
            Fixture {
                name: "shifted-reuse",
                seed,
                writes: edits,
            },
        ]
    }

    struct Model {
        logical: u64,
        seeded_segment: u64,
        final_segment: u64,
        objects: BTreeMap<Key, u64>,
    }

    fn model(fixture: &Fixture) -> Result<Model> {
        let mut result = Model {
            logical: fixture
                .writes
                .iter()
                .map(|blob| blob.data.len() as u64)
                .sum(),
            seeded_segment: 0,
            final_segment: 0,
            objects: BTreeMap::new(),
        };
        let mut chunks = BTreeSet::new();
        for (phase, blobs) in [&fixture.seed, &fixture.writes].into_iter().enumerate() {
            for blob in blobs {
                if result
                    .objects
                    .insert(blob.key, blob.data.len() as u64)
                    .is_some()
                {
                    return Err("fixture contains duplicate object keys".into());
                }
                for part in forge_storage::split(&blob.data) {
                    if chunks.insert((digest(part), part.len())) {
                        result.final_segment += part.len() as u64;
                    }
                }
            }
            if phase == 0 {
                result.seeded_segment = result.final_segment;
            }
        }
        let new_bytes = result.final_segment - result.seeded_segment;
        if (fixture.seed.is_empty() && new_bytes != result.logical)
            || (!fixture.seed.is_empty() && (new_bytes == 0 || new_bytes >= result.logical / 2))
        {
            return Err(
                "fixture no longer models unique writes or substantial shifted reuse".into(),
            );
        }
        Ok(result)
    }

    fn batches(blobs: &[Blob]) -> Vec<Vec<Item<'_>>> {
        let mut result = Vec::new();
        let mut batch = Vec::new();
        let mut bytes = 0;
        for blob in blobs {
            let size = blob.data.len();
            assert!(size <= OBJECT_LIMIT);
            if !batch.is_empty() && (batch.len() == MAX_ITEMS || bytes + size > MAX_BATCH) {
                result.push(std::mem::take(&mut batch));
                bytes = 0;
            }
            if size > MAX_BATCH {
                result.push(vec![blob.item()]);
            } else {
                batch.push(blob.item());
                bytes += size;
            }
        }
        if !batch.is_empty() {
            result.push(batch);
        }
        result
    }

    #[derive(Clone, Copy)]
    enum Mode {
        Ordinary,
        Shared,
    }

    impl Mode {
        fn name(self) -> &'static str {
            match self {
                Self::Ordinary => "ordinary",
                Self::Shared => "shared",
            }
        }

        fn write(self, targets: &mut [Store], items: &[Item<'_>]) -> io::Result<()> {
            match self {
                Self::Ordinary => {
                    for target in targets {
                        if let [(key, data)] = items
                            && data.len() > MAX_BATCH
                        {
                            target.put(*key, data)?;
                        } else {
                            let replies = target.put_batch(items)?;
                            if replies.len() != items.len() {
                                return Err(io::Error::other("incorrect put_batch result count"));
                            }
                            for reply in replies {
                                reply?;
                            }
                        }
                    }
                    Ok(())
                }
                Self::Shared => Store::put_replicas(targets, items),
            }
        }
    }

    fn open(path: &Path) -> io::Result<Store> {
        Store::open(path, STORE_BYTES, STORE_OBJECTS, STORE_PARTS)
    }

    fn inventory(store: &Store) -> Result<BTreeMap<Key, u64>> {
        let mut inventory = BTreeMap::new();
        let mut cursor = None;
        loop {
            let page = store.cas_page_after(cursor)?;
            if page.more && page.entries.is_empty() {
                return Err("store inventory continuation was empty".into());
            }
            for entry in page.entries {
                if cursor.is_some_and(|key| key >= entry.digest)
                    || inventory.insert(entry.digest, entry.size).is_some()
                {
                    return Err("store inventory did not advance".into());
                }
                cursor = Some(entry.digest);
                if inventory.len() > STORE_OBJECTS as usize {
                    return Err("store inventory exceeds fixture bounds".into());
                }
            }
            if !page.more {
                return Ok(inventory);
            }
        }
    }

    fn verify(paths: &[PathBuf; 3], model: &Model, fixture: &Fixture) -> Result<()> {
        for (index, path) in paths.iter().enumerate() {
            let store = open(path)?;
            if inventory(&store)? != model.objects
                || fs::metadata(path.join("payload.v1.seg"))?.len() != model.final_segment
            {
                return Err(format!("replica {index}: wrong inventory or segment length").into());
            }
            for blob in fixture.seed.iter().chain(&fixture.writes) {
                let actual = store.get(blob.key, blob.data.len() as u64)?;
                if actual.as_deref() != Some(blob.data.as_slice()) {
                    return Err(
                        format!("replica {index}: missing or incorrect object bytes").into(),
                    );
                }
            }
        }
        Ok(())
    }

    fn cpu_ns() -> Result<Option<u64>> {
        if cfg!(target_os = "linux") {
            let value = fs::read_to_string("/proc/thread-self/schedstat")?;
            Ok(Some(
                schedstat(&value).ok_or("invalid Linux schedstat sample")?,
            ))
        } else {
            Ok(None)
        }
    }

    fn schedstat(text: &str) -> Option<u64> {
        let mut fields = text.split_whitespace();
        let runtime = fields.next()?.parse().ok()?;
        fields.next()?.parse::<u64>().ok()?;
        fields.next()?.parse::<u64>().ok()?;
        fields.next().is_none().then_some(runtime)
    }

    fn trial(root: &Path, fixture: &Fixture, model: &Model, pair: usize, mode: Mode) -> Result<()> {
        let dir = root.join(format!("{}-{pair}-{}", fixture.name, mode.name()));
        fs::create_dir(&dir)?;
        let paths: [PathBuf; 3] = std::array::from_fn(|index| dir.join(format!("owner-{index}")));
        let mut stores = Vec::new();
        for path in &paths {
            fs::create_dir(path)?;
            stores.push(open(path)?);
        }
        for batch in batches(&fixture.seed) {
            Mode::Ordinary.write(&mut stores, &batch)?;
        }
        let prepared = batches(&fixture.writes);
        let cpu_before = cpu_ns()?;
        let started = Instant::now();
        for batch in &prepared {
            mode.write(&mut stores, batch)?;
        }
        let elapsed = started.elapsed();
        let cpu_after = cpu_ns()?;
        let cpu = match (cpu_before, cpu_after) {
            (Some(before), Some(after)) => {
                Some(after.checked_sub(before).ok_or("CPU counter regressed")?)
            }
            _ => None,
        };
        drop(stores);
        verify(&paths, model, fixture)?;
        fs::remove_dir_all(dir)?;

        let seconds = elapsed.as_secs_f64();
        println!(
            "{}",
            json!({
                "type":"trial", "case":fixture.name, "mode":mode.name(), "pair":pair,
                "writes":fixture.writes.len(), "batches":prepared.len(), "verifiedCopies":model.objects.len() * 3,
                "logicalBytes":model.logical, "replicaLogicalBytes":model.logical * 3,
                "newSegmentBytesPerStore":model.final_segment - model.seeded_segment,
                "wallNs":elapsed.as_nanos(), "cpuNs":cpu,
                "logicalMiBPerSecond":model.logical as f64 / MIB as f64 / seconds,
                "cpuNsPerLogicalMiB":cpu.map(|ns| ns as f64 * MIB as f64 / model.logical as f64),
            })
        );
        Ok(())
    }

    fn fingerprint(fixtures: &[Fixture; 3]) -> String {
        let mut hash = Sha256::new();
        hash.update(b"forge-replica-load-v1");
        for fixture in fixtures {
            hash.update(fixture.name.as_bytes());
            for mode in [&fixture.seed, &fixture.writes] {
                hash.update((mode.len() as u64).to_le_bytes());
                for blob in mode {
                    hash.update(blob.key);
                    hash.update((blob.data.len() as u64).to_le_bytes());
                }
            }
        }
        format!("{:x}", hash.finalize())
    }

    fn valid_worker_root(root: &Path) -> Result<()> {
        let parent = env::temp_dir().canonicalize()?;
        if root.parent() != Some(&parent)
            || !root
                .file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with("forge-replica-load-"))
            || !root.symlink_metadata()?.is_dir()
            || fs::read_dir(root)?.next().is_some()
        {
            return Err("expected the fresh private worker directory".into());
        }
        Ok(())
    }

    fn work(root: &Path, quick: bool, pairs: usize) -> Result<()> {
        valid_worker_root(root)?;
        let fixtures = fixtures(quick);
        println!(
            "{}",
            json!({
                "type":"workload", "name":"forge-replica-load-v1", "seed":SEED,
                "traceSha256":fingerprint(&fixtures), "quick":quick, "pairs":pairs,
                "maxItems":MAX_ITEMS, "maxBatchBytes":MAX_BATCH, "storeBytes":STORE_BYTES,
                "platform":env::consts::OS, "architecture":env::consts::ARCH,
                "logicalCpus":std::thread::available_parallelism().ok().map(usize::from),
                "cpuSource":cfg!(target_os = "linux").then_some("Linux /proc/thread-self/schedstat"),
            })
        );
        for fixture in &fixtures {
            let expected = model(fixture)?;
            for pair in 1..=pairs {
                let modes = if pair % 2 == 1 {
                    [Mode::Ordinary, Mode::Shared]
                } else {
                    [Mode::Shared, Mode::Ordinary]
                };
                for mode in modes {
                    trial(root, fixture, &expected, pair, mode)?;
                }
            }
        }
        Ok(())
    }

    fn pairs(value: &str) -> Result<usize> {
        let pairs = value.parse()?;
        if !(1..=8).contains(&pairs) {
            return Err("expected one to eight pairs".into());
        }
        Ok(pairs)
    }

    #[tokio::main(flavor = "current_thread")]
    pub async fn launch() -> Result<()> {
        let args: Vec<_> = env::args_os().skip(1).collect();
        if let [command, root, profile, count] = args.as_slice()
            && command == "--worker"
        {
            let quick = match profile.to_str() {
                Some("quick") => true,
                Some("full") => false,
                _ => return Err("invalid worker profile".into()),
            };
            return work(
                Path::new(root),
                quick,
                pairs(count.to_str().ok_or("invalid pair count")?)?,
            );
        }
        let mut quick = false;
        let mut repeats = None;
        for option in &args {
            match option.to_str() {
                Some("--help") => {
                    println!("replica-load [--quick] [--pairs=1..8]");
                    return Ok(());
                }
                Some("--quick") => quick = true,
                Some(arg) if arg.starts_with("--pairs=") => repeats = Some(pairs(&arg[8..])?),
                _ => return Err("usage: replica-load [--quick] [--pairs=1..8]".into()),
            }
        }
        let repeats = repeats.unwrap_or(if quick { 1 } else { 5 });
        let mut interrupt = signal(SignalKind::interrupt())?;
        let mut terminate = signal(SignalKind::terminate())?;
        let mut scratch = Scratch::new()?;
        let child = Command::new(env::current_exe()?)
            .arg("--worker")
            .arg(&scratch.path)
            .arg(if quick { "quick" } else { "full" })
            .arg(repeats.to_string())
            .stdin(Stdio::null())
            .spawn()?;
        scratch.safe_to_remove = false;
        let mut worker = Worker {
            child,
            scratch: &mut scratch,
        };
        let status = tokio::select! {
            biased;
            _ = interrupt.recv() => return Err("replica-load interrupted".into()),
            _ = terminate.recv() => return Err("replica-load terminated".into()),
            result = timeout(RUN_LIMIT, worker.wait()) => result.map_err(|_| "replica-load worker deadline exceeded")??,
        };
        if status.success() {
            Ok(())
        } else {
            Err(format!("replica-load worker exited with {status}").into())
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;

        #[test]
        fn batches_fit_and_profile_exercises_both_write_paths() {
            for quick in [true, false] {
                for fixture in fixtures(quick) {
                    let expected = model(&fixture).unwrap();
                    assert!(expected.final_segment <= STORE_BYTES);
                    let batches = batches(&fixture.writes);
                    for batch in &batches {
                        let bytes = batch.iter().map(|item| item.1.len()).sum::<usize>();
                        assert!(
                            (batch.len() == 1 && bytes <= OBJECT_LIMIT)
                                || (batch.len() <= MAX_ITEMS && bytes <= MAX_BATCH)
                        );
                    }
                    if fixture.name == "large-cdc" {
                        assert!(
                            batches
                                .iter()
                                .any(|batch| batch.len() == 1 && batch[0].1.len() > MAX_BATCH)
                        );
                        assert!(
                            fixture
                                .writes
                                .iter()
                                .all(|blob| forge_storage::split(&blob.data).count() > 1)
                        );
                    } else if fixture.name == "unique-small" {
                        assert!(batches.iter().all(|batch| batch.len() == MAX_ITEMS));
                    } else {
                        assert!(!fixture.seed.is_empty());
                        assert!(
                            expected.final_segment - expected.seeded_segment < expected.logical / 2
                        );
                    }
                }
            }
        }

        #[test]
        fn cpu_sample_requires_the_full_kernel_record() {
            assert_eq!(schedstat("1620000 30 5\n"), Some(1620000));
            assert_eq!(schedstat("1620000 30"), None);
            assert_eq!(schedstat("1620000 bad 5"), None);
        }
    }
}
