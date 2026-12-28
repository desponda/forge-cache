mod action_pressure;
#[cfg(test)]
mod action_pressure_tests;
#[cfg(target_os = "linux")]
mod index_open;
mod replicas;
use forge_storage::{
    segment::{Location, Segment},
    split,
};
use gap_reuse::GapWrite;
use redb::{Database, Durability, ReadableTable, ReadableTableMetadata, TableDefinition};
use replicas::Input;
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::fs::File;
use std::io::{self, Error, ErrorKind};
use std::path::Path;
use std::sync::{Arc, Mutex, atomic::AtomicBool};

type Key = [u8; 32];

// The unit test binary launches children while other tests immediately
// reopen stores. A fork can retain an unrelated lock until exec closes
// the inherited descriptor. Hold this only through Command::spawn.
#[cfg(test)]
static SPAWN_FENCE: Mutex<()> = Mutex::new(());

/// Outcome of a bounded admission attempt. Tail and Gap name the removed
/// object and the refill path. A disposable slot replacement can append at
/// the existing tail without releasing any payload blocks.
#[derive(Debug, PartialEq, Eq)]
pub enum Placement {
    Stored,
    Tail(Key),
    Gap(Key),
    Full,
}

pub const OBJECT_LIMIT: usize = 16 << 20;
pub const LARGE_OBJECT_LIMIT: usize = 128 << 20;
pub const STORE_SEGMENT_FILE: &str = "payload.v1.seg";
pub const STANDARD_INDEX_FILE: &str = "index.v1.redb";
pub const LARGE_INDEX_FILE: &str = "index.large.v1.redb";
pub const DISPOSABLE_INDEX_FILE: &str = "index.disposable.v1.redb";

/// A buffered upload that owns its bytes and optionally records their validation.
pub struct BatchInput {
    key: Key,
    data: Vec<u8>,
    valid: Option<bool>,
}

impl BatchInput {
    pub fn new(key: Key, data: Vec<u8>) -> Self {
        Self {
            key,
            data,
            valid: None,
        }
    }

    /// Prepare the verdict outside the store lock. Admit invalid items in
    /// their original positions so storage-wide failures retain precedence.
    pub fn prevalidate(&mut self) {
        if self.valid.is_none() {
            self.valid = Some(self.as_pair().valid());
        }
    }

    pub fn as_pair(&self) -> (Key, &[u8]) {
        (self.key, &self.data)
    }
}

// Logical length followed by ordered 32-byte chunk keys, including repeats.
const OBJECTS: TableDefinition<&Key, (u32, &[u8])> = TableDefinition::new("objects");
const CHUNKS: TableDefinition<&Key, (u64, u32)> = TableDefinition::new("chunks");
pub const ACTION_LIMIT: usize = 1 << 20;
const ACTIONS: TableDefinition<(&Key, u64), (&Key, &[u8])> = TableDefinition::new("actions");
// Key 0: CAS part count and committed payload end. Key 1: action count and live bytes.
const USAGE: TableDefinition<u8, (u64, u64)> = TableDefinition::new("usage");

fn full() -> Error {
    Error::new(ErrorKind::StorageFull, "CAS capacity exceeded")
}

fn corrupt() -> Error {
    Error::new(ErrorKind::InvalidData, "inconsistent CAS index or payload")
}

fn digest(data: &[u8]) -> Key {
    Sha256::digest(data).into()
}

fn action_digest(key: Key, size: u64, data: &[u8]) -> Key {
    Sha256::new()
        .chain_update(b"forge-action-v1\0")
        .chain_update(key)
        .chain_update(size.to_be_bytes())
        .chain_update(data)
        .finalize()
        .into()
}

fn action_usage(usage: &impl ReadableTable<u8, (u64, u64)>) -> io::Result<(u64, u64)> {
    Ok(usage
        .get(1)
        .map_err(Error::other)?
        .map_or((0, 0), |v| v.value()))
}

#[cfg(test)]
#[path = "store/tests/buffered_gap.rs"]
mod buffered_gap;
#[cfg(test)]
#[path = "store/tests/buffered_gap_fences.rs"]
mod buffered_gap_fences;
mod chunk_mapping;
mod chunk_window;
mod debt;
#[cfg(test)]
#[path = "store/tests/debt_fault.rs"]
mod debt_fault;
#[cfg(test)]
#[path = "store/tests/failed_sync.rs"]
mod failed_sync;
mod gap_reuse;
#[cfg(test)]
#[path = "store/tests/large_open.rs"]
mod large_open;
mod large_put;
pub use large_put::cycle::{CycleRead, LargeCycle};
mod large_read;
mod large_recovery;
mod large_retire;
pub use large_retire::LargeRetirement;
#[cfg(test)]
#[path = "store/tests/large_retirement.rs"]
mod large_retirement;
#[cfg(test)]
#[path = "store/tests/large_snapshot.rs"]
mod large_snapshot;
mod member;
mod placement;
mod presence;
#[cfg(test)]
mod range_tests;
mod register_mapping;
#[cfg(test)]
#[path = "store/tests/repair_presence.rs"]
mod repair_presence;
mod retention;
mod retention_metrics;
#[cfg(test)]
#[path = "store/tests/retirement_cuts.rs"]
mod retirement_cuts;
#[cfg(test)]
#[path = "store/tests/retirement_model.rs"]
mod retirement_model;
mod snapshot;
#[cfg(test)]
#[path = "store/tests/sparse_bounds.rs"]
mod sparse_bounds;
#[cfg(test)]
#[path = "store/tests/sparse_faults.rs"]
mod sparse_faults;
#[cfg(test)]
#[path = "store/tests/sparse_stream.rs"]
mod sparse_stream;
#[cfg(test)]
#[path = "store/tests/tree_marker.rs"]
mod tree_marker;
pub use debt::{RepairCount, RepairFreeze, RepairReader, RepairSnapshot};
pub use large_put::LargeRepeat;
pub use large_read::{LARGE_READ_BUFFER_LIMIT, LargeRead};
pub use placement::replacement::{
    ReplacementIntent, ReplacementPhase, ReplacementPlan, ReplacementRecord, ReplacementRecovery,
    ReplacementState,
};
pub use presence::PresenceIndex;
mod space;
pub use retention::{RetainingStore, RetentionPolicy, RetentionResult};
pub use retention_metrics::{RetentionCounters, RetentionMonitor};

mod dependencies;
mod disposable;
#[cfg(test)]
mod disposable_mixed;
use dependencies::{Decode, Dependencies};

#[derive(Clone, Copy, PartialEq, Eq)]
enum StoreFormat {
    Standard,
    Large,
    Mapping,
    Cycle,
    Disposable,
}

impl StoreFormat {
    fn index_name(self) -> &'static str {
        match self {
            Self::Standard => STANDARD_INDEX_FILE,
            Self::Large => LARGE_INDEX_FILE,
            Self::Mapping => "index.mapping.v1.redb",
            Self::Cycle => large_put::cycle::INDEX,
            Self::Disposable => DISPOSABLE_INDEX_FILE,
        }
    }
}

enum OpenMode {
    Cycle {
        expected: Option<Key>,
    },
    CreateOrOpen,
    Existing,
    Retiring {
        expected: Key,
    },
    #[cfg(target_os = "linux")]
    Pinned {
        files: [File; 2],
        expected_large_member: Option<Key>,
    },
}

// End offsets order the segment, but an offset alone cannot identify
// which physical extent a manifest reference is permitted to release.
struct Extent {
    digest: Key,
    len: u32,
    count: u32,
}

impl Extent {
    fn check(&self, digest: Key, len: u32) -> io::Result<()> {
        if self.digest != digest || self.len != len {
            return Err(corrupt());
        }
        Ok(())
    }
}

type Extents = std::collections::BTreeMap<u64, Extent>;

struct Owners {
    // Scheduling hint only. Admission still checks the transactional row.
    action_bytes: u64,
    gap: Option<(u64, u64)>,
    parts: u64,
    refs: Extents,
    actions: Option<Dependencies>,
}

/// Current indexed references only. No reclamation estimate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Ownership {
    pub parts: u64,
    pub exclusive_chunks: u64,
    pub exclusive_bytes: u64,
    pub dependent_actions: Option<u64>,
}

/// A single committed revision of a dedicated large owner. The file
/// description pins the owner lease. No caller can publish through it.
pub struct LargeSnapshot {
    tx: redb::ReadTransaction,
    reader: forge_storage::segment::SegmentReader,
    end: u64,
}

pub struct Store {
    format: StoreFormat,
    repair_policy: debt::Policy,
    repair_frozen: Option<Arc<AtomicBool>>,
    db: Arc<Database>,
    uncertain: bool,
    on_commit_failure: Option<Box<dyn FnOnce() + Send + Sync>>,
    payload: Segment,
    verified: Box<[Mutex<Option<Key>>]>,
    max_bytes: u64,
    max_objects: u64,
    max_parts: u64,
    min_free_bytes: u64,
    inventory_files: inventory::InventoryFiles,
    indexed_bytes: Option<u64>,
    // Some, including an empty range, means the sparse format is durable.
    large_gap: Option<std::ops::Range<u64>>,
    owners: Option<Box<Owners>>,
    action_window: Option<Box<action_pressure::Window>>,
    gap_reuse: bool,
    #[cfg(test)]
    input_work: replicas::InputWork,
}

impl Store {
    // After a failed flush redb may still serve cached pages from the old
    // revision, even when reopening would recover the new one.
    fn index(&self) -> io::Result<&Database> {
        if self.uncertain {
            return Err(Error::other("uncertain index commit, reopen the store"));
        }
        Ok(&self.db)
    }

    /// Register a nonblocking restart signal for a failed index publication.
    /// The callback runs under exclusive ownership, even if the caller disconnected.
    pub fn on_commit_failure(&mut self, signal: impl FnOnce() + Send + Sync + 'static) {
        self.on_commit_failure = Some(Box::new(signal));
    }

    fn fence_index(&mut self) {
        self.uncertain = true;
        if let Some(signal) = self.on_commit_failure.take() {
            signal();
        }
    }

    fn commit(&mut self, tx: redb::WriteTransaction) -> io::Result<()> {
        self.uncertain = true;
        if let Err(error) = tx.commit() {
            self.fence_index();
            return Err(Error::other(error));
        }
        self.uncertain = false;
        Ok(())
    }

    fn index_mutation<T>(
        &mut self,
        operation: impl FnOnce(&mut Self) -> io::Result<T>,
    ) -> io::Result<T> {
        if self.gap_reuse || self.large_gap.is_some() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "gap reuse allows only CAS admission",
            ));
        }
        self.run_index_mutation(operation)
    }

    fn run_index_mutation<T>(
        &mut self,
        operation: impl FnOnce(&mut Self) -> io::Result<T>,
    ) -> io::Result<T> {
        let result = operation(self);
        // redb quarantines its backing file on I/O error, including a
        // dirty-page write before commit. Ordinary Store errors must not
        // be mistaken for redb failures just because both use io::Error.
        if result.as_ref().is_err_and(index_io_error) {
            self.fence_index();
        }
        result
    }

    pub fn open(dir: &Path, max_bytes: u64, max_objects: u64, max_parts: u64) -> io::Result<Self> {
        Self::open_mode(
            dir,
            max_bytes,
            max_objects,
            max_parts,
            OpenMode::CreateOrOpen,
            StoreFormat::Standard,
            debt::Policy::Standard,
        )
    }

    /// Recover existing regular store files without initializing either file.
    pub fn open_existing(
        dir: &Path,
        max_bytes: u64,
        max_objects: u64,
        max_parts: u64,
    ) -> io::Result<Self> {
        Self::open_mode(
            dir,
            max_bytes,
            max_objects,
            max_parts,
            OpenMode::Existing,
            StoreFormat::Standard,
            debt::Policy::Standard,
        )
    }

    /// Strict standard-owner recovery using live pins for the segment
    /// and index, in that order. Neither file may be initialized.
    #[cfg(target_os = "linux")]
    pub fn open_pinned(
        dir: &Path,
        max_bytes: u64,
        max_objects: u64,
        max_parts: u64,
        files: [File; 2],
    ) -> io::Result<Self> {
        Self::open_mode(
            dir,
            max_bytes,
            max_objects,
            max_parts,
            OpenMode::Pinned {
                files,
                expected_large_member: None,
            },
            StoreFormat::Standard,
            debt::Policy::Standard,
        )
    }

    /// Strict large-owner recovery using live segment and index pins. Check
    /// the enrolled member before authenticating or truncating a payload tail.
    #[cfg(target_os = "linux")]
    pub fn open_large_pinned(
        dir: &Path,
        max_bytes: u64,
        max_objects: u64,
        max_parts: u64,
        files: [File; 2],
        expected_member: Key,
    ) -> io::Result<Self> {
        Self::open_mode(
            dir,
            max_bytes,
            max_objects,
            max_parts,
            OpenMode::Pinned {
                files,
                expected_large_member: Some(expected_member),
            },
            StoreFormat::Large,
            debt::Policy::Standard,
        )
    }

    /// Open a dedicated append-only volume with the large-object index.
    pub fn open_large(
        dir: &Path,
        max_bytes: u64,
        max_objects: u64,
        max_parts: u64,
        require_existing: bool,
    ) -> io::Result<Self> {
        Self::open_mode(
            dir,
            max_bytes,
            max_objects,
            max_parts,
            if require_existing {
                OpenMode::Existing
            } else {
                OpenMode::CreateOrOpen
            },
            StoreFormat::Large,
            debt::Policy::Standard,
        )
    }

    /// Open the standard-format action store for a validated local two-ack
    /// large-object authority. Only its repair rows use the large size limit.
    pub fn open_large_authority(
        dir: &Path,
        max_bytes: u64,
        max_objects: u64,
        max_parts: u64,
        require_existing: bool,
    ) -> io::Result<Self> {
        Self::open_mode(
            dir,
            max_bytes,
            max_objects,
            max_parts,
            if require_existing {
                OpenMode::Existing
            } else {
                OpenMode::CreateOrOpen
            },
            StoreFormat::Standard,
            debt::Policy::LargeAuthority,
        )
    }

    /// Mapping aliases may belong to different shards. Never enroll this
    /// volume or reinterpret an enrolled owner as a mapping service.
    pub fn open_mapping(
        dir: &Path,
        max_bytes: u64,
        max_objects: u64,
        max_parts: u64,
        require_existing: bool,
    ) -> io::Result<Self> {
        Self::open_mode(
            dir,
            max_bytes,
            max_objects,
            max_parts,
            if require_existing {
                OpenMode::Existing
            } else {
                OpenMode::CreateOrOpen
            },
            StoreFormat::Mapping,
            debt::Policy::Standard,
        )
    }

    pub fn object_limit(&self) -> usize {
        match self.format {
            StoreFormat::Large | StoreFormat::Cycle => LARGE_OBJECT_LIMIT,
            StoreFormat::Standard | StoreFormat::Mapping | StoreFormat::Disposable => OBJECT_LIMIT,
        }
    }

    /// Capture the index and its corresponding segment high-water mark
    /// together, before starting a potentially long upload admission.
    pub fn large_snapshot(&self) -> io::Result<LargeSnapshot> {
        self.require_large_append_only()?;
        let tx = self.index()?.begin_read().map_err(Error::other)?;
        let end = {
            let usage = tx.open_table(USAGE).map_err(Error::other)?;
            let (_, end) = usage
                .get(0)
                .map_err(Error::other)?
                .ok_or_else(corrupt)?
                .value();
            end
        };
        let reader = self.payload.committed_reader(end)?;
        Ok(LargeSnapshot { tx, reader, end })
    }

    fn require_large_append_only(&self) -> io::Result<()> {
        if self.format != StoreFormat::Large || self.owners.is_some() {
            return Err(Error::new(
                ErrorKind::Unsupported,
                "expected a large-object append-only store",
            ));
        }
        Ok(())
    }

    fn open_mode(
        dir: &Path,
        max_bytes: u64,
        max_objects: u64,
        max_parts: u64,
        mode: OpenMode,
        format: StoreFormat,
        repair_policy: debt::Policy,
    ) -> io::Result<Self> {
        for name in [
            "index.db",
            "payload.seg",
            "forge.db",
            "forge.db-wal",
            "forge.db-shm",
            "forge.db-journal",
        ] {
            match dir.join(name).symlink_metadata() {
                Err(e) if e.kind() == ErrorKind::NotFound => {}
                Err(e) => return Err(e),
                Ok(_) => {
                    return Err(Error::new(
                        ErrorKind::InvalidInput,
                        "use a separate directory for the native store",
                    ));
                }
            }
        }
        let seg = dir.join(STORE_SEGMENT_FILE);
        let index = dir.join(format.index_name());
        for other in [
            StoreFormat::Standard,
            StoreFormat::Large,
            StoreFormat::Mapping,
            StoreFormat::Cycle,
            StoreFormat::Disposable,
        ] {
            if other != format && store_file(&dir.join(other.index_name()))?.is_some() {
                return Err(Error::new(
                    ErrorKind::InvalidInput,
                    "store uses a different index format",
                ));
            }
        }
        let segment_metadata = store_file(&seg)?;
        let index_metadata = store_file(&index)?;
        let create = match (&segment_metadata, &index_metadata) {
            (None, None)
                if matches!(
                    mode,
                    OpenMode::CreateOrOpen | OpenMode::Cycle { expected: None }
                ) =>
            {
                true
            }
            (Some(_), Some(_)) if matches!(mode, OpenMode::Cycle { expected: None }) => {
                return Err(ErrorKind::AlreadyExists.into());
            }
            (None, None) => {
                return Err(Error::new(
                    ErrorKind::NotFound,
                    "expected an existing native store",
                ));
            }
            (Some(_), Some(_)) => false,
            _ => return Err(corrupt()),
        };
        let mut builder = Database::builder();
        builder.set_cache_size(16 << 20);
        let mut large_gap = None;
        let mut index_observer = inventory::Observer::Legacy;
        let (payload, db) = match create {
            true => {
                // All formats claim and sync the same segment before creating
                // an index. A competing initializer or a partial pair fails closed.
                let payload = Segment::create(&seg, max_bytes)?;
                let index_file = File::create_new(&index)?;
                index_observer = inventory::Observer::bind(&index, index_file.metadata());
                let db = builder.create_file(index_file).map_err(Error::other)?;
                let mut tx = db.begin_write().map_err(Error::other)?;
                tx.set_durability(Durability::Immediate);
                match format {
                    StoreFormat::Cycle => {
                        member::initialize_cycle(&tx, [max_bytes, max_objects, max_parts])?
                    }
                    StoreFormat::Mapping => member::initialize_mapping(&tx)?,
                    StoreFormat::Disposable => member::initialize_disposable(&tx)?,
                    _ => {}
                }
                tx.open_table(OBJECTS).map_err(Error::other)?;
                tx.open_table(CHUNKS).map_err(Error::other)?;
                tx.open_table(USAGE)
                    .map_err(Error::other)?
                    .insert(0, (0, 0))
                    .map_err(Error::other)?;
                tx.commit().map_err(Error::other)?;
                File::open(dir)?.sync_all()?;
                (payload, db)
            }
            false => {
                if segment_metadata.is_some_and(|metadata| metadata.len() > max_bytes) {
                    return Err(full());
                }
                // A fork started before the last close must finish exec first.
                // Later forks cannot inherit the closed file. Release before
                // opening so competing stores still exercise the actual lock.
                #[cfg(test)]
                drop(SPAWN_FENCE.lock().unwrap());
                let (mut payload, db) = match &mode {
                    #[cfg(target_os = "linux")]
                    OpenMode::Pinned {
                        files: [segment, database],
                        ..
                    } => {
                        use std::os::{fd::AsRawFd, unix::fs::MetadataExt};
                        let payload = Segment::open_pinned(&seg, max_bytes, segment)?;
                        let named = index.symlink_metadata()?;
                        let pin = database.metadata()?;
                        if !pin.is_file() || (named.dev(), named.ino()) != (pin.dev(), pin.ino()) {
                            return Err(Error::other("index file identity changed"));
                        }
                        // redb's strict opener takes a path. Reopen the pinned
                        // descriptor so another rename cannot select a copy.
                        let path = format!("/proc/self/fd/{}", database.as_raw_fd());
                        let db = builder.open(path).map_err(Error::other)?;
                        index_observer = inventory::Observer::bind(&index, Ok(pin));
                        (payload, db)
                    }
                    #[cfg(target_os = "linux")]
                    OpenMode::Existing if format == StoreFormat::Standard => {
                        let expected = index_metadata.as_ref().ok_or_else(corrupt)?;
                        let pin = index_open::IndexPin::prepare(&index, expected)?;
                        let payload = Segment::open(&seg, max_bytes)?;
                        let (db, observation) = index_open::IndexPin::open(&builder, &index, pin)
                            .map_err(Error::other)?;
                        index_observer = inventory::Observer::Bound(observation.map(Arc::new));
                        (payload, db)
                    }
                    _ => (
                        Segment::open(&seg, max_bytes)?,
                        builder.open(&index).map_err(Error::other)?,
                    ),
                };
                let tx = db.begin_read().map_err(Error::other)?;
                let member = if let OpenMode::Cycle {
                    expected: Some(pin),
                } = &mode
                {
                    if member::cycle(&tx, [max_bytes, max_objects, max_parts])? != *pin {
                        return Err(corrupt());
                    }
                    Some(*pin)
                } else {
                    member::read_for(&tx, format)?
                };
                if format == StoreFormat::Disposable {
                    disposable::check_index(&tx)?;
                }
                if let OpenMode::Retiring { expected } = &mode
                    && member != Some(*expected)
                {
                    return Err(Error::new(
                        ErrorKind::InvalidData,
                        "large owner identity changed before retirement",
                    ));
                }
                #[cfg(target_os = "linux")]
                if let OpenMode::Pinned {
                    expected_large_member: Some(expected),
                    ..
                } = &mode
                    && member != Some(*expected)
                {
                    return Err(Error::new(
                        ErrorKind::InvalidData,
                        "pinned large owner identity changed on restart",
                    ));
                }
                if repair_policy == debt::Policy::LargeAuthority && member.is_some() {
                    return Err(Error::new(
                        ErrorKind::InvalidInput,
                        "large repair authority cannot use an owner volume",
                    ));
                }
                let replacement = placement::replacement::state(&tx)?;
                if (format != StoreFormat::Standard || repair_policy != debt::Policy::Standard)
                    && (replacement.active.is_some() || replacement.last.is_some())
                {
                    return Err(corrupt());
                }
                debt::audit(&tx, repair_policy)?;
                let usage = tx.open_table(USAGE).map_err(Error::other)?;
                let (actions, action_bytes) = action_usage(&usage)?;
                let count = match tx.open_table(ACTIONS) {
                    Ok(table) => table.len().map_err(Error::other)?,
                    Err(redb::TableError::TableDoesNotExist(_)) => 0,
                    Err(e) => return Err(Error::other(e)),
                };
                if count != actions {
                    return Err(corrupt());
                }
                let (parts, end) = usage
                    .get(0)
                    .map_err(Error::other)?
                    .ok_or_else(corrupt)?
                    .value();
                let objects = tx
                    .open_table(OBJECTS)
                    .map_err(Error::other)?
                    .len()
                    .map_err(Error::other)?;
                let chunks = tx
                    .open_table(CHUNKS)
                    .map_err(Error::other)?
                    .len()
                    .map_err(Error::other)?;
                if objects.checked_add(actions).is_none_or(|n| n > max_objects)
                    || parts.checked_add(actions).is_none_or(|n| n > max_parts)
                    || action_bytes > max_bytes - payload.len()
                {
                    return Err(full());
                }
                if end > payload.len() || chunks > parts || objects > parts {
                    return Err(corrupt());
                }
                if format == StoreFormat::Large && !matches!(mode, OpenMode::Retiring { .. }) {
                    if member::sparse_large(&tx)?.is_some() {
                        large_gap = Some(large_retire::reopen(&mut payload, &tx, parts, end)?);
                    } else if payload.len() > end {
                        large_recovery::recover(&mut payload, &tx, parts, end)?;
                    }
                }
                (payload, db)
            }
        };
        let segment_observer = inventory::Observer::bind(&seg, payload.file_metadata());
        Ok(Self {
            format,
            repair_policy,
            repair_frozen: (repair_policy == debt::Policy::LargeAuthority)
                .then(|| Arc::new(AtomicBool::new(false))),
            db: Arc::new(db),
            uncertain: false,
            on_commit_failure: None,
            payload,
            max_bytes,
            max_objects,
            max_parts: if large_gap.is_some() {
                max_parts.min(large_retire::MAX_PARTS)
            } else {
                max_parts
            },
            large_gap,
            min_free_bytes: 0,
            inventory_files: inventory::InventoryFiles {
                segment: seg,
                index,
                segment_observer,
                index_observer,
            },
            indexed_bytes: None,
            owners: None,
            action_window: None,
            gap_reuse: false,
            #[cfg(test)]
            input_work: replicas::InputWork::default(),
            verified: (0..4096).map(|_| Mutex::new(None)).collect(),
        })
    }

    pub fn put(&mut self, key: Key, data: &[u8]) -> io::Result<()> {
        self.admit(&[(key, data)], self.admission_gap())?.remove(0)
    }

    /// Admit one immutable upload, reusing any prepared input verdict.
    /// The store still applies its current limits and verifies stored bytes.
    pub fn put_input(&mut self, input: &BatchInput) -> io::Result<()> {
        self.admit(&[input], self.admission_gap())?.remove(0)
    }

    fn require_clean_large_tail(&self, committed_end: u64) -> io::Result<()> {
        if self.format == StoreFormat::Large && self.payload.len() != committed_end {
            if self.payload.len() < committed_end {
                return Err(corrupt());
            }
            return Err(Error::other(
                "unpublished large store tail, reopen the store",
            ));
        }
        Ok(())
    }

    /// Item errors reject that item only. Storage errors fail the whole batch.
    pub fn put_batch(&mut self, items: &[(Key, &[u8])]) -> io::Result<Vec<io::Result<()>>> {
        self.admit_batch(items)
    }

    /// Admit queued items using their immutable inputs and any recorded verdicts.
    pub fn put_batch_inputs(&mut self, items: &[&BatchInput]) -> io::Result<Vec<io::Result<()>>> {
        self.admit_batch(items)
    }

    fn admit_batch(&mut self, items: &[impl Input]) -> io::Result<Vec<io::Result<()>>> {
        if items.len() > 4096
            || items
                .iter()
                .try_fold(3usize << 20, |left, item| {
                    left.checked_sub(item.object().1.len())
                })
                .is_none()
        {
            return Err(Error::new(ErrorKind::InvalidInput, "batch exceeds limit"));
        }
        self.admit(items, self.admission_gap())
    }

    /// Like put, but if appending would exceed capacity, place up to 64
    /// missing chunks (4 MiB total) together in the largest audited gap.
    /// Requires the same block isolation and private storage as compaction.
    /// The retaining owner uses this to finish an already admitted turn after
    /// committing a victim removal. Explicit offline reuse is maintenance.
    pub fn put_reusing_gap(&mut self, key: Key, data: &[u8]) -> io::Result<()> {
        self.require_maintenance()?;
        if self.gap_reuse {
            return Err(ErrorKind::Unsupported.into());
        }
        self.refill_gap((key, data))
    }

    fn refill_gap(&mut self, input: impl Input) -> io::Result<()> {
        let gap = self.owners.as_ref().and_then(|owners| owners.gap);
        self.admit_storage(&[input], gap)?.remove(0)
    }

    fn verify_reused(&self, hash: Key, part: &[u8], (offset, len): (u64, u32)) -> io::Result<()> {
        if let Some(owners) = &self.owners {
            let end = offset.checked_add(u64::from(len)).ok_or_else(corrupt)?;
            owners
                .refs
                .get(&end)
                .ok_or_else(corrupt)?
                .check(hash, len)?;
        }
        if self.payload.read(&Location {
            offset,
            len,
            digest: hash,
        })? != part
        {
            return Err(corrupt());
        }
        Ok(())
    }

    fn admit(
        &mut self,
        items: &[impl Input],
        gap: Option<(u64, u64)>,
    ) -> io::Result<Vec<io::Result<()>>> {
        // Return an outer error. Retention retries only per-item logical
        // capacity refusals, so a low-space refusal cannot select a victim.
        self.check_space(|| {
            (
                items.iter().map(|item| item.object().1.len() as u64).sum(),
                0,
            )
        })?;
        self.admit_storage(items, gap)
    }

    fn admit_storage(
        &mut self,
        items: &[impl Input],
        gap: Option<(u64, u64)>,
    ) -> io::Result<Vec<io::Result<()>>> {
        // CAS admission updates the tracked extent map in the same commit turn.
        self.run_index_mutation(|store| store.stage_and_admit(items, gap))
    }

    fn stage_and_admit(
        &mut self,
        items: &[impl Input],
        gap: Option<(u64, u64)>,
    ) -> io::Result<Vec<io::Result<()>>> {
        self.payload.ensure_writable()?;
        let start_end = self.payload.len();
        let mut gap_write = GapWrite::for_store(self);
        let mut added = Vec::new();
        let mut results = Vec::with_capacity(items.len());
        let mut tx = self.index()?.begin_write().map_err(Error::other)?;
        tx.set_durability(Durability::Immediate);
        {
            let mut objects = tx.open_table(OBJECTS).map_err(Error::other)?;
            let mut usage = tx.open_table(USAGE).map_err(Error::other)?;
            let mut chunks = tx.open_table(CHUNKS).map_err(Error::other)?;
            let (actions, action_bytes) = action_usage(&usage)?;
            let mut slots = self
                .max_objects
                .saturating_sub(actions)
                .saturating_sub(objects.len().map_err(Error::other)?);
            let (mut parts, committed_end) = usage
                .get(0)
                .map_err(Error::other)?
                .ok_or_else(corrupt)?
                .value();
            self.require_clean_large_tail(committed_end)?;
            if self.gap_reuse && (self.owners.is_none() || (actions, action_bytes) != (0, 0)) {
                return Err(corrupt());
            }
            if let Some(owners) = &self.owners
                && (owners.parts != parts
                    || chunks.len().map_err(Error::other)? != owners.refs.len() as u64)
            {
                return Err(corrupt());
            }
            let mut end = start_end;
            let limit = self.max_bytes.saturating_sub(action_bytes);
            let mut gap = gap.filter(|&(_, hi)| {
                (self.gap_reuse || self.large_gap.is_some() || items.len() == 1)
                    && hi <= committed_end
                    && committed_end == start_end
            });
            let mut admitted = HashSet::new();
            let mut verified = HashSet::new();
            let mut checked_existing = None::<HashSet<(Key, u64)>>;
            let mut missing = Vec::new();
            let mut seen = HashSet::new();
            let mut manifest = Vec::new();
            'items: for (index, item) in items.iter().enumerate() {
                let (key, data) = item.object();
                #[cfg(test)]
                let valid = item.valid_measured(&self.input_work);
                #[cfg(not(test))]
                let valid = item.valid();
                if !valid {
                    results.push(Err(Error::new(
                        ErrorKind::InvalidInput,
                        "invalid object length or digest",
                    )));
                    continue;
                }
                let object = (key, data.len() as u64);
                if data.is_empty()
                    || admitted.contains(&key)
                    || checked_existing
                        .as_ref()
                        .is_some_and(|checked| checked.contains(&object))
                {
                    results.push(Ok(()));
                    continue;
                }
                if objects.get(&key).map_err(Error::other)?.is_some() {
                    #[cfg(test)]
                    self.record_existing_read();
                    self.get(object.0, object.1)?.ok_or_else(corrupt)?;
                    // This transaction has exclusive Store access and only
                    // appends payload after the loop. Record a proof after a
                    // successful read, and only if more inputs can reuse it.
                    if index + 1 < items.len() {
                        checked_existing
                            .get_or_insert_with(HashSet::new)
                            .insert(object);
                    }
                    results.push(Ok(()));
                    continue;
                }
                if slots == 0 {
                    results.push(Err(full()));
                    continue;
                }
                // Stage this item's charges until its complete manifest fits.
                let start = missing.len();
                let mut next_parts = parts;
                let mut unique_bytes = 0u64;
                seen.clear();
                manifest.clear();
                #[cfg(test)]
                let input_chunks = item.chunks_measured(&self.input_work);
                #[cfg(not(test))]
                let input_chunks = item.chunks();
                for (hash, part) in input_chunks {
                    if next_parts >= self.max_parts.saturating_sub(actions) {
                        missing.truncate(start);
                        results.push(Err(full()));
                        continue 'items;
                    }
                    next_parts += 1;
                    manifest.push(hash);
                    if verified.contains(&hash) || !seen.insert(hash) {
                        continue;
                    }
                    if let Some(chunk) = chunks.get(&hash).map_err(Error::other)? {
                        self.verify_reused(hash, part, chunk.value())?;
                    } else {
                        unique_bytes += part.len() as u64;
                        if gap.is_none() && unique_bytes > limit.saturating_sub(end) {
                            missing.truncate(start);
                            results.push(Err(full()));
                            continue 'items;
                        }
                        missing.push((hash, part));
                    }
                }
                // Ordinary placements use one location for the entire
                // missing set. Only a dedicated single-object refill may
                // place a whole chunk prefix in a gap and append the rest.
                if unique_bytes <= limit.saturating_sub(end) {
                    end += unique_bytes;
                } else {
                    let mut eligible_gap = gap
                        .filter(|_| !self.gap_reuse || data.len() as u64 <= gap_reuse::MAX_BYTES);
                    if self.gap_reuse
                        && gap_write.is_empty()
                        && gap_write.fits(eligible_gap, missing.len() - start, unique_bytes)
                    {
                        match self.payload.validate_for_maintenance() {
                            Ok(()) => {}
                            Err(error) if error.kind() == ErrorKind::WouldBlock => {
                                gap = None;
                                eligible_gap = None;
                            }
                            Err(error) => return Err(error),
                        }
                    }
                    if self.format == StoreFormat::Disposable
                        && items.len() == 1
                        && let Some(suffix) = gap_write.stage_split(
                            eligible_gap,
                            limit.saturating_sub(end),
                            &mut missing,
                            unique_bytes,
                        )
                    {
                        end += suffix;
                    } else if !gap_write.stage(eligible_gap, &mut missing, start, unique_bytes) {
                        missing.truncate(start);
                        results.push(Err(full()));
                        continue;
                    }
                }
                objects
                    .insert(&key, (data.len() as u32, manifest.as_flattened()))
                    .map_err(Error::other)?;
                admitted.insert(key);
                verified.extend(seen.drain());
                slots -= 1;
                parts = next_parts;
                results.push(Ok(()));
            }
            if admitted.is_empty() {
                return Ok(results);
            }
            if !gap_write.is_empty() {
                let lo = gap_write.target(gap)?;
                if self.large_gap.is_some() {
                    // This gap was certified at exclusive sparse reopen.
                    // No live read view can name a block it still contains.
                    self.payload
                        .reuse_transaction(lo, gap_write.bytes(), |window| {
                            gap_reuse::write_groups(window, gap_write.chunks(), gap_write.bytes())
                        })?;
                } else {
                    self.payload
                        .write_verified_gap_group(lo, gap_write.chunks())?;
                }
                gap_reuse::insert_locations(&mut chunks, lo, gap_write.chunks())?;
            }
            let offset = if missing.is_empty() {
                start_end
            } else {
                // Keep each write group bounded. All groups belong to this
                // single admission and must be durable before publishing it.
                let bytes = end - start_end;
                self.payload.append_transaction(bytes, |window| {
                    gap_reuse::write_groups(window, &missing, bytes)
                })?
            };
            gap_reuse::insert_locations(&mut chunks, offset, &missing)?;
            // Only new accepted manifests count. Repeated references matter,
            // even if none of their chunks needed an append.
            if self.owners.is_some() {
                for key in admitted {
                    let row = objects
                        .get(&key)
                        .map_err(Error::other)?
                        .ok_or_else(corrupt)?;
                    let (keys, extra) = row.value().1.as_chunks::<32>();
                    if keys.is_empty() || !extra.is_empty() {
                        return Err(corrupt());
                    }
                    for hash in keys {
                        let (offset, len) = chunks
                            .get(hash)
                            .map_err(Error::other)?
                            .ok_or_else(corrupt)?
                            .value();
                        added.push((
                            offset.checked_add(u64::from(len)).ok_or_else(corrupt)?,
                            *hash,
                            len,
                        ));
                    }
                }
            }
            // A deduplicated put need not publish an unrelated, uncommitted tail.
            let committed_end = if missing.is_empty() {
                committed_end
            } else {
                end
            };
            usage
                .insert(0, (parts, committed_end))
                .map_err(Error::other)?;
        }
        // Existing unpublished bytes are already below start_end. An uncertain
        // commit must leave the count unavailable until another scan.
        let gap_bytes = gap_write.bytes();
        let inserted = self.payload.len() - start_end + gap_bytes;
        let next_gap = (!gap_write.is_empty())
            .then(|| gap_write.remaining(self.owners.as_ref().and_then(|owners| owners.gap)));
        let indexed = self.indexed_bytes.take();
        let mut owners = self.owners.take();
        self.commit(tx)?;
        if let Some(span) = &mut self.large_gap {
            // Keep an empty span as the sparse format marker. The target
            // check covered the final block before the first payload write.
            span.start += gap_bytes.next_multiple_of(4096);
        }
        self.indexed_bytes = indexed.and_then(|n| n.checked_add(inserted));
        if let Some(state) = &mut owners {
            if let Some(next_gap) = next_gap {
                state.gap = next_gap;
            }
            // The enabled store's entire part budget fits in u32.
            state.parts += added.len() as u64;
            for (end, digest, len) in added {
                state
                    .refs
                    .entry(end)
                    .or_insert(Extent {
                        digest,
                        len,
                        count: 0,
                    })
                    .count += 1;
            }
        }
        self.owners = owners;
        Ok(results)
    }

    /// Stores the encoded result inline. Each entry costs one object and one
    /// reference, including empty results. The adapter verifies the output closure.
    pub fn put_action(&mut self, key: Key, size: u64, data: &[u8]) -> io::Result<()> {
        self.index_mutation(|store| store.admit_action(key, size, data))
    }

    fn admit_action(&mut self, key: Key, size: u64, data: &[u8]) -> io::Result<()> {
        self.require_non_disposable()?;
        self.payload.ensure_writable()?;
        if data.len() > ACTION_LIMIT {
            return Err(Error::new(ErrorKind::InvalidInput, "action exceeds 1 MiB"));
        }
        // Exclusive ownership makes this verified read stable until commit.
        let old = self.read_action(key, size)?;
        let marker = if matches!(crate::action_record::split(data), Ok((_, Some(_)))) {
            member::missing_tree_marker(&self.index()?.begin_read().map_err(Error::other)?)?
        } else {
            None
        };
        if old.as_deref() == Some(data) && marker.is_none() {
            return Ok(());
        }
        self.check_space(|| (0, data.len() as u64))?;
        let mut tx = self.index()?.begin_write().map_err(Error::other)?;
        tx.set_durability(Durability::Immediate);
        let change = if let Some(index) = self.owners.as_ref().and_then(|s| s.actions.as_ref()) {
            let objects = tx.open_table(OBJECTS).map_err(Error::other)?;
            Some(index.stage(&objects, (key, size), old.as_deref(), data)?)
        } else {
            None
        };
        let mut turnover = None;
        let committed_bytes = {
            let mut usage = tx.open_table(USAGE).map_err(Error::other)?;
            let (count, bytes) = action_usage(&usage)?;
            let mut count = count
                .checked_add(u64::from(old.is_none()))
                .ok_or_else(full)?;
            let mut bytes = bytes
                .checked_sub(old.as_ref().map_or(0, |v| v.len() as u64))
                .ok_or_else(corrupt)?
                .checked_add(data.len() as u64)
                .ok_or_else(full)?;
            let objects = tx
                .open_table(OBJECTS)
                .map_err(Error::other)?
                .len()
                .map_err(Error::other)?;
            let parts = usage
                .get(0)
                .map_err(Error::other)?
                .ok_or_else(corrupt)?
                .value()
                .0;
            if let Some(window) = &self.action_window {
                if self.owners.is_some() || objects != 0 || parts != 0 || !self.payload.is_empty() {
                    return Err(corrupt());
                }
                turnover = Some(window.stage(
                    &tx,
                    (key, size),
                    old.as_ref().map(|v| v.len() as u64),
                    data.len() as u64,
                    &mut count,
                    &mut bytes,
                )?);
            }
            if count > self.max_objects.saturating_sub(objects)
                || count > self.max_parts.saturating_sub(parts)
                || bytes > self.max_bytes.saturating_sub(self.payload.len())
            {
                return Err(full());
            }
            let hash = action_digest(key, size, data);
            tx.open_table(ACTIONS)
                .map_err(Error::other)?
                .insert((&key, size), (&hash, data))
                .map_err(Error::other)?;
            usage.insert(1, (count, bytes)).map_err(Error::other)?;
            bytes
        };
        if let Some(id) = marker {
            // Format, action and usage become visible at the same durable commit.
            member::stage_tree_marker(&tx, id)?;
        }
        let mut owners = self.owners.take();
        self.commit(tx)?;
        if let Some(plan) = turnover {
            self.action_window
                .as_mut()
                .expect("staged action window")
                .apply(plan, (key, size), data.len() as u64);
        }
        if let Some(owners) = &mut owners {
            owners.action_bytes = committed_bytes;
        }
        if let Some(change) = change {
            let index = owners
                .as_mut()
                .and_then(|s| s.actions.as_mut())
                .expect("staged action");
            index.apply(change);
        }
        self.owners = owners;
        Ok(())
    }

    pub fn get_action(&self, key: Key, size: u64) -> io::Result<Option<Vec<u8>>> {
        let data = self.read_action(key, size)?;
        if let (Some(window), Some(payload)) = (&self.action_window, &data) {
            window.fetched((key, size), payload.len() as u64)?;
        }
        Ok(data)
    }

    fn read_action(&self, key: Key, size: u64) -> io::Result<Option<Vec<u8>>> {
        let tx = self.index()?.begin_read().map_err(Error::other)?;
        let table = match tx.open_table(ACTIONS) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => return Ok(None),
            Err(e) => return Err(Error::other(e)),
        };
        let Some(value) = table.get((&key, size)).map_err(Error::other)? else {
            return Ok(None);
        };
        let (hash, data) = value.value();
        if data.len() > ACTION_LIMIT || action_digest(key, size, data) != *hash {
            return Err(corrupt());
        }
        Ok(Some(data.to_vec()))
    }

    pub fn get(&self, key: Key, size: u64) -> io::Result<Option<Vec<u8>>> {
        self.get_range(key, size, 0..size as usize)
    }

    /// Verify every payload byte without retaining the object. This bypasses
    /// warm range proofs and is suitable for stopped maintenance scans.
    pub fn verify(&self, key: Key, size: u64) -> io::Result<bool> {
        if size > OBJECT_LIMIT as u64 && size <= self.object_limit() as u64 {
            return Ok(self.large_read(key, size, 0..0)?.is_some());
        }
        Ok(self.read_object(key, size, 0..0, true)?.is_some())
    }

    /// A cold manifest must authenticate the whole object before serving a slice.
    pub fn get_range(
        &self,
        key: Key,
        size: u64,
        range: std::ops::Range<usize>,
    ) -> io::Result<Option<Vec<u8>>> {
        self.read_object(key, size, range, false)
    }

    fn read_object(
        &self,
        key: Key,
        size: u64,
        range: std::ops::Range<usize>,
        verify_only: bool,
    ) -> io::Result<Option<Vec<u8>>> {
        if range.start > range.end || range.end as u64 > size {
            return Err(Error::new(ErrorKind::InvalidInput, "invalid blob range"));
        }
        if size == 0 {
            return Ok((key == digest(&[])).then(Vec::new));
        }
        if size > OBJECT_LIMIT as u64 {
            return Ok(None);
        }
        let tx = self.index()?.begin_read().map_err(Error::other)?;
        let objects = tx.open_table(OBJECTS).map_err(Error::other)?;
        let Some(object) = objects.get(&key).map_err(Error::other)? else {
            return Ok(None);
        };
        let (bytes, manifest) = object.value();
        if u64::from(bytes) != size {
            return Ok(None);
        }
        let (keys, remainder) = manifest.as_chunks::<32>();
        if keys.is_empty() || !remainder.is_empty() {
            return Err(corrupt());
        }
        let chunks = tx.open_table(CHUNKS).map_err(Error::other)?;
        // CDC emits at most one short final part.
        if keys.len() > (bytes as usize).div_ceil(16 * 1024) {
            return Err(corrupt());
        }
        let mut locations = Vec::with_capacity(keys.len());
        for hash in keys {
            let (offset, len) = chunks
                .get(hash)
                .map_err(Error::other)?
                .ok_or_else(corrupt)?
                .value();
            let loc = Location {
                offset,
                len,
                digest: *hash,
            };
            if keys.len() == 1 && *hash == key && len == bytes {
                return self
                    .payload
                    .read(&loc)
                    .map(|data| Some(trim_range(data, range)));
            }
            locations.push(loc);
        }
        if verify_only {
            return self
                .payload
                .read_verified_range(&locations, bytes as usize, key, range)
                .map(Some);
        }
        // Lengths determine which chunks cover a range. Bind them even
        // when the ordered hashes match and total length is unchanged.
        let mut proof = Sha256::new()
            .chain_update(key)
            .chain_update(bytes.to_le_bytes())
            .chain_update(manifest);
        for loc in &locations {
            proof.update(loc.len.to_le_bytes());
        }
        let proof: Key = proof.finalize().into();
        let slot =
            &self.verified[usize::from(u16::from_le_bytes([key[0], key[1]])) % self.verified.len()];
        let hit = *slot.lock().map_err(|_| corrupt())? == Some(proof);
        let size = bytes as usize;
        if hit && range != (0..size) {
            self.payload.validate_manifest(&locations, size)?;
            if range.is_empty() {
                return Ok(Some(Vec::new()));
            }
            let mut base = 0;
            let mut touched = locations.as_slice();
            while base + touched[0].len as usize <= range.start {
                base += touched[0].len as usize;
                touched = &touched[1..];
            }
            let mut end = base;
            let mut count = 0;
            while end < range.end {
                end += touched[count].len as usize;
                count += 1;
            }
            let data = self.payload.read_many(&touched[..count], end - base)?;
            return Ok(Some(trim_range(data, range.start - base..range.end - base)));
        }
        // Only trade coalescing for bounded scratch if the omitted bytes
        // cover at least a full verification window.
        if !hit && size - range.len() >= 1 << 20 {
            let data = self
                .payload
                .read_verified_range(&locations, size, key, range)?;
            *slot.lock().map_err(|_| corrupt())? = Some(proof);
            return Ok(Some(data));
        }
        let data = self.payload.read_many(&locations, size)?;
        if !hit {
            if digest(&data) != key {
                return Err(corrupt());
            }
            *slot.lock().map_err(|_| corrupt())? = Some(proof);
        }
        Ok(Some(trim_range(data, range)))
    }
}

fn index_io_error(error: &Error) -> bool {
    use redb::{StorageError, TableError, TransactionError};
    let Some(source) = error.get_ref() else {
        return false;
    };
    let storage = if let Some(TableError::Storage(error)) = source.downcast_ref::<TableError>() {
        Some(error)
    } else if let Some(TransactionError::Storage(error)) = source.downcast_ref::<TransactionError>()
    {
        Some(error)
    } else {
        source.downcast_ref::<StorageError>()
    };
    matches!(
        storage,
        Some(StorageError::Io(_) | StorageError::PreviousIo)
    )
}

fn store_file(path: &Path) -> io::Result<Option<std::fs::Metadata>> {
    match path.symlink_metadata() {
        Ok(metadata) if metadata.is_file() => Ok(Some(metadata)),
        Ok(_) => Err(Error::new(
            ErrorKind::InvalidInput,
            "expected regular native store files",
        )),
        Err(err) if err.kind() == ErrorKind::NotFound => Ok(None),
        Err(err) => Err(err),
    }
}

// Keep the original allocation under the transfer permit, even on cold reads.
fn trim_range(mut data: Vec<u8>, range: std::ops::Range<usize>) -> Vec<u8> {
    let len = range.len();
    if range.start != 0 {
        data.copy_within(range, 0);
    }
    data.truncate(len);
    data
}

#[cfg(test)]
#[path = "../../tests/support/cas_dir.rs"]
mod cas_dir;

#[test]
fn existing_open_preserves_absent_files_and_rejects_symlinks() {
    use std::{fs, os::unix::fs::symlink};

    let dir = cas_dir::Dir::new();
    let reopen = || Store::open_existing(&dir.0, 1024, 8, 16);
    assert!(reopen().is_err());
    assert!(fs::read_dir(&dir.0).unwrap().next().is_none());

    let mut store = Store::open(&dir.0, 1024, 8, 16).unwrap();
    let key = digest(b"retained");
    store.put(key, b"retained").unwrap();
    drop(store);
    for name in ["payload.v1.seg", "index.v1.redb"] {
        let path = dir.0.join(name);
        let detached = dir.0.join("detached");
        fs::rename(&path, &detached).unwrap();
        assert!(reopen().is_err());
        assert!(!path.exists());
        symlink(&detached, &path).unwrap();
        assert!(reopen().is_err());
        assert!(path.symlink_metadata().unwrap().is_symlink());
        fs::remove_file(&path).unwrap();
        fs::rename(detached, path).unwrap();
    }
    assert_eq!(
        reopen().unwrap().get(key, 8).unwrap().as_deref(),
        Some(&b"retained"[..])
    );
}

#[test]
fn verified_manifest_requires_the_same_ordered_chunks() {
    let dir = cas_dir::Dir::new();
    let mut db = Store::open(&dir.0, 1 << 20, 8, 16).unwrap();
    let data = [vec![7; 262144], vec![8; 262144]].concat();
    let key = digest(&data);
    db.put(key, &data).unwrap();
    let size = data.len() as u64;
    assert_eq!(db.get(key, size).unwrap().unwrap(), data);
    let swap = || {
        let tx = db.db.begin_write().unwrap();
        {
            let mut table = tx.open_table(OBJECTS).unwrap();
            let mut hashes = table.get(&key).unwrap().unwrap().value().1.to_vec();
            assert_eq!(hashes.len(), 64);
            hashes.rotate_left(32);
            table
                .insert(&key, (size as u32, hashes.as_slice()))
                .unwrap();
        }
        tx.commit().unwrap();
    };
    swap();
    assert_eq!(
        db.get(key, size).unwrap_err().kind(),
        ErrorKind::InvalidData
    );
    swap();
    assert_eq!(db.get(key, size).unwrap().unwrap(), data);
}

pub mod audit;
pub mod inventory;
