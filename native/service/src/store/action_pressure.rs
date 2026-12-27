//! Optional eviction for an action-only disposable shard. The replacement
//! order is volatile. The action records and their usage commit together.
use super::{ACTION_LIMIT, ACTIONS, Key, Store, StoreFormat, action_digest, corrupt, full};
use redb::{ReadableTable, WriteTransaction};
use std::{
    collections::{HashMap, VecDeque},
    io::{self, Error, ErrorKind},
    sync::atomic::{AtomicBool, Ordering},
};

type Id = (Key, u64);
const CANDIDATES: usize = 64;
const VICTIMS: usize = 16;

struct Row {
    len: u64,
    fetched: AtomicBool,
}

pub(super) struct Window {
    max_count: u64,
    max_bytes: u64,
    bytes: u64,
    order: VecDeque<Id>,
    rows: HashMap<Id, Row>,
}

#[derive(Default)]
pub(super) struct Change {
    examined: usize,
    remove: Vec<Id>,
}

impl Store {
    /// Enable a volatile second chance for a private, action-only shard.
    /// This neither admits payloads into the policy nor changes the format.
    /// Reconstruct once in key order. Never evict to satisfy a startup cap.
    pub fn enable_action_turnover(&mut self, max_actions: u64, max_bytes: u64) -> io::Result<()> {
        let invalid = || Error::new(ErrorKind::InvalidInput, "invalid disposable action window");
        if !(1..=65536).contains(&max_actions)
            || !(1..=1 << 30).contains(&max_bytes)
            || max_actions > self.max_objects.min(self.max_parts)
            || max_bytes > self.max_bytes
            || self.action_window.is_some()
            || self.owners.is_some()
            || self.gap_reuse
            || self.format != StoreFormat::Standard
        {
            return Err(invalid());
        }
        let summary = self.inventory_summary()?;
        if summary.objects != 0
            || summary.cas_parts != 0
            || summary.chunks != 0
            || summary.committed_end != 0
            || summary.tail_bytes != 0
            || !summary.segment_writable
        {
            return Err(invalid());
        }
        if summary.actions > max_actions || summary.action_bytes > max_bytes {
            return Err(Error::new(
                ErrorKind::InvalidInput,
                "existing actions exceed turnover limits",
            ));
        }
        let mut window = Window {
            max_count: max_actions,
            max_bytes,
            bytes: 0,
            order: VecDeque::with_capacity(max_actions as usize),
            rows: HashMap::with_capacity(max_actions as usize),
        };
        let tx = self.index()?.begin_read().map_err(Error::other)?;
        if summary.actions != 0 {
            let actions = tx.open_table(ACTIONS).map_err(Error::other)?;
            for item in actions.iter().map_err(Error::other)? {
                let (id, value) = item.map_err(Error::other)?;
                let (key, size) = id.value();
                let (hash, data) = value.value();
                if data.len() > ACTION_LIMIT
                    || *hash != action_digest(*key, size, data)
                    || window.order.len() as u64 >= summary.actions
                {
                    return Err(corrupt());
                }
                window.insert((*key, size), data.len() as u64);
            }
        }
        if window.bytes != summary.action_bytes || window.rows.len() as u64 != summary.actions {
            return Err(corrupt());
        }
        self.action_window = Some(Box::new(window));
        Ok(())
    }
}

impl Window {
    fn insert(&mut self, id: Id, len: u64) {
        if let Some(old) = self.rows.insert(
            id,
            Row {
                len,
                fetched: AtomicBool::new(false),
            },
        ) {
            self.bytes -= old.len;
        } else {
            self.order.push_back(id);
        }
        self.bytes += len;
    }

    pub(super) fn fetched(&self, id: Id, len: u64) -> io::Result<()> {
        let row = self
            .rows
            .get(&id)
            .filter(|row| row.len == len)
            .ok_or_else(corrupt)?;
        row.fetched.store(true, Ordering::Relaxed);
        Ok(())
    }

    // A cold-first plan can spend all sixteen slots on small rows while
    // one large record in the same prefix would suffice. Retry the original
    // demand by decreasing size. The largest k rows maximize the bytes that
    // any k victims can free. Prefer cold and then older rows on ties.
    fn largest_fit(&self, id: Id, count: &mut u64, bytes: &mut u64) -> io::Result<Change> {
        use std::cmp::Reverse;
        let examined = self.order.len().min(CANDIDATES);
        let mut ranked = Vec::with_capacity(examined);
        for (offset, &candidate) in self.order.iter().take(examined).enumerate() {
            if candidate != id {
                let row = self.rows.get(&candidate).ok_or_else(corrupt)?;
                ranked.push((
                    Reverse(row.len),
                    row.fetched.load(Ordering::Relaxed),
                    offset,
                ));
            }
        }
        ranked.sort_unstable();
        let mut remove = Vec::with_capacity(VICTIMS);
        for (Reverse(len), _, offset) in ranked.into_iter().take(VICTIMS) {
            remove.push(self.order[offset]);
            *count = count.checked_sub(1).ok_or_else(corrupt)?;
            *bytes = bytes.checked_sub(len).ok_or_else(corrupt)?;
            if *count <= self.max_count && *bytes <= self.max_bytes {
                return Ok(Change { examined, remove });
            }
        }
        Err(full())
    }

    // No hints or queue positions change until publication succeeds. The
    // first pass prefers cold rows within a bounded prefix. Use the same
    // prefix for second chances when every suitable row has been fetched.
    fn select(&self, id: Id, count: &mut u64, bytes: &mut u64) -> io::Result<Change> {
        let original = (*count, *bytes);
        let mut change = Change::default();
        for hot in [false, true] {
            for (offset, &candidate) in self.order.iter().take(CANDIDATES).enumerate() {
                if *count <= self.max_count && *bytes <= self.max_bytes {
                    return Ok(change);
                }
                change.examined = change.examined.max(offset + 1);
                if candidate == id {
                    continue;
                }
                let row = self.rows.get(&candidate).ok_or_else(corrupt)?;
                if row.fetched.load(Ordering::Relaxed) != hot
                    || (row.len == 0 && *count <= self.max_count)
                {
                    continue;
                }
                if change.remove.len() >= VICTIMS {
                    (*count, *bytes) = original;
                    return self.largest_fit(id, count, bytes);
                }
                change.remove.push(candidate);
                *count = count.checked_sub(1).ok_or_else(corrupt)?;
                *bytes = bytes.checked_sub(row.len).ok_or_else(corrupt)?;
            }
        }
        if *count > self.max_count || *bytes > self.max_bytes {
            return Err(full());
        }
        Ok(change)
    }

    pub(super) fn stage(
        &self,
        tx: &WriteTransaction,
        id: Id,
        prior: Option<u64>,
        len: u64,
        count: &mut u64,
        bytes: &mut u64,
    ) -> io::Result<Change> {
        if len > self.max_bytes {
            return Err(full());
        }
        if self.rows.get(&id).map(|r| r.len) != prior
            || *count != self.rows.len() as u64 + u64::from(prior.is_none())
            || *bytes
                != self
                    .bytes
                    .checked_sub(prior.unwrap_or(0))
                    .ok_or_else(corrupt)?
                    + len
        {
            return Err(corrupt());
        }
        let change = self.select(id, count, bytes)?;
        if !change.remove.is_empty() {
            let mut actions = tx.open_table(ACTIONS).map_err(Error::other)?;
            for &(key, size) in &change.remove {
                let old = actions
                    .remove((&key, size))
                    .map_err(Error::other)?
                    .ok_or_else(corrupt)?;
                let (hash, data) = old.value();
                if data.len() as u64 != self.rows[&(key, size)].len
                    || *hash != action_digest(key, size, data)
                {
                    return Err(corrupt());
                }
            }
        }
        Ok(change)
    }

    pub(super) fn apply(&mut self, change: Change, id: Id, len: u64) {
        for _ in 0..change.examined {
            let candidate = self.order.pop_front().expect("selected prefix");
            if change.remove.contains(&candidate) {
                self.bytes -= self.rows.remove(&candidate).expect("selected row").len;
            } else {
                self.rows[&candidate]
                    .fetched
                    .store(false, Ordering::Relaxed);
                self.order.push_back(candidate);
            }
        }
        self.insert(id, len);
    }
}
