//! Fixed three-voter etcd client. A linearizable read may try
//! another voter. A sent mutation is never reissued on transport failure.
use super::wire::*;
use forge_service::store::{LARGE_OBJECT_LIMIT, OBJECT_LIMIT};
use prost::Message;
use std::{
    mem::size_of,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
use tokio::{
    sync::{Semaphore, SemaphorePermit},
    time::{Instant, timeout, timeout_at},
};
use tonic::{Code, Status, client::Grpc, codegen::http::uri::PathAndQuery, transport::Channel};
use tonic_prost::ProstCodec;

mod page;
mod turnover;
pub(super) use page::{
    ActionBucket, ActionPage, CANDIDATE_RECEIPT_LIMIT, CandidateReceiptPage, Collection, Page,
    ReceiptBucket,
};

const TXN: &str = "/etcdserverpb.KV/Txn";
const MEMBERS: &str = "/etcdserverpb.Cluster/MemberList";
const ATTEMPT: Duration = Duration::from_millis(1800);
const MAX_WIRE: usize = (1 << 20) + (32 << 10);
// Each of the 512 receipt rows carries a fixed key and 65-byte value.
const MAX_CANDIDATE_RECEIPT_WIRE: usize = 96 << 10;
const MAX_ACTION_PAGE_WIRE: usize = page::ACTION_PAGE_LIMIT * record::MAX_PAYLOAD + (32 << 10);
const WAIT: Duration = Duration::from_millis(250);
const MAX_WAITERS: usize = 16;
const MAX_QUEUED_TXN: usize = MAX_WIRE + (32 << 10);
pub(super) const LIMIT: usize = 64;
use super::{
    CONFIG,
    record::{self, DEBT_PREFIX, USAGE_KEY, Usage},
};

/// A failed comparison made no changes. The optional read set was
/// returned at that same revision, never by a separate transport retry.
pub(super) struct Conflict {
    pub(super) revision: i64,
    pub(super) rows: Vec<Option<Entry>>,
}

pub(super) struct Client {
    channels: [Channel; 3],
    active: AtomicUsize,
    slots: Semaphore,
    waiters: Semaphore,
    cluster: u64,
    voters: [u64; 3],
}

#[derive(Clone, Copy)]
enum TransactionMode {
    Read,
    Write,
    HistoricalInventory,
    HistoricalActions,
    HistoricalCandidateReceipts,
}

impl TransactionMode {
    fn response_limit(self) -> usize {
        match self {
            Self::HistoricalActions => MAX_ACTION_PAGE_WIRE,
            Self::HistoricalCandidateReceipts => MAX_CANDIDATE_RECEIPT_WIRE,
            _ => MAX_WIRE,
        }
    }
}

fn invalid() -> Status {
    Status::data_loss("invalid metadata quorum response")
}
fn unavailable() -> Status {
    Status::unavailable("metadata quorum unavailable")
}

fn busy() -> Status {
    Status::resource_exhausted("metadata RPC limit")
}

fn queueable(request: &Txn) -> bool {
    let wire = request.encoded_len();
    if wire > MAX_WIRE {
        return false;
    }
    // Wire length bounds used key/value bytes, including Compare's fields
    // which its constructors allocate to length. Also charge the outer
    // vectors and unused capacity of caller-owned operation buffers.
    let retained = wire
        .saturating_add(size_of::<Txn>())
        .saturating_add(
            request
                .conditions
                .capacity()
                .saturating_mul(size_of::<Compare>()),
        )
        .saturating_add(request.ops.capacity().saturating_mul(size_of::<Op>()))
        .saturating_add(request.failure.capacity().saturating_mul(size_of::<Op>()));
    let unused = |bytes: &Vec<u8>| bytes.capacity() - bytes.len();
    let retained = request
        .ops
        .iter()
        .chain(&request.failure)
        .fold(retained, |bytes, op| {
            let spare = match &op.op {
                Some(RequestOp::Get(get)) => unused(&get.key).saturating_add(unused(&get.end)),
                Some(RequestOp::Put(put)) => unused(&put.key).saturating_add(unused(&put.value)),
                Some(RequestOp::Delete(delete)) => unused(&delete.key),
                None => 0,
            };
            bytes.saturating_add(spare)
        });
    retained <= MAX_QUEUED_TXN
}

fn channel(port: u16) -> Channel {
    #[cfg(not(feature = "guest-lab"))]
    let ip = std::net::Ipv4Addr::LOCALHOST;
    #[cfg(feature = "guest-lab")]
    let ip = crate::guest::metadata(port);
    Channel::from_shared(format!("http://{ip}:{port}"))
        .expect("fixed IPv4 address with numeric port")
        .buffer_size(4)
        .concurrency_limit(4)
        .connect_timeout(Duration::from_millis(350))
        .timeout(ATTEMPT)
        .connect_lazy()
}

async fn call<I, O>(
    endpoint: &Channel,
    path: &'static str,
    input: I,
    mode: TransactionMode,
) -> Result<O, Status>
where
    I: Message + Send + Sync + 'static,
    O: Message + Default + Send + Sync + 'static,
{
    if input.encoded_len() > MAX_WIRE {
        return Err(Status::resource_exhausted("metadata transaction too large"));
    }
    timeout(ATTEMPT, async {
        let mut grpc = Grpc::new(endpoint.clone())
            .max_encoding_message_size(MAX_WIRE)
            .max_decoding_message_size(mode.response_limit());
        grpc.ready().await.map_err(|_| unavailable())?;
        let mut request = tonic::Request::new(input);
        request.set_timeout(ATTEMPT);
        // A mutation result is meaningful only after exactly one message
        // and a successful terminal status, both inside this attempt.
        async {
            let response = grpc
                .server_streaming(
                    request,
                    PathAndQuery::from_static(path),
                    ProstCodec::default(),
                )
                .await?;
            // Initial status denotes a trailers-only response. It cannot
            // acknowledge a transaction that requires a reply message.
            if response.metadata().contains_key("grpc-status") {
                return Err(invalid());
            }
            let mut stream = response.into_inner();
            let reply = stream.message().await?.ok_or_else(invalid)?;
            if stream.message().await?.is_some() {
                return Err(invalid());
            }
            let trailers = stream.trailers().await?.ok_or_else(invalid)?;
            let values = trailers.get_all("grpc-status");
            let mut status = values.iter();
            if !matches!(status.next(), Some(value) if value == "0") || status.next().is_some() {
                return Err(invalid());
            }
            Ok(reply)
        }
        .await
        .map_err(|e| match e.code() {
            Code::OutOfRange
                if matches!(
                    mode,
                    TransactionMode::HistoricalInventory
                        | TransactionMode::HistoricalActions
                        | TransactionMode::HistoricalCandidateReceipts
                ) && e.message() == "etcdserver: mvcc: required revision has been compacted" =>
            {
                Status::out_of_range("inventory revision compacted; restart with -")
            }
            Code::ResourceExhausted => Status::resource_exhausted("metadata capacity exhausted"),
            Code::DataLoss | Code::InvalidArgument | Code::OutOfRange | Code::Unimplemented => {
                invalid()
            }
            _ => unavailable(),
        })
    })
    .await
    .map_err(|_| unavailable())?
}

fn membership(reply: Members) -> Result<(u64, u64, [u64; 3]), Status> {
    let h = reply.header.ok_or_else(invalid)?;
    if h.cluster == 0
        || h.member == 0
        || reply.members.len() != 3
        || reply.members.iter().any(|v| v.learner || v.id == 0)
    {
        return Err(invalid());
    }
    let mut ids: [u64; 3] = std::array::from_fn(|i| reply.members[i].id);
    ids.sort_unstable();
    if !ids.contains(&h.member) || ids[0] == ids[1] || ids[1] == ids[2] {
        return Err(invalid());
    }
    Ok((h.cluster, h.member, ids))
}

impl Client {
    pub fn pinned(ports: [u16; 3], cluster: u64, voters: [u64; 3]) -> Self {
        Self {
            channels: ports.map(channel),
            active: AtomicUsize::new(0),
            slots: Semaphore::new(4),
            waiters: Semaphore::new(MAX_WAITERS),
            cluster,
            voters,
        }
    }

    /// Bootstrap is the only discovery point. It requires all three
    /// distinct listeners to report the same cluster and voter set.
    pub async fn discover(ports: [u16; 3]) -> Result<(u64, [u64; 3]), Status> {
        let mut cluster = None;
        let mut voters = [0; 3];
        for (i, port) in ports.into_iter().enumerate() {
            let reply = call(
                &channel(port),
                MEMBERS,
                MemberList { linearizable: true },
                TransactionMode::Read,
            )
            .await?;
            let (id, member, ids) = membership(reply)?;
            if cluster
                .replace((id, ids))
                .is_some_and(|old| old != (id, ids))
                || voters.contains(&member)
            {
                return Err(invalid());
            }
            voters[i] = member;
        }
        Ok((cluster.ok_or_else(invalid)?.0, voters))
    }

    pub async fn check_membership(&self) -> Result<(), Status> {
        let mut ids = self.voters;
        ids.sort_unstable();
        for index in 0..3 {
            let result = call(
                &self.channels[index],
                MEMBERS,
                MemberList { linearizable: true },
                TransactionMode::Read,
            )
            .await;
            if result
                .as_ref()
                .is_err_and(|e| e.code() == Code::Unavailable)
            {
                continue;
            }
            let observed = membership(result?)?;
            if observed != (self.cluster, self.voters[index], ids) {
                return Err(Status::failed_precondition(
                    "metadata voter identity changed",
                ));
            }
            self.active.store(index, Ordering::Relaxed);
            return Ok(());
        }
        Err(unavailable())
    }

    pub async fn transact(&self, request: Txn) -> Result<Option<Vec<Option<Entry>>>, Status> {
        self.transact_with_revision(request)
            .await
            .map(|(_, rows)| rows)
    }

    pub(super) async fn transact_with_revision(
        &self,
        request: Txn,
    ) -> Result<(i64, Option<Vec<Option<Entry>>>), Status> {
        self.transact_for_repair_profile(request, false).await
    }

    // Only the repair retirement path can authorize a large ticket delete.
    // The caller takes the flag from the authenticated catalog bootstrap.
    pub(super) async fn retire_tickets(
        &self,
        request: Txn,
        large: bool,
    ) -> Result<Option<Vec<Option<Entry>>>, Status> {
        self.transact_for_repair_profile(request, large)
            .await
            .map(|(_, rows)| rows)
    }

    async fn transact_for_repair_profile(
        &self,
        request: Txn,
        large: bool,
    ) -> Result<(i64, Option<Vec<Option<Entry>>>), Status> {
        if !request.failure.is_empty()
            || request.ops.is_empty()
            || request.ops.len() > LIMIT + 2
            || request.conditions.len() > LIMIT + 3
            || request.ops.iter().any(|op| match &op.op {
                Some(RequestOp::Get(get)) => {
                    !get.end.is_empty() || get.limit != 0 || get.order != 0 || get.revision != 0
                }
                Some(RequestOp::Delete(delete)) => {
                    !valid_debt_key(&delete.key, large)
                        || !request
                            .conditions
                            .iter()
                            .any(|condition| condition.checks_revision(&delete.key))
                }
                _ => false,
            })
        {
            return Err(Status::internal("invalid metadata transaction shape"));
        }
        let mode = if request
            .ops
            .iter()
            .all(|op| matches!(op.op, Some(RequestOp::Get(_))))
        {
            TransactionMode::Read
        } else {
            TransactionMode::Write
        };
        self.send(&request, mode, |voter, reply| {
            let revision = reply.header.as_ref().map_or(0, |header| header.revision);
            validate(self.cluster, voter, &request, reply).map(|rows| (revision, rows))
        })
        .await
    }

    /// After contention the mutation can also request the next exact read
    /// set on the failure branch. The wire request remains one write with
    /// one attempt. A missing or malformed read set is not a comparison.
    pub(super) async fn commit_receipts(
        &self,
        mut request: Txn,
        keys: &[Vec<u8>],
    ) -> Result<Option<Conflict>, Status> {
        if !request.failure.is_empty()
            || request.conditions.is_empty()
            || request.conditions.len() > LIMIT + 3
            || request.ops.is_empty()
            || request.ops.len() > LIMIT + 2
            || request
                .ops
                .iter()
                .any(|op| !matches!(op.op, Some(RequestOp::Put(_))))
            || keys.is_empty()
            || keys.len() > LIMIT
        {
            return Err(Status::internal("invalid receipt compare transaction"));
        }
        request.failure = keys
            .iter()
            .map(|key| Op::get(key))
            .chain([Op::get(CONFIG), Op::get(USAGE_KEY)])
            .collect();
        self.send(&request, TransactionMode::Write, |voter, reply| {
            let revision = checked_header(self.cluster, voter, reply.header)?.revision;
            if reply.applied {
                validate_rows(&request.ops, reply.responses, revision)?;
                Ok(None)
            } else {
                let rows = validate_rows(&request.failure, reply.responses, revision)?;
                Ok(Some(Conflict { revision, rows }))
            }
        })
        .await
    }

    /// The generic transaction interface accepts deletes only for repair
    /// tickets. This operator path can delete exactly one typed action key
    /// together with its accounting, with no retry at the transport layer.
    pub(super) async fn retire_action(
        &self,
        (config, config_revision): (&[u8], i64),
        (digest, size, action_revision): (record::Key, u64, i64),
        (usage, usage_revision): (Usage, i64),
        striped: bool,
    ) -> Result<bool, Status> {
        let key = record::action_key(digest, size);
        let debit = if striped {
            super::ledger::encode_actions(usage)
        } else {
            usage.encode()
        };
        let request = Txn {
            failure: Vec::new(),
            conditions: vec![
                Compare::value(CONFIG, config),
                Compare::revision(CONFIG, config_revision),
                Compare::revision(USAGE_KEY, usage_revision),
                Compare::revision(&key, action_revision),
            ],
            ops: vec![Op::delete(key), Op::put(USAGE_KEY.to_vec(), debit)],
        };
        Ok(self
            .send(&request, TransactionMode::Write, |voter, reply| {
                validate(self.cluster, voter, &request, reply)
            })
            .await?
            .is_some())
    }

    /// Change CONFIG after checking the exact receipts and absence of repair
    /// debt for the selected cohort. Retirement also deletes those receipts
    /// and updates usage in the same transaction.
    pub(super) async fn turnover(
        &self,
        epoch: &super::routing::Epoch,
        next: Vec<u8>,
        candidates: &[([u8; 32], u64, i64)],
        retire: Option<super::turnover::Retirement<'_>>,
    ) -> Result<bool, Status> {
        let request = turnover::request(
            (&epoch.bytes, epoch.revision),
            next,
            candidates,
            retire,
            epoch.routes.current.large,
        )?;
        Ok(self
            .send(&request, TransactionMode::Write, |voter, reply| {
                validate(self.cluster, voter, &request, reply)
            })
            .await?
            .is_some())
    }

    /// Read one receipt page under the current CONFIG modification revision.
    pub(super) async fn receipt_page(
        &self,
        revision: i64,
        worker: Compare,
        cursor: Option<&[u8]>,
    ) -> Result<(Vec<Entry>, bool), Status> {
        let mut request = page::request(revision, cursor, page::Collection::Receipts)?;
        request.conditions.push(worker);
        self.send(&request, TransactionMode::Read, |voter, reply| {
            page::validate(
                self.cluster,
                voter,
                revision,
                cursor,
                reply,
                page::Collection::Receipts,
            )
        })
        .await
    }

    pub(super) async fn repair_page(
        &self,
        revision: i64,
        cursor: Option<&[u8]>,
    ) -> Result<(Vec<Entry>, bool), Status> {
        let collection = page::Collection::Repairs;
        let request = page::request(revision, cursor, collection)?;
        self.send(&request, TransactionMode::Read, |voter, reply| {
            page::validate(self.cluster, voter, revision, cursor, reply, collection)
        })
        .await
    }

    pub(super) async fn inventory_page(&self, page: Page<'_>) -> Result<(Vec<Entry>, u64), Status> {
        let request = page.request()?;
        self.send(
            &request,
            TransactionMode::HistoricalInventory,
            |voter, reply| page.validate(self.cluster, voter, reply),
        )
        .await
    }

    pub(super) async fn candidate_receipt_page(
        &self,
        page: CandidateReceiptPage<'_>,
    ) -> Result<(Vec<Entry>, u64), Status> {
        let request = page.request()?;
        self.send(
            &request,
            TransactionMode::HistoricalCandidateReceipts,
            |voter, reply| page.validate(self.cluster, voter, reply),
        )
        .await
    }

    pub(super) async fn action_page(
        &self,
        page: ActionPage<'_>,
    ) -> Result<(Vec<Entry>, u64), Status> {
        let request = page.request()?;
        self.send(
            &request,
            TransactionMode::HistoricalActions,
            |voter, reply| page.validate(self.cluster, voter, reply),
        )
        .await
    }

    async fn send<T>(
        &self,
        request: &Txn,
        mode: TransactionMode,
        validate: impl Fn(u64, TxnReply) -> Result<T, Status>,
    ) -> Result<T, Status> {
        let _slot = self.admit(request).await?;
        let start = self.active.load(Ordering::Relaxed);
        let read = !matches!(mode, TransactionMode::Write);
        for offset in 0..if read { 3 } else { 1 } {
            let i = (start + offset) % 3;
            let result = call::<_, TxnReply>(&self.channels[i], TXN, request.clone(), mode).await;
            if read
                && result
                    .as_ref()
                    .is_err_and(|e| e.code() == Code::Unavailable)
            {
                continue;
            }
            let result = validate(self.voters[i], result?)?;
            self.active.store(i, Ordering::Relaxed);
            return Ok(result);
        }
        Err(unavailable())
    }

    async fn admit(&self, request: &Txn) -> Result<SemaphorePermit<'_>, Status> {
        if let Ok(slot) = self.slots.try_acquire() {
            return Ok(slot);
        }
        let until = Instant::now() + WAIT;
        if !queueable(request) {
            return Err(Status::resource_exhausted("metadata transaction too large"));
        }
        // Reserve only a wait position. The transaction remains borrowed
        // and unencoded until it receives an active slot from Tokio's FIFO.
        let _waiting = self.waiters.try_acquire().map_err(|_| busy())?;
        let slot = timeout_at(until, self.slots.acquire())
            .await
            .map_err(|_| busy())?
            .map_err(|_| busy())?;
        // Acquisition may be ready when an expired future is polled again.
        // In that case drop the granted slot without starting an RPC.
        if Instant::now() >= until {
            return Err(busy());
        }
        Ok(slot)
    }
}

pub(super) fn valid_receipt_size(size: u64, large: bool) -> bool {
    let limit = if large {
        LARGE_OBJECT_LIMIT
    } else {
        OBJECT_LIMIT
    };
    (1..=limit as u64).contains(&size)
}

fn valid_debt_key(key: &[u8], large: bool) -> bool {
    key.strip_prefix(DEBT_PREFIX)
        .and_then(|suffix| suffix.get(32..))
        .and_then(|size| <[u8; 8]>::try_from(size).ok())
        .is_some_and(|size| valid_receipt_size(u64::from_be_bytes(size), large))
}

fn checked_header(cluster: u64, member: u64, header: Option<Header>) -> Result<Header, Status> {
    let h = header.ok_or_else(invalid)?;
    if h.cluster != cluster || h.member != member || h.revision <= 0 || h.term == 0 {
        return Err(Status::failed_precondition(
            "unexpected metadata identity or revision",
        ));
    }
    Ok(h)
}

fn valid_entry(entry: &Entry, revision: i64) -> bool {
    entry.version > 0
        && entry.created > 0
        && entry.revision >= entry.created
        && entry.revision <= revision
        && entry.lease == 0
}

fn validate(
    cluster: u64,
    member: u64,
    request: &Txn,
    reply: TxnReply,
) -> Result<Option<Vec<Option<Entry>>>, Status> {
    let h = checked_header(cluster, member, reply.header)?;
    if !reply.applied {
        return if reply.responses.is_empty() {
            Ok(None)
        } else {
            Err(invalid())
        };
    }
    validate_rows(&request.ops, reply.responses, h.revision).map(Some)
}

fn validate_rows(
    ops: &[Op],
    replies: Vec<Reply>,
    revision: i64,
) -> Result<Vec<Option<Entry>>, Status> {
    if replies.len() != ops.len() {
        return Err(invalid());
    }
    let mut rows = Vec::with_capacity(ops.len());
    for (op, response) in ops.iter().zip(replies) {
        match (&op.op, response.op) {
            (Some(RequestOp::Get(get)), Some(ResponseOp::Read(mut r))) => {
                if r.more || r.rows.len() > 1 || r.count != r.rows.len() as i64 {
                    return Err(invalid());
                }
                let row = r.rows.pop();
                if let Some(v) = &row
                    && (v.key != get.key || !valid_entry(v, revision))
                {
                    return Err(invalid());
                }
                rows.push(row);
            }
            (Some(RequestOp::Put(_)), Some(ResponseOp::Written(_))) => rows.push(None),
            (Some(RequestOp::Delete(_)), Some(ResponseOp::Deleted(Deleted { deleted: 1 }))) => {
                rows.push(None)
            }
            _ => return Err(invalid()),
        }
    }
    Ok(rows)
}

#[cfg(test)]
mod tests;

#[cfg(test)]
#[path = "client/large_debt_tests.rs"]
mod large_debt_tests;
