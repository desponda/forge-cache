//! One FIFO for short batch publications. Independent healthy calls can
//! share a transaction. Pre-grouped writes and degraded batches each
//! need an exclusive turn to preserve their own receipt boundaries.
use super::Blob;
use std::{
    collections::VecDeque,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::{
    sync::{Notify, oneshot},
    time::{Instant, sleep_until},
};
use tonic::Status;

const MAX_CALL: usize = 16;
const MAX_WAITING: usize = 16;
const MAX_ITEMS: usize = 60;
const WAIT: Duration = Duration::from_millis(250);

type Outcome = Result<bool, Status>;

#[derive(Default)]
pub(in crate::frontend::cluster::catalog) struct Gather {
    striped: bool,
    state: Mutex<State>,
    changed: Notify,
}

#[derive(Default)]
struct State {
    active: bool,
    waiting: VecDeque<Queued>,
}

struct Queued {
    id: Arc<()>,
    revision: Option<i64>,
    items: Vec<Blob>,
    deadline: Instant,
    reply: oneshot::Sender<Outcome>,
}

pub(super) enum Admission<'a> {
    Direct,
    Completed(bool),
    Leader(Flight<'a>),
}

pub(super) struct Flight<'a> {
    gather: &'a Gather,
    batches: Vec<Vec<Blob>>,
    followers: Vec<oneshot::Sender<Outcome>>,
}

struct Registration<'a> {
    gather: &'a Gather,
    id: Arc<()>,
}

fn wait_expired() -> Status {
    Status::resource_exhausted("catalog publication wait expired")
}

fn leader_lost() -> Status {
    Status::unavailable("catalog publication leader dropped")
}

impl Gather {
    pub(in crate::frontend::cluster::catalog) fn new(striped: bool) -> Self {
        Self {
            striped,
            ..Self::default()
        }
    }

    #[cfg(test)]
    pub(super) fn waiting_len(&self) -> usize {
        self.state.lock().expect("publication queue").waiting.len()
    }

    pub(super) async fn enter(
        &self,
        revision: i64,
        items: &[Blob],
    ) -> Result<Admission<'_>, Status> {
        if revision <= 0
            || !(1..=MAX_CALL).contains(&items.len())
            || items
                .iter()
                .enumerate()
                .any(|(index, item)| item.1 == 0 || items[..index].contains(item))
        {
            return Ok(Admission::Direct);
        }

        self.enqueue(Some(revision), items).await
    }

    async fn enqueue(
        &self,
        revision: Option<i64>,
        items: &[Blob],
    ) -> Result<Admission<'_>, Status> {
        let (registration, mut outcome, deadline) = {
            let mut state = self.state.lock().expect("publication queue");
            self.expire_waiters(&mut state);
            if !state.active && state.waiting.is_empty() {
                return Ok(Admission::Leader(self.start(
                    &mut state,
                    revision,
                    items.to_vec(),
                )));
            }
            if state.waiting.len() == MAX_WAITING {
                return Ok(Admission::Direct);
            }
            let id = Arc::new(());
            let deadline = Instant::now() + WAIT;
            let (reply, outcome) = oneshot::channel();
            state.waiting.push_back(Queued {
                id: id.clone(),
                revision,
                items: items.to_vec(),
                deadline,
                reply,
            });
            (Registration { gather: self, id }, outcome, deadline)
        };

        let timer = sleep_until(deadline);
        tokio::pin!(timer);
        loop {
            // Observe this notification before checking the head. A release
            // between the check and select must still wake this waiter.
            let changed = self.changed.notified();
            if let Some(flight) = self.claim(&registration.id) {
                return Ok(Admission::Leader(flight));
            }
            tokio::select! {
                reply = &mut outcome => return reply.unwrap_or_else(|_| Err(leader_lost()))
                    .map(Admission::Completed),
                () = changed => {}
                () = &mut timer => {
                    // Once picked, the publication may have started. Wait
                    // for the exact outcome without falling back to direct.
                    if self.remove(&registration.id) {
                        return Err(wait_expired());
                    }
                    return outcome.await.unwrap_or_else(|_| Err(leader_lost()))
                        .map(Admission::Completed);
                }
            }
        }
    }

    fn claim(&self, id: &Arc<()>) -> Option<Flight<'_>> {
        let mut state = self.state.lock().expect("publication queue");
        self.expire_waiters(&mut state);
        if state.active
            || !state
                .waiting
                .front()
                .is_some_and(|head| Arc::ptr_eq(&head.id, id))
        {
            return None;
        }
        let head = state.waiting.pop_front().expect("checked publication head");
        Some(self.start(&mut state, head.revision, head.items))
    }

    fn start(&self, state: &mut State, revision: Option<i64>, items: Vec<Blob>) -> Flight<'_> {
        state.active = true;
        let limit = if self.striped {
            super::super::credits::PAGE
        } else {
            MAX_ITEMS
        };
        let mut count = items.len();
        let mut batches = vec![items];
        let mut followers = Vec::new();
        loop {
            self.expire_waiters(state);
            if !state.waiting.front().is_some_and(|head| {
                revision.is_some() && head.revision == revision && count + head.items.len() <= limit
            }) {
                break;
            }
            let head = state.waiting.pop_front().expect("checked publication head");
            count += head.items.len();
            batches.push(head.items);
            followers.push(head.reply);
        }
        Flight {
            gather: self,
            batches,
            followers,
        }
    }

    fn expire_waiters(&self, state: &mut State) {
        // Deadlines are assigned in queue order under the same lock.
        let mut removed = false;
        while state
            .waiting
            .front()
            .is_some_and(|head| head.deadline <= Instant::now())
        {
            let head = state.waiting.pop_front().expect("checked publication head");
            let _ = head.reply.send(Err(wait_expired()));
            removed = true;
        }
        if removed && !state.active {
            self.changed.notify_waiters();
        }
    }

    fn remove(&self, id: &Arc<()>) -> bool {
        let mut state = self.state.lock().expect("publication queue");
        let Some(index) = state
            .waiting
            .iter()
            .position(|entry| Arc::ptr_eq(&entry.id, id))
        else {
            return false;
        };
        state.waiting.remove(index);
        if index == 0 && !state.active {
            self.changed.notify_waiters();
        }
        true
    }
}

impl super::Catalog {
    // Acquire only after the last required owner reply. Never wait
    // for a remote owner or a second queue entry while holding the turn.
    pub(in crate::frontend::cluster) async fn batch_publication_turn(
        &self,
    ) -> Result<impl Drop + '_, Status> {
        match self.publications.enqueue(None, &[]).await? {
            Admission::Leader(turn) => Ok(turn),
            Admission::Direct => Err(Status::resource_exhausted("catalog publication queue full")),
            Admission::Completed(_) => Err(Status::internal("exclusive publication was grouped")),
        }
    }
}

impl Drop for Registration<'_> {
    fn drop(&mut self) {
        self.gather.remove(&self.id);
    }
}

impl Flight<'_> {
    pub(super) fn batches(&self) -> &[Vec<Blob>] {
        &self.batches
    }

    pub(super) fn finish(mut self, outcomes: Vec<Outcome>) -> Outcome {
        if outcomes.len() != self.batches.len() {
            return Err(Status::internal(
                "invalid catalog publication outcome count",
            ));
        }
        let mut outcomes = outcomes.into_iter();
        let leader = outcomes.next().expect("publication leader outcome");
        for (reply, outcome) in self.followers.drain(..).zip(outcomes) {
            let _ = reply.send(outcome);
        }
        leader
    }
}

impl Drop for Flight<'_> {
    fn drop(&mut self) {
        for reply in self.followers.drain(..) {
            let _ = reply.send(Err(leader_lost()));
        }
        self.gather.state.lock().expect("publication queue").active = false;
        self.gather.changed.notify_waiters();
    }
}

#[cfg(test)]
mod oracle;
#[cfg(test)]
mod tests;
