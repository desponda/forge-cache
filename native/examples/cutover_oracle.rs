//! Finite cutover model. This is a safety oracle, not the live router protocol.
use std::collections::{HashSet, VecDeque};

const A: u8 = 0b0001;
const B: u8 = 0b0010;
const C: u8 = 0b0100;
const D: u8 = 0b1000;
const NEW_MEMBERS: u8 = A | B | D;
const MAX_STATES: usize = 10_000;

#[derive(Clone, Copy, Debug, Hash, PartialEq, Eq)]
struct State {
    /// Durable membership epoch: 1 = {A,B,C}; 2 = {A,B,D}.
    epoch: u8,
    /// Epoch accepted by the overlapping A/B owner processes.
    fence: u8,
    /// Copies of the pre-existing acknowledged object.
    base: u8,
    /// Copies of the one concurrent insert behind the scan cursor.
    insert: u8,
    cursor_passed: bool,
    prefilled: bool,
    reconciled: bool,
    insert_started: bool,
    insert_acked: bool,
    router_up: bool,
    crashes: u8,
    restarts: u8,
    crash_before_switch: bool,
    delayed_old_queued: bool,
    delayed_old_delivered: bool,
    delayed_old_rejected: bool,
}

impl State {
    fn initial() -> Self {
        Self {
            epoch: 1,
            fence: 1,
            base: A | B | C,
            insert: 0,
            cursor_passed: false,
            prefilled: false,
            reconciled: false,
            insert_started: false,
            insert_acked: false,
            router_up: true,
            crashes: 0,
            restarts: 0,
            crash_before_switch: false,
            delayed_old_queued: false,
            delayed_old_delivered: false,
            delayed_old_rejected: false,
        }
    }
}

#[derive(Clone, Copy, Debug)]
enum Event {
    Prefill,
    BeginInsert,
    PublishA,
    PublishB,
    PublishD,
    Reconcile,
    SwitchMembership,
    Acknowledge,
    QueueDelayedOldWrite,
    DeliverDelayedOldWrite,
    RouterCrash,
    RouterRestart,
}

fn transition(mut state: State, event: Event) -> Option<State> {
    match event {
        Event::Prefill
            if state.router_up
                && state.epoch == 1
                && !state.prefilled
                && state.base & (A | B) == (A | B) =>
        {
            // The bounded scan copied the existing prefix and passed the key
            // where the concurrent insert will later sort.
            state.base |= D;
            state.cursor_passed = true;
            state.prefilled = true;
            state.reconciled = false;
        }
        Event::BeginInsert
            if state.router_up
                && state.epoch == 1
                && state.prefilled
                && state.cursor_passed
                && !state.insert_started =>
        {
            state.insert_started = true;
            state.reconciled = false;
        }
        Event::PublishA if state.router_up && state.epoch == 1 && state.insert_started => {
            state.insert |= A;
        }
        Event::PublishB if state.router_up && state.epoch == 1 && state.insert_started => {
            state.insert |= B;
        }
        Event::PublishD if state.router_up && state.epoch == 1 && state.insert_started => {
            // D accepts the transition's dual-write token while the durable
            // membership still names epoch 1.
            state.insert |= D;
        }
        Event::Reconcile
            if state.router_up
                && state.epoch == 1
                && state.prefilled
                && state.base & (A | B) == (A | B) =>
        {
            // The authoritative survivor union is A/B. Reconciliation repairs
            // every current key, including one inserted behind the scan cursor.
            state.base |= D;
            if state.insert_started && state.insert & (A | B) != 0 {
                state.insert |= NEW_MEMBERS;
            }
            state.reconciled = true;
        }
        Event::SwitchMembership
            if state.router_up
                && state.epoch == 1
                && state.prefilled
                && state.cursor_passed
                && state.reconciled
                && state.base & NEW_MEMBERS == NEW_MEMBERS
                && (!state.insert_started || state.insert & NEW_MEMBERS == NEW_MEMBERS) =>
        {
            // The membership record is the cutover commit point. A and B
            // advance their write fence; D joins the new epoch.
            state.epoch = 2;
            state.fence = 2;
        }
        Event::Acknowledge
            if state.router_up
                && state.epoch == 2
                && state.insert_started
                && state.insert & NEW_MEMBERS == NEW_MEMBERS
                && !state.insert_acked =>
        {
            state.insert_acked = true;
        }
        Event::QueueDelayedOldWrite
            if state.router_up && state.epoch == 1 && !state.delayed_old_queued =>
        {
            state.delayed_old_queued = true;
        }
        Event::DeliverDelayedOldWrite
            if state.epoch == 2 && state.delayed_old_queued && !state.delayed_old_delivered =>
        {
            state.delayed_old_delivered = true;
            state.delayed_old_rejected = state.fence == 2;
        }
        Event::RouterCrash if state.router_up && state.crashes == 0 => {
            state.router_up = false;
            state.crashes = 1;
            state.crash_before_switch = state.epoch == 1;
        }
        Event::RouterRestart if !state.router_up && state.restarts == 0 => {
            state.router_up = true;
            state.restarts = 1;
            if state.epoch == 1 {
                // No cutover was committed. Restart must rescan and reconcile
                // before it may publish the new membership.
                state.cursor_passed = false;
                state.prefilled = false;
                state.reconciled = false;
            }
        }
        _ => return None,
    }
    Some(state)
}

fn events() -> [Event; 12] {
    [
        Event::Prefill,
        Event::BeginInsert,
        Event::PublishA,
        Event::PublishB,
        Event::PublishD,
        Event::Reconcile,
        Event::SwitchMembership,
        Event::Acknowledge,
        Event::QueueDelayedOldWrite,
        Event::DeliverDelayedOldWrite,
        Event::RouterCrash,
        Event::RouterRestart,
    ]
}

fn assert_invariants(state: State) {
    assert!(
        !state.insert_acked || state.epoch == 2,
        "ack preceded membership cutover: {state:?}"
    );
    assert!(
        !state.insert_acked || state.insert & NEW_MEMBERS == NEW_MEMBERS,
        "acknowledged CAS is absent from a current member: {state:?}"
    );
    assert!(!state.delayed_old_delivered || state.delayed_old_rejected);
    if state.epoch == 2 {
        assert_eq!(
            state.fence, 2,
            "new membership without a matching write fence"
        );
        assert_eq!(
            state.base & NEW_MEMBERS,
            NEW_MEMBERS,
            "cutover omitted pre-existing data"
        );
    }
}

fn explore_safe_protocol() -> (usize, usize, bool, bool) {
    let mut queue = VecDeque::from([State::initial()]);
    let mut seen = HashSet::from([State::initial()]);
    let mut acknowledged = 0;
    let mut crashed_and_recovered_before_cutover = false;
    let mut rejected_delayed_old_write = false;
    while let Some(state) = queue.pop_front() {
        assert_invariants(state);
        acknowledged += usize::from(state.insert_acked);
        crashed_and_recovered_before_cutover |= state.crash_before_switch
            && state.restarts == 1
            && state.epoch == 2
            && state.insert_acked;
        rejected_delayed_old_write |= state.delayed_old_delivered && state.delayed_old_rejected;
        for event in events() {
            if let Some(next) = transition(state, event)
                && !seen.contains(&next)
            {
                assert!(
                    seen.len() < MAX_STATES,
                    "finite model exceeded {MAX_STATES} states"
                );
                seen.insert(next);
                queue.push_back(next);
            }
        }
    }
    (
        seen.len(),
        acknowledged,
        crashed_and_recovered_before_cutover,
        rejected_delayed_old_write,
    )
}

#[derive(Debug)]
struct NaiveResult {
    cursor_passed: bool,
    insert_published: bool,
    acknowledged: bool,
    offline_owner: bool,
    epoch: u8,
    base_copies: u8,
    insert_copies: u8,
}

#[derive(Clone, Copy)]
enum NaiveEvent {
    Prefill,
    PublishOldCAS,
    AcknowledgeOldCAS,
    OwnerCOffline,
    FlipMembership,
}

fn naive_transition(mut state: NaiveResult, event: NaiveEvent) -> Option<NaiveResult> {
    match event {
        NaiveEvent::Prefill if state.epoch == 1 && state.insert_copies == 0 => {
            state.cursor_passed = true;
            state.base_copies |= D;
        }
        NaiveEvent::PublishOldCAS if state.cursor_passed && state.epoch == 1 => {
            state.insert_copies = A | B | C;
            state.insert_published = true;
        }
        NaiveEvent::AcknowledgeOldCAS if state.insert_published && state.epoch == 1 => {
            state.acknowledged = true;
        }
        NaiveEvent::OwnerCOffline if state.acknowledged && state.insert_copies & C == C => {
            state.offline_owner = true;
        }
        NaiveEvent::FlipMembership if state.offline_owner && state.cursor_passed => {
            state.epoch = 2;
        }
        _ => return None,
    }
    Some(state)
}

fn naive_prefill_then_flip() -> NaiveResult {
    let mut state = NaiveResult {
        cursor_passed: false,
        insert_published: false,
        acknowledged: false,
        offline_owner: false,
        epoch: 1,
        base_copies: A | B | C,
        insert_copies: 0,
    };
    // This explicit trace is the counterexample, not a claim about the live
    // implementation: scan, acknowledge an insert behind the cursor, lose C,
    // then flip without catch-up.
    for event in [
        NaiveEvent::Prefill,
        NaiveEvent::PublishOldCAS,
        NaiveEvent::AcknowledgeOldCAS,
        NaiveEvent::OwnerCOffline,
        NaiveEvent::FlipMembership,
    ] {
        state = naive_transition(state, event).expect("naive counterexample step must be enabled");
    }
    state
}

fn run_oracle() {
    let naive = naive_prefill_then_flip();
    assert!(naive.cursor_passed && naive.acknowledged && naive.offline_owner);
    assert_eq!(naive.epoch, 2);
    assert_eq!(naive.base_copies & NEW_MEMBERS, NEW_MEMBERS);
    assert_ne!(
        naive.insert_copies & D,
        D,
        "naive cutover should expose the missing copy"
    );
    println!("naive counterexample: acknowledged CAS is absent from replacement D after epoch 2");

    let (states, acknowledged, recovered, stale_rejected) = explore_safe_protocol();
    assert!(
        states < MAX_STATES,
        "finite model exceeded its explicit state bound: {states}"
    );
    assert!(
        acknowledged > 0,
        "safe protocol must admit a completed write"
    );
    assert!(
        recovered,
        "router crash before cutover must recover and safely acknowledge"
    );
    assert!(
        stale_rejected,
        "delayed epoch-1 write must be fenced after cutover"
    );
    println!(
        "safe model: {states} states; {acknowledged} acknowledged states; crash recovery, dual-write, reconciliation, and epoch fence invariants hold"
    );
}

fn main() {
    run_oracle();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn naive_prefill_then_flip_has_a_concrete_acknowledged_data_gap() {
        let state = naive_prefill_then_flip();
        assert!(state.acknowledged);
        assert!(state.insert_published);
        assert!(state.offline_owner);
        assert_eq!(state.epoch, 2);
        assert_eq!(state.base_copies & NEW_MEMBERS, NEW_MEMBERS);
        assert_eq!(state.insert_copies & (A | B), A | B);
        assert_eq!(state.insert_copies & D, 0);
    }

    #[test]
    fn every_safe_interleaving_preserves_ack_fence_and_recovery_invariants() {
        let (states, acknowledgements, recovered, stale_rejected) = explore_safe_protocol();
        assert!(states > 10);
        assert!(acknowledgements > 0);
        assert!(recovered);
        assert!(stale_rejected);
    }
}
