//! Build the narrow receipt-control transaction accepted by the write client.
use super::super::turnover::Retirement;
use super::{CONFIG, Compare, MAX_WIRE, Op, Status, Txn, USAGE_KEY, record, valid_receipt_size};

const MAX_CANDIDATES: usize = 16;

pub(super) fn request(
    (config, config_revision): (&[u8], i64),
    next: Vec<u8>,
    candidates: &[([u8; 32], u64, i64)],
    retire: Option<Retirement<'_>>,
    large: bool,
) -> Result<Txn, Status> {
    if !(1..=MAX_CANDIDATES).contains(&candidates.len())
        || candidates
            .iter()
            .any(|&(_, size, created)| !valid_receipt_size(size, large) || created <= 0)
        || candidates.windows(2).any(|pair| pair[0].0 >= pair[1].0)
    {
        return Err(Status::invalid_argument(
            "invalid receipt turnover candidates",
        ));
    }
    if config.is_empty()
        || next.is_empty()
        || config_revision <= 0
        || retire.is_some_and(|debit| debit.revision <= 0)
    {
        return Err(Status::invalid_argument("invalid receipt turnover fence"));
    }
    if config.len().saturating_add(next.len()) > MAX_WIRE {
        return Err(Status::resource_exhausted("metadata transaction too large"));
    }

    let mut conditions =
        Vec::with_capacity(2 + 2 * candidates.len() + usize::from(retire.is_some()));
    let mut ops = Vec::with_capacity(1 + retire.map_or(0, |_| candidates.len() + 1));
    conditions.push(Compare::value(CONFIG, config));
    conditions.push(Compare::revision(CONFIG, config_revision));
    ops.push(Op::put(CONFIG.to_vec(), next));
    if let Some(debit) = retire {
        conditions.push(Compare::revision(USAGE_KEY, debit.revision));
    }
    for &(digest, size, created) in candidates {
        let receipt = record::object_key(digest, size);
        // Receipts are immutable. A rewrite changes mod_revision and must
        // fail even when the rewritten value looks like the old receipt.
        conditions.push(Compare::revision(&receipt, created));
        conditions.push(Compare::missing(&record::ticket(digest, size)));
        if retire.is_some() {
            ops.push(Op::delete(receipt));
        }
    }
    let mut txn = Txn {
        failure: Vec::new(),
        conditions,
        ops,
    };
    if let Some(debit) = retire {
        if let Some(credits) = debit.credits {
            credits.withdraw(&mut txn, candidates, debit.usage.blobs)?;
        } else {
            txn.ops
                .push(Op::put(USAGE_KEY.to_vec(), debit.usage.encode()));
        }
    }
    Ok(txn)
}

#[cfg(test)]
mod tests {
    use super::super::Usage;

    fn legacy(usage: Usage, revision: i64) -> Retirement<'static> {
        Retirement {
            usage,
            revision,
            credits: None,
        }
    }
    use super::*;
    use crate::frontend::cluster::catalog::wire::RequestOp;
    use forge_service::store::{LARGE_OBJECT_LIMIT, OBJECT_LIMIT};
    use prost::Message;
    use tonic::Code;

    const CONFIG_REV: i64 = 81;
    const USAGE_REV: i64 = 93;
    const OLD: &[u8] = b"observed placement";
    const NEXT: &[u8] = b"next placement";
    const A: ([u8; 32], u64, i64) = ([1; 32], 7, 42);
    const B: ([u8; 32], u64, i64) = ([2; 32], OBJECT_LIMIT as u64, 79);

    fn key(prefix: &[u8], (digest, size, _): ([u8; 32], u64, i64)) -> Vec<u8> {
        [prefix, digest.as_slice(), size.to_be_bytes().as_slice()].concat()
    }

    fn compare(actual: &[Compare], expected: &[Compare]) {
        assert_eq!(
            actual
                .iter()
                .map(Message::encode_to_vec)
                .collect::<Vec<_>>(),
            expected
                .iter()
                .map(Message::encode_to_vec)
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn mark_checks_every_exact_receipt_and_ticket_and_only_puts_config() {
        let request = request((OLD, CONFIG_REV), NEXT.to_vec(), &[A, B], None, false).unwrap();
        compare(
            &request.conditions,
            &[
                Compare::value(CONFIG, OLD),
                Compare::revision(CONFIG, CONFIG_REV),
                Compare::revision(&key(b"/forge/v1/b/", A), A.2),
                Compare::missing(&key(b"/forge/v1/d/", A)),
                Compare::revision(&key(b"/forge/v1/b/", B), B.2),
                Compare::missing(&key(b"/forge/v1/d/", B)),
            ],
        );
        let [op] = request.ops.as_slice() else {
            panic!("mark must write exactly one key");
        };
        assert!(matches!(&op.op, Some(RequestOp::Put(p)) if p.key == CONFIG && p.value == NEXT));
    }

    #[test]
    fn retire_atomically_writes_config_and_usage_and_deletes_exact_receipt_keys() {
        let usage = Usage {
            blobs: 3,
            actions: 7,
            action_bytes: 117,
        };
        let request = request(
            (OLD, CONFIG_REV),
            NEXT.to_vec(),
            &[A, B],
            Some(legacy(usage, USAGE_REV)),
            false,
        )
        .unwrap();
        let receipt_a = key(b"/forge/v1/b/", A);
        let receipt_b = key(b"/forge/v1/b/", B);
        compare(
            &request.conditions,
            &[
                Compare::value(CONFIG, OLD),
                Compare::revision(CONFIG, CONFIG_REV),
                Compare::revision(USAGE_KEY, USAGE_REV),
                Compare::revision(&receipt_a, A.2),
                Compare::missing(&key(b"/forge/v1/d/", A)),
                Compare::revision(&receipt_b, B.2),
                Compare::missing(&key(b"/forge/v1/d/", B)),
            ],
        );
        let [config, a, b, counters] = request.ops.as_slice() else {
            panic!("unexpected retirement operations");
        };
        assert!(
            matches!(&config.op, Some(RequestOp::Put(p)) if p.key == CONFIG && p.value == NEXT)
        );
        assert!(matches!(&a.op, Some(RequestOp::Delete(d)) if d.key == receipt_a));
        assert!(matches!(&b.op, Some(RequestOp::Delete(d)) if d.key == receipt_b));
        let Some(RequestOp::Put(counters)) = &counters.op else {
            panic!("missing usage update");
        };
        assert_eq!(counters.key, USAGE_KEY);
        let decoded = Usage::decode(&counters.value).unwrap();
        assert_eq!(
            (decoded.blobs, decoded.actions, decoded.action_bytes),
            (usage.blobs, usage.actions, usage.action_bytes)
        );
    }

    #[test]
    fn retire_and_mark_use_the_object_limit_of_the_observed_placement() {
        let max = LARGE_OBJECT_LIMIT as u64;
        let build = |size, large, retire| {
            let cohort = [(A.0, size, A.2)];
            request((OLD, CONFIG_REV), NEXT.to_vec(), &cohort, retire, large)
        };
        for retiring in [false, true] {
            let debit = || retiring.then_some(legacy(Usage::default(), USAGE_REV));
            assert!(build(max, true, debit()).is_ok());
            for (size, large) in [(max, false), (max + 1, true), (0, true)] {
                assert_eq!(
                    build(size, large, debit()).unwrap_err().code(),
                    Code::InvalidArgument
                );
            }
        }
    }

    #[test]
    fn bounds_cohorts_and_rejects_noncanonical_candidates_or_fences() {
        let candidates: Vec<_> = (0..17).map(|n| ([n; 32], 1, 1)).collect();
        let max = request(
            (OLD, CONFIG_REV),
            NEXT.to_vec(),
            &candidates[..16],
            None,
            false,
        )
        .unwrap();
        assert_eq!(max.conditions.len(), 34);
        for invalid in [
            &[][..],
            candidates.as_slice(),
            &[B, A],
            &[A, (A.0, A.1 + 1, B.2)],
            &[(A.0, 0, A.2)],
            &[(A.0, B.1 + 1, A.2)],
            &[(A.0, A.1, 0)],
            &[(A.0, A.1, -1)],
        ] {
            let err = request((OLD, CONFIG_REV), NEXT.to_vec(), invalid, None, false).unwrap_err();
            assert_eq!(err.code(), Code::InvalidArgument);
        }
        for (config, next, revision) in [
            (b"".as_slice(), NEXT, CONFIG_REV),
            (OLD, b"", CONFIG_REV),
            (OLD, NEXT, 0),
        ] {
            let err = request((config, revision), next.to_vec(), &[A], None, false).unwrap_err();
            assert_eq!(err.code(), Code::InvalidArgument);
        }
        let usage = Usage {
            blobs: 0,
            actions: 0,
            action_bytes: 0,
        };
        let err = request(
            (OLD, CONFIG_REV),
            NEXT.to_vec(),
            &[A],
            Some(legacy(usage, -1)),
            false,
        )
        .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
    }
}
