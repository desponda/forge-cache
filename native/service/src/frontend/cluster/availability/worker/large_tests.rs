use super::*;

#[test]
fn stalled_spooled_primary_leaves_assistance_for_buffered_repairs() {
    let standard = OBJECT_LIMIT as u64;
    assert_eq!(assist_size_limit(true, standard + 1), standard);
    assert_eq!(assist_size_limit(true, standard), u64::MAX);
    assert_eq!(assist_size_limit(false, standard + 1), u64::MAX);
}

#[test]
fn pin_failure_skips_only_its_group_across_pages_until_new_config_or_expiry() {
    use crate::frontend::cluster::members::large_member_status;
    use crate::incoming::{LARGE_REPLICA, large_member_pin, member_header};

    let now = Instant::now();
    let mut backoff = CatalogCooldown::default();
    backoff.begin_page(21);
    let pin = large_member_pin(&member_header(&[1; 32]));
    let mut caps = crate::capabilities();
    caps.cache_capabilities
        .as_mut()
        .unwrap()
        .max_cas_blob_size_bytes = forge_service::store::LARGE_OBJECT_LIMIT as i64;
    let mut reply = tonic::Response::new(caps);
    reply.metadata_mut().insert(
        LARGE_REPLICA,
        tonic::metadata::MetadataValue::try_from(member_header(&[2; 32]).as_bytes()).unwrap(),
    );

    // A damaged payload and even the same error string from a peer are not
    // local evidence of a group-wide identity problem.
    for error in [
        Status::data_loss("bad payload"),
        Status::data_loss("large owner identity mismatch"),
    ] {
        assert!(!backoff.on_pin_failure(1, &error, now));
        assert!(!backoff.blocked(1, 97, now));
    }
    let mismatch = large_member_status(&pin, &reply).unwrap_err();
    assert_eq!(mismatch.code(), tonic::Code::DataLoss);
    assert!(!transient(&mismatch));
    assert!(!super::super::mirror_outage(&mismatch, true));
    assert!(!super::super::mirror_outage(&mismatch, false));
    assert!(backoff.on_pin_failure(1, &mismatch, now));
    // Model another page in the same epoch. Healthy groups remain eligible.
    backoff.begin_page(21);
    assert!(backoff.blocked(1, 97, now));
    assert!(backoff.blocked(1, OBJECT_LIMIT as u64 + 1, now));
    assert!(!backoff.blocked(0, 97, now));
    assert!(!backoff.blocked(1, 97, now + RECHECK_BACKOFF));

    // A new CONFIG can install the expected pin on that same port.
    backoff.begin_page(22);
    assert!(!backoff.blocked(1, 97, now));

    // A duplicate identity field is malformed and does not identify a peer.
    let duplicate = reply.metadata().get(LARGE_REPLICA).unwrap().clone();
    reply.metadata_mut().append(LARGE_REPLICA, duplicate);
    let malformed = large_member_status(&pin, &reply).unwrap_err();
    assert!(!backoff.on_pin_failure(1, &malformed, now));
    reply.metadata_mut().remove(LARGE_REPLICA);
    reply.metadata_mut().insert(
        LARGE_REPLICA,
        tonic::metadata::MetadataValue::try_from(member_header(&[2; 32]).as_bytes()).unwrap(),
    );
    reply
        .get_mut()
        .cache_capabilities
        .as_mut()
        .unwrap()
        .max_cas_blob_size_bytes = OBJECT_LIMIT as i64;
    assert!(!backoff.on_pin_failure(1, &large_member_status(&pin, &reply).unwrap_err(), now));
}

#[tokio::test]
async fn saturated_large_group_leaves_later_groups_and_small_tickets_eligible() {
    use crate::frontend::cluster::{Authority, Placement, connect, metrics::Metrics, rotation};

    let shards = connect(vec![[19101, 19102, 19103], [19104, 19105, 19106]]).unwrap();
    let cluster = Cluster {
        staging: None,
        ledger_generation: None,
        actions: Authority::Remote(Arc::new(shards[0][0].clone())),
        shards: Arc::new(shards),
        debt: None,
        tolerate_one: true,
        early_fallback: false,
        local_verify: false,
        spool: None,
        ram: None,
        proofs: Arc::default(),
        waves: None,
        rotation: Arc::new(rotation::Rotation::new(2)),
        placement: Arc::new(Placement::initial(2).unwrap()),
        metrics: Some(Arc::new(Metrics::new(2))),
    };
    let large = OBJECT_LIMIT as u64 + 37;
    let rejected = ([0; 32], large);
    let same_shard_large = ([2; 32], large);
    let healthy = ([1; 32], large);
    let same_shard_small = ([4; 32], OBJECT_LIMIT as u64);
    let items = [same_shard_large, healthy, same_shard_small];
    let batch = RepairPage {
        revision: 21,
        tickets: items
            .into_iter()
            .chain([rejected])
            .map(|item| (item, 25))
            .collect(),
        more: true,
    };
    let mut worker = Worker::new(&cluster, Retirement::Catalog(&batch));
    worker.catalog_cooldown.begin_page(batch.revision);
    let start = Instant::now();
    let retry_at = worker.retry_at;
    worker.observe(
        0,
        rejected,
        Err(repair::CopyFailure {
            member: 1,
            status: Status::resource_exhausted("fixture owner verification limit"),
        }),
    );
    worker.commit().await; // A refused proof cannot enqueue a retirement.
    assert!(worker.completed.is_empty());
    assert_eq!(worker.finished, 0);
    assert_eq!(worker.retry_at, retry_at);
    assert_eq!(worker.retry_first[0], 0);
    let mut metrics = String::new();
    cluster
        .metrics
        .as_ref()
        .unwrap()
        .render(&mut metrics)
        .unwrap();
    assert!(metrics.contains("forge_mirror_repair_failures_total{group=\"0\"} 1\n"));
    assert!(metrics.contains("forge_mirror_repair_completions_total{group=\"0\"} 0\n"));

    let until = worker.catalog_cooldown.large_until[0].unwrap();
    assert!((start + BACKOFF..=Instant::now() + BACKOFF).contains(&until));
    // Feed synthetic results through the worker's shared admission check.
    // The large refusal stays deferred on this page even past the time bound.
    for item in items {
        let group = cluster.shard(&item.0);
        if worker.eligible(group, item.1, until) {
            worker.observe(group, item, Ok(1));
        }
    }
    assert_eq!(worker.completed, [healthy, same_shard_small]);
    assert!(!worker.eligible(0, large, until));

    let mut next = Worker::new(&cluster, Retirement::Catalog(&batch));
    next.catalog_cooldown = worker.catalog_cooldown;
    next.catalog_cooldown.begin_page(batch.revision);
    assert!(!next.eligible(0, large, until - Duration::from_nanos(1)));
    assert!(next.eligible(1, large, start));
    assert!(next.eligible(0, same_shard_small.1, start));
    assert!(next.eligible(0, large, until));
}

#[test]
fn missing_verifier_has_a_bounded_large_only_recheck_in_its_config() {
    let now = Instant::now();
    let small = OBJECT_LIMIT as u64;
    let large = small + 1;
    let mut cooldown = CatalogCooldown::default();
    let missing = Status::unimplemented("fixture owner verifier unavailable");
    // A noncatalog worker has no installed epoch for this cooldown.
    cooldown.on_large_failure(1, large, &missing, now);
    assert!(!cooldown.blocked(1, large, now));
    cooldown.begin_page(31);
    cooldown.on_large_failure(1, small, &missing, now);
    cooldown.on_large_failure(
        1,
        large,
        &Status::data_loss("bad verification receipt"),
        now,
    );
    assert!(!cooldown.blocked(1, large, now));

    cooldown.on_large_failure(1, large, &missing, now);
    cooldown.begin_page(31);
    assert!(cooldown.blocked(1, large, now + BACKOFF));
    assert!(!cooldown.blocked(0, large, now));
    assert!(!cooldown.blocked(1, small, now));
    assert!(!cooldown.blocked(1, large, now + RECHECK_BACKOFF));
    cooldown.begin_page(32);
    assert!(!cooldown.blocked(1, large, now));
}
