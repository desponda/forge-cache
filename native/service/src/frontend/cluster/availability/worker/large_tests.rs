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
    let mut backoff = PinCooldown::default();
    backoff.install(21);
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
        assert!(!backoff.on_failure(1, &error, now));
        assert!(!backoff.blocked(1, now));
    }
    let mismatch = large_member_status(&pin, &reply).unwrap_err();
    assert_eq!(mismatch.code(), tonic::Code::DataLoss);
    assert!(!transient(&mismatch));
    assert!(!super::super::mirror_outage(&mismatch, true));
    assert!(!super::super::mirror_outage(&mismatch, false));
    assert!(backoff.on_failure(1, &mismatch, now));
    // Model another page in the same epoch. Healthy groups remain eligible.
    backoff.install(21);
    assert!(backoff.blocked(1, now));
    assert!(!backoff.blocked(0, now));
    assert!(!backoff.blocked(1, now + PIN_BACKOFF));

    // A new CONFIG can install the expected pin on that same port.
    backoff.install(22);
    assert!(!backoff.blocked(1, now));

    // A duplicate identity field is malformed and does not identify a peer.
    let duplicate = reply.metadata().get(LARGE_REPLICA).unwrap().clone();
    reply.metadata_mut().append(LARGE_REPLICA, duplicate);
    let malformed = large_member_status(&pin, &reply).unwrap_err();
    assert!(!backoff.on_failure(1, &malformed, now));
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
    assert!(!backoff.on_failure(1, &large_member_status(&pin, &reply).unwrap_err(), now));
}
