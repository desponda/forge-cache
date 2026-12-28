use super::*;

const A: &str = "70396d7671bc70903b88489ab4c319053aa5cd825f8dec81831ecd1f2c68e19b";
const B: &str = "3ce6b41ccdbfa8114a61dcffdc83bbecd2ba519d1a4bba2d37ad684ab476062e";
const C: &str = "bd26d4bdf09b24692c0861a7eb40561ecb588ca9bd4d15e068a1cb050173a0fd";
const ARTIFACT: Blob<'static> = (A, 39);

fn var(mut n: u64) -> Vec<u8> {
    let mut bytes = Vec::new();
    while n >= 128 {
        bytes.push(n as u8 | 128);
        n >>= 7;
    }
    bytes.push(n as u8);
    bytes
}

fn framed(body: &[u8]) -> Vec<u8> {
    [var(body.len() as u64), body.to_vec()].concat()
}

fn field(tag: u8, body: &[u8]) -> Vec<u8> {
    [vec![tag], framed(body)].concat()
}

fn upload(hash: &str, size: u64, status: Option<(u8, &str)>, duplicate_name: bool) -> Vec<u8> {
    let resource = format!("uploads/ca5e0000-0000-4000-8000-000000000001/blobs/{hash}/{size}");
    let name = field(10, resource.as_bytes());
    let mut write = [
        name.clone(),
        vec![16, 1, 24],
        var(size),
        vec![42, 1, 0, 50, 1, 1],
    ]
    .concat();
    if duplicate_name {
        write.extend(name);
    }
    let mut entry = field(26, b"google.bytestream.ByteStream/Write");
    if let Some((code, message)) = status {
        let body = [vec![8, code], field(18, message.as_bytes())].concat();
        entry.extend(field(18, &body));
    }
    entry.extend(field(34, &field(50, &write)));
    framed(&entry)
}

fn refusal(hash: &str, size: u64) -> Vec<u8> {
    upload(hash, size, Some((14, "owner unavailable")), false)
}

fn row(hash: &str, size: u64) -> String {
    format!("java.io.IOException: Error while uploading artifact with digest '{hash}/{size}'\n")
}

fn console(count: usize, rows: &[String]) -> String {
    format!(
        "INFO: Analyzed 2 targets\nWARNING: Remote Cache: {count} errors during bulk transfer:\n{}INFO: Build completed successfully, 3 total actions\n",
        rows.concat()
    )
}

#[test]
fn two_distinct_transfers_match_independently_of_parallel_completion_order() {
    let logs = console(2, &[row(A, 39), row(B, 444)]);
    let rpc = [refusal(B, 444), refusal(A, 39)].concat();
    assert_eq!(verify(&logs, &rpc, ARTIFACT), Ok(2));
}

#[test]
fn requires_a_status_and_owner_cause_per_upload() {
    let logs = console(2, &[row(A, 39), row(B, 444)]);
    let not_a_write = framed(
        &[
            field(26, b"google.bytestream.ByteStream/Read"),
            field(18, &[8, 14]),
        ]
        .concat(),
    );
    for rpc in [
        Vec::new(),
        refusal(A, 39),
        [upload(A, 39, None, false), refusal(B, 444)].concat(),
        [
            upload(A, 39, Some((14, "transport closed")), false),
            refusal(B, 444),
        ]
        .concat(),
        [
            upload(A, 39, Some((15, "owner unavailable")), false),
            refusal(B, 444),
        ]
        .concat(),
        [
            upload(A, 39, Some((8, "owner unavailable")), false),
            refusal(B, 444),
        ]
        .concat(),
        [not_a_write, refusal(B, 444)].concat(),
    ] {
        assert!(verify(&logs, &rpc, ARTIFACT).is_err());
    }
}

#[test]
fn rejects_ambiguous_or_noncanonical_transfer_evidence() {
    let logs = console(2, &[row(A, 39), row(B, 444)]);
    for rpc in [
        [refusal(A, 39), refusal(A, 39)].concat(),
        [refusal(A, 39), refusal(B, 445)].concat(),
        [refusal(A, 39), refusal(B, 444), refusal(C, 39)].concat(),
        [
            upload(A, 39, Some((14, "owner unavailable")), true),
            refusal(B, 444),
        ]
        .concat(),
        [refusal(A, 39), refusal(B, 444), vec![128]].concat(),
    ] {
        assert!(verify(&logs, &rpc, ARTIFACT).is_err());
    }
    let rpc = [refusal(A, 39), refusal(B, 444)].concat();
    for log in [
        console(1, &[row(A, 39), row(B, 444)]),
        console(2, &[row(A, 39), row(A, 39)]),
        console(2, &[row(A, 39), row(A, 40)]),
        console(
            2,
            &[row(A, 39), row(B, 444).replace("digest '", "digest\n'")],
        ),
        console(2, &[row(A, 39), "INFO: unrelated\n".into(), row(B, 444)]),
        format!("{}{}", row(A, 39), console(1, &[row(B, 444)])),
        format!("{logs}WARNING: unrelated cache warning\n"),
        format!("{logs}Caused by: io.grpc.StatusRuntimeException: UNAVAILABLE\n"),
        format!("{logs}Caused by: io.grpc.StatusException: DATA_LOSS\n"),
    ] {
        assert!(verify(&log, &rpc, ARTIFACT).is_err());
    }
}
