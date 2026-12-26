use super::{Result, connect, data_field, frame, invalid, mix, varint};
use std::{
    net::{Ipv4Addr, SocketAddrV4},
    path::Path,
    time::Duration,
};
use tokio::time::timeout;

#[path = "action.rs"]
mod action_response;
#[path = "live.rs"]
mod live;
pub(super) use live::run as live_stream;
#[path = "repair_live.rs"]
mod repair_live;
pub(super) use repair_live::{run as live_repair, run_bazel as bazel_live_repair};
#[path = "pins.rs"]
mod pins;
#[path = "rpc.rs"]
mod rpc;

const CHUNK: usize = 64 << 10;
const READ: &str = "/google.bytestream.ByteStream/Read";
const WRITE: &str = "/google.bytestream.ByteStream/Write";
const PUT_ACTION: &str = "/build.bazel.remote.execution.v2.ActionCache/UpdateActionResult";
const GET_ACTION: &str = "/build.bazel.remote.execution.v2.ActionCache/GetActionResult";
const LOST_SLOT: usize = 3;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Phase {
    Seed,
    Pending,
    Active,
    Cold,
    DiskLoss,
    DiskCandidate,
    DiskRecovered,
}

impl Phase {
    pub(super) fn parse(verb: &str) -> Option<Self> {
        match verb {
            "large-seed" => Some(Self::Seed),
            "large-pending" => Some(Self::Pending),
            "large-active" => Some(Self::Active),
            "large-cold" => Some(Self::Cold),
            "large-disk-loss" => Some(Self::DiskLoss),
            "large-disk-candidate" => Some(Self::DiskCandidate),
            "large-disk-recovered" => Some(Self::DiskRecovered),
            _ => None,
        }
    }

    fn verb(self) -> &'static str {
        match self {
            Self::Seed => "large-seed",
            Self::Pending => "large-pending",
            Self::Active => "large-active",
            Self::Cold => "large-cold",
            Self::DiskLoss => "large-disk-loss",
            Self::DiskCandidate => "large-disk-candidate",
            Self::DiskRecovered => "large-disk-recovered",
        }
    }
}

fn emit(verb: &str, op: &str, target: Target<'_>, blob: Blob, code: u8) {
    // Every interpolated string is a fixed token or a validated hex pin.
    let pin = target
        .pin
        .map_or("null".to_owned(), |pin| format!("\"{pin}\""));
    println!(
        "{{\"verb\":\"{}\",\"op\":\"{op}\",\"via\":\"{}\",\"key\":\"{}\",\"sha256\":\"{}\",\"size\":{},\"pin\":{pin},\"code\":{code}}}",
        verb, target.label, blob.label, blob.sha, blob.size
    );
}

#[derive(Clone, Copy)]
struct Target<'a> {
    label: &'static str,
    endpoint: SocketAddrV4,
    pin: Option<&'a str>,
}

const ROUTERS: [Target<'static>; 2] = [
    Target {
        label: "a",
        endpoint: SocketAddrV4::new(Ipv4Addr::new(203, 0, 113, 11), 19000),
        pin: None,
    },
    Target {
        label: "b",
        endpoint: SocketAddrV4::new(Ipv4Addr::new(203, 0, 113, 12), 19000),
        pin: None,
    },
];

fn owner(pins: &[String; 6], i: usize) -> Target<'_> {
    owner_target(i, Some(&pins[i]))
}

fn owner_target(i: usize, pin: Option<&str>) -> Target<'_> {
    const NAMES: [&str; 6] = ["owner1", "owner2", "owner3", "owner4", "owner5", "owner6"];
    Target {
        label: NAMES[i],
        endpoint: SocketAddrV4::new(Ipv4Addr::new(192, 0, 2, 2 + 4 * i as u8), 19101 + i as u16),
        pin,
    }
}

#[derive(Clone, Copy)]
struct Blob {
    label: &'static str,
    sha: &'static str,
    size: usize,
    seed: u64,
}

const FILE: Blob = Blob {
    label: "file",
    sha: "34136de4f8b3514c9b54665d1d2b27202859d66b13b96d9db90e186426a1ecb3",
    size: (16 << 20) + 37,
    seed: 2,
};
const SIDECAR: Blob = Blob {
    label: "sidecar",
    sha: "0f937a9a7eac7bb4c14fe618262e0dae1ad285ac512ab097fd206cad6270231a",
    size: 97,
    seed: 11,
};
const LATE: Blob = Blob {
    label: "late",
    sha: "88130920949b4a7bb1ce5a6936a6a92c552f9d24b7269c3a487ee333f0266a37",
    size: (16 << 20) + 59,
    seed: 1,
};
const STATIONARY: Blob = Blob {
    label: "stationary",
    sha: "40f6d7467fe89ea08ae1898e5b421d05a67669d40a5b322a9cc769aff4809e5e",
    size: 101,
    seed: 12,
};
const ACTION: Blob = Blob {
    label: "action",
    sha: "4e10cc9b54fad6b29bfb0b83360678707ece8874087bc062b7ea6a2259caa7a0",
    size: 89,
    seed: 23,
};
const BLOBS: [Blob; 4] = [FILE, SIDECAR, LATE, STATIONARY];

impl Blob {
    fn name(self) -> String {
        format!("blobs/{}/{}", self.sha, self.size)
    }

    fn word(self, offset: usize) -> [u8; 8] {
        mix(((offset / 8) as u64).wrapping_add(self.seed << 32)).to_le_bytes()
    }

    fn fill(self, mut offset: usize, mut output: &mut [u8]) {
        while !output.is_empty() {
            let base = offset % 8;
            let count = output.len().min(8 - base);
            output[..count].copy_from_slice(&self.word(offset)[base..base + count]);
            offset += count;
            output = &mut output[count..];
        }
    }

    fn digest(self) -> Vec<u8> {
        let mut message = Vec::new();
        field(&mut message, 0x0a, self.sha.as_bytes());
        integer(&mut message, 0x10, self.size);
        message
    }
}

fn field(message: &mut Vec<u8>, tag: u8, value: &[u8]) {
    message.push(tag);
    varint(value.len(), message);
    message.extend_from_slice(value);
}

fn integer(message: &mut Vec<u8>, tag: u8, value: usize) {
    if value != 0 {
        message.push(tag);
        varint(value, message);
    }
}

async fn read(phase: Phase, target: Target<'_>, blob: Blob, code: u8) -> Result<()> {
    let session = rpc::Session::open(target).await?;
    read_on(phase.verb(), &session, blob, code).await
}

async fn read_on(verb: &str, session: &rpc::Session<'_>, blob: Blob, code: u8) -> Result<()> {
    let target = session.target;
    verify_read_on(session, blob, code, None)
        .await
        .map_err(|error| format!("{} {}: {error}", target.label, blob.label))?;
    emit(
        verb,
        if code == 0 { "read" } else { "missing" },
        target,
        blob,
        code,
    );
    Ok(())
}

async fn verify_read_on(
    session: &rpc::Session<'_>,
    blob: Blob,
    code: u8,
    hold: Option<rpc::Hold>,
) -> Result<()> {
    let mut offset = 0;
    let mut expected = vec![0; CHUNK];
    let request: bytes::Bytes = frame(0x0a, blob.name().as_bytes()).into();
    let verify = |message: &[u8]| {
        let data = data_field(message)?;
        if data.len() > CHUNK || data.len() > blob.size - offset {
            return Err(invalid("read exceeded the requested bytes").into());
        }
        let want = &mut expected[..data.len()];
        blob.fill(offset, want);
        if data != &*want {
            return Err(invalid("read returned different fixture bytes").into());
        }
        offset += data.len();
        Ok(())
    };
    let frames = match hold {
        Some(hold) => session.held_read(READ, request, hold, verify).await?,
        None => {
            session
                .call(READ, std::iter::once(request), code, verify)
                .await?
        }
    };
    if (code == 0 && offset != blob.size) || (code != 0 && frames != 0) {
        return Err(invalid("incomplete exact read or nonempty missing reply").into());
    }
    Ok(())
}

async fn write(target: Target<'_>, blob: Blob) -> Result<()> {
    let session = rpc::Session::open(target).await?;
    write_on(&session, blob, "dual-large-append")
        .await
        .map_err(|error| format!("{} {}: {error}", target.label, blob.label).into())
}

async fn write_on(session: &rpc::Session<'_>, blob: Blob, upload: &str) -> Result<()> {
    let name = format!("uploads/{upload}/{}", blob.name());
    let requests = (0..blob.size).step_by(CHUNK).map(|offset| {
        let length = CHUNK.min(blob.size - offset);
        let mut message = Vec::with_capacity(length + 128);
        if offset == 0 {
            field(&mut message, 0x0a, name.as_bytes());
        }
        integer(&mut message, 0x10, offset);
        integer(
            &mut message,
            0x18,
            usize::from(offset + length == blob.size),
        );
        message.push(0x52);
        varint(length, &mut message);
        let begin = message.len();
        message.resize(begin + length, 0);
        blob.fill(offset, &mut message[begin..]);
        rpc::envelope(&message)
    });
    let mut reply = Vec::new();
    integer(&mut reply, 0x08, blob.size);
    unary(session, WRITE, requests, |message| {
        if message != reply {
            return Err(invalid("wrong committed upload size").into());
        }
        Ok(())
    })
    .await
}

async fn unary(
    session: &rpc::Session<'_>,
    path: &str,
    requests: impl Iterator<Item = bytes::Bytes>,
    check: impl FnOnce(&[u8]) -> Result<()>,
) -> Result<()> {
    let mut check = Some(check);
    let count = session
        .call(path, requests, 0, |message| {
            check
                .take()
                .ok_or_else(|| invalid("duplicate unary result"))?(message)
        })
        .await?;
    if count != 1 {
        return Err(invalid("missing unary result").into());
    }
    Ok(())
}

async fn action(phase: Phase, target: Target<'_>, put: bool) -> Result<()> {
    let session = rpc::Session::open(target).await?;
    action_on(phase.verb(), &session, put).await
}

async fn checked_action_on(session: &rpc::Session<'_>, put: bool) -> Result<()> {
    let mut request = Vec::new();
    field(&mut request, 0x12, &ACTION.digest());
    let path = if put {
        field(&mut request, 0x1a, &action_response::encode());
        integer(&mut request, 0x28, 1);
        PUT_ACTION
    } else {
        integer(&mut request, 0x30, 1);
        GET_ACTION
    };
    unary(
        session,
        path,
        std::iter::once(rpc::envelope(&request)),
        action_response::verify,
    )
    .await
}

async fn action_on(verb: &str, session: &rpc::Session<'_>, put: bool) -> Result<()> {
    let target = session.target;
    let op = if put { "put_action" } else { "get_action" };
    checked_action_on(session, put)
        .await
        .map_err(|error| format!("{} {op}: {error}", target.label))?;
    emit(verb, op, target, ACTION, 0);
    Ok(())
}

fn disk_pin(phase: Phase, op: &str, old: &str, pin: &str, code: u8) {
    println!(
        "{{\"verb\":\"{}\",\"op\":\"{op}\",\"via\":\"owner4\",\"port\":19104,\"old_pin\":\"{old}\",\"pin\":\"{pin}\",\"code\":{code}}}",
        phase.verb()
    );
}

fn slots(blob: Blob, disk_lost: bool) -> std::ops::Range<usize> {
    if blob.label == STATIONARY.label {
        0..3
    } else {
        (if disk_lost { 4 } else { 3 })..6
    }
}

async fn verify_published(phase: Phase, pins: &[String; 6]) -> Result<()> {
    for target in ROUTERS {
        action(phase, target, false).await?;
        for blob in BLOBS {
            read(phase, target, blob, 0).await?;
        }
    }
    for blob in BLOBS {
        for slot in slots(blob, phase == Phase::DiskLoss) {
            read(phase, owner(pins, slot), blob, 0).await?;
        }
    }
    Ok(())
}

async fn verify_candidate(phase: Phase, pins: &[String; 6]) -> Result<()> {
    let old = owner(pins, LOST_SLOT);
    let pin = rpc::candidate_pin(Target { pin: None, ..old }).await?;
    if pins.contains(&pin) {
        return Err(invalid("candidate reused an enrolled owner identity").into());
    }
    let fresh = Target {
        pin: Some(&pin),
        ..old
    };
    rpc::prove_owner(fresh).await?;
    rpc::reject_retired(old).await?;
    disk_pin(phase, "candidate", &pins[LOST_SLOT], &pin, 0);
    disk_pin(phase, "wrong_pin", &pins[LOST_SLOT], &pins[LOST_SLOT], 14);
    for blob in [FILE, SIDECAR, LATE] {
        read(phase, fresh, blob, 5).await?;
    }
    Ok(())
}

pub(super) async fn run(phase: Phase, bootstrap: &Path, route: &Path) -> Result<()> {
    timeout(Duration::from_secs(32), async {
        let roster = pins::read(phase, bootstrap, route)?;
        let pins = roster.as_ref().map(|roster| &roster.pins);
        if let Some(pins) = pins {
            for i in 0..6 {
                if i != LOST_SLOT || !matches!(phase, Phase::DiskLoss | Phase::DiskCandidate) {
                    rpc::prove_owner(owner(pins, i)).await?;
                }
            }
        }
        let [a, b] = ROUTERS;
        match phase {
            Phase::Seed => {
                for blob in [FILE, SIDECAR] {
                    write(a, blob).await?;
                    emit(phase.verb(), "write", a, blob, 0);
                }
                action(phase, a, true).await?;
                action(phase, b, false).await?;
            }
            Phase::Pending => {
                let pins = pins.ok_or_else(|| invalid("missing pending roster"))?;
                action(phase, b, false).await?;
                read(phase, a, FILE, 0).await?;
                for i in 3..6 {
                    read(phase, owner(pins, i), FILE, 5).await?;
                }
                let (late, stationary) = tokio::join!(write(a, LATE), write(b, STATIONARY));
                if late.is_ok() {
                    emit(phase.verb(), "write", a, LATE, 0);
                }
                if stationary.is_ok() {
                    emit(phase.verb(), "write", b, STATIONARY, 0);
                }
                late?;
                stationary?;
                for i in 0..6 {
                    read(phase, owner(pins, i), LATE, 0).await?;
                }
            }
            Phase::Active | Phase::Cold | Phase::DiskLoss | Phase::DiskRecovered => {
                let pins = pins.ok_or_else(|| invalid("missing committed roster"))?;
                if phase == Phase::DiskRecovered {
                    let retired = roster
                        .as_ref()
                        .and_then(|roster| roster.retired.as_deref())
                        .ok_or_else(|| invalid("missing owner4 replacement lineage"))?;
                    disk_pin(phase, "replacement", retired, &pins[LOST_SLOT], 0);
                }
                verify_published(phase, pins).await?;
            }
            Phase::DiskCandidate => {
                verify_candidate(
                    phase,
                    pins.ok_or_else(|| invalid("missing candidate roster"))?,
                )
                .await?;
            }
        }
        Ok(())
    })
    .await
    .map_err(|_| format!("{} exceeded its 32-second deadline", phase.verb()))?
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn disk_loss_reads_nine_copies_and_recovery_restores_the_three_moved_copies() {
        for (blob, surviving, rebuilt) in [
            (FILE, 4..6, 3..6),
            (SIDECAR, 4..6, 3..6),
            (LATE, 4..6, 3..6),
            (STATIONARY, 0..3, 0..3),
        ] {
            assert_eq!(slots(blob, true), surviving);
            assert_eq!(slots(blob, false), rebuilt);
        }
        assert_eq!(
            BLOBS
                .into_iter()
                .map(|blob| slots(blob, true).len())
                .sum::<usize>(),
            9
        );
        assert_eq!(
            BLOBS
                .into_iter()
                .map(|blob| slots(blob, false).len())
                .sum::<usize>(),
            12
        );
    }

    #[test]
    fn large_fixture_bytes_cross_frame_and_word_boundaries() {
        let mut bytes = [0; 13];
        FILE.fill(CHUNK - 3, &mut bytes);
        let mut split = [0; 13];
        FILE.fill(CHUNK - 3, &mut split[..3]);
        FILE.fill(CHUNK, &mut split[3..]);
        assert_eq!(bytes, split);
        assert_eq!(
            bytes,
            [226, 93, 19, 67, 36, 96, 17, 21, 68, 229, 70, 153, 245]
        );
    }
}
