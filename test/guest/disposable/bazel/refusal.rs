//! Fixture-only checker for Bazel 7.6.1 remote_grpc_log and console summaries.
//! The summary names uploads. Only the corresponding RPC record proves status.
use std::{collections::BTreeSet, fs::File, io::Read, path::Path, str};

const LIMIT: u64 = 1 << 20;
type Result<T> = std::result::Result<T, &'static str>;
type Blob<'a> = (&'a str, u64);

fn read(path: &Path) -> Result<Vec<u8>> {
    let meta = path.symlink_metadata().map_err(|_| "missing evidence")?;
    if !meta.is_file() || meta.len() > LIMIT {
        return Err("expected bounded regular evidence");
    }
    let mut bytes = Vec::new();
    File::open(path)
        .and_then(|file| file.take(LIMIT + 1).read_to_end(&mut bytes))
        .map_err(|_| "cannot read evidence")?;
    if bytes.len() as u64 > LIMIT {
        return Err("evidence grew beyond its bound");
    }
    Ok(bytes)
}

fn blob(text: &str) -> Result<Blob<'_>> {
    let (hash, size) = text.split_once('/').ok_or("missing digest size")?;
    if hash.len() != 64
        || !hash.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        || size.starts_with('0')
        || !size.bytes().all(|b| b.is_ascii_digit())
    {
        return Err("noncanonical digest");
    }
    Ok((hash, size.parse().map_err(|_| "invalid digest size")?))
}

fn summary(text: &str) -> Result<BTreeSet<Blob<'_>>> {
    let mut count = None;
    let mut rows = BTreeSet::new();
    if !text.ends_with('\n') {
        return Err("unterminated console log");
    }
    for line in text.lines() {
        let line = line.trim_start_matches([' ', '\t']);
        if let Some(n) = count.filter(|&n| rows.len() < n) {
            let raw = line
                .strip_prefix("java.io.IOException: Error while uploading artifact with digest '")
                .and_then(|rest| rest.strip_suffix('\''))
                .ok_or("expected one upload per summary row")?;
            let row = blob(raw)?;
            if !rows.insert(row)
                || rows.iter().filter(|item| item.0 == row.0).count() != 1
                || n > 16
            {
                return Err("duplicate or oversized upload summary");
            }
        } else if let Some(header) = line.strip_prefix("WARNING: Remote Cache: ") {
            let length = header
                .strip_suffix(" errors during bulk transfer:")
                .or_else(|| header.strip_suffix(" error during bulk transfer:"))
                .ok_or("unexpected remote cache warning")?;
            let n = length
                .parse::<usize>()
                .map_err(|_| "invalid summary count")?;
            if count.is_some() || !(1..=16).contains(&n) || n.to_string() != length {
                return Err("ambiguous upload summary");
            }
            count = Some(n);
        } else if line.contains("Exception")
            || line.contains("Caused by:")
            || line.contains("Error:")
            || line.starts_with("WARNING:")
            || line.starts_with("ERROR:")
        {
            return Err("unexpected console diagnostic");
        }
    }
    if count != Some(rows.len()) || rows.is_empty() {
        return Err("incomplete upload summary");
    }
    Ok(rows)
}

fn varint(input: &mut &[u8]) -> Result<u64> {
    let mut value = 0;
    for shift in (0..=63).step_by(7) {
        let (&b, tail) = input.split_first().ok_or("truncated varint")?;
        *input = tail;
        if shift == 63 && b > 1 {
            return Err("overflowing varint");
        }
        value |= u64::from(b & 127) << shift;
        if b < 128 {
            if shift != 0 && b == 0 {
                return Err("noncanonical varint");
            }
            return Ok(value);
        }
    }
    Err("unterminated varint")
}

fn delimited<'a>(input: &mut &'a [u8]) -> Result<&'a [u8]> {
    let size = usize::try_from(varint(input)?).map_err(|_| "oversized field")?;
    let (bytes, tail) = input.split_at_checked(size).ok_or("truncated field")?;
    *input = tail;
    Ok(bytes)
}

// Pinned LogEntry envelope, Status, RpcCallDetails and WriteDetails use
// only varint and length-delimited fields at the levels inspected here.
fn collect<'a, const N: usize>(
    mut input: &'a [u8],
) -> Result<([Option<&'a [u8]>; N], [Option<u64>; N])> {
    let (mut bytes, mut ints) = ([None; N], [None; N]);
    while !input.is_empty() {
        let tag = varint(&mut input)?;
        let field = usize::try_from(tag >> 3).map_err(|_| "invalid field number")?;
        if field == 0 || field >= N || bytes[field].is_some() || ints[field].is_some() {
            return Err("unknown or repeated field");
        }
        match tag & 7 {
            0 => ints[field] = Some(varint(&mut input)?),
            2 => bytes[field] = Some(delimited(&mut input)?),
            _ => return Err("unexpected wire type"),
        }
    }
    Ok((bytes, ints))
}

fn refused_writes(mut rpc: &[u8]) -> Result<BTreeSet<Blob<'_>>> {
    let mut failed = BTreeSet::new();
    let mut seen = BTreeSet::new();
    let mut records = 0;
    while !rpc.is_empty() {
        records += 1;
        if records > 1024 {
            return Err("too many RPC records");
        }
        let (entry, tags) = collect::<7>(delimited(&mut rpc)?)?;
        if tags.iter().any(Option::is_some) {
            return Err("invalid RPC envelope");
        }
        let method = entry[3].ok_or("missing method")?;
        let (status, codes) = collect::<4>(entry[2].ok_or("missing RPC status")?)?;
        if status[1].is_some() || codes[2].is_some() || codes[3].is_some() {
            return Err("invalid status fields");
        }
        if method != b"google.bytestream.ByteStream/Write" {
            continue;
        }
        let code = codes[1].unwrap_or(0);
        let (details, detail_ints) = collect::<15>(entry[4].ok_or("missing RPC details")?)?;
        if detail_ints.iter().any(Option::is_some) || details.iter().flatten().count() != 1 {
            return Err("ambiguous RPC details");
        }
        let (write, counts) = collect::<7>(details[6].ok_or("missing Write details")?)?;
        let resource = str::from_utf8(write[1].ok_or("missing upload resource")?)
            .map_err(|_| "invalid resource text")?;
        let mut parts = resource.splitn(4, '/');
        if parts.next() != Some("uploads")
            || !parts.next().is_some_and(|id| {
                id.len() == 36
                    && id.bytes().enumerate().all(|(i, b)| {
                        if [8, 13, 18, 23].contains(&i) {
                            b == b'-'
                        } else {
                            matches!(b, b'0'..=b'9' | b'a'..=b'f')
                        }
                    })
            })
            || parts.next() != Some("blobs")
        {
            return Err("unexpected upload resource");
        }
        let row = blob(parts.next().ok_or("missing upload digest")?)?;
        if counts[2] != Some(1)
            || counts[3] != Some(row.1)
            || !seen.insert(row.0)
            || seen.len() > 32
        {
            return Err("ambiguous or incomplete upload RPC");
        }
        match code {
            0 if write[4].is_some() => {}
            14 if status[2] == Some(b"owner unavailable")
                && status[3].is_none()
                && write[4].is_none()
                && u8::from_str_radix(&row.0[..2], 16).unwrap() % 2 == 0 =>
            {
                failed.insert(row);
            }
            _ => return Err("upload did not end with exact success or owner UNAVAILABLE"),
        }
    }
    Ok(failed)
}

fn verify(console: &str, rpc: &[u8], affected: Blob<'_>) -> Result<usize> {
    let reported = summary(console)?;
    let proved = refused_writes(rpc)?;
    if !reported.contains(&affected) || reported != proved {
        return Err("upload summary does not match per-RPC owner refusals");
    }
    Ok(proved.len())
}

fn run() -> Result<()> {
    let args: Vec<_> = std::env::args_os().skip(1).collect();
    let [console, rpc, expected] = args.as_slice() else {
        return Err("usage: refusal-proof CONSOLE_LOG GRPC_LOG AFFECTED_HASH/SIZE");
    };
    let console = read(Path::new(console))?;
    let rpc = read(Path::new(rpc))?;
    let affected = blob(expected.to_str().ok_or("invalid affected digest")?)?;
    let count = verify(
        str::from_utf8(&console).map_err(|_| "invalid console text")?,
        &rpc,
        affected,
    )?;
    println!("{count}");
    Ok(())
}

fn main() {
    if let Err(error) = run() {
        eprintln!("Bazel refusal proof: {error}");
        std::process::exit(1);
    }
}

#[cfg(test)]
#[path = "refusal/tests.rs"]
mod tests;
