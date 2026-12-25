use super::{Read, Result, Value, check};

#[path = "../support/evidence_json.rs"]
mod evidence;
pub(super) use evidence::{MAX_JSON, parse};

pub(super) fn read(input: impl Read) -> Result<Value> {
    let mut bytes = Vec::new();
    input.take((MAX_JSON + 1) as u64).read_to_end(&mut bytes)?;
    check(bytes.len() <= MAX_JSON, "JSON input exceeds 1 MiB")?;
    parse(std::str::from_utf8(&bytes)?)
}
