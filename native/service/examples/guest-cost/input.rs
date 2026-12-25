use serde_json::{Deserializer, Map, Value};
use std::{
    ffi::OsStr,
    fs::{self, File},
    io::{self, Read},
    path::Path,
};

const MAX_BYTES: u64 = 1 << 20;
const MAX_DEPTH: usize = 12;

pub(super) fn invalid(reason: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, reason.into())
}

pub(super) fn require(condition: bool, reason: &str) -> io::Result<()> {
    if !condition {
        return Err(invalid(reason));
    }
    Ok(())
}

pub(super) fn number(record: &Value, key: &str) -> io::Result<u64> {
    record[key]
        .as_u64()
        .ok_or_else(|| invalid(format!("expected an unsigned integer for {key}")))
}

pub(super) fn text<'a>(record: &'a Value, key: &str) -> io::Result<&'a str> {
    record[key]
        .as_str()
        .ok_or_else(|| invalid(format!("expected a string for {key}")))
}

pub(super) fn label<'a>(record: &'a Value, key: &str) -> io::Result<&'a str> {
    let value = text(record, key)?;
    require(
        (1..=64).contains(&value.len())
            && value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"-_.".contains(&byte)),
        "invalid phase or device label",
    )?;
    Ok(value)
}

pub(super) fn list<'a>(record: &'a Value, key: &str, limit: usize) -> io::Result<&'a [Value]> {
    let values = record[key]
        .as_array()
        .ok_or_else(|| invalid(format!("expected an array for {key}")))?;
    if values.len() > limit {
        return Err(invalid(format!("too many {key} entries")));
    }
    Ok(values)
}

pub(super) fn byte_sum(mut values: impl Iterator<Item = u64>) -> io::Result<u64> {
    values
        .try_fold(0u64, |sum, value| sum.checked_add(value))
        .ok_or_else(|| invalid("counter sum overflows u64"))
}

fn space(text: &str) -> &str {
    text.trim_start_matches([' ', '\t', '\r', '\n'])
}

fn take(input: &mut &str, wanted: char) -> bool {
    let Some(rest) = space(input).strip_prefix(wanted) else {
        return false;
    };
    *input = rest;
    true
}

// serde_json validates scalar syntax. Walk containers separately because
// serde_json::Value alone silently overwrites duplicate object fields.
fn value(input: &mut &str, depth: usize) -> io::Result<Value> {
    require(depth <= MAX_DEPTH, "manifest JSON is nested too deeply")?;
    if take(input, '{') {
        let mut object = Map::new();
        if !take(input, '}') {
            loop {
                let mut key = Deserializer::from_str(space(input)).into_iter::<String>();
                let name = key.next().ok_or_else(|| invalid("missing JSON key"))??;
                *input = &space(input)[key.byte_offset()..];
                require(take(input, ':'), "missing JSON field separator")?;
                let entry = value(input, depth + 1)?;
                require(object.insert(name, entry).is_none(), "duplicate JSON field")?;
                if take(input, '}') {
                    break;
                }
                require(take(input, ','), "missing JSON object separator")?;
            }
        }
        return Ok(Value::Object(object));
    }
    if take(input, '[') {
        let mut array = Vec::new();
        if !take(input, ']') {
            loop {
                array.push(value(input, depth + 1)?);
                if take(input, ']') {
                    break;
                }
                require(take(input, ','), "missing JSON array separator")?;
            }
        }
        return Ok(Value::Array(array));
    }
    let mut scalar = Deserializer::from_str(space(input)).into_iter::<Value>();
    let result = scalar
        .next()
        .ok_or_else(|| invalid("missing JSON value"))??;
    *input = &space(input)[scalar.byte_offset()..];
    Ok(result)
}

pub(super) fn parse(reader: impl Read) -> io::Result<Value> {
    let mut report = String::new();
    reader.take(MAX_BYTES + 1).read_to_string(&mut report)?;
    require(report.len() as u64 <= MAX_BYTES, "manifest exceeds 1 MiB")?;
    let mut rest = report.as_str();
    let result = value(&mut rest, 0)?;
    require(space(rest).is_empty(), "expected exactly one JSON document")?;
    Ok(result)
}

pub(super) fn read(path: &OsStr) -> io::Result<Value> {
    if path == "-" {
        return parse(io::stdin().lock());
    }
    let path = Path::new(path);
    let result = || {
        require(
            fs::symlink_metadata(path)?.is_file(),
            "expected a regular manifest file",
        )?;
        parse(File::open(path)?)
    };
    result().map_err(|err: io::Error| invalid(format!("{}: {err}", path.display())))
}
