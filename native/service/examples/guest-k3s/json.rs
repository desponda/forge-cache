//! Decode one bounded evidence document without silently overwriting keys.

use super::{MAX_JSON, Read, Result, Value, check};
use serde_json::{Deserializer, Map};

const MAX_DEPTH: usize = 64;

pub(super) fn read(input: impl Read) -> Result<Value> {
    let mut bytes = Vec::new();
    input.take((MAX_JSON + 1) as u64).read_to_end(&mut bytes)?;
    check(bytes.len() <= MAX_JSON, "JSON input exceeds 1 MiB")?;
    parse(std::str::from_utf8(&bytes)?)
}

pub(super) fn parse(mut input: &str) -> Result<Value> {
    check(input.len() <= MAX_JSON, "JSON input exceeds 1 MiB")?;
    let value = value(&mut input, 0)?;
    check(space(input).is_empty(), "expected exactly one JSON value")?;
    Ok(value)
}

fn space(input: &str) -> &str {
    input.trim_start_matches([' ', '\t', '\r', '\n'])
}

fn take(input: &mut &str, token: char) -> bool {
    let Some(rest) = space(input).strip_prefix(token) else {
        return false;
    };
    *input = rest;
    true
}

// Let serde_json decode strings and scalars. Walk the containers here
// because deserializing them directly as Values discards duplicate keys.
fn value(input: &mut &str, depth: usize) -> Result<Value> {
    check(depth <= MAX_DEPTH, "JSON nesting exceeds 64")?;
    if take(input, '{') {
        let mut fields = Map::new();
        if !take(input, '}') {
            loop {
                let mut keys = Deserializer::from_str(input).into_iter::<String>();
                let key = keys.next().ok_or("missing JSON object key")??;
                *input = &input[keys.byte_offset()..];
                check(take(input, ':'), "missing JSON field separator")?;
                check(!fields.contains_key(&key), "duplicate JSON field")?;
                fields.insert(key, value(input, depth + 1)?);
                if take(input, '}') {
                    break;
                }
                check(take(input, ','), "missing JSON object separator")?;
            }
        }
        return Ok(Value::Object(fields));
    }
    if take(input, '[') {
        let mut items = Vec::new();
        if !take(input, ']') {
            loop {
                items.push(value(input, depth + 1)?);
                if take(input, ']') {
                    break;
                }
                check(take(input, ','), "missing JSON array separator")?;
            }
        }
        return Ok(Value::Array(items));
    }
    let mut values = Deserializer::from_str(input).into_iter::<Value>();
    let scalar = values.next().ok_or("missing JSON value")??;
    *input = &input[values.byte_offset()..];
    Ok(scalar)
}
