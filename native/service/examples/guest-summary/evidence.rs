use super::{invalid, require};
use serde_json::{Deserializer, Map, Value};
use std::io;

fn whitespace(input: &str) -> &str {
    input.trim_start_matches([' ', '\t', '\r', '\n'])
}

fn take(input: &mut &str, wanted: char) -> bool {
    let Some(rest) = whitespace(input).strip_prefix(wanted) else {
        return false;
    };
    *input = rest;
    true
}

fn scalar(input: &mut &str) -> io::Result<Value> {
    // The caller walks all containers so duplicate keys cannot disappear
    // into serde_json's ordinary map representation.
    require(
        !whitespace(input).starts_with(['{', '[']),
        "expected a JSON scalar",
    )?;
    let mut decoder = Deserializer::from_str(input).into_iter::<Value>();
    let value = decoder
        .next()
        .ok_or_else(|| invalid("missing JSON value"))??;
    *input = &input[decoder.byte_offset()..];
    Ok(value)
}

fn value(input: &mut &str, depth: usize) -> io::Result<Value> {
    require(depth <= 12, "report JSON is nested too deeply")?;
    if take(input, '{') {
        let mut fields = Map::new();
        if !take(input, '}') {
            loop {
                let Value::String(key) = scalar(input)? else {
                    return Err(invalid("expected a JSON object key"));
                };
                require(take(input, ':'), "missing JSON field separator")?;
                let entry = value(input, depth + 1)?;
                require(fields.insert(key, entry).is_none(), "duplicate JSON field")?;
                if take(input, '}') {
                    break;
                }
                require(take(input, ','), "missing JSON object separator")?;
            }
        }
        return Ok(Value::Object(fields));
    }
    if take(input, '[') {
        let mut values = Vec::new();
        if !take(input, ']') {
            loop {
                values.push(value(input, depth + 1)?);
                if take(input, ']') {
                    break;
                }
                require(take(input, ','), "missing JSON array separator")?;
            }
        }
        return Ok(Value::Array(values));
    }
    scalar(input)
}

pub(super) fn document(mut input: &str) -> io::Result<Value> {
    let row = value(&mut input, 0)?;
    require(
        whitespace(input).is_empty(),
        "expected exactly one JSON record",
    )?;
    Ok(row)
}
