//! Reject duplicate decoded object keys in bounded, already-framed JSON.
//! The token walk follows the existing Bazel example's evidence parser.
use serde_json::{Deserializer, Value};
use std::collections::BTreeSet;

pub(super) fn unique(mut text: &str) -> Result<(), &'static str> {
    value(&mut text, 0)
}

fn take(text: &mut &str, token: char) -> bool {
    if let Some(rest) = text.trim_start().strip_prefix(token) {
        *text = rest;
        true
    } else {
        false
    }
}

fn require(text: &mut &str, token: char) -> Result<(), &'static str> {
    take(text, token)
        .then_some(())
        .ok_or("invalid JSON separator")
}

fn value(text: &mut &str, depth: usize) -> Result<(), &'static str> {
    if depth > 64 {
        return Err("JSON nesting exceeds 64");
    }
    if take(text, '{') {
        let mut keys = BTreeSet::new();
        if !take(text, '}') {
            loop {
                let mut stream = Deserializer::from_str(text).into_iter::<String>();
                let key = stream
                    .next()
                    .ok_or("missing JSON key")?
                    .map_err(|_| "invalid JSON key")?;
                *text = &text[stream.byte_offset()..];
                if !keys.insert(key) {
                    return Err("duplicate JSON field");
                }
                require(text, ':')?;
                value(text, depth + 1)?;
                if take(text, '}') {
                    break;
                }
                require(text, ',')?;
            }
        }
    } else if take(text, '[') {
        if !take(text, ']') {
            loop {
                value(text, depth + 1)?;
                if take(text, ']') {
                    break;
                }
                require(text, ',')?;
            }
        }
    } else {
        let mut stream = Deserializer::from_str(text).into_iter::<Value>();
        stream
            .next()
            .ok_or("missing JSON value")?
            .map_err(|_| "invalid JSON value")?;
        *text = &text[stream.byte_offset()..];
    }
    Ok(())
}
