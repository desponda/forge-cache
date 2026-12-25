//! Bounded YAML for rendered Kubernetes manifests.

use regex::Regex;
use serde_json::{Map, Number, Value};
use std::{str::Chars, sync::LazyLock};
use yaml_rust2::{
    parser::{Event, Parser},
    scanner::TScalarStyle,
};

const MAX_BYTES: usize = 1 << 20;
const MAX_DEPTH: usize = 64;
const MAX_NODES: usize = 32_768;

/// The stream consists of Kubernetes object mappings and optional bare empty
/// documents. Lexical mode keeps scalar values as text for exact sizing.
pub(super) fn parse(input: &str, lexical: bool) -> Result<Vec<Value>, String> {
    if input.len() > MAX_BYTES {
        return Err("rendered manifest exceeds 1 MiB".into());
    }
    let mut reader = Reader {
        parser: Parser::new_from_str(input),
        lexical,
        nodes: 0,
    };
    reader.expect(Event::StreamStart)?;
    let mut documents = Vec::new();
    loop {
        match reader.next()? {
            Event::StreamEnd => return Ok(documents),
            Event::DocumentStart => {}
            _ => return Err("expected YAML document start".into()),
        }
        match reader.next()? {
            event @ Event::MappingStart(..) => documents.push(reader.value(event, 1)?),
            Event::Scalar(text, TScalarStyle::Plain, 0, None) if text.is_empty() => {
                reader.count_node()?;
            }
            _ => return Err("expected a mapping at the root of each YAML document".into()),
        }
        reader.expect(Event::DocumentEnd)?;
    }
}

struct Reader<'a> {
    parser: Parser<Chars<'a>>,
    lexical: bool,
    nodes: usize,
}

impl Reader<'_> {
    // Pull events so bounds and unsupported constructs fail immediately.
    fn next(&mut self) -> Result<Event, String> {
        self.parser
            .next_token()
            .map(|(event, _)| event)
            .map_err(|error| error.to_string())
    }

    fn expect(&mut self, expected: Event) -> Result<(), String> {
        if self.next()? != expected {
            return Err(format!("expected YAML {expected:?}"));
        }
        Ok(())
    }

    fn count_node(&mut self) -> Result<(), String> {
        self.nodes += 1;
        if self.nodes > MAX_NODES {
            return Err("rendered manifest has too many YAML nodes".into());
        }
        Ok(())
    }

    fn value(&mut self, event: Event, depth: usize) -> Result<Value, String> {
        self.count_node()?;
        match event {
            Event::Scalar(text, style, 0, None) => {
                if self.lexical || style != TScalarStyle::Plain {
                    Ok(Value::String(text))
                } else {
                    plain(text)
                }
            }
            Event::MappingStart(0, None) if depth <= MAX_DEPTH => self.mapping(depth),
            Event::SequenceStart(0, None) if depth <= MAX_DEPTH => self.sequence(depth),
            Event::MappingStart(0, None) | Event::SequenceStart(0, None) => {
                Err("rendered manifest YAML nesting exceeds 64 levels".into())
            }
            Event::Alias(_)
            | Event::Scalar(..)
            | Event::MappingStart(..)
            | Event::SequenceStart(..) => {
                Err("YAML aliases, anchors and tags are unsupported".into())
            }
            _ => Err("expected a YAML value".into()),
        }
    }

    fn mapping(&mut self, depth: usize) -> Result<Value, String> {
        let mut map = Map::new();
        loop {
            let key = match self.next()? {
                Event::MappingEnd => return Ok(Value::Object(map)),
                Event::Scalar(key, style, 0, None) => {
                    if style == TScalarStyle::Plain && (key.is_empty() || key == "<<") {
                        return Err("YAML empty and merge keys are unsupported".into());
                    }
                    key
                }
                _ => return Err("expected an untagged YAML scalar mapping key".into()),
            };
            self.count_node()?;
            if map.contains_key(&key) {
                return Err("duplicate YAML mapping key".into());
            }
            let event = self.next()?;
            map.insert(key, self.value(event, depth + 1)?);
        }
    }

    fn sequence(&mut self, depth: usize) -> Result<Value, String> {
        let mut items = Vec::new();
        loop {
            let event = self.next()?;
            if event == Event::SequenceEnd {
                return Ok(Value::Array(items));
            }
            items.push(self.value(event, depth + 1)?);
        }
    }
}

// Match the YAML 1.1 forms PyYAML resolves in rendered Helm manifests.
// Resource quantities use lexical mode and never pass through a float.
static INTEGER: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\A[-+]?(?:0|[1-9][0-9_]*|0[0-7_]+|0b[01_]+|0x[0-9a-fA-F_]+)\z").unwrap()
});
static DECIMAL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"\A(?:[-+]?[0-9][0-9_]*\.[0-9_]*|\.[0-9][0-9_]*)(?:[eE][-+][0-9]+)?\z").unwrap()
});

fn plain(text: String) -> Result<Value, String> {
    match text.as_str() {
        "true" | "True" | "TRUE" | "yes" | "Yes" | "YES" | "on" | "On" | "ON" => {
            return Ok(Value::Bool(true));
        }
        "false" | "False" | "FALSE" | "no" | "No" | "NO" | "off" | "Off" | "OFF" => {
            return Ok(Value::Bool(false));
        }
        "" | "~" | "null" | "Null" | "NULL" => return Ok(Value::Null),
        _ => {}
    }
    if INTEGER.is_match(&text) {
        return integer(&text).map(Value::Number);
    }
    let unsigned = text.strip_prefix(['+', '-']).unwrap_or(&text);
    if matches!(unsigned, ".inf" | ".Inf" | ".INF")
        || matches!(text.as_str(), ".nan" | ".NaN" | ".NAN")
    {
        return Err("non-finite YAML decimal is unsupported".into());
    }
    if DECIMAL.is_match(&text) {
        return text
            .replace('_', "")
            .parse::<f64>()
            .ok()
            .and_then(Number::from_f64)
            .map(Value::Number)
            .ok_or_else(|| "YAML decimal is outside the finite range".into());
    }
    Ok(Value::String(text))
}

fn integer(text: &str) -> Result<Number, String> {
    let clean = text.replace('_', "");
    let unsigned = clean.strip_prefix(['+', '-']).unwrap_or(&clean);
    let (digits, radix) = if let Some(digits) = unsigned.strip_prefix("0x") {
        (digits, 16)
    } else if let Some(digits) = unsigned.strip_prefix("0b") {
        (digits, 2)
    } else if unsigned.starts_with('0') {
        (unsigned, 8)
    } else {
        (unsigned, 10)
    };
    let outside = || "YAML integer is outside the JSON integer range".to_owned();
    let magnitude = u64::from_str_radix(digits, radix).map_err(|_| outside())?;
    if clean.starts_with('-') {
        i64::try_from(-i128::from(magnitude))
            .map(Number::from)
            .map_err(|_| outside())
    } else {
        Ok(Number::from(magnitude))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn helm_documents_support_empty_documents_flows_and_block_scalars() {
        let raw = concat!(
            "---\n# no object\n---\nkind: Service\nclusterIP: None\n",
            "labels: {\"app.kubernetes.io/name\": forge-cache}\n",
            "---\nkind: StatefulSet\nreplicas: 1\nenv:\n",
            "- {name: FORGE_MAX_BYTES, value: '1024'}\n",
            "args:\n- |\n  test -s \"$1\"\n  echo ready\n",
            "- /data\n...\n---\n"
        );
        let docs = parse(raw, false).unwrap();
        assert_eq!(
            docs,
            [
                json!({"kind":"Service", "clusterIP":"None", "labels":{"app.kubernetes.io/name":"forge-cache"}}),
                json!({"kind":"StatefulSet", "replicas":1,"env":[{"name":"FORGE_MAX_BYTES","value":"1024"}],"args":["test -s \"$1\"\necho ready\n","/data"]}),
            ]
        );
        assert!(parse("# comments only\n", true).unwrap().is_empty());
        assert!(parse("---\n...\n---\n", false).unwrap().is_empty());
    }

    #[test]
    fn lexical_mode_preserves_quantities_and_implicit_values() {
        let docs = parse(
            "memory: 0.000000000000000001Gi\ncpu: +.250\ncount: 0012\nflag: false\nmissing:\nnullish: ~\n",
            true,
        ).unwrap();
        assert_eq!(
            docs,
            [json!({
                "memory":"0.000000000000000001Gi", "cpu":"+.250", "count":"0012",
                "flag":"false", "missing":"", "nullish":"~"
            })]
        );
    }

    #[test]
    fn typed_mode_resolves_plain_values_and_preserves_string_keys() {
        let raw = concat!(
            "null: [null, NULL, ~, 'null']\nflags: [true, Yes, OFF, 'true', \"false\"]\n",
            "ints: [0, +5, -5, 0012, 0x0f, 0b101, -9223372036854775808, 18446744073709551615]\n",
            "floats: [1.25, -1.25, .5, 1., 2.5e+1, 1e3, '1.25']\n",
            "3: three\nyes: yes\nmissing:\n",
        );
        assert_eq!(
            parse(raw, false).unwrap(),
            [json!({
                "null":[null, null, null, "null"], "flags":[true, true, false, "true", "false"],
                "ints":[0, 5, -5, 10, 15, 5, i64::MIN, u64::MAX],
                "floats":[1.25, -1.25, 0.5, 1.0, 25.0, "1e3", "1.25"],
                "3":"three", "yes":true, "missing":null
            })]
        );
        for text in [
            "-9223372036854775809",
            "18446744073709551616",
            ".NaN",
            "-.inf",
            "1.0e+999",
        ] {
            assert!(parse(&format!("a: {text}"), false).is_err(), "{text}");
        }
    }

    #[test]
    fn ambiguous_shapes_and_unsupported_yaml_fail_closed() {
        for raw in [
            "a: 1\n'a': 2\n",
            "a: {b: 1, b: 2}\n",
            "a: &value 1\nb: *value\n",
            "a: *missing\n",
            "a: &seq [1, 2]\n",
            "a: !!str 1\n",
            "a: !thing {}\n",
            "<<: {a: b}\n",
            "? [a, b]\n: c\n",
            "---\n[kind, Service]\n",
            "kind: Service\n---\nnull\n",
            "--- \"\"\n",
        ] {
            for lexical in [true, false] {
                assert!(parse(raw, lexical).is_err(), "accepted {raw:?}");
            }
        }
        assert_eq!(
            parse("'<<': literal\n", false).unwrap(),
            [json!({"<<":"literal"})]
        );
    }

    #[test]
    fn stream_bounds_apply_to_bytes_depth_and_nodes() {
        let large = format!("x: {}", "é".repeat(MAX_BYTES / 2));
        assert!(parse(&large, true).unwrap_err().contains("1 MiB"));
        let nested = |n| format!("x: {}0{}", "[".repeat(n), "]".repeat(n));
        assert!(parse(&nested(MAX_DEPTH - 1), true).is_ok());
        assert!(
            parse(&nested(MAX_DEPTH), true)
                .unwrap_err()
                .contains("nesting")
        );
        assert!(
            parse(&"---\n".repeat(MAX_NODES + 1), true)
                .unwrap_err()
                .contains("nodes")
        );
    }
}
