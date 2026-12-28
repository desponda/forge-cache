//! Bounded JSON tree with duplicate members refused at every depth.
use serde::de::{self, DeserializeSeed, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value};
use std::{cell::Cell, fmt};

const NODES: usize = 240_000;
const DEPTH: usize = 32;
const KEY_BYTES: usize = 256;
const TEXT_BYTES: usize = 16 * 1024;
const MEMBERS: usize = 256;
const ELEMENTS: usize = 1024;

#[derive(Clone, Copy)]
struct Tree<'a> {
    left: &'a Cell<usize>,
    depth: usize,
}

impl<'de> DeserializeSeed<'de> for Tree<'_> {
    type Value = Value;

    fn deserialize<D: de::Deserializer<'de>>(self, d: D) -> Result<Value, D::Error> {
        if self.depth >= DEPTH || self.left.get() == 0 {
            return Err(de::Error::custom("JSON depth or node budget"));
        }
        self.left.set(self.left.get() - 1);
        d.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Tree<'_> {
    type Value = Value;
    fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("bounded JSON")
    }
    fn visit_unit<E: de::Error>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
    fn visit_bool<E: de::Error>(self, value: bool) -> Result<Value, E> {
        Ok(value.into())
    }
    fn visit_u64<E: de::Error>(self, value: u64) -> Result<Value, E> {
        Ok(value.into())
    }
    fn visit_i64<E: de::Error>(self, value: i64) -> Result<Value, E> {
        Ok(value.into())
    }
    fn visit_f64<E: de::Error>(self, value: f64) -> Result<Value, E> {
        serde_json::Number::from_f64(value)
            .map(Value::Number)
            .ok_or_else(|| E::custom("nonfinite JSON number"))
    }
    fn visit_str<E: de::Error>(self, value: &str) -> Result<Value, E> {
        if value.len() > TEXT_BYTES {
            return Err(E::custom("JSON text limit"));
        }
        Ok(value.into())
    }
    fn visit_seq<A: SeqAccess<'de>>(self, mut input: A) -> Result<Value, A::Error> {
        let mut list = Vec::new();
        let child = Self {
            depth: self.depth + 1,
            ..self
        };
        while let Some(value) = input.next_element_seed(child)? {
            if list.len() == ELEMENTS {
                return Err(de::Error::custom("JSON array limit"));
            }
            list.push(value);
        }
        Ok(Value::Array(list))
    }
    fn visit_map<A: MapAccess<'de>>(self, mut input: A) -> Result<Value, A::Error> {
        let mut fields = Map::new();
        let child = Self {
            depth: self.depth + 1,
            ..self
        };
        while let Some(key) = input.next_key::<String>()? {
            if key.len() > KEY_BYTES || fields.len() == MEMBERS || fields.contains_key(&key) {
                return Err(de::Error::custom("duplicate or oversized JSON object"));
            }
            fields.insert(key, input.next_value_seed(child)?);
        }
        Ok(Value::Object(fields))
    }
}

pub(super) fn parse(bytes: &[u8]) -> Result<Value, serde_json::Error> {
    let mut parser = serde_json::Deserializer::from_slice(bytes);
    let value = Tree {
        left: &Cell::new(NODES),
        depth: 0,
    }
    .deserialize(&mut parser)?;
    parser.end()?;
    Ok(value)
}
