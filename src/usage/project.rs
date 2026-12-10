//! Parse a transcript line into only the fields a usage parser reads
//! (`selectFields`), so tool payloads and message text are skipped, not built.
use serde::de::{DeserializeSeed, Deserializer, IgnoredAny, MapAccess, SeqAccess, Visitor};
use serde_json::{Map, Value};
use std::fmt;

/// The fields kept from a JSON object: `All` keeps a value whole.
pub(crate) enum Select {
    All,
    Fields(&'static [(&'static str, Select)]),
}

/// `JSON.parse` of the line, keeping the selected fields. `None` when the line is not JSON.
pub(crate) fn project(line: &str, select: &'static Select) -> Option<Value> {
    let mut deserializer = serde_json::Deserializer::from_str(line);
    let value = Projector(select).deserialize(&mut deserializer).ok()?;
    deserializer.end().ok()?;
    Some(value)
}

struct Projector(&'static Select);

impl<'de> DeserializeSeed<'de> for Projector {
    type Value = Value;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Value, D::Error> {
        match self.0 {
            Select::All => serde::Deserialize::deserialize(deserializer),
            Select::Fields(fields) => deserializer.deserialize_any(FieldsVisitor(fields)),
        }
    }
}

struct FieldsVisitor(&'static [(&'static str, Select)]);

impl<'de> Visitor<'de> for FieldsVisitor {
    type Value = Value;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a JSON value")
    }

    fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Value, A::Error> {
        let mut kept = Map::new();
        while let Some(index) = map.next_key_seed(KeySeed(self.0))? {
            match index {
                Some(index) => {
                    let (name, select) = &self.0[index];
                    let value = map.next_value_seed(Projector(select))?;
                    kept.insert((*name).to_owned(), value);
                }
                None => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        Ok(Value::Object(kept))
    }

    // Array elements have no field names, so a selection keeps none of them.
    fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Value, A::Error> {
        while seq.next_element::<IgnoredAny>()?.is_some() {}
        Ok(Value::Array(Vec::new()))
    }

    fn visit_bool<E>(self, v: bool) -> Result<Value, E> {
        Ok(Value::Bool(v))
    }

    fn visit_i64<E>(self, v: i64) -> Result<Value, E> {
        Ok(v.into())
    }

    fn visit_u64<E>(self, v: u64) -> Result<Value, E> {
        Ok(v.into())
    }

    fn visit_f64<E>(self, v: f64) -> Result<Value, E> {
        Ok(serde_json::Number::from_f64(v).map_or(Value::Null, Value::Number))
    }

    fn visit_str<E>(self, v: &str) -> Result<Value, E> {
        Ok(Value::String(v.to_owned()))
    }

    fn visit_unit<E>(self) -> Result<Value, E> {
        Ok(Value::Null)
    }
}

struct KeySeed(&'static [(&'static str, Select)]);

impl<'de> DeserializeSeed<'de> for KeySeed {
    type Value = Option<usize>;

    fn deserialize<D: Deserializer<'de>>(self, deserializer: D) -> Result<Self::Value, D::Error> {
        deserializer.deserialize_str(self)
    }
}

impl<'de> Visitor<'de> for KeySeed {
    type Value = Option<usize>;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("an object key")
    }

    fn visit_str<E>(self, key: &str) -> Result<Self::Value, E> {
        Ok(self.0.iter().position(|(name, _)| *name == key))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    static SELECT: Select = Select::Fields(&[
        ("type", Select::All),
        (
            "message",
            Select::Fields(&[("id", Select::All), ("usage", Select::All)]),
        ),
    ]);

    #[test]
    fn keeps_only_the_selected_fields() {
        let line = r#"{"type":"assistant","message":{"id":"m","content":[{"text":"big"}],"usage":{"input_tokens":3}},"extra":{"a":[1,2]},"type":"assistant"}"#;
        assert_eq!(
            project(line, &SELECT),
            Some(json!({"type":"assistant","message":{"id":"m","usage":{"input_tokens":3}}}))
        );
        assert_eq!(
            project(r#"{"message":"text"}"#, &SELECT),
            Some(json!({"message":"text"}))
        );
        assert_eq!(project(r#"{"type":"a"} trailing"#, &SELECT), None);
        assert_eq!(project("[1,2]", &SELECT), Some(json!([])));
    }
}
