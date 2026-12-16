//! Host namespaces share their opaque JSON independently. Updating a small
//! permission record never clones an unrelated imported transcript.
#[path = "pinned_text.rs"]
mod pinned_text;
use crate::records::Record;
pub use pinned_text::PinnedText;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::Value;
use std::collections::BTreeMap;
use std::{borrow::Cow, io};

#[derive(Clone, Debug)]
pub enum NamespaceRecord {
    Json(Record<Value>),
    Pinned(PinnedText),
}
impl From<Value> for NamespaceRecord {
    fn from(v: Value) -> Self {
        Self::Json(v.into())
    }
}
impl NamespaceRecord {
    pub fn ptr_eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Json(a), Self::Json(b)) => a.ptr_eq(b),
            (Self::Pinned(a), Self::Pinned(b)) => a.ptr_eq(b),
            _ => false,
        }
    }
    fn equals_json(&self, value: &Value) -> bool {
        match self {
            Self::Json(v) => **v == *value,
            Self::Pinned(p) => value.as_str().is_some_and(|s| p.matches(s)),
        }
    }
}
impl PartialEq for NamespaceRecord {
    fn eq(&self, other: &Self) -> bool {
        match (self, other) {
            (Self::Json(a), Self::Json(b)) => a == b,
            (Self::Pinned(a), Self::Pinned(b)) => a == b,
            (Self::Json(a), b) | (b, Self::Json(a)) => b.equals_json(a),
        }
    }
}
impl Serialize for NamespaceRecord {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Json(v) => v.serialize(s),
            Self::Pinned(p) => s.serialize_str(&p.read().map_err(serde::ser::Error::custom)?),
        }
    }
}
impl<'de> Deserialize<'de> for NamespaceRecord {
    fn deserialize<D: Deserializer<'de>>(d: D) -> Result<Self, D::Error> {
        Value::deserialize(d).map(Self::from)
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Namespaces(BTreeMap<String, NamespaceRecord>);

impl Namespaces {
    /// Read and validate file-backed text. Return None for an absent key or a non-string value.
    pub fn read_text(&self, key: &str) -> io::Result<Option<Cow<'_, str>>> {
        match self.0.get(key) {
            Some(NamespaceRecord::Json(v)) => Ok(v.as_str().map(Cow::Borrowed)),
            Some(NamespaceRecord::Pinned(p)) => p.read().map(|s| Some(Cow::Owned(s))),
            None => Ok(None),
        }
    }
    /// Return only resident metadata. Use `records()` to check key presence.
    pub fn get_inline(&self, key: &str) -> Option<&Value> {
        match self.0.get(key)? {
            NamespaceRecord::Json(v) => Some(v),
            NamespaceRecord::Pinned(_) => None,
        }
    }
    pub fn insert(&mut self, key: String, value: Value) -> Option<NamespaceRecord> {
        self.0.insert(key, value.into())
    }
    pub fn remove(&mut self, key: &str) -> Option<NamespaceRecord> {
        self.0.remove(key)
    }
    pub fn len(&self) -> usize {
        self.0.len()
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    /// Insert an already-owned immutable record without copying its payload.
    pub fn insert_shared(&mut self, key: String, value: NamespaceRecord) {
        self.0.insert(key, value);
    }
    pub fn records(&self) -> &BTreeMap<String, NamespaceRecord> {
        &self.0
    }
}

#[derive(Clone, Debug, PartialEq)]
pub enum HostValue {
    Object(Namespaces),
    Other(Record<Value>),
}
impl Default for HostValue {
    fn default() -> Self {
        Value::Null.into()
    }
}
impl From<Value> for HostValue {
    fn from(value: Value) -> Self {
        match value {
            Value::Object(object) => Self::Object(Namespaces(
                object
                    .into_iter()
                    .map(|(key, value)| (key, value.into()))
                    .collect(),
            )),
            other => Self::Other(other.into()),
        }
    }
}
impl Serialize for HostValue {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        match self {
            Self::Object(object) => object.serialize(serializer),
            Self::Other(value) => value.serialize(serializer),
        }
    }
}
impl<'de> Deserialize<'de> for HostValue {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        Value::deserialize(deserializer).map(Self::from)
    }
}
impl HostValue {
    pub fn read_text(&self, key: &str) -> io::Result<Option<Cow<'_, str>>> {
        match self {
            Self::Object(o) => o.read_text(key),
            Self::Other(v) => Ok(v.get(key).and_then(Value::as_str).map(Cow::Borrowed)),
        }
    }
    pub fn is_null(&self) -> bool {
        matches!(self, Self::Other(value) if value.is_null())
    }
    pub fn is_object(&self) -> bool {
        matches!(self, Self::Object(_))
    }
    pub fn as_object(&self) -> Option<&Namespaces> {
        match self {
            Self::Object(object) => Some(object),
            _ => None,
        }
    }
    pub fn as_object_mut(&mut self) -> Option<&mut Namespaces> {
        match self {
            Self::Object(object) => Some(object),
            _ => None,
        }
    }
    /// Return resident metadata only. This operation never reads a file.
    pub fn get_inline(&self, key: &str) -> Option<&Value> {
        match self {
            Self::Object(object) => object.get_inline(key),
            Self::Other(value) => value.get(key),
        }
    }
    /// Read an inline field. An absent field is null, not an archive read error.
    pub fn inline(&self, key: &str) -> Result<&Value, String> {
        match self {
            Self::Object(object) => match object.0.get(key) {
                Some(NamespaceRecord::Pinned(_)) => {
                    Err(format!("file-backed namespace requires read_text: {key}"))
                }
                Some(NamespaceRecord::Json(v)) => Ok(v),
                None => Ok(&Value::Null),
            },
            Self::Other(value) => Ok(&value[key]),
        }
    }
    /// Create or edit inline metadata. Never replace a file-backed field implicitly.
    pub fn inline_mut(&mut self, key: &str) -> Result<&mut Value, String> {
        if self.is_null() {
            *self = Self::Object(Namespaces::default());
        }
        match self {
            Self::Object(object) => match object
                .0
                .entry(key.into())
                .or_insert_with(|| Value::Null.into())
            {
                NamespaceRecord::Json(v) => Ok(v),
                NamespaceRecord::Pinned(_) => {
                    Err(format!("cannot edit file-backed namespace in place: {key}"))
                }
            },
            Self::Other(value) if value.is_object() => Ok(&mut value[key]),
            Self::Other(_) => Err("cannot edit a field on a non-object host value".into()),
        }
    }
}
impl PartialEq<Value> for HostValue {
    fn eq(&self, other: &Value) -> bool {
        match (self, other) {
            (Self::Other(value), other) => **value == *other,
            (Self::Object(object), Value::Object(other)) => {
                object.len() == other.len()
                    && other.iter().all(|(key, value)| {
                        object
                            .records()
                            .get(key)
                            .is_some_and(|r| r.equals_json(value))
                    })
            }
            _ => false,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use serde_json::json;
    proptest! {
        #![proptest_config(ProptestConfig::with_cases(128))]
        #[test]
        fn prop_namespace_mutation_does_not_copy_or_change_seed(text in ".{0,1000}", flag in any::<bool>()) {
            let value = json!({"seed":text,"policy":{"flag":false}});
            let original = HostValue::from(value.clone());
            let mut next = original.clone();
            next.inline_mut("policy").unwrap()["flag"] = json!(flag);
            prop_assert!(original == value);
            prop_assert!(original.as_object().unwrap().records()["seed"].ptr_eq(&next.as_object().unwrap().records()["seed"]));
            prop_assert!(!original.as_object().unwrap().records()["policy"].ptr_eq(&next.as_object().unwrap().records()["policy"]));
            prop_assert_eq!(serde_json::to_value(next).unwrap(), json!({"seed":text,"policy":{"flag":flag}}));
        }
    }
    #[test]
    fn all_json_shapes_round_trip_without_tags() {
        for value in [
            Value::Null,
            json!(true),
            json!(46.425113677978516_f64),
            json!("text"),
            json!([1,{"opaque":2}]),
            json!({"seed":[1,2]}),
        ] {
            let host: HostValue = serde_json::from_value(value.clone()).unwrap();
            assert_eq!(host, value);
            assert_eq!(serde_json::to_value(&host).unwrap(), value);
        }
    }
}
