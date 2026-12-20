//! Message metadata usually has one key. Store just those pairs in key order
//! so serialization and equality have the same semantics as a BTreeMap.
use serde::{Deserialize, Serialize, Serializer};
use serde_json::Value;
use std::{collections::BTreeMap, ops::Index};

/// A sorted JSON object for message replay fields. Convert an existing
/// `BTreeMap<String, Value>` with `.into()`.
#[derive(Clone, Debug, Default, PartialEq, Deserialize)]
#[serde(from = "BTreeMap<String, Value>")]
pub struct MessageMetadata(Vec<(String, Value)>);

impl MessageMetadata {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn len(&self) -> usize {
        self.0.len()
    }

    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    pub fn clear(&mut self) {
        self.0.clear();
    }

    fn position(&self, key: &str) -> Result<usize, usize> {
        self.0.binary_search_by(|(k, _)| k.as_str().cmp(key))
    }

    pub fn contains_key(&self, key: &str) -> bool {
        self.position(key).is_ok()
    }

    pub fn get(&self, key: &str) -> Option<&Value> {
        self.position(key).ok().map(|i| &self.0[i].1)
    }

    pub fn get_mut(&mut self, key: &str) -> Option<&mut Value> {
        let i = self.position(key).ok()?;
        Some(&mut self.0[i].1)
    }

    pub fn insert(&mut self, key: String, value: Value) -> Option<Value> {
        match self.position(&key) {
            Ok(i) => Some(std::mem::replace(&mut self.0[i].1, value)),
            Err(i) => {
                if self.0.is_empty() {
                    self.0.reserve_exact(1);
                }
                self.0.insert(i, (key, value));
                None
            }
        }
    }

    pub fn remove(&mut self, key: &str) -> Option<Value> {
        self.position(key).ok().map(|i| self.0.remove(i).1)
    }

    pub fn keys(&self) -> impl ExactSizeIterator<Item = &String> {
        self.0.iter().map(|(key, _)| key)
    }

    pub fn iter(&self) -> impl ExactSizeIterator<Item = (&String, &Value)> {
        self.0.iter().map(|(key, value)| (key, value))
    }
}

impl Serialize for MessageMetadata {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_map(self.iter())
    }
}

impl Index<&str> for MessageMetadata {
    type Output = Value;
    fn index(&self, key: &str) -> &Value {
        match self.get(key) {
            Some(value) => value,
            None => panic!("no entry found for key"),
        }
    }
}

impl From<BTreeMap<String, Value>> for MessageMetadata {
    fn from(map: BTreeMap<String, Value>) -> Self {
        let mut pairs = Vec::with_capacity(map.len());
        pairs.extend(map);
        Self(pairs)
    }
}

impl From<MessageMetadata> for BTreeMap<String, Value> {
    fn from(map: MessageMetadata) -> Self {
        map.0.into_iter().collect()
    }
}

impl<const N: usize> From<[(String, Value); N]> for MessageMetadata {
    fn from(pairs: [(String, Value); N]) -> Self {
        if N <= 1 {
            return Self(Vec::from(pairs));
        }
        BTreeMap::from(pairs).into()
    }
}

impl FromIterator<(String, Value)> for MessageMetadata {
    fn from_iter<T: IntoIterator<Item = (String, Value)>>(iter: T) -> Self {
        BTreeMap::from_iter(iter).into()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn matches_ordered_map_on_the_wire_and_after_edits() -> Result<(), serde_json::Error> {
        let raw = r#"{"z":1,"a":[2],"z":null,"ä":{"n":3}}"#;
        let tree: BTreeMap<String, Value> = serde_json::from_str(raw)?;
        let mut map: MessageMetadata = serde_json::from_str(raw)?;
        assert_eq!(map, tree.clone().into());
        assert_eq!(serde_json::to_vec(&map)?, serde_json::to_vec(&tree)?);
        assert_eq!(map.insert("z".into(), json!(4)), Some(Value::Null));
        assert_eq!(map.insert("m".into(), json!(5)), None);
        assert_eq!(map.remove("a"), Some(json!([2])));
        assert_eq!(map.remove("a"), None);
        if let Some(v) = map.get_mut("m") {
            *v = json!(6);
        }
        assert_eq!(map["m"], json!(6));
        assert_eq!(map.keys().collect::<Vec<_>>(), ["m", "z", "ä"]);
        let converted: BTreeMap<_, _> = map.clone().into();
        assert_eq!(map, converted.into_iter().rev().collect());
        map.clear();
        assert_eq!(serde_json::to_string(&map)?, "{}");
        Ok(())
    }
}
