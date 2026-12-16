//! Failure-only second pass: retain one raw definition, echo no schema.
use rmcp::model::Tool;
use serde::{
    de::{IgnoredAny, MapAccess, SeqAccess, Visitor},
    Deserialize, Deserializer,
};
use serde_json::Value;
use std::fmt;

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct Fault {
    pub(crate) index: usize,
    pub(crate) name: Option<String>,
}
pub(crate) fn bounded_name(name: &str) -> String {
    if name.len() <= 256 {
        return name.to_owned();
    }
    let mut end = 253;
    while !name.is_char_boundary(end) {
        end -= 1;
    }
    let mut output = name[..end].to_owned();
    output.push('…');
    output
}
pub(crate) fn diagnose(bytes: &[u8]) -> Option<Fault> {
    serde_json::from_slice::<Root>(bytes).ok()?.0
}
struct Root(Option<Fault>);
struct ResultObject(Option<Fault>);
struct Tools(Option<Fault>);
impl<'de> Deserialize<'de> for Root {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct Read;
        impl<'de> Visitor<'de> for Read {
            type Value = Root;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("response object")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Root, A::Error> {
                let mut fault = None;
                while let Some(key) = map.next_key::<String>()? {
                    if key == "result" && fault.is_none() {
                        fault = map.next_value::<ResultObject>()?.0;
                    } else {
                        map.next_value::<IgnoredAny>()?;
                    }
                }
                Ok(Root(fault))
            }
        }
        de.deserialize_map(Read)
    }
}
impl<'de> Deserialize<'de> for ResultObject {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct Read;
        impl<'de> Visitor<'de> for Read {
            type Value = ResultObject;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("result object")
            }
            fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<ResultObject, A::Error> {
                let mut fault = None;
                while let Some(key) = map.next_key::<String>()? {
                    if key == "tools" && fault.is_none() {
                        fault = map.next_value::<Tools>()?.0;
                    } else {
                        map.next_value::<IgnoredAny>()?;
                    }
                }
                Ok(ResultObject(fault))
            }
        }
        de.deserialize_map(Read)
    }
}
impl<'de> Deserialize<'de> for Tools {
    fn deserialize<D: Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct Read;
        impl<'de> Visitor<'de> for Read {
            type Value = Tools;
            fn expecting(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str("tool array")
            }
            fn visit_seq<A: SeqAccess<'de>>(self, mut seq: A) -> Result<Tools, A::Error> {
                let mut index = 0;
                while let Some(value) = seq.next_element::<Value>()? {
                    let name = value.get("name").and_then(Value::as_str).map(bounded_name);
                    if serde_json::from_value::<Tool>(value).is_err() {
                        while seq.next_element::<IgnoredAny>()?.is_some() {}
                        return Ok(Tools(Some(Fault { index, name })));
                    }
                    index += 1;
                }
                Ok(Tools(None))
            }
        }
        de.deserialize_seq(Read)
    }
}
