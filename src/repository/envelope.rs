//! One atomic session image, with a bounded list header and no JSONL projection.
use super::error::CodecError;
use super::profile::{Format, Profile};
use crate::{checkpoint::Checkpoint, edits::UnknownAudit};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::io::Read;

pub const SCHEMA: u32 = 11;
pub const HEADER_LIMIT: usize = 64 * 1024;

/// Only unknown effect identities survive Delete. Unreadable images cannot
/// supply a trustworthy audit; record that limit instead of claiming none exist.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Audit {
    pub unknown: Vec<UnknownAudit>,
    pub unavailable: bool,
}
impl Audit {
    pub fn from_checkpoint(cp: &Checkpoint, profile: &dyn Profile) -> Self {
        let mut audit = Self {
            unknown: cp.erased_unknown.clone(),
            unavailable: false,
        };
        for record in &cp.unknown_archive {
            audit.push(&record.dispatch, profile);
        }
        // A nested call has an effect of its own. Its identity must stay too.
        for open in cp.open_dispatches() {
            audit.push(open.dispatch, profile);
        }
        audit
    }
    fn push(&mut self, dispatch: &crate::protocol::Dispatch, profile: &dyn Profile) {
        let item = UnknownAudit {
            operation: dispatch.operation.clone(),
            call: dispatch.grant.call.id.clone(),
            tool: profile.audit_tool(&dispatch.grant),
        };
        if !self
            .unknown
            .iter()
            .any(|old| old.operation == item.operation)
        {
            self.unknown.push(item);
        }
    }
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Live {
    pub checkpoint: crate::records::Record<Checkpoint>,
    pub display: Value,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(
    tag = "state",
    content = "data",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum Body {
    Live(Box<Live>),
    Deleted(Audit),
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Envelope {
    /// Most recent conversation change, in Unix seconds (J118).
    pub changed_secs: u64,
    pub schema: u32,
    pub profile: Format,
    pub identity: String,
    pub revision: u64,
    pub body: Body,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Header {
    pub schema: u32,
    pub profile: Format,
    pub identity: String,
    pub revision: u64,
    pub display: Option<Value>,
}
impl Envelope {
    pub fn header(&self, profile: &dyn Profile) -> Result<Header, CodecError> {
        Ok(Header {
            schema: self.schema,
            profile: self.profile.clone(),
            identity: self.identity.clone(),
            revision: self.revision,
            display: match &self.body {
                Body::Live(live) => Some(
                    profile
                        .list_metadata(&live.display)
                        .map_err(CodecError::Profile)?,
                ),
                Body::Deleted(_) => None,
            },
        })
    }
    pub fn validate(&self, profile: &dyn Profile) -> Result<(), CodecError> {
        if self.schema != SCHEMA || self.profile != profile.format() {
            return Err(CodecError::Format(format!(
                "unsupported session envelope schema {}, profile {} version {}",
                self.schema, self.profile.name, self.profile.version
            )));
        }
        if self.identity.is_empty() || self.revision == 0 {
            return Err(CodecError::Format(
                "invalid session image identity/revision".into(),
            ));
        }
        if let Body::Live(live) = &self.body {
            live.checkpoint.validate()?;
            profile
                .validate_metadata(&live.display, &self.identity)
                .map_err(CodecError::Profile)?;
        }
        Ok(())
    }
    pub fn encode(&self, profile: &dyn Profile) -> Result<Vec<u8>, CodecError> {
        super::file_codec::snapshot(self, profile)
    }
    pub fn decode(mut reader: impl Read, profile: &dyn Profile) -> Result<Self, CodecError> {
        let mut bytes = Vec::new();
        reader.read_to_end(&mut bytes)?;
        super::file_codec::decode(&bytes, profile).map(|decoded| decoded.image)
    }
}
pub fn read_header(reader: impl Read, format: &Format) -> Result<Header, CodecError> {
    super::file_codec::read_header(reader, format)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        protocol::{Id, Limits},
        repository::{test_profile::TestProfile, Profile},
    };
    use proptest::prelude::*;
    use std::cell::Cell;
    fn image(title: String) -> Envelope {
        let cp = Checkpoint::new_closed(
            Id("lane".into()),
            "test:chat".into(),
            vec![],
            Limits::default(),
        );
        let display = serde_json::json!({"id":"chat", "title": title});
        Envelope {
            changed_secs: 0,
            schema: SCHEMA,
            profile: TestProfile.format(),
            identity: "chat".into(),
            revision: 1,
            body: Body::Live(Box::new(Live {
                checkpoint: cp.into(),
                display,
            })),
        }
    }
    #[test]
    fn the_delete_audit_names_a_nested_call_that_runs() {
        use crate::{conformance::calls, protocol::EffectClass};
        let script = calls::call("script", "run_code", serde_json::json!({}));
        let (mut cp, owner, parent) = calls::script_run(
            "lane",
            "test:chat",
            Limits::default(),
            script,
            EffectClass::NonIdempotent,
        );
        let nested = calls::run_nested(
            &mut (&mut cp, &owner),
            &parent,
            calls::call("", "write", serde_json::json!({})),
            EffectClass::NonIdempotent,
            true,
        );
        // A delete while both calls run: the audit keeps both identities.
        let audit = Audit::from_checkpoint(&cp, &TestProfile);
        let names: Vec<_> = audit
            .unknown
            .iter()
            .map(|item| (item.call.0.as_str(), item.tool.as_str()))
            .collect();
        assert_eq!(names, [("script", "run_code"), ("script.1", "write")]);
        assert_eq!(audit.unknown[1].operation, nested.operation);
    }

    proptest! {
        #![proptest_config(ProptestConfig::with_cases(96))]
        #[test]
        fn prop_image_roundtrip_and_bounded_header_have_one_identity(title in "(?s).{0,256}"){
            let expected=image(title);let bytes=expected.encode(&TestProfile).unwrap();
            prop_assert_eq!(Envelope::decode(bytes.as_slice(), &TestProfile).unwrap(),expected.clone());
            let consumed=Cell::new(0);struct Count<'a>{bytes:&'a [u8],count:&'a Cell<usize>}
            impl Read for Count<'_>{fn read(&mut self,out:&mut [u8])->std::io::Result<usize>{let n=self.bytes.read(out)?;self.count.set(self.count.get()+n);Ok(n)}}
            let header=read_header(Count{bytes:&bytes,count:&consumed}, &TestProfile.format()).unwrap();
            prop_assert_eq!(header,expected.header(&TestProfile).unwrap());
            prop_assert!(consumed.get()<=44+HEADER_LIMIT);
            prop_assert_eq!(consumed.get(),44+serde_json::to_vec(&expected.header(&TestProfile).unwrap()).unwrap().len());
        }
    }
    #[test]
    fn malformed_header_body_schema_identity_and_size_are_refused() {
        let good = image("visible".into());
        let bytes = good.encode(&TestProfile).unwrap();
        for end in [0, 7, 11, bytes.len() - 1] {
            assert!(Envelope::decode(&bytes[..end], &TestProfile).is_err());
        }
        let mut broken = bytes.clone();
        broken[8..12].copy_from_slice(&((HEADER_LIMIT + 1) as u32).to_le_bytes());
        assert!(read_header(broken.as_slice(), &TestProfile.format()).is_err());
        let mut wrong = good.clone();
        wrong.schema += 1;
        assert!(wrong.encode(&TestProfile).is_err());
        let mut wrong = good.clone();
        wrong.identity = "foreign".into();
        assert!(wrong.encode(&TestProfile).is_err());
        let mut wrong = good.clone();
        let Body::Live(live) = &mut wrong.body else {
            unreachable!()
        };
        live.display["title"] = serde_json::json!("changed body");
        let header_end = 12 + u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize;
        let mut combined = bytes[..header_end].to_vec();
        serde_json::to_writer(&mut combined, &wrong).unwrap();
        assert!(Envelope::decode(combined.as_slice(), &TestProfile).is_err());
        assert!(image("x".repeat(HEADER_LIMIT))
            .encode(&TestProfile)
            .is_err());
    }
}
