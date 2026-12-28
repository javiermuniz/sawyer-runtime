use std::collections::BTreeSet;
use std::sync::Arc;

use sawyer_runtime_interfaces::skills::{SkillKey, SkillLoadError, SkillSource};
use sawyer_runtime_interfaces::AbortSignal;

use crate::{parse_metadata, Metadata, ParseError, Warning};

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Descriptor {
    pub key: SkillKey,
    pub metadata: Metadata,
    pub display_location: Option<String>,
}

#[derive(Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum DiagnosticKind {
    Load(SkillLoadError),
    Parse(ParseError),
    Warning(Warning),
    DuplicateName(String),
    DuplicateKey,
}

#[derive(Debug, PartialEq, Eq)]
pub struct Diagnostic {
    pub key: SkillKey,
    pub kind: DiagnosticKind,
}

/// An immutable selection and its source, not a live run or published catalog.
pub struct Catalog {
    source: Option<Arc<dyn SkillSource>>,
    entries: Vec<Descriptor>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Access {
    Model,
    Host,
}

/// A successful load. Only the controller may accept it into a live run.
#[derive(Debug)]
pub struct OpenedSkill {
    key: SkillKey,
    pub text: String,
}

impl OpenedSkill {
    pub fn key(&self) -> &SkillKey {
        &self.key
    }
}

impl Catalog {
    pub async fn load(
        mut source: Arc<dyn SkillSource>,
        keys: impl IntoIterator<Item = SkillKey>,
        signal: AbortSignal,
    ) -> Result<(Self, Vec<Diagnostic>), SkillLoadError> {
        let mut entries = Vec::new();
        let mut diagnostics = Vec::new();
        let mut names = BTreeSet::new();
        let mut accepted_keys = BTreeSet::new();
        for key in keys {
            if signal.aborted() {
                return Err(SkillLoadError::Cancelled);
            }
            if accepted_keys.contains(&key) {
                diagnostics.push(Diagnostic {
                    key,
                    kind: DiagnosticKind::DuplicateKey,
                });
                continue;
            }
            let loaded = source.load(key.clone(), signal.clone()).await;
            if signal.aborted() {
                return Err(SkillLoadError::Cancelled);
            }
            let doc = match loaded {
                Ok(doc) => doc,
                Err(SkillLoadError::Cancelled) => return Err(SkillLoadError::Cancelled),
                Err(error) => {
                    diagnostics.push(Diagnostic {
                        key,
                        kind: DiagnosticKind::Load(error),
                    });
                    continue;
                }
            };
            let parsed = match parse_metadata(&doc.text, &doc.fallback_name) {
                Ok(parsed) => parsed,
                Err(error) => {
                    diagnostics.push(Diagnostic {
                        key,
                        kind: DiagnosticKind::Parse(error),
                    });
                    continue;
                }
            };
            diagnostics.extend(parsed.warnings.into_iter().map(|warning| Diagnostic {
                key: key.clone(),
                kind: DiagnosticKind::Warning(warning),
            }));
            if !names.insert(parsed.metadata.name.clone()) {
                diagnostics.push(Diagnostic {
                    key,
                    kind: DiagnosticKind::DuplicateName(parsed.metadata.name),
                });
                continue;
            }
            accepted_keys.insert(key.clone());
            entries.push(Descriptor {
                key,
                metadata: parsed.metadata,
                display_location: doc.display_location,
            });
        }
        if signal.aborted() {
            return Err(SkillLoadError::Cancelled);
        }
        let source = if entries.is_empty() {
            None
        } else {
            // Another catalog or the caller can still need the full source.
            if let Some(exclusive) = Arc::get_mut(&mut source) {
                exclusive.retain_for_open(&accepted_keys);
            }
            Some(source)
        };
        Ok((Self { source, entries }, diagnostics))
    }

    pub fn entries(&self) -> &[Descriptor] {
        &self.entries
    }

    /// Hidden entries are available only for explicit host access. A displayed
    /// location is never passed to the source as authority.
    pub async fn open(
        &self,
        key: &SkillKey,
        access: Access,
        signal: AbortSignal,
    ) -> Result<OpenedSkill, SkillLoadError> {
        if signal.aborted() {
            return Err(SkillLoadError::Cancelled);
        }
        let found = self.entries.iter().any(|entry| {
            &entry.key == key
                && (access == Access::Host || !entry.metadata.disable_model_invocation)
        });
        let Some(source) = self.source.as_ref().filter(|_| found) else {
            return Err(SkillLoadError::NotFound(key.0.clone()));
        };
        let result = source.load(key.clone(), signal.clone()).await;
        if signal.aborted() {
            return Err(SkillLoadError::Cancelled);
        }
        Ok(OpenedSkill {
            key: key.clone(),
            text: result?.text,
        })
    }
}

/// Value owned by a caller; it owns no run, persistence or compaction protocol.
/// The controller must accept a load before recording it, and reset only after
/// committed compaction. Those asynchronous decisions belong to the controller.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct OpenedKeys(BTreeSet<SkillKey>);

impl OpenedKeys {
    pub fn record(&mut self, opened: &OpenedSkill) {
        self.0.insert(opened.key.clone());
    }

    pub fn contains(&self, key: &SkillKey) -> bool {
        self.0.contains(key)
    }

    pub fn reset(&mut self) {
        self.0.clear();
    }

    pub fn iter(&self) -> impl Iterator<Item = &SkillKey> {
        self.0.iter()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures::{executor::block_on, future::BoxFuture};
    use proptest::prelude::*;
    use sawyer_runtime_interfaces::SkillDocument;
    use std::collections::BTreeMap;
    use std::sync::Mutex;

    #[derive(Default)]
    struct MemorySource {
        docs: BTreeMap<SkillKey, SkillDocument>,
        calls: Mutex<Vec<SkillKey>>,
        cancel_after_read: bool,
    }
    impl SkillSource for MemorySource {
        fn load(
            &self,
            key: SkillKey,
            signal: AbortSignal,
        ) -> BoxFuture<'_, Result<SkillDocument, SkillLoadError>> {
            Box::pin(async move {
                self.calls.lock().unwrap().push(key.clone());
                if self.cancel_after_read {
                    signal.abort();
                }
                self.docs
                    .get(&key)
                    .cloned()
                    .ok_or(SkillLoadError::NotFound(key.0))
            })
        }
    }
    fn document(name: &str, hidden: bool) -> SkillDocument {
        SkillDocument {
            text: format!("---\nname: {name}\ndescription: useful\ndisable-model-invocation: {hidden}\n---\nbody"),
            fallback_name: "fallback".into(), display_location: Some("presentation-only".into()),
        }
    }
    fn key(n: usize) -> SkillKey {
        SkillKey(n.to_string())
    }

    proptest! {
        #[test]
        fn prop_catalog_preserves_first_names_and_keys_in_input_order(
            names in prop::collection::vec(0usize..8,0..30),
            input in prop::collection::vec(0usize..35,0..60),
        ) {
            let source=Arc::new(MemorySource {
                docs:names.iter().enumerate().map(|(i,n)|(key(i),document(&format!("name-{n}"),false))).collect(),
                ..MemorySource::default()
            });
            let (catalog,_)=block_on(Catalog::load(source.clone(),input.iter().copied().map(key),AbortSignal::new())).unwrap();
            let mut expected=Vec::new();
            for &i in &input {
                if i<names.len() && !expected.iter().any(|&j|names[j]==names[i]) {expected.push(i);}
            }
            prop_assert_eq!(catalog.entries().iter().map(|e|e.key.clone()).collect::<Vec<_>>(),expected.into_iter().map(key).collect::<Vec<_>>());
            // Metadata owns no body. The source's only copy is used again at open.
            for entry in catalog.entries() {
                prop_assert_eq!(entry.display_location.as_deref(),Some("presentation-only"));
                let opened=block_on(catalog.open(&entry.key,Access::Model,AbortSignal::new())).unwrap();
                prop_assert_eq!(&opened.text,&source.docs[&entry.key].text);
            }
        }

        #[test]
        fn prop_opened_key_value_is_idempotent_and_resets(
            operations in prop::collection::vec(prop::option::of(0usize..20),0..100)
        ) {
            let mut actual=OpenedKeys::default();
            let mut expected=Vec::new();
            for op in operations {
                match op {
                    None=>{actual.reset();expected.clear();},
                    Some(n)=>{
                        actual.record(&OpenedSkill {key:key(n),text:String::new()});
                        if !expected.contains(&key(n)) {expected.push(key(n));}
                    }
                }
                expected.sort();
                prop_assert_eq!(actual.iter().cloned().collect::<Vec<_>>(),expected.clone());
            }
        }
    }

    #[test]
    fn hidden_and_unknown_keys_do_not_load_but_host_can_open_hidden() {
        let source = Arc::new(MemorySource {
            docs: [(key(0), document("hidden", true))].into(),
            ..MemorySource::default()
        });
        let (catalog, _) =
            block_on(Catalog::load(source.clone(), [key(0)], AbortSignal::new())).unwrap();
        for k in [key(0), SkillKey("presentation-only".into()), key(1)] {
            assert!(matches!(
                block_on(catalog.open(&k, Access::Model, AbortSignal::new())),
                Err(SkillLoadError::NotFound(_))
            ));
        }
        assert_eq!(*source.calls.lock().unwrap(), [key(0)]);
        let loaded = block_on(catalog.open(&key(0), Access::Host, AbortSignal::new())).unwrap();
        let mut opened = OpenedKeys::default();
        opened.record(&loaded);
        assert!(opened.contains(&key(0)));
        assert_eq!(*source.calls.lock().unwrap(), [key(0), key(0)]);
    }

    #[test]
    fn failures_are_ordered_diagnostics_without_entries() {
        let mut bad = document("bad", false);
        bad.text = "body without metadata".into();
        let source = Arc::new(MemorySource {
            docs: [
                (key(0), bad),
                (key(1), document("good", false)),
                (key(2), document("good", false)),
            ]
            .into(),
            ..MemorySource::default()
        });
        let (catalog, diagnostics) = block_on(Catalog::load(
            source,
            [key(9), key(0), key(1), key(1), key(2)],
            AbortSignal::new(),
        ))
        .unwrap();
        assert_eq!(catalog.entries().len(), 1);
        assert_eq!(
            diagnostics,
            vec![
                Diagnostic {
                    key: key(9),
                    kind: DiagnosticKind::Load(SkillLoadError::NotFound("9".into()))
                },
                Diagnostic {
                    key: key(0),
                    kind: DiagnosticKind::Parse(ParseError::MissingDescription)
                },
                Diagnostic {
                    key: key(1),
                    kind: DiagnosticKind::DuplicateKey
                },
                Diagnostic {
                    key: key(2),
                    kind: DiagnosticKind::DuplicateName("good".into())
                },
            ]
        );
    }

    #[test]
    fn cancellation_before_and_after_source_returns_no_catalog_or_open() {
        let source = Arc::new(MemorySource {
            docs: [(key(0), document("ok", false))].into(),
            ..MemorySource::default()
        });
        let signal = AbortSignal::new();
        signal.abort();
        assert!(matches!(
            block_on(Catalog::load(source.clone(), [key(0)], signal)),
            Err(SkillLoadError::Cancelled)
        ));
        assert!(source.calls.lock().unwrap().is_empty());
        let cancelling = Arc::new(MemorySource {
            cancel_after_read: true,
            docs: source.docs.clone(),
            ..MemorySource::default()
        });
        assert!(matches!(
            block_on(Catalog::load(
                cancelling.clone(),
                [key(0)],
                AbortSignal::new()
            )),
            Err(SkillLoadError::Cancelled)
        ));
        let (mut catalog, _) =
            block_on(Catalog::load(source.clone(), [key(0)], AbortSignal::new())).unwrap();
        let signal = AbortSignal::new();
        signal.abort();
        assert!(matches!(
            block_on(catalog.open(&key(0), Access::Host, signal)),
            Err(SkillLoadError::Cancelled)
        ));
        assert_eq!(source.calls.lock().unwrap().len(), 1);
        // Construct a source that cancels after loading, without a clock or thread race.
        catalog.source = Some(cancelling);
        assert!(matches!(
            block_on(catalog.open(&key(0), Access::Host, AbortSignal::new())),
            Err(SkillLoadError::Cancelled)
        ));
        catalog.source = Some(Arc::new(MemorySource::default()));
        assert!(matches!(
            block_on(catalog.open(&key(0), Access::Host, AbortSignal::new())),
            Err(SkillLoadError::NotFound(_))
        ));
    }
}
