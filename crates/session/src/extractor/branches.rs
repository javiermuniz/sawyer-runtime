//! Sealed branch arrays are inside chunked JSON text. Feed the decoded
//! reader directly to serde so even a long branch needs only one live row.
use super::*;
use crate::session::{self, SessionEntry};
use serde::de::{DeserializeSeed, Deserializer, Error, IgnoredAny, MapAccess, SeqAccess, Visitor};
use std::{fmt, io::BufRead};

// Reuse serde's large string scratch across branches. Each source must
// reach its own verified EOF before the next source can be installed.
struct Input<R>(std::cell::RefCell<Option<R>>);

impl<R: std::io::Read> std::io::Read for &Input<R> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        match self.0.borrow_mut().as_mut() {
            Some(reader) => reader.read(buf),
            None => Ok(0),
        }
    }
}

pub(super) fn stream(plan: &plan::Plan, output: &mut Output<'_>) -> Result<(), CodecError> {
    let input = Input(std::cell::RefCell::new(None));
    let mut de = serde_json::Deserializer::from_reader(std::io::BufReader::new(&input));
    for entry in &plan.index.branches {
        output.branch = BranchIdentity::Archive(entry.namespace.clone());
        let text = &plan.archives[&entry.namespace];
        let legacy = plan.legacy.as_ref();
        // On imported branches the seed length follows the messages on disk.
        // Read only that field before deciding which replay rows to skip.
        #[derive(Deserialize)]
        struct Metadata {
            tree: plan::Tree,
        }
        let seed = if legacy.is_some() {
            serde_json::from_reader::<_, Metadata>(text.decoded_reader())?
                .tree
                .legacy
        } else {
            None
        };
        output.start(seed.as_ref(), legacy, None, entry.messages)?;
        input.0.replace(Some(text.decoded_reader()));
        de.deserialize_map(Branch { entry, output })?;
        de.end()?;
    }
    Ok(())
}

impl Output<'_> {
    pub(super) fn start(
        &mut self,
        seed: Option<&archive::LegacySeed>,
        source: Option<&PinnedText>,
        resume: Option<usize>,
        length: usize,
    ) -> Result<(), CodecError> {
        self.seq = 0;
        self.seed_len = seed.map_or(0, |seed| seed.seed_len);
        let start = resume.unwrap_or(self.seed_len);
        if self.seed_len > start || start > length {
            return Err(CodecError::format("invalid imported seed length"));
        }
        if let Some(seed) = seed {
            let source = source.ok_or_else(|| CodecError::format("missing imported source"))?;
            let (facts, path) =
                session::legacy::LegacyFacts::decode_with_path(source.decoded_reader(), None)
                    .map_err(|e| CodecError::format(e.to_string()))?;
            if !facts.complete || facts.leaf != seed.leaf_ordinal {
                return Err(CodecError::format("wrong imported leaf"));
            }
            let mut reader = source.decoded_reader();
            reader.skip_until(b'\n')?;
            let mut ordinal = 0;
            let mut line = Vec::new();
            for selected in path {
                while ordinal < selected {
                    reader.skip_until(b'\n')?;
                    ordinal += 1;
                }
                line.clear();
                reader.read_until(b'\n', &mut line)?;
                ordinal += 1;
                let entry: SessionEntry = serde_json::from_slice(&line)?;
                let summary = matches!(entry, SessionEntry::Compaction { .. });
                let message = match entry {
                    SessionEntry::Message { message, .. } => *message,
                    other => match session::replay_message(&other) {
                        Some(m) => m,
                        None => continue,
                    },
                };
                if resume.is_none() {
                    let stored = runtime_codec::encode_import(rt::Id(String::new()), &message)?;
                    self.stored(stored, summary)?;
                } else {
                    self.seq += 1;
                }
            }
            std::io::copy(&mut reader, &mut std::io::sink())?;
        }
        self.seq += start - self.seed_len;
        Ok(())
    }
}

struct Branch<'a, 'b> {
    entry: &'a archive::ArchiveSummary,
    output: &'a mut Output<'b>,
}

impl<'de> Visitor<'de> for Branch<'_, '_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a sealed Sawyer branch")
    }

    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<(), M::Error> {
        let mut messages = None;
        let mut version = None;
        let mut epoch = None;
        let mut run = None;

        while let Some(key) = map.next_key::<String>()? {
            match key.as_str() {
                "version" => version = Some(map.next_value::<u32>()?),
                "epoch" => epoch = Some(map.next_value::<u64>()?),
                "run" => run = Some(map.next_value::<u64>()?),
                "messages" if messages.is_none() => {
                    messages = Some(map.next_value_seed(Messages {
                        output: self.output,
                        summary: false,
                    })?)
                }
                "messages" => return Err(M::Error::duplicate_field("messages")),
                "context" => {
                    map.next_value_seed(Summary {
                        output: self.output,
                        field: "durable",
                    })?;
                }
                _ => {
                    map.next_value::<IgnoredAny>()?;
                }
            }
        }
        if !version.is_some_and(|v| (archive::OLDEST_VERSION..=archive::VERSION).contains(&v))
            || messages != Some(self.entry.messages)
            || epoch != Some(self.entry.epoch)
            || run != Some(self.entry.run)
        {
            return Err(M::Error::custom("invalid sealed branch or archive index"));
        }
        Ok(())
    }
}

// Descend through context.durable.summary without retaining either the
// transient view or a collection of summary messages.
struct Summary<'a, 'b> {
    output: &'a mut Output<'b>,
    field: &'static str,
}

impl<'de> DeserializeSeed<'de> for Summary<'_, '_> {
    type Value = ();

    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<(), D::Error> {
        de.deserialize_any(self)
    }
}

impl<'de> Visitor<'de> for Summary<'_, '_> {
    type Value = ();

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("optional archived context")
    }

    fn visit_unit<E: Error>(self) -> Result<(), E> {
        Ok(())
    }

    fn visit_map<M: MapAccess<'de>>(self, mut map: M) -> Result<(), M::Error> {
        while let Some(key) = map.next_key::<String>()? {
            if key != self.field {
                map.next_value::<IgnoredAny>()?;
            } else if key == "durable" {
                map.next_value_seed(Summary {
                    output: self.output,
                    field: "summary",
                })?;
            } else {
                map.next_value_seed(Messages {
                    output: self.output,
                    summary: true,
                })?;
            }
        }
        Ok(())
    }
}

struct Messages<'a, 'b> {
    output: &'a mut Output<'b>,
    summary: bool,
}

impl<'de> DeserializeSeed<'de> for Messages<'_, '_> {
    type Value = usize;

    fn deserialize<D: Deserializer<'de>>(self, de: D) -> Result<usize, D::Error> {
        de.deserialize_seq(self)
    }
}

impl<'de> Visitor<'de> for Messages<'_, '_> {
    type Value = usize;

    fn expecting(&self, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str("a sequence of branch messages")
    }

    fn visit_seq<S: SeqAccess<'de>>(self, mut seq: S) -> Result<usize, S::Error> {
        let mut count = 0;
        while let Some(message) = seq.next_element::<Stored>()? {
            if self.summary || count >= self.output.seed_len {
                self.output
                    .stored(message.into_message(), self.summary)
                    .map_err(S::Error::custom)?;
            }
            count += 1;
        }
        Ok(count)
    }
}
