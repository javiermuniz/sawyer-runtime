//! Stream sealed branches from chunked JSON. Frame each message directly in
//! the buffer that the large payload decoder can reuse for its strings.
use super::*;
use crate::session::{self, SessionEntry};
use serde::de::{DeserializeOwned, IgnoredAny};
use std::io::{self, BufRead, BufReader, Read};

pub(super) fn stream(plan: &plan::Plan, output: &mut Output<'_>) -> Result<(), CodecError> {
    for entry in &plan.index.branches {
        output.branch = BranchIdentity::Archive(entry.namespace.clone());
        let text = &plan.archives[&entry.namespace];
        let legacy = plan.legacy.as_ref();
        // Only imports need a preliminary scan. The index has no seed length,
        // and tree.legacy follows messages. Skip all other fields without
        // retaining the replay prefix or emitting it twice.
        #[derive(Deserialize)]
        struct Metadata {
            tree: plan::Tree,
        }
        let seed = if legacy.is_some() {
            serde_json::from_reader::<_, Metadata>(BufReader::new(text.decoded_reader()))?
                .tree
                .legacy
        } else {
            None
        };
        output.start(seed.as_ref(), legacy, None, entry.messages)?;
        BranchReader(text.decoded_reader()).branch(entry, output)?;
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

// A JSON number needs one byte of lookahead. Stop before the field
// delimiter so the next object read still sees it.
struct Number<'a, R>(&'a mut R);

impl<R: BufRead> Read for Number<'_, R> {
    fn read(&mut self, out: &mut [u8]) -> io::Result<usize> {
        let bytes = self.0.fill_buf()?;
        let bytes = &bytes[..bytes.len().min(out.len())];
        let n = bytes
            .iter()
            .position(|b| matches!(b, b',' | b'}'))
            .unwrap_or(bytes.len());
        out[..n].copy_from_slice(&bytes[..n]);
        self.0.consume(n);
        Ok(n)
    }
}

struct BranchReader<R>(R);

impl<R: BufRead> BranchReader<R> {
    fn peek(&mut self) -> Result<Option<u8>, CodecError> {
        loop {
            let next = self.0.fill_buf()?.first().copied();
            if !matches!(next, Some(b' ' | b'\t' | b'\r' | b'\n')) {
                return Ok(next);
            }
            self.0.consume(1);
        }
    }

    fn delimiter(&mut self, byte: u8) -> Result<(), CodecError> {
        if self.peek()? != Some(byte) {
            return Err(CodecError::format("invalid sealed branch delimiter"));
        }
        self.0.consume(1);
        Ok(())
    }

    fn value<T: DeserializeOwned>(&mut self) -> Result<T, CodecError> {
        if matches!(self.peek()?, Some(b'-' | b'0'..=b'9')) {
            return Ok(serde_json::from_reader(Number(&mut self.0))?);
        }
        Ok(T::deserialize(&mut serde_json::Deserializer::from_reader(
            &mut self.0,
        ))?)
    }

    fn object(
        &mut self,
        mut field: impl FnMut(&mut Self, &str) -> Result<(), CodecError>,
    ) -> Result<(), CodecError> {
        self.delimiter(b'{')?;
        let mut first = true;
        while self.peek()? != Some(b'}') {
            if !first {
                self.delimiter(b',')?;
            }
            first = false;
            let key = self.value::<String>()?;
            self.delimiter(b':')?;
            field(self, &key)?;
        }
        self.delimiter(b'}')
    }

    fn branch(
        &mut self,
        entry: &archive::ArchiveSummary,
        output: &mut Output<'_>,
    ) -> Result<(), CodecError> {
        let mut messages = None;
        let mut version = None;
        let mut epoch = None;
        let mut run = None;
        self.object(|reader, key| {
            match key {
                "version" => version = Some(reader.value::<u32>()?),
                "epoch" => epoch = Some(reader.value::<u64>()?),
                "run" => run = Some(reader.value::<u64>()?),
                "messages" if messages.is_none() => {
                    messages = Some(reader.messages(output, false)?)
                }
                "messages" => return Err(CodecError::format("duplicate field `messages`")),
                "context" => reader.summary(output, "durable")?,
                _ => {
                    reader.value::<IgnoredAny>()?;
                }
            }
            Ok(())
        })?;
        // Read to EOF to check the pinned text digest.
        if self.peek()?.is_some()
            || !version.is_some_and(|v| (archive::OLDEST_VERSION..=archive::VERSION).contains(&v))
            || messages != Some(entry.messages)
            || epoch != Some(entry.epoch)
            || run != Some(entry.run)
        {
            return Err(CodecError::format("invalid sealed branch or archive index"));
        }
        Ok(())
    }

    fn summary(&mut self, output: &mut Output<'_>, field: &str) -> Result<(), CodecError> {
        if self.peek()? == Some(b'n') {
            return self.value::<()>();
        }
        self.object(|reader, key| {
            if key != field {
                reader.value::<IgnoredAny>()?;
            } else if key == "durable" {
                reader.summary(output, "summary")?;
            } else {
                reader.messages(output, true)?;
            }
            Ok(())
        })
    }

    fn messages(&mut self, output: &mut Output<'_>, summary: bool) -> Result<usize, CodecError> {
        self.delimiter(b'[')?;
        let mut count = 0;
        let mut raw = Vec::new();
        while self.peek()? != Some(b']') {
            if count != 0 {
                self.delimiter(b',')?;
            }
            self.row(&mut raw)?;
            let message = match file_codec::project_large_message(&mut raw, join_result)? {
                Some((None, message)) => message,
                Some((Some(_), _)) => return Err(CodecError::format("indexed archive message")),
                None => serde_json::from_slice::<Stored>(&raw)?.into_message(),
            };
            if summary || count >= output.seed_len {
                output.stored(message, summary)?;
            }
            count += 1;
        }
        self.delimiter(b']')?;
        Ok(count)
    }

    // Find only the end of the row. The typed decoder checks the JSON.
    // Quotes and escapes can cross any number of decoded chunk boundaries.
    fn row(&mut self, raw: &mut Vec<u8>) -> Result<(), CodecError> {
        if !matches!(self.peek()?, Some(b'{' | b'[')) {
            return Err(CodecError::format("expected an archive message"));
        }
        raw.clear();
        let mut depth = 0usize;
        let mut quoted = false;
        let mut escaped = false;
        loop {
            let bytes = self.0.fill_buf()?;
            if bytes.is_empty() {
                return Err(CodecError::Truncated("unterminated archive message"));
            }
            let mut n = bytes.len();
            for (i, &byte) in bytes.iter().enumerate() {
                match byte {
                    _ if escaped => escaped = false,
                    b'\\' if quoted => escaped = true,
                    b'"' => quoted = !quoted,
                    _ if quoted => (),
                    b'{' | b'[' => depth += 1,
                    b'}' | b']' => {
                        depth -= 1;
                        if depth == 0 {
                            n = i + 1;
                            break;
                        }
                    }
                    _ => (),
                }
            }
            if n > raw.capacity() - raw.len() {
                raw.try_reserve_exact(n.max(raw.capacity() / 4))
                    .map_err(|e| CodecError::Allocation(e.to_string()))?;
            }
            raw.extend_from_slice(&bytes[..n]);
            self.0.consume(n);
            if depth == 0 {
                return Ok(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn extract(json: &str, count: usize, chunk: usize) -> Result<Vec<Event>, CodecError> {
        let entry = archive::ArchiveSummary {
            namespace: "branch".into(),
            run: 32,
            epoch: 11,
            leaf_ordinal: None,
            messages: count,
            records: 0,
            pending_inputs: 0,
        };
        let mut events = Vec::new();
        let mut output = Output {
            id: "session",
            branch: BranchIdentity::Archive(entry.namespace.clone()),
            seq: 0,
            seed_len: 0,
            emit: &mut |event| {
                events.push(event);
                Ok(())
            },
        };
        BranchReader(BufReader::with_capacity(chunk, json.as_bytes()))
            .branch(&entry, &mut output)?;
        Ok(events)
    }

    #[test]
    fn archive_framing_handles_every_escape_boundary() -> Result<(), CodecError> {
        let text = "🦀\"},] [\\\\\"\n";
        let row =
            serde_json::json!({"id":"a", "role":"User", "content":[{"Text":text}], "metadata":{}});
        let branch = format!(
            r#" {{"version":{},"run":32 , "ignored":-1.5e3,
            "messages":[ {row} , {row} ], "context":{{"view":{{"summary":[{row}]}},
            "durable":{{"summary":[{row}]}}}},"epoch":11}} "#,
            archive::VERSION
        );
        for chunk in 1..=32 {
            let events = extract(&branch, 2, chunk)?;
            assert_eq!(events.len(), 3);
            for (i, event) in events.iter().enumerate() {
                assert_eq!(event.seq, i);
                assert_eq!(event.text, text);
            }
            assert_eq!(events[2].kind, Kind::CompactionSummary);
        }
        Ok(())
    }

    #[test]
    fn archive_framing_rejects_invalid_rows_delimiters_and_trailing_data() {
        let row = r#"{"id":"a","role":"User","content":[],"metadata":{}}"#;
        let prefix = format!(
            r#"{{"version":{},"run":32,"epoch":11,"messages":"#,
            archive::VERSION
        );
        for suffix in [
            format!("[{row} {row}]}}"),
            format!("[{row},{row},]}}"),
            format!("[{row},{row}]}} null"),
            format!("[{row},{row}],}}"),
            format!("[{row},{row}],\"messages\":[]}}"),
            format!("[{row},{}]}}", &row[..row.len() - 1]),
            format!("[{row},{}]}}", row.replace("\"a\"", r#""\q""#)),
        ] {
            assert!(extract(&format!("{prefix}{suffix}"), 2, 1).is_err());
        }
    }
}
