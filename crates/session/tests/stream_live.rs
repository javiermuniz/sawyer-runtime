//! Deterministic real-file append interleaving; no timer or scheduling margin.
use sawyer_runtime::{
    protocol::{Id, Limits},
    repository::{file_codec, Profile},
};
use sawyer_runtime_messages::{Message, UserContent, UserMessage};
use sawyer_runtime_session::{
    count_stream, owned::SessionService, runtime_profile::SawyerProfile, summary,
};
use std::{
    fs::{self, File, OpenOptions},
    io::{self, Read, Write},
};

struct FinishAfterEof {
    reader: File,
    writer: File,
    rest: Option<Vec<u8>>,
}
impl Read for FinishAfterEof {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.reader.read(buf)?;
        if n == 0 && !buf.is_empty() {
            if let Some(rest) = self.rest.take() {
                self.writer.write_all(&rest)?;
                self.writer.sync_all()?;
            }
        }
        Ok(n)
    }
}
#[test]
fn platform_stream_live_append_returns_accepted_prefix_without_waiting() {
    let root = tempfile::tempdir().unwrap();
    let folder = root.path().join("folder");
    fs::create_dir(&folder).unwrap();
    let source = folder.join("stamp_source.jsonl");
    fs::write(&source,concat!("{\"type\":\"session\",\"version\":3,\"id\":\"source\",\"timestamp\":\"created\",\"cwd\":\"work\"}\n",
      "{\"type\":\"message\",\"id\":\"one\",\"parentId\":null,\"timestamp\":\"then\",\"message\":{\"role\":\"user\",\"timestamp\":1,\"content\":\"first\"}}\n")).unwrap();
    let service = SessionService::new(
        root.path().into(),
        "folder".into(),
        "scope".into(),
        Limits::default(),
    );
    let repo = service.open_explicit_legacy(&source).unwrap();
    let before = repo.snapshot().unwrap().unwrap();
    let path = folder.join(".runtime/source.session");
    let base = fs::read(&path).unwrap();
    let mut after = before.clone();
    after.revision += 1;
    let sawyer_runtime::repository::envelope::Body::Live(live) = &mut after.body else {
        panic!("live")
    };
    let mut cp = (*live.checkpoint).clone();
    cp.messages.push(
        sawyer_runtime_host::codec::encode(
            Id("second".into()),
            &Message::User(UserMessage {
                content: UserContent::Text("second".into()),
                timestamp: 2,
            }),
        )
        .unwrap(),
    );
    let profile = SawyerProfile::new("scope".into(), Limits::default());
    profile.validate_checkpoint(&cp, "source").unwrap();
    live.checkpoint = cp.into();
    let position = file_codec::decode(&base, &profile).unwrap().position;
    let append = file_codec::append(&before, &after, position, &profile).unwrap();
    // Hold the real repository lease; manually split one production-encoded
    // append to place a reader at the exact EOF before the writer finishes.
    let cut = append.len() / 2;
    let mut writer = OpenOptions::new().append(true).open(&path).unwrap();
    writer.write_all(&append[..cut]).unwrap();
    writer.sync_all().unwrap();
    let reader = FinishAfterEof {
        reader: File::open(&path).unwrap(),
        writer,
        rest: Some(append[cut..].to_vec()),
    };
    let observed = count_stream::read(reader, "source", &profile).unwrap();
    assert!(observed.torn);
    assert_eq!(observed.count, 1);
    assert_eq!(observed.position.valid_bytes, base.len());
    assert_eq!(fs::read(&path).unwrap(), [base, append].concat());
    assert_eq!(
        summary::read(File::open(&path).unwrap(), "source", &profile)
            .unwrap()
            .turns,
        2
    );
    drop(repo);
}
