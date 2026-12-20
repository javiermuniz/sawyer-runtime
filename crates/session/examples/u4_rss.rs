//! Run one phase per process. See `../bench/u4-rss.md`.
#![allow(clippy::unwrap_used)]
#[path = "../tests/support/u4.rs"]
mod u4;
use sawyer_runtime::protocol::Id;
use sawyer_runtime_session::{
    owned::SessionService, read_only::read_canonical, runtime_profile::SawyerProfile,
};
use std::{env, fs, path::PathBuf};

fn main() {
    let args: Vec<_> = env::args().collect();
    let [_, phase, root, archives, kind, rest @ ..] = args.as_slice() else {
        panic!("expected PHASE ROOT ARCHIVES KIND [BLOCKS]")
    };
    let blocks = match rest {
        [] => 1,
        [count] => count.parse::<usize>().unwrap(),
        _ => panic!("unexpected arguments"),
    };
    assert!(matches!(blocks, 1 | 2 | 10));
    let archives = archives.parse::<usize>().unwrap();
    let root = PathBuf::from(root);
    let service = SessionService::new(
        root.clone(),
        "folder".into(),
        "scope".into(),
        Default::default(),
    );
    let profile = SawyerProfile::new("scope".into(), Default::default());
    let dir = root.join("folder/.runtime");
    let source = dir.join("id-00000.session");
    match phase.as_str() {
        "prepare" => {
            fs::create_dir_all(&dir).unwrap();
            let image = u4::image(&service, &profile, archives, kind, blocks);
            fs::write(source, image.encode(&profile).unwrap()).unwrap();
        }
        "extract" => {
            use sawyer_runtime_session::extractor::{read, Kind};
            let per_block = u4::BYTES / blocks;
            let check = |bytes: &[u8], block| {
                assert_eq!(bytes.len(), per_block);
                let unit = u4::unit(kind, block);
                assert!(bytes.chunks(16).all(|chunk| chunk == unit));
            };
            let mut count = 0;
            let scan = read(&source, "id-00000", None, |event| {
                if kind == "result" {
                    assert_eq!(event.kind, Kind::ToolResult);
                    assert_eq!(event.call_id, Some(format!("call{count}")));
                    assert_eq!(event.text.len(), u4::BYTES + blocks - 1);
                    for (i, chunk) in event.text.as_bytes().chunks(per_block + 1).enumerate() {
                        check(&chunk[..per_block], i);
                        if i + 1 < blocks {
                            assert_eq!(chunk[per_block], b'\n');
                        }
                    }
                } else {
                    assert_eq!(event.kind, Kind::UserText);
                    assert_eq!(event.block, count % blocks);
                    check(event.text.as_bytes(), event.block);
                }
                count += 1;
                Ok(())
            })
            .unwrap();
            let events = if kind == "result" { 1 } else { blocks };
            assert_eq!(count, (archives + 1) * events);
            assert!(!scan.torn_tail);
            assert_eq!(
                scan.watermark.valid_bytes as u64,
                fs::metadata(source).unwrap().len()
            );
        }
        "open" => {
            let _repo = service.open_existing("id-00000", None).unwrap();
        }
        "fork" => {
            let view = read_canonical(&source, "id-00000", &profile).unwrap();
            service
                .fork(&view, "fork", "cancel", "example:session-fork")
                .unwrap();
        }
        "check" => {
            let src = read_canonical(&source, "id-00000", &profile).unwrap();
            let dst = read_canonical(&dir.join("fork.session"), "fork", &profile).unwrap();
            assert!(!src.torn_tail && !dst.torn_tail);
            let expected = sawyer_runtime_session::fork::checkpoint(
                &src.checkpoint,
                "fork",
                Id("cancel".into()),
                "example:session-fork",
                &profile,
            )
            .unwrap();
            assert!(
                *dst.checkpoint == expected,
                "installed checkpoint differs from the expected fork"
            );
        }
        _ => panic!("unknown phase: {phase}"),
    }
}
