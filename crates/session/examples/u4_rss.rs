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
    let [_, phase, root, archives, kind] = args.as_slice() else {
        panic!("expected PHASE ROOT ARCHIVES KIND")
    };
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
            let image = u4::image(&service, &profile, archives.parse().unwrap(), kind);
            fs::write(source, image.encode(&profile).unwrap()).unwrap();
        }
        "extract" => {
            use sawyer_runtime_session::extractor::{read, Kind};
            let mut count = 0;
            let scan = read(&source, "id-00000", None, |event| {
                assert_eq!(
                    event.kind,
                    if kind == "result" {
                        Kind::ToolResult
                    } else {
                        Kind::UserText
                    }
                );
                assert_eq!(event.text.len(), 10 * 1024 * 1024);
                let unit = if kind == "plain" {
                    b"xxxxxxxxxxxxxxxx"
                } else {
                    b"xxxxxxxxxxxxxxx\n"
                };
                assert!(event.text.as_bytes().chunks(16).all(|chunk| chunk == unit));
                count += 1;
                Ok(())
            })
            .unwrap();
            assert_eq!(count, archives.parse::<usize>().unwrap() + 1);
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
