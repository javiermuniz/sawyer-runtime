//! Sawyer session data and persistence policies; no execution loop or provider dependency.
pub mod child_record;
pub mod count;
pub mod count_stream;
pub mod discovery;
pub mod execution_policy;
pub mod extractor;
pub mod fork;
pub mod location;
pub mod metadata;
pub mod owned;
pub mod preview;
pub mod read_only;
pub mod replay;
pub mod runtime_archive;
pub mod runtime_import;
pub mod runtime_profile;
pub mod session;
pub mod summary;
pub mod transcript;
pub mod tree_view;
use sawyer_runtime_host::{codec as runtime_codec, projection as runtime_adapter};

/// Reopening a session can pin inline legacy and archive text.
#[cfg(test)]
#[track_caller]
fn assert_same_checkpoint(
    actual: &sawyer_runtime::checkpoint::Checkpoint,
    expected: &sawyer_runtime::checkpoint::Checkpoint,
) {
    let mut actual = actual.clone();
    if let (Some(host), Some(reference)) = (actual.host.as_object_mut(), expected.host.as_object())
    {
        for (key, record) in reference.records() {
            assert!(
                host.records()[key].same_content(record).unwrap(),
                "namespace {key}"
            );
            host.insert_shared(key.clone(), record.clone());
        }
    }
    assert_eq!(&actual, expected);
}
