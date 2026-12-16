
// Added by tests/compat/check-v0.2.0-reader.sh of a later revision. This test
// runs in a checkout of tag v0.2.0, where it is a part of this module. It
// gives checkpoints that a run of v0.2.1 made to the v0.2.0 reader.
#[test]
fn v020_reader_refuses_only_a_run_with_a_nested_call() {
    let directory =
        std::env::var("V021_SESSIONS").expect("the directory of the v0.2.1 checkpoints");
    // The checkpoint version is 19 in both releases, and v0.2.1 adds no
    // field. Thus the kernel of v0.2.0 reads each checkpoint.
    let read = |name: &str| -> sawyer_runtime::checkpoint::Checkpoint {
        let bytes = std::fs::read(std::path::Path::new(&directory).join(name)).unwrap();
        serde_json::from_slice(&bytes).unwrap()
    };
    // A run with no nested call: the host codec reads each message. A
    // session opens with this check.
    validate_checkpoint(None, &read("plain.json")).unwrap();
    // A run in which a tool made a nested call: the host codec refuses the
    // result message of that tool. The release notes of v0.2.1 have this
    // error text.
    let error = validate_checkpoint(None, &read("nested.json")).unwrap_err();
    println!("nested.json: {error}");
    assert_eq!(error, "unknown message metadata key: runtime.nested_calls");
}
