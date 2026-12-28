
// Added by tests/compat/check-v0.5.1-reader.sh of a later revision. This test
// runs in a checkout of tag v0.5.1, where it is part of this module. It gives
// checkpoints and messages from v0.6.0 to the v0.5.1 reader.
#[test]
fn v051_reader_refuses_only_a_run_with_a_not_run_call() {
    let directory =
        std::env::var("V060_SESSIONS").expect("the directory of the v0.6.0 checkpoints");
    let bytes = |name: &str| std::fs::read(std::path::Path::new(&directory).join(name)).unwrap();
    // Both releases use checkpoint version 19.
    let read = |name: &str| -> Result<sawyer_runtime::checkpoint::Checkpoint, String> {
        serde_json::from_slice(&bytes(name)).map_err(|error| error.to_string())
    };
    let refused = |name: &str| -> Vec<String> {
        let messages: Vec<rt::Message> = serde_json::from_slice(&bytes(name)).unwrap();
        assert!(!messages.is_empty());
        messages
            .iter()
            .filter_map(|message| validate(message).err())
            .collect()
    };

    // A session with completed model and nested calls and no not_run call opens.
    let plain = read("plain.json").unwrap();
    validate_checkpoint(None, &plain).unwrap();
    assert_eq!(refused("messages-plain.json"), Vec::<String>::new());

    // A live checkpoint with ToolOutcome::NotRun in tools is refused by the kernel.
    let model = read("not-run-model.json").unwrap_err();
    println!("not-run-model.json: kernel: {model}");
    assert!(
        model.starts_with("unknown variant `NotRun`"),
        "{model}"
    );

    // A live checkpoint with NestedState::NotRun in nested is refused by the kernel.
    let nested = read("not-run-nested.json").unwrap_err();
    println!("not-run-nested.json: kernel: {nested}");
    assert!(
        nested.starts_with("unknown variant `NotRun`"),
        "{nested}"
    );

    // A result message whose runtime.nested_calls list contains a not_run end
    // is refused by the host codec.
    let codec = refused("messages-not-run-nested.json");
    println!("not-run-nested.json: host codec: {codec:?}");
    assert_eq!(codec.len(), 1, "{codec:?}");
    assert!(
        codec[0].starts_with(
            "stale or invalid operation: invalid nested call list: unknown variant `not_run`"
        ),
        "{codec:?}"
    );
}
