
// Added by tests/compat/check-v0.2.1-reader.sh of a later revision. This test
// runs in a checkout of tag v0.2.1, where it is a part of this module. It
// gives checkpoints that a run of v0.3.0 made to the v0.2.1 reader.
#[test]
fn v021_reader_refuses_only_a_run_with_a_withheld_call() {
    let directory =
        std::env::var("V030_SESSIONS").expect("the directory of the v0.3.0 checkpoints");
    let bytes = |name: &str| std::fs::read(std::path::Path::new(&directory).join(name)).unwrap();
    // The checkpoint version is 19 in both releases, and v0.3.0 adds no
    // field.
    let read = |name: &str| -> Result<sawyer_runtime::checkpoint::Checkpoint, String> {
        serde_json::from_slice(&bytes(name)).map_err(|error| error.to_string())
    };
    // The messages of a run, with no other part of its checkpoint.
    let refused = |name: &str| -> Vec<String> {
        let messages: Vec<rt::Message> = serde_json::from_slice(&bytes(name)).unwrap();
        assert!(!messages.is_empty());
        let errors = messages.iter().filter_map(|message| validate(message).err());
        errors.collect()
    };
    // A policy revision with the label of a tool list: it is a text with no
    // meaning for the kernel and for the host codec of v0.2.1. A session
    // opens with this check.
    let labeled = read("labeled.json").unwrap();
    assert_eq!(labeled.policy_revision, "initial#tools:plan:0");
    validate_checkpoint(None, &labeled).unwrap();
    assert_eq!(refused("messages-labeled.json"), Vec::<String>::new());
    // A run with a withheld call: v0.2.1 does not know the cause. The
    // kernel refuses the checkpoint while it has the event of the refusal.
    // The host codec refuses the result message of the call, which stays.
    // The release notes of v0.3.0 have the two error texts.
    let kernel = read("withheld.json").unwrap_err();
    println!("withheld.json: kernel: {kernel}");
    assert!(kernel.starts_with("unknown variant `ToolWithheld`"), "{kernel}");
    let codec = refused("messages-withheld.json");
    println!("withheld.json: host codec: {codec:?}");
    assert_eq!(codec.len(), 1, "{codec:?}");
    assert!(
        codec[0].starts_with("unknown variant `tool_withheld`"),
        "{codec:?}"
    );
}
