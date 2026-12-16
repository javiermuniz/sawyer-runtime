
// Added by tests/compat/check-v18-reader.sh of a later revision. This test
// runs in a checkout of tag v0.1.2, where it is a part of this module. It gives
// a version 5 branch, which a later writer sealed, to the v0.1.2 reader. That
// reader knows version 4 only.
#[test]
fn v4_branch_reader_refuses_each_v5_branch() {
    let path = std::env::var("V5_BRANCH").expect("the path of the version 5 branch");
    let raw = std::fs::read_to_string(path).unwrap();

    // A branch with a nested call that has an unknown result. This reader
    // parses the fields before it checks the version, so its error names the
    // field that it does not know.
    let error = match Branch::decode(&raw) {
        Ok(_) => panic!("the v0.1.2 reader opened a version 5 branch"),
        Err(error) => error.to_string(),
    };
    println!("v5 branch with a nested call: {error}");
    assert!(error.contains("unknown field `parent`"), "{error}");

    // The same branch with no nested call has only fields that this reader
    // knows. The version number is then the only refusal.
    let mut plain: serde_json::Value = serde_json::from_str(&raw).unwrap();
    for list in ["historical_unknown", "current_unknown"] {
        plain[list]
            .as_array_mut()
            .unwrap()
            .retain(|unknown| unknown.get("parent").is_none());
    }
    let error = Branch::decode(&plain.to_string());
    assert!(
        matches!(error, Err(ArchiveError::UnsupportedVersion(5))),
        "{error:?}"
    );
    println!("v5 branch with no nested call: unsupported version 5");

    // The check above is not empty: this reader opens the same data as version 4.
    plain["version"] = json!(4);
    Branch::decode(&plain.to_string()).expect("the same branch as version 4");
}
