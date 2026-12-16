
// Added by tests/compat/check-v18-reader.sh of a later revision. This test
// runs in a checkout of tag v0.1.2, where it is a part of this module. It gives
// files that a version 19 writer made to the v0.1.2 reader.
#[test]
fn v18_reader_refuses_each_v19_image() {
    use crate::repository::migration::StoredCheckpoint;
    let directory = std::env::var("V19_FIXTURES").expect("the directory of the v19 fixtures");
    let read = |name: &str| std::fs::read(std::path::Path::new(&directory).join(name)).unwrap();
    // The error of a reader that must refuse its input.
    fn refusal<T, E: std::fmt::Display>(result: Result<T, E>, reader: &str) -> String {
        match result {
            Ok(_) => panic!("the v0.1.2 {reader} opened a version 19 image"),
            Err(error) => error.to_string(),
        }
    }
    let refusals = |session: &[u8]| -> [String; 2] {
        [
            refusal(decode(session), "reader"),
            refusal(
                decode_reader(Cursor::new(session), &TestProfile),
                "stream reader",
            ),
        ]
    };
    let version = "unsupported checkpoint schema 19";

    // A checkpoint document: the reader checks the version first.
    let logical = refusal(
        StoredCheckpoint::decode(&read("v19-snapshot.json")),
        "checkpoint reader",
    );
    assert!(logical.contains(version), "{logical}");

    // A session file whose snapshot holds no nested record: the version error.
    for error in refusals(&read("v19.session")) {
        assert!(error.contains(version), "{error}");
    }

    // A session file whose snapshot holds nested records has the section
    // `nested`. This reader parses the section list before it checks the
    // version, so its error names the section that it does not know.
    for error in refusals(&read("v19-nested.session")) {
        println!("v19-nested.session: {error}");
        assert!(error.contains("nested"), "{error}");
        assert!(error.contains("unknown variant"), "{error}");
    }
}
