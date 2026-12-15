use sawyer_runtime::{input, interrupted, protocol::*};

#[test]
fn runtime_owned_key_names_match_the_unchanged_shapes() {
    assert_eq!(interrupted::NAMESPACE, "runtime.interrupted.v1");
    assert_eq!(input::EXTERNAL_INPUT, "runtime.external-input.v1");
    let message = input::external(Id("mail".into()), "reviewer".into(), "body".into());
    assert_eq!(message.metadata.len(), 1);
    assert_eq!(
        input::source(&message),
        Some(input::ExternalSource {
            sender: "reviewer".into()
        })
    );
}

#[test]
fn prefixed_external_key_loses_attribution_without_the_envelope_version_boundary() {
    // This is why schema8 files must be refused before projecting a message.
    // The accessor is deliberately not a compatibility reader.
    let mut message = input::external(Id("mail".into()), "reviewer".into(), "body".into());
    let value = message
        .metadata
        .remove(input::EXTERNAL_INPUT)
        .expect("constructor key");
    message
        .metadata
        .insert("legacy.runtime.external-input.v1".into(), value);
    assert_eq!(input::source(&message), None);
    assert_eq!(message.content, vec![Content::Text("body".into())]);
}
