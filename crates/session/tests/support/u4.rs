//! Source image for the U4 RSS measurements.
#![allow(clippy::unwrap_used)]
use sawyer_runtime::{
    protocol::{Durability, Id},
    repository::{
        envelope::{Body, Envelope, Live, SCHEMA},
        Profile,
    },
};
use sawyer_runtime_messages::{
    InputContent, Message, TextContent, ToolResultMessage, UserContent, UserMessage,
};
use sawyer_runtime_session::{
    owned::{Initial, SessionService},
    runtime_archive as archive,
    runtime_import::Settings,
    runtime_profile::SawyerProfile,
};

pub fn image(service: &SessionService, profile: &SawyerProfile, n: usize, kind: &str) -> Envelope {
    let mut cp = service
        .initial_checkpoint(
            "id-00000",
            &Initial {
                created_at: "2026-11-19T00:00:00Z".into(),
                cwd: "/synthetic".into(),
                name: None,
                parent_id: None,
                parent_session_path: None,
                settings: Settings {
                    model: None,
                    thinking_level: None,
                    active_tool_names: None,
                },
            },
        )
        .unwrap();
    for index in 0..=n {
        let text = match kind {
            "plain" => "x".repeat(10 * 1024 * 1024),
            "escaped" | "result" => "xxxxxxxxxxxxxxx\n".repeat(10 * 1024 * 1024 / 16),
            _ => panic!("unknown fixture {kind}"),
        };
        let message = if kind == "result" {
            Message::ToolResult(ToolResultMessage {
                tool_call_id: format!("call{index}"),
                tool_name: "lookup".into(),
                content: vec![InputContent::Text(TextContent {
                    text,
                    text_signature: None,
                })],
                details: None,
                is_error: false,
                timestamp: 0,
            })
        } else {
            Message::User(UserMessage {
                content: UserContent::Text(text),
                timestamp: 0,
            })
        };
        cp.messages
            .push(sawyer_runtime_host::codec::encode(Id(format!("m{index}")), &message).unwrap());
        if index < n {
            cp.edit(
                archive::prepare(&cp, "fixture").unwrap(),
                Durability::Volatile,
            )
            .unwrap();
        }
    }
    Envelope {
        schema: SCHEMA,
        profile: profile.format(),
        identity: "id-00000".into(),
        revision: 1,
        changed_secs: 0,
        body: Body::Live(Box::new(Live {
            display: profile.metadata(&cp).unwrap(),
            checkpoint: cp.into(),
        })),
    }
}
