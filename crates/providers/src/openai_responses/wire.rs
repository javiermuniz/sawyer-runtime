//! SSE framing for the HTTP transport. The event mapper is in `mapper.rs`.

pub(super) use super::mapper::project;
use super::mapper::Mapper;
use crate::event::AssistantMessageEvent as E;
use crate::sse::{parse_sse_data, SseContext};
use crate::types::*;
use futures::{Stream, StreamExt};

/// Frame bytes before decoding UTF-8, including split CRLF and multiline data.
pub(super) fn map<S>(
    bytes: S,
    context: SseContext,
    endpoint: String,
) -> impl Stream<Item = E> + Send
where
    S: Stream<Item = Result<Vec<u8>, String>> + Send + 'static,
{
    async_stream::stream! {
        let mut state=Mapper::new(context.provider,context.requested_model,endpoint);
        yield state.start();
        let mut line=Vec::new();
        let mut block=String::new();
        futures::pin_mut!(bytes);
        while let Some(chunk)=bytes.next().await {
            let chunk=match chunk {Ok(c)=>c,Err(e)=>{yield state.error(e,FailureClass::Transport);return;}};
            for byte in chunk {
                if byte != b'\n' {line.push(byte);continue;}
                if line.last()==Some(&b'\r') {line.pop();}
                let text=match std::str::from_utf8(&line) {Ok(s)=>s,Err(_)=>{yield state.error("Responses SSE contains invalid UTF-8".into(),FailureClass::Permanent);return;}};
                if !text.is_empty() {block.push_str(text);block.push('\n');line.clear();continue;}
                line.clear();
                if let Some(data)=parse_sse_data(&block) {
                    if data != "[DONE]" {
                        let value=match serde_json::from_str(&data) {Ok(v)=>v,Err(_)=>{yield state.error("Responses SSE contains invalid JSON".into(),FailureClass::Permanent);return;}};
                        for event in state.event(value) {let terminal=event.is_terminal();yield event;if terminal {return;}}
                    }
                }
                block.clear();
            }
        }
        if line.last()==Some(&b'\r') {line.pop();}
        let text=match std::str::from_utf8(&line) {Ok(s)=>s,Err(_)=>{yield state.error("Responses SSE contains invalid UTF-8".into(),FailureClass::Permanent);return;}};
        block.push_str(text);
        if let Some(data)=parse_sse_data(&block) {
            if data != "[DONE]" {
                let value=match serde_json::from_str(&data) {Ok(v)=>v,Err(_)=>{yield state.error("Responses SSE contains invalid JSON".into(),FailureClass::Permanent);return;}};
                for event in state.event(value) {let terminal=event.is_terminal();yield event;if terminal {return;}}
            }
        }
        yield state.error("Responses stream ended before response.completed".into(),FailureClass::Transport);
    }
}
