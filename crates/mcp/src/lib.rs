//! Explicit Streamable HTTP MCP client and runtime tool adapter (J165).
//!
//! Supports initialize, paginated tools/list and request-wise JSON/SSE tools/call.
//! No ambient credentials, automatic resend/reconnect, GET stream, OAuth, stdio,
//! tasks, sampling or resource fetch. A decoded final response stays Known;
//! missing/invalid receipts are Uncertain. Unsupported content gets a marker.
//!
//! The client owns all connections. Dropping it aborts their work. Call `close`
//! for bounded best-effort protocol cleanup; tools have no default call deadline. A caller can bind individual tools to HTTP timeouts.
//! Catalogs are immutable snapshots selected by the caller. Remote annotations
//! and details confer no execution or presentation authority.
//!
//! Network work needs an entered Tokio runtime with I/O and time enabled.
//! Without a runtime, Connect returns Configuration and tools are not submitted.
//! Close without a runtime drops owned work without attempting protocol sends.
//!
//! The worker task owns the HTTP stream outside the request state lock.
//! An abort selects immediately without waiting for network I/O or JSON decoding.
//! It signals the worker to drop the HTTP stream.
//! An earlier selection always wins. Abort never replaces a selected final.
//!
//! Catalog pages/tools have no size/count cap; dropping refresh cancels it.
//! If initialized-notification delivery fails after initialize, a server-side
//! session can remain without DELETE. Server cleanup must not depend on Close.

mod http;
mod projection;
mod tool;

pub use http::{CallTimeouts, Client, Config, Connection, Error};
pub use reqwest::header::HeaderMap;
pub use tool::{Catalog, McpTool};

#[cfg(test)]
mod projection_tests;
