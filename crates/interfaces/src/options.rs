//! Provider request options.
pub use crate::cancellation::{AbortSignal, AbortWait};
use sawyer_runtime_messages::{CacheRetention, ThinkingBudgets, ThinkingLevel, Transport};

/// Metadata about the upstream HTTP response (for the deferred `onResponse`
/// hook). Kept minimal; expanded when providers land.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ProviderResponse {
    pub status: u16,
    pub headers: std::collections::BTreeMap<String, String>,
}

/// Options shared by every provider's stream function.
///
/// Not serializable (it carries a live [`AbortSignal`]); construct with
/// `StreamOptions { .. ..Default::default() }`.
#[derive(Clone, Default)]
pub struct StreamOptions {
    pub temperature: Option<f64>,
    pub max_tokens: Option<u64>,
    pub signal: Option<AbortSignal>,
    pub api_key: Option<String>,
    pub transport: Option<Transport>,
    pub cache_retention: Option<CacheRetention>,
    pub session_id: Option<String>,
    /// Parent run session ID set on subagent requests.
    /// Forwarded as a session affinity header when enabled by the caller's model configuration.
    pub parent_session_id: Option<String>,
    /// Total HTTP streaming budget, including headers and error bodies.
    /// Defaults to ten minutes; header, first-byte and idle deadlines still apply.
    pub timeout_ms: Option<u64>,
    pub websocket_connect_timeout_ms: Option<u64>,
    pub max_retries: Option<u32>,
    pub max_retry_delay_ms: Option<u64>,
    pub headers: Option<std::collections::BTreeMap<String, String>>,
    /// Provider-extracted key-value metadata hints.
    pub metadata: Option<serde_json::Map<String, serde_json::Value>>,
    /// Provider-scoped environment overrides (precedence over process env).
    pub env: Option<std::collections::BTreeMap<String, String>>,
}

impl std::fmt::Debug for StreamOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // Exhaustive: a new request field needs an explicit disclosure choice.
        let Self {
            temperature,
            max_tokens,
            signal,
            api_key,
            transport,
            cache_retention,
            session_id,
            parent_session_id,
            timeout_ms,
            websocket_connect_timeout_ms,
            max_retries,
            max_retry_delay_ms,
            headers,
            metadata,
            env,
        } = self;
        f.debug_struct("StreamOptions")
            .field("temperature", temperature)
            .field("max_tokens", max_tokens)
            .field("signal", signal)
            .field("api_key", &api_key.as_ref().map(|_| "[redacted]"))
            .field("transport", transport)
            .field("cache_retention", cache_retention)
            .field("session_id", &session_id.as_ref().map(|_| "[redacted]"))
            .field(
                "parent_session_id",
                &parent_session_id.as_ref().map(|_| "[redacted]"),
            )
            .field("timeout_ms", timeout_ms)
            .field("websocket_connect_timeout_ms", websocket_connect_timeout_ms)
            .field("max_retries", max_retries)
            .field("max_retry_delay_ms", max_retry_delay_ms)
            .field("header_count", &headers.as_ref().map(|values| values.len()))
            .field(
                "metadata_count",
                &metadata.as_ref().map(|values| values.len()),
            )
            .field("env_count", &env.as_ref().map(|values| values.len()))
            .finish()
    }
}

/// Unified options passed to `stream_simple` / `complete_simple`: the base
/// options plus a requested reasoning level and optional thinking budgets.
#[derive(Clone, Debug, Default)]
pub struct SimpleStreamOptions {
    pub base: StreamOptions,
    pub reasoning: Option<ThinkingLevel>,
    pub thinking_budgets: Option<ThinkingBudgets>,
}

impl SimpleStreamOptions {
    /// Convenience: wrap base options with no reasoning override.
    pub fn from_base(base: StreamOptions) -> Self {
        Self {
            base,
            reasoning: None,
            thinking_budgets: None,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_does_not_expose_request_secrets() {
        let secrets = [
            "key-secret-41",
            "header-name-secret-42",
            "header-value-secret-43",
            "env-name-secret-44",
            "env-value-secret-45",
            "metadata-name-secret-46",
            "metadata-value-secret-47",
            "session-secret-48",
            "parent-secret-49",
        ];
        let options = SimpleStreamOptions::from_base(StreamOptions {
            api_key: Some(secrets[0].into()),
            headers: Some([(secrets[1].into(), secrets[2].into())].into()),
            env: Some([(secrets[3].into(), secrets[4].into())].into()),
            metadata: Some(
                [(secrets[5].into(), serde_json::json!(secrets[6]))]
                    .into_iter()
                    .collect(),
            ),
            session_id: Some(secrets[7].into()),
            parent_session_id: Some(secrets[8].into()),
            max_tokens: Some(123),
            ..Default::default()
        });
        for rendered in [
            format!("{:?}", options.base),
            format!("{:#?}", options.base),
            format!("{options:?}"),
            format!("{options:#?}"),
        ] {
            for secret in secrets {
                assert!(!rendered.contains(secret), "Debug leaked {secret}");
            }
            assert!(
                rendered.contains("123"),
                "non-secret settings should remain useful"
            );
        }
    }
}
