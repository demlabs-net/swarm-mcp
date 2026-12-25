//! Outbound REST client for `rt-ops-daemon` (plan M6.3).
//!
//! Concept ported from Decepticon (Apache-2.0) `tools/ops/tools.py` +
//! `clients/launcher/internal/infracontrol/` — sidecar workloads are started
//! and stopped through a narrow daemon, never by agents running docker
//! themselves. Our daemon lives on the swarms VM
//! (`swarm-red-team/ops/rt-ops-daemon.py`); this module is the only outbound
//! caller: Bearer-auth JSON over HTTP, no retries (a start is not idempotent
//! from the caller's view — the agent sees the daemon's answer and decides).
//!
//! Fail-closed contract: the profile allowlist here mirrors the daemon's, and
//! `ops_start` refuses before any HTTP call when the engagement `RoE` document
//! is missing or has no machine block (same `ROE_CONFIG_MISSING` semantics as
//! `roe_check`).

use std::time::Duration;

use serde::Deserialize;
use serde_json::{Value, json};
use url::Url;

/// Must match `ALLOWED_PROFILES` in swarm-red-team/ops/rt-ops-daemon.py.
pub const ALLOWED_PROFILES: [&str; 3] = ["c2-sliver", "ad", "reversing"];

/// The daemon shells out to `docker compose` with a 300 s budget; the client
/// waits slightly longer so a slow-but-successful start is reported as the
/// daemon's answer, not as a client timeout.
const CALL_TIMEOUT: Duration = Duration::from_secs(330);

#[derive(Debug, Clone)]
pub struct OpsError {
    pub code: &'static str,
    pub detail: String,
}

impl OpsError {
    pub fn new(code: &'static str, detail: &str) -> Self {
        Self {
            code,
            detail: detail.to_string(),
        }
    }
}

impl std::fmt::Display for OpsError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(formatter, "{}: {}", self.code, self.detail)
    }
}

impl std::error::Error for OpsError {}

#[derive(Debug, Deserialize)]
pub struct OpsStartArgs {
    pub engagement: String,
    pub profile: String,
}

#[derive(Debug, Deserialize)]
pub struct OpsStopArgs {
    pub engagement: String,
    pub profile: String,
}

#[derive(Debug, Deserialize)]
pub struct OpsStatusArgs {}

#[derive(Debug, Deserialize)]
pub struct OpsCleanupArgs {
    pub engagement: String,
}

#[derive(Clone)]
pub struct OpsClient {
    base: Url,
    token: String,
    http: reqwest::Client,
}

impl std::fmt::Debug for OpsClient {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("OpsClient")
            .field("base", &self.base)
            .finish_non_exhaustive()
    }
}

impl OpsClient {
    pub fn new(base: Url, token: String) -> Self {
        Self {
            base,
            token,
            http: reqwest::Client::builder()
                .timeout(CALL_TIMEOUT)
                .build()
                .expect("static reqwest builder"),
        }
    }

    fn endpoint(&self, path: &str) -> Result<Url, OpsError> {
        self.base
            .join(path)
            .map_err(|error| OpsError::new("OPS_BAD_BASE_URL", &error.to_string()))
    }

    /// One request; `Ok(value)` only for 2xx with a JSON body. Non-2xx bodies
    /// are surfaced verbatim (the daemon answers JSON on failures too).
    async fn call(&self, request: reqwest::RequestBuilder) -> Result<Value, OpsError> {
        let response = request
            .send()
            .await
            .map_err(|error| OpsError::new("OPS_UNREACHABLE", &error.to_string()))?;
        let status = response.status();
        let value = response
            .json::<Value>()
            .await
            .map_err(|error| OpsError::new("OPS_BAD_RESPONSE", &error.to_string()))?;
        if !status.is_success() {
            return Err(OpsError {
                code: "OPS_DAEMON_ERROR",
                detail: value.to_string(),
            });
        }
        Ok(value)
    }

    pub async fn start(&self, profile: &str, engagement: &str) -> Result<Value, OpsError> {
        self.call(
            self.http
                .post(self.endpoint("/start")?)
                .bearer_auth(&self.token)
                .json(&json!({"profile": profile, "engagement": engagement})),
        )
        .await
    }

    pub async fn stop(&self, profile: &str, engagement: &str) -> Result<Value, OpsError> {
        self.call(
            self.http
                .post(self.endpoint("/stop")?)
                .bearer_auth(&self.token)
                .json(&json!({"profile": profile, "engagement": engagement})),
        )
        .await
    }

    pub async fn cleanup(&self, engagement: Option<&str>) -> Result<Value, OpsError> {
        let body = match engagement {
            Some(engagement) => json!({"engagement": engagement}),
            None => json!({}),
        };
        self.call(
            self.http
                .post(self.endpoint("/cleanup")?)
                .bearer_auth(&self.token)
                .json(&body),
        )
        .await
    }

    pub async fn status(&self) -> Result<Value, OpsError> {
        self.call(
            self.http
                .get(self.endpoint("/status")?)
                .bearer_auth(&self.token),
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{Router, routing::post};
    use std::sync::{Arc, Mutex};

    /// Mock rt-ops-daemon: records (path, auth, body) and answers canned JSON.
    async fn spawn_mock(
        status: u16,
    ) -> (String, Arc<Mutex<Vec<(String, String, Value)>>>) {
        let calls: Arc<Mutex<Vec<(String, String, Value)>>> = Arc::new(Mutex::new(Vec::new()));
        let recorder = calls.clone();
        let app = Router::new().route(
            "/{path}",
            post(
                move |uri: axum::http::Uri,
                      headers: axum::http::HeaderMap,
                      body: axum::Json<Value>| {
                    let recorder = recorder.clone();
                    async move {
                        let auth = headers
                            .get("authorization")
                            .and_then(|value| value.to_str().ok())
                            .unwrap_or("")
                            .to_string();
                        recorder
                            .lock()
                            .expect("mock lock")
                            .push((uri.path().to_string(), auth, body.0));
                        (
                            axum::http::StatusCode::from_u16(status).expect("mock status"),
                            axum::Json(json!({"mock": uri.path(), "ok": status == 200})),
                        )
                    }
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock ops daemon");
        let address = listener.local_addr().expect("mock ops address");
        tokio::spawn(async move { axum::serve(listener, app).await.expect("mock serve") });
        (format!("http://{address}"), calls)
    }

    fn client(base: &str) -> OpsClient {
        OpsClient::new(Url::parse(base).expect("mock url"), "t".repeat(32))
    }

    #[tokio::test]
    async fn start_posts_profile_and_engagement_with_bearer() -> anyhow::Result<()> {
        let (base, calls) = spawn_mock(200).await;
        let value = client(&base).start("ad", "gitlab-demo").await?;
        assert_eq!(value["mock"], "/start");
        let calls = calls.lock().expect("mock lock");
        let (path, auth, body) = &calls[0];
        assert_eq!(path, "/start");
        assert_eq!(auth, &format!("Bearer {}", "t".repeat(32)));
        assert_eq!(body["profile"], "ad");
        assert_eq!(body["engagement"], "gitlab-demo");
        Ok(())
    }

    #[tokio::test]
    async fn daemon_error_status_surfaces_body() -> anyhow::Result<()> {
        let (base, _calls) = spawn_mock(500).await;
        let error = client(&base).stop("ad", "gitlab-demo").await.expect_err("500");
        assert_eq!(error.code, "OPS_DAEMON_ERROR");
        assert!(error.detail.contains("\"ok\":false"), "{}", error.detail);
        Ok(())
    }

    #[tokio::test]
    async fn unreachable_daemon_is_explicit() -> anyhow::Result<()> {
        let error = client("http://127.0.0.1:1")
            .cleanup(Some("gitlab-demo"))
            .await
            .expect_err("refused");
        assert_eq!(error.code, "OPS_UNREACHABLE");
        Ok(())
    }

    #[test]
    fn allowlist_matches_daemon() {
        // cross-checked against ALLOWED_PROFILES in the Python daemon.
        // The daemon lives in the sibling swarm-red-team repo; when that
        // checkout is absent (fresh clone, CI runner) the cross-check is
        // skipped instead of failing the build.
        let daemon_path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../swarm-red-team/ops/rt-ops-daemon.py"
        );
        let daemon = match std::fs::read_to_string(daemon_path) {
            Ok(src) => src,
            Err(_) => {
                eprintln!("skip: daemon source not present next to the repo ({daemon_path})");
                return;
            }
        };
        for profile in ALLOWED_PROFILES {
            assert!(daemon.contains(&format!("\"{profile}\"")), "{profile} missing in daemon");
        }
        assert!(daemon.contains("ALLOWED_PROFILES = ("));
    }
}
