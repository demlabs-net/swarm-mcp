//! Outbound MCP client for the swarm's SLC server (`slc-mcp`).
//!
//! Purpose (plan M5.4): the coverage ledger and FIND counters persist as KB
//! documents so they survive swarm restarts and stay visible/searchable to
//! every role through the regular SLC read path. swarm-mcp is the only
//! writer; this client is the only outbound SLC dependency of the daemon —
//! deliberately narrow: read one document, upsert one document.
//!
//! The session is opened per call (a handful of calls per engagement hour —
//! connection reuse would add state for no benefit).

use std::time::Duration;

use rmcp::{
    ServiceExt,
    model::{CallToolRequestParams, ClientCapabilities, ClientConfig, Implementation},
    transport::{
        StreamableHttpClientTransport,
        streamable_http_client::StreamableHttpClientTransportConfig,
    },
};
use serde_json::{Value, json};
use url::Url;

const CALL_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Clone)]
pub struct SlcClient {
    url: Url,
    token: String,
    http: reqwest::Client,
}

impl std::fmt::Debug for SlcClient {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("SlcClient")
            .field("url", &self.url)
            .finish_non_exhaustive()
    }
}

impl SlcClient {
    pub fn new(url: Url, token: String) -> Self {
        // slc-mcp identifies the principal by the `X-Seat-ID` header in
        // `legacy_seat_id`/`embedded` auth modes (the rt deployment runs
        // legacy_seat_id, where the seat name doubles as the secret — the
        // same convention the bench runner uses). The bearer goes only in
        // `bearer_plus_seat`. One value in both headers keeps the client
        // working in every mode (seat-token maps may bind <seat> -> <seat>).
        let mut headers = reqwest::header::HeaderMap::new();
        if let Ok(value) = reqwest::header::HeaderValue::from_str(&token) {
            headers.insert("X-Seat-ID", value);
        }
        Self {
            url,
            token,
            http: reqwest::Client::builder()
                .timeout(CALL_TIMEOUT)
                .default_headers(headers)
                .build()
                .expect("static reqwest builder"),
        }
    }

    /// One tool call on a fresh session.
    /// `Ok(Ok(value))` — tool succeeded with structured content (falls back
    /// to parsed text content); `Ok(Err(text))` — the tool answered with an
    /// application error (isError); `Err(_)` — transport/protocol failure.
    async fn call(
        &self,
        tool: &str,
        arguments: Value,
    ) -> Result<Result<Value, String>, String> {
        let transport = StreamableHttpClientTransport::with_client(
            self.http.clone(),
            StreamableHttpClientTransportConfig::with_uri(self.url.as_str())
                .auth_header(self.token.as_str()),
        );
        let client = ClientConfig::new(
            ClientCapabilities::default(),
            Implementation::new("swarm-mcp-ledger", env!("CARGO_PKG_VERSION")),
        )
        .serve(transport)
        .await
        .map_err(|error| format!("connect {}: {error}", self.url))?;
        let result = client
            .call_tool(
                CallToolRequestParams::new(tool.to_string())
                    .with_arguments(serde_json::from_value(arguments).expect("object arguments")),
            )
            .await
            .map_err(|error| format!("{tool}: {error}"));
        // Close the session whether or not the call worked.
        let _ = client.cancel().await;
        let result = result.map_err(|error| error.clone())?;
        let value = if let Some(value) = result.structured_content {
            value
        } else {
            let text = result
                .content
                .iter()
                .filter_map(|block| match block {
                    rmcp::model::ContentBlock::Text(text) => Some(text.text.as_str()),
                    _ => None,
                })
                .collect::<Vec<_>>()
                .join("");
            match serde_json::from_str(&text) {
                Ok(value) => value,
                Err(_) => json!({"text": text}),
            }
        };
        if result.is_error.unwrap_or(false) {
            let detail = value
                .as_object()
                .and_then(|map| map.get("error"))
                .and_then(Value::as_str)
                .map_or_else(|| value.to_string(), str::to_string);
            return Ok(Err(detail));
        }
        Ok(Ok(value))
    }

    /// Returns the document body, `None` when the document does not exist
    /// (any application-level error on read is treated as "not readable").
    pub async fn document_content(&self, document_id: &str) -> Result<Option<String>, String> {
        match self
            .call("get_document", json!({"document_id": document_id}))
            .await?
        {
            Ok(value) => {
                if value["_pagination"]["has_more"].as_bool().unwrap_or(false) {
                    // Machine documents we manage are small; a paginated reply
                    // means something else lives under this id — never
                    // overwrite half of it.
                    return Err(format!(
                        "document {document_id} is paginated; ledger client refuses to rewrite it"
                    ));
                }
                match value["content"].as_str() {
                    Some(content) => Ok(Some(content.to_string())),
                    None => Err(format!(
                        "get_document({document_id}) reply has no content field"
                    )),
                }
            }
            Err(_) => Ok(None),
        }
    }

    /// Creates the document, or replaces its `## state` section when it
    /// already exists. The exact live `replace_section` convention (heading
    /// present/absent in `content`) is pinned in the mock below and must be
    /// re-verified against the real slc-mcp during M8 rollout.
    pub async fn upsert_document(
        &self,
        document_id: &str,
        content: &str,
    ) -> Result<(), String> {
        let arguments = json!({
            "document_id": document_id,
            "category": "documentation",
            // rt SLC visibility is seat-scoped — private docs are only visible
            // to their owner seat. Ledger/counter docs must be readable by all
            // nine roles and by humans (audit, render_info_doc projections),
            // so ownership is declared public; the single writer is still this
            // process, enforced by the tool surface, not by seat visibility.
            "seat_id": "",
            "content": content,
        });
        match self.call("add_document", arguments).await {
            Ok(Ok(_)) => return Ok(()),
            Ok(_) => {}
            Err(error) => return Err(format!("add_document({document_id}): {error}")),
        }
        match self
            .call(
                "update_document",
                json!({
                    "document_id": document_id,
                    "diff": [{
                        "op": "replace_section",
                        "heading": "## state",
                        "content": state_section(content),
                    }],
                }),
            )
            .await?
        {
            Ok(_) => Ok(()),
            Err(detail) => Err(format!("update_document({document_id}): {detail}")),
        }
    }
}

/// The `## state` section body sent to `replace_section`: heading included,
/// matching the deterministic render in `ledger::render_*_doc`.
fn state_section(full_document: &str) -> String {
    match full_document.split_once("\n## state\n") {
        Some((_, tail)) => format!("## state\n{tail}"),
        None => full_document.to_string(),
    }
}

// ── tests: mock slc-mcp with our document semantics ───────────────────────

/// Shared with other modules' tests (mcp.rs exercises the ledger tools
/// against this mock end to end).
#[cfg(test)]
pub(crate) mod test_support {
    use super::*;
    use rmcp::{
        ErrorData as McpError, RoleServer, ServerHandler,
        model::{
            CallToolRequestParams, CallToolResponse, CallToolResult, Implementation,
            ListToolsResult, PaginatedRequestParams, ServerCapabilities, ServerConfig, Tool,
        },
        service::RequestContext,
        transport::streamable_http_server::{
            StreamableHttpServerConfig, StreamableHttpService, session::local::LocalSessionManager,
        },
    };
    use std::{
        collections::BTreeMap,
        sync::{Arc, Mutex},
    };

    /// Minimal stand-in for slc-mcp: in-memory documents, error replies as
    /// `structured_error` objects, `replace_section` replaces from the heading
    /// line up to the next same-level heading or EOF (heading included).
    #[derive(Clone, Default)]
    pub(crate) struct MockSlc {
        docs: Arc<Mutex<BTreeMap<String, String>>>,
        /// when set, `get_document` answers with `_pagination.has_more`
        paginate: bool,
        /// full argument objects of every `add_document` call, in order
        adds: Arc<Mutex<Vec<Value>>>,
    }

    impl ServerHandler for MockSlc {
        fn get_info(&self) -> ServerConfig {
            ServerConfig::new(ServerCapabilities::builder().enable_tools().build())
                .with_server_info(Implementation::new("mock-slc", "test"))
        }

        async fn list_tools(
            &self,
            _request: Option<PaginatedRequestParams>,
            _context: RequestContext<RoleServer>,
        ) -> Result<ListToolsResult, McpError> {
            Ok(ListToolsResult::with_all_items(
                ["get_document", "add_document", "update_document"]
                    .map(|name| Tool::new(name, "mock", Arc::new(rmcp::model::JsonObject::new())))
                    .to_vec(),
            ))
        }

        async fn call_tool(
            &self,
            request: CallToolRequestParams,
            _context: RequestContext<RoleServer>,
        ) -> Result<CallToolResponse, McpError> {
            let args: Value =
                serde_json::to_value(request.arguments.unwrap_or_default()).expect("args");
            let id = args["document_id"].as_str().unwrap_or_default().to_string();
            let mut docs = self.docs.lock().expect("mock docs");
            let result = match request.name.as_ref() {
                "get_document" => match docs.get(&id) {
                    Some(content) => {
                        let mut reply =
                            json!({"document_id": id, "content": content, "seat_id": null});
                        if self.paginate {
                            reply["_pagination"] = json!({"has_more": true, "part": 1, "total": 2});
                        }
                        CallToolResult::structured(reply)
                    }
                    None => CallToolResult::structured_error(json!({
                        "error": format!("документ '{id}' не найден"),
                        "closest": []
                    })),
                },
                "add_document" => {
                    self.adds.lock().expect("mock adds").push(args.clone());
                    if docs.contains_key(&id) {
                        CallToolResult::structured_error(json!({
                            "error": format!("документ '{id}' уже существует")
                        }))
                    } else {
                        docs.insert(
                            id.clone(),
                            args["content"].as_str().unwrap_or_default().to_string(),
                        );
                        CallToolResult::structured(json!({"document_id": id, "created": true}))
                    }
                }
                "update_document" => {
                    let Some(content) = docs.get_mut(&id) else {
                        return Ok(CallToolResult::structured_error(json!({
                            "error": format!("документ '{id}' не найден")
                        }))
                        .into());
                    };
                    let diff = args["diff"].as_array().cloned().unwrap_or_default();
                    let mut text = content.clone();
                    for op in diff {
                        if op["op"].as_str() == Some("replace_section") {
                            let heading = op["heading"].as_str().unwrap_or_default().to_string();
                            let replacement =
                                op["content"].as_str().unwrap_or_default().to_string();
                            if let Some(start) = text.find(&format!("{heading}\n")) {
                                let rest = &text[start + heading.len() + 1..];
                                let end = rest
                                    .find("\n## ")
                                    .map_or(text.len(), |offset| start + heading.len() + 1 + offset);
                                text.replace_range(start..end, &replacement);
                            } else {
                                text.push('\n');
                                text.push_str(&replacement);
                                text.push('\n');
                            }
                        }
                    }
                    *content = text;
                    CallToolResult::structured(json!({"document_id": id, "updated": true}))
                }
                other => CallToolResult::structured_error(json!({"error": format!("unknown tool {other}")})),
            };
            Ok(result.into())
        }
    }

    pub(crate) async fn spawn_mock(
        docs: Arc<Mutex<BTreeMap<String, String>>>,
        paginate: bool,
    ) -> String {
        let service = StreamableHttpService::new(
            move || {
                Ok::<_, std::io::Error>(MockSlc {
                    docs: docs.clone(),
                    paginate,
                    adds: Arc::new(Mutex::new(Vec::new())),
                })
            },
            LocalSessionManager::default().into(),
            StreamableHttpServerConfig::default(),
        );
        let router = axum::Router::new().nest_service("/mcp", service);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            axum::serve(listener, router).await.expect("mock slc serves");
        });
        format!("http://{address}/mcp")
    }

    /// Same mock behind a middleware that records whether requests carried
    /// `X-Seat-ID` — the header slc-mcp's legacy_seat_id/embedded auth modes
    /// authenticate on; SlcClient must send it or every ledger call 401s.
    /// Also hands back the recorded `add_document` argument objects.
    pub(crate) async fn spawn_mock_with_seat_capture(
        docs: Arc<Mutex<BTreeMap<String, String>>>,
    ) -> (
        String,
        Arc<std::sync::atomic::AtomicBool>,
        Arc<Mutex<Vec<Value>>>,
    ) {
        use std::sync::atomic::{AtomicBool, Ordering};
        let adds = Arc::new(Mutex::new(Vec::new()));
        let adds_for_factory = adds.clone();
        let service = StreamableHttpService::new(
            move || {
                Ok::<_, std::io::Error>(MockSlc {
                    docs: docs.clone(),
                    paginate: false,
                    adds: adds_for_factory.clone(),
                })
            },
            LocalSessionManager::default().into(),
            StreamableHttpServerConfig::default(),
        );
        let saw_seat = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&saw_seat);
        let router = axum::Router::new()
            .nest_service("/mcp", service)
            .route_layer(axum::middleware::from_fn(
                move |headers: axum::http::HeaderMap,
                      req: axum::extract::Request,
                      next: axum::middleware::Next| {
                    let flag = Arc::clone(&flag);
                    async move {
                        if headers.contains_key("X-Seat-ID") {
                            flag.store(true, Ordering::SeqCst);
                        }
                        next.run(req).await
                    }
                },
            ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let address = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            axum::serve(listener, router).await.expect("mock slc serves");
        });
        (format!("http://{address}/mcp"), saw_seat, adds)
    }
}

#[cfg(test)]
mod tests {
    use super::test_support::{spawn_mock, spawn_mock_with_seat_capture};
    use super::*;
    use crate::ledger::{STATE_HEADING, render_coverage_doc};
    use std::{
        collections::BTreeMap,
        sync::{Arc, Mutex},
    };

    fn client(url: &str) -> SlcClient {
        SlcClient::new(url.parse().expect("mock URL"), "mock-token".to_string())
    }

    #[tokio::test]
    async fn upsert_creates_then_replaces_only_the_state_section() {
        let docs = Arc::new(Mutex::new(BTreeMap::new()));
        let base = spawn_mock(docs.clone(), false).await;
        let slc = client(&base);
        let ledger = crate::ledger::Ledger::fresh_for_test("e1");
        let first = render_coverage_doc(&ledger);
        slc.upsert_document("coverage_e1", &first).await.expect("created");
        assert_eq!(docs.lock().unwrap()["coverage_e1"], first);

        // second save: add_document fails (exists) → state section replaced,
        // the human-readable intro above it survives
        let mut changed = ledger.clone();
        changed.updated_at = "2026-12-20T12:00:00Z".to_string();
        let second = render_coverage_doc(&changed);
        slc.upsert_document("coverage_e1", &second).await.expect("updated");
        let stored = docs.lock().unwrap()["coverage_e1"].clone();
        assert!(stored.contains("(plan M5.4)"), "intro preserved");
        assert!(stored.contains("2026-12-20T12:00:00Z"), "state replaced");
        assert_eq!(stored.split("\n## state\n").count(), 2, "exactly one state section");
    }

    #[tokio::test]
    async fn client_carries_seat_header_for_legacy_slc() {
        // rt SLC runs SLC_MCP_AUTH=legacy_seat_id: identity is the X-Seat-ID
        // header; without it every ledger call would 401 at the server.
        use std::sync::atomic::Ordering;
        let docs = Arc::new(Mutex::new(BTreeMap::new()));
        docs.lock().unwrap().insert(
            "coverage_e1".to_string(),
            format!("# t\n\nintro\n\n{STATE_HEADING}\n\n```json\n{{}}\n```\n"),
        );
        let (base, saw_seat, _adds) = spawn_mock_with_seat_capture(docs.clone()).await;
        let slc = client(&base);
        assert!(slc.document_content("coverage_e1").await.unwrap().is_some());
        assert!(saw_seat.load(Ordering::SeqCst), "SlcClient must send X-Seat-ID");
    }

    #[tokio::test]
    async fn upsert_marks_documents_public_for_every_seat() {
        // rt SLC keeps documents seat-scoped: a private doc is visible only to
        // its owner seat. Ledger and counter docs must be readable by all nine
        // rt roles and by humans, so creation declares public ownership.
        let docs = Arc::new(Mutex::new(BTreeMap::new()));
        let (base, _saw_seat, adds) = spawn_mock_with_seat_capture(docs.clone()).await;
        let slc = client(&base);
        slc.upsert_document("coverage_e9", "# t\n\nintro\n\n## state\n\n```json\n{}\n```\n")
            .await
            .expect("created");
        let recorded = adds.lock().expect("adds lock");
        assert_eq!(recorded.len(), 1, "exactly one add_document");
        assert_eq!(
            recorded[0]["seat_id"].as_str(),
            Some(""),
            "ledger docs must be created public (seat_id=\"\")"
        );
    }

    #[tokio::test]
    async fn missing_document_reads_as_none_and_transport_errors_surface() {        let docs = Arc::new(Mutex::new(BTreeMap::new()));
        let base = spawn_mock(docs, false).await;
        let slc = client(&base);
        assert_eq!(slc.document_content("coverage_none").await.expect("read"), None);
        // dead endpoint → Err, not "missing"
        let dead = client("http://127.0.0.1:1/mcp");
        assert!(dead.document_content("coverage_x").await.is_err());
    }

    #[tokio::test]
    async fn paginated_documents_are_refused_never_half_rewritten() {
        let docs = Arc::new(Mutex::new(BTreeMap::new()));
        let base = spawn_mock(docs.clone(), true).await;
        let slc = client(&base);
        docs.lock().unwrap()
            .insert("coverage_big".to_string(), "# x\n\n## state\n\n```json\n{}\n```\n".to_string());
        let error = slc.document_content("coverage_big").await.unwrap_err();
        assert!(error.contains("paginated"), "{error}");
    }

    #[test]
    fn state_section_extraction() {
        let doc = format!("# t\n\nintro\n\n{STATE_HEADING}\n\n```json\n{{}}\n```\n");
        let section = state_section(&doc);
        assert!(section.starts_with(STATE_HEADING));
        assert!(section.contains("```json"));
        assert!(!section.contains("intro"));
        assert_eq!(state_section("no sections"), "no sections");
    }
}
