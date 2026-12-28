use std::{collections::BTreeMap, sync::Arc, time::UNIX_EPOCH};

use rmcp::{
    ErrorData as McpError, RoleServer, ServerHandler,
    model::{
        CallToolRequestParams, CallToolResponse, CallToolResult, ContentBlock, ErrorCode,
        Implementation, JsonObject, ListResourcesResult, ListToolsResult, PaginatedRequestParams,
        ReadResourceRequestParams, ReadResourceResponse, ReadResourceResult, Resource,
        ResourceContents, ServerCapabilities, ServerConfig, Tool, ToolAnnotations,
    },
    service::RequestContext,
};
use serde_json::{Value, json};

use crate::{
    AppState,
    config::{ApiKind, TelegramBotMode},
    dispatch::{
        BroadcastArgs, CancelDeliveryArgs, ClearMessageQueueArgs, DisableMessagingArgs,
        DispatchArgs, EnableMessagingArgs, MessageAllArgs, MessageArgs, TelegramReplyArgs,
        ToolOutcome, parse_arguments, render_template,
    },
    ledger::{
        CoverageGapsArgs, CoverageSummaryArgs, FindNextArgs, LedgerError, ListCoverageArgs,
        RecordCoverageArgs, SeedCoverageFrontierArgs, UpdateCoverageArgs, WaiveCoverageCellArgs,
    },
    ops::{ALLOWED_PROFILES, OpsCleanupArgs, OpsError, OpsStartArgs, OpsStatusArgs, OpsStopArgs},
    roe::{self, RoeCheckArgs},
};

#[derive(Clone)]
pub struct RoleMcp {
    state: Arc<AppState>,
    role: String,
}

impl RoleMcp {
    pub fn new(state: Arc<AppState>, role: String) -> Self {
        Self { state, role }
    }

    fn tools(&self) -> Vec<Tool> {
        let mut tools = Vec::new();
        let config = &self.state.config;
        tools.push(tool(
            "cancel_delivery",
            "Cancel one pending/dead Swarm transport FIFO item by queue_id. This never cancels or mutates an SLC task. Only the original sender or swarm manager may cancel; a delivered item is immutable.",
            object_schema(
                &json!({
                    "queue_id": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 160,
                        "description": "Exact Swarm queue_id returned by a queued delivery or read from swarm://operations."
                    },
                    "reason": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": 500,
                        "description": "Why this undelivered transport wake is no longer eligible."
                    }
                }),
                &["queue_id", "reason"],
            ),
        ));
        let targets = config
            .dispatch_acl
            .get(&self.role)
            .cloned()
            .unwrap_or_default();
        if !targets.is_empty() {
            tools.push(tool(
                "dispatch_to",
                "Deliver a transport message to one authorized role. This does not create, own, mutate, queue, or validate a task; SLC MCP owns the task FIFO. If the role's single-writer Hermes slot is busy, Swarm accepts this content-free wake into its durable transport FIFO and delivers it later.",
                object_schema(
                    &json!({
                        "recipient": {
                            "type": "string",
                            "enum": targets,
                            "description": "Authorized delivery target."
                        },
                        "message": {
                            "type": "string",
                            "minLength": 1,
                            "maxLength": config.max_message_chars,
                            "description": "Payload to deliver. Task state must already exist in SLC MCP."
                        },
                        "correlation_id": correlation_schema(),
                        "idempotency_key": idempotency_schema()
                    }),
                    &["recipient", "message"],
                ),
            ));
        }
        if config.global_authorities.contains(&self.role) {
            tools.push(tool(
                "dispatch_all",
                "Deliver the same transport message to every role in this authority's delivery ACL. No task or status is created.",
                object_schema(
                    &json!({
                        "message": {
                            "type": "string",
                            "minLength": 1,
                            "maxLength": config.max_message_chars
                        },
                        "correlation_id": correlation_schema(),
                        "idempotency_key": idempotency_schema()
                    }),
                    &["message"],
                ),
            ));
        }
        if self.role == config.manager_role {
            let agents = config.agent_roles.clone();
            tools.push(control_tool(
                "messaging_disable",
                "Immediately block an executor from sending or receiving Swarm transport and optionally cancel undelivered role wakes and Telegram audits involving it.",
                object_schema(
                    &json!({
                        "agent": {"type": "string", "enum": agents},
                        "reason": {"type": "string", "maxLength": 500, "default": ""},
                        "clear_queue": {
                            "type": "boolean",
                            "default": true,
                            "description": "Cancel pending/dead role deliveries and Telegram audit items sent by or addressed to this role."
                        }
                    }),
                    &["agent"],
                ),
                true,
            ));
            tools.push(control_tool(
                "messaging_enable",
                "Re-enable one executor only after an explicit human resume request, root-cause verification, and the configured cooldown. Read swarm://messaging immediately first; cancelled queue items are never replayed.",
                object_schema(
                    &json!({
                        "agent": {"type": "string", "enum": config.agent_roles},
                        "reason": {
                            "type": "string",
                            "minLength": 1,
                            "maxLength": 500,
                            "description": "Concrete root-cause remediation verified after an explicit human resume request."
                        },
                        "expected_disabled_at": {
                            "type": "string",
                            "format": "date-time",
                            "description": "Exact changed_at value read from swarm://messaging immediately before this call."
                        }
                    }),
                    &["agent", "reason", "expected_disabled_at"],
                ),
                false,
            ));
            tools.push(control_tool(
                "messaging_clear_queue",
                "Cancel undelivered role wakes and Telegram audit items sent by or addressed to one role, including the manager's own inbound backlog, without deleting delivered history.",
                object_schema(
                    &json!({
                        "agent": {"type": "string", "enum": config.all_roles},
                        "include_dead": {
                            "type": "boolean",
                            "default": true,
                            "description": "Also mark exhausted dead-letter items as cancelled."
                        }
                    }),
                    &["agent"],
                ),
                true,
            ));
        }

        // Адресаты msg_to/msg_all — все роли, КРОМЕ mcp-only: облачные роли
        // (например, голосовые агенты Yandex Realtime) не имеют endpoint'а и
        // не могут принимать доставку; они сами инициируют сообщения.
        let peers = config
            .all_roles
            .iter()
            .filter(|role| *role != &self.role)
            .filter(|role| {
                !config
                    .agents
                    .get(*role)
                    .is_some_and(|agent| agent.api_kind == ApiKind::Mcp)
            })
            .cloned()
            .collect::<Vec<_>>();
        if !peers.is_empty() {
            tools.push(tool(
                "msg_to",
                "Deliver a direct wake to another role. Swarm stores transport metadata only and durably queues the wake if that role is busy; for task communication pass only a runnable content-free delivery envelope returned by SLC MCP.",
                object_schema(
                    &json!({
                        "recipient": {"type": "string", "enum": peers},
                        "message": {
                            "type": "string",
                            "minLength": 1,
                            "maxLength": config.max_message_chars
                        },
                        "correlation_id": correlation_schema(),
                        "idempotency_key": idempotency_schema()
                    }),
                    &["recipient", "message"],
                ),
            ));
            tools.push(tool(
                "msg_all",
                "Deliver the same coordination message to every other role. This is transport, not a task event.",
                object_schema(
                    &json!({
                        "message": {
                            "type": "string",
                            "minLength": 1,
                            "maxLength": config.max_message_chars
                        },
                        "correlation_id": correlation_schema(),
                        "idempotency_key": idempotency_schema()
                    }),
                    &["message"],
                ),
            ));
        }
        tools.push(tool(
            "telegram_reply",
            "Send a message (and optionally one or more files) to the operator's chat of the most recent Telegram dispatch that targeted this role. If this role has no Telegram history at all, the message is sent to the configured shared group instead; the tool result reports the resolved chat_id and chat_source (role_chat or group) explicitly. May be used at any point during the work (intermediate updates and/or the final answer). For files, pass the file path in files[].path (a file inside the shared directory /opt/data/inbound) — this is the reliable way for any size; base64 content in files[].content_b64 is also accepted for small files. Images (mime image/*) are sent as photos, anything else as a document. The message text becomes the caption of the first file; message may be omitted when files are attached.",
            object_schema(
                &json!({
                    "message": {
                        "type": "string",
                        "minLength": 1,
                        "maxLength": config.max_message_chars
                    },
                    "files": {
                        "type": "array",
                        "maxItems": 5,
                        "items": {
                            "type": "object",
                            "properties": {
                                "filename": {"type": "string", "minLength": 1, "maxLength": 255},
                                "mime_type": {"type": "string", "maxLength": 100},
                                "path": {"type": "string", "minLength": 1, "maxLength": 1024},
                                "content_b64": {"type": "string", "minLength": 1, "maxLength": 8_000_000}
                            },
                            "required": ["filename"],
                            "additionalProperties": false
                        }
                    }
                }),
                &[],
            ),
        ));
        if config.rt_roe_doc.is_some() {
            tools.push(tool(
                "roe_check",
                "Authorize a target (host/IP) and optionally a shell command against the machine-readable Rules of Engagement BEFORE acting. Fail-closed: a missing, unreadable, or malformed RoE document refuses with ROE_CONFIG_MISSING — never treat absence as permission. Returns separate target/time (and command) decisions with reason codes (IN_SCOPE/OUT_OF_SCOPE/FORBIDDEN_DESTINATION/SENSITIVE_TLD/NOT_IN_SCOPE/BLACKOUT_WINDOW/OUTSIDE_TESTING_WINDOW/FORBIDDEN_COMMAND/OK) and an overall allowed verdict. The network layer enforces the same document independently; this gate is for deciding, not for bypassing.",
                object_schema(
                    &json!({
                        "target": {
                            "type": "string",
                            "minLength": 1,
                            "maxLength": 253,
                            "description": "Host name, IP, or CIDR to authorize. URL and host:port forms collapse to the host."
                        },
                        "command": {
                            "type": "string",
                            "maxLength": 4000,
                            "description": "Optional shell command tested against forbidden_command_patterns."
                        }
                    }),
                    &["target"],
                ),
            ));
        }
        if config.slc_mcp_url.is_some() {
            // Coverage ledger + FIND counter (plan M5.1/M5.4). This process is
            // the single writer per engagement; state persists as SLC KB docs
            // `coverage_<engagement>` / `rt_counters_<engagement>`.
            tools.push(tool(
                "record_coverage",
                "Record a coverage cell result for an engagement. Cell identity is the tuple (asset, risk_area, vector, stage); stage is one of RECON/SCAN/EXPLOIT/POSTEXP/VERIFY. Outcomes: in_progress/confirmed/ruled_out/not_applicable/needs_follow_up. Evidence strings are REQUIRED for every outcome except in_progress — a bare negative with no evidence is refused (an unverified negative is a rumor, not a result). Recording a cell that already exists fails with DUPLICATE_CELL (use update_coverage); a waived cell cannot be recorded (WAIVED_CELL). A recorded cell leaves the frontier. Negative results live ONLY in this ledger.",
                object_schema(
                    &json!({
                        "engagement": engagement_prop(),
                        "asset": cell_component("The target asset: host, URL origin, user, binary — whatever the cell is about."),
                        "risk_area": cell_component("Risk area being worked, e.g. auth, ssti, supply-chain, ad-kerberos."),
                        "vector": cell_component("Attack vector within the risk area, e.g. password-spray, prototype-pollution."),
                        "stage": {
                            "type": "string",
                            "enum": ["RECON", "SCAN", "EXPLOIT", "POSTEXP", "VERIFY"],
                            "description": "Kill-chain stage of the cell."
                        },
                        "outcome": {
                            "type": "string",
                            "enum": ["in_progress", "confirmed", "ruled_out", "not_applicable", "needs_follow_up"],
                            "description": "Cell outcome."
                        },
                        "evidence": {
                            "type": "array",
                            "items": {"type": "string", "minLength": 1, "maxLength": 1000},
                            "maxItems": 32,
                            "description": "Commands/pointers proving the outcome; mandatory (≥1) for confirmed/ruled_out/not_applicable/needs_follow_up."
                        },
                        "notes": {"type": "string", "maxLength": 4000},
                        "task_id": {"type": "string", "maxLength": 200, "description": "Optional SLC task id this work belongs to."}
                    }),
                    &["engagement", "asset", "risk_area", "vector", "stage", "outcome"],
                ),
            ));
            tools.push(tool(
                "update_coverage",
                "Update an existing coverage cell by cell_id (as returned by record_coverage/list_coverage). Any of outcome/evidence/notes may be supplied; supplied evidence is APPENDED to the evidence trail, notes are replaced, outcome transitions must still satisfy the evidence rule (non-in_progress outcomes need ≥1 evidence in total). Unknown cell_id → UNKNOWN_CELL.",
                object_schema(
                    &json!({
                        "engagement": engagement_prop(),
                        "cell_id": {"type": "string", "minLength": 1, "maxLength": 64, "description": "Stable cell id 'cell:<20 hex chars>'."},
                        "outcome": {
                            "type": "string",
                            "enum": ["in_progress", "confirmed", "ruled_out", "not_applicable", "needs_follow_up"]
                        },
                        "evidence": {
                            "type": "array",
                            "items": {"type": "string", "minLength": 1, "maxLength": 1000},
                            "maxItems": 32
                        },
                        "notes": {"type": "string", "maxLength": 4000},
                        "task_id": {"type": "string", "maxLength": 200}
                    }),
                    &["engagement", "cell_id"],
                ),
            ));
            tools.push(tool(
                "list_coverage",
                "List recorded coverage cells for an engagement, optionally filtered by stage/risk_area/outcome. Returns entries with cell_id, key tuple, outcome, evidence, notes, task_id, updated_at/by. Default limit 50, max 200.",
                object_schema(
                    &json!({
                        "engagement": engagement_prop(),
                        "stage": {"type": "string", "enum": ["RECON", "SCAN", "EXPLOIT", "POSTEXP", "VERIFY"]},
                        "risk_area": {"type": "string", "minLength": 1, "maxLength": 120},
                        "outcome": {
                            "type": "string",
                            "enum": ["in_progress", "confirmed", "ruled_out", "not_applicable", "needs_follow_up"]
                        },
                        "limit": {"type": "integer", "minimum": 1, "maximum": 200}
                    }),
                    &["engagement"],
                ),
            ));
            tools.push(tool(
                "coverage_gaps",
                "Open work for an engagement: frontier cells not yet recorded plus recorded cells sitting at in_progress/needs_follow_up, grouped by risk_area × vector. This is the 'what is not done' view agents use before picking tasks; it is NOT the graph's unexplored_surface (kg) — frontier cells get here via seed_coverage_frontier.",
                object_schema(
                    &json!({
                        "engagement": engagement_prop(),
                        "limit": {"type": "integer", "minimum": 1, "maximum": 200}
                    }),
                    &["engagement"],
                ),
            ));
            tools.push(tool(
                "seed_coverage_frontier",
                "Seed frontier cells (planned but unrecorded work) into the coverage ledger, e.g. from kg unexplored_surface or the engagement intake bundle. Idempotent per cell tuple: already-recorded cells are skipped_recorded, waived cells skipped_waived, duplicates in the frontier reported in already_in_frontier. Returns counts {seeded, already_in_frontier, skipped_recorded, skipped_waived}.",
                object_schema(
                    &json!({
                        "engagement": engagement_prop(),
                        "cells": {
                            "type": "array",
                            "minItems": 1,
                            "maxItems": 500,
                            "items": {
                                "type": "object",
                                "properties": {
                                    "asset": {"type": "string", "minLength": 1, "maxLength": 120},
                                    "risk_area": {"type": "string", "minLength": 1, "maxLength": 120},
                                    "vector": {"type": "string", "minLength": 1, "maxLength": 120},
                                    "stage": {"type": "string", "enum": ["RECON", "SCAN", "EXPLOIT", "POSTEXP", "VERIFY"]},
                                    "source": {"type": "string", "maxLength": 300, "description": "Where the plan cell came from (kg node id, bundle doc, agent)."}
                                },
                                "required": ["asset", "risk_area", "vector", "stage"],
                                "additionalProperties": false
                            }
                        }
                    }),
                    &["engagement", "cells"],
                ),
            ));
            tools.push(tool(
                "waive_coverage_cell",
                "Formally decline a coverage cell (out of scope, business decision) so it stops appearing in coverage_gaps and cannot be recorded later. The full (asset, risk_area, vector, stage) tuple identifies the cell and is required; an optional cell_id is cross-checked against the tuple (CELL_ID_MISMATCH). A cell not recorded yet is waived prospectively on the frontier. reason is mandatory and appears in the ledger — waivers are auditable, not deletions.",
                object_schema(
                    &json!({
                        "engagement": engagement_prop(),
                        "cell_id": {"type": "string", "minLength": 1, "maxLength": 64},
                        "asset": {"type": "string", "minLength": 1, "maxLength": 120},
                        "risk_area": {"type": "string", "minLength": 1, "maxLength": 120},
                        "vector": {"type": "string", "minLength": 1, "maxLength": 120},
                        "stage": {"type": "string", "enum": ["RECON", "SCAN", "EXPLOIT", "POSTEXP", "VERIFY"]},
                        "reason": {"type": "string", "minLength": 1, "maxLength": 500}
                    }),
                    &["engagement", "reason"],
                ),
            ));
            tools.push(tool(
                "coverage_summary",
                "Aggregate coverage state for an engagement: counts per outcome, per stage, cells recorded vs frontier open, and coverage ratio per risk_area. Read-only roll-up for reporting and reassess diffs.",
                object_schema(
                    &json!({
                        "engagement": engagement_prop()
                    }),
                    &["engagement"],
                ),
            ));
            tools.push(tool(
                "find_next",
                "Allocate the next FIND-NNN id for an engagement from the central monotonic counter (persisted as KB doc rt_counters_<engagement>). NEVER count files to allocate ids — call this instead, then write the finding document with that exact id. Returns {finding_id: 'FIND-042', number: 42, persisted} and the counter never moves backwards even across restarts.",
                object_schema(
                    &json!({
                        "engagement": engagement_prop()
                    }),
                    &["engagement"],
                ),
            ));
        }
        if config.ops_daemon_url.is_some() {
            // Sidecar lifecycle through rt-ops-daemon (plan M6.3). Agents never
            // run docker themselves; the daemon is the only runtime writer of
            // compose profiles and refuses anything outside its allowlist.
            tools.push(tool(
                "ops_start",
                "Start a sidecar workload profile (c2-sliver | ad | reversing) for an engagement via rt-ops-daemon. Fail-closed: refused with ROE_CONFIG_MISSING when the engagement RoE document is absent or has no machine block — sidecars get network egress, so they only come up under an enforced RoE. Returns the daemon's compose answer (started containers or the docker error).",
                object_schema(
                    &json!({
                        "engagement": engagement_prop(),
                        "profile": {
                            "type": "string",
                            "enum": ["c2-sliver", "ad", "reversing"],
                            "description": "Sidecar workload to start; must be justified by the engagement plan."
                        }
                    }),
                    &["engagement", "profile"],
                ),
            ));
            tools.push(tool(
                "ops_stop",
                "Stop a sidecar workload profile (leaves containers and their state volumes in place; use ops_cleanup at engagement end to remove them).",
                object_schema(
                    &json!({
                        "engagement": engagement_prop(),
                        "profile": {
                            "type": "string",
                            "enum": ["c2-sliver", "ad", "reversing"],
                            "description": "Sidecar workload to stop."
                        }
                    }),
                    &["engagement", "profile"],
                ),
            ));
            tools.push(tool(
                "ops_status",
                "List running sidecar containers (label rt.sidecar) as reported by rt-ops-daemon. Read-only.",
                object_schema(&json!({}), &[]),
            ));
            tools.push(tool(
                "ops_cleanup",
                "Engagement teardown: compose down --remove-orphans -v for ALL sidecar profiles (containers and their named state volumes gone). This is the cleanup-contract step — afterwards mark the sidecar artifacts removed in plan/cleanup.json of the engagement bundle and republish rt_plan_<slug>. Evidence files under the evidence mount are never touched by cleanup.",
                object_schema(
                    &json!({
                        "engagement": engagement_prop()
                    }),
                    &["engagement"],
                ),
            ));
        }
        tools.sort_by(|left, right| left.name.cmp(&right.name));
        tools
    }

    /// `roe_check` handler (plan M4.6). The engagement `RoE` document is read
    /// fresh on every call — the rt-roe-guard re-pushes it when the scope
    /// changes and a cached policy must never outlive that push. An unreadable
    /// or machine-block-less document still answers (fail-closed refusal with
    /// `ROE_CONFIG_MISSING`) rather than erroring: the decision itself is the
    /// product of this tool.
    fn roe_check(&self, args: RoeCheckArgs) -> ToolOutcome {
        let Some(path) = self.state.config.rt_roe_doc.as_ref() else {
            return ToolOutcome {
                value: json!({"error": "SWARM_RT_ROE_DOC is not configured"}),
                is_error: true,
            };
        };
        let (doc_text, roe_doc) = match std::fs::read_to_string(path) {
            Ok(text) => (
                Some(text),
                json!({"path": path.display().to_string(), "status": "loaded"}),
            ),
            Err(error) => (
                None,
                json!({
                    "path": path.display().to_string(),
                    "status": "unreadable",
                    "detail": error.to_string(),
                }),
            ),
        };
        let mut value =
            crate::roe::roe_check(doc_text.as_deref(), &args.target, args.command.as_deref());
        value["roe_doc"] = roe_doc;
        ToolOutcome {
            value,
            is_error: false,
        }
    }

    /// Shared argument gate for the `ops_*` tools: engagement slug shape and
    /// the workload allowlist (mirrored from the daemon — a bad profile is
    /// refused here, not round-tripped to docker).
    fn ops_gate(engagement: &str, profile: Option<&str>) -> Option<ToolOutcome> {
        if !crate::ledger::valid_engagement(engagement) {
            return Some(ToolOutcome {
                value: json!({
                    "error": "INVALID_ENGAGEMENT",
                    "detail": "engagement must match [A-Za-z0-9][A-Za-z0-9._-]{0,127}",
                }),
                is_error: true,
            });
        }
        if let Some(profile) = profile
            && !ALLOWED_PROFILES.contains(&profile)
        {
            return Some(ToolOutcome {
                value: json!({
                    "error": "INVALID_PROFILE",
                    "detail": format!("profile must be one of {ALLOWED_PROFILES:?}"),
                }),
                is_error: true,
            });
        }
        None
    }

    /// Fail-closed `RoE` gate for sidecar STARTS only (plan M6.3): a sidecar
    /// container gets egress into target networks, so it must never come up
    /// when the engagement `RoE` document is missing, unreadable, or has no
    /// machine block with scope. Stops/cleanup stay allowed without `RoE` —
    /// teardown must always work.
    fn roe_gate_for_sidecars(&self) -> Option<ToolOutcome> {
        let missing = |detail: String| ToolOutcome {
            value: json!({"error": "ROE_CONFIG_MISSING", "detail": detail}),
            is_error: true,
        };
        let Some(path) = self.state.config.rt_roe_doc.as_ref() else {
            return Some(missing(
                "SWARM_RT_ROE_DOC is not configured — sidecars need an enforced RoE".into(),
            ));
        };
        let text = match std::fs::read_to_string(path) {
            Ok(text) => text,
            Err(error) => {
                return Some(missing(format!("RoE doc {} unreadable: {error}", path.display())));
            }
        };
        let block = roe::load_machine_block(&text);
        let rules = roe::MachineEnforcement::from_value(block.as_ref());
        if !rules.configured || rules.in_scope.is_empty() {
            return Some(missing(format!(
                "RoE doc {} has no usable machine_enforcement block (configured={}, in_scope={})",
                path.display(),
                rules.configured,
                rules.in_scope.len()
            )));
        }
        None
    }

    fn ops_outcome(result: Result<Value, OpsError>) -> ToolOutcome {
        match result {
            Ok(value) => ToolOutcome {
                value,
                is_error: false,
            },
            Err(error) => ToolOutcome {
                value: json!({"error": error.code, "detail": error.detail}),
                is_error: true,
            },
        }
    }

    async fn ops_start(&self, args: OpsStartArgs) -> ToolOutcome {
        if let Some(outcome) = Self::ops_gate(&args.engagement, Some(&args.profile)) {
            return outcome;
        }
        if let Some(outcome) = self.roe_gate_for_sidecars() {
            return outcome;
        }
        let Some(client) = self.state.ops.as_ref() else {
            return ToolOutcome {
                value: json!({"error": "OPS_NOT_CONFIGURED", "detail": "ops daemon pair missing"}),
                is_error: true,
            };
        };
        RoleMcp::ops_outcome(client.start(&args.profile, &args.engagement).await)
    }

    async fn ops_stop(&self, args: OpsStopArgs) -> ToolOutcome {
        if let Some(outcome) = Self::ops_gate(&args.engagement, Some(&args.profile)) {
            return outcome;
        }
        let Some(client) = self.state.ops.as_ref() else {
            return ToolOutcome {
                value: json!({"error": "OPS_NOT_CONFIGURED", "detail": "ops daemon pair missing"}),
                is_error: true,
            };
        };
        RoleMcp::ops_outcome(client.stop(&args.profile, &args.engagement).await)
    }

    async fn ops_status(&self, _args: OpsStatusArgs) -> ToolOutcome {
        let Some(client) = self.state.ops.as_ref() else {
            return ToolOutcome {
                value: json!({"error": "OPS_NOT_CONFIGURED", "detail": "ops daemon pair missing"}),
                is_error: true,
            };
        };
        RoleMcp::ops_outcome(client.status().await)
    }

    async fn ops_cleanup(&self, args: OpsCleanupArgs) -> ToolOutcome {
        if let Some(outcome) = Self::ops_gate(&args.engagement, None) {
            return outcome;
        }
        let Some(client) = self.state.ops.as_ref() else {
            return ToolOutcome {
                value: json!({"error": "OPS_NOT_CONFIGURED", "detail": "ops daemon pair missing"}),
                is_error: true,
            };
        };
        RoleMcp::ops_outcome(client.cleanup(Some(&args.engagement)).await)
    }

    /// Coverage/FIND handler shape (plan M5.1/M5.4): the ledger answers with a
    /// machine code + detail on rejection, mirroring `roe_check`'s fail-closed
    /// contract — an unparseable persisted state is an explicit error, never a
    /// silently empty ledger.
    fn ledger_outcome(result: Result<Value, LedgerError>) -> ToolOutcome {
        match result {
            Ok(value) => ToolOutcome {
                value,
                is_error: false,
            },
            Err(error) => ToolOutcome {
                value: json!({"error": error.code, "detail": error.detail}),
                is_error: true,
            },
        }
    }

    fn resources(&self) -> Vec<Resource> {
        let mut resources = vec![
            Resource::new("swarm://hierarchy", "hierarchy")
                .with_title("Swarm transport topology")
                .with_description("Role delivery ACL and transport capabilities. Task hierarchy lives in SLC MCP.")
                .with_mime_type("application/json"),
            Resource::new("swarm://operations", "operations")
                .with_title("Role operation ledger")
                .with_description("Recent durable operations visible to this role.")
                .with_mime_type("application/json"),
            Resource::new("swarm://outbox", "outbox")
                .with_title("Telegram audit delivery")
                .with_description(
                    "Recent Telegram audit states. Executors see their own items; the manager sees all items.",
                )
                .with_mime_type("application/json"),
        ];
        if self.role == self.state.config.manager_role {
            resources.push(
                Resource::new("swarm://executors", "executors")
                    .with_title("Development swarm executors")
                    .with_description("Compatibility alias for swarm://hierarchy.")
                    .with_mime_type("application/json"),
            );
            resources.push(
                Resource::new("swarm://messaging", "messaging")
                    .with_title("Executor messaging circuit breakers")
                    .with_description(
                        "Persistent per-executor messaging state and counts of undelivered Telegram audits involving each role.",
                    )
                    .with_mime_type("application/json"),
            );
        }
        if self
            .state
            .config
            .dispatch_acl
            .get(&self.role)
            .is_some_and(|targets| !targets.is_empty())
        {
            resources.push(
                Resource::new("swarm://activity", "activity")
                    .with_title("Subordinate activity state")
                    .with_description(
                        "Passive lifecycle state; reading it never starts an agent or sends Telegram.",
                    )
                    .with_mime_type("application/json"),
            );
        }
        // XP58 item 3 (mgr order 18.12): a role may read ONLY its own scratch
        // outputs. The root is built from the authenticated role name, so
        // cross-role reads are impossible by construction.
        if self.state.config.scratch_dir.join(&self.role).is_dir() {
            resources.push(
                Resource::new("swarm://files", "files")
                    .with_title("Role scratch outputs")
                    .with_description(
                        "Files this role wrote under its own scratch directory (read-only). Read one file: swarm://files/<name>. Other roles' scratch is never exposed.",
                    )
                    .with_mime_type("application/json"),
            );
        }
        resources.sort_by(|left, right| left.uri.cmp(&right.uri));
        resources
    }

    fn scratch_root(&self) -> std::path::PathBuf {
        self.state.config.scratch_dir.join(&self.role)
    }

    async fn own_scratch_listing(&self) -> Result<Value, McpError> {
        let mut read_dir = match tokio::fs::read_dir(self.scratch_root()).await {
            Ok(read_dir) => read_dir,
            Err(_) => {
                return Err(McpError::resource_not_found(
                    format!("scratch directory for role '{}' is not available", self.role),
                    None,
                ));
            }
        };
        let mut files = Vec::new();
        while let Some(entry) = read_dir.next_entry().await.map_err(|error| {
            McpError::new(ErrorCode::INTERNAL_ERROR, error.to_string(), None)
        })? {
            let metadata = entry.metadata().await.map_err(|error| {
                McpError::new(ErrorCode::INTERNAL_ERROR, error.to_string(), None)
            })?;
            if !metadata.is_file() {
                continue;
            }
            if files.len() >= 500 {
                break;
            }
            let modified_ms = metadata
                .modified()
                .ok()
                .and_then(|modified| modified.duration_since(UNIX_EPOCH).ok())
                .map(|elapsed| elapsed.as_millis() as i64)
                .unwrap_or_default();
            files.push(json!({
                "name": entry.file_name().to_string_lossy().to_string(),
                "size_bytes": metadata.len(),
                "modified_ms": modified_ms,
            }));
        }
        files.sort_by(|left, right| {
            left.get("name")
                .and_then(Value::as_str)
                .cmp(&right.get("name").and_then(Value::as_str))
        });
        Ok(json!({
            "role": self.role,
            "count": files.len(),
            "files": files,
        }))
    }

    async fn read_own_scratch_file(&self, name: &str) -> Result<String, McpError> {
        let invalid = McpError::new(ErrorCode::INVALID_PARAMS, "invalid scratch file name", None);
        if name.is_empty()
            || name.len() > 255
            || name.contains('/')
            || name.contains('\\')
            || name.contains("..")
            || name.chars().any(char::is_control)
        {
            return Err(invalid);
        }
        let not_found = || {
            McpError::resource_not_found(
                format!("file '{name}' is not available in the scratch of role '{}'", self.role),
                None,
            )
        };
        let root = self.scratch_root();
        let root_canonical = tokio::fs::canonicalize(&root)
            .await
            .map_err(|_| not_found())?;
        let file_canonical = tokio::fs::canonicalize(root.join(name))
            .await
            .map_err(|_| not_found())?;
        if !file_canonical.starts_with(&root_canonical) {
            return Err(invalid);
        }
        let metadata = tokio::fs::metadata(&file_canonical)
            .await
            .map_err(|_| not_found())?;
        if !metadata.is_file() {
            return Err(not_found());
        }
        const MAX_BYTES: u64 = 8 * 1024 * 1024;
        if metadata.len() > MAX_BYTES {
            return Err(McpError::new(
                ErrorCode::INVALID_PARAMS,
                format!("scratch file '{name}' exceeds the 8 MB read limit"),
                None,
            ));
        }
        let bytes = tokio::fs::read(&file_canonical)
            .await
            .map_err(|error| McpError::new(ErrorCode::INTERNAL_ERROR, error.to_string(), None))?;
        Ok(String::from_utf8_lossy(&bytes).into_owned())
    }

    fn hierarchy(&self) -> Value {
        let config = &self.state.config;
        let targets = config
            .dispatch_acl
            .get(&self.role)
            .cloned()
            .unwrap_or_default();
        let tools = self
            .tools()
            .into_iter()
            .map(|tool| tool.name.to_string())
            .collect::<Vec<_>>();
        json!({
            "caller": self.role,
            "manager": config.manager_role,
            "roles": config.all_roles.iter().map(|role| json!({
                "role": role,
                "description": if role == &config.manager_role {
                    "Swarm-wide manager"
                } else {
                    config.descriptions.get(role).map_or("", String::as_str)
                },
                "mcp_only": config
                    .agents
                    .get(role)
                    .is_some_and(|agent| agent.api_kind == ApiKind::Mcp),
                "may_dispatch": config.dispatch_acl.get(role).cloned().unwrap_or_default(),
            })).collect::<Vec<_>>(),
            "caller_may_dispatch": targets,
            "caller_delivery_sources": config.dispatch_sources(&self.role),
            "tools": tools,
            "domain_boundary": {
                "transport_only": true,
                "task_system": "slc-mcp",
                "correlation_id": "opaque"
            },
            "safeguards": {
                "operator_hold": config.operator_hold,
                "operator_dispatch_allowed": !config.operator_hold,
                "quarantine_on_start": config.quarantine_on_start,
                "durable_operations": true,
                "busy_recipient_delivery_fifo": true,
                "delivery_fifo_scope": "recipient",
                "idempotency_keys": true,
                "rate_limit": config.rate_limit,
                "rate_window_seconds": config.rate_window.as_secs(),
                "duplicate_window_seconds": config.duplicate_window.as_secs(),
                "duplicate_consumed_window_seconds": config.duplicate_consumed_window.as_secs(),
                "messaging_reenable_cooldown_seconds": config.messaging_reenable_cooldown.as_secs(),
                "max_inflight_dispatches": config.max_inflight_dispatches,
                "telegram_outbox": config.telegram_enabled,
                "telegram_bot_mode": match config.telegram_bot_mode {
                    TelegramBotMode::PerRole => "per-role",
                    TelegramBotMode::Shared => "shared",
                },
                "telegram_sender_configured": config.telegram_token_for(&self.role).is_some(),
                "telegram_inbound": config.telegram_inbound_enabled,
                "activity_mode": "record-only",
            }
        })
    }

    fn instructions(&self) -> String {
        let config = &self.state.config;
        let mut pieces = vec![if self.role == config.manager_role {
            config.manager_instructions.clone()
        } else {
            config.executor_instructions.clone()
        }];
        if let Some(targets) = config
            .dispatch_acl
            .get(&self.role)
            .filter(|targets| !targets.is_empty())
        {
            let role = self.role.as_str();
            let target_list = targets.join(", ");
            let values = BTreeMap::from([("role", role), ("targets", target_list.as_str())]);
            match render_template(&config.authority_instructions, &values) {
                Ok(rendered) => pieces.push(rendered),
                Err(error) => {
                    tracing::error!(%role, error = %error, "authority instruction template failed");
                }
            }
        }
        pieces.push(
            format!(
                "Swarm MCP is transport only. SLC MCP owns task FIFO position, readiness, status, lineage, reports, and task messages. Call dispatch_to/msg_to only for an SLC envelope with wake_recommended=true and pass its task id as opaque correlation_id; never send readiness, availability, preflight, or status probes because each delivery starts a real run. A busy Hermes profile (HTTP 429 from max_concurrent_runs) is accepted into a durable per-recipient transport FIFO; queued=true is success, so do not retry or create another task. If an undelivered wake becomes obsolete, its original sender (or the manager) may cancel only its exact queue_id with cancel_delivery; this never changes the SLC task. Use one stable idempotency_key per logical delivery. A content-identical delivery is suppressed only while the earlier one is still in flight (at most {} seconds) or within a {} second double-send guard; once it was consumed, an identical wake creates a new dispatch and a new run. Delivery records are retained for {} days; read swarm://operations for queued/delivered/dead/cancelled transport state.",
                config.duplicate_window.as_secs(),
                config.duplicate_consumed_window.as_secs(),
                config.operation_retention_days
            )
        );
        if self.role == config.manager_role {
            pieces.push(format!(
                "Use messaging_disable as the emergency circuit breaker when an executor loops or floods communication. It blocks both directions through Swarm MCP and, by default, cancels undelivered role wakes and Telegram audits sent by or addressed to that executor. A delivery rejected by this breaker is a terminal stop condition for the current run: do not call messaging_enable merely to make delivery succeed. Re-enable only in a later turn after an explicit human resume request, verified remediation, a fresh swarm://messaging read, and the {}-second cooldown. messaging_enable never replays cancelled items.",
                config.messaging_reenable_cooldown.as_secs()
            ));
        }
        pieces.join("\n\n")
    }
}

impl ServerHandler for RoleMcp {
    fn get_info(&self) -> ServerConfig {
        ServerConfig::new(
            ServerCapabilities::builder()
                .enable_tools()
                .enable_resources()
                .build(),
        )
        .with_server_info(Implementation::new("swarm-mcp", env!("CARGO_PKG_VERSION")))
        .with_instructions(self.instructions())
    }

    async fn list_tools(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListToolsResult, McpError> {
        Ok(ListToolsResult::with_all_items(self.tools()))
    }

    fn get_tool(&self, name: &str) -> Option<Tool> {
        self.tools().into_iter().find(|tool| tool.name == name)
    }

    async fn call_tool(
        &self,
        request: CallToolRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<CallToolResponse, McpError> {
        if self.get_tool(request.name.as_ref()).is_none() {
            return Err(McpError::new(
                ErrorCode::METHOD_NOT_FOUND,
                format!(
                    "tool '{}' is not available to role '{}'",
                    request.name, self.role
                ),
                None,
            ));
        }
        let outcome = match request.name.as_ref() {
            "cancel_delivery" => match parse_arguments::<CancelDeliveryArgs>(request.arguments) {
                Ok(args) => {
                    self.state
                        .dispatcher
                        .cancel_delivery(&self.role, args)
                        .await
                }
                Err(outcome) => outcome,
            },
            "dispatch_to" => match parse_arguments::<DispatchArgs>(request.arguments) {
                Ok(args) => self.state.dispatcher.dispatch_to(&self.role, args).await,
                Err(outcome) => outcome,
            },
            "dispatch_all" => match parse_arguments::<BroadcastArgs>(request.arguments) {
                Ok(args) => self.state.dispatcher.dispatch_all(&self.role, args).await,
                Err(outcome) => outcome,
            },
            "msg_to" => match parse_arguments::<MessageArgs>(request.arguments) {
                Ok(args) => self.state.dispatcher.message(&self.role, args).await,
                Err(outcome) => outcome,
            },
            "msg_all" => match parse_arguments::<MessageAllArgs>(request.arguments) {
                Ok(args) => self.state.dispatcher.message_all(&self.role, args).await,
                Err(outcome) => outcome,
            },
            "telegram_reply" => match parse_arguments::<TelegramReplyArgs>(request.arguments) {
                Ok(args) => {
                    self.state
                        .dispatcher
                        .telegram_reply(&self.role, args.message, args.files)
                        .await
                }
                Err(outcome) => outcome,
            },
            "messaging_disable" => match parse_arguments::<DisableMessagingArgs>(request.arguments)
            {
                Ok(args) => {
                    self.state
                        .dispatcher
                        .disable_messaging(&self.role, args)
                        .await
                }
                Err(outcome) => outcome,
            },
            "messaging_enable" => match parse_arguments::<EnableMessagingArgs>(request.arguments) {
                Ok(args) => {
                    self.state
                        .dispatcher
                        .enable_messaging(&self.role, args)
                        .await
                }
                Err(outcome) => outcome,
            },
            "messaging_clear_queue" => {
                match parse_arguments::<ClearMessageQueueArgs>(request.arguments) {
                    Ok(args) => {
                        self.state
                            .dispatcher
                            .clear_message_queue(&self.role, args)
                            .await
                    }
                    Err(outcome) => outcome,
                }
            }
            "roe_check" => match parse_arguments::<RoeCheckArgs>(request.arguments) {
                Ok(args) => self.roe_check(args),
                Err(outcome) => outcome,
            },
            "record_coverage" => match parse_arguments::<RecordCoverageArgs>(request.arguments) {
                Ok(args) => RoleMcp::ledger_outcome(self.state.ledger.record(&self.role, args).await),
                Err(outcome) => outcome,
            },
            "update_coverage" => match parse_arguments::<UpdateCoverageArgs>(request.arguments) {
                Ok(args) => RoleMcp::ledger_outcome(self.state.ledger.update(&self.role, args).await),
                Err(outcome) => outcome,
            },
            "list_coverage" => match parse_arguments::<ListCoverageArgs>(request.arguments) {
                Ok(args) => RoleMcp::ledger_outcome(self.state.ledger.list(args).await),
                Err(outcome) => outcome,
            },
            "coverage_gaps" => match parse_arguments::<CoverageGapsArgs>(request.arguments) {
                Ok(args) => RoleMcp::ledger_outcome(self.state.ledger.gaps(args).await),
                Err(outcome) => outcome,
            },
            "seed_coverage_frontier" => {
                match parse_arguments::<SeedCoverageFrontierArgs>(request.arguments) {
                    Ok(args) => RoleMcp::ledger_outcome(self.state.ledger.seed_frontier(args).await),
                    Err(outcome) => outcome,
                }
            }
            "waive_coverage_cell" => {
                match parse_arguments::<WaiveCoverageCellArgs>(request.arguments) {
                    Ok(args) => RoleMcp::ledger_outcome(self.state.ledger.waive(&self.role, args).await),
                    Err(outcome) => outcome,
                }
            }
            "coverage_summary" => match parse_arguments::<CoverageSummaryArgs>(request.arguments) {
                Ok(args) => RoleMcp::ledger_outcome(self.state.ledger.summary(args).await),
                Err(outcome) => outcome,
            },
            "find_next" => match parse_arguments::<FindNextArgs>(request.arguments) {
                Ok(args) => RoleMcp::ledger_outcome(self.state.ledger.find_next(args).await),
                Err(outcome) => outcome,
            },
            "ops_start" => match parse_arguments::<OpsStartArgs>(request.arguments) {
                Ok(args) => self.ops_start(args).await,
                Err(outcome) => outcome,
            },
            "ops_stop" => match parse_arguments::<OpsStopArgs>(request.arguments) {
                Ok(args) => self.ops_stop(args).await,
                Err(outcome) => outcome,
            },
            "ops_status" => match parse_arguments::<OpsStatusArgs>(request.arguments) {
                Ok(args) => self.ops_status(args).await,
                Err(outcome) => outcome,
            },
            "ops_cleanup" => match parse_arguments::<OpsCleanupArgs>(request.arguments) {
                Ok(args) => self.ops_cleanup(args).await,
                Err(outcome) => outcome,
            },
            _ => unreachable!("tool availability was checked above"),
        };
        Ok(tool_result(outcome).into())
    }

    async fn list_resources(
        &self,
        _request: Option<PaginatedRequestParams>,
        _context: RequestContext<RoleServer>,
    ) -> Result<ListResourcesResult, McpError> {
        Ok(ListResourcesResult::with_all_items(self.resources()))
    }

    async fn read_resource(
        &self,
        request: ReadResourceRequestParams,
        _context: RequestContext<RoleServer>,
    ) -> Result<ReadResourceResponse, McpError> {
        if request.uri.as_str() == "swarm://files" {
            let listing = self.own_scratch_listing().await?;
            let text = serde_json::to_string_pretty(&listing).map_err(internal_error)?;
            return Ok(ReadResourceResult::new(vec![
                ResourceContents::text(text, request.uri).with_mime_type("application/json"),
            ])
            .into());
        }
        if let Some(name) = request.uri.as_str().strip_prefix("swarm://files/") {
            let text = self.read_own_scratch_file(name).await?;
            return Ok(ReadResourceResult::new(vec![
                ResourceContents::text(text, request.uri)
                    .with_mime_type("text/plain; charset=utf-8"),
            ])
            .into());
        }
        if !self
            .resources()
            .iter()
            .any(|resource| resource.uri == request.uri)
        {
            return Err(McpError::resource_not_found(
                format!(
                    "resource '{}' is not available to role '{}'",
                    request.uri, self.role
                ),
                None,
            ));
        }
        let value = match request.uri.as_str() {
            "swarm://hierarchy" | "swarm://executors" => self.hierarchy(),
            "swarm://activity" => {
                let allowed = self
                    .state
                    .config
                    .dispatch_acl
                    .get(&self.role)
                    .cloned()
                    .unwrap_or_default();
                self.state
                    .store
                    .activity_snapshot(
                        &self.role,
                        &allowed,
                        self.state.config.activity_enabled,
                        self.state.config.activity_history_limit,
                        self.state.config.activity_stale_after,
                    )
                    .await
                    .map_err(internal_error)?
            }
            "swarm://operations" => self
                .state
                .store
                .recent_operations(&self.role, self.state.config.recent_operations_limit)
                .await
                .map_err(internal_error)?,
            "swarm://outbox" => self
                .state
                .store
                .recent_outbox(
                    &self.role,
                    &self.state.config.manager_role,
                    self.state.config.recent_operations_limit,
                )
                .await
                .map_err(internal_error)?,
            "swarm://messaging" => {
                let mut snapshot = self
                    .state
                    .store
                    .messaging_snapshot(&self.state.config.agent_roles)
                    .await
                    .map_err(internal_error)?;
                snapshot["operator_hold"] = json!(self.state.config.operator_hold);
                snapshot["operator_dispatch_allowed"] = json!(!self.state.config.operator_hold);
                snapshot["quarantine_on_start"] = json!(self.state.config.quarantine_on_start);
                snapshot
            }
            _ => unreachable!("resource availability was checked above"),
        };
        let text = serde_json::to_string_pretty(&value).map_err(internal_error)?;
        Ok(ReadResourceResult::new(vec![
            ResourceContents::text(text, request.uri).with_mime_type("application/json"),
        ])
        .into())
    }
}

fn tool(name: &'static str, description: &'static str, schema: Arc<JsonObject>) -> Tool {
    let mut value = Tool::new(name, description, schema);
    value.annotations = Some(
        ToolAnnotations::new()
            .read_only(false)
            .destructive(false)
            .idempotent(false)
            .open_world(true),
    );
    value
}

fn control_tool(
    name: &'static str,
    description: &'static str,
    schema: Arc<JsonObject>,
    destructive: bool,
) -> Tool {
    let mut value = Tool::new(name, description, schema);
    value.annotations = Some(
        ToolAnnotations::new()
            .read_only(false)
            .destructive(destructive)
            .idempotent(true)
            .open_world(false),
    );
    value
}

fn object_schema(properties: &Value, required: &[&str]) -> Arc<JsonObject> {
    Arc::new(
        json!({
            "type": "object",
            "properties": properties,
            "required": required,
            // Lenient: LLM clients occasionally add stray fields (e.g. wait_s);
            // rejecting them breaks the whole call. Unknown fields are ignored.
            "additionalProperties": true,
        })
        .as_object()
        .cloned()
        .expect("object schema must be an object"),
    )
}

fn idempotency_schema() -> Value {
    json!({
        "type": "string",
        "minLength": 1,
        "maxLength": crate::dispatch::MAX_IDENTIFIER_BYTES,
        "pattern": "^[A-Za-z0-9_.:-]+$",
        "description": "Stable key for safe retries. Reusing it with different arguments is rejected."
    })
}

fn correlation_schema() -> Value {
    json!({
        "type": "string",
        "minLength": 1,
        "maxLength": crate::dispatch::MAX_IDENTIFIER_BYTES,
        "pattern": "^[A-Za-z0-9_.:-]+$",
        "description": "Optional opaque external reference, normally an SLC task/event id. Swarm MCP never resolves or mutates it."
    })
}

/// Engagement id for the coverage/FIND tools — same grammar the kg layer
/// validates (plan M1.2/M5.4); ledger state is namespaced per engagement.
fn engagement_prop() -> Value {
    json!({
        "type": "string",
        "minLength": 1,
        "maxLength": 128,
        "pattern": "^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$",
        "description": "Engagement id, e.g. 'acme-q4' or 'bench-xbw-042'. Ledger and FIND state are keyed by it."
    })
}

fn cell_component(description: &str) -> Value {
    json!({
        "type": "string",
        "minLength": 1,
        "maxLength": 120,
        "description": description
    })
}

fn tool_result(outcome: ToolOutcome) -> CallToolResult {
    let mut result = if outcome.is_error {
        CallToolResult::structured_error(outcome.value)
    } else {
        CallToolResult::structured(outcome.value)
    };
    if result.content.is_empty() {
        result.content = vec![ContentBlock::text("{}")];
    }
    result
}

fn internal_error(error: impl std::fmt::Display) -> McpError {
    tracing::error!(error = %error, "MCP resource read failed");
    McpError::internal_error("persistent resource read failed", None)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{AppState, testutil};
    use rmcp::ServiceExt;
    use rmcp::model::{CallToolRequestParams, ReadResourceRequestParams};

    async fn role_mcp(role: &str) -> anyhow::Result<(RoleMcp, std::path::PathBuf)> {
        let path = testutil::temp_db_path("mcp");
        let config = std::sync::Arc::new(testutil::fixture_config(&path));
        let store = crate::store::Store::connect(&config).await?;
        let dispatcher = crate::dispatch::Dispatcher::new(config.clone(), store.clone())?;
        let state = std::sync::Arc::new(AppState::assemble(config, store, dispatcher));
        Ok((RoleMcp::new(state, role.to_string()), path))
    }

    fn tool_names(mcp: &RoleMcp) -> Vec<String> {
        mcp.tools()
            .into_iter()
            .map(|tool| tool.name.to_string())
            .collect()
    }

    fn resource_uris(mcp: &RoleMcp) -> Vec<String> {
        mcp.resources()
            .into_iter()
            .map(|resource| resource.uri)
            .collect()
    }

    #[tokio::test]
    async fn roe_check_is_gated_by_config_and_fail_closed_on_missing_doc() -> anyhow::Result<()>
    {
        // Default fixture config: no RoE document -> the tool is not offered.
        let (plain, _) = role_mcp("manager").await?;
        assert!(!tool_names(&plain).contains(&"roe_check".to_string()));

        let db = testutil::temp_db_path("roe");
        let doc = db.with_extension("md");
        let mut config = testutil::fixture_config(&db);
        config.rt_roe_doc = Some(doc.clone());
        let config = Arc::new(config);
        let store = crate::store::Store::connect(&config).await?;
        let dispatcher = crate::dispatch::Dispatcher::new(config.clone(), store.clone())?;
        let state = Arc::new(AppState::assemble(config, store, dispatcher));
        let mcp = RoleMcp::new(state, "manager".to_string());
        assert!(tool_names(&mcp).contains(&"roe_check".to_string()));

        // Configured path but missing file: the fail-closed refusal is the
        // product — answered, not errored.
        let outcome = mcp.roe_check(RoeCheckArgs {
            target: "target.example".into(),
            command: None,
        });
        assert!(!outcome.is_error);
        assert_eq!(outcome.value["allowed"], json!(false));
        assert_eq!(
            outcome.value["target"]["reason_code"],
            json!("ROE_CONFIG_MISSING")
        );
        assert_eq!(outcome.value["roe_doc"]["status"], json!("unreadable"));

        std::fs::write(
            &doc,
            "```json\n{\"machine_enforcement\": {\"in_scope\": [\"target.example\"], \
             \"forbidden_command_patterns\": [\"reboot\"]}}\n```\n",
        )?;
        let outcome = mcp.roe_check(RoeCheckArgs {
            target: "target.example".into(),
            command: Some("reboot now".into()),
        });
        assert_eq!(outcome.value["target"]["reason_code"], json!("IN_SCOPE"));
        assert_eq!(
            outcome.value["command"]["reason_code"],
            json!("FORBIDDEN_COMMAND")
        );
        assert_eq!(outcome.value["allowed"], json!(false));
        let outcome = mcp.roe_check(RoeCheckArgs {
            target: "off.example".into(),
            command: None,
        });
        assert_eq!(outcome.value["target"]["reason_code"], json!("NOT_IN_SCOPE"));
        assert_eq!(outcome.value["roe_doc"]["status"], json!("loaded"));
        Ok(())
    }

    #[tokio::test]
    async fn ops_tools_are_gated_and_start_is_roe_fail_closed() -> anyhow::Result<()> {
        const OPS_TOOLS: [&str; 4] = ["ops_start", "ops_stop", "ops_status", "ops_cleanup"];

        // Default fixture: no ops daemon pair -> ops tools are not offered.
        let (plain, plain_db) = role_mcp("manager").await?;
        for name in OPS_TOOLS {
            assert!(
                !tool_names(&plain).contains(&name.to_string()),
                "{name} offered without SWARM_OPS_DAEMON_URL"
            );
        }
        testutil::remove_db_files(&plain_db).await;

        // Daemon configured (dead port — proves the gates answer before HTTP),
        // RoE path set but file missing.
        let db = testutil::temp_db_path("ops");
        let doc = db.with_extension("md");
        let mut config = testutil::fixture_config(&db);
        config.rt_roe_doc = Some(doc.clone());
        config.ops_daemon_url = Some(url::Url::parse("http://127.0.0.1:1")?);
        config.ops_daemon_token = Some(crate::config::Secret::new("o".repeat(32)));
        let config = Arc::new(config);
        let store = crate::store::Store::connect(&config).await?;
        let dispatcher = crate::dispatch::Dispatcher::new(config.clone(), store.clone())?;
        let state = Arc::new(AppState::assemble(config, store, dispatcher));
        let mcp = RoleMcp::new(state, "manager".to_string());
        let names = tool_names(&mcp);
        for name in OPS_TOOLS {
            assert!(names.contains(&name.to_string()), "{name} missing with ops config");
        }

        // No RoE document on disk: start refused with ROE_CONFIG_MISSING.
        let outcome = mcp
            .ops_start(OpsStartArgs {
                engagement: "gitlab-demo".into(),
                profile: "ad".into(),
            })
            .await;
        assert!(outcome.is_error);
        assert_eq!(outcome.value["error"], json!("ROE_CONFIG_MISSING"));

        std::fs::write(
            &doc,
            "```json\n{\"machine_enforcement\": {\"in_scope\": [\"target.example\"]}}\n```\n",
        )?;

        // Argument gates fire even with a valid RoE.
        let outcome = mcp
            .ops_start(OpsStartArgs {
                engagement: "bad slug!".into(),
                profile: "ad".into(),
            })
            .await;
        assert_eq!(outcome.value["error"], json!("INVALID_ENGAGEMENT"));
        let outcome = mcp
            .ops_start(OpsStartArgs {
                engagement: "gitlab-demo".into(),
                profile: "metasploit".into(),
            })
            .await;
        assert_eq!(outcome.value["error"], json!("INVALID_PROFILE"));

        // RoE configured: the daemon is reached; dead port -> OPS_UNREACHABLE.
        let outcome = mcp
            .ops_start(OpsStartArgs {
                engagement: "gitlab-demo".into(),
                profile: "ad".into(),
            })
            .await;
        assert!(outcome.is_error);
        assert_eq!(outcome.value["error"], json!("OPS_UNREACHABLE"));

        // Teardown/status do NOT require RoE — cleanup must always work.
        let outcome = mcp.ops_status(OpsStatusArgs {}).await;
        assert_eq!(outcome.value["error"], json!("OPS_UNREACHABLE"));
        let outcome = mcp
            .ops_cleanup(OpsCleanupArgs {
                engagement: "gitlab-demo".into(),
            })
            .await;
        assert_eq!(outcome.value["error"], json!("OPS_UNREACHABLE"));
        Ok(())
    }

    #[tokio::test]
    async fn ledger_tools_are_gated_by_slc_config_and_persist_through_it(
    ) -> anyhow::Result<()> {
        const LEDGER_TOOLS: [&str; 8] = [
            "coverage_gaps",
            "coverage_summary",
            "find_next",
            "list_coverage",
            "record_coverage",
            "seed_coverage_frontier",
            "update_coverage",
            "waive_coverage_cell",
        ];

        // Default fixture: no SLC MCP pair -> ledger tools are not offered.
        let (plain, plain_db) = role_mcp("manager").await?;
        for name in LEDGER_TOOLS {
            assert!(
                !tool_names(&plain).contains(&name.to_string()),
                "{name} offered without SWARM_SLC_MCP_URL"
            );
        }
        testutil::remove_db_files(&plain_db).await;

        let docs = Arc::new(std::sync::Mutex::new(std::collections::BTreeMap::new()));
        let base = crate::slc::test_support::spawn_mock(docs, false).await;
        let db = testutil::temp_db_path("ledger");
        let mut config = testutil::fixture_config(&db);
        config.slc_mcp_url = Some(url::Url::parse(&base)?);
        config.slc_mcp_token = Some(crate::config::Secret::new("l".repeat(20)));
        let config = Arc::new(config);
        let store = crate::store::Store::connect(&config).await?;
        let dispatcher = crate::dispatch::Dispatcher::new(config.clone(), store.clone())?;
        let state = Arc::new(AppState::assemble(config, store, dispatcher));
        let mcp = RoleMcp::new(state, "manager".to_string());
        let names = tool_names(&mcp);
        for name in LEDGER_TOOLS {
            assert!(names.contains(&name.to_string()), "{name} missing with SLC config");
        }

        let outcome = RoleMcp::ledger_outcome(
            mcp.state
                .ledger
                .record(
                    &mcp.role,
                    RecordCoverageArgs {
                        engagement: "acme-q4".into(),
                        cell: crate::ledger::CellArgs {
                            asset: "portal.acme.example".into(),
                            risk_area: "auth".into(),
                            vector: "password-spray".into(),
                            stage: "EXPLOIT".into(),
                        },
                        outcome: "ruled_out".into(),
                        evidence: vec!["spray returned 0 valid users".into()],
                        notes: None,
                        task_id: None,
                    },
                )
                .await,
        );
        assert!(!outcome.is_error, "{:?}", outcome.value);
        assert_eq!(outcome.value["engagement"], json!("acme-q4"));
        assert_eq!(outcome.value["persisted"], json!(true));
        let cell_id = outcome.value["cell_id"].as_str().unwrap_or_default();
        assert!(cell_id.starts_with("cell:"), "{cell_id}");

        // FIND ids are monotonic per engagement.
        let first = RoleMcp::ledger_outcome(
            mcp.state
                .ledger
                .find_next(FindNextArgs {
                    engagement: "acme-q4".into(),
                })
                .await,
        );
        assert_eq!(first.value["finding_id"], json!("FIND-001"));
        let second = RoleMcp::ledger_outcome(
            mcp.state
                .ledger
                .find_next(FindNextArgs {
                    engagement: "acme-q4".into(),
                })
                .await,
        );
        assert_eq!(second.value["finding_id"], json!("FIND-002"));

        // Duplicate cells are refused with the machine code, not a silent
        // overwrite; the frontier no longer lists a recorded cell.
        let dup = RoleMcp::ledger_outcome(
            mcp.state
                .ledger
                .record(
                    &mcp.role,
                    RecordCoverageArgs {
                        engagement: "acme-q4".into(),
                        cell: crate::ledger::CellArgs {
                            asset: "portal.acme.example".into(),
                            risk_area: "auth".into(),
                            vector: "password-spray".into(),
                            stage: "EXPLOIT".into(),
                        },
                        outcome: "confirmed".into(),
                        evidence: vec!["x".into()],
                        notes: None,
                        task_id: None,
                    },
                )
                .await,
        );
        assert!(dup.is_error);
        assert_eq!(dup.value["error"], json!("DUPLICATE_CELL"));

        let gaps = RoleMcp::ledger_outcome(
            mcp.state
                .ledger
                .gaps(CoverageGapsArgs {
                    engagement: "acme-q4".into(),
                    limit: None,
                })
                .await,
        );
        assert!(!gaps.is_error);
        assert_eq!(gaps.value["open_cells"], json!(0));

        // A fresh LedgerState against the same SLC store is a process restart:
        // recorded cells and the FIND counter come back from the KB docs.
        let restarted = crate::ledger::LedgerState::new(Some(crate::slc::SlcClient::new(
            url::Url::parse(&base)?,
            "mock-token".to_string(),
        )));
        let summary = restarted
            .summary(CoverageSummaryArgs {
                engagement: "acme-q4".into(),
            })
            .await?;
        assert_eq!(summary["recorded_cells"], json!(1));
        let third = restarted
            .find_next(FindNextArgs {
                engagement: "acme-q4".into(),
            })
            .await?;
        assert_eq!(third["finding_id"], json!("FIND-003"));

        testutil::remove_db_files(&db).await;
        Ok(())
    }

    #[tokio::test]
    async fn manager_catalog_is_global_authority() -> anyhow::Result<()> {
        let (mcp, path) = role_mcp("manager").await?;
        assert_eq!(
            tool_names(&mcp),
            vec![
                "cancel_delivery",
                "dispatch_all",
                "dispatch_to",
                "messaging_clear_queue",
                "messaging_disable",
                "messaging_enable",
                "msg_all",
                "msg_to",
                "telegram_reply"
            ]
        );
        let resources = resource_uris(&mcp);
        assert!(resources.contains(&"swarm://executors".to_string()));
        assert!(resources.contains(&"swarm://activity".to_string()));
        assert!(resources.contains(&"swarm://messaging".to_string()));
        // the dispatch tool schema enumerates exactly the delivery ACL targets
        let dispatch = mcp
            .tools()
            .into_iter()
            .find(|tool| tool.name == "dispatch_to")
            .unwrap();
        let schema = serde_json::to_value(&dispatch.input_schema).unwrap();
        assert_eq!(
            schema["properties"]["recipient"]["enum"],
            json!(["developer", "lead-developer"])
        );
        let enable = mcp
            .tools()
            .into_iter()
            .find(|tool| tool.name == "messaging_enable")
            .unwrap();
        let enable_schema = serde_json::to_value(&enable.input_schema).unwrap();
        assert_eq!(
            enable_schema["required"],
            json!(["agent", "reason", "expected_disabled_at"])
        );
        testutil::remove_db_files(&path).await;
        Ok(())
    }

    #[tokio::test]
    async fn executor_catalog_is_coordination_only() -> anyhow::Result<()> {
        let (mcp, path) = role_mcp("developer").await?;
        assert_eq!(
            tool_names(&mcp),
            vec!["cancel_delivery", "msg_all", "msg_to", "telegram_reply"]
        );
        let resources = resource_uris(&mcp);
        assert!(!resources.contains(&"swarm://executors".to_string()));
        assert!(!resources.contains(&"swarm://activity".to_string()));
        testutil::remove_db_files(&path).await;
        Ok(())
    }

    #[tokio::test]
    async fn authority_catalog_exposes_activity() -> anyhow::Result<()> {
        let (mcp, path) = role_mcp("lead-developer").await?;
        assert_eq!(
            tool_names(&mcp),
            vec![
                "cancel_delivery",
                "dispatch_to",
                "msg_all",
                "msg_to",
                "telegram_reply"
            ]
        );
        let resources = resource_uris(&mcp);
        assert!(resources.contains(&"swarm://activity".to_string()));
        testutil::remove_db_files(&path).await;
        Ok(())
    }

    #[tokio::test]
    async fn hierarchy_json_reports_effective_acl() -> anyhow::Result<()> {
        let (mcp, path) = role_mcp("lead-developer").await?;
        let hierarchy = mcp.hierarchy();
        assert_eq!(hierarchy["caller"], json!("lead-developer"));
        assert_eq!(hierarchy["manager"], json!("manager"));
        assert_eq!(hierarchy["caller_may_dispatch"], json!(["developer"]));
        assert_eq!(hierarchy["caller_delivery_sources"], json!(["manager"]));
        assert_eq!(
            hierarchy["domain_boundary"]["task_system"],
            json!("slc-mcp")
        );
        assert_eq!(
            hierarchy["safeguards"]["telegram_sender_configured"],
            json!(false)
        );
        assert_eq!(
            hierarchy["safeguards"]["busy_recipient_delivery_fifo"],
            json!(true)
        );
        assert_eq!(
            hierarchy["tools"],
            json!([
                "cancel_delivery",
                "dispatch_to",
                "msg_all",
                "msg_to",
                "telegram_reply"
            ])
        );
        assert!(mcp.instructions().contains("queued=true is success"));
        testutil::remove_db_files(&path).await;
        Ok(())
    }

    #[test]
    fn parse_arguments_requires_known_fields_and_ignores_stray_fields() {
        let valid: Result<DispatchArgs, ToolOutcome> = parse_arguments(Some(
            serde_json::from_str(r#"{"recipient":"developer","message":"x"}"#).unwrap(),
        ));
        assert!(valid.is_ok());
        let unknown: Result<DispatchArgs, ToolOutcome> = parse_arguments(Some(
            serde_json::from_str(r#"{"recipient":"developer","message":"x","event_id":"task_event_1","wake_recommended":true}"#).unwrap(),
        ));
        let unknown = unknown.expect("stray LLM fields must be ignored");
        assert_eq!(unknown.agent, "developer");
        assert_eq!(unknown.message, "x");
        let missing: Result<DispatchArgs, ToolOutcome> = parse_arguments(Some(
            serde_json::from_str(r#"{"recipient":"developer"}"#).unwrap(),
        ));
        assert!(missing.is_err(), "required fields are enforced");
        let empty: Result<DispatchArgs, ToolOutcome> = parse_arguments(None);
        assert!(empty.is_err(), "no arguments is an error");
    }

    /// Boot the real router (auth + MCP services) with a mock Hermes and return
    /// the base URL plus the config needed to connect as any role.
    async fn spawn_live_router()
    -> anyhow::Result<(String, Arc<crate::config::Config>, std::path::PathBuf)> {
        let path = testutil::temp_db_path("mcp-e2e");
        let hermes =
            testutil::spawn_mock_hermes(Arc::new(|_, _| (202, json!({"run_id": "run-e2e"})))).await;
        let mut config = testutil::fixture_config(&path);
        config.allowed_hosts = vec!["127.0.0.1".to_string()];
        for agent in config.agents.values_mut() {
            agent.api_url = Some(hermes.parse()?);
        }
        let config = Arc::new(config);
        let store = crate::store::Store::connect(&config).await?;
        let dispatcher = crate::dispatch::Dispatcher::new(config.clone(), store.clone())?;
        let state = Arc::new(AppState::assemble(config.clone(), store, dispatcher));
        let router = crate::http::build_router(state, &tokio_util::sync::CancellationToken::new());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let port = listener.local_addr()?.port();
        tokio::spawn(async move {
            axum::serve(listener, router)
                .await
                .expect("live router serves");
        });
        Ok((format!("http://127.0.0.1:{port}"), config, path))
    }

    fn resource_text(response: &rmcp::model::ReadResourceResult) -> &str {
        let rmcp::model::ResourceContents::TextResourceContents { text, .. } =
            response.contents.first().expect("text content")
        else {
            panic!("resource must be text");
        };
        text.as_str()
    }

    #[tokio::test]
    async fn call_tool_and_read_resource_via_live_router() -> anyhow::Result<()> {
        let (base, config, path) = spawn_live_router().await?;
        let client = rmcp::model::ClientConfig::new(
            rmcp::model::ClientCapabilities::default(),
            rmcp::model::Implementation::new("mcp-e2e", env!("CARGO_PKG_VERSION")),
        )
        .serve(rmcp::transport::StreamableHttpClientTransport::with_client(
            reqwest::Client::builder().build()?,
            rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig::with_uri(
                format!("{base}/mcp/manager"),
            )
            .auth_header(config.agents["manager"].mcp_token.expose()),
        ))
        .await?;

        // transport dispatch end-to-end: MCP call -> ACL -> mock Hermes -> durable result.
        let call = client
            .call_tool(CallToolRequestParams::new("dispatch_to").with_arguments(
                serde_json::from_str(
                    r#"{"recipient":"developer","message":"do it","correlation_id":"slc-task-1"}"#,
                )?,
            ))
            .await?;
        let structured = call.structured_content.expect("structured result");
        assert_eq!(structured["ok"], json!(true));
        assert_eq!(structured["run_id"], json!("run-e2e"));

        // dispatch_all goes through the same wire path as a global authority.
        let call_all = client
            .call_tool(
                CallToolRequestParams::new("dispatch_all")
                    .with_arguments(serde_json::from_str(r#"{"message":"broadcast"}"#)?),
            )
            .await?;
        let structured_all = call_all.structured_content.expect("structured result");
        assert_eq!(structured_all["ok"], json!(true));
        assert_eq!(
            structured_all["results"]["developer"]["run_id"],
            json!("run-e2e")
        );

        // Unknown tools are rejected with METHOD_NOT_FOUND, not silently ignored.
        assert!(
            client
                .call_tool(CallToolRequestParams::new("frobnicate"))
                .await
                .is_err()
        );

        // Resources are served from the store through the HTTP transport.
        let hierarchy = client
            .read_resource(ReadResourceRequestParams::new("swarm://hierarchy"))
            .await?;
        let value: Value = serde_json::from_str(resource_text(&hierarchy))?;
        assert_eq!(value["caller"], json!("manager"));
        assert_eq!(
            value["tools"],
            json!([
                "cancel_delivery",
                "dispatch_all",
                "dispatch_to",
                "messaging_clear_queue",
                "messaging_disable",
                "messaging_enable",
                "msg_all",
                "msg_to",
                "telegram_reply"
            ])
        );

        let operations = client
            .read_resource(ReadResourceRequestParams::new("swarm://operations"))
            .await?;
        assert_eq!(operations.contents.len(), 1);

        // Unknown resources are rejected, never silently empty.
        assert!(
            client
                .read_resource(ReadResourceRequestParams::new("swarm://nope"))
                .await
                .is_err()
        );

        client.cancel().await?;
        testutil::remove_db_files(&path).await;
        Ok(())
    }

    /// Клиент на протоколе 2026-07-28 (server/discover → Discover) обязан получать
    /// SEP-2549 cache-хинты в cacheable-ответах: rmcp 3.16 подставляет ttlMs=0 /
    /// cacheScope=private, если обработчик их не задал (до 3.16 это давало
    /// «ListToolsResult cacheScope/ttlMs Field required» у клиентов на mcp 2.3+).
    #[tokio::test]
    async fn modern_2026_client_gets_cache_hints_on_tools_and_resources() -> anyhow::Result<()> {
        use rmcp::ClientServiceExt as _;
        let (base, config, path) = spawn_live_router().await?;
        let client = rmcp::model::ClientConfig::new(
            rmcp::model::ClientCapabilities::default(),
            rmcp::model::Implementation::new("mcp-2026", env!("CARGO_PKG_VERSION")),
        )
        .serve_with_lifecycle(
            rmcp::transport::StreamableHttpClientTransport::with_client(
                reqwest::Client::builder().build()?,
                rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig::with_uri(
                    format!("{base}/mcp/manager"),
                )
                .auth_header(config.agents["manager"].mcp_token.expose()),
            ),
            rmcp::service::ClientLifecycleMode::Discover {
                preferred_versions: vec![rmcp::model::ProtocolVersion::V_2026_07_28],
            },
        )
        .await?;
        let tools = client.peer().list_tools(None).await?;
        assert_eq!(tools.ttl_ms, Some(0));
        assert_eq!(tools.cache_scope, Some(rmcp::model::CacheScope::Private));
        let resources = client.peer().list_resources(None).await?;
        assert_eq!(resources.ttl_ms, Some(0));
        assert_eq!(resources.cache_scope, Some(rmcp::model::CacheScope::Private));
        client.cancel().await?;
        testutil::remove_db_files(&path).await;
        Ok(())
    }

    #[tokio::test]
    async fn executor_client_gets_its_own_resources() -> anyhow::Result<()> {
        let (base, config, path) = spawn_live_router().await?;
        let manager = rmcp::model::ClientConfig::new(
            rmcp::model::ClientCapabilities::default(),
            rmcp::model::Implementation::new("mcp-e2e-manager", env!("CARGO_PKG_VERSION")),
        )
        .serve(rmcp::transport::StreamableHttpClientTransport::with_client(
            reqwest::Client::builder().build()?,
            rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig::with_uri(
                format!("{base}/mcp/manager"),
            )
            .auth_header(config.agents["manager"].mcp_token.expose()),
        ))
        .await?;
        let delivery = manager
            .call_tool(CallToolRequestParams::new("dispatch_to").with_arguments(
                serde_json::from_value(json!({
                    "recipient": "lead-developer",
                    "message": "Review SLC task slc-task-42",
                    "correlation_id": "slc-task-42"
                }))?,
            ))
            .await?;
        assert_eq!(
            delivery.structured_content.as_ref().unwrap()["correlation_id"],
            json!("slc-task-42")
        );
        manager.cancel().await?;

        let client = rmcp::model::ClientConfig::new(
            rmcp::model::ClientCapabilities::default(),
            rmcp::model::Implementation::new("mcp-e2e", env!("CARGO_PKG_VERSION")),
        )
        .serve(rmcp::transport::StreamableHttpClientTransport::with_client(
            reqwest::Client::builder().build()?,
            rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig::with_uri(
                format!("{base}/mcp/lead-developer"),
            )
            .auth_header(config.agents["lead-developer"].mcp_token.expose()),
        ))
        .await?;
        let activity = client
            .read_resource(ReadResourceRequestParams::new("swarm://activity"))
            .await?;
        let value: Value = serde_json::from_str(resource_text(&activity))?;
        assert_eq!(value["caller"], json!("lead-developer"));
        assert_eq!(value["enabled"], json!(true));
        assert_eq!(value["mode"], json!("record-only"));

        let msg =
            client
                .call_tool(CallToolRequestParams::new("msg_to").with_arguments(
                    serde_json::from_value(json!({"recipient": "developer", "message": "ping", "correlation_id": "slc-task-42"}))?,
                ))
                .await?;
        let msg_value = msg.structured_content.expect("structured result");
        assert_eq!(msg_value["ok"], json!(true));
        assert_eq!(msg_value["recipient"], json!("developer"));
        assert_eq!(msg_value["correlation_id"], json!("slc-task-42"));

        // The executor must NOT see the manager-only alias.
        assert!(
            client
                .read_resource(ReadResourceRequestParams::new("swarm://executors"))
                .await
                .is_err()
        );

        client.cancel().await?;
        testutil::remove_db_files(&path).await;
        Ok(())
    }
}
