//! Engagement process state (plan M5.1/M5.4): the coverage ledger and the
//! FIND-NNN counter live in the swarm-mcp process — one process per swarm is
//! the single writer for its engagements. Durable persistence is an SLC KB
//! document (`coverage_<engagement>` / `rt_counters_<engagement>`) re-read on
//! first touch after a restart — deliberately NOT per-seat `state_*` keys,
//! which would split the ledger across roles.
//!
//! A coverage cell is a 4-tuple (`asset`, `risk_area`, `vector`, `stage`) with stable
//! id `"cell:" + sha1(tuple)[..20]` — the same rule as the Decepticon design,
//! so ids survive renames and page through unchanged. Frontier cells are
//! seeded suggestions (kg `unexplored_surface`, plan M5.7); recording a cell
//! removes it from the frontier. Negative results live only in this ledger
//! (`ruled_out`/`not_applicable`), `rt_info_<engagement>` is a generated
//! projection (plan M5.5).
//!
//! The FIND counter is the canonical ID issuer: findings must never be
//! allocated by counting files (their finding-protocol rule), so
//! `find_next` hands out `FIND-{NNN}` monotonically and persists it.

use std::collections::btree_map::Entry as MapEntry;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use chrono::Utc;
use regex::Regex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha1::{Digest, Sha1};
use tokio::sync::Mutex;

use crate::slc::SlcClient;

pub const LEDGER_SCHEMA_VERSION: u64 = 1;
pub const STATE_HEADING: &str = "## state";

pub const STAGES: [&str; 5] = ["RECON", "SCAN", "EXPLOIT", "POSTEXP", "VERIFY"];
pub const OUTCOMES: [&str; 5] = [
    "in_progress",
    "confirmed",
    "ruled_out",
    "not_applicable",
    "needs_follow_up",
];

/// Outcomes that may not be recorded without at least one evidence pointer.
/// The Decepticon finding-protocol demands evidence for the three negative
/// statuses; we additionally require it for `confirmed` (improvement: an
/// unconfirmed claim with no pointer cannot feed the finding→kg bridge).
fn outcome_requires_evidence(outcome: &str) -> bool {
    outcome != "in_progress"
}

/// Same engagement grammar the SLC kg layer accepts (plan M1.2).
pub fn valid_engagement(engagement: &str) -> bool {
    static RE: std::sync::OnceLock<Regex> = std::sync::OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$").expect("static regex"));
    re.is_match(engagement)
}

fn now() -> String {
    Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Secs, true)
}

fn clean_component(value: &str, field: &str) -> Result<String, LedgerError> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(LedgerError::new("INVALID_CELL", &format!("{field} must not be empty")));
    }
    if trimmed.len() > 120 || trimmed.chars().any(|c| c == '\u{1f}' || c.is_control()) {
        return Err(LedgerError::new(
            "INVALID_CELL",
            &format!("{field} must be printable, no control characters, at most 120 chars"),
        ));
    }
    Ok(trimmed.to_string())
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
pub struct CellKey {
    pub asset: String,
    pub risk_area: String,
    pub vector: String,
    pub stage: String,
}

impl CellKey {
    pub fn new(asset: &str, risk_area: &str, vector: &str, stage: &str) -> Result<Self, LedgerError> {
        let stage = stage.trim().to_ascii_uppercase();
        if !STAGES.contains(&stage.as_str()) {
            return Err(LedgerError::new(
                "BAD_STAGE",
                &format!("stage must be one of {}", STAGES.join(", ")),
            ));
        }
        Ok(Self {
            asset: clean_component(asset, "asset")?,
            risk_area: clean_component(risk_area, "risk_area")?,
            vector: clean_component(vector, "vector")?,
            stage,
        })
    }

    /// `"cell:" + sha1("asset\u{1f}risk_area\u{1f}vector\u{1f}stage")[..20]`.
    pub fn cell_id(&self) -> String {
        let mut hasher = Sha1::new();
        hasher.update(
            [
                self.asset.as_str(),
                self.risk_area.as_str(),
                self.vector.as_str(),
                self.stage.as_str(),
            ]
            .join("\u{1f}"),
        );
        let digest = hasher.finalize();
        let hex = digest.iter().fold(String::with_capacity(40), |mut acc, b| {
            use std::fmt::Write as _;
            let _ = write!(acc, "{b:02x}");
            acc
        });
        format!("cell:{}", &hex[..20])
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Entry {
    pub key: CellKey,
    pub outcome: String,
    #[serde(default)]
    pub evidence: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub notes: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    pub updated_at: String,
    pub updated_by: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct FrontierCell {
    pub key: CellKey,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
    pub seeded_at: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Waiver {
    pub cell_id: String,
    pub key: CellKey,
    pub reason: String,
    pub by: String,
    pub at: String,
}

#[derive(Debug, Clone)]
pub struct Ledger {
    pub engagement: String,
    pub updated_at: String,
    pub entries: BTreeMap<String, Entry>,
    pub frontier: BTreeMap<String, FrontierCell>,
    pub waivers: BTreeMap<String, Waiver>,
}

impl Ledger {
    #[cfg(test)]
    pub(crate) fn fresh_for_test(engagement: &str) -> Self {
        Self::fresh(engagement)
    }

    fn fresh(engagement: &str) -> Self {
        Self {
            engagement: engagement.to_string(),
            updated_at: now(),
            entries: BTreeMap::new(),
            frontier: BTreeMap::new(),
            waivers: BTreeMap::new(),
        }
    }

    fn validate_outcome(outcome: &str, evidence: &[String]) -> Result<(), LedgerError> {
        if !OUTCOMES.contains(&outcome) {
            return Err(LedgerError::new(
                "BAD_OUTCOME",
                &format!("outcome must be one of {}", OUTCOMES.join(", ")),
            ));
        }
        if outcome_requires_evidence(outcome)
            && !evidence.iter().any(|e| !e.trim().is_empty())
        {
            return Err(LedgerError::new(
                "EVIDENCE_REQUIRED",
                &format!("outcome '{outcome}' requires at least one evidence pointer"),
            ));
        }
        Ok(())
    }

    fn clean_evidence(evidence: &[String]) -> Result<Vec<String>, LedgerError> {
        if evidence.len() > 20 {
            return Err(LedgerError::new("EVIDENCE_TOO_MANY", "at most 20 evidence pointers"));
        }
        let mut cleaned = Vec::with_capacity(evidence.len());
        for item in evidence {
            let item = item.trim();
            if item.is_empty() {
                continue;
            }
            if item.len() > 500 {
                return Err(LedgerError::new(
                    "EVIDENCE_TOO_LONG",
                    "each evidence pointer is at most 500 chars",
                ));
            }
            cleaned.push(item.to_string());
        }
        Ok(cleaned)
    }

    /// Creates a recorded cell. Fails on duplicates and on waived cells.
    pub fn record(
        &mut self,
        key: &CellKey,
        outcome: &str,
        evidence: &[String],
        notes: Option<&str>,
        task_id: Option<&str>,
        by: &str,
    ) -> Result<Entry, LedgerError> {
        Self::validate_outcome(outcome, evidence)?;
        let evidence = Self::clean_evidence(evidence)?;
        let cell_id = key.cell_id();
        if self.entries.contains_key(&cell_id) {
            return Err(LedgerError::new(
                "DUPLICATE_CELL",
                "cell already recorded — use update_coverage to change it",
            ));
        }
        if self.waivers.contains_key(&cell_id) {
            return Err(LedgerError::new(
                "WAIVED_CELL",
                "cell is waived — lift the waiver record before recording work",
            ));
        }
        let entry = Entry {
            key: key.clone(),
            outcome: outcome.to_string(),
            evidence,
            notes: notes.map(str::trim).filter(|s| !s.is_empty()).map(str::to_string),
            task_id: task_id.map(str::trim).filter(|s| !s.is_empty()).map(str::to_string),
            updated_at: now(),
            updated_by: by.to_string(),
        };
        self.frontier.remove(&cell_id);
        self.entries.insert(cell_id, entry.clone());
        self.updated_at = now();
        Ok(entry)
    }

    /// Transitions an existing cell: optional new outcome, evidence appended,
    /// notes replaced.
    pub fn update(
        &mut self,
        cell_id: &str,
        outcome: Option<&str>,
        evidence: &[String],
        notes: Option<&str>,
        task_id: Option<&str>,
        by: &str,
    ) -> Result<Entry, LedgerError> {
        let Some(entry) = self.entries.get_mut(cell_id) else {
            return Err(LedgerError::new(
                "UNKNOWN_CELL",
                "no recorded cell with this cell_id",
            ));
        };
        let extra = Self::clean_evidence(evidence)?;
        let outcome = outcome.unwrap_or(&entry.outcome);
        let mut merged = entry.evidence.clone();
        merged.extend(extra);
        Self::validate_outcome(outcome, &merged)?;
        entry.outcome = outcome.to_string();
        entry.evidence = merged;
        if let Some(notes) = notes {
            entry.notes = Some(notes.trim().to_string());
        }
        if let Some(task_id) = task_id.map(str::trim).filter(|s| !s.is_empty()) {
            entry.task_id = Some(task_id.to_string());
        }
        entry.updated_at = now();
        entry.updated_by = by.to_string();
        self.updated_at = now();
        Ok(entry.clone())
    }

    /// Adds frontier suggestions (idempotent by `cell_id`). Cells already
    /// recorded or waived are skipped, not seeded.
    pub fn seed_frontier(
        &mut self,
        cells: &[(CellKey, Option<String>)],
    ) -> Value {
        let (mut seeded, mut duplicate, mut recorded, mut waived) = (0, 0, 0, 0);
        for (key, source) in cells {
            let cell_id = key.cell_id();
            if self.entries.contains_key(&cell_id) {
                recorded += 1;
            } else if self.waivers.contains_key(&cell_id) {
                waived += 1;
            } else {
                match self.frontier.entry(cell_id) {
                    MapEntry::Occupied(_) => duplicate += 1,
                    MapEntry::Vacant(slot) => {
                        slot.insert(FrontierCell {
                            key: key.clone(),
                            source: source
                                .as_deref()
                                .map(str::trim)
                                .filter(|s| !s.is_empty())
                                .map(str::to_string),
                            seeded_at: now(),
                        });
                        seeded += 1;
                    }
                }
            }
        }
        self.updated_at = now();
        json!({"seeded": seeded, "already_in_frontier": duplicate,
               "skipped_recorded": recorded, "skipped_waived": waived})
    }

    /// Removes a frontier cell and records a waiver; a recorded entry keeps
    /// its history but stops counting as a gap.
    pub fn waive(
        &mut self,
        cell_id: &str,
        key: &CellKey,
        reason: &str,
        by: &str,
    ) -> Result<(), LedgerError> {
        let reason = reason.trim();
        if reason.is_empty() || reason.len() > 500 {
            return Err(LedgerError::new(
                "INVALID_WAIVER",
                "waiver reason must be 1..=500 chars",
            ));
        }
        if cell_id != key.cell_id() {
            return Err(LedgerError::new(
                "CELL_ID_MISMATCH",
                "cell_id does not match the provided asset/risk_area/vector/stage tuple",
            ));
        }
        self.frontier.remove(cell_id);
        self.waivers.insert(
            cell_id.to_string(),
            Waiver {
                cell_id: cell_id.to_string(),
                key: key.clone(),
                reason: reason.to_string(),
                by: by.to_string(),
                at: now(),
            },
        );
        self.updated_at = now();
        Ok(())
    }

    pub fn list(
        &self,
        stage: Option<&str>,
        risk_area: Option<&str>,
        outcome: Option<&str>,
        limit: usize,
    ) -> Result<Value, LedgerError> {
        if let Some(outcome) = outcome
            && !OUTCOMES.contains(&outcome)
        {
            return Err(LedgerError::new("BAD_OUTCOME", "unknown outcome filter"));
        }
        let stage = stage.map(|s| s.trim().to_ascii_uppercase());
        let mut cells = Vec::new();
        let mut matched = 0usize;
        for entry in self.entries.values() {
            if stage.as_deref().is_some_and(|s| entry.key.stage != s) {
                continue;
            }
            if risk_area.is_some_and(|r| entry.key.risk_area != r.trim()) {
                continue;
            }
            if outcome.is_some_and(|o| entry.outcome != o) {
                continue;
            }
            matched += 1;
            if cells.len() < limit {
                cells.push(entry_value(entry));
            }
        }
        Ok(json!({
            "engagement": self.engagement,
            "cells": cells,
            "matched": matched,
            "truncated": matched > cells.len(),
        }))
    }

    /// Everything still open: unwaived frontier cells plus unresolved entries
    /// (`in_progress` / `needs_follow_up`), grouped by `risk_area`×`vector`.
    pub fn gaps(&self, limit: usize) -> Value {
        let mut groups: BTreeMap<(String, String), Vec<Value>> = BTreeMap::new();
        let mut total = 0usize;
        let mut push = |key: &CellKey, status: &str, extra: Option<&str>| {
            total += 1;
            let entry = groups
                .entry((key.risk_area.clone(), key.vector.clone()))
                .or_default();
            if entry.len() < limit {
                let mut value = json!({
                    "cell_id": key.cell_id(),
                    "asset": key.asset,
                    "stage": key.stage,
                    "status": status,
                });
                if let Some(extra) = extra {
                    value["source"] = json!(extra);
                }
                entry.push(value);
            }
        };
        for cell in self.frontier.values() {
            push(&cell.key, "open", cell.source.as_deref());
        }
        for entry in self.entries.values() {
            if matches!(entry.outcome.as_str(), "in_progress" | "needs_follow_up") {
                push(&entry.key, &entry.outcome, entry.task_id.as_deref());
            }
        }
        let gaps: Vec<Value> = groups
            .into_iter()
            .map(|((risk_area, vector), cells)| {
                json!({"risk_area": risk_area, "vector": vector, "cells": cells})
            })
            .collect();
        json!({
            "engagement": self.engagement,
            "gaps": gaps,
            "open_cells": total,
            "waived_cells": self.waivers.len(),
        })
    }

    pub fn summary(&self) -> Value {
        let mut by_outcome: BTreeMap<&str, usize> = BTreeMap::new();
        let mut by_stage: BTreeMap<&str, usize> = BTreeMap::new();
        let mut covered: BTreeSet<&str> = BTreeSet::new();
        for entry in self.entries.values() {
            *by_outcome.entry(entry.outcome.as_str()).or_insert(0) += 1;
            *by_stage.entry(entry.key.stage.as_str()).or_insert(0) += 1;
            if matches!(
                entry.outcome.as_str(),
                "confirmed" | "ruled_out" | "not_applicable"
            ) {
                covered.insert(&entry.key.risk_area);
            }
        }
        json!({
            "engagement": self.engagement,
            "updated_at": self.updated_at,
            "recorded_cells": self.entries.len(),
            "frontier_cells": self.frontier.len(),
            "waived_cells": self.waivers.len(),
            "by_outcome": by_outcome.into_iter().map(|(k, v)| (k.to_string(), v)).collect::<BTreeMap<_, _>>(),
            "by_stage": by_stage.into_iter().map(|(k, v)| (k.to_string(), v)).collect::<BTreeMap<_, _>>(),
            "risk_areas_covered": covered.into_iter().collect::<Vec<_>>(),
        })
    }

    pub fn to_value(&self) -> Value {
        json!({
            "schema_version": LEDGER_SCHEMA_VERSION,
            "engagement": self.engagement,
            "updated_at": self.updated_at,
            "entries": self.entries.values().cloned().collect::<Vec<_>>(),
            "frontier": self.frontier.values().cloned().collect::<Vec<_>>(),
            "waivers": self.waivers.values().cloned().collect::<Vec<_>>(),
        })
    }

    pub fn from_value(value: &Value) -> Result<Self, String> {
        if value["schema_version"].as_u64() != Some(LEDGER_SCHEMA_VERSION) {
            return Err(format!(
                "unsupported schema_version {:?}",
                value["schema_version"].as_u64()
            ));
        }
        let engagement = value["engagement"]
            .as_str()
            .filter(|s| valid_engagement(s))
            .ok_or("missing or invalid engagement")?
            .to_string();
        let mut ledger = Self::fresh(&engagement);
        ledger.updated_at = value["updated_at"]
            .as_str()
            .unwrap_or_default()
            .to_string();
        if let Some(entries) = value["entries"].as_array() {
            for raw in entries {
                let entry: Entry =
                    serde_json::from_value(raw.clone()).map_err(|e| format!("entry: {e}"))?;
                let cell_id = entry.key.cell_id();
                ledger.entries.insert(cell_id, entry);
            }
        }
        if let Some(cells) = value["frontier"].as_array() {
            for raw in cells {
                let cell: FrontierCell =
                    serde_json::from_value(raw.clone()).map_err(|e| format!("frontier: {e}"))?;
                ledger.frontier.insert(cell.key.cell_id(), cell);
            }
        }
        if let Some(waivers) = value["waivers"].as_array() {
            for raw in waivers {
                let waiver: Waiver =
                    serde_json::from_value(raw.clone()).map_err(|e| format!("waiver: {e}"))?;
                if waiver.key.cell_id() != waiver.cell_id {
                    return Err(format!("waiver {} has a tampered cell_id", waiver.cell_id));
                }
                let cell_id = waiver.cell_id.clone();
                ledger.waivers.insert(cell_id, waiver);
            }
        }
        Ok(ledger)
    }
}

fn entry_value(entry: &Entry) -> Value {
    json!({
        "cell_id": entry.key.cell_id(),
        "asset": entry.key.asset,
        "risk_area": entry.key.risk_area,
        "vector": entry.key.vector,
        "stage": entry.key.stage,
        "outcome": entry.outcome,
        "evidence": entry.evidence,
        "notes": entry.notes,
        "task_id": entry.task_id,
        "updated_at": entry.updated_at,
        "updated_by": entry.updated_by,
    })
}

#[derive(Debug, Clone)]
pub struct Counters {
    pub engagement: String,
    /// The next `FIND-` number to hand out (1 = never allocated yet).
    pub find_next: u64,
    pub updated_at: String,
}

impl Counters {
    fn fresh(engagement: &str) -> Self {
        Self {
            engagement: engagement.to_string(),
            find_next: 1,
            updated_at: now(),
        }
    }

    /// Issues the next id and advances the counter (single writer per swarm).
    pub fn next_find(&mut self) -> u64 {
        let issued = self.find_next;
        self.find_next = issued.saturating_add(1);
        self.updated_at = now();
        issued
    }

    pub fn to_value(&self) -> Value {
        json!({
            "schema_version": LEDGER_SCHEMA_VERSION,
            "engagement": self.engagement,
            "find_next": self.find_next,
            "updated_at": self.updated_at,
        })
    }

    pub fn from_value(value: &Value) -> Result<Self, String> {
        if value["schema_version"].as_u64() != Some(LEDGER_SCHEMA_VERSION) {
            return Err("unsupported counters schema_version".to_string());
        }
        let engagement = value["engagement"]
            .as_str()
            .filter(|s| valid_engagement(s))
            .ok_or("missing or invalid engagement")?
            .to_string();
        let find_next = value["find_next"]
            .as_u64()
            .filter(|v| *v >= 1)
            .ok_or("find_next must be a positive integer")?;
        Ok(Self {
            engagement,
            find_next,
            updated_at: value["updated_at"].as_str().unwrap_or_default().to_string(),
        })
    }
}

// ── KB document rendering/parsing ─────────────────────────────────────────

fn doc_intro(engagement: &str) -> String {
    format!(
        "# coverage_{engagement}\n\n\
         Машинальный журнал покрытия engagement'а `{engagement}` (plan M5.4). \
         Единственный писатель — процесс swarm-mcp этого роя; клетки: \
         in_progress/confirmed/ruled_out/not_applicable/needs_follow_up + frontier + waivers. \
         Negative results живут только здесь; правки руками перезаписываются при следующем сохранении.\n"
    )
}

fn state_block_json(state: &Value) -> String {
    format!("```json\n{}\n```", serde_json::to_string_pretty(state).expect("serializable state"))
}

pub fn render_coverage_doc(ledger: &Ledger) -> String {
    format!(
        "{}\n{STATE_HEADING}\n\n{}\n",
        doc_intro(&ledger.engagement),
        state_block_json(&ledger.to_value())
    )
}

pub fn render_counters_doc(counters: &Counters) -> String {
    format!(
        "# rt_counters_{engagement}\n\n\
         Машинальный счётчик FIND-NNN engagement'а `{engagement}` (plan M5.1). \
         Единственный писатель — процесс swarm-mcp; `find_next` — следующий выдаваемый номер.\n\n\
         {STATE_HEADING}\n\n{state}\n",
        engagement = counters.engagement,
        state = state_block_json(&counters.to_value())
    )
}

/// Extracts the JSON state object from the first code fence of a
/// ledger/counters document.
pub fn parse_state_block(text: &str) -> Result<Value, String> {
    let after = text
        .split_once("```json")
        .ok_or("no ```json state block found")?
        .1;
    let body = after.split_once("```").ok_or("unterminated ```json block")?.0;
    serde_json::from_str(body.trim()).map_err(|e| format!("state block: {e}"))
}

// ── argument types (MCP tool surface) ─────────────────────────────────────

#[derive(Debug, Deserialize)]
pub struct CellArgs {
    pub asset: String,
    pub risk_area: String,
    pub vector: String,
    pub stage: String,
}

#[derive(Debug, Deserialize)]
pub struct RecordCoverageArgs {
    pub engagement: String,
    #[serde(flatten)]
    pub cell: CellArgs,
    pub outcome: String,
    #[serde(default)]
    pub evidence: Vec<String>,
    #[serde(default)]
    pub notes: Option<String>,
    #[serde(default)]
    pub task_id: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct UpdateCoverageArgs {
    pub engagement: String,
    pub cell_id: String,
    #[serde(default)]
    pub outcome: Option<String>,
    #[serde(default)]
    pub evidence: Vec<String>,
    #[serde(default)]
    pub notes: Option<String>,
    #[serde(default)]
    pub task_id: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct ListCoverageArgs {
    pub engagement: String,
    #[serde(default)]
    pub stage: Option<String>,
    #[serde(default)]
    pub risk_area: Option<String>,
    #[serde(default)]
    pub outcome: Option<String>,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Deserialize)]
pub struct CoverageGapsArgs {
    pub engagement: String,
    #[serde(default)]
    pub limit: Option<usize>,
}

#[derive(Debug, Deserialize)]
pub struct SeedCoverageFrontierArgs {
    pub engagement: String,
    pub cells: Vec<CellSeed>,
}

#[derive(Debug, Deserialize)]
pub struct CellSeed {
    #[serde(flatten)]
    pub cell: CellArgs,
    #[serde(default)]
    pub source: Option<String>,
}

#[derive(Debug, Deserialize)]
pub struct WaiveCoverageCellArgs {
    pub engagement: String,
    #[serde(default)]
    pub cell_id: Option<String>,
    #[serde(default, flatten)]
    pub cell: Option<CellArgs>,
    pub reason: String,
}

#[derive(Debug, Deserialize)]
pub struct CoverageSummaryArgs {
    pub engagement: String,
}

#[derive(Debug, Deserialize)]
pub struct FindNextArgs {
    pub engagement: String,
}

// ── process state: the single-writer holder ───────────────────────────────

#[derive(Debug)]
pub struct LedgerError {
    pub code: &'static str,
    pub detail: String,
}

impl LedgerError {
    pub fn new(code: &'static str, detail: &str) -> Self {
        Self {
            code,
            detail: detail.to_string(),
        }
    }
}

impl From<String> for LedgerError {
    fn from(detail: String) -> Self {
        Self {
            code: "LEDGER_STATE_UNPARSEABLE",
            detail,
        }
    }
}

impl std::fmt::Display for LedgerError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.detail)
    }
}

impl std::error::Error for LedgerError {}

#[derive(Clone, Default)]
struct Cache {
    ledgers: BTreeMap<String, Ledger>,
    counters: BTreeMap<String, Counters>,
}

/// Owns the in-memory process state and its KB persistence. `slc = None`
/// (no `SWARM_SLC_MCP_URL`) keeps the tools unregistered; unit tests use it
/// as an in-memory store. Cloned cheaply into every handler via Arc.
#[derive(Clone)]
pub struct LedgerState {
    inner: Arc<Inner>,
}

struct Inner {
    slc: Option<SlcClient>,
    cache: Mutex<Cache>,
}

const DEFAULT_LIST_LIMIT: usize = 50;
const MAX_LIST_LIMIT: usize = 200;

impl LedgerState {
    pub fn new(slc: Option<SlcClient>) -> Self {
        Self {
            inner: Arc::new(Inner {
                slc,
                cache: Mutex::new(Cache::default()),
            }),
        }
    }

    fn engagement_or_err(engagement: &str) -> Result<(), LedgerError> {
        if valid_engagement(engagement) {
            Ok(())
        } else {
            Err(LedgerError::new(
                "INVALID_ENGAGEMENT",
                "engagement must match ^[A-Za-z0-9][A-Za-z0-9._-]{0,127}$",
            ))
        }
    }

    async fn load_ledger(
        &self,
        engagement: &str,
        cache: &mut Cache,
    ) -> Result<Ledger, LedgerError> {
        if let Some(ledger) = cache.ledgers.get(engagement) {
            return Ok(ledger.clone());
        }
        let Some(slc) = &self.inner.slc else {
            return Ok(Ledger::fresh(engagement));
        };
        match slc.document_content(&coverage_doc_id(engagement)).await {
            Ok(None) => Ok(Ledger::fresh(engagement)),
            Ok(Some(text)) => {
                let value = parse_state_block(&text)?;
                let ledger = Ledger::from_value(&value)?;
                cache.ledgers.insert(engagement.to_string(), ledger.clone());
                Ok(ledger)
            }
            Err(error) => Err(LedgerError::new("SLC_READ_FAILED", &error)),
        }
    }

    async fn load_counters(
        &self,
        engagement: &str,
        cache: &mut Cache,
    ) -> Result<Counters, LedgerError> {
        if let Some(counters) = cache.counters.get(engagement) {
            return Ok(counters.clone());
        }
        let Some(slc) = &self.inner.slc else {
            return Ok(Counters::fresh(engagement));
        };
        match slc.document_content(&counters_doc_id(engagement)).await {
            Ok(None) => Ok(Counters::fresh(engagement)),
            Ok(Some(text)) => {
                let value = parse_state_block(&text)?;
                let counters = Counters::from_value(&value)?;
                cache.counters.insert(engagement.to_string(), counters.clone());
                Ok(counters)
            }
            Err(error) => Err(LedgerError::new("SLC_READ_FAILED", &error)),
        }
    }

    async fn persist(
        &self,
        document_id: &str,
        content: &str,
    ) -> Result<(), String> {
        let Some(slc) = &self.inner.slc else {
            return Ok(());
        };
        slc.upsert_document(document_id, content).await
    }

    async fn with_ledger<F, R>(
        &self,
        engagement: &str,
        mutate: F,
    ) -> Result<Value, LedgerError>
    where
        F: FnOnce(&mut Ledger) -> Result<R, LedgerError>,
        R: Into<Value>,
    {
        Self::engagement_or_err(engagement)?;
        let mut guard = self.inner.cache.lock().await;
        let mut ledger = self.load_ledger(engagement, &mut guard).await?;
        let result = mutate(&mut ledger)?;
        guard.ledgers.insert(engagement.to_string(), ledger.clone());
        let persisted = match self
            .persist(&coverage_doc_id(engagement), &render_coverage_doc(&ledger))
            .await
        {
            Ok(()) => json!(true),
            Err(error) => json!({"ok": false, "error": error}),
        };
        drop(guard);
        let mut value = result.into();
        value["engagement"] = json!(engagement);
        value["persisted"] = persisted;
        Ok(value)
    }

    pub async fn record(&self, role: &str, args: RecordCoverageArgs) -> Result<Value, LedgerError> {
        let key = CellKey::new(
            &args.cell.asset,
            &args.cell.risk_area,
            &args.cell.vector,
            &args.cell.stage,
        )?;
        self.with_ledger(&args.engagement, move |ledger| {
            let entry = ledger.record(
                &key,
                &args.outcome,
                &args.evidence,
                args.notes.as_deref(),
                args.task_id.as_deref(),
                role,
            )?;
            Ok(json!({"cell_id": entry.key.cell_id(), "entry": entry_value(&entry)}))
        })
        .await
    }

    pub async fn update(&self, role: &str, args: UpdateCoverageArgs) -> Result<Value, LedgerError> {
        self.with_ledger(&args.engagement, move |ledger| {
            let entry = ledger.update(
                &args.cell_id,
                args.outcome.as_deref(),
                &args.evidence,
                args.notes.as_deref(),
                args.task_id.as_deref(),
                role,
            )?;
            Ok(json!({"cell_id": entry.key.cell_id(), "entry": entry_value(&entry)}))
        })
        .await
    }

    pub async fn seed_frontier(
        &self,
        args: SeedCoverageFrontierArgs,
    ) -> Result<Value, LedgerError> {
        if args.cells.is_empty() || args.cells.len() > 200 {
            return Err(LedgerError::new(
                "INVALID_CELLS",
                "cells must contain 1..=200 entries",
            ));
        }
        let mut keys = Vec::with_capacity(args.cells.len());
        for seed in &args.cells {
            keys.push((
                CellKey::new(
                    &seed.cell.asset,
                    &seed.cell.risk_area,
                    &seed.cell.vector,
                    &seed.cell.stage,
                )?,
                seed.source.clone(),
            ));
        }
        self.with_ledger(&args.engagement, move |ledger| {
            Ok(ledger.seed_frontier(&keys))
        })
        .await
    }

    pub async fn waive(&self, role: &str, args: WaiveCoverageCellArgs) -> Result<Value, LedgerError> {
        let cell = args
            .cell
            .as_ref()
            .ok_or_else(|| LedgerError::new("INVALID_CELL", "asset/risk_area/vector/stage are required to place a waiver"))?;
        let key = CellKey::new(&cell.asset, &cell.risk_area, &cell.vector, &cell.stage)?;
        let cell_id = args.cell_id.unwrap_or_else(|| key.cell_id());
        self.with_ledger(&args.engagement, move |ledger| {
            ledger.waive(&cell_id, &key, &args.reason, role)?;
            Ok(json!({"cell_id": cell_id, "waived": true}))
        })
        .await
    }

    pub async fn list(&self, args: ListCoverageArgs) -> Result<Value, LedgerError> {
        Self::engagement_or_err(&args.engagement)?;
        let limit = args.limit.unwrap_or(DEFAULT_LIST_LIMIT).clamp(1, MAX_LIST_LIMIT);
        let mut guard = self.inner.cache.lock().await;
        let ledger = self.load_ledger(&args.engagement, &mut guard).await?;
        drop(guard);
        ledger.list(
            args.stage.as_deref(),
            args.risk_area.as_deref(),
            args.outcome.as_deref(),
            limit,
        )
    }

    pub async fn gaps(&self, args: CoverageGapsArgs) -> Result<Value, LedgerError> {
        Self::engagement_or_err(&args.engagement)?;
        let limit = args.limit.unwrap_or(DEFAULT_LIST_LIMIT).clamp(1, MAX_LIST_LIMIT);
        let mut guard = self.inner.cache.lock().await;
        let ledger = self.load_ledger(&args.engagement, &mut guard).await?;
        drop(guard);
        Ok(ledger.gaps(limit))
    }

    pub async fn summary(&self, args: CoverageSummaryArgs) -> Result<Value, LedgerError> {
        Self::engagement_or_err(&args.engagement)?;
        let mut guard = self.inner.cache.lock().await;
        let ledger = self.load_ledger(&args.engagement, &mut guard).await?;
        drop(guard);
        Ok(ledger.summary())
    }

    pub async fn find_next(&self, args: FindNextArgs) -> Result<Value, LedgerError> {
        Self::engagement_or_err(&args.engagement)?;
        let mut guard = self.inner.cache.lock().await;
        let mut counters = self.load_counters(&args.engagement, &mut guard).await?;
        let issued = counters.next_find();
        guard.counters.insert(args.engagement.clone(), counters.clone());
        let persisted = match self
            .persist(
                &counters_doc_id(&args.engagement),
                &render_counters_doc(&counters),
            )
            .await
        {
            Ok(()) => json!(true),
            Err(error) => json!({"ok": false, "error": error}),
        };
        drop(guard);
        Ok(json!({
            "engagement": args.engagement,
            "finding_id": format!("FIND-{issued:03}"),
            "number": issued,
            "persisted": persisted,
        }))
    }
}

pub fn coverage_doc_id(engagement: &str) -> String {
    format!("coverage_{engagement}")
}

pub fn counters_doc_id(engagement: &str) -> String {
    format!("rt_counters_{engagement}")
}

// ── tests ─────────────────────────────────────────────────────────────────

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> CellKey {
        CellKey::new("10.0.0.5", "auth", "http-basic", "SCAN").expect("valid key")
    }

    #[test]
    fn cell_ids_are_stable_and_tuple_sensitive() {
        let a = key().cell_id();
        assert!(a.starts_with("cell:"));
        assert_eq!(a.len(), 5 + 20);
        assert_eq!(a, key().cell_id());
        let other = CellKey::new("10.0.0.5", "auth", "http-basic", "VERIFY")
            .expect("valid")
            .cell_id();
        assert_ne!(a, other);
        // separator sensitivity: ("a|b", "c") must not collide with ("a", "b|c")
        let x = CellKey::new("a|b", "c", "v", "SCAN").expect("valid").cell_id();
        let y = CellKey::new("a", "b|c", "v", "SCAN").expect("valid").cell_id();
        assert_ne!(x, y);
    }

    #[test]
    fn stage_is_normalized_and_validated() {
        assert_eq!(
            CellKey::new("a", "b", "c", " scan").expect("valid").stage,
            "SCAN"
        );
        assert_eq!(
            CellKey::new("a", "b", "c", "PostExp").expect("valid").stage,
            "POSTEXP"
        );
        assert_eq!(
            CellKey::new("a", "b", "c", "deploy").unwrap_err().code,
            "BAD_STAGE"
        );
        assert_eq!(
            CellKey::new(" a ", "b", "c", "SCAN").expect("valid").asset,
            "a"
        );
    }

    #[test]
    fn evidence_gate_blocks_bare_negatives_and_confirmed() {
        let mut ledger = Ledger::fresh("eng-1");
        assert_eq!(
            ledger
                .record(&key(), "ruled_out", &[], None, None, "rt-pentester-1")
                .unwrap_err()
                .code,
            "EVIDENCE_REQUIRED"
        );
        assert_eq!(
            ledger
                .record(&key(), "confirmed", &[], None, None, "rt-verifier")
                .unwrap_err()
                .code,
            "EVIDENCE_REQUIRED"
        );
        assert!(
            ledger
                .record(&key(), "in_progress", &[], None, None, "rt-pentester-1")
                .is_ok()
        );
    }

    #[test]
    fn record_update_waive_lifecycle() {
        let mut ledger = Ledger::fresh("eng-1");
        let cell_id = key().cell_id();
        ledger
            .seed_frontier(&[(key(), Some("kg:unexplored_surface".to_string()))]);
        assert!(ledger.frontier.contains_key(&cell_id));

        ledger
            .record(
                &key(),
                "in_progress",
                &[],
                None,
                Some("task-9"),
                "rt-pentester-1",
            )
            .expect("recorded");
        assert!(
            !ledger.frontier.contains_key(&cell_id),
            "recording consumes the frontier cell"
        );
        assert_eq!(
            ledger
                .record(&key(), "in_progress", &[], None, None, "x")
                .unwrap_err()
                .code,
            "DUPLICATE_CELL"
        );

        let updated = ledger
            .update(
                &cell_id,
                Some("ruled_out"),
                &["findings/evidence/FIND-001_baseline.txt".to_string()],
                Some("401 on every path variant"),
                None,
                "rt-verifier",
            )
            .expect("updated");
        assert_eq!(updated.outcome, "ruled_out");
        assert_eq!(updated.evidence.len(), 1);
        assert_eq!(updated.task_id.as_deref(), Some("task-9"), "kept when not replaced");

        // downgrade to in_progress without new evidence is legal (merged evidence)
        ledger
            .update(&cell_id, Some("needs_follow_up"), &[], None, None, "rt-manager")
            .expect("transition");

        assert_eq!(
            ledger
                .update("cell:nonexistent", Some("confirmed"), &["x".to_string()], None, None, "x")
                .unwrap_err()
                .code,
            "UNKNOWN_CELL"
        );
    }

    #[test]
    fn waived_cells_leave_frontier_and_block_recording() {
        let mut ledger = Ledger::fresh("eng-1");
        let cell_id = key().cell_id();
        ledger.seed_frontier(&[(key(), None)]);
        ledger.waive(&cell_id, &key(), "asset decommissioned", "rt-manager").expect("waived");
        assert!(ledger.frontier.is_empty());
        assert_eq!(
            ledger
                .record(&key(), "in_progress", &[], None, None, "x")
                .unwrap_err()
                .code,
            "WAIVED_CELL"
        );
        // re-seeding an existing cell is skipped, not duplicated
        assert_eq!(
            ledger.seed_frontier(&[(key(), None)])["skipped_waived"],
            json!(1)
        );
        let wrong = CellKey::new("other", "auth", "http-basic", "SCAN").expect("valid");
        assert_eq!(
            ledger.waive(&wrong.cell_id(), &key(), "reason", "x").unwrap_err().code,
            "CELL_ID_MISMATCH"
        );
    }

    #[test]
    fn gaps_group_frontier_and_unresolved_excluding_waived() {
        let mut ledger = Ledger::fresh("eng-1");
        let k1 = key();
        let k2 = CellKey::new("10.0.0.5", "exposure", "cve-2026-19478", "EXPLOIT").expect("valid");
        ledger.seed_frontier(&[(k1.clone(), Some("kg".to_string())), (k2.clone(), None)]);
        ledger
            .record(&k2, "in_progress", &[], None, Some("task-3"), "rt-pentester-2")
            .expect("recorded");
        ledger.waive(&k1.cell_id(), &k1, "out of engagement depth", "rt-manager").expect("waived");
        let gaps = ledger.gaps(50);
        assert_eq!(gaps["open_cells"], json!(1), "only the unresolved entry remains");
        assert_eq!(gaps["waived_cells"], json!(1));
        assert_eq!(gaps["gaps"][0]["vector"], json!("cve-2026-19478"));
        assert_eq!(gaps["gaps"][0]["cells"][0]["status"], json!("in_progress"));
    }

    #[test]
    fn summary_counts_and_coverage() {
        let mut ledger = Ledger::fresh("eng-1");
        ledger
            .record(&key(), "confirmed", &["FIND-001".to_string()], None, None, "rt-verifier")
            .expect("confirmed");
        ledger
            .record(
                &CellKey::new("10.0.0.5", "exposure", "open-dir", "RECON").expect("valid"),
                "ruled_out",
                &["ev".to_string()],
                None,
                None,
                "rt-recon-1",
            )
            .expect("ruled_out");
        let summary = ledger.summary();
        assert_eq!(summary["recorded_cells"], json!(2));
        assert_eq!(summary["by_outcome"]["confirmed"], json!(1));
        assert_eq!(summary["by_stage"]["RECON"], json!(1));
        let mut areas: Vec<&str> = vec!["auth", "exposure"];
        areas.sort_unstable();
        assert_eq!(summary["risk_areas_covered"], json!(areas));
    }

    #[test]
    fn document_round_trip_is_lossless() {
        let mut ledger = Ledger::fresh("eng-roundtrip");
        ledger
            .record(
                &key(),
                "ruled_out",
                &["e1".to_string()],
                Some("notes"),
                Some("task-1"),
                "rt-pentester-1",
            )
            .expect("recorded");
        ledger.seed_frontier(&[(
            CellKey::new("app.example.com", "auth", "sso-enum", "VERIFY").expect("valid"),
            Some("kg:unexplored_surface".to_string()),
        )]);
        ledger
            .waive(
                &CellKey::new("x", "y", "z", "POSTEXP").expect("valid").cell_id(),
                &CellKey::new("x", "y", "z", "POSTEXP").expect("valid"),
                "not reachable",
                "rt-manager",
            )
            .expect("waived");

        let parsed = Ledger::from_value(&parse_state_block(&render_coverage_doc(&ledger)).expect("block"))
            .expect("ledger");
        assert_eq!(parsed.engagement, ledger.engagement);
        assert_eq!(parsed.entries.len(), 1);
        assert_eq!(parsed.frontier.len(), 1);
        assert_eq!(parsed.waivers.len(), 1);
        assert_eq!(parsed.entries[&key().cell_id()].notes.as_deref(), Some("notes"));

        let counters = Counters {
            engagement: "eng-roundtrip".to_string(),
            find_next: 7,
            updated_at: now(),
        };
        let parsed_counters =
            Counters::from_value(&parse_state_block(&render_counters_doc(&counters)).expect("block"))
                .expect("counters");
        assert_eq!(parsed_counters.find_next, 7);
    }

    #[test]
    fn corrupt_documents_fail_closed() {
        assert!(parse_state_block("# nope\n").is_err());
        assert!(
            Ledger::from_value(&json!({"schema_version": 2, "engagement": "e"})).is_err(),
            "unknown schema_version is rejected, not adopted"
        );
        assert!(
            Counters::from_value(&json!({"schema_version": 1, "engagement": "e", "find_next": 0}))
                .is_err()
        );
    }

    #[test]
    fn counters_issue_monotonic_find_ids() {
        let mut counters = Counters::fresh("eng-1");
        assert_eq!(counters.next_find(), 1);
        assert_eq!(counters.next_find(), 2);
        assert_eq!(format!("FIND-{:03}", 2), "FIND-002");
        let reloaded = Counters::from_value(&counters.to_value()).expect("reload");
        assert_eq!(reloaded.find_next, 3, "persisted cursor continues, never rewinds");
    }

    #[tokio::test]
    async fn ledger_state_end_to_end_without_slc() -> anyhow::Result<()> {
        let state = LedgerState::new(None);
        let recorded = state
            .record(
                "rt-pentester-1",
                RecordCoverageArgs {
                    engagement: "gitlab-stand".to_string(),
                    cell: CellArgs {
                        asset: "10.0.0.5".to_string(),
                        risk_area: "auth".to_string(),
                        vector: "http-basic".to_string(),
                        stage: "scan".to_string(),
                    },
                    outcome: "in_progress".to_string(),
                    evidence: vec![],
                    notes: None,
                    task_id: Some("task-7".to_string()),
                },
            )
            .await
            .expect("recorded");
        assert_eq!(recorded["persisted"], json!(true));
        let find = state
            .find_next(FindNextArgs {
                engagement: "gitlab-stand".to_string(),
            })
            .await
            .expect("issued");
        assert_eq!(find["finding_id"], json!("FIND-001"));
        let gaps = state
            .gaps(CoverageGapsArgs {
                engagement: "gitlab-stand".to_string(),
                limit: None,
            })
            .await
            .expect("gaps");
        assert_eq!(gaps["open_cells"], json!(1));
        // invalid engagement never touches the store
        assert_eq!(
            state
                .find_next(FindNextArgs {
                    engagement: String::new(),
                })
                .await
                .unwrap_err()
                .code,
            "INVALID_ENGAGEMENT"
        );
        Ok(())
    }
}
