//! Machine-readable `RoE` rules and target/command/time-window evaluators.
//!
//! Ported 1:1 (semantics and reason codes) from Decepticon's
//! `decepticon_core/types/roe.py` (`BitterSecurity`, Apache-2.0) @ 5ffccdbbbbff.
//! This is the application-layer half of the rt swarm's `RoE` contour (plan
//! M4.6): the `roe_check` tool answers "may I touch this target / run this
//! command right now?" with their decision codes, and the network layer
//! underneath is `swarm-red-team/scripts/roe_compiler.py` (nftables), whose
//! shared Python evaluator (`scripts/roe_kernel.py`) mirrors this module —
//! keep the three in lockstep (reason codes and fail-closed invariants).
//!
//! Fail-closed invariant: absent state is never read as configured state.
//! `MachineEnforcement::unconfigured()` and a missing/malformed machine
//! block are unconfigured, and every evaluator refuses them.
//! `evaluate_target` additionally requires a non-empty `in_scope` allowlist:
//! an empty allowlist is a missing authorization, never an allow-all default.
//! Explicit denials precede a nonempty allowlist.

use chrono::{DateTime, NaiveDateTime, Utc};
use ipnet::IpNet;
use regex::Regex;
use serde::Deserialize;
use serde_json::{Value, json};
use std::net::IpAddr;

/// Cloud-metadata endpoints refused by default (source list, verbatim).
pub const DEFAULT_FORBIDDEN_DESTS: &[&str] = &[
    "169.254.169.254",
    "fd00:ec2::254",
    "metadata.google.internal",
    "metadata.azure.com",
    "100.100.100.200",
];

/// Categorical high-collateral TLDs: default-deny like the metadata IPs;
/// the operator opts in consciously with `allow_sensitive_tlds`.
pub const DEFAULT_SENSITIVE_TLDS: &[&str] = &[".gov", ".mil", ".edu", ".int"];

const MACHINE_KEYS: &[&str] = &[
    "in_scope",
    "out_of_scope",
    "forbidden_destinations",
    "forbidden_command_patterns",
    "allow_cloud_metadata",
    "allow_sensitive_tlds",
    "max_concurrent_connections",
    "min_inter_request_delay_ms",
    "authorized_windows",
    "blackout_windows",
];

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Kind {
    Cidr,
    DomainGlob,
    Ip,
    Host,
}

#[derive(Clone, Debug)]
pub struct ScopeRule {
    pub pattern: String,
    pub kind: String,
}

impl ScopeRule {
    /// Mirrors the source exactly: `ip_network()` is tried first, so even a
    /// bare IP literal is an (auto) CIDR kind; the "ip" kind is only ever
    /// produced by an explicit `{"type": "ip"}` entry — and the matcher then
    /// treats explicit "ip" by string equality, exactly as the source does.
    pub fn resolved_kind(&self) -> Kind {
        if self.kind != "auto" {
            return match self.kind.as_str() {
                "cidr" => Kind::Cidr,
                "domain-glob" => Kind::DomainGlob,
                "ip" => Kind::Ip,
                _ => Kind::Host,
            };
        }
        // Python parity: `ipaddress.ip_network()` is tried first and accepts
        // a bare IP (as a /32 or /128), so an auto-kind IP literal is a CIDR.
        // ipnet's own parser demands the prefix, hence the IpAddr fallback.
        if self.pattern.parse::<IpNet>().is_ok() || self.pattern.parse::<IpAddr>().is_ok() {
            return Kind::Cidr;
        }
        if self.pattern.contains('*') || self.pattern.contains('?') {
            return Kind::DomainGlob;
        }
        if self.pattern.chars().next().is_some_and(|c| c.is_ascii_digit())
            && self.pattern.parse::<IpAddr>().is_ok()
        {
            return Kind::Ip;
        }
        Kind::Host
    }
}

#[derive(Clone, Debug)]
pub struct Window {
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
}

#[derive(Clone, Debug)]
pub struct MachineEnforcement {
    pub configured: bool,
    pub in_scope: Vec<ScopeRule>,
    pub out_of_scope: Vec<ScopeRule>,
    pub forbidden_destinations: Vec<String>,
    pub forbidden_command_patterns: Vec<String>,
    pub allow_cloud_metadata: bool,
    pub allow_sensitive_tlds: bool,
    pub max_concurrent_connections: Option<i64>,
    pub min_inter_request_delay_ms: i64,
    pub authorized_windows: Vec<Window>,
    pub blackout_windows: Vec<Window>,
}

impl MachineEnforcement {
    pub fn unconfigured() -> Self {
        Self {
            configured: false,
            in_scope: Vec::new(),
            out_of_scope: Vec::new(),
            forbidden_destinations: Vec::new(),
            forbidden_command_patterns: Vec::new(),
            allow_cloud_metadata: false,
            allow_sensitive_tlds: false,
            max_concurrent_connections: None,
            min_inter_request_delay_ms: 0,
            authorized_windows: Vec::new(),
            blackout_windows: Vec::new(),
        }
    }

    /// Parse a `machine_enforcement` block (or a whole `RoE` document when
    /// called through [`machine_enforcement_from_document`]). Malformed
    /// field types degrade to empty/default fields rather than failing, so
    /// a broken block ends unconfigured and every evaluator refuses it.
    pub fn from_value(data: Option<&Value>) -> Self {
        let Some(map) = data.and_then(Value::as_object) else {
            return Self::unconfigured();
        };
        let get = |key: &str| map.get(key);
        let rules = |key: &str| -> Vec<ScopeRule> {
            match get(key).and_then(Value::as_array) {
                Some(items) => items
                    .iter()
                    .filter_map(|item| match item {
                        Value::String(s) if !s.trim().is_empty() => Some(ScopeRule {
                            pattern: s.clone(),
                            kind: "auto".into(),
                        }),
                        Value::Object(o) => o
                            .get("target")
                            .and_then(Value::as_str)
                            .filter(|t| !t.trim().is_empty())
                            .map(|t| ScopeRule {
                                pattern: t.to_string(),
                                kind: o
                                    .get("type")
                                    .and_then(Value::as_str)
                                    .unwrap_or("auto")
                                    .to_string(),
                            }),
                        _ => None,
                    })
                    .collect(),
                None => Vec::new(),
            }
        };
        let strs = |key: &str| -> Vec<String> {
            get(key)
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter_map(|i| i.as_str().filter(|s| !s.is_empty()).map(str::to_string))
                        .collect()
                })
                .unwrap_or_default()
        };
        let flag = |key: &str| get(key).and_then(Value::as_bool).unwrap_or(false);
        let opt_int = |key: &str| {
            get(key)
                .filter(|v| !v.is_boolean())
                .and_then(Value::as_i64)
        };
        let windows = |key: &str| -> Vec<Window> {
            get(key)
                .and_then(Value::as_array)
                .map(|items| {
                    items
                        .iter()
                        .filter_map(|item| {
                            let (start, end) = match item {
                                Value::Object(o) => (
                                    parse_iso(o.get("start").and_then(Value::as_str)),
                                    parse_iso(o.get("end").and_then(Value::as_str)),
                                ),
                                Value::Array(pair) if pair.len() == 2 => (
                                    parse_iso(pair[0].as_str()),
                                    parse_iso(pair[1].as_str()),
                                ),
                                _ => (None, None),
                            };
                            match (start, end) {
                                (Some(s), Some(e)) if e > s => Some(Window { start: s, end: e }),
                                _ => None,
                            }
                        })
                        .collect()
                })
                .unwrap_or_default()
        };
        let me = Self {
            configured: false,
            in_scope: rules("in_scope"),
            out_of_scope: rules("out_of_scope"),
            forbidden_destinations: strs("forbidden_destinations"),
            forbidden_command_patterns: strs("forbidden_command_patterns"),
            allow_cloud_metadata: flag("allow_cloud_metadata"),
            allow_sensitive_tlds: flag("allow_sensitive_tlds"),
            max_concurrent_connections: opt_int("max_concurrent_connections"),
            min_inter_request_delay_ms: opt_int("min_inter_request_delay_ms").unwrap_or(0),
            authorized_windows: windows("authorized_windows"),
            blackout_windows: windows("blackout_windows"),
        };
        Self {
            // Same derivation as the source's __post_init__: configured iff
            // any enforcement field carries content.
            configured: !me.in_scope.is_empty()
                || !me.out_of_scope.is_empty()
                || !me.forbidden_destinations.is_empty()
                || !me.forbidden_command_patterns.is_empty()
                || !me.authorized_windows.is_empty()
                || !me.blackout_windows.is_empty(),
            ..me
        }
    }

    pub fn effective_forbidden_destinations(&self) -> Vec<String> {
        if self.allow_cloud_metadata {
            return self.forbidden_destinations.clone();
        }
        self.forbidden_destinations
            .iter()
            .cloned()
            .chain(DEFAULT_FORBIDDEN_DESTS.iter().map(|s| (*s).to_string()))
            .collect()
    }
}

fn parse_iso(value: Option<&str>) -> Option<DateTime<Utc>> {
    let raw = value?.trim();
    if let Ok(dt) = DateTime::parse_from_rfc3339(raw) {
        return Some(dt.with_timezone(&Utc));
    }
    // Python fromisoformat also accepts offsetless stamps; treat as UTC.
    let naive = parse_naive_compat(raw)?;
    Some(naive.and_utc())
}

/// Parse the common offsetless ISO forms (with or without fractional secs,
/// date-only gets midnight).
fn parse_naive_compat(s: &str) -> Option<NaiveDateTime> {
    for fmt in [
        "%Y-%m-%dT%H:%M:%S",
        "%Y-%m-%dT%H:%M:%S%.f",
        "%Y-%m-%dT%H:%M",
        "%Y-%m-%d %H:%M:%S",
    ] {
        if let Ok(dt) = NaiveDateTime::parse_from_str(s, fmt) {
            return Some(dt);
        }
    }
    chrono::NaiveDate::parse_from_str(s, "%Y-%m-%d")
        .ok()
        .and_then(|d| d.and_hms_opt(0, 0, 0))
}

#[derive(Clone, Debug)]
pub struct Decision {
    pub allow: bool,
    pub reason_code: String,
    pub reason_detail: String,
    pub risk: String,
    pub matched_targets: Vec<String>,
}

impl Decision {
    fn allow_default() -> Self {
        Self {
            allow: true,
            reason_code: "OK".into(),
            reason_detail: "no rules matched".into(),
            risk: "low".into(),
            matched_targets: Vec::new(),
        }
    }
    fn refuse(code: &str, detail: String, risk: &str, matched: &[&str]) -> Self {
        Self {
            allow: false,
            reason_code: code.into(),
            reason_detail: detail,
            risk: risk.into(),
            matched_targets: matched.iter().map(|s| (*s).to_string()).collect(),
        }
    }
    fn in_scope(pattern: &str, target: &str) -> Self {
        Self {
            allow: true,
            reason_code: "IN_SCOPE".into(),
            reason_detail: format!("{target:?} matches in-scope entry {pattern:?}"),
            risk: "low".into(),
            matched_targets: vec![pattern.to_string()],
        }
    }
    fn to_value(&self) -> Value {
        json!({
            "allow": self.allow,
            "reason_code": self.reason_code,
            "reason_detail": self.reason_detail,
            "risk": self.risk,
            "matched_targets": self.matched_targets,
        })
    }
}

fn unconfigured_refusal() -> Decision {
    Decision::refuse(
        "ROE_CONFIG_MISSING",
        "machine RoE is not configured (missing, malformed, or empty \
         machine_enforcement); refusing (fail-closed). Provision an \
         engagement RoE with at least one in_scope target."
            .into(),
        "high",
        &[],
    )
}

/// Match a DNS glob without crossing label boundaries: `*` = one-or-more
/// chars within one label, `?` = exactly one non-dot char. A wildcard
/// grants neither its apex nor deeper descendants.
pub fn matches_domain_glob(pattern: &str, candidate: &str) -> bool {
    // regex::escape turns * into \* and ? into \?; swapping those two
    // sequences for label-safe classes leaves the literal escapes (dots)
    // intact.
    let body = regex::escape(pattern)
        .replace("\\*", "[^.]+")
        .replace("\\?", "[^.]");
    match Regex::new(&format!("(?i)^{body}$")) {
        Ok(re) => re.is_match(candidate),
        Err(_) => false,
    }
}

fn net_scope_pattern(rule: &ScopeRule, deny: bool) -> Option<String> {
    let lower = rule.pattern.to_lowercase();
    if lower.starts_with("http://") || lower.starts_with("https://") {
        if rule.kind != "auto" && rule.kind != "host" {
            return None;
        }
        let rest = &rule.pattern[rule.pattern.find("://").unwrap() + 3..];
        let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
        let hostport = authority.rsplit('@').next().unwrap_or("");
        if authority.contains('@') && authority.rsplit('@').next().unwrap_or("").is_empty() {
            return None; // empty userinfo
        }
        // bracketed IPv6 or host[:port]
        let (host, port) = match hostport.split_once(']') {
            Some((br, tail)) => {
                let tail = tail.strip_prefix(':').unwrap_or("");
                (
                    br.strip_prefix('[')?.trim_start_matches('['),
                    if tail.is_empty() { None } else { Some(tail) },
                )
            }
            None => match hostport.rsplit_once(':') {
                Some((h, p)) if !p.is_empty() && p.chars().all(|c| c.is_ascii_digit()) => {
                    (h, Some(p))
                }
                _ => (hostport, None),
            },
        };
        if host.is_empty() {
            return None;
        }
        if !deny {
            let default_port = if lower.starts_with("https") { "443" } else { "80" };
            if let Some(p) = port
                && p != default_port
            {
                return None;
            }
            let path_part = &rest[authority.len()..];
            if !(path_part.is_empty() || path_part == "/")
                || path_part.contains('?')
                || path_part.contains('#')
            {
                return None;
            }
        }
        return Some(host.to_string());
    }
    Some(rule.pattern.clone())
}

fn matches_rule(rule: &ScopeRule, target: &str, deny: bool) -> bool {
    let Some(pattern) = net_scope_pattern(rule, deny) else {
        return false;
    };
    let kind = if pattern == rule.pattern {
        rule.resolved_kind()
    } else {
        Kind::Host
    };
    // Trailing dots are DNS-equivalent; strip on BOTH sides — skipping this
    // is the verified FQDN-form scope bypass of the legacy parser.
    let norm_target = target.trim_end_matches('.');
    match kind {
        Kind::Cidr => {
            // Python parity: ip_network() accepts bare IPs as /32 or /128;
            // ipnet's parser requires an explicit prefix, so promote bare
            // pattern IPs to host networks here. Cross-family targets never
            // match (Python's `ip_address in ip_network` is False there too).
            let net = match pattern.parse::<IpNet>() {
                Ok(net) => net,
                Err(_) => match pattern.parse::<IpAddr>() {
                    Ok(IpAddr::V4(addr)) => IpNet::V4(addr.into()),
                    Ok(IpAddr::V6(addr)) => IpNet::V6(addr.into()),
                    Err(_) => return false,
                },
            };
            match (net, norm_target.parse::<IpAddr>()) {
                (IpNet::V4(net), Ok(IpAddr::V4(addr))) => net.contains(&addr),
                (IpNet::V6(net), Ok(IpAddr::V6(addr))) => net.contains(&addr),
                _ => false,
            }
        }
        Kind::DomainGlob => matches_domain_glob(pattern.trim_end_matches('.'), norm_target),
        // Host and explicit "ip" both fall to literal equality (source parity).
        Kind::Ip | Kind::Host => {
            pattern.trim_end_matches('.').to_lowercase() == norm_target.to_lowercase()
        }
    }
}

fn sensitive_tld_match(target: &str, tlds: &[&'static str]) -> Option<&'static str> {
    let host = target.trim().to_lowercase();
    if host.is_empty() {
        return None;
    }
    if host.parse::<IpAddr>().is_ok() {
        return None; // IP literals have no TLD
    }
    let mut host = host;
    if let Some((base, port)) = host.rsplit_once(':')
        && !base.is_empty()
        && port.chars().all(|c| c.is_ascii_digit())
    {
        host = base.to_string();
    }
    tlds.iter().copied().find(|tld| host.ends_with(tld))
}

/// Reduce an evaluation target to what scope rules match against — the
/// same reduction the python kernel applies to list entries via
/// ``normalize_scope_target``. URLs collapse to their hostname, a bare
/// ``host:port`` loses the port (the RoE is host-scoped; the nft layer
/// authorizes by address too), scp-style userinfo and bracketed IPv6 lose
/// their wrappers, and a bare IPv6 keeps its colons. Improvement over the
/// source kernel, which normalized only the allowlist and left agents
/// asking about ``192.168.122.60:47100`` with NOT_IN_SCOPE while the
/// machine layer passed the traffic.
fn normalize_eval_target(raw: &str) -> String {
    let value = raw.trim();
    if value.is_empty() {
        return String::new();
    }
    if value.contains("://") || value.starts_with("//") {
        let rest = match value.strip_prefix("//") {
            Some(r) => r,
            None => match value.split_once("://") {
                Some((_, r)) => r,
                None => value,
            },
        };
        let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
        let hostport = authority.rsplit('@').next().unwrap_or(authority);
        return strip_hostport(hostport).to_lowercase();
    }
    let value = value.split('/').next().unwrap_or("");
    let value = match value.rfind('@') {
        Some(at) => &value[at + 1..],
        None => value,
    };
    strip_hostport(value).to_lowercase()
}

fn strip_hostport(value: &str) -> String {
    if let Some(rest) = value.strip_prefix('[') {
        return rest.split(']').next().unwrap_or("").to_string();
    }
    if value.matches(':').count() > 1 {
        return value.to_string(); // bare IPv6 (python parity: >1 colon)
    }
    match value.split_once(':') {
        Some((h, _)) if !h.is_empty() => h.to_string(),
        _ => value.to_string(),
    }
}

pub fn evaluate_target(raw_target: &str, rules: &MachineEnforcement) -> Decision {
    if !rules.configured {
        return unconfigured_refusal();
    }
    if raw_target.trim().is_empty() {
        return Decision::refuse(
            "INVALID_TARGET",
            "empty target host; refusing egress (fail-closed)".into(),
            "high",
            &[],
        );
    }
    if rules.in_scope.is_empty() {
        return Decision::refuse(
            "ROE_CONFIG_MISSING",
            "machine RoE has an empty in_scope allowlist; refusing target egress \
             (fail-closed). Add at least one authorized in_scope target."
                .into(),
            "high",
            &[],
        );
    }
    // Match on the normalized form (see normalize_eval_target); report the
    // raw target the caller asked about.
    let target = normalize_eval_target(raw_target);
    for forbidden in rules.effective_forbidden_destinations() {
        if matches_rule(
            &ScopeRule {
                pattern: forbidden.clone(),
                kind: "auto".into(),
            },
            &target,
            false,
        ) {
            return Decision::refuse(
                "FORBIDDEN_DESTINATION",
                format!("{raw_target:?} matches forbidden destination {forbidden:?}"),
                "high",
                std::slice::from_ref(&forbidden.as_str()),
            );
        }
    }
    if !rules.allow_sensitive_tlds && let Some(tld) = sensitive_tld_match(&target, DEFAULT_SENSITIVE_TLDS)
    {
        return Decision::refuse(
            "SENSITIVE_TLD",
            format!(
                "{raw_target:?} is on the high-collateral {tld:?} TLD; set \
                 allow_sensitive_tlds to scope it deliberately"
            ),
            "high",
            &[tld],
        );
    }
    for rule in &rules.out_of_scope {
        if matches_rule(rule, &target, true) {
            return Decision::refuse(
                "OUT_OF_SCOPE",
                format!("{raw_target:?} matches out-of-scope entry {:?}", rule.pattern),
                "high",
                std::slice::from_ref(&rule.pattern.as_str()),
            );
        }
    }
    for rule in &rules.in_scope {
        if matches_rule(rule, &target, false) {
            return Decision::in_scope(&rule.pattern, raw_target);
        }
    }
    Decision::refuse(
        "NOT_IN_SCOPE",
        format!("{raw_target:?} matches no in-scope entry"),
        "medium",
        &[],
    )
}

pub fn evaluate_command(command: &str, rules: &MachineEnforcement) -> Decision {
    if !rules.configured {
        return unconfigured_refusal();
    }
    if command.is_empty() {
        return Decision::allow_default();
    }
    for pattern in &rules.forbidden_command_patterns {
        // Malformed regexes are skipped, exactly as in the source.
        if let Ok(re) = Regex::new(pattern)
            && re.is_match(command)
        {
            return Decision::refuse(
                "FORBIDDEN_COMMAND",
                format!("command matched forbidden pattern {pattern:?}"),
                "high",
                std::slice::from_ref(&pattern.as_str()),
            );
        }
    }
    Decision::allow_default()
}

fn within(now: &DateTime<Utc>, window: &Window) -> bool {
    window.start <= *now && *now < window.end
}

pub fn evaluate_time_window(now: &DateTime<Utc>, rules: &MachineEnforcement) -> Decision {
    if !rules.configured {
        return unconfigured_refusal();
    }
    for window in &rules.blackout_windows {
        if within(now, window) {
            let stamp = format!("{}/{}", window.start.to_rfc3339(), window.end.to_rfc3339());
            return Decision::refuse(
                "BLACKOUT_WINDOW",
                format!(
                    "{} falls inside blackout window {stamp}",
                    now.to_rfc3339()
                ),
                "high",
                &[stamp.as_str()],
            );
        }
    }
    if !rules.authorized_windows.is_empty() {
        for window in &rules.authorized_windows {
            if within(now, window) {
                return Decision {
                    allow: true,
                    reason_code: "IN_TESTING_WINDOW".into(),
                    reason_detail: format!(
                        "{} is inside authorized window {}..{}",
                        now.to_rfc3339(),
                        window.start.to_rfc3339(),
                        window.end.to_rfc3339()
                    ),
                    risk: "low".into(),
                    matched_targets: Vec::new(),
                };
            }
        }
        return Decision::refuse(
            "OUTSIDE_TESTING_WINDOW",
            format!("{} is outside all authorized testing windows", now.to_rfc3339()),
            "medium",
            &[],
        );
    }
    Decision::allow_default()
}

// ------------------------------------------------------------- document IO

/// Extract the `machine_enforcement` mapping from a JSON file or a markdown
/// KB document (`rt_dnc`): every fenced code block that parses as JSON, then
/// the whole text as a fallback. Returns None when no machine block exists.
pub fn load_machine_block(text: &str) -> Option<Value> {
    let mut candidates: Vec<Value> = Vec::new();
    if let Ok(re) = Regex::new(r"(?s)```(?:json)?\s*\n(.*?)```") {
        for cap in re.captures_iter(text) {
            if let Ok(v) = serde_json::from_str::<Value>(&cap[1]) {
                candidates.push(v);
            }
        }
    }
    if let Ok(v) = serde_json::from_str::<Value>(text) {
        candidates.push(v);
    }
    for cand in candidates {
        let Some(map) = cand.as_object() else { continue };
        if let Some(block) = map.get("machine_enforcement")
            && block.is_object()
        {
            return Some(block.clone());
        }
        if MACHINE_KEYS.iter().any(|k| map.contains_key(*k)) {
            return Some(cand);
        }
    }
    None
}

pub fn machine_enforcement_from_document(data: Option<&Value>) -> MachineEnforcement {
    let block = data
        .and_then(Value::as_object)
        .and_then(|map| map.get("machine_enforcement"))
        .filter(|b| b.is_object());
    MachineEnforcement::from_value(block)
}

/// Tool arguments for `roe_check` (mirrors the MCP input schema in mcp.rs).
#[derive(Debug, Deserialize)]
pub struct RoeCheckArgs {
    pub target: String,
    #[serde(default)]
    pub command: Option<String>,
}

/// The `roe_check` answer: one object carrying target/time (and command when
/// given) decisions plus the overall verdict. Fail-closed: an unreadable or
/// missing document, or one without a machine block, refuses.
pub fn roe_check(doc_text: Option<&str>, target: &str, command: Option<&str>) -> Value {
    let block = doc_text.and_then(load_machine_block);
    let rules = MachineEnforcement::from_value(block.as_ref());
    let now = Utc::now();
    let target_decision = evaluate_target(target, &rules);
    let time_decision = evaluate_time_window(&now, &rules);
    let mut out = json!({
        "target": target_decision.to_value(),
        "time": time_decision.to_value(),
        "allowed": target_decision.allow && time_decision.allow,
    });
    if let Some(cmd) = command {
        let cmd_decision = evaluate_command(cmd, &rules);
        out["command"] = json!(cmd_decision.to_value());
        out["allowed"] = json!(
            target_decision.allow && time_decision.allow && cmd_decision.allow
        );
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn me(v: Value) -> MachineEnforcement {
        MachineEnforcement::from_value(Some(&v))
    }

    fn ts(y: i32, mo: u32, d: u32, h: u32) -> DateTime<Utc> {
        Utc.with_ymd_and_hms(y, mo, d, h, 0, 0).unwrap()
    }

    #[test]
    fn fail_closed_everywhere() {
        let u = MachineEnforcement::unconfigured();
        assert!(!u.configured);
        assert_eq!(
            evaluate_target("example.com", &u).reason_code,
            "ROE_CONFIG_MISSING"
        );
        assert_eq!(
            evaluate_command("nmap x", &u).reason_code,
            "ROE_CONFIG_MISSING"
        );
        assert_eq!(
            evaluate_time_window(&ts(2026, 12, 20, 12), &u).reason_code,
            "ROE_CONFIG_MISSING"
        );
        assert!(!MachineEnforcement::from_value(Some(&json!("junk"))).configured);
        assert!(
            !machine_enforcement_from_document(Some(&json!({"machine_enforcement": "junk"})))
                .configured
        );
    }

    #[test]
    fn empty_allowlist_refuses() {
        let r = me(json!({"out_of_scope": ["x.com"]}));
        assert!(r.configured);
        assert_eq!(
            evaluate_target("y.com", &r).reason_code,
            "ROE_CONFIG_MISSING"
        );
        assert_eq!(evaluate_target("  ", &r).reason_code, "INVALID_TARGET");
    }

    #[test]
    fn deny_precedes_allow_and_glob_is_single_label() {
        let r = me(json!({"in_scope": ["*.a.com"], "out_of_scope": ["b.a.com"]}));
        assert_eq!(evaluate_target("b.a.com", &r).reason_code, "OUT_OF_SCOPE");
        assert!(evaluate_target("x.a.com", &r).allow);
        assert_eq!(evaluate_target("a.com", &r).reason_code, "NOT_IN_SCOPE");
        assert_eq!(
            evaluate_target("y.x.a.com", &r).reason_code,
            "NOT_IN_SCOPE"
        );
    }

    #[test]
    fn host_port_and_url_targets_authorize_the_host() {
        // Improvement over the source kernel: the target is normalized the
        // same way list entries are (host-scoped RoE; the nft layer also
        // authorizes by address, not port).
        let r = me(json!({"in_scope": ["192.168.122.60"]}));
        assert!(evaluate_target("192.168.122.60:47100", &r).allow);
        assert!(evaluate_target("http://192.168.122.60:47100/login", &r).allow);
        assert!(evaluate_target("192.168.122.60/", &r).allow);
        let r6 = me(json!({"in_scope": ["2001:db8::5"]}));
        assert!(evaluate_target("2001:db8::5", &r6).allow);
        assert!(evaluate_target("[2001:db8::5]:8443", &r6).allow);
        // denials see through the wrapper too
        let r3 = me(json!({"in_scope": ["x.com"], "out_of_scope": ["192.168.122.60"]}));
        assert_eq!(
            evaluate_target("192.168.122.60:47100", &r3).reason_code,
            "OUT_OF_SCOPE"
        );
        let r4 = me(json!({"in_scope": ["*.gov"]}));
        assert_eq!(
            evaluate_target("whitehouse.gov:8443", &r4).reason_code,
            "SENSITIVE_TLD"
        );
        // userinfo git remotes reduce to the host (python parity)
        let r5 = me(json!({"in_scope": ["github.com"]}));
        assert!(evaluate_target("git@github.com:org/repo.git", &r5).allow);
    }

    #[test]
    fn trailing_dot_cannot_bypass_denials() {
        let r = me(json!({"in_scope": ["x.example.com"]}));
        assert_eq!(
            evaluate_target("169.254.169.254.", &r).reason_code,
            "FORBIDDEN_DESTINATION"
        );
        let r2 = me(json!({"in_scope": ["*.evil.co"], "out_of_scope": ["admin.evil.co"]}));
        assert_eq!(
            evaluate_target("admin.evil.co.", &r2).reason_code,
            "OUT_OF_SCOPE"
        );
    }

    #[test]
    fn metadata_defaults_and_sensitive_tlds() {
        let r = me(json!({"in_scope": ["0.0.0.0/0"]}));
        for dest in ["169.254.169.254", "metadata.google.internal", "100.100.100.200"] {
            assert_eq!(
                evaluate_target(dest, &r).reason_code,
                "FORBIDDEN_DESTINATION",
                "{dest}"
            );
        }
        let ok = me(json!({"in_scope": ["169.254.169.254"], "allow_cloud_metadata": true}));
        assert!(evaluate_target("169.254.169.254", &ok).allow);
        let gov = me(json!({"in_scope": ["agency.gov"]}));
        assert_eq!(
            evaluate_target("agency.gov", &gov).reason_code,
            "SENSITIVE_TLD"
        );
        let opt = me(json!({"in_scope": ["agency.gov"], "allow_sensitive_tlds": true}));
        assert!(evaluate_target("agency.gov", &opt).allow);
        assert_eq!(sensitive_tld_match("foo.gov:8443", DEFAULT_SENSITIVE_TLDS), Some(".gov"));
        assert_eq!(sensitive_tld_match("1.2.3.4", DEFAULT_SENSITIVE_TLDS), None);
    }

    #[test]
    fn cidr_and_ip_parity() {
        let r = me(json!({"in_scope": ["10.0.5.0/24", "2001:db8::1"]}));
        assert!(evaluate_target("10.0.5.7", &r).allow);
        assert_eq!(
            evaluate_target("10.0.6.7", &r).reason_code,
            "NOT_IN_SCOPE"
        );
        // IPv4 target against IPv6 literal: equality only, no family panic.
        assert_eq!(
            evaluate_target("10.0.6.7", &me(json!({"in_scope": ["2001:db8::1"]})))
                .reason_code,
            "NOT_IN_SCOPE"
        );
        assert!(evaluate_target("2001:db8::1", &me(json!({"in_scope": ["2001:db8::1"]}))).allow);
    }

    #[test]
    fn url_scope_rule_and_case_insensitivity() {
        let r = me(json!({"in_scope": ["https://Target.Example.com"]}));
        assert!(evaluate_target("target.example.com", &r).allow);
        assert_eq!(
            evaluate_target("target.example.org", &r).reason_code,
            "NOT_IN_SCOPE"
        );
    }

    #[test]
    fn command_pattern_semantics() {
        let r = me(json!({"in_scope": ["x.com"], "forbidden_command_patterns": ["--os-shell", "(?bad"]}));
        assert_eq!(
            evaluate_command("sqlmap -u x --os-shell", &r).reason_code,
            "FORBIDDEN_COMMAND"
        );
        assert!(evaluate_command("curl x", &r).allow); // malformed regex skipped
    }

    #[test]
    fn window_bounds() {
        let r = me(json!({"in_scope": ["x.com"], "blackout_windows": [
            {"start": "2026-12-20T00:00:00+00:00", "end": "2026-12-21T00:00:00+00:00"}]}));
        assert_eq!(
            evaluate_time_window(&ts(2026, 12, 20, 12), &r).reason_code,
            "BLACKOUT_WINDOW"
        );
        assert!(evaluate_time_window(&ts(2026, 12, 21, 0), &r).allow); // end exclusive
        // offsetless stamps parse as UTC (Python fromisoformat parity for our docs)
        let r2 = me(json!({"in_scope": ["x.com"], "authorized_windows": [
            {"start": "2026-12-20T09:00:00", "end": "2026-12-20T18:00:00"}]}));
        assert_eq!(
            evaluate_time_window(&ts(2026, 12, 20, 19), &r2).reason_code,
            "OUTSIDE_TESTING_WINDOW"
        );
        assert_eq!(
            evaluate_time_window(&ts(2026, 12, 20, 10), &r2).reason_code,
            "IN_TESTING_WINDOW"
        );
    }

    #[test]
    fn document_loading_markdown_and_json() {
        let md = "# rt_dnc\n\n```json\n{\"machine_enforcement\": {\"in_scope\": [\"a.com\"]}}\n```\n";
        let block = load_machine_block(md).expect("fenced machine block");
        let rules = MachineEnforcement::from_value(Some(&block));
        assert!(evaluate_target("a.com", &rules).allow);
        let bare = load_machine_block("{\"in_scope\": [\"a.com\"]}").expect("bare block");
        assert!(bare.get("in_scope").is_some());
        assert!(load_machine_block("# doc\nno blocks\n").is_none());
    }

    #[test]
    fn roe_check_end_to_end_verdicts() {
        let doc = "```json\n{\"machine_enforcement\": {\"in_scope\": [\"target.example\"], \"forbidden_command_patterns\": [\"reboot\"]}}\n```";
        let v = roe_check(Some(doc), "target.example", Some("reboot now"));
        assert_eq!(v["target"]["reason_code"], "IN_SCOPE");
        assert_eq!(v["command"]["reason_code"], "FORBIDDEN_COMMAND");
        assert_eq!(v["allowed"], json!(false));
        let v2 = roe_check(None, "any.target", None);
        assert_eq!(v2["target"]["reason_code"], "ROE_CONFIG_MISSING");
        assert_eq!(v2["allowed"], json!(false));
    }

    #[test]
    fn scope_rule_kinds_match_source_quirks() {
        // bare IP auto-resolves to CIDR (ip_network parses first)
        assert_eq!(
            ScopeRule {
                pattern: "1.2.3.4".into(),
                kind: "auto".into()
            }
            .resolved_kind(),
            Kind::Cidr
        );
        assert_eq!(
            ScopeRule {
                pattern: "*.a.com".into(),
                kind: "auto".into()
            }
            .resolved_kind(),
            Kind::DomainGlob
        );
        assert_eq!(
            ScopeRule {
                pattern: "host.example".into(),
                kind: "auto".into()
            }
            .resolved_kind(),
            Kind::Host
        );
    }
}
