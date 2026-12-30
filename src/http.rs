//! Non-blocking HTTP reporter for local or explicitly selected remote AK Code sessions.
//!
//! Supports both v0.1 single-task payloads ([`ProgressPayload`]) and AK Code v2 multi-build /
//! multi-lane / single-lane-upsert payloads ([`BuildPayload`], [`LanePayload`], [`SingleLanePayload`]).

mod endpoint;
pub(crate) use endpoint::HttpTarget;
use std::collections::hash_map::{DefaultHasher, RandomState};
use std::hash::{BuildHasher, Hash, Hasher};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::osc::{BuildState, ProgressState};
#[cfg(feature = "resources")]
use crate::resources::ResourceMetrics;

const MIN_V1_POST_INTERVAL: Duration = Duration::from_millis(120);
const MIN_V2_POST_INTERVAL: Duration = Duration::from_millis(250);

/// Environment variables auto-detected when running inside AK Code / T3 Code.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct EnvConfig {
    pub disabled: bool,
    pub enabled_explicit: bool,
    pub protocol_version: Option<u32>,
    pub progress_url: Option<String>,
    pub progress_token: Option<String>,
    pub thread_id: Option<String>,
    pub terminal_id: Option<String>,
    pub build_id: Option<String>,
    pub group_id: Option<String>,
}

impl std::fmt::Debug for EnvConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("EnvConfig")
            .field("disabled", &self.disabled)
            .field("enabled_explicit", &self.enabled_explicit)
            .field("protocol_version", &self.protocol_version)
            .field("has_url", &self.progress_url.is_some())
            .field("has_token", &self.progress_token.is_some())
            .finish_non_exhaustive()
    }
}

fn get_env(key: &str) -> Option<String> {
    std::env::var_os(key).map(|v| v.into_string().unwrap_or_default())
}

// Treat even a partial remote configuration as a separate session. Never
// backfill missing remote credentials or IDs from this machine's environment.
fn remote_requested(get: &impl Fn(&str) -> Option<String>) -> bool {
    [
        "AKCODE_PROGRESS_REMOTE_URL",
        "AKCODE_PROGRESS_REMOTE_TOKEN",
        "AKCODE_PROGRESS_REMOTE_THREAD_ID",
        "AKCODE_PROGRESS_REMOTE_TERMINAL_ID",
    ]
    .iter()
    .any(|key| get(key).is_some())
}

impl EnvConfig {
    /// Reads AK Code / T3 Code progress environment variables from the current process.
    pub fn from_env() -> Self {
        Self::read(get_env)
    }

    /// Returns a reusable ID for one logical job. AK Code replaces a finished
    /// or failed row when a fresh running snapshot arrives with the same ID.
    ///
    /// Use the same workspace and job key across retries. Give concurrent
    /// jobs distinct keys. A thread can span multiple terminals, so a terminal
    /// only scopes the ID when the destination has no thread. An explicit
    /// `AKCODE_PROGRESS_BUILD_ID` always wins.
    pub fn build_id_for(&self, workspace: &str, job: &str) -> String {
        if let Some(id) = &self.build_id {
            return id.clone();
        }
        let destination = match self.thread_id.as_deref() {
            Some(thread) => ("thread", Some(thread)),
            None => ("terminal", self.terminal_id.as_deref()),
        };
        // Keep paths out of the payload. Do not include mutable credentials,
        // endpoint aliases, process IDs or per-attempt timestamps.
        let mut hash = DefaultHasher::new();
        (destination, &self.group_id, workspace, job).hash(&mut hash);
        format!("ak-job-{:016x}", hash.finish())
    }

    fn read(get: impl Fn(&str) -> Option<String>) -> Self {
        let non_empty = |key: &str| {
            get(key)
                .map(|s| s.trim().to_owned())
                .filter(|s| !s.is_empty())
        };
        let ak_prog = non_empty("AKCODE_PROGRESS");
        let disabled = ak_prog
            .as_deref()
            .map(|v| v == "0" || v.eq_ignore_ascii_case("false"))
            .unwrap_or(false);
        let enabled_explicit = ak_prog
            .as_deref()
            .map(|v| v == "1" || v.eq_ignore_ascii_case("true"))
            .unwrap_or(false);
        let (protocol_version, progress_url, progress_token, thread_id, terminal_id) =
            if remote_requested(&get) {
                (
                    Some(2),
                    non_empty("AKCODE_PROGRESS_REMOTE_URL"),
                    non_empty("AKCODE_PROGRESS_REMOTE_TOKEN"),
                    non_empty("AKCODE_PROGRESS_REMOTE_THREAD_ID"),
                    non_empty("AKCODE_PROGRESS_REMOTE_TERMINAL_ID"),
                )
            } else {
                (
                    non_empty("AKCODE_PROGRESS_VERSION").and_then(|v| v.parse().ok()),
                    non_empty("AKCODE_PROGRESS_URL").or_else(|| non_empty("T3CODE_PROGRESS_URL")),
                    non_empty("AKCODE_PROGRESS_TOKEN")
                        .or_else(|| non_empty("T3CODE_PROGRESS_TOKEN")),
                    non_empty("T3CODE_THREAD_ID").or_else(|| non_empty("AKCODE_THREAD_ID")),
                    non_empty("T3CODE_TERMINAL_ID").or_else(|| non_empty("AKCODE_TERMINAL_ID")),
                )
            };
        let build_id = non_empty("AKCODE_PROGRESS_BUILD_ID");
        let group_id = non_empty("AKCODE_PROGRESS_GROUP_ID");
        Self {
            disabled,
            enabled_explicit,
            protocol_version,
            progress_url,
            progress_token,
            thread_id,
            terminal_id,
            build_id,
            group_id,
        }
    }

    /// True if AK Code environment variables indicate an active AK Code host.
    pub fn in_akcode(&self) -> bool {
        self.progress_url.is_some()
            || self.thread_id.is_some()
            || self.terminal_id.is_some()
            || self.enabled_explicit
            || self.protocol_version.is_some()
    }

    /// Checks endpoint eligibility without sending an HTTP request. This does not
    /// establish reachability or authenticate with the backend.
    pub fn has_http_target(&self) -> bool {
        HttpTarget::from_config(self).is_some()
    }
}

/// Structured v0.1 payload sent to AK Code's loopback progress endpoint.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProgressPayload {
    pub id: String,
    pub state: ProgressState,
    pub percent: Option<u8>,
    pub label: Option<String>,
    pub detail: Option<String>,
    pub eta_seconds: Option<u64>,
    pub elapsed_ms: u64,
}

impl ProgressPayload {
    /// Encodes this payload as compact JSON without external serializer crates.
    pub fn to_json(&self) -> String {
        self.encode(None)
    }

    // Keep the v1 API intact while speaking the receiver's declared protocol.
    fn encode(&self, session: Option<&TaskSession>) -> String {
        let mut out = String::with_capacity(192);
        out.push_str("{\"id\":");
        push_json_string(&mut out, &self.id);
        out.push_str(",\"state\":");
        if let Some(session) = session {
            push_json_string(&mut out, self.state.to_build_state().wire_name());
            if let Some(id) = &session.thread_id {
                out.push_str(",\"threadId\":");
                push_json_string(&mut out, id);
            }
            if let Some(id) = &session.terminal_id {
                out.push_str(",\"terminalId\":");
                push_json_string(&mut out, id);
            }
            if self.label.is_none() {
                out.push_str(",\"label\":");
                push_json_string(&mut out, &self.id);
            }
        } else {
            push_json_string(&mut out, self.state.wire_name());
        }
        if let Some(pct) = self.percent {
            out.push_str(&format!(",\"percent\":{}", pct.min(100)));
        }
        if let Some(label) = &self.label {
            out.push_str(",\"label\":");
            push_json_string(&mut out, label);
        }
        if let Some(detail) = &self.detail {
            out.push_str(",\"detail\":");
            push_json_string(&mut out, detail);
        }
        if let Some(eta) = self.eta_seconds {
            out.push_str(&format!(",\"etaSeconds\":{eta}"));
        }
        out.push_str(&format!(",\"elapsedMs\":{}}}", self.elapsed_ms));
        out
    }
}

/// Semantic kind of a progress build or lane, used by AK Code UI to display
/// direction-specific indicators and transfer options.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransferKind {
    /// Standard compilation, packaging, or generic build task.
    Build,
    /// File or artifact upload (local -> remote).
    Upload,
    /// File or artifact download (remote -> local).
    Download,
}

impl TransferKind {
    /// Wire value expected by AK Code v2 `POST /api/progress`.
    pub const fn wire_name(self) -> &'static str {
        match self {
            Self::Build => "build",
            Self::Upload => "upload",
            Self::Download => "download",
        }
    }
}

/// Default presentation hint for AK Code progress strips and cards.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UiPresentation {
    /// Start collapsed in the compact single-line progress strip.
    Compact,
    /// Start expanded so transfer details and per-file lanes are immediately visible.
    Expanded,
}

impl UiPresentation {
    /// Wire value expected by AK Code v2 `POST /api/progress`.
    pub const fn wire_name(self) -> &'static str {
        match self {
            Self::Compact => "compact",
            Self::Expanded => "expanded",
        }
    }
}

/// Structured AK Code UI display options for builds, uploads, and downloads.
///
/// Unset (`None`) fields defer to the parent build's options or AK Code's defaults.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct UiOptions {
    /// Initial collapsed (`Compact`) or expanded (`Expanded`) presentation.
    pub presentation: Option<UiPresentation>,
    /// Whether to display transfer/build speed (e.g. `14.2 MB/s`).
    pub show_speed: Option<bool>,
    /// Whether to display estimated time remaining (ETA).
    pub show_eta: Option<bool>,
    /// Whether to display byte or item progress counts (e.g. `852.1 MB / 3.20 GB`).
    pub show_bytes: Option<bool>,
    /// Whether to display CPU/RAM/Disk/process resource telemetry.
    pub show_resources: Option<bool>,
}

impl UiOptions {
    /// Creates an empty set of UI overrides (all fields unset).
    pub const fn new() -> Self {
        Self {
            presentation: None,
            show_speed: None,
            show_eta: None,
            show_bytes: None,
            show_resources: None,
        }
    }

    /// Preset for file uploads and downloads: shows speed, ETA, and byte progress while hiding
    /// host CPU/RAM telemetry by default.
    pub const fn transfer() -> Self {
        Self {
            presentation: None,
            show_speed: Some(true),
            show_eta: Some(true),
            show_bytes: Some(true),
            show_resources: Some(false),
        }
    }

    /// Compact transfer preset (`UiOptions::transfer()` + [`UiPresentation::Compact`]).
    pub const fn compact_transfer() -> Self {
        Self::transfer().presentation(UiPresentation::Compact)
    }

    /// Detailed transfer preset (`UiOptions::transfer()` + [`UiPresentation::Expanded`]).
    pub const fn detailed_transfer() -> Self {
        Self::transfer().presentation(UiPresentation::Expanded)
    }

    /// Sets the initial AK Code presentation mode.
    pub const fn presentation(mut self, presentation: UiPresentation) -> Self {
        self.presentation = Some(presentation);
        self
    }

    /// Shorthand for `.presentation(UiPresentation::Expanded)`.
    pub const fn expanded(self) -> Self {
        self.presentation(UiPresentation::Expanded)
    }

    /// Shorthand for `.presentation(UiPresentation::Compact)`.
    pub const fn compact(self) -> Self {
        self.presentation(UiPresentation::Compact)
    }

    /// Controls whether throughput/speed is shown.
    pub const fn show_speed(mut self, show: bool) -> Self {
        self.show_speed = Some(show);
        self
    }

    /// Controls whether estimated time remaining (ETA) is shown.
    pub const fn show_eta(mut self, show: bool) -> Self {
        self.show_eta = Some(show);
        self
    }

    /// Controls whether transferred/total byte or item counts are shown.
    pub const fn show_bytes(mut self, show: bool) -> Self {
        self.show_bytes = Some(show);
        self
    }

    /// Controls whether host CPU/RAM/Disk/process telemetry is shown.
    pub const fn show_resources(mut self, show: bool) -> Self {
        self.show_resources = Some(show);
        self
    }

    /// Returns `true` when no UI option fields are set.
    pub const fn is_empty(&self) -> bool {
        self.presentation.is_none()
            && self.show_speed.is_none()
            && self.show_eta.is_none()
            && self.show_bytes.is_none()
            && self.show_resources.is_none()
    }
}

/// One lane inside an AK Code v2 [`BuildPayload`].
#[derive(Debug, Clone, PartialEq)]
pub struct LanePayload {
    pub id: String,
    pub label: String,
    pub detail: Option<String>,
    pub percent: Option<f64>,
    pub state: BuildState,
    pub current: Option<u64>,
    pub total: Option<u64>,
    pub unit: Option<String>,
    pub rate: Option<f64>,
    pub rate_unit: Option<String>,
    pub eta_seconds: Option<u64>,
    pub pid: Option<u32>,
    pub kind: Option<TransferKind>,
    pub transfer_target: Option<String>,
    pub ui: Option<UiOptions>,
    #[cfg(feature = "resources")]
    pub resources: Option<ResourceMetrics>,
}

impl LanePayload {
    pub(crate) fn write_json(&self, out: &mut String) {
        out.push_str("{\"id\":");
        push_json_string(out, &self.id);
        out.push_str(",\"label\":");
        push_json_string(out, &self.label);
        if let Some(detail) = &self.detail {
            out.push_str(",\"detail\":");
            push_json_string(out, detail);
        }
        if let Some(pct) = self.percent.filter(|p| p.is_finite()) {
            out.push_str(",\"percent\":");
            push_json_f64(out, pct.clamp(0.0, 100.0));
        }
        out.push_str(",\"state\":");
        push_json_string(out, self.state.wire_name());
        if let Some(cur) = self.current {
            out.push_str(&format!(",\"current\":{cur}"));
        }
        if let Some(tot) = self.total {
            out.push_str(&format!(",\"total\":{tot}"));
        }
        if let Some(unit) = &self.unit {
            out.push_str(",\"unit\":");
            push_json_string(out, unit);
        }
        if let Some(rate) = self.rate.filter(|r| r.is_finite() && *r >= 0.0) {
            out.push_str(",\"rate\":");
            push_json_f64(out, rate);
        }
        if let Some(rate_unit) = &self.rate_unit {
            out.push_str(",\"rateUnit\":");
            push_json_string(out, rate_unit);
        }
        if let Some(eta) = self.eta_seconds {
            out.push_str(&format!(",\"etaSeconds\":{eta}"));
        }
        if let Some(pid) = self.pid {
            out.push_str(&format!(",\"pid\":{pid}"));
        }
        write_transfer_meta_json(
            out,
            self.kind,
            self.transfer_target.as_deref(),
            self.ui.as_ref(),
        );
        #[cfg(feature = "resources")]
        if let Some(res) = &self.resources {
            out.push_str(",\"resources\":");
            write_resources_json(out, res);
        }
        out.push('}');
    }
}

/// Full AK Code v2 multi-build / multi-lane payload matching `ProgressReportHttpInput`.
#[derive(Debug, Clone, PartialEq)]
pub struct BuildPayload {
    pub id: String,
    pub group_id: Option<String>,
    pub label: String,
    pub detail: Option<String>,
    pub percent: Option<f64>,
    pub state: BuildState,
    pub current: Option<u64>,
    pub total: Option<u64>,
    pub unit: Option<String>,
    pub rate: Option<f64>,
    pub rate_unit: Option<String>,
    pub eta_seconds: Option<u64>,
    pub pid: Option<u32>,
    pub kind: Option<TransferKind>,
    pub transfer_target: Option<String>,
    pub ui: Option<UiOptions>,
    pub thread_id: Option<String>,
    pub terminal_id: Option<String>,
    #[cfg(feature = "resources")]
    pub resources: Option<ResourceMetrics>,
    pub lanes: Vec<LanePayload>,
}

impl BuildPayload {
    /// Serializes this payload as compact JSON matching AK Code v2 `POST /api/progress`.
    pub fn to_json(&self) -> String {
        self.encode(None)
    }

    fn encode(&self, attempt_id: Option<&str>) -> String {
        let mut out = String::with_capacity(512);
        out.push_str("{\"id\":");
        push_json_string(&mut out, &self.id);
        if let Some(id) = attempt_id {
            out.push_str(",\"attemptId\":");
            push_json_string(&mut out, id);
        }
        if let Some(group_id) = &self.group_id {
            out.push_str(",\"groupId\":");
            push_json_string(&mut out, group_id);
        }
        out.push_str(",\"label\":");
        push_json_string(&mut out, &self.label);
        if let Some(detail) = &self.detail {
            out.push_str(",\"detail\":");
            push_json_string(&mut out, detail);
        }
        if let Some(pct) = self.percent.filter(|p| p.is_finite()) {
            out.push_str(",\"percent\":");
            push_json_f64(&mut out, pct.clamp(0.0, 100.0));
        }
        out.push_str(",\"state\":");
        push_json_string(&mut out, self.state.wire_name());
        if let Some(cur) = self.current {
            out.push_str(&format!(",\"current\":{cur}"));
        }
        if let Some(tot) = self.total {
            out.push_str(&format!(",\"total\":{tot}"));
        }
        if let Some(unit) = &self.unit {
            out.push_str(",\"unit\":");
            push_json_string(&mut out, unit);
        }
        if let Some(rate) = self.rate.filter(|r| r.is_finite() && *r >= 0.0) {
            out.push_str(",\"rate\":");
            push_json_f64(&mut out, rate);
        }
        if let Some(rate_unit) = &self.rate_unit {
            out.push_str(",\"rateUnit\":");
            push_json_string(&mut out, rate_unit);
        }
        if let Some(eta) = self.eta_seconds {
            out.push_str(&format!(",\"etaSeconds\":{eta}"));
        }
        if let Some(pid) = self.pid {
            out.push_str(&format!(",\"pid\":{pid}"));
        }
        write_transfer_meta_json(
            &mut out,
            self.kind,
            self.transfer_target.as_deref(),
            self.ui.as_ref(),
        );
        if let Some(thread_id) = &self.thread_id {
            out.push_str(",\"threadId\":");
            push_json_string(&mut out, thread_id);
        }
        if let Some(terminal_id) = &self.terminal_id {
            out.push_str(",\"terminalId\":");
            push_json_string(&mut out, terminal_id);
        }
        #[cfg(feature = "resources")]
        if let Some(res) = &self.resources {
            out.push_str(",\"resources\":");
            write_resources_json(&mut out, res);
        }
        // Full snapshots replace the previous lane set, even when empty.
        // Independent workers use SingleLanePayload and omit this field.
        out.push_str(",\"lanes\":[");
        for (i, lane) in self.lanes.iter().enumerate() {
            if i > 0 {
                out.push(',');
            }
            lane.write_json(&mut out);
        }
        out.push(']');
        out.push('}');
        out
    }
}

/// Independent single-lane upsert payload for subprocess workers posting into a shared build `id`.
///
/// Includes top-level `laneId` and `laneLabel` so AK Code merges this lane without clobbering
/// sibling lanes reported by other processes.
#[derive(Debug, Clone, PartialEq)]
pub struct SingleLanePayload {
    pub id: String,
    pub group_id: Option<String>,
    pub label: String,
    pub lane_id: String,
    pub lane_label: String,
    pub detail: Option<String>,
    pub percent: Option<f64>,
    pub state: BuildState,
    pub current: Option<u64>,
    pub total: Option<u64>,
    pub unit: Option<String>,
    pub rate: Option<f64>,
    pub rate_unit: Option<String>,
    pub eta_seconds: Option<u64>,
    pub pid: Option<u32>,
    pub kind: Option<TransferKind>,
    pub transfer_target: Option<String>,
    pub ui: Option<UiOptions>,
    pub thread_id: Option<String>,
    pub terminal_id: Option<String>,
    #[cfg(feature = "resources")]
    pub resources: Option<ResourceMetrics>,
}

impl SingleLanePayload {
    /// Serializes this single-lane upsert as compact JSON for AK Code v2 `POST /api/progress`.
    pub fn to_json(&self) -> String {
        let mut out = String::with_capacity(384);
        out.push_str("{\"id\":");
        push_json_string(&mut out, &self.id);
        if let Some(group_id) = &self.group_id {
            out.push_str(",\"groupId\":");
            push_json_string(&mut out, group_id);
        }
        out.push_str(",\"label\":");
        push_json_string(&mut out, &self.label);
        out.push_str(",\"laneId\":");
        push_json_string(&mut out, &self.lane_id);
        out.push_str(",\"laneLabel\":");
        push_json_string(&mut out, &self.lane_label);
        if let Some(detail) = &self.detail {
            out.push_str(",\"detail\":");
            push_json_string(&mut out, detail);
        }
        if let Some(pct) = self.percent.filter(|p| p.is_finite()) {
            out.push_str(",\"percent\":");
            push_json_f64(&mut out, pct.clamp(0.0, 100.0));
        }
        out.push_str(",\"state\":");
        push_json_string(&mut out, self.state.wire_name());
        if let Some(cur) = self.current {
            out.push_str(&format!(",\"current\":{cur}"));
        }
        if let Some(tot) = self.total {
            out.push_str(&format!(",\"total\":{tot}"));
        }
        if let Some(unit) = &self.unit {
            out.push_str(",\"unit\":");
            push_json_string(&mut out, unit);
        }
        if let Some(rate) = self.rate.filter(|r| r.is_finite() && *r >= 0.0) {
            out.push_str(",\"rate\":");
            push_json_f64(&mut out, rate);
        }
        if let Some(rate_unit) = &self.rate_unit {
            out.push_str(",\"rateUnit\":");
            push_json_string(&mut out, rate_unit);
        }
        if let Some(eta) = self.eta_seconds {
            out.push_str(&format!(",\"etaSeconds\":{eta}"));
        }
        if let Some(pid) = self.pid {
            out.push_str(&format!(",\"pid\":{pid}"));
        }
        write_transfer_meta_json(
            &mut out,
            self.kind,
            self.transfer_target.as_deref(),
            self.ui.as_ref(),
        );
        if let Some(thread_id) = &self.thread_id {
            out.push_str(",\"threadId\":");
            push_json_string(&mut out, thread_id);
        }
        if let Some(terminal_id) = &self.terminal_id {
            out.push_str(",\"terminalId\":");
            push_json_string(&mut out, terminal_id);
        }
        #[cfg(feature = "resources")]
        if let Some(res) = &self.resources {
            out.push_str(",\"resources\":");
            write_resources_json(&mut out, res);
        }
        out.push('}');
        out
    }
}

fn write_transfer_meta_json(
    out: &mut String,
    kind: Option<TransferKind>,
    transfer_target: Option<&str>,
    ui: Option<&UiOptions>,
) {
    if let Some(kind) = kind {
        out.push_str(",\"kind\":");
        push_json_string(out, kind.wire_name());
    }
    if let Some(target) = transfer_target.filter(|t| !t.trim().is_empty()) {
        out.push_str(",\"transferTarget\":");
        push_json_string(out, target);
    }
    if let Some(ui) = ui.filter(|u| !u.is_empty()) {
        out.push_str(",\"ui\":{");
        let mut first = true;
        let mut comma = |o: &mut String| {
            if !first {
                o.push(',');
            }
            first = false;
        };
        if let Some(presentation) = ui.presentation {
            comma(out);
            out.push_str("\"presentation\":");
            push_json_string(out, presentation.wire_name());
        }
        if let Some(v) = ui.show_speed {
            comma(out);
            out.push_str(&format!("\"showSpeed\":{v}"));
        }
        if let Some(v) = ui.show_eta {
            comma(out);
            out.push_str(&format!("\"showEta\":{v}"));
        }
        if let Some(v) = ui.show_bytes {
            comma(out);
            out.push_str(&format!("\"showBytes\":{v}"));
        }
        if let Some(v) = ui.show_resources {
            comma(out);
            out.push_str(&format!("\"showResources\":{v}"));
        }
        out.push('}');
    }
}

#[cfg(feature = "resources")]
fn write_resources_json(out: &mut String, r: &ResourceMetrics) {
    out.push('{');
    let mut first = true;
    let mut comma = |o: &mut String| {
        if !first {
            o.push(',');
        }
        first = false;
    };
    if let Some(cpu) = r.cpu_percent.filter(|v| v.is_finite()) {
        comma(out);
        out.push_str("\"cpuPercent\":");
        push_json_f64(out, cpu.clamp(0.0, 100.0));
    }
    comma(out);
    out.push_str(&format!("\"memoryBytes\":{}", r.memory_bytes));
    comma(out);
    out.push_str(&format!("\"peakMemoryBytes\":{}", r.peak_memory_bytes));
    if let Some(dr) = r.disk_read_bytes_per_sec.filter(|v| v.is_finite()) {
        comma(out);
        out.push_str("\"diskReadBytesPerSec\":");
        push_json_f64(out, dr);
    }
    if let Some(dw) = r.disk_write_bytes_per_sec.filter(|v| v.is_finite()) {
        comma(out);
        out.push_str("\"diskWriteBytesPerSec\":");
        push_json_f64(out, dw);
    }
    comma(out);
    match r.gpu_percent.filter(|v| v.is_finite()) {
        Some(v) => {
            out.push_str("\"gpuPercent\":");
            push_json_f64(out, v);
        }
        None => out.push_str("\"gpuPercent\":null"),
    }
    comma(out);
    match r.gpu_memory_bytes {
        Some(v) => out.push_str(&format!("\"gpuMemoryBytes\":{v}")),
        None => out.push_str("\"gpuMemoryBytes\":null"),
    }
    comma(out);
    out.push_str(&format!("\"processCount\":{}", r.process_count));
    comma(out);
    out.push_str(&format!("\"threadCount\":{}", r.thread_count));
    comma(out);
    out.push_str("\"sampledAt\":");
    push_json_string(out, &r.sampled_at);
    out.push('}');
}

fn push_json_f64(out: &mut String, val: f64) {
    let rounded = (val * 10.0).round() / 10.0;
    if (rounded.fract()).abs() < 1e-9 {
        out.push_str(&format!("{:.1}", rounded));
    } else {
        out.push_str(&format!("{rounded}"));
    }
}

fn push_json_string(out: &mut String, s: &str) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => out.push_str(&format!("\\u{:04x}", c as u32)),
            c => out.push(c),
        }
    }
    out.push('"');
}

struct TaskSession {
    thread_id: Option<String>,
    terminal_id: Option<String>,
}

// A slow network must never accumulate queued snapshots or delay the final
// update behind stale state transitions. Only the latest state matters.
#[derive(Default)]
struct Pending {
    json: Option<String>,
    immediate: bool,
    exit: bool,
}

#[derive(Default)]
struct Mailbox {
    pending: Mutex<Pending>,
    changed: Condvar,
}

impl Mailbox {
    fn update(&self, json: Option<String>, immediate: bool, exit: bool) {
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        if pending.exit {
            return;
        }
        if json.is_some() {
            pending.json = json;
        }
        pending.immediate |= immediate;
        pending.exit = exit;
        self.changed.notify_one();
    }

    fn next(&self, deadline: Instant) -> Pending {
        let mut pending = self.pending.lock().unwrap_or_else(|e| e.into_inner());
        loop {
            if pending.exit
                || pending.immediate
                || (pending.json.is_some() && Instant::now() >= deadline)
            {
                return std::mem::take(&mut pending);
            }
            pending = if pending.json.is_none() {
                self.changed
                    .wait(pending)
                    .unwrap_or_else(|e| e.into_inner())
            } else {
                let wait = deadline.saturating_duration_since(Instant::now());
                self.changed
                    .wait_timeout(pending, wait)
                    .unwrap_or_else(|e| e.into_inner())
                    .0
            };
        }
    }
}

pub(crate) struct HttpReporter {
    attempt_id: String,
    mailbox: Arc<Mailbox>,
    handle: Option<JoinHandle<()>>,
    task_session: Option<TaskSession>,
    remote: bool,
}

impl HttpReporter {
    pub(crate) fn spawn(target: HttpTarget, env: &EnvConfig) -> Self {
        if env.protocol_version.unwrap_or(1) >= 2 || target.is_remote() {
            let mut reporter = Self::spawn_v2(target);
            reporter.task_session = Some(TaskSession {
                thread_id: env.thread_id.clone(),
                terminal_id: env.terminal_id.clone(),
            });
            reporter
        } else {
            Self::spawn_with_interval(target, MIN_V1_POST_INTERVAL)
        }
    }

    pub(crate) fn spawn_v2(target: HttpTarget) -> Self {
        Self::spawn_with_interval(target, MIN_V2_POST_INTERVAL)
    }

    fn spawn_with_interval(target: HttpTarget, min_interval: Duration) -> Self {
        let remote = target.is_remote();
        let mailbox = Arc::new(Mailbox::default());
        let worker = Arc::clone(&mailbox);
        let handle = thread::Builder::new()
            .name("akcode-progress-http".into())
            .spawn(move || run_worker(target, worker, min_interval))
            .ok();
        Self {
            mailbox,
            handle,
            remote,
            task_session: None,
            attempt_id: format!("{:016x}", RandomState::new().hash_one(std::process::id())),
        }
    }

    pub(crate) fn send(&self, payload: ProgressPayload) {
        self.send_json(payload.encode(self.task_session.as_ref()), false);
    }

    // The receiving AK Code server samples PIDs on its own host. Keep local
    // resource samples but never ask it to look up a foreign process number.
    pub(crate) fn build_json(&self, mut payload: BuildPayload) -> String {
        if self.remote {
            payload.pid = None;
            for lane in &mut payload.lanes {
                lane.pid = None;
            }
        }
        payload.encode(Some(&self.attempt_id))
    }

    pub(crate) fn cancel_json(&self, payload: &BuildPayload) -> Option<String> {
        let thread_id = payload.thread_id.as_deref().filter(|id| !id.is_empty())?;
        // No report label: an older endpoint must reject this as a report.
        let mut out = String::from("{\"action\":\"cancel\",\"id\":");
        push_json_string(&mut out, &payload.id);
        out.push_str(",\"threadId\":");
        push_json_string(&mut out, thread_id);
        out.push_str(",\"attemptId\":");
        push_json_string(&mut out, &self.attempt_id);
        out.push('}');
        Some(out)
    }

    pub(crate) fn lane_json(&self, mut payload: SingleLanePayload) -> String {
        if self.remote {
            payload.pid = None;
        }
        payload.to_json()
    }

    pub(crate) fn send_json(&self, json: String, immediate: bool) {
        self.mailbox.update(Some(json), immediate, false);
    }

    pub(crate) fn finish(mut self, final_payload: Option<ProgressPayload>) {
        self.finish_json(final_payload.map(|p| p.encode(self.task_session.as_ref())));
    }

    pub(crate) fn finish_json(&mut self, final_json: Option<String>) {
        self.mailbox.update(final_json, true, true);
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

impl Drop for HttpReporter {
    fn drop(&mut self) {
        if self.handle.is_some() {
            self.mailbox.update(None, true, true);
        }
    }
}

fn run_worker(target: HttpTarget, mailbox: Arc<Mailbox>, min_interval: Duration) {
    let mut deadline = Instant::now();
    let debug = std::env::var("AKCODE_PROGRESS_DEBUG").as_deref() == Ok("1");
    let mut last = None;
    loop {
        let pending = mailbox.next(deadline);
        if let Some(body) = pending.json {
            let status = target.send(&body, debug);
            // Keep credentials, URLs, headers and response text out of logs.
            if debug && last != Some(status) {
                match status {
                    Some(code) => eprintln!("akcode-progress HTTP {code}"),
                    None => eprintln!("akcode-progress received no HTTP status"),
                }
                last = Some(status);
            }
            deadline = Instant::now() + min_interval;
        }
        if pending.exit {
            break;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use std::net::TcpListener;

    #[test]
    fn retries_follow_the_destination_thread_across_terminals_and_transports() {
        let local = EnvConfig {
            thread_id: Some("destination".into()),
            terminal_id: Some("old".into()),
            ..EnvConfig::default()
        };
        let remote = EnvConfig::read(|key| match key {
            "T3CODE_THREAD_ID" => Some("worker".into()),
            "AKCODE_PROGRESS_REMOTE_THREAD_ID" => Some("destination".into()),
            "AKCODE_PROGRESS_REMOTE_TERMINAL_ID" => Some("new".into()),
            "AKCODE_PROGRESS_REMOTE_TOKEN" => Some("secret".into()),
            _ => None,
        });
        let id = local.build_id_for("/private/project", "rom");
        assert_eq!(id, remote.build_id_for("/private/project", "rom"));
        assert!(!id.contains("/private/project"));
        assert!(!id.contains("secret"));
    }

    #[test]
    fn retry_ids_isolate_parallel_jobs_and_respect_explicit_ids() {
        let mut config = EnvConfig::default();
        let id = config.build_id_for("project", "rom");
        assert_ne!(id, config.build_id_for("project", "recovery"));
        assert_ne!(id, config.build_id_for("other", "rom"));
        config.terminal_id = Some("one".into());
        let terminal = config.build_id_for("project", "rom");
        config.terminal_id = Some("two".into());
        assert_ne!(terminal, config.build_id_for("project", "rom"));
        config.thread_id = Some("one".into());
        let thread = config.build_id_for("project", "rom");
        assert_ne!(terminal, thread);
        config.thread_id = Some("two".into());
        assert_ne!(thread, config.build_id_for("project", "rom"));
        config.thread_id = Some("one".into());
        config.group_id = Some("nightly".into());
        assert_ne!(thread, config.build_id_for("project", "rom"));
        config.build_id = Some("provided".into());
        assert_eq!(config.build_id_for("project", "rom"), "provided");
    }

    #[test]
    fn single_task_v2_maps_states_and_attaches_the_destination() {
        let session = TaskSession {
            thread_id: Some("thread".into()),
            terminal_id: Some("term".into()),
        };
        let mut task = ProgressPayload {
            id: "build-1".into(),
            state: ProgressState::Running,
            label: None,
            detail: None,
            percent: Some(24),
            eta_seconds: None,
            elapsed_ms: 12,
        };
        assert!(task.to_json().contains("\"state\":\"running\""));
        let json = task.encode(Some(&session));
        for field in [
            "\"state\":\"normal\"",
            "\"threadId\":\"thread\"",
            "\"terminalId\":\"term\"",
            "\"label\":\"build-1\"",
        ] {
            assert!(json.contains(field));
        }
        task.state = ProgressState::Clear;
        assert!(task.to_json().contains("\"state\":\"done\""));
        assert!(task
            .encode(Some(&session))
            .contains("\"state\":\"completed\""));
    }

    #[test]
    fn slow_transport_only_keeps_the_latest_snapshot_and_final_state() {
        let queue = Mailbox::default();
        for i in 0..20020 {
            queue.update(Some(i.to_string()), i == 1, false);
        }
        let pending = queue.next(Instant::now());
        assert!(pending.immediate);
        assert_eq!(pending.json.as_deref(), Some("20019"));
        queue.update(Some("stale".into()), false, false);
        queue.update(Some("final".into()), true, true);
        queue.update(Some("late".into()), true, false);
        let pending = queue.next(Instant::now());
        assert!(pending.exit);
        assert_eq!(pending.json.as_deref(), Some("final"));
    }

    #[test]
    fn foreign_process_numbers_stay_off_the_wire() {
        let remote = HttpReporter {
            mailbox: Arc::default(),
            handle: None,
            task_session: None,
            remote: true,
            attempt_id: "test-attempt".to_owned(),
        };
        let build =
            crate::BuildReporter::new("test", "Build").with_transport(crate::TransportMode::Off);
        build.lane("compile", "Compile").set_pid(123);
        assert!(build.snapshot().to_json().contains("\"pid\":123"));
        assert!(!remote.build_json(build.snapshot()).contains("\"pid\":"));
        let mut snapshot = build.snapshot();
        snapshot.thread_id = Some("a\"b".into());
        assert!(remote
            .build_json(snapshot.clone())
            .contains(r#""attemptId":"test-attempt""#));
        assert_eq!(
            remote.cancel_json(&snapshot).unwrap(),
            r#"{"action":"cancel","id":"test","threadId":"a\"b","attemptId":"test-attempt"}"#
        );
        snapshot.thread_id = None;
        assert!(remote.cancel_json(&snapshot).is_none());
        let lane = crate::LaneUpsertReporter::new("test", "Build", "link", "Link")
            .with_transport(crate::TransportMode::Off)
            .pid(456);
        assert!(!remote.lane_json(lane.snapshot()).contains("\"pid\":"));
    }

    #[test]
    fn posts_json_and_bearer_token_to_loopback_listener() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let target = HttpTarget::parse_loopback(
            &format!("http://127.0.0.1:{port}/api/progress"),
            Some("secret-token".into()),
        )
        .unwrap();

        let server = thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut buf = String::new();
            let _ = stream.read_to_string(&mut buf);
            buf
        });

        let reporter = HttpReporter::spawn(target, &EnvConfig::default());
        reporter.finish(Some(ProgressPayload {
            id: "oneios".into(),
            state: ProgressState::Running,
            percent: Some(64),
            label: Some("Packing super.img".into()),
            detail: Some("2.1 GB / 3.3 GB".into()),
            eta_seconds: Some(45),
            elapsed_ms: 12_000,
        }));

        let raw = server.join().unwrap();
        assert!(raw.contains("POST /api/progress HTTP/1.1"));
        assert!(raw.contains("Authorization: Bearer secret-token"));
        assert!(raw.contains("\"percent\":64"));
        assert!(raw.contains("\"label\":\"Packing super.img\""));
        assert!(raw.contains("\"etaSeconds\":45"));
    }

    #[test]
    fn serializes_single_lane_upsert_payload() {
        let payload = SingleLanePayload {
            id: "build-android-rom-1".into(),
            group_id: Some("android-rom".into()),
            label: "oneios-tool · Android ROM".into(),
            lane_id: "kernel".into(),
            lane_label: "Kernel (GKI)".into(),
            detail: Some("clang drivers/gpu/drm/...".into()),
            percent: Some(88.0),
            state: BuildState::Normal,
            current: Some(2200),
            total: Some(2500),
            unit: Some("objs".into()),
            rate: Some(14.2),
            rate_unit: Some("objs/s".into()),
            eta_seconds: Some(21),
            pid: Some(42211),
            kind: Some(TransferKind::Build),
            transfer_target: None,
            ui: Some(UiOptions::new().show_resources(true)),
            thread_id: Some("thread-1".into()),
            terminal_id: Some("term-1".into()),
            #[cfg(feature = "resources")]
            resources: Some(ResourceMetrics {
                cpu_percent: Some(210.0),
                memory_bytes: 3_435_973_836,
                peak_memory_bytes: 4_294_967_296,
                disk_read_bytes_per_sec: Some(45_000_000.0),
                disk_write_bytes_per_sec: Some(90_000_000.0),
                gpu_percent: None,
                gpu_memory_bytes: None,
                process_count: 6,
                thread_count: 24,
                sampled_at: "2026-12-27T02:00:00.000Z".into(),
            }),
        };
        let json = payload.to_json();
        assert!(json.contains("\"id\":\"build-android-rom-1\""));
        assert!(json.contains("\"groupId\":\"android-rom\""));
        assert!(json.contains("\"laneId\":\"kernel\""));
        assert!(json.contains("\"laneLabel\":\"Kernel (GKI)\""));
        assert!(json.contains("\"state\":\"normal\""));
        assert!(json.contains("\"percent\":88.0"));
        assert!(json.contains("\"current\":2200"));
        assert!(json.contains("\"total\":2500"));
        assert!(json.contains("\"rate\":14.2"));
        assert!(json.contains("\"rateUnit\":\"objs/s\""));
        assert!(json.contains("\"etaSeconds\":21"));
        assert!(json.contains("\"pid\":42211"));
        assert!(json.contains("\"kind\":\"build\""));
        assert!(json.contains("\"ui\":{\"showResources\":true}"));
        assert!(json.contains("\"threadId\":\"thread-1\""));
        assert!(json.contains("\"terminalId\":\"term-1\""));
        #[cfg(feature = "resources")]
        {
            assert!(json.contains("\"cpuPercent\":100.0"));
            assert!(json.contains("\"peakMemoryBytes\":4294967296"));
            assert!(json.contains("\"gpuPercent\":null"));
            assert!(json.contains("\"sampledAt\":\"2026-12-27T02:00:00.000Z\""));
        }
    }

    #[test]
    fn serializes_transfer_kind_target_and_ui_options_cleanly() {
        let lane = LanePayload {
            id: "dmg".into(),
            label: "AK-Code.dmg".into(),
            detail: Some("Uploading".into()),
            percent: Some(42.0),
            state: BuildState::Normal,
            current: Some(420),
            total: Some(1000),
            unit: Some("B".into()),
            rate: Some(1024.0),
            rate_unit: Some("B/s".into()),
            eta_seconds: Some(12),
            pid: None,
            kind: Some(TransferKind::Upload),
            transfer_target: Some("GitHub Release".into()),
            ui: Some(UiOptions::detailed_transfer()),
            #[cfg(feature = "resources")]
            resources: None,
        };
        let payload = BuildPayload {
            id: "release-up".into(),
            group_id: None,
            label: "Release Upload".into(),
            detail: None,
            percent: Some(42.0),
            state: BuildState::Normal,
            current: Some(420),
            total: Some(1000),
            unit: Some("B".into()),
            rate: Some(1024.0),
            rate_unit: Some("B/s".into()),
            eta_seconds: Some(12),
            pid: None,
            kind: Some(TransferKind::Upload),
            transfer_target: Some("GitHub Release".into()),
            ui: Some(UiOptions::compact_transfer().show_eta(false)),
            thread_id: None,
            terminal_id: None,
            #[cfg(feature = "resources")]
            resources: None,
            lanes: vec![lane],
        };
        let json = payload.to_json();
        assert!(json.contains("\"kind\":\"upload\""));
        assert!(json.contains("\"transferTarget\":\"GitHub Release\""));
        assert!(json.contains(
            "\"ui\":{\"presentation\":\"compact\",\"showSpeed\":true,\"showEta\":false,\"showBytes\":true,\"showResources\":false}"
        ));
        assert!(json.contains(
            "\"ui\":{\"presentation\":\"expanded\",\"showSpeed\":true,\"showEta\":true,\"showBytes\":true,\"showResources\":false}"
        ));

        // Empty UI options and unset fields stay off the wire for full backwards compatibility.
        let minimal = BuildPayload {
            kind: None,
            transfer_target: Some("   ".into()),
            ui: Some(UiOptions::new()),
            lanes: Vec::new(),
            ..payload
        };
        let min_json = minimal.to_json();
        assert!(!min_json.contains("\"kind\""));
        assert!(!min_json.contains("\"transferTarget\""));
        assert!(!min_json.contains("\"ui\""));
    }
}
