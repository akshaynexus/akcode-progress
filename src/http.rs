//! Zero-dependency non-blocking loopback HTTP/1.1 reporter for AK Code (`T3CODE_PROGRESS_URL`).
//!
//! Supports both v0.1 single-task payloads ([`ProgressPayload`]) and AK Code v2 multi-build /
//! multi-lane / single-lane-upsert payloads ([`BuildPayload`], [`LanePayload`], [`SingleLanePayload`]).

use std::io::Write;
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::sync::mpsc::{self, Receiver, Sender};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use crate::osc::{BuildState, ProgressState};
#[cfg(feature = "resources")]
use crate::resources::ResourceMetrics;

const CONNECT_TIMEOUT: Duration = Duration::from_millis(250);
const WRITE_TIMEOUT: Duration = Duration::from_millis(250);
const MIN_V1_POST_INTERVAL: Duration = Duration::from_millis(120);
const MIN_V2_POST_INTERVAL: Duration = Duration::from_millis(250);

/// Environment variables auto-detected when running inside AK Code / T3 Code.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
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

impl EnvConfig {
    /// Reads AK Code / T3 Code progress environment variables from the current process.
    pub fn from_env() -> Self {
        let non_empty = |k: &str| {
            std::env::var(k)
                .ok()
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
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
        let protocol_version = non_empty("AKCODE_PROGRESS_VERSION").and_then(|v| v.parse().ok());
        let progress_url =
            non_empty("AKCODE_PROGRESS_URL").or_else(|| non_empty("T3CODE_PROGRESS_URL"));
        let progress_token =
            non_empty("AKCODE_PROGRESS_TOKEN").or_else(|| non_empty("T3CODE_PROGRESS_TOKEN"));
        let thread_id = non_empty("T3CODE_THREAD_ID");
        let terminal_id = non_empty("T3CODE_TERMINAL_ID");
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
        let mut out = String::with_capacity(192);
        out.push_str("{\"id\":");
        push_json_string(&mut out, &self.id);
        out.push_str(",\"state\":");
        push_json_string(&mut out, self.state.wire_name());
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
    pub thread_id: Option<String>,
    pub terminal_id: Option<String>,
    #[cfg(feature = "resources")]
    pub resources: Option<ResourceMetrics>,
    pub lanes: Vec<LanePayload>,
}

impl BuildPayload {
    /// Serializes this payload as compact JSON matching AK Code v2 `POST /api/progress`.
    pub fn to_json(&self) -> String {
        let mut out = String::with_capacity(512);
        out.push_str("{\"id\":");
        push_json_string(&mut out, &self.id);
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
        if !self.lanes.is_empty() {
            out.push_str(",\"lanes\":[");
            for (i, lane) in self.lanes.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                lane.write_json(&mut out);
            }
            out.push(']');
        }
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
        push_json_f64(out, cpu);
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

#[derive(Debug, Clone)]
pub(crate) struct HttpTarget {
    host_header: String,
    addr: SocketAddr,
    path: String,
    token: Option<String>,
}

impl HttpTarget {
    /// Parses a loopback HTTP URL such as `http://127.0.0.1:3773/api/progress`.
    /// Rejects non-loopback hosts so progress tokens can never leak over the network.
    pub(crate) fn parse_loopback(raw_url: &str, token: Option<String>) -> Option<Self> {
        let rest = raw_url.trim().strip_prefix("http://")?;
        let (authority, path_part) = match rest.find('/') {
            Some(idx) => (&rest[..idx], &rest[idx..]),
            None => (rest, "/"),
        };
        let (host, port): (&str, u16) = if authority.starts_with('[') {
            let end = authority.find(']')?;
            let h = &authority[1..end];
            let p = authority[end + 1..]
                .strip_prefix(':')
                .and_then(|s| s.parse().ok())
                .unwrap_or(80);
            (h, p)
        } else if let Some(colon) = authority.rfind(':') {
            (&authority[..colon], authority[colon + 1..].parse().ok()?)
        } else {
            (authority, 80)
        };

        let host_lower = host.to_ascii_lowercase();
        let allowed = host_lower == "127.0.0.1" || host_lower == "localhost" || host_lower == "::1";
        if !allowed {
            return None;
        }
        let addr = (host, port)
            .to_socket_addrs()
            .ok()?
            .find(|a| a.ip().is_loopback())?;
        let host_header = if host.contains(':') {
            format!("[{host}]:{port}")
        } else {
            format!("{host}:{port}")
        };
        Some(Self {
            host_header,
            addr,
            path: path_part.to_string(),
            token: token.filter(|t| !t.trim().is_empty()),
        })
    }

    pub(crate) fn from_env() -> Option<Self> {
        let env = EnvConfig::from_env();
        let url = env.progress_url?;
        Self::parse_loopback(&url, env.progress_token)
    }

    fn post(&self, body: &str) {
        let Ok(mut stream) = TcpStream::connect_timeout(&self.addr, CONNECT_TIMEOUT) else {
            return;
        };
        let _ = stream.set_write_timeout(Some(WRITE_TIMEOUT));
        let _ = stream.set_read_timeout(Some(WRITE_TIMEOUT));
        let mut req = format!(
            "POST {} HTTP/1.1\r\nHost: {}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n",
            self.path,
            self.host_header,
            body.len()
        );
        if let Some(token) = &self.token {
            req.push_str("Authorization: Bearer ");
            req.push_str(token);
            req.push_str("\r\n");
        }
        req.push_str("\r\n");
        req.push_str(body);
        let _ = stream.write_all(req.as_bytes());
        let _ = stream.flush();
    }
}

enum WorkerMsg {
    Update(String),
    Immediate(String),
    FlushAndExit(Option<String>),
}

/// Non-blocking coalescing HTTP worker. Never blocks hot caller loops.
pub(crate) struct HttpReporter {
    tx: Sender<WorkerMsg>,
    handle: Option<JoinHandle<()>>,
}

impl HttpReporter {
    pub(crate) fn spawn(target: HttpTarget) -> Self {
        Self::spawn_with_interval(target, MIN_V1_POST_INTERVAL)
    }

    pub(crate) fn spawn_v2(target: HttpTarget) -> Self {
        Self::spawn_with_interval(target, MIN_V2_POST_INTERVAL)
    }

    fn spawn_with_interval(target: HttpTarget, min_interval: Duration) -> Self {
        let (tx, rx) = mpsc::channel();
        let handle = thread::Builder::new()
            .name("akcode-progress-http".into())
            .spawn(move || run_worker(target, rx, min_interval))
            .ok();
        Self { tx, handle }
    }

    pub(crate) fn send(&self, payload: ProgressPayload) {
        let _ = self.tx.send(WorkerMsg::Update(payload.to_json()));
    }

    pub(crate) fn send_json(&self, json: String, immediate: bool) {
        let msg = if immediate {
            WorkerMsg::Immediate(json)
        } else {
            WorkerMsg::Update(json)
        };
        let _ = self.tx.send(msg);
    }

    pub(crate) fn finish(mut self, final_payload: Option<ProgressPayload>) {
        self.finish_json(final_payload.map(|p| p.to_json()));
    }

    pub(crate) fn finish_json(&mut self, final_json: Option<String>) {
        let _ = self.tx.send(WorkerMsg::FlushAndExit(final_json));
        if let Some(handle) = self.handle.take() {
            let _ = handle.join();
        }
    }
}

fn run_worker(target: HttpTarget, rx: Receiver<WorkerMsg>, min_interval: Duration) {
    let mut last_sent = Instant::now() - min_interval;
    let mut pending: Option<String> = None;

    loop {
        let next = if pending.is_some() {
            let wait = min_interval.saturating_sub(last_sent.elapsed());
            match rx.recv_timeout(wait) {
                Ok(m) => Some(m),
                Err(mpsc::RecvTimeoutError::Timeout) => {
                    if let Some(body) = pending.take() {
                        target.post(&body);
                        last_sent = Instant::now();
                    }
                    continue;
                }
                Err(mpsc::RecvTimeoutError::Disconnected) => None,
            }
        } else {
            rx.recv().ok()
        };

        let Some(msg) = next else {
            break;
        };

        match msg {
            WorkerMsg::Update(body) => {
                pending = Some(body);
                // Drain queued updates so only the freshest state is sent.
                while let Ok(more) = rx.try_recv() {
                    match more {
                        WorkerMsg::Update(b) => pending = Some(b),
                        WorkerMsg::Immediate(b) => {
                            pending = None;
                            target.post(&b);
                            last_sent = Instant::now();
                        }
                        WorkerMsg::FlushAndExit(final_b) => {
                            if let Some(fb) = final_b.or(pending.take()) {
                                target.post(&fb);
                            }
                            return;
                        }
                    }
                }
                if last_sent.elapsed() >= min_interval {
                    if let Some(body) = pending.take() {
                        target.post(&body);
                        last_sent = Instant::now();
                    }
                }
            }
            WorkerMsg::Immediate(body) => {
                pending = None;
                target.post(&body);
                last_sent = Instant::now();
            }
            WorkerMsg::FlushAndExit(final_b) => {
                if let Some(fb) = final_b.or(pending.take()) {
                    target.post(&fb);
                }
                return;
            }
        }
    }
    if let Some(body) = pending.take() {
        target.post(&body);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use std::net::TcpListener;

    #[test]
    fn rejects_non_loopback_urls() {
        assert!(HttpTarget::parse_loopback("http://example.com:3773/api/progress", None).is_none());
        assert!(HttpTarget::parse_loopback("https://127.0.0.1:3773/api/progress", None).is_none());
        assert!(HttpTarget::parse_loopback("http://127.0.0.1:3773/api/progress", None).is_some());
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

        let reporter = HttpReporter::spawn(target);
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
        assert!(json.contains("\"threadId\":\"thread-1\""));
        assert!(json.contains("\"terminalId\":\"term-1\""));
        #[cfg(feature = "resources")]
        {
            assert!(json.contains("\"cpuPercent\":210.0"));
            assert!(json.contains("\"peakMemoryBytes\":4294967296"));
            assert!(json.contains("\"gpuPercent\":null"));
            assert!(json.contains("\"sampledAt\":\"2026-12-27T02:00:00.000Z\""));
        }
    }
}
