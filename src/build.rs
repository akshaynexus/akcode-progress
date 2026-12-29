//! Multi-build & multi-lane progress reporter with per-lane EWMA ETAs, aggregate rollups,
//! single-lane subprocess upserts, and cross-platform process-tree resource telemetry.

use std::collections::HashMap;
use std::io::{self, Read, Write};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use crate::eta::{EtaEstimator, RateEstimator};
use crate::http::{
    BuildPayload, EnvConfig, HttpReporter, HttpTarget, LanePayload, SingleLanePayload,
    TransferKind, UiOptions,
};
use crate::osc::{format_osc94, BuildState};
use crate::parser::parse_progress_line;
#[cfg(feature = "resources")]
use crate::resources::{ProcessTreeSampler, ResourceMetrics};
use crate::{TransferProgress, TransportMode};

const OSC_MIN_INTERVAL: Duration = Duration::from_millis(120);

fn transfer_label(value: impl Into<String>) -> Option<String> {
    let label = value.into();
    (!label.trim().is_empty()).then_some(label)
}

struct LaneState {
    transferring: bool,
    summary_id: Option<String>,
    id: String,
    label: String,
    detail: Option<String>,
    percent: Option<f64>,
    state: BuildState,
    current: Option<u64>,
    total: Option<u64>,
    unit: Option<String>,
    rate: Option<f64>,
    rate_unit: Option<String>,
    eta_seconds: Option<u64>,
    explicit_eta: Option<Duration>,
    pid: Option<u32>,
    kind: Option<TransferKind>,
    transfer_target: Option<String>,
    ui: Option<UiOptions>,
    #[cfg(feature = "resources")]
    resources: Option<ResourceMetrics>,
    eta_estimator: EtaEstimator,
    rate_estimator: RateEstimator,
}

impl LaneState {
    fn new(id: String, label: String) -> Self {
        Self {
            transferring: false,
            summary_id: None,
            id,
            label,
            detail: None,
            percent: None,
            state: BuildState::Normal,
            current: None,
            total: None,
            unit: None,
            rate: None,
            rate_unit: None,
            eta_seconds: None,
            explicit_eta: None,
            pid: None,
            kind: None,
            transfer_target: None,
            ui: None,
            #[cfg(feature = "resources")]
            resources: None,
            eta_estimator: EtaEstimator::new(),
            rate_estimator: RateEstimator::new(),
        }
    }

    fn clear_transfer(&mut self) {
        if self.transferring {
            self.transferring = false;
            self.current = None;
            self.total = None;
            self.unit = None;
            self.detail = None;
            self.percent = None;
            self.rate = None;
            self.rate_unit = None;
            self.eta_seconds = None;
            self.explicit_eta = None;
            self.eta_estimator = EtaEstimator::new();
            self.rate_estimator = RateEstimator::new();
        }
    }

    fn reset_failure(&mut self) {
        if self.state == BuildState::Error {
            *self = Self {
                summary_id: self.summary_id.take(),
                kind: self.kind,
                transfer_target: self.transfer_target.take(),
                ui: self.ui,
                ..Self::new(self.id.clone(), self.label.clone())
            };
        }
    }

    fn to_payload(&self, now: Instant) -> LanePayload {
        let eta = if self.state.is_terminal() {
            Some(0)
        } else {
            self.explicit_eta
                .map(|d| d.as_secs())
                .or(self.eta_seconds)
                .or_else(|| self.eta_estimator.estimate_at(now).map(|d| d.as_secs()))
        };
        LanePayload {
            id: self.id.clone(),
            label: self.label.clone(),
            detail: self.detail.clone(),
            percent: self.percent,
            state: self.state,
            current: self.current,
            total: self.total,
            unit: self.unit.clone(),
            rate: self.rate,
            rate_unit: self.rate_unit.clone(),
            eta_seconds: eta,
            pid: self.pid,
            kind: self.kind,
            transfer_target: self.transfer_target.clone(),
            ui: self.ui,
            #[cfg(feature = "resources")]
            resources: self.resources.clone(),
        }
    }
}

struct BuildStateInner {
    id: String,
    group_id: Option<String>,
    label: String,
    explicit_detail: Option<String>,
    explicit_state: Option<BuildState>,
    pid: Option<u32>,
    kind: Option<TransferKind>,
    transfer_target: Option<String>,
    ui: Option<UiOptions>,
    thread_id: Option<String>,
    terminal_id: Option<String>,
    transport: TransportMode,
    lane_order: Vec<String>,
    lanes: HashMap<String, LaneState>,
    #[cfg(feature = "resources")]
    build_resources: Option<ResourceMetrics>,
    #[cfg(feature = "resources")]
    peak_memory_bytes: u64,
    last_osc_emit: Option<Instant>,
    last_osc_percent: Option<u8>,
    finished: bool,
}

impl BuildStateInner {
    fn snapshot(&self, now: Instant) -> BuildPayload {
        let mut lane_payloads = Vec::with_capacity(self.lane_order.len());
        for id in &self.lane_order {
            if let Some(lane) = self.lanes.get(id) {
                lane_payloads.push(lane.to_payload(now));
            }
        }

        // A batch summary already accounts for its files, including those still queued.
        let rollup = rollup_selected(lane_payloads.iter().filter(|lane| {
            self.lanes[&lane.id]
                .summary_id
                .as_ref()
                .is_none_or(|id| !self.lanes.contains_key(id))
        }));
        let agg_state = self
            .explicit_state
            .unwrap_or_else(|| rollup_state(&lane_payloads));
        let agg_eta = if agg_state.is_terminal() {
            Some(0)
        } else {
            rollup_eta(&lane_payloads)
        };
        let detail = self
            .explicit_detail
            .clone()
            .or_else(|| rollup_detail(&lane_payloads));
        let kind = self.kind.or_else(|| rollup_kind(&lane_payloads));

        BuildPayload {
            id: self.id.clone(),
            group_id: self.group_id.clone(),
            label: self.label.clone(),
            detail,
            percent: rollup.percent,
            state: agg_state,
            current: rollup.current,
            total: rollup.total,
            unit: rollup.unit,
            rate: rollup.rate,
            rate_unit: rollup.rate_unit,
            eta_seconds: agg_eta,
            pid: self.pid,
            kind,
            transfer_target: self.transfer_target.clone(),
            ui: self.ui,
            thread_id: self.thread_id.clone(),
            terminal_id: self.terminal_id.clone(),
            #[cfg(feature = "resources")]
            resources: self.build_resources.clone(),
            lanes: lane_payloads,
        }
    }
}

struct SamplerStop {
    stopped: AtomicBool,
    mutex: Mutex<()>,
    cv: Condvar,
}

impl SamplerStop {
    fn new() -> Self {
        Self {
            stopped: AtomicBool::new(false),
            mutex: Mutex::new(()),
            cv: Condvar::new(),
        }
    }

    fn signal(&self) {
        self.stopped.store(true, Ordering::SeqCst);
        let _g = self.mutex.lock();
        self.cv.notify_all();
    }
}

struct BuildInner {
    state: Mutex<BuildStateInner>,
    http: Mutex<Option<HttpReporter>>,
    sampler_stop: Arc<SamplerStop>,
    sampler_thread: Mutex<Option<JoinHandle<()>>>,
}

enum Outcome {
    Finished,
    Failed(String),
    Cancelled,
}

impl BuildInner {
    fn emit(&self, immediate: bool) {
        let (payload, transport, should_osc) = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.finished || st.transport == TransportMode::Off {
                return;
            }
            let now = Instant::now();
            let payload = st.snapshot(now);
            let osc_pct = payload.percent.map(|p| p.round().clamp(0.0, 100.0) as u8);
            let should_osc = if matches!(st.transport, TransportMode::Auto | TransportMode::OscOnly)
            {
                let pct_same = st.last_osc_percent == osc_pct;
                let too_soon = st
                    .last_osc_emit
                    .map(|t| now.saturating_duration_since(t) < OSC_MIN_INTERVAL)
                    .unwrap_or(false);
                if immediate || !pct_same || !too_soon {
                    st.last_osc_emit = Some(now);
                    st.last_osc_percent = osc_pct;
                    true
                } else {
                    false
                }
            } else {
                false
            };
            (payload, st.transport, should_osc)
        };

        if should_osc {
            let osc_state = payload.state.to_osc_state();
            let osc_pct = payload.percent.map(|p| p.round().clamp(0.0, 100.0) as u8);
            let seq = format_osc94(osc_state, osc_pct, Some(&payload.label));
            let mut stderr = io::stderr().lock();
            let _ = stderr.write_all(seq.as_bytes());
            let _ = stderr.flush();
        }

        if matches!(transport, TransportMode::Auto | TransportMode::HttpOnly) {
            if let Ok(guard) = self.http.lock() {
                if let Some(http) = guard.as_ref() {
                    http.send_json(http.build_json(payload), immediate);
                }
            }
        }
    }

    fn finalize(&self, outcome: Outcome) {
        let cancelled = matches!(outcome, Outcome::Cancelled);
        let (final_state, reason) = match outcome {
            Outcome::Finished => (BuildState::Completed, None),
            Outcome::Failed(reason) => (BuildState::Error, Some(reason)),
            Outcome::Cancelled => (BuildState::Error, Some("Cancelled".into())),
        };
        self.sampler_stop.signal();
        if let Ok(mut handle) = self.sampler_thread.lock() {
            if let Some(h) = handle.take() {
                let _ = h.join();
            }
        }

        let (payload, transport) = {
            let mut st = self.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.finished {
                return;
            }
            // A successful sibling must not turn an unresolved failure into a green build.
            let aggregate = if final_state == BuildState::Completed
                && st.lanes.values().any(|l| l.state == BuildState::Error)
            {
                BuildState::Error
            } else {
                final_state
            };
            st.finished = true;
            st.explicit_state = Some(aggregate);
            if let Some(r) = reason {
                st.explicit_detail = Some(r);
            }
            for lane in st.lanes.values_mut() {
                if !lane.state.is_terminal() {
                    lane.state = final_state;
                    if final_state == BuildState::Completed {
                        lane.percent = Some(100.0);
                        lane.eta_seconds = Some(0);
                    }
                }
            }
            let payload = st.snapshot(Instant::now());
            (payload, st.transport)
        };

        if matches!(transport, TransportMode::Auto | TransportMode::OscOnly) {
            let osc_state = if cancelled {
                crate::ProgressState::Clear
            } else {
                payload.state.to_osc_state()
            };
            let osc_pct = payload.percent.map(|p| p.round().clamp(0.0, 100.0) as u8);
            let seq = format_osc94(osc_state, osc_pct, Some(&payload.label));
            let mut stderr = io::stderr().lock();
            let _ = stderr.write_all(seq.as_bytes());
            let _ = stderr.flush();
        }

        if matches!(transport, TransportMode::Off | TransportMode::OscOnly) {
            return;
        }
        if let Ok(mut guard) = self.http.lock() {
            if let Some(mut http) = guard.take() {
                let message = if cancelled {
                    http.cancel_json(&payload)
                        .unwrap_or_else(|| http.build_json(payload))
                } else {
                    http.build_json(payload)
                };
                http.finish_json(Some(message));
            }
        }
    }
}

impl Drop for BuildInner {
    fn drop(&mut self) {
        self.finalize(Outcome::Finished);
    }
}

/// Thread-safe, cloneable reporter for a multi-lane build (AK Code v2 + OSC 9;4 fallback).
#[derive(Clone)]
pub struct BuildReporter {
    inner: Arc<BuildInner>,
}

impl BuildReporter {
    /// Creates a new multi-lane build reporter.
    ///
    /// Automatically detects `AKCODE_PROGRESS`, `T3CODE_PROGRESS_URL` / `AKCODE_PROGRESS_URL`,
    /// `T3CODE_PROGRESS_TOKEN` / `AKCODE_PROGRESS_TOKEN`, `T3CODE_THREAD_ID`, `T3CODE_TERMINAL_ID`,
    /// `AKCODE_PROGRESS_BUILD_ID`, and `AKCODE_PROGRESS_GROUP_ID`.
    pub fn new(id: impl Into<String>, label: impl Into<String>) -> Self {
        let env = EnvConfig::from_env();
        let raw_id = id.into();
        let resolved_id = if raw_id.trim().is_empty() {
            env.build_id
                .clone()
                .unwrap_or_else(|| format!("build-{}", std::process::id()))
        } else {
            raw_id
        };
        let transport = if env.disabled {
            TransportMode::Off
        } else {
            TransportMode::Auto
        };
        let http = if matches!(transport, TransportMode::Auto | TransportMode::HttpOnly) {
            HttpTarget::from_config(&env).map(HttpReporter::spawn_v2)
        } else {
            None
        };

        let inner = BuildInner {
            state: Mutex::new(BuildStateInner {
                id: resolved_id,
                group_id: env.group_id,
                label: label.into(),
                explicit_detail: None,
                explicit_state: None,
                pid: Some(std::process::id()),
                kind: None,
                transfer_target: None,
                ui: None,
                thread_id: env.thread_id,
                terminal_id: env.terminal_id,
                transport,
                lane_order: Vec::new(),
                lanes: HashMap::new(),
                #[cfg(feature = "resources")]
                build_resources: None,
                #[cfg(feature = "resources")]
                peak_memory_bytes: 0,
                last_osc_emit: None,
                last_osc_percent: None,
                finished: false,
            }),
            http: Mutex::new(http),
            sampler_stop: Arc::new(SamplerStop::new()),
            sampler_thread: Mutex::new(None),
        };
        Self {
            inner: Arc::new(inner),
        }
    }

    /// Sets a logical build group identifier (e.g. `"android-rom"` or `"oneios-release"`).
    pub fn group_id(self, group_id: impl Into<String>) -> Self {
        if let Ok(mut st) = self.inner.state.lock() {
            let g = group_id.into();
            st.group_id = if g.trim().is_empty() { None } else { Some(g) };
        }
        self
    }

    /// Sets the root process ID associated with this build (defaults to `std::process::id()`).
    pub fn pid(self, pid: u32) -> Self {
        if let Ok(mut st) = self.inner.state.lock() {
            st.pid = Some(pid);
        }
        self
    }

    /// Sets the semantic kind (`Build`, `Upload`, or `Download`) for AK Code UI presentation.
    pub fn with_kind(self, kind: TransferKind) -> Self {
        if let Ok(mut st) = self.inner.state.lock() {
            st.kind = Some(kind);
        }
        self
    }

    /// Sets an optional remote/source/destination target label (e.g. `"GitHub Release"` or `"s3://releases"`).
    pub fn with_transfer_target(self, target: impl Into<String>) -> Self {
        if let Ok(mut st) = self.inner.state.lock() {
            st.transfer_target = transfer_label(target);
        }
        self
    }

    /// Sets structured AK Code UI display options for this build/transfer.
    pub fn with_ui_options(self, ui: UiOptions) -> Self {
        if let Ok(mut st) = self.inner.state.lock() {
            st.ui = (!ui.is_empty()).then_some(ui);
        }
        self
    }

    /// Updates the semantic kind (`Build`, `Upload`, or `Download`) on an existing reporter.
    pub fn set_kind(&self, kind: TransferKind) {
        if let Ok(mut st) = self.inner.state.lock() {
            st.kind = Some(kind);
        }
        self.inner.emit(false);
    }

    /// Updates the optional transfer target label on an existing reporter.
    pub fn set_transfer_target(&self, target: impl Into<String>) {
        if let Ok(mut st) = self.inner.state.lock() {
            st.transfer_target = transfer_label(target);
        }
        self.inner.emit(false);
    }

    /// Updates structured AK Code UI display options on an existing reporter.
    pub fn set_ui_options(&self, ui: UiOptions) {
        if let Ok(mut st) = self.inner.state.lock() {
            st.ui = (!ui.is_empty()).then_some(ui);
        }
        self.inner.emit(false);
    }

    /// Overrides the transport mode (`Auto`, `OscOnly`, `HttpOnly`, or `Off`).
    pub fn with_transport(self, mode: TransportMode) -> Self {
        if let Ok(mut st) = self.inner.state.lock() {
            st.transport = mode;
        }
        if matches!(mode, TransportMode::Off | TransportMode::OscOnly) {
            if let Ok(mut http) = self.inner.http.lock() {
                *http = None;
            }
        }
        self
    }

    /// Overrides the loopback HTTP endpoint explicitly (useful for tests or custom runners).
    pub fn with_http_url(self, url: &str, token: Option<String>) -> Self {
        let reporter = HttpTarget::parse_loopback(url, token).map(HttpReporter::spawn_v2);
        if let Ok(mut http) = self.inner.http.lock() {
            *http = reporter;
        }
        self
    }

    /// Enables periodic cross-platform process-tree resource sampling (CPU %, RAM, Peak RAM,
    /// Disk I/O, process & thread counts) on a lightweight background thread.
    #[cfg(feature = "resources")]
    pub fn with_resource_sampling(self, interval: Duration) -> Self {
        let interval = interval.max(Duration::from_millis(250));
        let weak = Arc::downgrade(&self.inner);
        let stop = Arc::clone(&self.inner.sampler_stop);
        let handle = std::thread::Builder::new()
            .name("akcode-progress-resources".into())
            .spawn(move || {
                let mut build_sampler = ProcessTreeSampler::new();
                let mut lane_samplers: HashMap<String, ProcessTreeSampler> = HashMap::new();
                while !stop.stopped.load(Ordering::SeqCst) {
                    let Some(inner) = weak.upgrade() else {
                        break;
                    };
                    sample_build_resources(&inner, &mut build_sampler, &mut lane_samplers);
                    inner.emit(false);
                    drop(inner);

                    let guard = stop.mutex.lock().unwrap_or_else(|e| e.into_inner());
                    if stop.stopped.load(Ordering::SeqCst) {
                        break;
                    }
                    let _ = stop.cv.wait_timeout(guard, interval);
                }
            })
            .ok();
        if let Ok(mut slot) = self.inner.sampler_thread.lock() {
            *slot = handle;
        }
        self
    }

    /// Creates (or retrieves) a parallel lane handle belonging to this build.
    pub fn lane(&self, lane_id: impl Into<String>, label: impl Into<String>) -> LaneHandle {
        let id = lane_id.into();
        let label = label.into();
        let inserted = {
            let mut st = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = st.lanes.get_mut(&id) {
                existing.label = label;
                false
            } else {
                st.lane_order.push(id.clone());
                st.lanes
                    .insert(id.clone(), LaneState::new(id.clone(), label));
                true
            }
        };
        if inserted {
            self.inner.emit(false);
        }
        LaneHandle {
            inner: Arc::clone(&self.inner),
            lane_id: id,
        }
    }

    /// Creates a multi-file [`crate::UploadBatch`] attached to this build reporter.
    pub fn upload_batch(&self, total_files: usize, total_bytes: u64) -> crate::UploadBatch {
        crate::UploadBatch::new(self, total_files, total_bytes)
    }

    /// Creates a multi-file [`crate::DownloadBatch`] attached to this build reporter.
    pub fn download_batch(&self, total_files: usize, total_bytes: u64) -> crate::DownloadBatch {
        crate::DownloadBatch::new(self, total_files, total_bytes)
    }

    /// Remove one owned lane and immediately send the remaining full snapshot.
    /// Returns false for a missing lane or a finalized build.
    pub fn remove_lane(&self, id: &str) -> bool {
        {
            let mut st = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.finished || st.lanes.remove(id).is_none() {
                return false;
            }
            st.lane_order.retain(|key| key != id);
        }
        self.inner.emit(true);
        true
    }

    /// Sets an explicit build-level detail string (overrides the auto-generated lane summary).
    pub fn set_detail(&self, detail: impl Into<String>) {
        if let Ok(mut st) = self.inner.state.lock() {
            let d = detail.into();
            st.explicit_detail = if d.trim().is_empty() { None } else { Some(d) };
        }
        self.inner.emit(false);
    }

    /// Sets an explicit build-level state override.
    pub fn set_state(&self, state: BuildState) {
        if let Ok(mut st) = self.inner.state.lock() {
            st.explicit_state = Some(state);
        }
        self.inner.emit(true);
    }

    /// Returns a point-in-time snapshot of the full AK Code v2 [`BuildPayload`].
    pub fn snapshot(&self) -> BuildPayload {
        let st = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        st.snapshot(Instant::now())
    }

    /// Triggers an immediate resource sample synchronously (useful in tests or before shutdown).
    #[cfg(feature = "resources")]
    pub fn sample_resources_now(&self) {
        let mut build_sampler = ProcessTreeSampler::new();
        let mut lane_samplers = HashMap::new();
        sample_build_resources(&self.inner, &mut build_sampler, &mut lane_samplers);
    }

    /// Marks the entire build completed and flushes the final update immediately.
    pub fn finish(&self) {
        self.inner.finalize(Outcome::Finished);
    }

    /// Withdraw this attempt from an AK Code thread after intentional cancellation.
    /// Without a thread, cancellation is reported as an error.
    pub fn cancel(&self) {
        self.inner.finalize(Outcome::Cancelled);
    }

    /// Marks the entire build failed with `reason` and flushes immediately.
    pub fn fail(&self, reason: impl Into<String>) {
        self.inner.finalize(Outcome::Failed(reason.into()));
    }
}

/// Thread-safe handle to a single parallel lane inside a [`BuildReporter`].
#[derive(Clone)]
pub struct LaneHandle {
    inner: Arc<BuildInner>,
    lane_id: String,
}

impl LaneHandle {
    pub(crate) fn covered_by(&self, summary: &LaneHandle) {
        if let Ok(mut st) = self.inner.state.lock() {
            if let Some(lane) = st.lanes.get_mut(&self.lane_id) {
                lane.summary_id = Some(summary.lane_id.clone());
            }
        }
    }

    /// Updates absolute count progress (`current / total`), auto-computing percentage,
    /// EWMA throughput (`rate` in `{unit}/s`), and EWMA `eta_seconds`.
    pub fn set_progress(&self, current: u64, total: u64, unit: impl Into<String>) {
        self.set_progress_at(current, total, unit, Instant::now());
    }

    /// Deterministic timestamp variant of [`LaneHandle::set_progress`] (ideal for unit tests).
    pub fn set_progress_at(&self, current: u64, total: u64, unit: impl Into<String>, now: Instant) {
        let unit_str = unit.into();
        let state_changed = {
            let mut st = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            let Some(lane) = st.lanes.get_mut(&self.lane_id) else {
                return;
            };
            let prev_state = lane.state;
            lane.reset_failure();
            lane.clear_transfer();
            lane.current = Some(current);
            lane.total = Some(total);
            if !unit_str.trim().is_empty() {
                lane.rate_unit = Some(format!("{unit_str}/s"));
                lane.unit = Some(unit_str);
            }
            if total > 0 {
                let pct = ((current.min(total) as f64) / (total as f64)) * 100.0;
                lane.percent = Some(round1(pct));
                let _ = lane.eta_estimator.update_at(pct, now);
            }
            let (rate, eta) = lane.rate_estimator.update_at(current, total, now);
            lane.rate = rate.map(round1);
            if let Some(d) = eta {
                lane.eta_seconds = Some(d.as_secs());
            } else if let Some(d) = lane.eta_estimator.estimate_at(now) {
                lane.eta_seconds = Some(d.as_secs());
            }
            lane.state = BuildState::Normal;
            prev_state != lane.state
        };
        self.inner.emit(state_changed);
    }

    /// Sets lane completion percentage directly (`0.0..=100.0`) and updates EWMA ETA.
    pub fn set_percent(&self, percent: f64) {
        self.set_percent_at(percent, Instant::now());
    }

    /// Deterministic timestamp variant of [`LaneHandle::set_percent`].
    pub fn set_percent_at(&self, percent: f64, now: Instant) {
        let clamped = if percent.is_finite() {
            percent.clamp(0.0, 100.0)
        } else {
            return;
        };
        let state_changed = {
            let mut st = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            let Some(lane) = st.lanes.get_mut(&self.lane_id) else {
                return;
            };
            let prev_state = lane.state;
            lane.reset_failure();
            lane.clear_transfer();
            lane.percent = Some(round1(clamped));
            if let Some(d) = lane.eta_estimator.update_at(clamped, now) {
                lane.eta_seconds = Some(d.as_secs());
            }
            lane.state = BuildState::Normal;
            prev_state != lane.state
        };
        self.inner.emit(state_changed);
    }

    /// Updates secondary detail text for this lane (e.g. current compiler target or file).
    pub fn set_detail(&self, detail: impl Into<String>) {
        if let Ok(mut st) = self.inner.state.lock() {
            if let Some(lane) = st.lanes.get_mut(&self.lane_id) {
                let d = detail.into();
                lane.detail = if d.trim().is_empty() { None } else { Some(d) };
            }
        }
        self.inner.emit(false);
    }

    /// Associates a child process ID with this lane for per-lane resource telemetry.
    pub fn set_pid(&self, pid: u32) {
        if let Ok(mut st) = self.inner.state.lock() {
            if let Some(lane) = st.lanes.get_mut(&self.lane_id) {
                lane.pid = Some(pid);
            }
        }
        self.inner.emit(false);
    }

    /// Builder-style shorthand for [`LaneHandle::set_kind`].
    pub fn with_kind(self, kind: TransferKind) -> Self {
        self.set_kind(kind);
        self
    }

    /// Builder-style shorthand for [`LaneHandle::set_transfer_target`].
    pub fn with_transfer_target(self, target: impl Into<String>) -> Self {
        self.set_transfer_target(target);
        self
    }

    /// Builder-style shorthand for [`LaneHandle::set_ui_options`].
    pub fn with_ui_options(self, ui: UiOptions) -> Self {
        self.set_ui_options(ui);
        self
    }

    /// Sets the semantic kind (`Build`, `Upload`, or `Download`) for this lane.
    pub fn set_kind(&self, kind: TransferKind) {
        if let Ok(mut st) = self.inner.state.lock() {
            if let Some(lane) = st.lanes.get_mut(&self.lane_id) {
                lane.kind = Some(kind);
            }
        }
        self.inner.emit(false);
    }

    /// Sets an optional source/destination/file target label for this lane.
    pub fn set_transfer_target(&self, target: impl Into<String>) {
        if let Ok(mut st) = self.inner.state.lock() {
            if let Some(lane) = st.lanes.get_mut(&self.lane_id) {
                lane.transfer_target = transfer_label(target);
            }
        }
        self.inner.emit(false);
    }

    /// Sets structured AK Code UI display options for this lane.
    pub fn set_ui_options(&self, ui: UiOptions) {
        if let Ok(mut st) = self.inner.state.lock() {
            if let Some(lane) = st.lanes.get_mut(&self.lane_id) {
                lane.ui = (!ui.is_empty()).then_some(ui);
            }
        }
        self.inner.emit(false);
    }

    /// Explicitly sets the lane's [`BuildState`] and flushes immediately on transitions.
    pub fn set_state(&self, state: BuildState) {
        let changed = {
            let mut st = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            let Some(lane) = st.lanes.get_mut(&self.lane_id) else {
                return;
            };
            let prev = lane.state;
            if state != BuildState::Error {
                lane.reset_failure();
            }
            if state == BuildState::Indeterminate {
                lane.clear_transfer();
            }
            lane.state = state;
            if state == BuildState::Completed {
                lane.percent = Some(100.0);
                lane.eta_seconds = Some(0);
            }
            prev != state
        };
        self.inner.emit(changed);
    }

    /// Sets an explicit ETA override for this lane.
    pub fn set_eta(&self, eta: Duration) {
        if let Ok(mut st) = self.inner.state.lock() {
            if let Some(lane) = st.lanes.get_mut(&self.lane_id) {
                lane.explicit_eta = Some(eta);
                lane.eta_seconds = Some(eta.as_secs());
            }
        }
        self.inner.emit(false);
    }

    /// Apply one transfer sample using its direction label (`"Uploading"`, `"Downloading"`, or `"Syncing"`).
    /// Use an indeterminate state for the subsequent validation phase.
    pub fn set_transfer(&self, sample: &TransferProgress) {
        self.set_transfer_with_stage(sample.label, sample);
    }

    /// Apply one transfer sample with a custom trusted stage name (e.g. `"Uploading to GitHub"`).
    /// Populates structured byte counters (`current`/`total`/`unit: "B"`) when present on `sample`.
    pub fn set_transfer_with_stage(&self, stage: &str, sample: &TransferProgress) {
        let changed = {
            let mut st = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            let Some(lane) = st.lanes.get_mut(&self.lane_id) else {
                return;
            };
            let prev = lane.state;
            lane.reset_failure();
            if !lane.transferring {
                lane.eta_estimator = EtaEstimator::new();
                lane.transferring = true;
            }
            lane.kind = lane.kind.or_else(|| sample.kind());
            if let (Some(done), Some(total)) = (sample.bytes_transferred, sample.total_bytes) {
                lane.current = Some(done);
                lane.total = Some(total);
                lane.unit = Some("B".to_owned());
            } else {
                lane.current = None;
                lane.total = None;
                lane.unit = None;
            }
            lane.state = BuildState::Normal;
            lane.percent = Some(sample.percent.min(100).into());
            lane.detail =
                (stage != sample.label || sample.kind().is_none()).then(|| stage.to_owned());
            lane.rate = sample.bytes_per_second.map(|v| v as f64);
            lane.rate_unit = lane.rate.map(|_| "B/s".to_owned());
            lane.explicit_eta = sample.eta;
            lane.eta_seconds = sample.eta.map(|d| d.as_secs());
            prev != lane.state
        };
        self.inner.emit(changed);
    }

    /// Wraps any [`Read`] stream to automatically emit throttled upload byte counts, EWMA speed, and ETA.
    pub fn wrap_reader<R: Read>(
        &self,
        reader: R,
        total_bytes: u64,
        stage: impl Into<String>,
    ) -> crate::ProgressReader<R> {
        crate::ProgressReader::new(reader, self.clone(), total_bytes, stage)
    }

    /// Wraps any [`Write`] stream to automatically emit throttled download/write byte counts, EWMA speed, and ETA.
    pub fn wrap_writer<W: Write>(
        &self,
        writer: W,
        total_bytes: u64,
        stage: impl Into<String>,
    ) -> crate::ProgressWriter<W> {
        crate::ProgressWriter::new(writer, self.clone(), total_bytes, stage)
    }

    /// Parses one line of subprocess output (`curl`, `git`, `ninja`, `cmake`, Soong, OSC 9;4)
    /// and applies any extracted progress, detail, or ETA to this lane.
    pub fn feed_line(&self, line: &str) -> bool {
        let Some(parsed) = parse_progress_line(line) else {
            return false;
        };
        if let Some(transfer) = parsed.transfer() {
            self.set_transfer(&transfer);
            return true;
        }
        let now = Instant::now();
        let state_changed = {
            let mut st = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            let Some(lane) = st.lanes.get_mut(&self.lane_id) else {
                return false;
            };
            let prev = lane.state;
            if parsed.state.to_build_state() != BuildState::Error {
                lane.reset_failure();
            }
            lane.clear_transfer();
            if let Some(detail) = parsed.detail.or(parsed.label) {
                lane.detail = Some(detail);
            }
            if let Some(eta) = parsed.eta {
                lane.explicit_eta = Some(eta);
                lane.eta_seconds = Some(eta.as_secs());
            }
            lane.state = parsed.state.to_build_state();
            if let Some(pct) = parsed.percent {
                let f = pct as f64;
                lane.percent = Some(f);
                if let Some(d) = lane.eta_estimator.update_at(f, now) {
                    if lane.explicit_eta.is_none() {
                        lane.eta_seconds = Some(d.as_secs());
                    }
                }
            }
            prev != lane.state
        };
        self.inner.emit(state_changed);
        true
    }

    /// Retry a failed lane in the current build. Resets the previous worker's
    /// counters, PID and estimates without changing sibling lanes.
    pub fn retry(&self, detail: impl Into<String>) -> bool {
        self.resolve_failure(detail.into(), BuildState::Normal)
    }

    /// Confirm a failed step succeeded externally, without rerunning it.
    pub fn recover(&self, detail: impl Into<String>) -> bool {
        self.resolve_failure(detail.into(), BuildState::Completed)
    }

    fn resolve_failure(&self, detail: String, state: BuildState) -> bool {
        {
            let mut st = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
            if st.finished {
                return false;
            }
            let Some(lane) = st.lanes.get_mut(&self.lane_id) else {
                return false;
            };
            if lane.state != BuildState::Error {
                return false;
            }
            lane.reset_failure();
            lane.detail = Some(if detail.trim().is_empty() {
                if state == BuildState::Completed {
                    "Recovered"
                } else {
                    "Retrying"
                }
                .to_owned()
            } else {
                detail
            });
            lane.state = state;
            lane.percent = Some(if state == BuildState::Completed {
                100.0
            } else {
                0.0
            });
        }
        self.inner.emit(true);
        true
    }

    /// Marks this lane completed (`100%`, `state = "completed"`) and flushes immediately.
    pub fn finish(&self) {
        self.set_state(BuildState::Completed);
    }

    /// Marks this lane failed with `reason` (`state = "error"`) and flushes immediately.
    pub fn fail(&self, reason: impl Into<String>) {
        if let Ok(mut st) = self.inner.state.lock() {
            if let Some(lane) = st.lanes.get_mut(&self.lane_id) {
                lane.detail = Some(reason.into());
                lane.state = BuildState::Error;
            }
        }
        self.inner.emit(true);
    }

    /// Marks this lane paused (`state = "paused"`) and flushes immediately.
    pub fn pause(&self) {
        self.set_state(BuildState::Paused);
    }

    /// Returns a point-in-time snapshot of this lane's [`LanePayload`].
    pub fn snapshot(&self) -> Option<LanePayload> {
        let st = self.inner.state.lock().unwrap_or_else(|e| e.into_inner());
        st.lanes
            .get(&self.lane_id)
            .map(|l| l.to_payload(Instant::now()))
    }
}

/// Independent single-lane upsert reporter for child worker processes posting to a shared build `id`.
///
/// Emits top-level `laneId` + `laneLabel` payloads so AK Code merges sibling worker lanes safely.
pub struct LaneUpsertReporter {
    build_id: String,
    group_id: Option<String>,
    build_label: String,
    lane_id: String,
    lane_label: String,
    detail: Option<String>,
    percent: Option<f64>,
    state: BuildState,
    current: Option<u64>,
    total: Option<u64>,
    unit: Option<String>,
    rate: Option<f64>,
    rate_unit: Option<String>,
    eta_seconds: Option<u64>,
    pid: Option<u32>,
    kind: Option<TransferKind>,
    transfer_target: Option<String>,
    ui: Option<UiOptions>,
    thread_id: Option<String>,
    terminal_id: Option<String>,
    transport: TransportMode,
    http: Option<HttpReporter>,
    eta_estimator: EtaEstimator,
    rate_estimator: RateEstimator,
    #[cfg(feature = "resources")]
    sampler: ProcessTreeSampler,
    #[cfg(feature = "resources")]
    resources: Option<ResourceMetrics>,
    finished: bool,
}

impl LaneUpsertReporter {
    /// Creates a new single-lane upsert reporter targeting `build_id`.
    pub fn new(
        build_id: impl Into<String>,
        build_label: impl Into<String>,
        lane_id: impl Into<String>,
        lane_label: impl Into<String>,
    ) -> Self {
        let env = EnvConfig::from_env();
        let raw_id = build_id.into();
        let resolved_id = if raw_id.trim().is_empty() {
            env.build_id
                .clone()
                .unwrap_or_else(|| format!("build-{}", std::process::id()))
        } else {
            raw_id
        };
        let transport = if env.disabled {
            TransportMode::Off
        } else {
            TransportMode::Auto
        };
        let http = if matches!(transport, TransportMode::Auto | TransportMode::HttpOnly) {
            HttpTarget::from_config(&env).map(HttpReporter::spawn_v2)
        } else {
            None
        };
        Self {
            build_id: resolved_id,
            group_id: env.group_id,
            build_label: build_label.into(),
            lane_id: lane_id.into(),
            lane_label: lane_label.into(),
            detail: None,
            percent: None,
            state: BuildState::Normal,
            current: None,
            total: None,
            unit: None,
            rate: None,
            rate_unit: None,
            eta_seconds: None,
            pid: Some(std::process::id()),
            kind: None,
            transfer_target: None,
            ui: None,
            thread_id: env.thread_id,
            terminal_id: env.terminal_id,
            transport,
            http,
            eta_estimator: EtaEstimator::new(),
            rate_estimator: RateEstimator::new(),
            #[cfg(feature = "resources")]
            sampler: ProcessTreeSampler::new(),
            #[cfg(feature = "resources")]
            resources: None,
            finished: false,
        }
    }

    pub fn group_id(mut self, group_id: impl Into<String>) -> Self {
        let g = group_id.into();
        self.group_id = if g.trim().is_empty() { None } else { Some(g) };
        self
    }

    pub fn pid(mut self, pid: u32) -> Self {
        self.pid = Some(pid);
        self
    }

    /// Sets the semantic kind (`Build`, `Upload`, or `Download`) for this lane upsert.
    pub fn with_kind(mut self, kind: TransferKind) -> Self {
        self.kind = Some(kind);
        self
    }

    /// Sets an optional source/destination/file target label for this lane upsert.
    pub fn with_transfer_target(mut self, target: impl Into<String>) -> Self {
        self.transfer_target = transfer_label(target);
        self
    }

    /// Sets structured AK Code UI display options for this lane upsert.
    pub fn with_ui_options(mut self, ui: UiOptions) -> Self {
        self.ui = (!ui.is_empty()).then_some(ui);
        self
    }

    /// Updates the semantic kind on an existing single-lane reporter.
    pub fn set_kind(&mut self, kind: TransferKind) {
        self.kind = Some(kind);
        self.emit(false);
    }

    /// Updates the optional transfer target label on an existing single-lane reporter.
    pub fn set_transfer_target(&mut self, target: impl Into<String>) {
        self.transfer_target = transfer_label(target);
        self.emit(false);
    }

    /// Updates structured AK Code UI display options on an existing single-lane reporter.
    pub fn set_ui_options(&mut self, ui: UiOptions) {
        self.ui = (!ui.is_empty()).then_some(ui);
        self.emit(false);
    }

    /// Applies one transfer sample using its direction label (`"Uploading"`, `"Downloading"`, or `"Syncing"`).
    pub fn set_transfer(&mut self, sample: &TransferProgress) {
        self.set_transfer_with_stage(sample.label, sample);
    }

    /// Applies one transfer sample with a custom trusted stage label.
    pub fn set_transfer_with_stage(&mut self, stage: &str, sample: &TransferProgress) {
        self.kind = self.kind.or_else(|| sample.kind());
        if let (Some(done), Some(total)) = (sample.bytes_transferred, sample.total_bytes) {
            self.current = Some(done);
            self.total = Some(total);
            self.unit = Some("B".to_owned());
        } else {
            self.current = None;
            self.total = None;
            self.unit = None;
        }
        self.state = BuildState::Normal;
        self.percent = Some(sample.percent.min(100).into());
        self.detail = (stage != sample.label || sample.kind().is_none()).then(|| stage.to_owned());
        self.rate = sample.bytes_per_second.map(|v| v as f64);
        self.rate_unit = self.rate.map(|_| "B/s".to_owned());
        self.eta_seconds = sample.eta.map(|d| d.as_secs());
        self.emit(false);
    }

    pub fn with_transport(mut self, mode: TransportMode) -> Self {
        self.transport = mode;
        if matches!(mode, TransportMode::Off | TransportMode::OscOnly) {
            self.http = None;
        }
        self
    }

    pub fn with_http_url(mut self, url: &str, token: Option<String>) -> Self {
        self.http = HttpTarget::parse_loopback(url, token).map(HttpReporter::spawn_v2);
        self
    }

    pub fn set_detail(&mut self, detail: impl Into<String>) {
        let d = detail.into();
        self.detail = if d.trim().is_empty() { None } else { Some(d) };
        self.emit(false);
    }

    pub fn set_progress(&mut self, current: u64, total: u64, unit: impl Into<String>) {
        let now = Instant::now();
        let u = unit.into();
        self.current = Some(current);
        self.total = Some(total);
        if !u.trim().is_empty() {
            self.rate_unit = Some(format!("{u}/s"));
            self.unit = Some(u);
        }
        if total > 0 {
            let pct = ((current.min(total) as f64) / (total as f64)) * 100.0;
            self.percent = Some(round1(pct));
            let _ = self.eta_estimator.update_at(pct, now);
        }
        let (rate, eta) = self.rate_estimator.update_at(current, total, now);
        self.rate = rate.map(round1);
        self.eta_seconds = eta
            .or_else(|| self.eta_estimator.estimate_at(now))
            .map(|d| d.as_secs());
        self.state = BuildState::Normal;
        self.emit(false);
    }

    #[cfg(feature = "resources")]
    pub fn sample_resources(&mut self) {
        if let Some(pid) = self.pid {
            self.resources = self.sampler.sample_pid(pid);
        }
    }

    pub fn snapshot(&self) -> SingleLanePayload {
        SingleLanePayload {
            id: self.build_id.clone(),
            group_id: self.group_id.clone(),
            label: self.build_label.clone(),
            lane_id: self.lane_id.clone(),
            lane_label: self.lane_label.clone(),
            detail: self.detail.clone(),
            percent: self.percent,
            state: self.state,
            current: self.current,
            total: self.total,
            unit: self.unit.clone(),
            rate: self.rate,
            rate_unit: self.rate_unit.clone(),
            eta_seconds: self.eta_seconds,
            pid: self.pid,
            kind: self.kind,
            transfer_target: self.transfer_target.clone(),
            ui: self.ui,
            thread_id: self.thread_id.clone(),
            terminal_id: self.terminal_id.clone(),
            #[cfg(feature = "resources")]
            resources: self.resources.clone(),
        }
    }

    pub fn finish(mut self) {
        self.state = BuildState::Completed;
        self.percent = Some(100.0);
        self.eta_seconds = Some(0);
        self.finished = true;
        let payload = self.snapshot();
        if let Some(mut http) = self.http.take() {
            http.finish_json(Some(http.lane_json(payload)));
        }
    }

    pub fn fail(mut self, reason: impl Into<String>) {
        self.detail = Some(reason.into());
        self.state = BuildState::Error;
        self.finished = true;
        let payload = self.snapshot();
        if let Some(mut http) = self.http.take() {
            http.finish_json(Some(http.lane_json(payload)));
        }
    }

    fn emit(&self, immediate: bool) {
        if self.transport == TransportMode::Off {
            return;
        }
        if matches!(
            self.transport,
            TransportMode::Auto | TransportMode::HttpOnly
        ) {
            if let Some(http) = &self.http {
                http.send_json(http.lane_json(self.snapshot()), immediate);
            }
        }
    }
}

impl Drop for LaneUpsertReporter {
    fn drop(&mut self) {
        if self.finished || self.transport == TransportMode::Off {
            return;
        }
        self.state = BuildState::Completed;
        self.finished = true;
        let payload = self.snapshot();
        if let Some(mut http) = self.http.take() {
            http.finish_json(Some(http.lane_json(payload)));
        }
    }
}

#[cfg(feature = "resources")]
fn sample_build_resources(
    inner: &BuildInner,
    build_sampler: &mut ProcessTreeSampler,
    lane_samplers: &mut HashMap<String, ProcessTreeSampler>,
) {
    let (build_pid, lane_pids): (Option<u32>, Vec<(String, u32)>) = {
        let st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
        let lp = st
            .lane_order
            .iter()
            .filter_map(|id| {
                st.lanes
                    .get(id)
                    .filter(|l| !l.state.is_terminal())
                    .and_then(|l| l.pid.map(|p| (id.clone(), p)))
            })
            .collect();
        (st.pid, lp)
    };

    let mut per_lane: Vec<(String, ResourceMetrics)> = Vec::new();
    let mut active_roots: Vec<u32> = Vec::new();
    for (id, pid) in &lane_pids {
        active_roots.push(*pid);
        let sampler = lane_samplers.entry(id.clone()).or_default();
        if let Some(m) = sampler.sample_pid(*pid) {
            per_lane.push((id.clone(), m));
        }
    }

    let aggregate = if !active_roots.is_empty() {
        build_sampler.sample_pids(&active_roots)
    } else if let Some(pid) = build_pid {
        build_sampler.sample_pid(pid)
    } else {
        None
    };

    let mut st = inner.state.lock().unwrap_or_else(|e| e.into_inner());
    for (id, m) in per_lane {
        if let Some(lane) = st.lanes.get_mut(&id) {
            lane.resources = Some(m);
        }
    }
    if let Some(mut agg) = aggregate {
        if agg.peak_memory_bytes > st.peak_memory_bytes {
            st.peak_memory_bytes = agg.peak_memory_bytes;
        } else {
            agg.peak_memory_bytes = st.peak_memory_bytes;
        }
        st.build_resources = Some(agg);
    }
}

/// Aggregate progress rollup computed across a build's lanes.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct RollupProgress {
    pub percent: Option<f64>,
    pub current: Option<u64>,
    pub total: Option<u64>,
    pub unit: Option<String>,
    pub rate: Option<f64>,
    pub rate_unit: Option<String>,
}

/// Computes aggregate progress across lanes.
///
/// - When all lanes with progress supply a positive `total`, weights percentage by `total`
///   (`sum(current.min(total)) / sum(total) * 100.0`).
/// - Otherwise computes the arithmetic mean of all lanes with a determinate `percent`.
pub fn rollup_progress(lanes: &[LanePayload]) -> RollupProgress {
    rollup_selected(lanes.iter())
}

fn rollup_selected<'a>(lanes: impl Iterator<Item = &'a LanePayload>) -> RollupProgress {
    let mut count = 0;
    let mut percent_sum = 0.0;
    let mut percent_count = 0;
    let mut byte_rates_only = true;
    let mut weighted_current: u128 = 0;
    let mut weighted_total: u128 = 0;
    let mut weighted_count = 0usize;
    let mut common_unit: Option<&str> = None;
    let mut unit_consistent = true;
    let mut total_rate: f64 = 0.0;
    let mut has_rate = false;

    for lane in lanes {
        count += 1;
        byte_rates_only &= lane.rate_unit.as_deref() == Some("B/s") || lane.state.is_terminal();
        let percent = if lane.state == BuildState::Completed {
            Some(100.0)
        } else {
            lane.percent.filter(|p| p.is_finite())
        };
        if let Some(value) = percent {
            percent_count += 1;
            percent_sum += value;
        }
        if let (Some(cur), Some(tot)) = (lane.current, lane.total) {
            if tot > 0 {
                let effective = if lane.state == BuildState::Completed {
                    tot
                } else {
                    cur.min(tot)
                };
                weighted_current = weighted_current.saturating_add(effective as u128);
                weighted_total = weighted_total.saturating_add(tot as u128);
                weighted_count += 1;
                if let Some(u) = lane.unit.as_deref() {
                    match common_unit {
                        None => common_unit = Some(u),
                        Some(prev) if prev != u => unit_consistent = false,
                        _ => {}
                    }
                }
            }
        }
        if lane.state.is_active() {
            if let Some(r) = lane.rate.filter(|r| r.is_finite() && *r > 0.0) {
                total_rate += r;
                has_rate = true;
            }
        }
    }

    let all_determinate_have_totals = weighted_count > 0 && weighted_count == count;
    let percent = if all_determinate_have_totals && weighted_total > 0 {
        Some(round1(
            ((weighted_current as f64) / (weighted_total as f64)) * 100.0,
        ))
    } else if percent_count > 0 {
        Some(round1(percent_sum / percent_count as f64))
    } else if weighted_total > 0 {
        Some(round1(
            ((weighted_current as f64) / (weighted_total as f64)) * 100.0,
        ))
    } else {
        None
    };

    let (agg_cur, agg_tot, agg_unit, agg_rate, agg_rate_unit) =
        if all_determinate_have_totals && unit_consistent {
            let u = common_unit.map(str::to_string);
            let ru = u.as_ref().map(|s| format!("{s}/s"));
            (
                u64::try_from(weighted_current).ok(),
                u64::try_from(weighted_total).ok(),
                u,
                has_rate.then(|| round1(total_rate)),
                has_rate.then_some(ru).flatten(),
            )
        } else if byte_rates_only && has_rate {
            // Native meters supply a rate even without a byte total.
            (
                None,
                None,
                None,
                Some(round1(total_rate)),
                Some("B/s".to_owned()),
            )
        } else {
            (None, None, None, None, None)
        };

    RollupProgress {
        percent,
        current: agg_cur,
        total: agg_tot,
        unit: agg_unit,
        rate: agg_rate,
        rate_unit: agg_rate_unit,
    }
}

fn rollup_kind(lanes: &[LanePayload]) -> Option<TransferKind> {
    let kind = lanes.first()?.kind?;
    lanes
        .iter()
        .all(|lane| lane.kind == Some(kind))
        .then_some(kind)
}

/// Computes overall build [`BuildState`] from its lanes.
pub fn rollup_state(lanes: &[LanePayload]) -> BuildState {
    if lanes.is_empty() {
        return BuildState::Normal;
    }
    if lanes.iter().any(|l| l.state == BuildState::Error) {
        return BuildState::Error;
    }
    if lanes.iter().all(|l| l.state == BuildState::Completed) {
        return BuildState::Completed;
    }
    if lanes.iter().any(|l| l.state == BuildState::Normal) {
        return BuildState::Normal;
    }
    if lanes.iter().any(|l| l.state == BuildState::Indeterminate) {
        return BuildState::Indeterminate;
    }
    if lanes.iter().any(|l| l.state == BuildState::Paused) {
        return BuildState::Paused;
    }
    BuildState::Normal
}

/// Computes overall build ETA as the maximum ETA across all active (non-terminal) lanes.
pub fn rollup_eta(lanes: &[LanePayload]) -> Option<u64> {
    lanes
        .iter()
        .filter(|l| l.state.is_active())
        .filter_map(|l| l.eta_seconds)
        .max()
}

fn rollup_detail(lanes: &[LanePayload]) -> Option<String> {
    if let [lane] = lanes {
        if lane.state.is_active()
            && lane.rate_unit.as_deref() == Some("B/s")
            && lane.detail.is_some()
        {
            return lane.detail.clone();
        }
    }
    if lanes.is_empty() {
        return None;
    }
    let active = lanes.iter().filter(|l| l.state.is_active()).count();
    let done = lanes
        .iter()
        .filter(|l| l.state == BuildState::Completed)
        .count();
    let failed = lanes
        .iter()
        .filter(|l| l.state == BuildState::Error)
        .count();
    if failed > 0 {
        let first = lanes.iter().find(|l| l.state == BuildState::Error)?;
        let failure = if failed == 1 {
            format!("{} failed", first.label)
        } else {
            format!("{failed} lanes failed")
        };
        Some(format!("{failure} · {done}/{} complete", lanes.len()))
    } else if active == 0 && done == lanes.len() {
        Some(format!("{done}/{} lanes complete", lanes.len()))
    } else if done > 0 {
        Some(format!("{active} active · {done}/{} done", lanes.len()))
    } else {
        Some(format!(
            "{active} lane{} active",
            if active == 1 { "" } else { "s" }
        ))
    }
}

fn round1(v: f64) -> f64 {
    if !v.is_finite() {
        0.0
    } else {
        (v * 10.0).round() / 10.0
    }
}

/// Optional bridge mirroring an [`indicatif::MultiProgress`] and its bars into a [`BuildReporter`].
#[cfg(feature = "indicatif")]
pub struct IndicatifMultiBridge {
    multi: indicatif::MultiProgress,
    reporter: BuildReporter,
}

#[cfg(feature = "indicatif")]
impl IndicatifMultiBridge {
    /// Wraps an existing [`indicatif::MultiProgress`] with a [`BuildReporter`].
    pub fn new(multi: indicatif::MultiProgress, reporter: BuildReporter) -> Self {
        Self { multi, reporter }
    }

    /// Accesses the underlying [`indicatif::MultiProgress`].
    pub fn multi(&self) -> &indicatif::MultiProgress {
        &self.multi
    }

    /// Accesses the underlying [`BuildReporter`].
    pub fn reporter(&self) -> &BuildReporter {
        &self.reporter
    }

    /// Registers a bar on the [`indicatif::MultiProgress`] and binds it to a [`LaneHandle`].
    pub fn add_lane(
        &self,
        lane_id: impl Into<String>,
        label: impl Into<String>,
        unit: impl Into<String>,
        bar: indicatif::ProgressBar,
    ) -> IndicatifLaneBridge {
        let bar = self.multi.add(bar);
        let lane = self.reporter.lane(lane_id, label);
        IndicatifLaneBridge {
            bar,
            lane,
            unit: unit.into(),
        }
    }

    /// Finishes the build reporter cleanly.
    pub fn finish(self) {
        self.reporter.finish();
    }
}

/// Paired [`indicatif::ProgressBar`] + [`LaneHandle`] produced by [`IndicatifMultiBridge::add_lane`].
#[cfg(feature = "indicatif")]
pub struct IndicatifLaneBridge {
    bar: indicatif::ProgressBar,
    lane: LaneHandle,
    unit: String,
}

#[cfg(feature = "indicatif")]
impl IndicatifLaneBridge {
    /// Accesses the underlying [`indicatif::ProgressBar`].
    pub fn bar(&self) -> &indicatif::ProgressBar {
        &self.bar
    }

    /// Accesses the underlying [`LaneHandle`].
    pub fn lane(&self) -> &LaneHandle {
        &self.lane
    }

    /// Syncs the bar's current position, length, message, and ETA into AK Code.
    pub fn sync(&self) {
        let msg = self.bar.message();
        if !msg.is_empty() {
            self.lane.set_detail(msg);
        }
        let eta = self.bar.eta();
        if !eta.is_zero() {
            self.lane.set_eta(eta);
        }
        if let Some(len) = self.bar.length() {
            self.lane
                .set_progress(self.bar.position(), len, self.unit.clone());
        } else {
            self.lane.set_state(BuildState::Indeterminate);
        }
    }

    /// Marks both the `indicatif` bar and the AK Code lane finished.
    pub fn finish(&self) {
        self.bar.finish();
        self.lane.finish();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Read;
    use std::net::TcpListener;

    #[test]
    fn retry_and_recovery_keep_siblings_and_clear_failed_attempt_data() {
        let build = BuildReporter::new("release", "Release").with_transport(TransportMode::Off);
        let linux = build.lane("linux", "Linux");
        let mac = build.lane("mac", "Mac");
        linux.finish();
        mac.set_progress(4, 5, "steps");
        mac.set_pid(77);
        mac.set_eta(Duration::from_secs(42));
        mac.fail("Timeout");
        assert_eq!(
            build.snapshot().detail.as_deref(),
            Some("Mac failed · 1/2 complete")
        );
        assert!(mac.retry("Checking submission"));
        assert!(!mac.retry("Duplicate"));
        let snap = build.snapshot();
        assert_eq!(snap.state, BuildState::Normal);
        assert_eq!(snap.percent, Some(50.0));
        assert_eq!(snap.lanes[0].state, BuildState::Completed);
        let row = &snap.lanes[1];
        assert_eq!(row.detail.as_deref(), Some("Checking submission"));
        assert_eq!((row.pid, row.current, row.eta_seconds), (None, None, None));
        mac.fail("Connection lost");
        assert!(mac.recover("Accepted"));
        assert!(!mac.recover("Duplicate"));
        let done = build.snapshot();
        assert_eq!(done.state, BuildState::Completed);
        assert_eq!(done.percent, Some(100.0));
        assert!(!done.to_json().contains("Connection lost"));
        assert!(done.to_json().contains("Accepted"));
    }

    #[test]
    fn explicit_finish_does_not_hide_failed_lanes() {
        let build = BuildReporter::new("release", "Release").with_transport(TransportMode::Off);
        let mac = build.lane("mac", "Mac");
        let other = build.lane("other", "Sibling");
        mac.fail("Timeout");
        build.finish();
        assert_eq!(other.snapshot().unwrap().state, BuildState::Completed);
        assert_eq!(build.snapshot().state, BuildState::Error);
        assert!(!mac.retry("Too late"));
    }

    #[test]
    fn rollup_weights_by_total_and_takes_max_active_eta() {
        let build = BuildReporter::new("b1", "Test Build").with_transport(TransportMode::Off);
        let k = build.lane("kernel", "Kernel");
        let s = build.lane("system", "System");
        let t0 = Instant::now();
        k.set_progress_at(0, 100, "objs", t0);
        s.set_progress_at(0, 300, "objs", t0);
        // kernel: 50/100 (50%), system: 150/300 (50%) -> weighted 200/400 = 50.0%
        k.set_progress_at(50, 100, "objs", t0 + Duration::from_secs(5));
        s.set_progress_at(150, 300, "objs", t0 + Duration::from_secs(10));
        k.set_eta(Duration::from_secs(12));
        s.set_eta(Duration::from_secs(48));

        let snap = build.snapshot();
        assert_eq!(snap.percent, Some(50.0));
        assert_eq!(snap.current, Some(200));
        assert_eq!(snap.total, Some(400));
        assert_eq!(snap.unit.as_deref(), Some("objs"));
        assert_eq!(snap.eta_seconds, Some(48));
        assert_eq!(snap.state, BuildState::Normal);

        // Once system finishes, only kernel's active ETA (12s) remains and weighted = 350/400 = 87.5%.
        s.finish();
        let snap2 = build.snapshot();
        assert_eq!(snap2.percent, Some(87.5));
        assert_eq!(snap2.eta_seconds, Some(12));
        assert_eq!(snap2.state, BuildState::Normal);

        k.finish();
        let snap3 = build.snapshot();
        assert_eq!(snap3.percent, Some(100.0));
        assert_eq!(snap3.state, BuildState::Completed);
        assert_eq!(snap3.eta_seconds, Some(0));
    }

    #[test]
    fn transfer_speed_updates_without_increment_and_clears_on_verification() {
        let build = BuildReporter::new("rates", "Transfers").with_transport(TransportMode::Off);
        let upload = build.lane("up", "Upload");
        upload.set_progress(50, 100, "files");
        assert!(upload.feed_line("5,555B  30%  2MiB/s  0:04:12"));
        let snap = build.snapshot();
        assert_eq!(snap.percent, Some(30.0));
        assert_eq!(snap.total, None);
        assert_eq!(snap.rate, Some(2097152.0));
        assert_eq!(snap.detail.as_deref(), Some("Syncing"));
        assert_eq!(snap.rate_unit.as_deref(), Some("B/s"));
        assert_eq!(snap.eta_seconds, Some(252));
        assert!(upload.feed_line("6,666B  30%  1MiB/s  0:08:24"));
        assert_eq!(build.snapshot().rate, Some(1048576.0));
        assert!(upload.feed_line("1.4GiB  32%  123kB/s  0:38:40"));
        assert_eq!(build.snapshot().rate, Some(125952.0));
        assert!(upload.feed_line("9,999B  100%  1MiB/s  0:08:24 (xfr#1, to-chk=0/2)"));
        assert_eq!(build.snapshot().state, BuildState::Normal);
        assert_eq!(build.snapshot().eta_seconds, None);
        upload.set_state(BuildState::Indeterminate);
        let snap = build.snapshot();
        assert_eq!(snap.state, BuildState::Indeterminate);
        assert!(snap.rate.is_none() && snap.percent.is_none() && snap.eta_seconds.is_none());
        assert!(snap.lanes[0].detail.is_none());
    }

    #[test]
    fn removing_the_last_owned_lane_emits_an_explicit_empty_snapshot() {
        let build = BuildReporter::new("job", "Release").with_transport(TransportMode::Off);
        let old = build.lane("upload", "Upload");
        let other = build.lane("check", "Check");
        assert!(build.remove_lane("upload"));
        assert!(!build.remove_lane("upload"));
        old.set_percent(30.0);
        assert_eq!(build.snapshot().lanes.len(), 1);
        assert!(other.snapshot().is_some());
        assert!(build.remove_lane("check"));
        assert!(build.snapshot().to_json().contains(r#""lanes":[]"#));
        build.cancel();
        build.finish();
        assert_eq!(build.snapshot().state, BuildState::Error);
        assert_eq!(build.snapshot().detail.as_deref(), Some("Cancelled"));
    }

    #[test]
    fn rollup_averages_percent_when_lanes_lack_totals() {
        let build = BuildReporter::new("b2", "Mixed Build").with_transport(TransportMode::Off);
        let a = build.lane("a", "Lane A");
        let b = build.lane("b", "Lane B");
        a.set_percent(20.0);
        b.set_percent(80.0);
        let snap = build.snapshot();
        assert_eq!(snap.percent, Some(50.0));
        assert_eq!(snap.current, None);
        assert_eq!(snap.total, None);
    }

    #[test]
    fn posts_multi_lane_build_payload_to_mock_http_server() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let mut received = Vec::new();
            // Accept up to 8 requests until build completes.
            for _ in 0..8 {
                let (mut stream, _) = listener.accept().unwrap();
                let mut buf = String::new();
                let _ = stream.read_to_string(&mut buf);
                let is_done = buf.contains("\"state\":\"completed\"");
                received.push(buf);
                if is_done {
                    break;
                }
            }
            received
        });

        let build = BuildReporter::new("build-android-rom-1", "oneios-tool · Android ROM")
            .group_id("android-rom")
            .with_transport(TransportMode::HttpOnly)
            .with_http_url(
                &format!("http://127.0.0.1:{port}/api/progress"),
                Some("tok-v2".into()),
            );

        let kernel = build.lane("kernel", "Kernel (GKI)");
        kernel.set_pid(std::process::id());
        kernel.set_detail("clang drivers/gpu/drm/...");
        kernel.set_progress(2200, 2500, "objs");
        #[cfg(feature = "resources")]
        build.sample_resources_now();
        build.finish();

        let requests = server.join().unwrap();
        let last = requests.last().expect("at least one HTTP POST");
        assert!(last.contains("POST /api/progress HTTP/1.1"));
        assert!(last.contains("Authorization: Bearer tok-v2"));
        assert!(last.contains("\"id\":\"build-android-rom-1\""));
        assert!(last.contains("\"groupId\":\"android-rom\""));
        assert!(last.contains("\"lanes\":["));
        assert!(last.contains("\"id\":\"kernel\""));
        assert!(last.contains("\"state\":\"completed\""));
        #[cfg(feature = "resources")]
        assert!(last.contains("\"memoryBytes\":"));
    }

    #[test]
    fn posts_single_lane_upsert_to_mock_http_server() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let server = std::thread::spawn(move || {
            let mut received = Vec::new();
            for _ in 0..8 {
                let (mut stream, _) = listener.accept().unwrap();
                let mut buf = String::new();
                let _ = stream.read_to_string(&mut buf);
                let is_done = buf.contains("\"state\":\"completed\"");
                received.push(buf);
                if is_done {
                    break;
                }
            }
            received
        });

        let mut worker = LaneUpsertReporter::new(
            "build-android-rom-1",
            "oneios-tool · Android ROM",
            "vendor",
            "Vendor HALs",
        )
        .group_id("android-rom")
        .with_transport(TransportMode::HttpOnly)
        .with_http_url(
            &format!("http://127.0.0.1:{port}/api/progress"),
            Some("tok-lane".into()),
        );
        worker.set_detail("ninja vendor/qcom");
        #[cfg(feature = "resources")]
        worker.sample_resources();
        worker.finish();

        let requests = server.join().unwrap();
        let raw = requests.last().expect("at least one HTTP POST");
        assert!(raw.contains("Authorization: Bearer tok-lane"));
        assert!(raw.contains("\"laneId\":\"vendor\""));
        assert!(raw.contains("\"laneLabel\":\"Vendor HALs\""));
        assert!(raw.contains("\"state\":\"completed\""));
        #[cfg(feature = "resources")]
        assert!(raw.contains("\"processCount\":"));
    }

    #[test]
    fn rolls_up_transfer_kind_and_preserves_ui_options_across_retries() {
        let build = BuildReporter::new("release-up", "Release Artifacts")
            .with_transfer_target("GitHub Release")
            .with_ui_options(UiOptions::detailed_transfer())
            .with_transport(TransportMode::Off);
        let dmg = build
            .lane("dmg", "AK-Code.dmg")
            .with_kind(TransferKind::Upload)
            .with_transfer_target("releases/v0.4.0/AK-Code.dmg")
            .with_ui_options(UiOptions::transfer().show_eta(false));
        let snap = build.snapshot();
        assert_eq!(snap.kind, Some(TransferKind::Upload));
        assert_eq!(snap.transfer_target.as_deref(), Some("GitHub Release"));
        assert_eq!(snap.ui, Some(UiOptions::detailed_transfer()));
        assert_eq!(snap.lanes[0].kind, Some(TransferKind::Upload));
        assert_eq!(
            snap.lanes[0].transfer_target.as_deref(),
            Some("releases/v0.4.0/AK-Code.dmg")
        );
        assert_eq!(
            snap.lanes[0].ui,
            Some(UiOptions::transfer().show_eta(false))
        );

        dmg.fail("Reset by peer");
        assert!(dmg.retry("Retrying"));
        let retried = dmg.snapshot().unwrap();
        assert_eq!(retried.kind, Some(TransferKind::Upload));
        assert_eq!(
            retried.transfer_target.as_deref(),
            Some("releases/v0.4.0/AK-Code.dmg")
        );
        assert_eq!(retried.ui, Some(UiOptions::transfer().show_eta(false)));

        let download = build.download_batch(1, 10);
        let _file = download.start_file("download", "Archive", 10);
        assert_eq!(
            build.snapshot().kind,
            None,
            "mixed directions belong on individual lanes"
        );

        let mut worker = LaneUpsertReporter::new("dl-job", "Firmware", "img", "firmware.img")
            .with_kind(TransferKind::Download)
            .with_transfer_target("https://mirror.example/firmware.img")
            .with_ui_options(UiOptions::compact_transfer())
            .with_transport(TransportMode::Off);
        worker.set_transfer(
            &TransferProgress::new("Downloading", 50)
                .with_bytes(512, 1024)
                .with_rate(128),
        );
        let lane_json = worker.snapshot().to_json();
        assert!(lane_json.contains("\"kind\":\"download\""));
        assert!(worker.snapshot().detail.is_none());
        assert!(lane_json.contains("\"transferTarget\":\"https://mirror.example/firmware.img\""));
        assert!(lane_json.contains("\"presentation\":\"compact\""));
    }
}
