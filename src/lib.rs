//! Zero-dependency progress, multi-lane ETA, and process-tree resource telemetry reporter
//! for AK Code, T3 Code, Ghostty, and OSC 9;4 terminals.

pub mod build;
pub mod eta;
pub mod http;
pub mod osc;
pub mod parser;
#[cfg(feature = "resources")]
pub mod resources;
pub mod stages;
pub mod transfer;

use std::io::{self, Write};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

pub use build::{BuildReporter, LaneHandle, LaneUpsertReporter};
#[cfg(feature = "indicatif")]
pub use build::{IndicatifLaneBridge, IndicatifMultiBridge};
pub use eta::{format_eta, EtaEstimator, RateEstimator};
pub use http::{
    BuildPayload, EnvConfig, LanePayload, ProgressPayload, SingleLanePayload, TransferKind,
    UiOptions, UiPresentation,
};
pub use osc::{format_osc94, sanitize_osc_text, BuildState, ProgressState};
pub use parser::{
    parse_compact_duration, parse_progress_line, parse_transfer_line, ParsedProgress,
};
#[cfg(feature = "resources")]
pub use resources::{ProcessTreeSampler, ResourceMetrics};
pub use stages::StageProgress;
pub use transfer::{
    format_byte_rate, format_bytes, parse_byte_size, DownloadBatch, DownloadBatchSnapshot,
    DownloadFileHandle, ProgressReader, ProgressWriter, TransferFileHandle, TransferProgress,
    UploadBatch, UploadBatchSnapshot, UploadFileHandle,
};

/// Backwards-compatible alias for the v0.1 single-task [`Progress`] reporter.
pub type ProgressReporter = Progress;

static NEXT_ID: AtomicU64 = AtomicU64::new(1);

/// Controls how [`Progress`] and [`BuildReporter`] emit updates.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportMode {
    /// Emit OSC 9;4 to stderr and also POST to `T3CODE_PROGRESS_URL` / `AKCODE_PROGRESS_URL` if set.
    Auto,
    /// Emit OSC 9;4 to stderr only.
    OscOnly,
    /// POST to the selected local or remote progress endpoint only.
    HttpOnly,
    /// Disable all output (useful in tests or when `AKCODE_PROGRESS=0`).
    Off,
}

/// Live progress and ETA handle with automatic RAII cleanup on [`Drop`] (v0.1 single-task API).
pub struct Progress {
    id: String,
    label: String,
    detail: Option<String>,
    total: Option<u64>,
    current: u64,
    percent: Option<u8>,
    state: ProgressState,
    explicit_eta: Option<Duration>,
    estimator: EtaEstimator,
    transport: TransportMode,
    http: Option<http::HttpReporter>,
    last_osc_emit: Option<Instant>,
    last_osc_percent: Option<u8>,
    finished: bool,
}

impl Progress {
    /// Creates a new progress reporter with the given human-readable label.
    pub fn new(label: impl Into<String>) -> Self {
        let env = EnvConfig::from_env();
        let transport = if env.disabled {
            TransportMode::Off
        } else {
            TransportMode::Auto
        };
        let http = if matches!(transport, TransportMode::Auto | TransportMode::HttpOnly) {
            http::HttpTarget::from_config(&env).map(|t| http::HttpReporter::spawn(t, &env))
        } else {
            None
        };
        let seq = NEXT_ID.fetch_add(1, Ordering::Relaxed);
        let pid = std::process::id();
        Self {
            id: format!("rust-{pid}-{seq}"),
            label: label.into(),
            detail: None,
            total: None,
            current: 0,
            percent: None,
            state: ProgressState::Running,
            explicit_eta: None,
            estimator: EtaEstimator::new(),
            transport,
            http,
            last_osc_emit: None,
            last_osc_percent: None,
            finished: false,
        }
    }

    /// Sets a stable custom identifier for this progress task (for example `"oneios-build"`).
    pub fn with_id(mut self, id: impl Into<String>) -> Self {
        self.id = id.into();
        self
    }

    /// Sets the total item count so [`Progress::set`] and [`Progress::inc`] calculate percentage automatically.
    pub fn with_total(mut self, total: u64) -> Self {
        self.total = Some(total);
        self
    }

    /// Overrides the transport mode (for example [`TransportMode::OscOnly`] or [`TransportMode::Off`]).
    pub fn with_transport(mut self, mode: TransportMode) -> Self {
        self.transport = mode;
        if matches!(mode, TransportMode::Off | TransportMode::OscOnly) {
            self.http = None;
        }
        self
    }

    /// Current integer percentage (`0..=100`), if determinate.
    pub fn percent(&self) -> Option<u8> {
        self.percent
    }

    /// Current estimated time remaining (explicit override or EWMA estimate).
    pub fn eta(&self) -> Option<Duration> {
        self.explicit_eta
            .or_else(|| self.estimator.estimate_at(Instant::now()))
    }

    /// Updates the display label (e.g. current stage name).
    pub fn set_label(&mut self, label: impl Into<String>) {
        self.label = label.into();
    }

    /// Updates optional secondary detail (e.g. `"2.1 GB / 5.0 GB"` or `"18423/43820"`).
    pub fn set_detail(&mut self, detail: impl Into<String>) {
        let s = detail.into();
        self.detail = if s.trim().is_empty() { None } else { Some(s) };
    }

    /// Sets an explicit ETA override (clears automatic EWMA override when `None`).
    pub fn set_eta(&mut self, eta: Duration) {
        self.explicit_eta = Some(eta);
    }

    /// Clears any explicit ETA override so EWMA estimation resumes.
    pub fn clear_explicit_eta(&mut self) {
        self.explicit_eta = None;
    }

    /// Updates progress using absolute count against [`Progress::with_total`].
    pub fn set(&mut self, value: u64) {
        self.current = value;
        if let Some(total) = self.total {
            if total > 0 {
                let exact = ((value.min(total) as f64) / (total as f64)) * 100.0;
                self.estimator.update(exact);
                self.percent = Some(exact.round().clamp(0.0, 100.0) as u8);
            }
        }
        self.state = ProgressState::Running;
        self.emit(false);
    }

    /// Increments the current count by `delta`.
    pub fn inc(&mut self, delta: u64) {
        let next = self.current.saturating_add(delta);
        self.set(next);
    }

    /// Sets percentage directly (`0..=100`).
    pub fn set_percent(&mut self, percent: u8) {
        let clamped = percent.min(100);
        self.estimator.update(clamped as f64);
        self.percent = Some(clamped);
        self.state = ProgressState::Running;
        self.emit(false);
    }

    /// Updates both percent and stage label in one call.
    pub fn set_stage(&mut self, percent: u8, stage_label: impl Into<String>) {
        self.label = stage_label.into();
        self.set_percent(percent);
    }

    /// Switches to indeterminate / busy spinner state.
    pub fn set_indeterminate(&mut self, label: impl Into<String>) {
        self.label = label.into();
        self.percent = None;
        self.explicit_eta = None;
        self.state = ProgressState::Indeterminate;
        self.emit(true);
    }

    /// Switches to paused state (e.g. waiting for user input or device reconnect).
    pub fn set_paused(&mut self, reason: impl Into<String>) {
        self.detail = Some(reason.into());
        self.state = ProgressState::Paused;
        self.emit(true);
    }

    /// Parses one line of subprocess output (`curl`, `wget`, `git clone`, `ninja`, Android Soong, OSC 9;4)
    /// and updates this progress bar if progress info was found.
    pub fn feed_line(&mut self, line: &str) -> bool {
        let Some(parsed) = parse_progress_line(line) else {
            return false;
        };
        if let Some(label) = parsed.label {
            self.label = label;
        }
        if let Some(detail) = parsed.detail {
            self.detail = Some(detail);
        }
        if let Some(eta) = parsed.eta {
            self.explicit_eta = Some(eta);
        }
        self.state = parsed.state;
        if let Some(pct) = parsed.percent {
            self.estimator.update(pct as f64);
            self.percent = Some(pct);
        }
        self.emit(parsed.state != ProgressState::Running);
        true
    }

    /// Marks the task as failed (red error state) and stops reporting.
    pub fn fail(mut self, reason: impl Into<String>) {
        self.detail = Some(reason.into());
        self.state = ProgressState::Error;
        self.finished = true;
        let payload = self.build_payload();
        self.emit_osc(true);
        if let Some(http) = self.http.take() {
            http.finish(Some(payload));
        }
    }

    /// Marks the task as completed and clears the progress indicator cleanly.
    pub fn finish(mut self) {
        self.state = ProgressState::Clear;
        self.percent = Some(100);
        self.finished = true;
        let payload = self.build_payload();
        self.emit_osc(true);
        if let Some(http) = self.http.take() {
            http.finish(Some(payload));
        }
    }

    fn build_payload(&self) -> ProgressPayload {
        ProgressPayload {
            id: self.id.clone(),
            state: self.state,
            percent: self.percent,
            label: if self.label.is_empty() {
                None
            } else {
                Some(self.label.clone())
            },
            detail: self.detail.clone(),
            eta_seconds: self.eta().map(|d| d.as_secs()),
            elapsed_ms: self.estimator.elapsed().as_millis() as u64,
        }
    }

    fn emit(&mut self, force: bool) {
        if self.transport == TransportMode::Off {
            return;
        }
        self.emit_osc(force);
        if let Some(http) = &self.http {
            http.send(self.build_payload());
        }
    }

    fn emit_osc(&mut self, force: bool) {
        if !matches!(self.transport, TransportMode::Auto | TransportMode::OscOnly) {
            return;
        }
        let now = Instant::now();
        if !force {
            let pct_same = self.last_osc_percent == self.percent;
            let too_soon = self
                .last_osc_emit
                .map(|t| now.saturating_duration_since(t) < Duration::from_millis(120))
                .unwrap_or(false);
            if pct_same && too_soon {
                return;
            }
        }
        self.last_osc_emit = Some(now);
        self.last_osc_percent = self.percent;
        let seq = format_osc94(self.state, self.percent, Some(&self.label));
        let mut stderr = io::stderr().lock();
        let _ = stderr.write_all(seq.as_bytes());
        let _ = stderr.flush();
    }
}

impl Drop for Progress {
    fn drop(&mut self) {
        if self.finished || self.transport == TransportMode::Off {
            return;
        }
        self.state = ProgressState::Clear;
        self.finished = true;
        let payload = self.build_payload();
        self.emit_osc(true);
        if let Some(http) = self.http.take() {
            http.finish(Some(payload));
        }
    }
}

/// Iterator adapter that reports progress automatically as items are consumed.
pub struct ProgressIter<I> {
    inner: I,
    progress: Progress,
}

impl<I: Iterator> Iterator for ProgressIter<I> {
    type Item = I::Item;

    fn next(&mut self) -> Option<Self::Item> {
        let item = self.inner.next();
        if item.is_some() {
            self.progress.inc(1);
        }
        item
    }
}

/// Extension trait adding `.with_ak_progress("Label")` to any [`ExactSizeIterator`].
pub trait ProgressIteratorExt: ExactSizeIterator + Sized {
    fn with_ak_progress(self, label: impl Into<String>) -> ProgressIter<Self> {
        let total = self.len() as u64;
        ProgressIter {
            inner: self,
            progress: Progress::new(label).with_total(total),
        }
    }
}

impl<I: ExactSizeIterator> ProgressIteratorExt for I {}

/// Optional bridge for mirroring an [`indicatif::ProgressBar`] into AK Code.
#[cfg(feature = "indicatif")]
pub struct IndicatifBridge {
    progress: Progress,
}

#[cfg(feature = "indicatif")]
impl IndicatifBridge {
    pub fn new(label: impl Into<String>, bar: &indicatif::ProgressBar) -> Self {
        let mut progress = Progress::new(label);
        if let Some(len) = bar.length() {
            progress = progress.with_total(len);
        }
        Self { progress }
    }

    pub fn sync(&mut self, bar: &indicatif::ProgressBar) {
        let msg = bar.message();
        if !msg.is_empty() {
            self.progress.set_detail(msg);
        }
        let eta = bar.eta();
        if !eta.is_zero() {
            self.progress.set_eta(eta);
        }
        if bar.length().is_some() {
            self.progress.set(bar.position());
        } else {
            self.progress.set_indeterminate(self.progress.label.clone());
        }
    }

    pub fn finish(self) {
        self.progress.finish();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tracks_percent_and_iterator_adapter() {
        let items: Vec<u32> = (0..10).collect();
        let mut iter = items.into_iter().with_ak_progress("Test");
        iter.progress = Progress::new("Test")
            .with_total(10)
            .with_transport(TransportMode::Off);
        let collected: Vec<u32> = iter.collect();
        assert_eq!(collected.len(), 10);
    }

    #[test]
    fn feeds_subprocess_lines_into_progress() {
        let mut p = Progress::new("ROM").with_transport(TransportMode::Off);
        assert!(p.feed_line("[ 68% 340/500 1m10s remaining] //system/core:init"));
        assert_eq!(p.percent(), Some(68));
        assert_eq!(p.eta(), Some(Duration::from_secs(70)));
        p.finish();
    }
}
