//! Numeric transfer measurements, streaming I/O adapters, and multi-file upload batch tracking.
use std::io::{self, Read, Write};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::{
    format_eta, BuildReporter, BuildState, EtaEstimator, LaneHandle, ParsedProgress, ProgressState,
    RateEstimator, TransferKind, UiOptions,
};

const STREAM_EMIT_INTERVAL: Duration = Duration::from_millis(200);
const STREAM_EMIT_BYTES: u64 = 256 * 1024;

/// A transfer sample. Rounded percentages never imply an exact byte total.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransferProgress {
    /// `"Uploading"`, `"Downloading"`, or `"Syncing"` for direction-neutral rsync output.
    pub label: &'static str,
    pub percent: u8,
    pub bytes_per_second: Option<u64>,
    pub eta: Option<Duration>,
    pub bytes_transferred: Option<u64>,
    pub total_bytes: Option<u64>,
}

impl ParsedProgress {
    /// Extract rate, byte counters, and time from a transfer without forwarding arbitrary CLI text.
    pub fn transfer(&self) -> Option<TransferProgress> {
        if self.state != ProgressState::Running {
            return None;
        }
        let label = match self.label.as_deref()? {
            "Syncing" => "Syncing",
            "Downloading" => "Downloading",
            "Uploading" => "Uploading",
            _ => return None,
        };
        let percent = self.percent?;
        let (bytes_transferred, total_bytes, bytes_per_second) = self
            .detail
            .as_deref()
            .map(parse_transfer_detail)
            .unwrap_or((None, None, None));
        Some(TransferProgress {
            label,
            percent,
            bytes_per_second,
            eta: self.eta.filter(|d| percent < 100 && !d.is_zero()),
            bytes_transferred,
            total_bytes,
        })
    }
}

impl TransferProgress {
    pub(crate) fn kind(&self) -> Option<TransferKind> {
        match self.label {
            "Uploading" => Some(TransferKind::Upload),
            "Downloading" => Some(TransferKind::Download),
            _ => None,
        }
    }

    /// Constructs a new transfer sample with a trusted direction label (`"Uploading"`, `"Downloading"`, or `"Syncing"`).
    pub fn new(label: &'static str, percent: u8) -> Self {
        Self {
            label,
            percent: percent.min(100),
            bytes_per_second: None,
            eta: None,
            bytes_transferred: None,
            total_bytes: None,
        }
    }

    /// Attaches measured throughput in bytes per second.
    pub fn with_rate(mut self, bytes_per_second: u64) -> Self {
        self.bytes_per_second = Some(bytes_per_second);
        self
    }

    /// Attaches an estimated remaining duration (cleared automatically at 100% or zero).
    pub fn with_eta(mut self, eta: Duration) -> Self {
        self.eta = (!eta.is_zero() && self.percent < 100).then_some(eta);
        self
    }

    /// Attaches exact transferred and total byte counts.
    pub fn with_bytes(mut self, transferred: u64, total: u64) -> Self {
        self.bytes_transferred = Some(if total == 0 {
            transferred
        } else {
            transferred.min(total)
        });
        self.total_bytes = Some(total);
        if total > 0 {
            self.percent = ((transferred.min(total) as f64 / total as f64) * 100.0)
                .round()
                .clamp(0.0, 100.0) as u8;
        }
        self
    }

    /// Keep byte progress, rate, and ETA visible on clients that only show build detail.
    /// The caller supplies the trusted stage name, e.g. `"Uploading to GitHub"`.
    pub fn detail(&self, stage: &str) -> String {
        let mut text = stage.to_owned();
        if let (Some(done), Some(total)) = (self.bytes_transferred, self.total_bytes) {
            text.push_str(" · ");
            text.push_str(&format_bytes(done));
            text.push_str(" / ");
            text.push_str(&format_bytes(total));
        }
        if let Some(rate) = self.bytes_per_second {
            text.push_str(" · ");
            text.push_str(&format_byte_rate(rate));
        }
        if let Some(eta) = self.eta {
            text.push_str(&format!(" · {} left", format_eta(eta)));
        }
        text
    }
}

/// Human-readable byte size in binary multiples (`B`, `KiB`, `MiB`, `GiB`, `TiB`).
pub fn format_bytes(bytes: u64) -> String {
    let mut value = bytes as f64;
    for unit in ["B", "KiB", "MiB", "GiB", "TiB"] {
        if value < 1024.0 || unit == "TiB" {
            return if unit == "B" {
                format!("{bytes} B")
            } else {
                format!("{value:.2} {unit}")
            };
        }
        value /= 1024.0;
    }
    unreachable!()
}

/// Human-readable throughput in binary multiples of bytes per second.
pub fn format_byte_rate(bytes_per_second: u64) -> String {
    let mut value = bytes_per_second as f64;
    for unit in ["B", "KiB", "MiB", "GiB", "TiB"] {
        if value < 1024.0 || unit == "TiB" {
            return if unit == "B" {
                format!("{bytes_per_second} B/s")
            } else {
                format!("{value:.2} {unit}/s")
            };
        }
        value /= 1024.0;
    }
    unreachable!()
}

/// Parses human-readable byte counts such as `512`, `1,234,567B`, `42.5M`, `1.2GiB`, or `256 KiB`.
pub fn parse_byte_size(raw: &str) -> Option<u64> {
    let compact: String = raw
        .trim()
        .chars()
        .filter(|c| !matches!(c, ',' | ' '))
        .collect();
    if compact.is_empty() {
        return None;
    }
    let end = compact
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(compact.len());
    let (value, suffix) = compact.split_at(end);
    if value.len() > 20 || !value.as_bytes().first()?.is_ascii_digit() {
        return None;
    }
    let scale = match suffix {
        "" | "B" | "b" => 0,
        "k" | "K" | "kB" | "KB" | "KiB" => 1,
        "m" | "M" | "mB" | "MB" | "MiB" => 2,
        "g" | "G" | "gB" | "GB" | "GiB" => 3,
        "t" | "T" | "tB" | "TB" | "TiB" => 4,
        _ => return None,
    };
    let bytes = value.parse::<f64>().ok()? * 1024f64.powi(scale);
    (bytes.is_finite() && bytes >= 0.0 && bytes < u64::MAX as f64).then(|| bytes.round() as u64)
}

// Native curl, wget, rsync, scp, rclone, and aws s3 meters abbreviate binary multiples (e.g. 1.5M).
pub(crate) fn byte_rate(raw: &str) -> Option<u64> {
    let raw = raw.strip_prefix("DL:").unwrap_or(raw);
    let raw = raw.strip_prefix("UL:").unwrap_or(raw);
    let raw = raw.strip_suffix("/s").unwrap_or(raw);
    let end = raw
        .find(|c: char| !c.is_ascii_digit() && c != '.')
        .unwrap_or(raw.len());
    let (value, suffix) = raw.split_at(end);
    if value.len() > 20 || !value.as_bytes().first()?.is_ascii_digit() {
        return None;
    }
    let scale = match suffix {
        "" | "B" => 0,
        "k" | "K" | "kB" | "KB" | "KiB" => 1,
        "M" | "MB" | "MiB" => 2,
        "G" | "GB" | "GiB" => 3,
        "T" | "TB" | "TiB" => 4,
        _ => return None,
    };
    let bytes = value.parse::<f64>().ok()? * 1024f64.powi(scale);
    (bytes < u64::MAX as f64).then(|| bytes.round() as u64)
}

fn parse_transfer_detail(raw: &str) -> (Option<u64>, Option<u64>, Option<u64>) {
    // Supports either a single rate token (`12.5MB/s`) or structured `done/total|rate` emitted by parsers.
    if let Some((sizes, rate_part)) = raw.split_once('|') {
        let (done, total) = sizes
            .split_once('/')
            .and_then(|(a, b)| Some((parse_byte_size(a)?, parse_byte_size(b)?)))
            .map(|(a, b)| (Some(a), Some(b)))
            .unwrap_or((None, None));
        let rate = (!rate_part.is_empty())
            .then(|| byte_rate(rate_part))
            .flatten();
        return (done, total, rate);
    }
    (None, None, byte_rate(raw))
}

struct StreamTracker {
    lane: LaneHandle,
    batch: Option<TransferFileHandle>,
    direction: &'static str,
    stage: String,
    total_bytes: u64,
    transferred: u64,
    rate_estimator: RateEstimator,
    eta_estimator: EtaEstimator,
    last_emit_at: Option<Instant>,
    last_emit_bytes: u64,
    min_interval: Duration,
    min_bytes: u64,
}

impl StreamTracker {
    fn new(
        lane: LaneHandle,
        direction: &'static str,
        stage: impl Into<String>,
        total_bytes: u64,
    ) -> Self {
        Self {
            lane,
            batch: None,
            direction,
            stage: stage.into(),
            total_bytes,
            transferred: 0,
            rate_estimator: RateEstimator::new(),
            eta_estimator: EtaEstimator::new(),
            last_emit_at: None,
            last_emit_bytes: 0,
            min_interval: STREAM_EMIT_INTERVAL,
            min_bytes: STREAM_EMIT_BYTES,
        }
    }

    fn set_offset(&mut self, offset: u64) {
        let clamped = if self.total_bytes > 0 {
            offset.min(self.total_bytes)
        } else {
            offset
        };
        self.transferred = clamped;
        self.last_emit_bytes = clamped;
        self.rate_estimator = RateEstimator::new();
        self.eta_estimator = EtaEstimator::new();
        if let Some(ref handle) = self.batch {
            handle.set_offset(clamped);
        } else {
            self.emit(Instant::now(), true);
        }
    }

    fn record(&mut self, delta: u64) {
        if delta == 0 {
            return;
        }
        self.transferred = self.transferred.saturating_add(delta);
        if self.total_bytes > 0 {
            self.transferred = self.transferred.min(self.total_bytes);
        }
        if let Some(ref handle) = self.batch {
            handle.set_bytes(self.transferred);
            return;
        }
        let now = Instant::now();
        let should_emit = self.last_emit_at.is_none_or(|prev| {
            now.duration_since(prev) >= self.min_interval
                || self.transferred.saturating_sub(self.last_emit_bytes) >= self.min_bytes
                || (self.total_bytes > 0 && self.transferred >= self.total_bytes)
        });
        if should_emit {
            self.emit(now, false);
        }
    }

    fn emit(&mut self, now: Instant, force: bool) {
        let effective_total = self.total_bytes.max(self.transferred);
        let (rate, rate_eta) =
            self.rate_estimator
                .update_at(self.transferred, effective_total, now);
        let percent = if self.total_bytes > 0 {
            ((self.transferred as f64 / self.total_bytes as f64) * 100.0)
                .round()
                .clamp(0.0, 100.0) as u8
        } else {
            0
        };
        let eta = if self.total_bytes > 0 && self.transferred < self.total_bytes {
            rate_eta.or_else(|| self.eta_estimator.update_at(percent as f64, now))
        } else {
            None
        };
        let mut sample = TransferProgress::new(self.direction, percent);
        sample = sample.with_bytes(self.transferred, self.total_bytes);
        if let Some(r) = rate.filter(|r| r.is_finite() && *r >= 0.0) {
            sample = sample.with_rate(r.round() as u64);
        }
        if let Some(d) = eta {
            sample = sample.with_eta(d);
        }
        if force || self.last_emit_at.is_some() || self.transferred > 0 {
            self.lane.set_transfer_with_stage(&self.stage, &sample);
        }
        self.last_emit_at = Some(now);
        self.last_emit_bytes = self.transferred;
    }

    fn flush(&mut self) {
        if let Some(ref handle) = self.batch {
            handle.set_bytes(self.transferred);
        } else {
            self.emit(Instant::now(), true);
        }
    }
}

/// Zero-dependency [`Read`] adapter that streams live upload/read throughput, byte counters,
/// and ETA directly to an AK Code [`LaneHandle`] or [`UploadFileHandle`].
pub struct ProgressReader<R> {
    inner: R,
    tracker: StreamTracker,
}

impl<R> ProgressReader<R> {
    /// Wraps a reader and reports upload progress to `lane`.
    pub fn new(inner: R, lane: LaneHandle, total_bytes: u64, stage: impl Into<String>) -> Self {
        Self {
            inner,
            tracker: StreamTracker::new(lane, "Uploading", stage, total_bytes),
        }
    }

    /// Overrides the direction label (defaults to `"Uploading"`).
    pub fn with_direction(mut self, direction: &'static str) -> Self {
        self.tracker.direction = direction;
        self
    }

    /// Sets an initial byte offset for resumed uploads without skewing throughput estimates.
    pub fn with_offset(mut self, offset: u64) -> Self {
        self.tracker.set_offset(offset);
        self
    }

    /// Customizes throttling thresholds between progress emissions.
    pub fn with_throttle(mut self, min_interval: Duration, min_bytes: u64) -> Self {
        self.tracker.min_interval = min_interval;
        self.tracker.min_bytes = min_bytes;
        self
    }

    /// Total bytes transferred so far (including any initial resume offset).
    pub fn bytes_transferred(&self) -> u64 {
        self.tracker.transferred
    }

    /// Emits an immediate progress sample with the latest byte count.
    pub fn flush_progress(&mut self) {
        self.tracker.flush();
    }

    /// Consumes the adapter and returns the underlying reader.
    pub fn into_inner(self) -> R {
        self.inner
    }
}

impl<R: Read> Read for ProgressReader<R> {
    fn read(&mut self, buf: &mut [u8]) -> io::Result<usize> {
        let n = self.inner.read(buf)?;
        self.tracker.record(n as u64);
        Ok(n)
    }
}

/// Zero-dependency [`Write`] adapter that streams live transfer throughput, byte counters,
/// and ETA directly to an AK Code [`LaneHandle`].
pub struct ProgressWriter<W> {
    inner: W,
    tracker: StreamTracker,
}

impl<W> ProgressWriter<W> {
    /// Wraps a writer and reports transfer progress to `lane`.
    pub fn new(inner: W, lane: LaneHandle, total_bytes: u64, stage: impl Into<String>) -> Self {
        Self {
            inner,
            tracker: StreamTracker::new(lane, "Downloading", stage, total_bytes),
        }
    }

    /// Overrides the direction label (defaults to `"Downloading"`).
    pub fn with_direction(mut self, direction: &'static str) -> Self {
        self.tracker.direction = direction;
        self
    }

    /// Sets an initial byte offset for resumed transfers without skewing throughput estimates.
    pub fn with_offset(mut self, offset: u64) -> Self {
        self.tracker.set_offset(offset);
        self
    }

    /// Total bytes written so far (including any initial resume offset).
    pub fn bytes_transferred(&self) -> u64 {
        self.tracker.transferred
    }

    /// Consumes the adapter and returns the underlying writer.
    pub fn into_inner(self) -> W {
        self.inner
    }
}

impl<W: Write> Write for ProgressWriter<W> {
    fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
        let n = self.inner.write(buf)?;
        self.tracker.record(n as u64);
        Ok(n)
    }

    fn flush(&mut self) -> io::Result<()> {
        self.tracker.flush();
        self.inner.flush()
    }
}

/// Point-in-time summary of a multi-file [`UploadBatch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UploadBatchSnapshot {
    pub completed_files: usize,
    pub failed_files: usize,
    pub total_files: usize,
    pub active_files: usize,
    pub bytes_uploaded: u64,
    pub total_bytes: u64,
    pub bytes_per_second: Option<u64>,
    pub eta: Option<Duration>,
}

struct FileTransferSlot {
    total_bytes: u64,
    transferred_bytes: u64,
    offset_bytes: u64,
    finished: bool,
    failed: bool,
    last_activity: Instant,
    rate_estimator: RateEstimator,
    last_emit_at: Option<Instant>,
    last_emit_bytes: u64,
}

struct BatchInner {
    direction: &'static str,
    stage_prefix: String,
    summary_lane: Option<LaneHandle>,
    total_files: usize,
    total_bytes: u64,
    rate_estimator: RateEstimator,
    files: Vec<FileTransferSlot>,
    last_summary_emit: Option<Instant>,
}

impl BatchInner {
    fn snapshot(&mut self, now: Instant) -> UploadBatchSnapshot {
        let completed_files = self.files.iter().filter(|f| f.finished).count();
        let failed_files = self.files.iter().filter(|f| f.failed).count();
        let active_files = self
            .files
            .iter()
            .filter(|f| !f.finished && !f.failed)
            .count();
        let bytes_uploaded: u64 = self
            .files
            .iter()
            .map(|f| f.transferred_bytes)
            .fold(0u64, u64::saturating_add);
        let effective_bytes: u64 = self
            .files
            .iter()
            .map(|f| f.transferred_bytes.saturating_sub(f.offset_bytes))
            .fold(0u64, u64::saturating_add);
        let total_bytes = self.total_bytes.max(
            self.files
                .iter()
                .map(|f| f.total_bytes)
                .fold(0u64, u64::saturating_add),
        );
        let effective_total = total_bytes.saturating_sub(
            self.files
                .iter()
                .map(|f| f.offset_bytes)
                .fold(0u64, u64::saturating_add),
        );
        let (raw_rate, raw_eta) = self.rate_estimator.update_at(
            effective_bytes,
            effective_total.max(effective_bytes),
            now,
        );
        let rate = raw_rate
            .filter(|r| r.is_finite() && *r >= 0.0)
            .map(|r| r.round() as u64);
        let eta = if total_bytes > bytes_uploaded {
            raw_eta
        } else {
            None
        };
        UploadBatchSnapshot {
            completed_files,
            failed_files,
            total_files: self.total_files.max(self.files.len()),
            active_files,
            bytes_uploaded,
            total_bytes,
            bytes_per_second: rate,
            eta,
        }
    }

    fn emit_summary(&mut self, now: Instant, force: bool) {
        if !force
            && self
                .last_summary_emit
                .is_some_and(|prev| now.duration_since(prev) < STREAM_EMIT_INTERVAL)
        {
            return;
        }
        let snap = self.snapshot(now);
        if let Some(ref lane) = self.summary_lane {
            let pct = if snap.total_bytes > 0 {
                ((snap.bytes_uploaded.min(snap.total_bytes) as f64 / snap.total_bytes as f64)
                    * 100.0)
                    .round()
                    .clamp(0.0, 100.0) as u8
            } else if snap.total_files > 0 {
                ((snap.completed_files as f64 / snap.total_files as f64) * 100.0)
                    .round()
                    .clamp(0.0, 100.0) as u8
            } else {
                0
            };
            let stage = format!(
                "{} ({}/{} files)",
                self.stage_prefix, snap.completed_files, snap.total_files
            );
            let mut sample = TransferProgress::new(self.direction, pct);
            if snap.total_bytes > 0 {
                sample = sample.with_bytes(snap.bytes_uploaded, snap.total_bytes);
            }
            if let Some(rate) = snap.bytes_per_second {
                sample = sample.with_rate(rate);
            }
            if let Some(eta) = snap.eta {
                sample = sample.with_eta(eta);
            }
            lane.set_transfer_with_stage(&stage, &sample);
        }
        self.last_summary_emit = Some(now);
    }
}

/// Multi-file upload batch coordinator for release artifacts, object storage, and SFTP/rsync transfers.
///
/// Tracks per-file lanes alongside aggregate byte throughput, completed file counts, retries,
/// resume offsets, stall states, and post-upload verification phases.
#[derive(Clone)]
pub struct UploadBatch {
    build: BuildReporter,
    inner: Arc<Mutex<BatchInner>>,
}

impl UploadBatch {
    /// Creates a new upload batch attached to `build`.
    pub fn new(build: &BuildReporter, total_files: usize, total_bytes: u64) -> Self {
        Self::new_transfer(build, total_files, total_bytes, "Uploading")
    }

    fn new_transfer(
        build: &BuildReporter,
        total_files: usize,
        total_bytes: u64,
        direction: &'static str,
    ) -> Self {
        Self {
            build: build.clone(),
            inner: Arc::new(Mutex::new(BatchInner {
                direction,
                stage_prefix: direction.to_owned(),
                summary_lane: None,
                total_files,
                total_bytes,
                rate_estimator: RateEstimator::new(),
                files: Vec::with_capacity(total_files),
                last_summary_emit: None,
            })),
        }
    }

    /// Customizes the aggregate stage prefix (e.g. `"Uploading to GitHub Release"`).
    pub fn with_stage_prefix(self, prefix: impl Into<String>) -> Self {
        if let Ok(mut st) = self.inner.lock() {
            st.stage_prefix = prefix.into();
        }
        self
    }

    /// Set a display-safe destination label. Never pass credentials or signed URLs.
    pub fn with_transfer_target(self, target: impl Into<String>) -> Self {
        self.build.set_transfer_target(target);
        self
    }

    /// Sets the build's display defaults. Individual file lanes can override them.
    pub fn with_ui_options(self, ui: UiOptions) -> Self {
        self.build.set_ui_options(ui);
        self
    }

    /// Add the summary before starting files so their bytes count once in the build total.
    pub fn with_summary_lane(self, lane_id: impl Into<String>, label: impl Into<String>) -> Self {
        let lane = self.build.lane(lane_id, label);
        if let Ok(mut st) = self.inner.lock() {
            st.summary_lane = Some(lane);
        }
        self
    }

    /// Registers one file in the batch and returns a handle for streaming its upload progress.
    pub fn start_file(
        &self,
        lane_id: impl Into<String>,
        file_label: impl Into<String>,
        total_bytes: u64,
    ) -> UploadFileHandle {
        let label = file_label.into();
        let lane = self.build.lane(lane_id, label);
        let now = Instant::now();
        let (slot_index, direction) = {
            let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
            let idx = st.files.len();
            st.files.push(FileTransferSlot {
                total_bytes,
                transferred_bytes: 0,
                offset_bytes: 0,
                finished: false,
                failed: false,
                last_activity: now,
                rate_estimator: RateEstimator::new(),
                last_emit_at: None,
                last_emit_bytes: 0,
            });
            st.emit_summary(now, true);
            if let Some(summary) = &st.summary_lane {
                lane.covered_by(summary);
            }
            (idx, st.direction)
        };
        let sample = TransferProgress::new(direction, 0).with_bytes(0, total_bytes);
        lane.set_transfer_with_stage(direction, &sample);
        TransferFileHandle {
            batch: Arc::clone(&self.inner),
            slot_index,
            lane,
            direction,
            stage: direction.to_owned(),
            total_bytes,
        }
    }

    /// Returns a snapshot of aggregate batch progress (files, bytes, throughput, and ETA).
    pub fn snapshot(&self) -> UploadBatchSnapshot {
        let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        st.snapshot(Instant::now())
    }

    /// Marks the optional aggregate summary lane completed (only when no files failed).
    pub fn finish(&self, detail: impl Into<String>) {
        let mut st = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        let snap = st.snapshot(Instant::now());
        if let Some(ref lane) = st.summary_lane {
            if snap.failed_files > 0 {
                lane.fail(format!(
                    "{}/{} files failed",
                    snap.failed_files, snap.total_files
                ));
            } else {
                lane.set_detail(detail);
                lane.finish();
            }
        }
    }
}

/// Handle for one file in an [`UploadBatch`].
pub type UploadFileHandle = TransferFileHandle;

/// Handle for one file in a [`DownloadBatch`].
pub type DownloadFileHandle = TransferFileHandle;

/// A streaming file in either direction, with retry, resume and verification.
#[derive(Clone)]
pub struct TransferFileHandle {
    batch: Arc<Mutex<BatchInner>>,
    slot_index: usize,
    direction: &'static str,
    lane: LaneHandle,
    stage: String,
    total_bytes: u64,
}

impl TransferFileHandle {
    /// Customizes the stage text for this file.
    pub fn with_stage(mut self, stage: impl Into<String>) -> Self {
        self.stage = stage.into();
        self
    }

    /// Sets a source or destination label for this file lane.
    pub fn with_transfer_target(self, target: impl Into<String>) -> Self {
        self.lane.set_transfer_target(target);
        self
    }

    /// Sets structured AK Code UI display options for this file lane.
    pub fn with_ui_options(self, ui: UiOptions) -> Self {
        self.lane.set_ui_options(ui);
        self
    }

    /// Returns the underlying [`LaneHandle`] for custom updates or PID attachment.
    pub fn lane(&self) -> &LaneHandle {
        &self.lane
    }

    /// Sets an initial byte offset for a resumed transfer without inflating measured speed.
    pub fn set_offset(&self, offset: u64) {
        let now = Instant::now();
        let clamped = if self.total_bytes > 0 {
            offset.min(self.total_bytes)
        } else {
            offset
        };
        {
            let mut st = self.batch.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(slot) = st.files.get_mut(self.slot_index) {
                slot.offset_bytes = clamped;
                slot.transferred_bytes = clamped;
                slot.last_emit_bytes = clamped;
                slot.last_activity = now;
                slot.rate_estimator = RateEstimator::new();
            }
            st.emit_summary(now, true);
        }
        let sample = TransferProgress::new(self.direction, 0).with_bytes(clamped, self.total_bytes);
        self.lane.set_transfer_with_stage(&self.stage, &sample);
    }

    /// Advances this file's transferred byte count by `delta` bytes.
    pub fn advance(&self, delta: u64) {
        let next = {
            let st = self.batch.lock().unwrap_or_else(|e| e.into_inner());
            st.files
                .get(self.slot_index)
                .map(|s| s.transferred_bytes.saturating_add(delta))
                .unwrap_or(delta)
        };
        self.set_bytes(next);
    }

    /// Updates this file's absolute transferred byte count, computing live rate & ETA.
    pub fn set_bytes(&self, transferred: u64) {
        let now = Instant::now();
        let clamped = if self.total_bytes > 0 {
            transferred.min(self.total_bytes)
        } else {
            transferred
        };
        let emit_sample = {
            let mut st = self.batch.lock().unwrap_or_else(|e| e.into_inner());
            let sample = if let Some(slot) = st.files.get_mut(self.slot_index) {
                slot.transferred_bytes = clamped;
                slot.last_activity = now;
                let should_emit = slot.last_emit_at.is_none_or(|prev| {
                    now.duration_since(prev) >= STREAM_EMIT_INTERVAL
                        || clamped.saturating_sub(slot.last_emit_bytes) >= STREAM_EMIT_BYTES
                        || (self.total_bytes > 0 && clamped >= self.total_bytes)
                });
                if should_emit {
                    let effective = clamped.saturating_sub(slot.offset_bytes);
                    let effective_total = self
                        .total_bytes
                        .saturating_sub(slot.offset_bytes)
                        .max(effective);
                    let (raw_rate, raw_eta) =
                        slot.rate_estimator
                            .update_at(effective, effective_total, now);
                    let rate = raw_rate
                        .filter(|r| r.is_finite() && *r >= 0.0)
                        .map(|r| r.round() as u64);
                    let eta = if self.total_bytes > clamped {
                        raw_eta
                    } else {
                        None
                    };
                    slot.last_emit_at = Some(now);
                    slot.last_emit_bytes = clamped;
                    let mut s = TransferProgress::new(self.direction, 0)
                        .with_bytes(clamped, self.total_bytes);
                    if let Some(r) = rate {
                        s = s.with_rate(r);
                    }
                    if let Some(e) = eta {
                        s = s.with_eta(e);
                    }
                    Some(s)
                } else {
                    None
                }
            } else {
                None
            };
            st.emit_summary(now, false);
            sample
        };
        if let Some(sample) = emit_sample {
            self.lane.set_transfer_with_stage(&self.stage, &sample);
        }
    }

    fn stream_tracker(&self) -> StreamTracker {
        let mut tracker = StreamTracker::new(
            self.lane.clone(),
            self.direction,
            self.stage.clone(),
            self.total_bytes,
        );
        tracker.batch = Some(self.clone());
        tracker
    }

    /// Track successful reads from an input stream.
    pub fn wrap_reader<R: Read>(&self, reader: R) -> ProgressReader<R> {
        ProgressReader {
            inner: reader,
            tracker: self.stream_tracker(),
        }
    }

    /// Track successful writes to an output stream.
    pub fn wrap_writer<W: Write>(&self, writer: W) -> ProgressWriter<W> {
        ProgressWriter {
            inner: writer,
            tracker: self.stream_tracker(),
        }
    }

    /// Returns `true` if no bytes have been recorded on this file for at least `threshold`.
    pub fn is_stalled(&self, threshold: Duration) -> bool {
        let st = self.batch.lock().unwrap_or_else(|e| e.into_inner());
        st.files
            .get(self.slot_index)
            .is_some_and(|s| !s.finished && !s.failed && s.last_activity.elapsed() >= threshold)
    }

    /// Marks this transfer paused/stalled (for example during backoff or waiting for a slow remote).
    pub fn mark_stalled(&self, detail: impl Into<String>) {
        self.lane.set_detail(detail);
        self.lane.set_state(BuildState::Paused);
    }

    /// Switches this file's lane to an indeterminate post-transfer verification phase (e.g. checksum/digest check).
    pub fn verifying(&self, detail: impl Into<String>) {
        self.lane.set_state(BuildState::Indeterminate);
        self.lane.set_detail(detail);
    }

    /// Retries this file's transfer after a transient error or disconnect without losing completed sibling files.
    pub fn retry(&self, detail: impl Into<String>) {
        let now = Instant::now();
        {
            let mut st = self.batch.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(slot) = st.files.get_mut(self.slot_index) {
                slot.transferred_bytes = 0;
                slot.offset_bytes = 0;
                slot.finished = false;
                slot.failed = false;
                slot.last_activity = now;
                slot.rate_estimator = RateEstimator::new();
                slot.last_emit_at = None;
                slot.last_emit_bytes = 0;
            }
            st.emit_summary(now, true);
        }
        self.lane.retry(detail);
    }

    /// Marks this file transferred and verified.
    pub fn finish(&self) {
        self.finish_with_detail(if self.direction == "Downloading" {
            "Downloaded"
        } else {
            "Uploaded"
        });
    }

    /// Marks this file transferred with a custom completion detail.
    pub fn finish_with_detail(&self, detail: impl Into<String>) {
        let now = Instant::now();
        {
            let mut st = self.batch.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(slot) = st.files.get_mut(self.slot_index) {
                slot.transferred_bytes = self.total_bytes.max(slot.transferred_bytes);
                slot.finished = true;
                slot.failed = false;
                slot.last_activity = now;
            }
            st.emit_summary(now, true);
        }
        self.lane.set_detail(detail);
        self.lane.finish();
    }

    /// Marks this file's transfer as failed without failing sibling files.
    pub fn fail(&self, reason: impl Into<String>) {
        let now = Instant::now();
        {
            let mut st = self.batch.lock().unwrap_or_else(|e| e.into_inner());
            if let Some(slot) = st.files.get_mut(self.slot_index) {
                slot.failed = true;
                slot.finished = false;
                slot.last_activity = now;
            }
            st.emit_summary(now, true);
        }
        self.lane.fail(reason);
    }
}

/// Point-in-time summary of a multi-file [`DownloadBatch`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadBatchSnapshot {
    pub completed_files: usize,
    pub failed_files: usize,
    pub total_files: usize,
    pub active_files: usize,
    pub bytes_downloaded: u64,
    pub total_bytes: u64,
    pub bytes_per_second: Option<u64>,
    pub eta: Option<Duration>,
}

/// A download batch uses the same byte accounting and retry logic as an [`UploadBatch`].
#[derive(Clone)]
pub struct DownloadBatch(UploadBatch);

impl DownloadBatch {
    pub fn new(build: &BuildReporter, total_files: usize, total_bytes: u64) -> Self {
        Self(UploadBatch::new_transfer(
            build,
            total_files,
            total_bytes,
            "Downloading",
        ))
    }

    pub fn with_stage_prefix(self, prefix: impl Into<String>) -> Self {
        Self(self.0.with_stage_prefix(prefix))
    }

    /// Use a display-safe description of the source. Never pass signed URLs or credentials.
    pub fn with_transfer_target(self, target: impl Into<String>) -> Self {
        Self(self.0.with_transfer_target(target))
    }

    pub fn with_ui_options(self, ui: UiOptions) -> Self {
        Self(self.0.with_ui_options(ui))
    }

    pub fn with_summary_lane(self, lane_id: impl Into<String>, label: impl Into<String>) -> Self {
        Self(self.0.with_summary_lane(lane_id, label))
    }

    pub fn start_file(
        &self,
        lane_id: impl Into<String>,
        file_label: impl Into<String>,
        total_bytes: u64,
    ) -> DownloadFileHandle {
        self.0.start_file(lane_id, file_label, total_bytes)
    }

    pub fn snapshot(&self) -> DownloadBatchSnapshot {
        let summary = self.0.snapshot();
        DownloadBatchSnapshot {
            completed_files: summary.completed_files,
            failed_files: summary.failed_files,
            total_files: summary.total_files,
            active_files: summary.active_files,
            bytes_downloaded: summary.bytes_uploaded,
            total_bytes: summary.total_bytes,
            bytes_per_second: summary.bytes_per_second,
            eta: summary.eta,
        }
    }

    pub fn finish(&self, detail: impl Into<String>) {
        self.0.finish(detail)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{parse_transfer_line, TransportMode};

    #[test]
    fn native_uploads_and_downloads() {
        let cases = [
            (
                "1,234,567B  26%  5.40MB/s  0:07:34",
                "Syncing",
                26,
                5662310,
                454,
            ),
            (
                "10 500M 10 50.0M 0 0 2M 0 0:02:00 0:01:00 0:01:00 2.5M",
                "Downloading",
                10,
                2621440,
                60,
            ),
            (
                "33 100M 0 0 33 33M 0 980k 0:01:40 0:00:34 0:01:06 985k",
                "Uploading",
                33,
                1008640,
                66,
            ),
            (
                "disk.zip 55%[==>  ] 412M 22MB/s eta 1m 20s",
                "Downloading",
                55,
                23068672,
                80,
            ),
            (
                "[#abc123 1MiB/4MiB(25%) CN:4 DL:345KiB ETA:40s]",
                "Downloading",
                25,
                353280,
                40,
            ),
            (
                "Transferred:   1.250 GiB / 2.500 GiB, 50%, 15.000 MiB/s, ETA 1m25s",
                "Uploading",
                50,
                15728640,
                85,
            ),
            (
                "Completed 128.0 MiB/512.0 MiB (14.0 MiB/s) with 1 file(s) remaining",
                "Uploading",
                25,
                14680064,
                0,
            ),
            (
                "firmware.img                                 42%  420MB  12.0MB/s   00:48 ETA",
                "Uploading",
                42,
                12582912,
                48,
            ),
        ];
        for (line, label, percent, rate, seconds) in cases {
            let sample = parse_transfer_line(line).unwrap_or_else(|| panic!("unparsed: {line}"));
            assert_eq!((sample.label, sample.percent), (label, percent), "{line}");
            assert_eq!(sample.bytes_per_second, Some(rate), "{line}");
            assert_eq!(
                sample.eta,
                (seconds > 0).then(|| Duration::from_secs(seconds)),
                "{line}"
            );
        }
    }

    #[test]
    fn extracts_byte_counters_from_rclone_s3_and_aria2() {
        let rclone = parse_transfer_line(
            "Transferred:   1.000 GiB / 2.000 GiB, 50%, 10.000 MiB/s, ETA 1m40s",
        )
        .unwrap();
        assert_eq!(rclone.bytes_transferred, Some(1024 * 1024 * 1024));
        assert_eq!(rclone.total_bytes, Some(2 * 1024 * 1024 * 1024));
        assert_eq!(
            rclone.detail("Uploading"),
            "Uploading · 1.00 GiB / 2.00 GiB · 10.00 MiB/s · 1m 40s left"
        );

        let s3 = parse_transfer_line(
            "Completed 128.0 MiB/512.0 MiB (14.0 MiB/s) with 3 file(s) remaining",
        )
        .unwrap();
        assert_eq!(s3.bytes_transferred, Some(128 * 1024 * 1024));
        assert_eq!(s3.total_bytes, Some(512 * 1024 * 1024));

        let aria = parse_transfer_line("[#abc123 1MiB/4MiB(25%) CN:4 DL:345KiB ETA:40s]").unwrap();
        assert_eq!(aria.bytes_transferred, Some(1024 * 1024));
        assert_eq!(aria.total_bytes, Some(4 * 1024 * 1024));
    }

    #[test]
    fn no_raw_log_text_or_spurious_eta() {
        for bad in [
            "private 1% 123MB/s 1:00",
            "123 4% user-token/s 0:00:01",
            "123 101% 2MB/s 0:01:15",
            "[2/5] Downloading",
            "\x1b]9;4;1;20;Uploading\x07",
            "123 4% 1e5MB/s 0:00:01",
            "123 4% NaNMB/s 0:00:01",
        ] {
            assert_eq!(parse_transfer_line(bad), None, "{bad}");
        }
        let p = parse_transfer_line("456B 100% 10KiB/s 0:40:00 (xfr#9, to-chk=0/11)").unwrap();
        assert_eq!(p.detail("Uploading"), "Uploading · 10.00 KiB/s");
        assert_eq!(
            parse_transfer_line("123 30% 0B/s 0:01:29 (xfr#1, to-chk=1/2)")
                .unwrap()
                .eta,
            None
        );
        assert_eq!(
            parse_transfer_line("123 30% 0B/s 18446744073709551615:01:29")
                .unwrap()
                .eta,
            None
        );
        assert_eq!(
            parse_transfer_line("######## 26%")
                .unwrap()
                .bytes_per_second,
            None
        );
        assert_eq!(format_byte_rate(123), "123 B/s");
        assert_eq!(format_byte_rate(0), "0 B/s");
        assert_eq!(format_bytes(1536), "1.50 KiB");
    }

    #[test]
    fn progress_reader_and_upload_batch_track_retries_and_resumes() {
        let build =
            BuildReporter::new("release-up", "Release Upload").with_transport(TransportMode::Off);
        let batch = UploadBatch::new(&build, 2, 1024)
            .with_stage_prefix("Uploading to GitHub")
            .with_summary_lane("total", "Total Upload");

        let f1 = batch.start_file("dmg", "AK-Code.dmg", 512);
        let payload = vec![0xABu8; 512];
        let mut reader = f1.wrap_reader(payload.as_slice());
        let mut sink = Vec::new();
        io::copy(&mut reader, &mut sink).unwrap();
        assert_eq!(reader.bytes_transferred(), 512);
        f1.verifying("Checking SHA-256");
        f1.finish();

        let f2 = batch.start_file("apk", "AK-Code.apk", 512);
        f2.set_bytes(256);
        assert_eq!(batch.snapshot().bytes_uploaded, 768);
        assert_eq!(batch.snapshot().completed_files, 1);

        // Fail and retry f2 without losing f1's completed bytes.
        f2.fail("Connection reset");
        assert_eq!(batch.snapshot().failed_files, 1);
        f2.retry("Retrying upload (attempt 2)");
        assert_eq!(batch.snapshot().failed_files, 0);
        assert_eq!(batch.snapshot().bytes_uploaded, 512);

        // Resume at byte 256 and complete.
        f2.set_offset(256);
        f2.advance(256);
        f2.finish();

        let snap = batch.snapshot();
        assert_eq!(snap.completed_files, 2);
        assert_eq!(snap.failed_files, 0);
        assert_eq!(snap.bytes_uploaded, 1024);
        assert_eq!(snap.total_bytes, 1024);
        batch.finish("Published 2 assets");
    }

    #[test]
    fn download_batch_and_ui_options_track_streamed_writes() {
        let build = BuildReporter::new("firmware-dl", "Firmware Download")
            .with_transport(TransportMode::Off);
        let batch = build
            .download_batch(2, 1024)
            .with_stage_prefix("Downloading from mirror")
            .with_transfer_target("cdn.example.com")
            .with_ui_options(UiOptions::detailed_transfer())
            .with_summary_lane("total", "All Images");

        let img = batch
            .start_file("boot", "boot.img", 512)
            .with_transfer_target("cdn.example.com/boot.img");
        let mut writer = img.wrap_writer(Vec::new());
        writer.write_all(&[0x42u8; 512]).unwrap();
        writer.flush().unwrap();
        assert_eq!(writer.bytes_transferred(), 512);
        img.verifying("Verifying SHA-256");
        assert_eq!(
            img.lane().snapshot().unwrap().detail.as_deref(),
            Some("Verifying SHA-256")
        );
        img.finish();

        let snap_payload = build.snapshot();
        assert_eq!(snap_payload.kind, Some(TransferKind::Download));
        assert_eq!(
            snap_payload.transfer_target.as_deref(),
            Some("cdn.example.com")
        );
        assert_eq!(snap_payload.ui, Some(UiOptions::detailed_transfer()));
        assert_eq!(snap_payload.lanes[1].kind, Some(TransferKind::Download));
        assert_eq!(
            snap_payload.lanes[1].transfer_target.as_deref(),
            Some("cdn.example.com/boot.img")
        );

        let sys = batch.start_file("system", "system.img", 512);
        let mut resumed = sys.wrap_writer(io::sink()).with_offset(128);
        resumed.write_all(&[0; 384]).unwrap();
        resumed.flush().unwrap();
        assert_eq!(resumed.bytes_transferred(), 512);
        assert_eq!(
            sys.lane().snapshot().unwrap().kind,
            Some(TransferKind::Download)
        );
        sys.finish();

        let summary = batch.snapshot();
        assert_eq!(summary.completed_files, 2);
        assert_eq!(summary.bytes_downloaded, 1024);
        assert_eq!(summary.total_bytes, 1024);
        batch.finish("Downloaded 2 verified images");
        let snapshot = build.snapshot();
        assert_eq!(snapshot.current, Some(1024));
        assert_eq!(snapshot.total, Some(1024));
        assert_eq!(snapshot.state, BuildState::Completed);
    }
}
