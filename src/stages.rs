//! Multi-stage pipeline progress tracker (ideal for `oneios-tool`, ROM builds, and release scripts).

use std::time::Duration;

use crate::Progress;

/// Tracks a multi-stage workflow and maps per-stage progress into a single overall 0–100% bar.
pub struct StageProgress {
    title: String,
    stages: Vec<String>,
    current_stage: usize,
    progress: Progress,
}

impl StageProgress {
    /// Creates a multi-stage reporter with named stages (equal weight by default).
    pub fn new<S>(title: impl Into<String>, stages: &[S]) -> Self
    where
        S: Into<String> + Clone,
    {
        let title_str = title.into();
        let stage_list: Vec<String> = stages.iter().cloned().map(Into::into).collect();
        let progress = Progress::new(title_str.clone()).with_total(100);
        Self {
            title: title_str,
            stages: stage_list,
            current_stage: 0,
            progress,
        }
    }

    /// Transitions to stage `index` (0-based) and updates the label and overall percent.
    pub fn enter_stage(&mut self, index: usize) {
        if self.stages.is_empty() {
            return;
        }
        self.current_stage = index.min(self.stages.len() - 1);
        self.set_stage_percent(0);
    }

    /// Updates progress within the current stage (`0..=100`) and computes overall progress.
    pub fn set_stage_percent(&mut self, stage_percent: u8) {
        let count = self.stages.len().max(1);
        let stage_pct = stage_percent.min(100) as f64;
        let overall = ((self.current_stage as f64 * 100.0 + stage_pct) / count as f64)
            .round()
            .clamp(0.0, 100.0) as u8;
        let stage_name = self
            .stages
            .get(self.current_stage)
            .map(String::as_str)
            .unwrap_or("");
        let label = format!(
            "{} ({}/{}: {})",
            self.title,
            self.current_stage + 1,
            count,
            stage_name
        );
        self.progress.set_label(label);
        self.progress.set_percent(overall);
    }

    /// Sets optional sub-stage detail (e.g. filename, transfer speed, or step count).
    pub fn set_stage_detail(&mut self, detail: impl Into<String>) {
        self.progress.set_detail(detail);
    }

    /// Sets an explicit ETA override for the overall pipeline.
    pub fn set_eta(&mut self, eta: Duration) {
        self.progress.set_eta(eta);
    }

    /// Feeds one line of child process output (`curl`, `git`, `ninja`, Soong) into the active stage.
    pub fn feed_line(&mut self, line: &str) {
        if let Some(parsed) = crate::parse_progress_line(line) {
            if let Some(detail) = parsed.detail.or(parsed.label) {
                self.progress.set_detail(detail);
            }
            if let Some(eta) = parsed.eta {
                self.progress.set_eta(eta);
            }
            if let Some(pct) = parsed.percent {
                self.set_stage_percent(pct);
            }
        }
    }

    /// Marks the pipeline failed and keeps the error state visible.
    pub fn fail(self, reason: impl Into<String>) {
        self.progress.fail(reason);
    }

    /// Marks the pipeline finished and clears the progress bar.
    pub fn finish(self) {
        self.progress.finish();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::TransportMode;

    #[test]
    fn maps_stage_percent_into_overall_percent() {
        let mut stages = StageProgress::new("OneIOS", &["Download", "Patch", "Pack", "Sign"]);
        stages.progress = Progress::new("OneIOS").with_transport(TransportMode::Off);
        stages.enter_stage(0);
        stages.set_stage_percent(50);
        assert_eq!(stages.progress.percent(), Some(13)); // 50/4 = 12.5 -> 13

        stages.enter_stage(2);
        stages.set_stage_percent(50);
        assert_eq!(stages.progress.percent(), Some(63)); // (200+50)/4 = 62.5 -> 63
        stages.finish();
    }
}
