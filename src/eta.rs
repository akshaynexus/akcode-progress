//! Smoothed EWMA ETA estimation and compact human-readable duration formatting.

use std::time::{Duration, Instant};

const EWMA_ALPHA: f64 = 0.25;
const MIN_ELAPSED_SECS: f64 = 2.0;
const MIN_PROGRESS_DELTA_PCT: f64 = 2.0;
const STALL_TIMEOUT_SECS: f64 = 30.0;

/// Exponentially weighted moving average (EWMA) ETA estimator for 0..=100% progress.
#[derive(Debug, Clone)]
pub struct EtaEstimator {
    started_at: Instant,
    start_percent: Option<f64>,
    last_percent: Option<f64>,
    last_updated_at: Option<Instant>,
    /// Smoothed velocity in percent per second.
    rate_pct_per_sec: Option<f64>,
}

impl EtaEstimator {
    /// Creates a new estimator starting at `Instant::now()`.
    pub fn new() -> Self {
        Self::with_start(Instant::now())
    }

    /// Creates a new estimator anchored at a custom start instant (useful for deterministic tests).
    pub fn with_start(started_at: Instant) -> Self {
        Self {
            started_at,
            start_percent: None,
            last_percent: None,
            last_updated_at: None,
            rate_pct_per_sec: None,
        }
    }

    /// Elapsed wall time since the estimator started.
    pub fn elapsed(&self) -> Duration {
        self.started_at.elapsed()
    }

    /// Records a new percentage sample (`0.0..=100.0`) at `Instant::now()`.
    pub fn update(&mut self, percent: f64) -> Option<Duration> {
        self.update_at(percent, Instant::now())
    }

    /// Records a new percentage sample at a specific instant and returns the smoothed ETA, if valid.
    pub fn update_at(&mut self, percent: f64, now: Instant) -> Option<Duration> {
        let clamped = percent.clamp(0.0, 100.0);
        if clamped >= 100.0 {
            self.last_percent = Some(100.0);
            self.last_updated_at = Some(now);
            return Some(Duration::ZERO);
        }

        if self.start_percent.is_none() {
            self.start_percent = Some(clamped);
            self.last_percent = Some(clamped);
            self.last_updated_at = Some(now);
            return None;
        }

        if let (Some(prev_pct), Some(prev_at)) = (self.last_percent, self.last_updated_at) {
            if clamped < prev_pct {
                // Progress reset / moved backward — reset velocity cleanly.
                self.started_at = now;
                self.start_percent = Some(clamped);
                self.last_percent = Some(clamped);
                self.last_updated_at = Some(now);
                self.rate_pct_per_sec = None;
                return None;
            }
            let dt = now.saturating_duration_since(prev_at).as_secs_f64();
            let dp = clamped - prev_pct;
            if dp > 0.0 && dt > 0.05 {
                let instant_rate = dp / dt;
                self.rate_pct_per_sec = Some(match self.rate_pct_per_sec {
                    Some(prev_rate) => EWMA_ALPHA * instant_rate + (1.0 - EWMA_ALPHA) * prev_rate,
                    None => instant_rate,
                });
                self.last_percent = Some(clamped);
                self.last_updated_at = Some(now);
            } else if dt >= STALL_TIMEOUT_SECS {
                return None;
            }
        }

        self.estimate_at(now)
    }

    /// Returns the current ETA estimate at `now` without mutating state.
    pub fn estimate_at(&self, now: Instant) -> Option<Duration> {
        let current = self.last_percent?;
        if current >= 100.0 {
            return Some(Duration::ZERO);
        }
        let elapsed = now.saturating_duration_since(self.started_at).as_secs_f64();
        let total_delta = current - self.start_percent.unwrap_or(0.0);
        if elapsed < MIN_ELAPSED_SECS || total_delta < MIN_PROGRESS_DELTA_PCT {
            return None;
        }
        if let Some(last_at) = self.last_updated_at {
            if now.saturating_duration_since(last_at).as_secs_f64() > STALL_TIMEOUT_SECS {
                return None;
            }
        }
        let rate = self.rate_pct_per_sec.unwrap_or(total_delta / elapsed);
        if !rate.is_finite() || rate <= 1e-6 {
            return None;
        }
        let remaining_secs = (100.0 - current) / rate;
        if !remaining_secs.is_finite() || remaining_secs < 0.0 || remaining_secs > 86_400.0 * 7.0 {
            return None;
        }
        Some(Duration::from_secs_f64(remaining_secs))
    }
}

impl Default for EtaEstimator {
    fn default() -> Self {
        Self::new()
    }
}

/// Formats a duration into a compact human-readable ETA (e.g. `45s`, `2m 15s`, `1h 04m`).
pub fn format_eta(duration: Duration) -> String {
    let total_secs = duration.as_secs();
    if total_secs < 60 {
        return format!("{total_secs}s");
    }
    let mins = total_secs / 60;
    let secs = total_secs % 60;
    if mins < 60 {
        return format!("{mins}m {secs:02}s");
    }
    let hours = mins / 60;
    let rem_mins = mins % 60;
    format!("{hours}h {rem_mins:02}m")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn suppresses_early_jitter_and_converges_on_linear_rate() {
        let t0 = Instant::now();
        let mut eta = EtaEstimator::with_start(t0);
        assert_eq!(eta.update_at(0.0, t0), None);
        assert_eq!(eta.update_at(1.0, t0 + Duration::from_secs(1)), None);

        // 10% after 10s -> 1%/sec -> ~90s remaining.
        let est = eta.update_at(10.0, t0 + Duration::from_secs(10)).unwrap();
        let secs = est.as_secs();
        assert!((85..=95).contains(&secs), "expected ~90s, got {secs}s");

        // 100% -> 0s remaining.
        assert_eq!(
            eta.update_at(100.0, t0 + Duration::from_secs(100)),
            Some(Duration::ZERO)
        );
    }

    #[test]
    fn formats_compact_eta_strings() {
        assert_eq!(format_eta(Duration::from_secs(12)), "12s");
        assert_eq!(format_eta(Duration::from_secs(135)), "2m 15s");
        assert_eq!(format_eta(Duration::from_secs(3840)), "1h 04m");
    }
}
