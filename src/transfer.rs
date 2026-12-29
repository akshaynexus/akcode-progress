//! Numeric transfer measurements from native progress meters.
use crate::{format_eta, ParsedProgress, ProgressState};
use std::time::Duration;

/// A transfer sample. Rounded percentages never imply an exact byte total.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TransferProgress {
    /// "Uploading", "Downloading" or "Syncing" for direction-neutral rsync output.
    pub label: &'static str,
    pub percent: u8,
    pub bytes_per_second: Option<u64>,
    pub eta: Option<Duration>,
}

impl ParsedProgress {
    /// Extract rate and time from a transfer without forwarding arbitrary CLI text.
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
        Some(TransferProgress {
            label,
            percent,
            bytes_per_second: self.detail.as_deref().and_then(byte_rate),
            eta: self.eta.filter(|d| percent < 100 && !d.is_zero()),
        })
    }
}

impl TransferProgress {
    /// Keep the rate visible on clients that only show build detail.
    /// The caller supplies the trusted stage name, e.g. "Uploading to SourceForge".
    pub fn detail(&self, stage: &str) -> String {
        let mut text = stage.to_owned();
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

// Native curl, wget and rsync meters abbreviate binary multiples (e.g. 1.5M).
pub(crate) fn byte_rate(raw: &str) -> Option<u64> {
    let raw = raw.strip_prefix("DL:").unwrap_or(raw);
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::parse_transfer_line;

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
        ];
        for (line, label, percent, rate, seconds) in cases {
            let sample = parse_transfer_line(line).unwrap();
            assert_eq!((sample.label, sample.percent), (label, percent));
            assert_eq!(sample.bytes_per_second, Some(rate));
            assert_eq!(sample.eta, Some(Duration::from_secs(seconds)));
        }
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
    }
}
