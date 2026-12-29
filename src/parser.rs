//! Automatic zero-dependency parsers for common CLI tool progress output:
//! - OSC 9;4 escape sequences (`cargo`, `pnpm`, `uv`, Ghostty tools)
//! - Android ROM / AOSP Soong (`[ 42% 18423/43820 2m31s remaining] ...`)
//! - Ninja (`[120/400] Compiling ...`) and CMake (`[ 42%] Building ...`)
//! - Downloads & transfers: `curl`, `wget`, `aria2c`, `rsync`, `rclone`, `aws s3`, `scp`/`sftp`, `git clone/fetch`

use std::time::Duration;

use crate::osc::ProgressState;

/// Progress information parsed from a single line of CLI output.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ParsedProgress {
    pub state: ProgressState,
    pub percent: Option<u8>,
    pub label: Option<String>,
    pub detail: Option<String>,
    pub eta: Option<Duration>,
}

/// Attempts to parse progress and optional ETA from one stdout/stderr line.
pub fn parse_progress_line(line: &str) -> Option<ParsedProgress> {
    if let Some(osc) = parse_osc94(line) {
        return Some(osc);
    }
    let clean = strip_ansi_sgr(line);
    let trimmed = clean.trim();
    if trimmed.is_empty() {
        return None;
    }

    parse_soong_or_cmake_or_ninja(trimmed)
        .or_else(|| parse_git_progress(trimmed))
        .or_else(|| transfer_meter(trimmed))
}

/// Parse only native transfer meters, excluding build logs and OSC labels.
pub fn parse_transfer_line(line: &str) -> Option<crate::TransferProgress> {
    let clean = strip_ansi_sgr(line);
    transfer_meter(clean.trim())?.transfer()
}

fn transfer_meter(line: &str) -> Option<ParsedProgress> {
    parse_rclone(line)
        .or_else(|| parse_aws_s3(line))
        .or_else(|| parse_aria2c(line))
        .or_else(|| parse_wget(line))
        .or_else(|| parse_scp(line))
        .or_else(|| parse_rsync(line))
        .or_else(|| parse_curl_bar(line))
}

fn parse_osc94(line: &str) -> Option<ParsedProgress> {
    let start = line.find("\x1b]9;4;")?;
    let body = &line[start + 6..];
    let end = body
        .find('\x07')
        .or_else(|| body.find("\x1b\\"))
        .unwrap_or(body.len());
    let payload = &body[..end];
    let mut parts = payload.splitn(3, ';');
    let code: u8 = parts.next()?.trim().parse().ok()?;
    let state = match code {
        0 => ProgressState::Clear,
        1 => ProgressState::Running,
        2 => ProgressState::Error,
        3 => ProgressState::Indeterminate,
        4 => ProgressState::Paused,
        _ => return None,
    };
    let percent = parts
        .next()
        .and_then(|s| s.trim().parse::<u8>().ok())
        .map(|p| p.min(100));
    let label = parts
        .next()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);
    Some(ParsedProgress {
        state,
        percent: if state == ProgressState::Clear || state == ProgressState::Indeterminate {
            None
        } else {
            percent
        },
        label,
        detail: None,
        eta: None,
    })
}

/// Parses:
/// - AOSP Soong: `[ 42% 18423/43820 2m31s remaining] //frameworks/base:...`
/// - CMake: `[ 42%] Building CXX object foo.cpp.o`
/// - Ninja: `[120/400] Compiling foo.c`
fn parse_soong_or_cmake_or_ninja(line: &str) -> Option<ParsedProgress> {
    let rest = line.strip_prefix('[')?;
    let close = rest.find(']')?;
    let header = rest[..close].trim();
    let tail = rest[close + 1..].trim();
    let label = (!tail.is_empty()).then(|| tail.chars().take(120).collect::<String>());

    let tokens: Vec<&str> = header.split_whitespace().collect();
    if tokens.is_empty() {
        return None;
    }

    // Case 1: `[ 42% 18423/43820 ...]` or `[ 42%]`
    if let Some(pct_str) = tokens[0].strip_suffix('%') {
        if let Ok(pct) = pct_str.parse::<u8>() {
            let mut detail = None;
            let mut eta = None;
            for (idx, tok) in tokens.iter().enumerate().skip(1) {
                if tok.contains('/')
                    && tok
                        .split('/')
                        .all(|p| p.chars().all(|c| c.is_ascii_digit()))
                {
                    detail = Some((*tok).to_string());
                } else if tokens.get(idx + 1).copied() == Some("remaining") {
                    eta = parse_compact_duration(tok);
                }
            }
            return Some(ParsedProgress {
                state: ProgressState::Running,
                percent: Some(pct.min(100)),
                label,
                detail,
                eta,
            });
        }
    }

    // Case 2: Ninja `[120/400] ...`
    if tokens.len() == 1 {
        if let Some((done_s, total_s)) = tokens[0].split_once('/') {
            if let (Ok(done), Ok(total)) = (done_s.parse::<u64>(), total_s.parse::<u64>()) {
                if total > 0 && done <= total {
                    let pct = ((done * 100) / total).min(100) as u8;
                    return Some(ParsedProgress {
                        state: ProgressState::Running,
                        percent: Some(pct),
                        label,
                        detail: Some(tokens[0].to_string()),
                        eta: None,
                    });
                }
            }
        }
    }

    None
}

/// Parses `git clone` / `git fetch` progress lines like `Receiving objects:  42% (123/290)`.
fn parse_git_progress(line: &str) -> Option<ParsedProgress> {
    let (prefix, rest) = line.split_once(':')?;
    let p_lower = prefix.trim().to_ascii_lowercase();
    let known = p_lower.starts_with("receiving objects")
        || p_lower.starts_with("resolving deltas")
        || p_lower.starts_with("compressing objects")
        || p_lower.starts_with("writing objects")
        || p_lower.starts_with("updating files")
        || p_lower.starts_with("checking out files");
    if !known {
        return None;
    }
    let pct_tok = rest.split_whitespace().next()?;
    let pct: u8 = pct_tok.strip_suffix('%')?.parse().ok()?;
    Some(ParsedProgress {
        state: ProgressState::Running,
        percent: Some(pct.min(100)),
        label: Some(prefix.trim().to_string()),
        detail: Some(rest.trim().to_string()),
        eta: None,
    })
}

/// Parses `rclone --progress` / `--stats`:
/// `Transferred:   1.250 GiB / 2.500 GiB, 50%, 15.000 MiB/s, ETA 1m25s`
fn parse_rclone(line: &str) -> Option<ParsedProgress> {
    let body = line.strip_prefix("Transferred:")?.trim();
    let mut parts = body.split(',').map(str::trim);
    let sizes = parts.next()?;
    let (done_s, total_s) = sizes.split_once('/')?;
    let done = crate::transfer::parse_byte_size(done_s)?;
    let total = crate::transfer::parse_byte_size(total_s)?;
    let pct_str = parts.next()?.strip_suffix('%')?.trim();
    let pct: u8 = pct_str.parse().ok()?;
    if pct > 100 {
        return None;
    }
    let rate_part = parts.next().unwrap_or("");
    let rate_clean: String = rate_part.chars().filter(|c| !c.is_whitespace()).collect();
    let rate_valid = (!rate_clean.is_empty() && crate::transfer::byte_rate(&rate_clean).is_some())
        .then_some(rate_clean)
        .unwrap_or_default();
    let eta = parts
        .find_map(|p| p.strip_prefix("ETA").map(str::trim))
        .and_then(|raw| parse_compact_duration(raw).or_else(|| parse_hms_duration(raw)));
    Some(ParsedProgress {
        state: ProgressState::Running,
        percent: Some(pct),
        label: Some("Uploading".to_string()),
        detail: Some(format!("{done}/{total}|{rate_valid}")),
        eta,
    })
}

/// Parses `aws s3 cp` / `aws s3 sync`:
/// `Completed 128.0 MiB/512.0 MiB (14.0 MiB/s) with 1 file(s) remaining`
fn parse_aws_s3(line: &str) -> Option<ParsedProgress> {
    let rest = line.strip_prefix("Completed ")?;
    let (sizes_part, tail) = rest.split_once('(')?;
    let (done_s, total_s) = sizes_part.trim().split_once('/')?;
    let done = crate::transfer::parse_byte_size(done_s)?;
    let total = crate::transfer::parse_byte_size(total_s)?;
    if total == 0 {
        return None;
    }
    let (rate_raw, _) = tail.split_once(')')?;
    let rate_clean: String = rate_raw.chars().filter(|c| !c.is_whitespace()).collect();
    let rate_valid = crate::transfer::byte_rate(&rate_clean)
        .map(|_| rate_clean)
        .unwrap_or_default();
    let pct = ((done.min(total) as f64 / total as f64) * 100.0)
        .round()
        .clamp(0.0, 100.0) as u8;
    Some(ParsedProgress {
        state: ProgressState::Running,
        percent: Some(pct),
        label: Some("Uploading".to_string()),
        detail: Some(format!("{done}/{total}|{rate_valid}")),
        eta: None,
    })
}

/// Parses `scp` / `sftp` progress lines:
/// `firmware.img                                 42%  420MB  12.4MB/s   00:48 ETA`
fn parse_scp(line: &str) -> Option<ParsedProgress> {
    let tokens: Vec<&str> = line.split_whitespace().collect();
    if tokens.len() < 5 {
        return None;
    }
    let has_eta_suffix = *tokens.last()? == "ETA";
    let base = if has_eta_suffix {
        if tokens.len() < 6 {
            return None;
        }
        tokens.len() - 5
    } else {
        tokens.len() - 4
    };
    let pct: u8 = tokens[base].strip_suffix('%')?.parse().ok()?;
    if pct > 100 {
        return None;
    }
    let _transferred = crate::transfer::parse_byte_size(tokens[base + 1])?;
    let rate_tok = tokens[base + 2];
    if !rate_tok.ends_with("/s") || crate::transfer::byte_rate(rate_tok).is_none() {
        return None;
    }
    let time_tok = tokens[base + 3];
    if !time_tok.contains(':') {
        return None;
    }
    let eta = if has_eta_suffix && pct < 100 {
        parse_hms_duration(time_tok)
    } else {
        None
    };
    Some(ParsedProgress {
        state: ProgressState::Running,
        percent: Some(pct),
        label: Some("Uploading".to_string()),
        detail: Some(rate_tok.to_string()),
        eta,
    })
}

/// Parses `aria2c` lines: `[#abc123 1.2GiB/3.0GiB(40%) CN:4 DL:45MiB ETA:40s]`
fn parse_aria2c(line: &str) -> Option<ParsedProgress> {
    if !line.starts_with("[#") {
        return None;
    }
    let open = line.find('(')?;
    let close = line[open + 1..].find("%)")?;
    let pct: u8 = line[open + 1..open + 1 + close].trim().parse().ok()?;
    let eta = line
        .split_whitespace()
        .find_map(|tok| tok.strip_prefix("ETA:").map(|v| v.trim_end_matches(']')))
        .and_then(parse_compact_duration);
    let speed = line
        .split_whitespace()
        .find(|tok| tok.starts_with("DL:") || tok.starts_with("UL:"))
        .map(|s| s.trim_end_matches(']').to_string());
    let sizes = line[..open]
        .split_whitespace()
        .last()
        .and_then(|tok| tok.split_once('/'))
        .and_then(|(a, b)| {
            Some((
                crate::transfer::parse_byte_size(a)?,
                crate::transfer::parse_byte_size(b)?,
            ))
        });
    let detail = match (sizes, speed) {
        (Some((done, total)), Some(rate)) => Some(format!("{done}/{total}|{rate}")),
        (Some((done, total)), None) => Some(format!("{done}/{total}|")),
        (None, speed) => speed,
    };
    Some(ParsedProgress {
        state: ProgressState::Running,
        percent: Some(pct.min(100)),
        label: Some("Downloading".to_string()),
        detail,
        eta,
    })
}

/// Parses `wget` progress lines containing `42%[` or `42% [` and optional `eta 1m 20s`.
fn parse_wget(line: &str) -> Option<ParsedProgress> {
    if !line.contains("%[") && !line.contains("% [") {
        return None;
    }
    let pct = line.split_whitespace().find_map(|tok| {
        tok.strip_suffix('%')
            .or_else(|| tok.split('%').next().filter(|_| tok.contains("%[")))
            .and_then(|n| n.parse::<u8>().ok())
    })?;
    let eta = line
        .to_ascii_lowercase()
        .find("eta ")
        .and_then(|idx| parse_compact_duration(line[idx + 4..].trim()));
    Some(ParsedProgress {
        state: ProgressState::Running,
        percent: Some(pct.min(100)),
        label: Some("Downloading".to_string()),
        detail: line
            .rsplit_once(']')
            .map(|(_, tail)| tail)
            .unwrap_or_default()
            .split_whitespace()
            .find(|s| s.ends_with("/s") && crate::transfer::byte_rate(s).is_some())
            .map(str::to_owned),
        eta,
    })
}

/// Parses `rsync --info=progress2`: `1,234,567  42%   12.34MB/s    0:01:20`
fn parse_rsync(line: &str) -> Option<ParsedProgress> {
    let tokens: Vec<&str> = line.split_whitespace().collect();
    if tokens.len() < 4 {
        return None;
    }
    let pct: u8 = tokens[1].strip_suffix('%')?.parse().ok()?;
    let count = tokens[0].trim_end_matches(['B', 'i', 'k', 'K', 'M', 'G', 'T']);
    if pct > 100
        || !count.starts_with(|c: char| c.is_ascii_digit())
        || !count
            .bytes()
            .all(|c| c.is_ascii_digit() || matches!(c, b',' | b'.'))
        || !tokens[2].ends_with("/s")
        || crate::transfer::byte_rate(tokens[2]).is_none()
    {
        return None;
    }
    // At the end of each file rsync prints elapsed time in the ETA column.
    let eta = if pct == 100 || line.contains("(xfr#") {
        None
    } else {
        parse_hms_duration(tokens[3])
    };
    Some(ParsedProgress {
        state: ProgressState::Running,
        percent: Some(pct.min(100)),
        label: Some("Syncing".to_string()),
        detail: Some(tokens[2].to_string()),
        eta,
    })
}

/// Parses `curl -#` (`##### 42.5%`) or standard `curl` transfer meter rows.
fn parse_curl_bar(line: &str) -> Option<ParsedProgress> {
    if line.starts_with('#') {
        let pct_str = line.split_whitespace().last()?.strip_suffix('%')?;
        let pct = pct_str.parse::<f64>().ok()?;
        if !(0.0..=100.0).contains(&pct) {
            return None;
        }
        let pct = pct.round() as u8;
        return Some(ParsedProgress {
            state: ProgressState::Running,
            percent: Some(pct),
            label: Some("Downloading".to_string()),
            detail: None,
            eta: None,
        });
    }
    // Standard curl meter: ` 42 100M   42 42.0M    0     0  12.5M      0  0:00:08  0:00:03  0:00:05 12.5M`
    let tokens: Vec<&str> = line.split_whitespace().collect();
    if tokens.len() >= 12 {
        let pct: u8 = tokens[0].parse().ok()?;
        if pct <= 100 && tokens[8].contains(':') && tokens[10].contains(':') {
            let eta = parse_hms_duration(tokens[10]);
            let upload =
                tokens[4].parse::<u8>().ok()? > 0 || (tokens[3] == "0" && tokens[5] != "0");
            return Some(ParsedProgress {
                state: ProgressState::Running,
                percent: Some(pct),
                label: Some(if upload { "Uploading" } else { "Downloading" }.to_string()),
                detail: crate::transfer::byte_rate(tokens[11]).map(|_| format!("{}/s", tokens[11])),
                eta,
            });
        }
    }
    None
}

/// Parses compact durations like `2m31s`, `1h 04m`, `45s`, `1m 20s`.
pub fn parse_compact_duration(raw: &str) -> Option<Duration> {
    let mut total_secs: u64 = 0;
    let mut num = String::new();
    let mut found = false;
    for ch in raw.chars() {
        if ch.is_ascii_digit() {
            num.push(ch);
        } else if ch.is_ascii_whitespace() {
            continue;
        } else {
            let value: u64 = num.parse().ok()?;
            num.clear();
            match ch.to_ascii_lowercase() {
                'h' => {
                    total_secs = total_secs.checked_add(value.checked_mul(3600)?)?;
                    found = true;
                }
                'm' => {
                    total_secs = total_secs.checked_add(value.checked_mul(60)?)?;
                    found = true;
                }
                's' => {
                    total_secs = total_secs.checked_add(value)?;
                    found = true;
                }
                _ => break,
            }
        }
    }
    found.then(|| Duration::from_secs(total_secs))
}

fn parse_hms_duration(raw: &str) -> Option<Duration> {
    if raw.contains("--") {
        return None;
    }
    let parts: Vec<u64> = raw
        .split(':')
        .map(|p| p.parse::<u64>().ok())
        .collect::<Option<Vec<_>>>()?;
    match parts.as_slice() {
        [h, m, s] if *m < 60 && *s < 60 => Some(Duration::from_secs(
            h.checked_mul(3600)?.checked_add(m * 60 + s)?,
        )),
        [m, s] if *s < 60 => Some(Duration::from_secs(m.checked_mul(60)?.checked_add(*s)?)),
        _ => None,
    }
}

fn strip_ansi_sgr(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    let mut chars = input.chars().peekable();
    while let Some(c) = chars.next() {
        if c == '\x1b' && chars.peek() == Some(&'[') {
            chars.next();
            for next in chars.by_ref() {
                if ('@'..='~').contains(&next) {
                    break;
                }
            }
        } else {
            out.push(c);
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_android_soong_ninja_and_cmake() {
        let soong =
            parse_progress_line("[ 42% 18423/43820 2m31s remaining] //frameworks/base:core")
                .unwrap();
        assert_eq!(soong.percent, Some(42));
        assert_eq!(soong.detail.as_deref(), Some("18423/43820"));
        assert_eq!(soong.eta, Some(Duration::from_secs(151)));
        assert_eq!(soong.label.as_deref(), Some("//frameworks/base:core"));

        let ninja = parse_progress_line("[120/400] Compiling super.c").unwrap();
        assert_eq!(ninja.percent, Some(30));
        assert_eq!(ninja.label.as_deref(), Some("Compiling super.c"));

        let cmake = parse_progress_line("[ 75%] Linking CXX executable oneios-tool").unwrap();
        assert_eq!(cmake.percent, Some(75));
        assert_eq!(
            cmake.label.as_deref(),
            Some("Linking CXX executable oneios-tool")
        );
    }

    #[test]
    fn parses_downloads_and_git_clone() {
        let git =
            parse_progress_line("Receiving objects:  64% (192/300), 12.4 MiB | 8.2 MiB/s").unwrap();
        assert_eq!(git.percent, Some(64));
        assert_eq!(git.label.as_deref(), Some("Receiving objects"));

        let wget = parse_progress_line("firmware.zip  55%[======>   ] 412.5M 22.1MB/s eta 1m 20s")
            .unwrap();
        assert_eq!(wget.percent, Some(55));
        assert_eq!(wget.eta, Some(Duration::from_secs(80)));

        let curl = parse_progress_line("##################### 42.5%").unwrap();
        assert_eq!(curl.percent, Some(43));

        let curl_meter = parse_progress_line(
            " 42 100M   42 42.0M    0     0  12.5M      0  0:00:08  0:00:03  0:00:05 12.5M",
        )
        .unwrap();
        assert_eq!(curl_meter.percent, Some(42));
        assert_eq!(curl_meter.eta, Some(Duration::from_secs(5)));

        let aria =
            parse_progress_line("[#abc123 1.2GiB/3.0GiB(40%) CN:4 DL:45MiB ETA:40s]").unwrap();
        assert_eq!(aria.percent, Some(40));
        assert_eq!(aria.eta, Some(Duration::from_secs(40)));

        let rsync = parse_progress_line("1,234,567  80%   12.34MB/s    0:01:20").unwrap();
        assert_eq!(rsync.percent, Some(80));
        assert_eq!(rsync.eta, Some(Duration::from_secs(80)));
    }

    #[test]
    fn parses_osc94() {
        let p = parse_progress_line("\x1b]9;4;1;88;Signing APK\x07").unwrap();
        assert_eq!(p.state, ProgressState::Running);
        assert_eq!(p.percent, Some(88));
        assert_eq!(p.label.as_deref(), Some("Signing APK"));
    }
}
