//! OSC 9;4 terminal progress escape sequence formatting and AK Code v2 build/lane states.
//!
//! Supported natively by AK Code, Ghostty, Windows Terminal, ConEmu, and iTerm2:
//! `ESC ] 9 ; 4 ; <state> ; <percent> [; <label>] BEL`

/// OSC 9;4 progress state codes (v0.1 API).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProgressState {
    /// Hide / clear the progress indicator (`state = 0`).
    Clear,
    /// Normal active progress (`state = 1`).
    Running,
    /// Error state (`state = 2`).
    Error,
    /// Indeterminate / busy spinner (`state = 3`).
    Indeterminate,
    /// Paused / warning state (`state = 4`).
    Paused,
}

impl ProgressState {
    /// Numeric OSC 9;4 state code.
    pub const fn osc_code(self) -> u8 {
        match self {
            Self::Clear => 0,
            Self::Running => 1,
            Self::Error => 2,
            Self::Indeterminate => 3,
            Self::Paused => 4,
        }
    }

    /// JSON wire name used by AK Code v1 loopback progress API.
    pub const fn wire_name(self) -> &'static str {
        match self {
            Self::Clear => "done",
            Self::Running => "running",
            Self::Error => "error",
            Self::Indeterminate => "indeterminate",
            Self::Paused => "paused",
        }
    }

    /// Converts to the AK Code v2 [`BuildState`].
    pub const fn to_build_state(self) -> BuildState {
        match self {
            Self::Clear => BuildState::Completed,
            Self::Running => BuildState::Normal,
            Self::Error => BuildState::Error,
            Self::Indeterminate => BuildState::Indeterminate,
            Self::Paused => BuildState::Paused,
        }
    }
}

/// AK Code v2 wire states for multi-build and multi-lane progress reporting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum BuildState {
    /// Active determinate progress (`"normal"`).
    Normal,
    /// Active indeterminate / busy progress (`"indeterminate"`).
    Indeterminate,
    /// Failed build or lane (`"error"`).
    Error,
    /// Paused build or lane (`"paused"`).
    Paused,
    /// Finished build or lane (`"completed"`).
    Completed,
}

impl BuildState {
    /// Exact JSON wire value expected by AK Code v2 `POST /api/progress`.
    pub const fn wire_name(self) -> &'static str {
        match self {
            Self::Normal => "normal",
            Self::Indeterminate => "indeterminate",
            Self::Error => "error",
            Self::Paused => "paused",
            Self::Completed => "completed",
        }
    }

    /// Maps this build/lane state to an OSC 9;4 [`ProgressState`].
    pub const fn to_osc_state(self) -> ProgressState {
        match self {
            Self::Normal => ProgressState::Running,
            Self::Indeterminate => ProgressState::Indeterminate,
            Self::Error => ProgressState::Error,
            Self::Paused => ProgressState::Paused,
            Self::Completed => ProgressState::Clear,
        }
    }

    /// True if this state represents an active (non-terminal) build or lane.
    pub const fn is_active(self) -> bool {
        matches!(self, Self::Normal | Self::Indeterminate | Self::Paused)
    }

    /// True if this state is terminal (`Completed` or `Error`).
    pub const fn is_terminal(self) -> bool {
        matches!(self, Self::Completed | Self::Error)
    }
}

impl From<ProgressState> for BuildState {
    fn from(value: ProgressState) -> Self {
        value.to_build_state()
    }
}

/// Strips control characters and OSC delimiters so arbitrary text cannot break terminal state.
pub fn sanitize_osc_text(text: &str, max_chars: usize) -> String {
    text.chars()
        .filter(|&c| !c.is_control() && c != ';' && c != '\x07' && c != '\x1b')
        .take(max_chars)
        .collect::<String>()
        .trim()
        .to_string()
}

/// Formats an OSC 9;4 escape sequence.
///
/// Includes an optional sanitized label in the 4th semicolon-delimited field,
/// which AK Code reads for display while standard OSC 9;4 terminals ignore extra fields safely.
pub fn format_osc94(state: ProgressState, percent: Option<u8>, label: Option<&str>) -> String {
    let code = state.osc_code();
    let pct = percent.unwrap_or(0).min(100);
    if state == ProgressState::Clear {
        return "\x1b]9;4;0;0\x07".to_string();
    }
    if let Some(raw_label) = label {
        let clean = sanitize_osc_text(raw_label, 120);
        if !clean.is_empty() {
            return format!("\x1b]9;4;{code};{pct};{clean}\x07");
        }
    }
    format!("\x1b]9;4;{code};{pct}\x07")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_standard_and_labeled_osc94() {
        assert_eq!(
            format_osc94(ProgressState::Clear, None, None),
            "\x1b]9;4;0;0\x07"
        );
        assert_eq!(
            format_osc94(ProgressState::Running, Some(42), None),
            "\x1b]9;4;1;42\x07"
        );
        assert_eq!(
            format_osc94(
                ProgressState::Running,
                Some(150),
                Some("Building;ROM\x07\n")
            ),
            "\x1b]9;4;1;100;BuildingROM\x07"
        );
        assert_eq!(
            format_osc94(ProgressState::Indeterminate, None, Some("Syncing")),
            "\x1b]9;4;3;0;Syncing\x07"
        );
    }

    #[test]
    fn build_state_wire_names_match_akcode_v2() {
        assert_eq!(BuildState::Normal.wire_name(), "normal");
        assert_eq!(BuildState::Indeterminate.wire_name(), "indeterminate");
        assert_eq!(BuildState::Error.wire_name(), "error");
        assert_eq!(BuildState::Paused.wire_name(), "paused");
        assert_eq!(BuildState::Completed.wire_name(), "completed");
        assert!(BuildState::Normal.is_active());
        assert!(BuildState::Completed.is_terminal());
        assert!(BuildState::Error.is_terminal());
    }
}
