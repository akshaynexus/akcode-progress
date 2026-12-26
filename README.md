# akcode-progress

Lightweight, **zero-dependency** Rust crate for reporting live progress (0–100%), stages, and ETA from CLI tools (like `oneios-tool`, Android ROM build wrappers, downloaders, and installers) directly into **AK Code** (Web, Desktop Dock/Taskbar, Mobile, Live Activities) as well as standard **OSC `9;4`** terminals (Ghostty, Windows Terminal, iTerm2).

## Features

- **Zero mandatory dependencies** — pure Rust `std`, compiles in milliseconds.
- **Dual transport (automatic):**
  - **Direct loopback HTTP (`T3CODE_PROGRESS_URL` / `AKCODE_PROGRESS_URL`):** When run inside AK Code, sends non-blocking coalesced JSON updates on a background thread (with bearer token auth via `T3CODE_PROGRESS_TOKEN` / `AKCODE_PROGRESS_TOKEN`) — never slows down tight loops.
  - **OSC `9;4` escape sequences:** Emits `\x1b]9;4;<state>;<percent>;<label>\x07` to `stderr`, so progress works seamlessly across AK Code, Ghostty, Windows Terminal, iTerm2, and SSH/Docker sessions.
- **Built-in EWMA ETA estimator:** Smooths velocity across ticks to avoid wild startup jitter, with explicit `set_eta(...)` overrides when the tool knows exact remaining time.
- **RAII auto-cleanup:** Automatically clears progress on `Drop` so early returns or errors never leave stuck progress bars.
- **Multi-stage pipelines (`StageProgress`):** Ideal for multi-step tools like `oneios-tool` (`Download → Extract → Patch → Pack → Sign`).
- **Subprocess output parser (`parse_progress_line`):** Parses progress/ETA from Android ROM Soong (`[ 42% 18423/43820 2m31s remaining]`), Ninja (`[120/400]`), CMake (`[ 42%]`), `curl`, `wget`, `aria2c`, `rsync`, `git clone/fetch`, and OSC `9;4`.
- **Optional `indicatif` bridge** (`features = ["indicatif"]`).

## Quick Start

Add to your `Cargo.toml` (for example in `oneios-tool`):

```toml
[dependencies]
akcode-progress = { git = "https://github.com/akshaynexus/akcode-progress" }
```

### 1. Simple progress bar with automatic ETA

```rust
use akcode_progress::Progress;

fn main() {
    let mut p = Progress::new("Flashing OneIOS image").with_total(100);
    for step in 0..=100 {
        p.set(step);
        std::thread::sleep(std::time::Duration::from_millis(30));
    }
    p.finish();
}
```

### 2. Multi-stage pipeline (`oneios-tool` / ROM builds)

```rust
use akcode_progress::StageProgress;

fn main() {
    let mut pipe = StageProgress::new(
        "OneIOS Release",
        &["Download base ROM", "Patch system", "Pack super.img", "Sign & verify"],
    );

    pipe.enter_stage(0);
    pipe.set_stage_percent(50); // reports overall % + stage label + ETA

    pipe.enter_stage(1);
    pipe.set_stage_detail("Applying overlay patches");
    pipe.set_stage_percent(100);

    pipe.finish();
}
```

### 3. Iterator adapter

```rust
use akcode_progress::ProgressIteratorExt;

for item in items.iter().with_ak_progress("Patching APKs") {
    process(item);
}
```

### 4. Forwarding subprocess output (`curl`, `wget`, `git clone`, `ninja`, Android Soong)

```rust
use akcode_progress::Progress;
use std::io::{BufRead, BufReader};
use std::process::{Command, Stdio};

let mut progress = Progress::new("Android ROM build");
let mut child = Command::new("m")
    .arg("bacon")
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .spawn()?;

if let Some(stdout) = child.stdout.take() {
    for line in BufReader::new(stdout).lines().map_while(Result::ok) {
        progress.feed_line(&line);
    }
}
progress.finish();
```

### 5. Optional `indicatif` bridge

Enable the feature:

```toml
akcode-progress = { git = "https://github.com/akshaynexus/akcode-progress", features = ["indicatif"] }
```

```rust
use akcode_progress::IndicatifBridge;
use indicatif::ProgressBar;

let pb = ProgressBar::new(100);
let mut bridge = IndicatifBridge::new("Downloading firmware", &pb);
for _ in 0..100 {
    pb.inc(1);
    bridge.sync(&pb);
}
bridge.finish();
```

## Environment Variables

| Variable | Purpose |
| --- | --- |
| `T3CODE_PROGRESS_URL` / `AKCODE_PROGRESS_URL` | Loopback HTTP endpoint injected automatically by AK Code |
| `T3CODE_PROGRESS_TOKEN` / `AKCODE_PROGRESS_TOKEN` | Per-thread bearer token injected automatically by AK Code |
| `T3CODE_THREAD_ID` | Active thread identifier injected by AK Code |
| `AKCODE_PROGRESS=0` | Disables all progress emission (OSC and HTTP) |
