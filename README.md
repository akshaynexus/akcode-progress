# akcode-progress

Lightweight, **zero-dependency** Rust crate (v0.2.0) for reporting live progress (0–100%), parallel build lanes, EWMA ETAs, and cross-platform process-tree resource telemetry (CPU %, RAM, Peak RAM, Disk I/O, process & thread counts) directly into **AK Code** (Web, Desktop Dock/Taskbar, Mobile, `/system` Active Builds) as well as standard **OSC `9;4`** terminals (Ghostty, Windows Terminal, iTerm2).

## Features

- **Zero mandatory dependencies** — pure Rust `std` across Linux, macOS, and Windows; compiles in milliseconds.
- **Multi-build & parallel lanes (`BuildReporter`, `LaneHandle`):** Report multiple concurrent builds and independent parallel lanes (`kernel`, `runtime`, `apk`, `kit`) with automatic weighted overall percentage, max-active-lane ETA, and per-lane EWMA throughput/ETA.
- **Single-lane subprocess upserts (`LaneUpsertReporter`):** Independent child worker processes can post `laneId` + `laneLabel` updates to a shared build `id` without overwriting sibling lanes.
- **Cross-platform process-tree resource telemetry (`feature = "resources"`, enabled by default):**
  - **Linux:** pure-Rust `/proc/<pid>/{stat,status,io}` tree walker (zero subprocesses).
  - **macOS:** direct `libSystem` (`proc_listallpids`, `proc_pidinfo`, `proc_pid_rusage`) tree walker.
  - **Windows:** direct Win32 (`CreateToolhelp32Snapshot`, `GetProcessMemoryInfo`, `GetProcessTimes`, `GetProcessIoCounters`) tree walker.
- **Dual transport (automatic):**
  - **Direct loopback HTTP (`T3CODE_PROGRESS_URL` / `AKCODE_PROGRESS_URL`):** Coalesced non-blocking JSON updates (throttled to <=4 Hz, flushed immediately on state changes, `finish()`, `fail()`, and `Drop`) with bearer token auth (`T3CODE_PROGRESS_TOKEN` / `AKCODE_PROGRESS_TOKEN`).
  - **OSC `9;4` escape sequences:** Emits aggregate `\x1b]9;4;<state>;<percent>;<label>\x07` to `stderr` when running outside AK Code or on standard OSC `9;4` terminals.
- **100% v0.1 backwards compatible:** `Progress` (`ProgressReporter`), `StageProgress`, `ProgressIteratorExt`, `parse_progress_line`, and `IndicatifBridge` continue working unchanged.
- **Optional `indicatif` bridges** (`features = ["indicatif"]`): `IndicatifBridge` (single bar) and `IndicatifMultiBridge` (multi-lane `MultiProgress`).

## Quick Start

Add to your `Cargo.toml`:

```toml
[dependencies]
akcode-progress = { git = "https://github.com/akshaynexus/akcode-progress" }
```

### 1. Multi-lane build with live ETAs and resource sampling (`oneios-tool` / ROM builds)

```rust
use akcode_progress::BuildReporter;
use std::time::Duration;

fn main() {
    let build = BuildReporter::new("oneios-release-0.1.123", "oneios-tool · Release v0.1.123")
        .group_id("oneios-release")
        .with_resource_sampling(Duration::from_secs(2));

    let runtime = build.lane("runtime", "Runtime & iKernel");
    let apk = build.lane("apk", "OneiOS Android App");
    let kit = build.lane("kit", "SAPD Kit");

    runtime.set_detail("Compiling ikernel (aarch64-linux-android)");
    runtime.set_progress(120, 400, "crates");

    apk.set_detail(":app:assembleFullDebug");
    apk.set_percent(55.0);

    kit.set_detail("Packing sapd-kit.tar.zst");
    kit.finish();

    runtime.finish();
    apk.finish();
    build.finish();
}
```

### 2. Independent subprocess worker upsert (`laneId` + `laneLabel`)

```rust
use akcode_progress::LaneUpsertReporter;

let mut worker = LaneUpsertReporter::new(
    "build-android-rom-1",
    "oneios-tool · Android ROM",
    "kernel",
    "Kernel (GKI)",
)
.group_id("android-rom");

worker.set_detail("clang drivers/gpu/drm/...");
worker.set_progress(2200, 2500, "objs");
worker.sample_resources();
worker.finish();
```

### 3. Single-task & multi-stage pipelines (v0.1 API)

```rust
use akcode_progress::{Progress, StageProgress};

let mut p = Progress::new("Flashing OneiOS image").with_total(100);
p.set(42);
p.finish();

let mut pipe = StageProgress::new(
    "OneiOS Release",
    &["Download", "Patch", "Pack", "Sign"],
);
pipe.enter_stage(1);
pipe.set_stage_percent(50);
pipe.finish();
```

### 4. `indicatif` multi-progress bridge (`features = ["indicatif"]`)

```rust
use akcode_progress::{BuildReporter, IndicatifMultiBridge};
use indicatif::{MultiProgress, ProgressBar};

let bridge = IndicatifMultiBridge::new(
    MultiProgress::new(),
    BuildReporter::new("build-1", "oneios-tool · Build All"),
);
let lane = bridge.add_lane("kernel", "Kernel", "objs", ProgressBar::new(250));
lane.bar().inc(25);
lane.sync();
lane.finish();
bridge.finish();
```

## Environment Variables

| Variable | Purpose |
| --- | --- |
| `T3CODE_PROGRESS_URL` / `AKCODE_PROGRESS_URL` | Loopback HTTP endpoint injected automatically by AK Code (e.g. `http://127.0.0.1:3773/api/progress`) |
| `T3CODE_PROGRESS_TOKEN` / `AKCODE_PROGRESS_TOKEN` | Bearer token sent in `Authorization: Bearer <token>` |
| `T3CODE_THREAD_ID` / `T3CODE_TERMINAL_ID` | Attached automatically to AK Code v2 payloads |
| `AKCODE_PROGRESS` | Set to `0` or `false` to disable all emission; `1` to opt in explicitly |
| `AKCODE_PROGRESS_VERSION` | Protocol hint (`2` for AK Code v2 multi-build / multi-lane payloads) |
| `AKCODE_PROGRESS_BUILD_ID` / `AKCODE_PROGRESS_GROUP_ID` | Default build `id` and `groupId` when omitted |
