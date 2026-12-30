# akcode-progress

Lightweight Rust crate (v0.4.1) with **zero mandatory dependencies** for reporting live progress (0–100%), parallel build lanes, file upload/download transfers with AK Code UI display options, EWMA ETAs, and cross-platform process-tree resource telemetry (CPU %, RAM, Peak RAM, Disk I/O, process & thread counts) directly into **AK Code** (Web, Desktop Dock/Taskbar, Mobile, `/system` Active Builds) as well as standard **OSC `9;4`** terminals (Ghostty, Windows Terminal, iTerm2).

CPU usage is a percentage of the machine’s total available logical CPU capacity. On an eight-core machine, two fully occupied logical cores account for 25%. For custom reports, pass `cpu_percent` in the range 0–100.

## Features

- **Zero mandatory dependencies** — pure Rust `std` across Linux, macOS, and Windows; compiles in milliseconds.
- **Multi-build & parallel lanes (`BuildReporter`, `LaneHandle`):** Report multiple concurrent builds and independent parallel lanes (`kernel`, `runtime`, `apk`, `kit`) with automatic weighted overall percentage, max-active-lane ETA, and per-lane EWMA throughput/ETA.
- **Single-lane subprocess upserts (`LaneUpsertReporter`):** Independent child worker processes can post `laneId` + `laneLabel` updates to a shared build `id` without overwriting sibling lanes.
- **Cross-platform process-tree resource telemetry (`feature = "resources"`, enabled by default):**
  - **Linux:** pure-Rust `/proc/<pid>/{stat,status,io}` tree walker (zero subprocesses).
  - **macOS:** direct `libSystem` (`proc_listallpids`, `proc_pidinfo`, `proc_pid_rusage`) tree walker.
  - **Windows:** direct Win32 (`CreateToolhelp32Snapshot`, `GetProcessMemoryInfo`, `GetProcessTimes`, `GetProcessIoCounters`) tree walker.
- **Dual transport (automatic):**
  - **Local HTTP (`T3CODE_PROGRESS_URL` / `AKCODE_PROGRESS_URL`):** Coalesced non-blocking JSON updates (throttled to <=4 Hz, flushed immediately on state changes, `finish()`, `fail()`, and `Drop`) with bearer token auth (`T3CODE_PROGRESS_TOKEN` / `AKCODE_PROGRESS_TOKEN`).
  - **Remote reporting** supports a verified Tailscale connection on Linux and an optional HTTPS transport for T3 Connect or another trusted AK Code host.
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

#### Upload and download meters

`lane.feed_line(line)` recognizes `rsync`, `curl`, `wget`, `aria2c`, `rclone`, `aws s3`, and `scp`/`sftp` transfer meters. A sample updates the percentage, byte counters (`current`/`total` in `B` when known), numeric `rate` in `B/s`, and remaining time. Meters can change speed several times at the same percentage. Unknown rates stay empty. Use `parse_transfer_line` when your log also contains unrelated messages or when you know the transfer direction.

```rust
use akcode_progress::{parse_transfer_line, BuildReporter, BuildState};

let build = BuildReporter::new("rom-upload", "Release");
let lane = build.lane("upload", "SourceForge");
if let Some(sample) = parse_transfer_line("893,517,824B 26% 5.40MB/s 0:07:34") {
    lane.set_transfer(&sample);
    build.set_detail("Uploading to SourceForge");
}
lane.set_state(BuildState::Indeterminate);
build.set_detail("Checking remote checksums");
// Finish or fail the job after verification.
```

#### Streaming uploads, downloads & AK Code UI display options

Wrap any `std::io::Read` or `std::io::Write` stream with `lane.wrap_reader(...)` / `lane.wrap_writer(...)` (or coordinate multi-file transfers with `build.upload_batch(...)` and `build.download_batch(...)`) for throttled live byte counters, EWMA throughput, ETA, resume offsets, retries without losing sibling progress, stall states, and post-transfer verification.

Use `UiOptions::compact_transfer()` to start collapsed or `UiOptions::detailed_transfer()` to show the files immediately. Both show byte counts, speed and time remaining, and hide system resources. Override any field with `.show_speed(bool)`, `.show_eta(bool)`, `.show_bytes(bool)` or `.show_resources(bool)`. Start with `UiOptions::new()` to set only individual fields.

`BuildReporter`, `LaneHandle` and `LaneUpsertReporter` support `.with_kind(TransferKind::Upload)`, `.with_kind(TransferKind::Download)` or `.with_kind(TransferKind::Build)`. Streaming adapters and batches infer the direction. A batch sets `.with_ui_options(...)` and `.with_transfer_target(...)` on its parent build. To distinguish concurrent transfers, set these on the individual files. Use short display labels for targets. Never include access tokens, signed URLs or private paths.

The complete [upload](examples/upload_batch.rs) and [download](examples/download_batch.rs) examples use in-memory streams. Run them in an AK Code terminal with `cargo run --example upload_batch` or `cargo run --example download_batch`.

```rust
use std::io;
use akcode_progress::{BuildReporter, UiOptions};

let build = BuildReporter::new("release-upload", "AK Code 1.0.7");
let batch = build
    .upload_batch(1, dmg_size)
    .with_stage_prefix("Uploading to GitHub")
    .with_transfer_target("GitHub Release v1.0.7")
    .with_ui_options(UiOptions::detailed_transfer())
    .with_summary_lane("total", "All Artifacts");

let dmg = batch
    .start_file("dmg", "AK-Code-1.0.7-arm64.dmg", dmg_size)
    .with_transfer_target("releases/AK-Code-1.0.7-arm64.dmg");
let mut reader = dmg.wrap_reader(file).with_offset(resume_offset);
io::copy(&mut reader, &mut http_body)?;
dmg.verifying("Verifying SHA-256");
dmg.finish();

batch.finish("Published verified asset");
build.finish();
```

For downloads use `build.download_batch(...)` and `file.wrap_writer(...)`.

```rust
use std::io::Write;
use akcode_progress::{BuildReporter, UiOptions};

let build = BuildReporter::new("firmware-download", "Firmware 2.4.0");
let batch = build
    .download_batch(1, image_size)
    .with_transfer_target("cdn.example.com")
    .with_ui_options(UiOptions::compact_transfer().show_eta(true));

let img = batch.start_file("boot", "boot.img", image_size);
let mut writer = img.wrap_writer(out_file);
writer.write_all(&bytes)?;
writer.flush()?;
img.finish();
build.finish();
```

AK Code's **Transfer display** switches take priority over reporter settings for the current client session. **Reset to defaults** restores the reporter settings. A file inherits any options it leaves unset from its parent build. These switches control presentation only. Keep numeric data in structured measurements so the user can hide it without losing the stage label.

**Upgrading from 0.3** — `kind`, `transferTarget` and `ui` are optional on the wire. Existing callers that construct `BuildPayload`, `LanePayload` or `SingleLanePayload` with Rust struct literals should add `kind: None`, `transfer_target: None` and `ui: None`. The reporter APIs handle them automatically. Use `sample.detail(stage)` only for plain-text output when you want measurements embedded in a string.

Pass a fixed, trusted stage name to `detail`. A 100% transfer sample leaves the job running. Switching to indeterminate clears the old percentage, rate and ETA. Label each transfer separately when uploads and downloads overlap.

#### Finish, cancel or replace work

A `BuildReporter` owns a complete lane list. Use `build.remove_lane("upload")` to retire a stage while the same job continues. Removing the final lane sends an empty list. Independent workers sharing a build ID should use `LaneUpsertReporter` instead.

Call `build.cancel()` when the operator stops a job. AK Code can withdraw an active build only for the matching thread and reporter attempt. A delayed cancellation from a previous attempt cannot dismiss its replacement. A shared task with independent lane updates retains its siblings. A cancelled job does not enter successful build history. Older servers reject this operation and expire stale rows on their usual timer. Without a thread ID the reporter records a failure. Use `build.fail(reason)` for genuine failures and `build.finish()` only after verifying the result.

#### Recover a failed lane

Keep the same build and lane IDs while a step is being retried. After `lane.fail("Connection lost")`, call `lane.retry("Checking submission")` before reporting new progress. This clears the old failure, counters, worker PID and estimates. Reattach a new worker with `set_pid` if needed.

If another service confirms that a failed step actually succeeded, call `lane.recover("Accepted")` directly on the failed lane. Both calls return `false` for a duplicate or a finalized build. Other lanes retain their progress. Call `build.finish()` only after all retries are resolved. Use `build.fail(reason)` for a terminal failure.

#### Retrying a build

Reuse a job ID so AK Code replaces the previous failed or finished entry when
the next attempt starts. Send an initial running or indeterminate update before
work begins. Give concurrent builds different keys, such as a model and target.

```rust
use akcode_progress::{BuildReporter, EnvConfig};

let config = EnvConfig::from_env();
let id = config.build_id_for("android-project", "p3s-recovery");
let build = BuildReporter::new(id, "Recovery · SM-G998B");
build.set_detail("Preparing recovery");
// Run the build, then call finish() or fail() with the actual result.
build.finish();
```

The ID uses the destination thread, group, workspace and job key. The terminal
is a fallback when there is no thread. The workspace can be a canonical checkout
path or a shared name across workers. An explicit `AKCODE_PROGRESS_BUILD_ID`
overrides this choice. Use a distinct override for each simultaneous job.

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

## Reporting to this machine

Use the environment injected by AK Code. This works when the UI is on a different computer or phone but the build runs on the server hosting its thread. Leave the remote settings unset.

Loopback and explicit `with_http_url` targets retain their usual behavior. For a server bound exclusively to a local interface such as the machine's own Tailscale address, the crate requires an enabled session, thread ID and token. The numeric `T3CODE_PROGRESS_URL` must exactly match `http://<T3CODE_HOST>:<T3CODE_PORT>/api/progress`. The reporter checks the OS-selected source address and both ends of the TCP connection before sending credentials. Overriding the URL alone cannot authorize a network peer.

## Reporting from another build machine

Choose the receiving environment's endpoint and pass the following variables **together**, scoped to the reporter process. Use a trusted job environment or secret manager. Keep tokens out of arguments, build logs, project files and shell profiles.

| Variable | Value on the build machine |
| --- | --- |
| `AKCODE_PROGRESS_REMOTE_URL` | Exact destination URL ending in `/api/progress` |
| `AKCODE_PROGRESS_REMOTE_TOKEN` | The destination server's current progress token |
| `AKCODE_PROGRESS_REMOTE_THREAD_ID` | The destination's thread ID |
| `AKCODE_PROGRESS_REMOTE_TERMINAL_ID` | Optional terminal ID on the destination |

Obtain the token and thread ID from the destination job's injected `T3CODE_PROGRESS_TOKEN` and `T3CODE_THREAD_ID`. The token can write progress to that server. Share it only with a trusted worker and refresh it when the server restarts. Pairing codes, account credentials and tunnel credentials cannot substitute for a progress token.

- **Tailscale on Linux** works with the default features. Use a numeric peer URL such as `http://100.64.0.42:3773/api/progress` or `http://[fd7a:115c:a1e0::42]:3773/api/progress`. The local daemon at `/var/run/tailscale/tailscaled.sock` must confirm a [Tailscale dial](https://github.com/tailscale/tailscale/blob/main/ipn/localapi/localapi.go) before each request. A direct-dial response, missing socket or unsupported daemon stops delivery. The IP range alone is insufficient.
- **T3 Connect and other HTTPS hosts** require `features = ["https"]` on the crate dependency. Use the trusted environment's **HTTPS tunnel origin** followed by `/api/progress`, for example `https://your-environment.example/api/progress`. Use the actual environment hostname obtained from your link. A dashboard, pairing link or relay address leads to a different service. The endpoint must accept the progress API. HTTPS also works for a Tailscale Serve hostname with a valid certificate. The client verifies the certificate, ignores proxy settings and never follows redirects.

Any remote setting selects a separate v2 session. Incomplete or invalid settings disable HTTP reporting without borrowing credentials or thread IDs from the local job. Process IDs are omitted on remote requests so the destination cannot sample an unrelated process. Resource metrics collected on the build machine can still be sent. Choose a unique build ID for concurrent workers unless they deliberately update different lanes of one build.

## Checking delivery

`EnvConfig::from_env().has_http_target()` checks configuration without posting. `AKCODE_PROGRESS_DEBUG=1` writes the first HTTP result and subsequent changes to stderr, omitting URLs, tokens, headers and payloads. HTTP 200 indicates backend acceptance. Check the destination thread's live counters separately. HTTP 401 usually means the destination token needs refreshing. A missing status can indicate an unreachable host, a declined Tailscale route or TLS validation failure.

The worker retains the newest pending update during a slow connection and flushes the final state on completion. The single-task API uses the v2 state names and thread fields when the server advertises v2. Legacy v1 serialization stays available. For CI, use `TransportMode::HttpOnly` to keep OSC text out of redirected logs.

Run `cargo test --all-features` to exercise all transports. On Linux the HTTPS test needs the OpenSSL CLI to generate a one-use in-memory certificate. The tests use isolated sockets and require no remote account.

## Environment Variables

| Variable | Purpose |
| --- | --- |
| `T3CODE_PROGRESS_URL` / `AKCODE_PROGRESS_URL` | Local HTTP endpoint injected automatically by AK Code (e.g. `http://127.0.0.1:3773/api/progress`) |
| `T3CODE_PROGRESS_TOKEN` / `AKCODE_PROGRESS_TOKEN` | Bearer token sent in `Authorization: Bearer <token>` |
| `T3CODE_THREAD_ID` / `T3CODE_TERMINAL_ID` | Attached automatically to AK Code v2 payloads |
| `AKCODE_PROGRESS` | Set to `0` or `false` to disable all emission; `1` to opt in explicitly |
| `AKCODE_PROGRESS_VERSION` | Protocol hint (`2` for AK Code v2 multi-build / multi-lane payloads) |
| `AKCODE_PROGRESS_BUILD_ID` / `AKCODE_PROGRESS_GROUP_ID` | Default build `id` and `groupId` when omitted |
