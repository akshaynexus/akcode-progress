//! Cross-platform, zero-dependency, zero-panic process-tree resource telemetry sampler.
//!
//! Walks `root_pid` and all descendant child processes to measure:
//! - Aggregate CPU % of available capacity across all logical processors
//! - Aggregate RSS RAM (`memoryBytes`) and monotonic Peak RSS (`peakMemoryBytes`)
//! - Disk read & write throughput (`diskReadBytesPerSec`, `diskWriteBytesPerSec`)
//! - Process count (`processCount`) and thread count (`threadCount`)
//!
//! Platform backends:
//! - **Linux:** pure-Rust `/proc/<pid>/{stat,status,io}` reader (zero subprocesses, zero crates).
//! - **macOS:** direct `libSystem` FFI (`proc_listallpids`, `proc_pidinfo`, `proc_pid_rusage`).
//! - **Windows:** direct Win32 FFI (`CreateToolhelp32Snapshot`, `GetProcessMemoryInfo`,
//!   `GetProcessTimes`, `GetProcessIoCounters`).

use std::collections::{HashMap, HashSet};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

/// Snapshot of system resources consumed by a build or lane process tree.
#[derive(Debug, Clone, PartialEq)]
pub struct ResourceMetrics {
    /// Share of total CPU capacity, from 0 to 100.
    pub cpu_percent: Option<f64>,
    pub memory_bytes: u64,
    pub peak_memory_bytes: u64,
    pub disk_read_bytes_per_sec: Option<f64>,
    pub disk_write_bytes_per_sec: Option<f64>,
    pub gpu_percent: Option<f64>,
    pub gpu_memory_bytes: Option<u64>,
    pub process_count: u32,
    pub thread_count: u32,
    pub sampled_at: String,
}

#[derive(Debug, Clone, Copy)]
struct PidRawSample {
    cpu_secs: f64,
    rss_bytes: u64,
    hwm_bytes: u64,
    read_bytes: Option<u64>,
    write_bytes: Option<u64>,
    threads: u32,
}

#[derive(Debug, Clone, Copy)]
struct PrevPidSample {
    cpu_secs: f64,
    read_bytes: Option<u64>,
    write_bytes: Option<u64>,
    at: Instant,
}

/// Stateful process-tree sampler tracking per-PID CPU/IO deltas and monotonic peak RSS.
#[derive(Debug, Default)]
pub struct ProcessTreeSampler {
    prev: HashMap<u32, PrevPidSample>,
    logical_cpus: Option<usize>,
    peak_memory_bytes: u64,
}

impl ProcessTreeSampler {
    /// Creates a new sampler with empty history.
    pub fn new() -> Self {
        Self::default()
    }

    /// Samples a single root PID and all of its descendant processes.
    pub fn sample_pid(&mut self, root_pid: u32) -> Option<ResourceMetrics> {
        self.sample_pids(&[root_pid])
    }

    /// Samples the union of process trees rooted at `root_pids` (deduplicating shared descendants).
    pub fn sample_pids(&mut self, root_pids: &[u32]) -> Option<ResourceMetrics> {
        let roots: Vec<u32> = root_pids.iter().copied().filter(|&p| p > 0).collect();
        if roots.is_empty() {
            return None;
        }
        let now = Instant::now();
        let samples = collect_tree_samples(&roots);
        if samples.is_empty() {
            return None;
        }

        let mut total_rss: u64 = 0;
        let mut total_hwm: u64 = 0;
        let mut total_threads: u32 = 0;
        let mut cpu_pct_sum: f64 = 0.0;
        let mut has_cpu_delta = false;
        let mut read_bps_sum: f64 = 0.0;
        let mut has_read_delta = false;
        let mut write_bps_sum: f64 = 0.0;
        let mut has_write_delta = false;

        let mut live_pids = HashSet::with_capacity(samples.len());
        for (pid, sample) in &samples {
            live_pids.insert(*pid);
            total_rss = total_rss.saturating_add(sample.rss_bytes);
            total_hwm = total_hwm.saturating_add(sample.hwm_bytes.max(sample.rss_bytes));
            total_threads = total_threads.saturating_add(sample.threads.max(1));

            if let Some(prev) = self.prev.get(pid) {
                let dt = now.saturating_duration_since(prev.at).as_secs_f64();
                if dt > 0.01 {
                    let dcpu = (sample.cpu_secs - prev.cpu_secs).max(0.0);
                    if dcpu.is_finite() {
                        cpu_pct_sum += (dcpu / dt) * 100.0;
                        has_cpu_delta = true;
                    }
                    if let (Some(cur_r), Some(prev_r)) = (sample.read_bytes, prev.read_bytes) {
                        let dr = cur_r.saturating_sub(prev_r) as f64;
                        read_bps_sum += dr / dt;
                        has_read_delta = true;
                    }
                    if let (Some(cur_w), Some(prev_w)) = (sample.write_bytes, prev.write_bytes) {
                        let dw = cur_w.saturating_sub(prev_w) as f64;
                        write_bps_sum += dw / dt;
                        has_write_delta = true;
                    }
                }
            }

            self.prev.insert(
                *pid,
                PrevPidSample {
                    cpu_secs: sample.cpu_secs,
                    read_bytes: sample.read_bytes,
                    write_bytes: sample.write_bytes,
                    at: now,
                },
            );
        }

        // Prune exited PIDs so history stays bounded on long multi-hour builds.
        self.prev.retain(|pid, _| live_pids.contains(pid));

        let peak_candidate = total_rss.max(total_hwm);
        if peak_candidate > self.peak_memory_bytes {
            self.peak_memory_bytes = peak_candidate;
        }

        Some(ResourceMetrics {
            cpu_percent: has_cpu_delta.then(|| {
                let cpus = self.logical_cpus.get_or_insert_with(|| {
                    std::thread::available_parallelism().map_or(1, |n| n.get())
                });
                host_cpu_percent(cpu_pct_sum, *cpus)
            }),
            memory_bytes: total_rss,
            peak_memory_bytes: self.peak_memory_bytes,
            disk_read_bytes_per_sec: has_read_delta.then(|| round1(read_bps_sum)),
            disk_write_bytes_per_sec: has_write_delta.then(|| round1(write_bps_sum)),
            gpu_percent: None,
            gpu_memory_bytes: None,
            process_count: samples.len() as u32,
            thread_count: total_threads,
            sampled_at: format_utc_timestamp(SystemTime::now()),
        })
    }
}

fn host_cpu_percent(percent: f64, logical_cpus: usize) -> f64 {
    round1(percent / logical_cpus.max(1) as f64).min(100.0)
}

fn round1(v: f64) -> f64 {
    if !v.is_finite() || v < 0.0 {
        0.0
    } else {
        (v * 10.0).round() / 10.0
    }
}

/// Formats a `SystemTime` as ISO-8601 UTC (`YYYY-MM-DDTHH:MM:SS.mmmZ`) with zero dependencies.
pub fn format_utc_timestamp(time: SystemTime) -> String {
    let dur = time.duration_since(UNIX_EPOCH).unwrap_or_default();
    let total_secs = dur.as_secs();
    let millis = dur.subsec_millis();

    let days = (total_secs / 86_400) as i64;
    let secs_of_day = total_secs % 86_400;
    let hour = secs_of_day / 3_600;
    let minute = (secs_of_day % 3_600) / 60;
    let second = secs_of_day % 60;

    // Howard Hinnant's civil-from-days algorithm (proleptic Gregorian calendar).
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = (z - era * 146_097) as u64;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = y + if month <= 2 { 1 } else { 0 };

    format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}.{millis:03}Z")
}

/// Parsed fields from Linux `/proc/<pid>/stat`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcStatInfo {
    pub pid: u32,
    pub ppid: u32,
    pub utime_ticks: u64,
    pub stime_ticks: u64,
    pub num_threads: u32,
}

/// Parses a Linux `/proc/<pid>/stat` line, safely handling process names containing spaces or `)`.
pub fn parse_proc_stat(content: &str) -> Option<ProcStatInfo> {
    let open = content.find('(')?;
    let close = content.rfind(')')?;
    if close <= open {
        return None;
    }
    let pid: u32 = content[..open].trim().parse().ok()?;
    let after = content.get(close + 1..)?.trim();
    // Fields after `(comm)`: 0=state, 1=ppid, ..., 11=utime, 12=stime, ..., 17=num_threads
    let fields: Vec<&str> = after.split_whitespace().collect();
    if fields.len() < 18 {
        return None;
    }
    let ppid: u32 = fields[1].parse().ok()?;
    let utime_ticks: u64 = fields[11].parse().ok()?;
    let stime_ticks: u64 = fields[12].parse().ok()?;
    let num_threads: u32 = fields[17].parse().unwrap_or(1).max(1);
    Some(ProcStatInfo {
        pid,
        ppid,
        utime_ticks,
        stime_ticks,
        num_threads,
    })
}

/// Parsed memory and thread fields from Linux `/proc/<pid>/status`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ProcStatusInfo {
    pub vm_rss_bytes: u64,
    pub vm_hwm_bytes: u64,
    pub threads: Option<u32>,
}

/// Parses `VmRSS`, `VmHWM`, and `Threads` from Linux `/proc/<pid>/status`.
pub fn parse_proc_status(content: &str) -> ProcStatusInfo {
    let mut info = ProcStatusInfo::default();
    for line in content.lines() {
        if let Some(rest) = line.strip_prefix("VmRSS:") {
            if let Some(kb) = rest
                .split_whitespace()
                .next()
                .and_then(|s| s.parse::<u64>().ok())
            {
                info.vm_rss_bytes = kb.saturating_mul(1024);
            }
        } else if let Some(rest) = line.strip_prefix("VmHWM:") {
            if let Some(kb) = rest
                .split_whitespace()
                .next()
                .and_then(|s| s.parse::<u64>().ok())
            {
                info.vm_hwm_bytes = kb.saturating_mul(1024);
            }
        } else if let Some(rest) = line.strip_prefix("Threads:") {
            if let Some(t) = rest
                .split_whitespace()
                .next()
                .and_then(|s| s.parse::<u32>().ok())
            {
                info.threads = Some(t.max(1));
            }
        }
    }
    info
}

/// Parsed byte counters from Linux `/proc/<pid>/io`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ProcIoInfo {
    pub read_bytes: Option<u64>,
    pub write_bytes: Option<u64>,
}

/// Parses `read_bytes` and `write_bytes` from Linux `/proc/<pid>/io`.
pub fn parse_proc_io(content: &str) -> ProcIoInfo {
    let mut info = ProcIoInfo::default();
    for line in content.lines() {
        if let Some(rest) = line.strip_prefix("read_bytes:") {
            info.read_bytes = rest.trim().parse().ok();
        } else if let Some(rest) = line.strip_prefix("write_bytes:") {
            info.write_bytes = rest.trim().parse().ok();
        }
    }
    info
}

#[cfg(target_os = "linux")]
fn collect_tree_samples(roots: &[u32]) -> Vec<(u32, PidRawSample)> {
    use std::collections::VecDeque;
    use std::fs;

    extern "C" {
        fn sysconf(name: i32) -> i64;
    }
    const SC_CLK_TCK: i32 = 2;
    let clk_tck = unsafe { sysconf(SC_CLK_TCK) };
    let ticks_per_sec = if clk_tck > 0 { clk_tck as f64 } else { 100.0 };

    let Ok(entries) = fs::read_dir("/proc") else {
        return Vec::new();
    };

    let mut stats: HashMap<u32, ProcStatInfo> = HashMap::new();
    let mut children: HashMap<u32, Vec<u32>> = HashMap::new();

    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name_str) = name.to_str() else {
            continue;
        };
        let Ok(pid) = name_str.parse::<u32>() else {
            continue;
        };
        let stat_path = format!("/proc/{pid}/stat");
        let Ok(content) = fs::read_to_string(&stat_path) else {
            continue;
        };
        if let Some(info) = parse_proc_stat(&content) {
            children.entry(info.ppid).or_default().push(info.pid);
            stats.insert(info.pid, info);
        }
    }

    let mut visited = HashSet::new();
    let mut queue = VecDeque::new();
    for &root in roots {
        if stats.contains_key(&root) && visited.insert(root) {
            queue.push_back(root);
        }
    }

    let mut out = Vec::new();
    while let Some(pid) = queue.pop_front() {
        if let Some(kids) = children.get(&pid) {
            for &kid in kids {
                if visited.insert(kid) {
                    queue.push_back(kid);
                }
            }
        }
        let Some(st) = stats.get(&pid) else {
            continue;
        };
        let status = fs::read_to_string(format!("/proc/{pid}/status"))
            .map(|c| parse_proc_status(&c))
            .unwrap_or_default();
        let io = fs::read_to_string(format!("/proc/{pid}/io"))
            .map(|c| parse_proc_io(&c))
            .unwrap_or_default();
        let cpu_secs = (st.utime_ticks.saturating_add(st.stime_ticks) as f64) / ticks_per_sec;
        out.push((
            pid,
            PidRawSample {
                cpu_secs,
                rss_bytes: status.vm_rss_bytes,
                hwm_bytes: status.vm_hwm_bytes.max(status.vm_rss_bytes),
                read_bytes: io.read_bytes,
                write_bytes: io.write_bytes,
                threads: status.threads.unwrap_or(st.num_threads).max(1),
            },
        ));
    }
    out
}

#[cfg(target_os = "macos")]
fn collect_tree_samples(roots: &[u32]) -> Vec<(u32, PidRawSample)> {
    use std::collections::VecDeque;
    use std::ffi::c_void;

    const PROC_PIDTASKALLINFO: i32 = 2;
    const RUSAGE_INFO_V4: i32 = 4;

    #[repr(C)]
    #[derive(Clone, Copy)]
    struct ProcBsdInfo {
        pbi_flags: u32,
        pbi_status: u32,
        pbi_xstatus: u32,
        pbi_pid: u32,
        pbi_ppid: u32,
        pbi_uid: u32,
        pbi_gid: u32,
        pbi_ruid: u32,
        pbi_rgid: u32,
        pbi_svuid: u32,
        pbi_svgid: u32,
        rfu_1: u32,
        pbi_comm: [u8; 16],
        pbi_name: [u8; 32],
        pbi_nfiles: u32,
        pbi_pgid: u32,
        pbi_pjobc: u32,
        e_tdev: u32,
        e_tpgid: u32,
        pbi_nice: i32,
        pbi_start_tvsec: u64,
        pbi_start_tvusec: u64,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    struct ProcTaskInfo {
        pti_virtual_size: u64,
        pti_resident_size: u64,
        pti_total_user: u64,
        pti_total_system: u64,
        pti_threads_user: u64,
        pti_threads_system: u64,
        pti_policy: i32,
        pti_faults: i32,
        pti_pageins: i32,
        pti_cow_faults: i32,
        pti_messages_sent: i32,
        pti_messages_received: i32,
        pti_syscalls_mach: i32,
        pti_syscalls_unix: i32,
        pti_csw: i32,
        pti_threadnum: i32,
        pti_numrunning: i32,
        pti_priority: i32,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    struct ProcTaskAllInfo {
        pbsd: ProcBsdInfo,
        ptinfo: ProcTaskInfo,
    }

    #[repr(C)]
    #[derive(Clone, Copy)]
    struct RusageInfoV4 {
        ri_uuid: [u8; 16],
        ri_user_time: u64,
        ri_system_time: u64,
        ri_pkg_idle_wkups: u64,
        ri_interrupt_wkups: u64,
        ri_pageins: u64,
        ri_wired_size: u64,
        ri_resident_size: u64,
        ri_phys_footprint: u64,
        ri_proc_start_abstime: u64,
        ri_proc_exit_abstime: u64,
        ri_child_user_time: u64,
        ri_child_system_time: u64,
        ri_child_pkg_idle_wkups: u64,
        ri_child_interrupt_wkups: u64,
        ri_child_pageins: u64,
        ri_child_elapsed_abstime: u64,
        ri_diskio_bytesread: u64,
        ri_diskio_byteswritten: u64,
        ri_cpu_time_qos_default: u64,
        ri_cpu_time_qos_maintenance: u64,
        ri_cpu_time_qos_background: u64,
        ri_cpu_time_qos_utility: u64,
        ri_cpu_time_qos_legacy: u64,
        ri_cpu_time_qos_user_initiated: u64,
        ri_cpu_time_qos_user_interactive: u64,
        ri_billed_system_time: u64,
        ri_serviced_system_time: u64,
        ri_logical_writes: u64,
        ri_lifetime_max_phys_footprint: u64,
        ri_instructions: u64,
        ri_cycles: u64,
        ri_billed_energy: u64,
        ri_serviced_energy: u64,
        ri_interval_max_phys_footprint: u64,
        ri_runnable_time: u64,
    }

    #[repr(C)]
    struct MachTimebaseInfo {
        numer: u32,
        denom: u32,
    }

    extern "C" {
        fn proc_listallpids(buffer: *mut c_void, buffersize: i32) -> i32;
        fn proc_pidinfo(
            pid: i32,
            flavor: i32,
            arg: u64,
            buffer: *mut c_void,
            buffersize: i32,
        ) -> i32;
        fn proc_pid_rusage(pid: i32, flavor: i32, buffer: *mut c_void) -> i32;
        fn mach_timebase_info(info: *mut MachTimebaseInfo) -> i32;
    }

    let mut tb = MachTimebaseInfo { numer: 1, denom: 1 };
    unsafe {
        let _ = mach_timebase_info(&mut tb);
    }
    let ns_per_tick = if tb.denom > 0 {
        (tb.numer as f64) / (tb.denom as f64)
    } else {
        1.0
    };

    let est = unsafe { proc_listallpids(std::ptr::null_mut(), 0) };
    if est <= 0 {
        return Vec::new();
    }
    let cap = (est as usize).saturating_add(64);
    let mut pids = vec![0i32; cap];
    let bytes = (pids.len() * std::mem::size_of::<i32>()) as i32;
    let count = unsafe { proc_listallpids(pids.as_mut_ptr().cast(), bytes) };
    if count <= 0 {
        return Vec::new();
    }
    pids.truncate((count as usize).min(pids.len()));

    let mut all_info: HashMap<u32, ProcTaskAllInfo> = HashMap::new();
    let mut children: HashMap<u32, Vec<u32>> = HashMap::new();
    let info_size = std::mem::size_of::<ProcTaskAllInfo>() as i32;

    for pid in pids {
        if pid <= 0 {
            continue;
        }
        let mut info = std::mem::MaybeUninit::<ProcTaskAllInfo>::zeroed();
        let ret = unsafe {
            proc_pidinfo(
                pid,
                PROC_PIDTASKALLINFO,
                0,
                info.as_mut_ptr().cast(),
                info_size,
            )
        };
        if ret == info_size {
            let info = unsafe { info.assume_init() };
            let upid = pid as u32;
            children.entry(info.pbsd.pbi_ppid).or_default().push(upid);
            all_info.insert(upid, info);
        }
    }

    let mut visited = HashSet::new();
    let mut queue = VecDeque::new();
    for &root in roots {
        if all_info.contains_key(&root) && visited.insert(root) {
            queue.push_back(root);
        }
    }

    let mut out = Vec::new();
    while let Some(pid) = queue.pop_front() {
        if let Some(kids) = children.get(&pid) {
            for &kid in kids {
                if visited.insert(kid) {
                    queue.push_back(kid);
                }
            }
        }
        let Some(info) = all_info.get(&pid) else {
            continue;
        };
        let mut rusage = std::mem::MaybeUninit::<RusageInfoV4>::zeroed();
        let rusage_ok =
            unsafe { proc_pid_rusage(pid as i32, RUSAGE_INFO_V4, rusage.as_mut_ptr().cast()) } == 0;
        let (rss, hwm, read_b, write_b, cpu_ticks) = if rusage_ok {
            let ru = unsafe { rusage.assume_init() };
            let rss = if ru.ri_phys_footprint > 0 {
                ru.ri_phys_footprint
            } else {
                info.ptinfo.pti_resident_size
            };
            let hwm = ru.ri_lifetime_max_phys_footprint.max(rss);
            (
                rss,
                hwm,
                Some(ru.ri_diskio_bytesread),
                Some(ru.ri_diskio_byteswritten),
                ru.ri_user_time.saturating_add(ru.ri_system_time),
            )
        } else {
            (
                info.ptinfo.pti_resident_size,
                info.ptinfo.pti_resident_size,
                None,
                None,
                info.ptinfo
                    .pti_total_user
                    .saturating_add(info.ptinfo.pti_total_system),
            )
        };
        let cpu_secs = (cpu_ticks as f64) * ns_per_tick / 1_000_000_000.0;
        out.push((
            pid,
            PidRawSample {
                cpu_secs,
                rss_bytes: rss,
                hwm_bytes: hwm,
                read_bytes: read_b,
                write_bytes: write_b,
                threads: info.ptinfo.pti_threadnum.max(1) as u32,
            },
        ));
    }
    out
}

#[cfg(target_os = "windows")]
fn collect_tree_samples(roots: &[u32]) -> Vec<(u32, PidRawSample)> {
    use std::collections::VecDeque;
    use std::ffi::c_void;

    const TH32CS_SNAPPROCESS: u32 = 0x0000_0002;
    const PROCESS_QUERY_LIMITED_INFORMATION: u32 = 0x1000;
    const INVALID_HANDLE_VALUE: *mut c_void = (-1isize) as *mut c_void;

    #[repr(C)]
    struct ProcessEntry32W {
        dw_size: u32,
        cnt_usage: u32,
        th32_process_id: u32,
        th32_default_heap_id: usize,
        th32_module_id: u32,
        cnt_threads: u32,
        th32_parent_process_id: u32,
        pc_pri_class_base: i32,
        dw_flags: u32,
        sz_exe_file: [u16; 260],
    }

    #[repr(C)]
    struct FileTime {
        dw_low_date_time: u32,
        dw_high_date_time: u32,
    }

    #[repr(C)]
    struct ProcessMemoryCounters {
        cb: u32,
        page_fault_count: u32,
        peak_working_set_size: usize,
        working_set_size: usize,
        quota_peak_paged_pool_usage: usize,
        quota_paged_pool_usage: usize,
        quota_peak_non_paged_pool_usage: usize,
        quota_non_paged_pool_usage: usize,
        pagefile_usage: usize,
        peak_pagefile_usage: usize,
    }

    #[repr(C)]
    struct IoCounters {
        read_operation_count: u64,
        write_operation_count: u64,
        other_operation_count: u64,
        read_transfer_count: u64,
        write_transfer_count: u64,
        other_transfer_count: u64,
    }

    #[link(name = "kernel32")]
    extern "system" {
        fn CreateToolhelp32Snapshot(dw_flags: u32, th32_process_id: u32) -> *mut c_void;
        fn Process32FirstW(h_snapshot: *mut c_void, lppe: *mut ProcessEntry32W) -> i32;
        fn Process32NextW(h_snapshot: *mut c_void, lppe: *mut ProcessEntry32W) -> i32;
        fn OpenProcess(
            dw_desired_access: u32,
            b_inherit_handle: i32,
            dw_process_id: u32,
        ) -> *mut c_void;
        fn CloseHandle(h_object: *mut c_void) -> i32;
        fn GetProcessTimes(
            h_process: *mut c_void,
            creation: *mut FileTime,
            exit: *mut FileTime,
            kernel: *mut FileTime,
            user: *mut FileTime,
        ) -> i32;
        fn GetProcessIoCounters(h_process: *mut c_void, counters: *mut IoCounters) -> i32;
    }

    #[link(name = "psapi")]
    extern "system" {
        fn K32GetProcessMemoryInfo(
            process: *mut c_void,
            ppsmem_counters: *mut ProcessMemoryCounters,
            cb: u32,
        ) -> i32;
    }

    let snap = unsafe { CreateToolhelp32Snapshot(TH32CS_SNAPPROCESS, 0) };
    if snap.is_null() || snap == INVALID_HANDLE_VALUE {
        return Vec::new();
    }

    let mut threads_map: HashMap<u32, u32> = HashMap::new();
    let mut children: HashMap<u32, Vec<u32>> = HashMap::new();

    let mut entry = std::mem::MaybeUninit::<ProcessEntry32W>::zeroed();
    unsafe {
        (*entry.as_mut_ptr()).dw_size = std::mem::size_of::<ProcessEntry32W>() as u32;
        if Process32FirstW(snap, entry.as_mut_ptr()) != 0 {
            loop {
                let e = entry.assume_init_ref();
                threads_map.insert(e.th32_process_id, e.cnt_threads.max(1));
                children
                    .entry(e.th32_parent_process_id)
                    .or_default()
                    .push(e.th32_process_id);
                if Process32NextW(snap, entry.as_mut_ptr()) == 0 {
                    break;
                }
            }
        }
        CloseHandle(snap);
    }

    let mut visited = HashSet::new();
    let mut queue = VecDeque::new();
    for &root in roots {
        if threads_map.contains_key(&root) && visited.insert(root) {
            queue.push_back(root);
        }
    }

    let ft_to_secs = |ft: &FileTime| -> f64 {
        let ticks = ((ft.dw_high_date_time as u64) << 32) | (ft.dw_low_date_time as u64);
        (ticks as f64) * 1e-7
    };

    let mut out = Vec::new();
    while let Some(pid) = queue.pop_front() {
        if let Some(kids) = children.get(&pid) {
            for &kid in kids {
                if visited.insert(kid) {
                    queue.push_back(kid);
                }
            }
        }
        let handle = unsafe { OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, 0, pid) };
        if handle.is_null() {
            continue;
        }
        let mut mem = std::mem::MaybeUninit::<ProcessMemoryCounters>::zeroed();
        let mem_ok = unsafe {
            (*mem.as_mut_ptr()).cb = std::mem::size_of::<ProcessMemoryCounters>() as u32;
            K32GetProcessMemoryInfo(
                handle,
                mem.as_mut_ptr(),
                std::mem::size_of::<ProcessMemoryCounters>() as u32,
            ) != 0
        };
        let (rss, hwm) = if mem_ok {
            let m = unsafe { mem.assume_init() };
            (m.working_set_size as u64, m.peak_working_set_size as u64)
        } else {
            (0, 0)
        };

        let mut c = FileTime {
            dw_low_date_time: 0,
            dw_high_date_time: 0,
        };
        let mut x = FileTime {
            dw_low_date_time: 0,
            dw_high_date_time: 0,
        };
        let mut k = FileTime {
            dw_low_date_time: 0,
            dw_high_date_time: 0,
        };
        let mut u = FileTime {
            dw_low_date_time: 0,
            dw_high_date_time: 0,
        };
        let cpu_secs = if unsafe { GetProcessTimes(handle, &mut c, &mut x, &mut k, &mut u) } != 0 {
            ft_to_secs(&k) + ft_to_secs(&u)
        } else {
            0.0
        };

        let mut io = std::mem::MaybeUninit::<IoCounters>::zeroed();
        let (read_b, write_b) = if unsafe { GetProcessIoCounters(handle, io.as_mut_ptr()) } != 0 {
            let io = unsafe { io.assume_init() };
            (Some(io.read_transfer_count), Some(io.write_transfer_count))
        } else {
            (None, None)
        };

        unsafe {
            CloseHandle(handle);
        }

        out.push((
            pid,
            PidRawSample {
                cpu_secs,
                rss_bytes: rss,
                hwm_bytes: hwm.max(rss),
                read_bytes: read_b,
                write_bytes: write_b,
                threads: threads_map.get(&pid).copied().unwrap_or(1),
            },
        ));
    }
    out
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "windows")))]
fn collect_tree_samples(_roots: &[u32]) -> Vec<(u32, PidRawSample)> {
    Vec::new()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn process_tree_uses_total_cpu_capacity() {
        assert_eq!(host_cpu_percent(200.0, 8), 25.0);
        assert_eq!(host_cpu_percent(1000.0, 32), 31.3);
        assert_eq!(host_cpu_percent(812.0, 8), 100.0);
    }

    #[test]
    fn parses_linux_proc_stat_with_spaces_and_parens_in_comm() {
        let line = "42190 (clang++ (v20) worker) R 42100 42100 42100 0 -1 4194304 100 0 0 0 1250 350 0 0 20 0 8 0 12345 99999 500";
        let info = parse_proc_stat(line).unwrap();
        assert_eq!(info.pid, 42190);
        assert_eq!(info.ppid, 42100);
        assert_eq!(info.utime_ticks, 1250);
        assert_eq!(info.stime_ticks, 350);
        assert_eq!(info.num_threads, 8);
    }

    #[test]
    fn parses_linux_proc_status_and_io() {
        let status = "Name:\tcargo\nState:\tS (sleeping)\nVmHWM:\t  131072 kB\nVmRSS:\t   65536 kB\nThreads:\t12\n";
        let s = parse_proc_status(status);
        assert_eq!(s.vm_rss_bytes, 65536 * 1024);
        assert_eq!(s.vm_hwm_bytes, 131072 * 1024);
        assert_eq!(s.threads, Some(12));

        let io = "rchar: 999\nwchar: 888\nread_bytes: 409600\nwrite_bytes: 819200\n";
        let i = parse_proc_io(io);
        assert_eq!(i.read_bytes, Some(409_600));
        assert_eq!(i.write_bytes, Some(819_200));
    }

    #[test]
    fn formats_iso8601_utc_timestamp() {
        // 2026-12-27T02:00:00.250Z = 1798336800s + 250ms
        let ts = UNIX_EPOCH + std::time::Duration::from_millis(1_798_336_800_250);
        assert_eq!(format_utc_timestamp(ts), "2026-12-27T02:00:00.250Z");
    }

    #[test]
    fn samples_self_process_tree() {
        let mut sampler = ProcessTreeSampler::new();
        let m = sampler
            .sample_pid(std::process::id())
            .expect("self process sample");
        assert!(m.memory_bytes > 0, "expected non-zero RSS");
        assert!(m.peak_memory_bytes >= m.memory_bytes);
        assert!(m.process_count >= 1);
        assert!(m.thread_count >= 1);
        assert!(m.sampled_at.ends_with('Z'));
    }
}
