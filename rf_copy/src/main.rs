// Author: Jaco Smit & Google Gemini
// Date: 2026-12-15
//
// rf_copy v1.1.0 — High-throughput Adaptive Direct I/O file copy sidecar for
// Radarr Companion & Sonarr Companion.
// Inspired by the off-thread high-performance copy architecture of gelenmedya/rustyfiles (MIT License):
//   https://github.com/gelenmedya/rustyfiles
//
// Features:
//   - Adaptive Direct Unbuffered I/O (FILE_FLAG_NO_BUFFERING | FILE_FLAG_SEQUENTIAL_SCAN) with
//     4 KiB sector-aligned buffers for files >= 16 MiB on local NTFS volumes (zero RAM cache bloat).
//   - NTFS destination pre-allocation via SetFileInformationByHandle(FileAllocationInfo) to reserve
//     contiguous clusters without VDL zero-fill overhead.
//   - Same-physical-disk detection (IOCTL_STORAGE_GET_DEVICE_NUMBER): automatically switches to a
//     64 MiB sequential burst buffer when source and destination share a spinning disk to eliminate
//     head-seek thrashing.
//   - Concurrent double-buffered Reader + Writer threads (4 MiB buffers via bounded sync_channel)
//     for cross-disk copies, with automatic buffered fallback for small files, SMB/UNC, or exFAT.
//   - Windows extended-length path (\\?\) handling for paths >= 240 characters.
//   - Live JSON-Lines progress on stdout (copied, total, pct, speed_mbs, eta_s, paused, phase, io_mode).
//   - Optional speed cap (--speed-limit-mbs N), live Pause/Resume (--pause-file <path>),
//     and optional end-to-end byte verification (--verify).

use std::alloc::{alloc, dealloc, Layout};
use std::env;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::slice;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

const SECTOR_ALIGN: usize = 4096;
const CHUNK_SIZE: usize = 4 * 1024 * 1024; // 4 MiB aligned buffer (multiple of 4096)
const BURST_CHUNK_SIZE: usize = 64 * 1024 * 1024; // 64 MiB aligned burst for same physical disk
const DIRECT_IO_THRESHOLD: u64 = 16 * 1024 * 1024; // 16 MiB threshold for Direct I/O
const QUEUE_DEPTH: usize = 4; // 16 MiB total in-flight pipeline

/// 4 KiB sector-aligned heap buffer required by Windows FILE_FLAG_NO_BUFFERING.
struct AlignedBuf {
    ptr: *mut u8,
    layout: Layout,
    cap: usize,
    len: usize,
}

// SAFETY: AlignedBuf owns its heap allocation exclusively and has no interior mutability.
unsafe impl Send for AlignedBuf {}

impl AlignedBuf {
    fn new(size: usize) -> Result<Self, String> {
        let cap = ((size + SECTOR_ALIGN - 1) / SECTOR_ALIGN) * SECTOR_ALIGN;
        let layout = Layout::from_size_align(cap.max(SECTOR_ALIGN), SECTOR_ALIGN)
            .map_err(|e| format!("Invalid aligned layout: {}", e))?;
        // SAFETY: layout size is non-zero and alignment is a power of two (4096).
        let ptr = unsafe { alloc(layout) };
        if ptr.is_null() {
            return Err("Out of memory allocating aligned I/O buffer".into());
        }
        Ok(Self {
            ptr,
            layout,
            cap,
            len: 0,
        })
    }

    #[inline]
    fn as_mut_slice(&mut self) -> &mut [u8] {
        // SAFETY: ptr is valid for cap bytes for the lifetime of self.
        unsafe { slice::from_raw_parts_mut(self.ptr, self.cap) }
    }

    #[inline]
    fn as_slice(&self) -> &[u8] {
        // SAFETY: self.len <= self.cap and initialised before reading.
        unsafe { slice::from_raw_parts(self.ptr, self.len) }
    }
}

impl Drop for AlignedBuf {
    fn drop(&mut self) {
        if !self.ptr.is_null() {
            // SAFETY: ptr was allocated with self.layout in AlignedBuf::new.
            unsafe {
                dealloc(self.ptr, self.layout);
            }
        }
    }
}

#[cfg(windows)]
mod win_io {
    use std::ffi::c_void;
    use std::fs::{File, OpenOptions};
    use std::io;
    use std::mem::size_of;
    use std::os::windows::ffi::OsStrExt;
    use std::os::windows::fs::OpenOptionsExt;
    use std::os::windows::io::AsRawHandle;
    use std::path::Path;

    pub const FILE_FLAG_NO_BUFFERING: u32 = 0x2000_0000;
    pub const FILE_FLAG_SEQUENTIAL_SCAN: u32 = 0x0800_0000;
    const FILE_ALLOCATION_INFO_CLASS: u32 = 5;
    const IOCTL_STORAGE_GET_DEVICE_NUMBER: u32 = 0x002D_1080;

    #[repr(C)]
    struct FileAllocationInfo {
        allocation_size: i64,
    }

    #[repr(C)]
    struct StorageDeviceNumber {
        device_type: u32,
        device_number: u32,
        partition_number: u32,
    }

    #[link(name = "kernel32")]
    extern "system" {
        fn SetFileInformationByHandle(
            h_file: *mut c_void,
            file_information_class: u32,
            lp_file_information: *const c_void,
            dw_buffer_size: u32,
        ) -> i32;

        fn DeviceIoControl(
            h_device: *mut c_void,
            dw_io_control_code: u32,
            lp_in_buffer: *const c_void,
            n_in_buffer_size: u32,
            lp_out_buffer: *mut c_void,
            n_out_buffer_size: u32,
            lp_bytes_returned: *mut u32,
            lp_overlapped: *mut c_void,
        ) -> i32;

        fn GetVolumeInformationW(
            lp_root_path_name: *const u16,
            lp_volume_name_buffer: *mut u16,
            n_volume_name_size: u32,
            lp_volume_serial_number: *mut u32,
            lp_maximum_component_length: *mut u32,
            lp_file_system_flags: *mut u32,
            lp_file_system_name_buffer: *mut u16,
            n_file_system_name_size: u32,
        ) -> i32;
    }

    /// Reserves physical contiguous NTFS clusters without advancing Valid Data Length (VDL).
    pub fn preallocate_file(file: &File, total_bytes: u64) -> bool {
        if total_bytes == 0 || total_bytes > i64::MAX as u64 {
            return false;
        }
        let info = FileAllocationInfo {
            allocation_size: total_bytes as i64,
        };
        let ok = unsafe {
            SetFileInformationByHandle(
                file.as_raw_handle(),
                FILE_ALLOCATION_INFO_CLASS,
                &info as *const FileAllocationInfo as *const c_void,
                size_of::<FileAllocationInfo>() as u32,
            )
        };
        ok != 0
    }

    /// Extracts local drive root (e.g. "D:\\") if path is a local drive path; returns None for UNC/SMB.
    pub fn local_drive_root(path: &Path) -> Option<String> {
        let s = path.to_string_lossy();
        let trimmed = s.strip_prefix(r"\\?\").unwrap_or(&s);
        if trimmed.starts_with(r"\\") || trimmed.starts_with("UNC\\") {
            return None;
        }
        let bytes = trimmed.as_bytes();
        if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
            let letter = (bytes[0] as char).to_ascii_uppercase();
            return Some(format!("{}:\\", letter));
        }
        None
    }

    /// Returns true if the path resides on a local NTFS volume (safe for FILE_FLAG_NO_BUFFERING).
    pub fn is_local_ntfs(path: &Path) -> bool {
        let root = match local_drive_root(path) {
            Some(r) => r,
            None => return false,
        };
        let wide_root: Vec<u16> = std::ffi::OsStr::new(&root)
            .encode_wide()
            .chain(std::iter::once(0))
            .collect();
        let mut fs_name = [0u16; 64];
        let ok = unsafe {
            GetVolumeInformationW(
                wide_root.as_ptr(),
                std::ptr::null_mut(),
                0,
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                std::ptr::null_mut(),
                fs_name.as_mut_ptr(),
                fs_name.len() as u32,
            )
        };
        if ok == 0 {
            return false;
        }
        let nul = fs_name.iter().position(|&c| c == 0).unwrap_or(fs_name.len());
        let name = String::from_utf16_lossy(&fs_name[..nul]);
        name.eq_ignore_ascii_case("NTFS")
    }

    /// Queries the underlying Windows physical disk number for a local drive path.
    fn physical_disk_number(path: &Path) -> Option<u32> {
        let root = local_drive_root(path)?;
        let letter = root.chars().next()?;
        let vol_path = format!(r"\\.\{}:", letter);
        let vol_file = OpenOptions::new().read(true).open(&vol_path).ok()?;
        let mut sdn = StorageDeviceNumber {
            device_type: 0,
            device_number: 0,
            partition_number: 0,
        };
        let mut returned: u32 = 0;
        let ok = unsafe {
            DeviceIoControl(
                vol_file.as_raw_handle(),
                IOCTL_STORAGE_GET_DEVICE_NUMBER,
                std::ptr::null(),
                0,
                &mut sdn as *mut StorageDeviceNumber as *mut c_void,
                size_of::<StorageDeviceNumber>() as u32,
                &mut returned as *mut u32,
                std::ptr::null_mut(),
            )
        };
        if ok != 0 {
            Some(sdn.device_number)
        } else {
            None
        }
    }

    pub fn same_physical_disk(src: &Path, dst: &Path) -> bool {
        match (physical_disk_number(src), physical_disk_number(dst)) {
            (Some(a), Some(b)) => a == b,
            _ => false,
        }
    }

    pub fn open_src_direct(path: &Path) -> io::Result<File> {
        OpenOptions::new()
            .read(true)
            .custom_flags(FILE_FLAG_NO_BUFFERING | FILE_FLAG_SEQUENTIAL_SCAN)
            .open(path)
    }

    pub fn open_dst_direct(path: &Path) -> io::Result<File> {
        OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .custom_flags(FILE_FLAG_NO_BUFFERING | FILE_FLAG_SEQUENTIAL_SCAN)
            .open(path)
    }

    pub fn open_src_sequential(path: &Path) -> io::Result<File> {
        OpenOptions::new()
            .read(true)
            .custom_flags(FILE_FLAG_SEQUENTIAL_SCAN)
            .open(path)
    }

    pub fn open_dst_sequential(path: &Path) -> io::Result<File> {
        OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(true)
            .custom_flags(FILE_FLAG_SEQUENTIAL_SCAN)
            .open(path)
    }
}

struct Config {
    src: PathBuf,
    dst: PathBuf,
    speed_limit_mbs: u64,
    pause_file: Option<PathBuf>,
    verify: bool,
}

fn to_long_path(path: &Path) -> PathBuf {
    #[cfg(windows)]
    {
        let abs = fs::canonicalize(path).unwrap_or_else(|_| {
            if path.is_absolute() {
                path.to_path_buf()
            } else {
                env::current_dir().unwrap_or_default().join(path)
            }
        });
        let s = abs.to_string_lossy();
        if s.starts_with(r"\\?\") {
            return abs;
        }
        if s.len() >= 240 {
            if let Some(stripped) = s.strip_prefix(r"\\") {
                return PathBuf::from(format!(r"\\?\UNC\{}", stripped));
            }
            return PathBuf::from(format!(r"\\?\{}", s));
        }
        abs
    }
    #[cfg(not(windows))]
    {
        path.to_path_buf()
    }
}

fn parse_args() -> Result<Config, String> {
    let args: Vec<String> = env::args().skip(1).collect();
    let mut src: Option<PathBuf> = None;
    let mut dst: Option<PathBuf> = None;
    let mut speed_limit_mbs: u64 = 0;
    let mut pause_file: Option<PathBuf> = None;
    let mut verify = false;

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--src" => {
                i += 1;
                if i >= args.len() {
                    return Err("Missing value for --src".into());
                }
                src = Some(PathBuf::from(&args[i]));
            }
            "--dst" => {
                i += 1;
                if i >= args.len() {
                    return Err("Missing value for --dst".into());
                }
                dst = Some(PathBuf::from(&args[i]));
            }
            "--speed-limit-mbs" => {
                i += 1;
                if i >= args.len() {
                    return Err("Missing value for --speed-limit-mbs".into());
                }
                speed_limit_mbs = args[i].parse::<u64>().unwrap_or(0);
            }
            "--pause-file" => {
                i += 1;
                if i >= args.len() {
                    return Err("Missing value for --pause-file".into());
                }
                pause_file = Some(PathBuf::from(&args[i]));
            }
            "--verify" => {
                verify = true;
            }
            "--version" => {
                println!("rf_copy 1.1.0");
                std::process::exit(0);
            }
            other => {
                return Err(format!("Unknown argument: {}", other));
            }
        }
        i += 1;
    }

    let src_p = src.ok_or_else(|| "Required argument --src is missing".to_string())?;
    let dst_p = dst.ok_or_else(|| "Required argument --dst is missing".to_string())?;
    Ok(Config {
        src: src_p,
        dst: dst_p,
        speed_limit_mbs,
        pause_file,
        verify,
    })
}

fn emit_progress(
    copied: u64,
    total: u64,
    speed_mbs: f64,
    eta_s: u64,
    paused: bool,
    phase: &str,
    io_mode: &str,
) {
    let pct = if total > 0 {
        ((copied as f64 / total as f64) * 100.0).min(100.0) as u64
    } else {
        100
    };
    println!(
        "{{\"copied\":{},\"total\":{},\"pct\":{},\"speed_mbs\":{:.1},\"eta_s\":{},\"paused\":{},\"phase\":\"{}\",\"io_mode\":\"{}\"}}",
        copied, total, pct, speed_mbs, eta_s, paused, phase, io_mode
    );
    let _ = io::stdout().flush();
}

/// Fast 64-bit FNV-1a streaming hash for optional end-to-end byte verification with zero dependencies.
#[inline]
fn fnv1a_update(mut hash: u64, data: &[u8]) -> u64 {
    for &b in data {
        hash ^= b as u64;
        hash = hash.wrapping_mul(0x0000_0100_0000_01B3);
    }
    hash
}

fn handle_pause(
    pause_file: &Option<PathBuf>,
    copied: u64,
    total_bytes: u64,
    io_mode: &str,
    paused_total: &mut Duration,
) {
    if let Some(ref pf) = pause_file {
        if pf.exists() {
            let p_start = Instant::now();
            emit_progress(copied, total_bytes, 0.0, 0, true, "paused", io_mode);
            while pf.exists() {
                thread::sleep(Duration::from_millis(150));
            }
            *paused_total += p_start.elapsed();
        }
    }
}

fn apply_speed_limit(
    speed_limit_mbs: u64,
    copied: u64,
    started: Instant,
    paused_total: Duration,
) {
    if speed_limit_mbs > 0 && copied > 0 {
        let active_secs = started
            .elapsed()
            .saturating_sub(paused_total)
            .as_secs_f64()
            .max(0.01);
        let expected_secs = (copied as f64 / (1024.0 * 1024.0)) / (speed_limit_mbs as f64);
        if expected_secs > active_secs {
            let sleep_secs = (expected_secs - active_secs).min(1.0);
            if sleep_secs > 0.01 {
                thread::sleep(Duration::from_secs_f64(sleep_secs));
            }
        }
    }
}

fn verify_destination_hash(
    dst_path: &Path,
    expected_hash: u64,
    expected_size: u64,
    io_mode: &str,
) -> io::Result<bool> {
    #[cfg(windows)]
    let mut f = win_io::open_src_sequential(dst_path)?;
    #[cfg(not(windows))]
    let mut f = File::open(dst_path)?;

    let meta = f.metadata()?;
    if meta.len() != expected_size {
        return Ok(false);
    }
    let mut buf = vec![0u8; CHUNK_SIZE];
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    let mut read_total: u64 = 0;
    let mut last_emit = Instant::now();
    loop {
        let n = f.read(&mut buf)?;
        if n == 0 {
            break;
        }
        h = fnv1a_update(h, &buf[..n]);
        read_total += n as u64;
        if last_emit.elapsed() >= Duration::from_millis(350) || read_total >= expected_size {
            last_emit = Instant::now();
            emit_progress(read_total, expected_size, 0.0, 0, false, "verify", io_mode);
        }
    }
    Ok(h == expected_hash)
}

/// Copies the final unaligned tail bytes (< 4096 bytes) using buffered I/O after a Direct I/O pass.
fn copy_unaligned_tail(
    src_lp: &Path,
    dst_lp: &Path,
    aligned_len: u64,
    total_bytes: u64,
    compute_hash: bool,
    src_hash: &mut u64,
) -> Result<(), String> {
    let tail_len = (total_bytes - aligned_len) as usize;
    if tail_len == 0 {
        return Ok(());
    }
    let mut src_f = File::open(src_lp).map_err(|e| format!("Tail source open failed: {}", e))?;
    src_f
        .seek(SeekFrom::Start(aligned_len))
        .map_err(|e| format!("Tail source seek failed: {}", e))?;
    let mut tail_buf = vec![0u8; tail_len];
    src_f
        .read_exact(&mut tail_buf)
        .map_err(|e| format!("Tail source read failed: {}", e))?;
    if compute_hash {
        *src_hash = fnv1a_update(*src_hash, &tail_buf);
    }

    let mut dst_f = OpenOptions::new()
        .write(true)
        .open(dst_lp)
        .map_err(|e| format!("Tail destination open failed: {}", e))?;
    dst_f
        .seek(SeekFrom::Start(aligned_len))
        .map_err(|e| format!("Tail destination seek failed: {}", e))?;
    dst_f
        .write_all(&tail_buf)
        .map_err(|e| format!("Tail destination write failed: {}", e))?;
    dst_f
        .set_len(total_bytes)
        .map_err(|e| format!("Tail set_len failed: {}", e))?;
    dst_f
        .flush()
        .map_err(|e| format!("Tail flush failed: {}", e))?;
    Ok(())
}

/// Same-physical-disk 64 MiB aligned burst copy (minimises spinning HDD head-seek thrashing).
#[cfg(windows)]
fn run_same_disk_burst_copy(
    cfg: &Config,
    src_lp: &Path,
    dst_lp: &Path,
    total_bytes: u64,
    mut src_file: File,
    mut dst_file: File,
) -> Result<(u64, Instant, Duration), String> {
    let io_mode = "same_disk_burst";
    let aligned_len = (total_bytes / SECTOR_ALIGN as u64) * SECTOR_ALIGN as u64;
    let mut buf = AlignedBuf::new(BURST_CHUNK_SIZE)?;
    let started = Instant::now();
    let mut paused_total = Duration::ZERO;
    let mut copied: u64 = 0;
    let mut last_emit = Instant::now();
    let mut src_hash: u64 = 0xcbf2_9ce4_8422_2325;

    emit_progress(0, total_bytes, 0.0, 0, false, "copy", io_mode);

    while copied < aligned_len {
        handle_pause(&cfg.pause_file, copied, total_bytes, io_mode, &mut paused_total);

        let rem = (aligned_len - copied) as usize;
        let to_read = rem.min(BURST_CHUNK_SIZE);
        let mut filled = 0usize;
        while filled < to_read {
            let n = src_file
                .read(&mut buf.as_mut_slice()[filled..to_read])
                .map_err(|e| format!("Burst read error: {}", e))?;
            if n == 0 {
                break;
            }
            filled += n;
        }
        if filled == 0 {
            break;
        }
        buf.len = filled;
        if cfg.verify {
            src_hash = fnv1a_update(src_hash, buf.as_slice());
        }

        handle_pause(&cfg.pause_file, copied, total_bytes, io_mode, &mut paused_total);

        if let Err(e) = dst_file.write_all(buf.as_slice()) {
            drop(dst_file);
            let _ = fs::remove_file(dst_lp);
            return Err(format!("Burst write error: {}", e));
        }

        copied += filled as u64;
        apply_speed_limit(cfg.speed_limit_mbs, copied, started, paused_total);

        if last_emit.elapsed() >= Duration::from_millis(300) || copied >= aligned_len {
            last_emit = Instant::now();
            let active_secs = started
                .elapsed()
                .saturating_sub(paused_total)
                .as_secs_f64()
                .max(0.05);
            let speed_mbs = (copied as f64 / (1024.0 * 1024.0)) / active_secs;
            let rem_mb = (total_bytes.saturating_sub(copied) as f64) / (1024.0 * 1024.0);
            let eta_s = if speed_mbs > 0.1 {
                (rem_mb / speed_mbs) as u64
            } else {
                0
            };
            emit_progress(copied, total_bytes, speed_mbs, eta_s, false, "copy", io_mode);
        }
    }

    drop(src_file);
    drop(dst_file);

    copy_unaligned_tail(src_lp, dst_lp, aligned_len, total_bytes, cfg.verify, &mut src_hash)?;
    Ok((src_hash, started, paused_total))
}

/// Cross-disk concurrent double-buffered Direct I/O copy (4 MiB sector-aligned buffers).
#[cfg(windows)]
fn run_direct_io_pipeline(
    cfg: &Config,
    src_lp: &Path,
    dst_lp: &Path,
    total_bytes: u64,
    mut src_file: File,
    mut dst_file: File,
) -> Result<(u64, Instant, Duration), String> {
    let io_mode = "direct_io";
    let aligned_len = (total_bytes / SECTOR_ALIGN as u64) * SECTOR_ALIGN as u64;

    let (tx, rx) = mpsc::sync_channel::<AlignedBuf>(QUEUE_DEPTH);
    let abort_flag = Arc::new(AtomicBool::new(false));
    let reader_abort = Arc::clone(&abort_flag);
    let compute_hash = cfg.verify;

    let reader_handle = thread::spawn(move || -> Result<u64, String> {
        let mut src_hash: u64 = 0xcbf2_9ce4_8422_2325;
        let mut read_done: u64 = 0;
        while read_done < aligned_len {
            if reader_abort.load(Ordering::Relaxed) {
                return Err("Aborted by writer".into());
            }
            let rem = (aligned_len - read_done) as usize;
            let to_read = rem.min(CHUNK_SIZE);
            let mut buf = AlignedBuf::new(to_read)?;
            let mut filled = 0usize;
            while filled < to_read {
                let n = src_file
                    .read(&mut buf.as_mut_slice()[filled..to_read])
                    .map_err(|e| format!("Direct source read error: {}", e))?;
                if n == 0 {
                    break;
                }
                filled += n;
            }
            if filled == 0 {
                break;
            }
            buf.len = filled;
            if compute_hash {
                src_hash = fnv1a_update(src_hash, buf.as_slice());
            }
            read_done += filled as u64;
            if tx.send(buf).is_err() {
                return Err("Channel closed".into());
            }
        }
        drop(src_file);
        Ok(src_hash)
    });

    let started = Instant::now();
    let mut paused_total = Duration::ZERO;
    let mut copied: u64 = 0;
    let mut last_emit = Instant::now();
    emit_progress(0, total_bytes, 0.0, 0, false, "copy", io_mode);

    for chunk in rx {
        handle_pause(&cfg.pause_file, copied, total_bytes, io_mode, &mut paused_total);

        if let Err(e) = dst_file.write_all(chunk.as_slice()) {
            abort_flag.store(true, Ordering::Relaxed);
            let _ = reader_handle.join();
            drop(dst_file);
            let _ = fs::remove_file(dst_lp);
            return Err(format!("Direct destination write error: {}", e));
        }

        copied += chunk.len as u64;
        apply_speed_limit(cfg.speed_limit_mbs, copied, started, paused_total);

        if last_emit.elapsed() >= Duration::from_millis(300) || copied >= aligned_len {
            last_emit = Instant::now();
            let active_secs = started
                .elapsed()
                .saturating_sub(paused_total)
                .as_secs_f64()
                .max(0.05);
            let speed_mbs = (copied as f64 / (1024.0 * 1024.0)) / active_secs;
            let rem_mb = (total_bytes.saturating_sub(copied) as f64) / (1024.0 * 1024.0);
            let eta_s = if speed_mbs > 0.1 {
                (rem_mb / speed_mbs) as u64
            } else {
                0
            };
            emit_progress(copied, total_bytes, speed_mbs, eta_s, false, "copy", io_mode);
        }
    }

    drop(dst_file);
    let mut src_hash = reader_handle
        .join()
        .map_err(|_| "Reader thread panicked".to_string())??;

    copy_unaligned_tail(src_lp, dst_lp, aligned_len, total_bytes, cfg.verify, &mut src_hash)?;
    Ok((src_hash, started, paused_total))
}

/// Standard buffered concurrent double-buffered Reader + Writer pipeline (small files / SMB / exFAT).
fn run_buffered_pipeline(
    cfg: &Config,
    src_lp: &Path,
    dst_lp: &Path,
    total_bytes: u64,
) -> Result<(u64, Instant, Duration), String> {
    let io_mode = "buffered";

    #[cfg(windows)]
    let mut dst_file = win_io::open_dst_sequential(dst_lp)
        .map_err(|e| format!("Cannot open destination file: {}", e))?;
    #[cfg(not(windows))]
    let mut dst_file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(dst_lp)
        .map_err(|e| format!("Cannot open destination file: {}", e))?;

    if total_bytes > 0 {
        #[cfg(windows)]
        {
            if !win_io::preallocate_file(&dst_file, total_bytes) {
                let _ = dst_file.set_len(total_bytes);
            }
        }
        #[cfg(not(windows))]
        {
            let _ = dst_file.set_len(total_bytes);
        }
    }

    let (tx, rx) = mpsc::sync_channel::<Vec<u8>>(QUEUE_DEPTH);
    let abort_flag = Arc::new(AtomicBool::new(false));
    let reader_abort = Arc::clone(&abort_flag);
    let reader_src = src_lp.to_path_buf();
    let compute_hash = cfg.verify;

    let reader_handle = thread::spawn(move || -> Result<u64, String> {
        #[cfg(windows)]
        let mut src_file = win_io::open_src_sequential(&reader_src)
            .map_err(|e| format!("Cannot open source file: {}", e))?;
        #[cfg(not(windows))]
        let mut src_file =
            File::open(&reader_src).map_err(|e| format!("Cannot open source file: {}", e))?;

        let mut src_hash: u64 = 0xcbf2_9ce4_8422_2325;
        loop {
            if reader_abort.load(Ordering::Relaxed) {
                return Err("Aborted by writer".into());
            }
            let mut buf = vec![0u8; CHUNK_SIZE];
            let n = src_file
                .read(&mut buf)
                .map_err(|e| format!("Source read error: {}", e))?;
            if n == 0 {
                break;
            }
            buf.truncate(n);
            if compute_hash {
                src_hash = fnv1a_update(src_hash, &buf);
            }
            if tx.send(buf).is_err() {
                return Err("Channel closed".into());
            }
        }
        Ok(src_hash)
    });

    let started = Instant::now();
    let mut paused_total = Duration::ZERO;
    let mut copied: u64 = 0;
    let mut last_emit = Instant::now();
    emit_progress(0, total_bytes, 0.0, 0, false, "copy", io_mode);

    for chunk in rx {
        handle_pause(&cfg.pause_file, copied, total_bytes, io_mode, &mut paused_total);

        if let Err(e) = dst_file.write_all(&chunk) {
            abort_flag.store(true, Ordering::Relaxed);
            let _ = reader_handle.join();
            drop(dst_file);
            let _ = fs::remove_file(dst_lp);
            return Err(format!("Destination write error: {}", e));
        }

        copied += chunk.len() as u64;
        apply_speed_limit(cfg.speed_limit_mbs, copied, started, paused_total);

        if last_emit.elapsed() >= Duration::from_millis(300) || copied >= total_bytes {
            last_emit = Instant::now();
            let active_secs = started
                .elapsed()
                .saturating_sub(paused_total)
                .as_secs_f64()
                .max(0.05);
            let speed_mbs = (copied as f64 / (1024.0 * 1024.0)) / active_secs;
            let rem_mb = (total_bytes.saturating_sub(copied) as f64) / (1024.0 * 1024.0);
            let eta_s = if speed_mbs > 0.1 {
                (rem_mb / speed_mbs) as u64
            } else {
                0
            };
            emit_progress(copied, total_bytes, speed_mbs, eta_s, false, "copy", io_mode);
        }
    }

    dst_file.flush().map_err(|e| format!("Flush failed: {}", e))?;
    drop(dst_file);

    let src_hash = reader_handle
        .join()
        .map_err(|_| "Reader thread panicked".to_string())??;

    Ok((src_hash, started, paused_total))
}

fn run_copy(cfg: Config) -> Result<(), String> {
    let src_lp = to_long_path(&cfg.src);
    let dst_lp = to_long_path(&cfg.dst);

    let src_meta = fs::metadata(&src_lp).map_err(|e| format!("Cannot read source metadata: {}", e))?;
    let total_bytes = src_meta.len();

    if let Some(parent) = dst_lp.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("Cannot create destination directory: {}", e))?;
    }

    let (src_hash, started, paused_total, active_mode) = {
        #[cfg(windows)]
        {
            let use_direct = total_bytes >= DIRECT_IO_THRESHOLD
                && win_io::is_local_ntfs(&src_lp)
                && win_io::is_local_ntfs(&dst_lp);

            if use_direct {
                match (win_io::open_src_direct(&src_lp), win_io::open_dst_direct(&dst_lp)) {
                    (Ok(src_f), Ok(dst_f)) => {
                        // Reserve contiguous NTFS extent via FileAllocationInfo without VDL zero-fill
                        let aligned_alloc = ((total_bytes + SECTOR_ALIGN as u64 - 1)
                            / SECTOR_ALIGN as u64)
                            * SECTOR_ALIGN as u64;
                        let _ = win_io::preallocate_file(&dst_f, aligned_alloc);

                        if win_io::same_physical_disk(&src_lp, &dst_lp) {
                            let (h, s, p) = run_same_disk_burst_copy(
                                &cfg, &src_lp, &dst_lp, total_bytes, src_f, dst_f,
                            )?;
                            (h, s, p, "same_disk_burst")
                        } else {
                            let (h, s, p) = run_direct_io_pipeline(
                                &cfg, &src_lp, &dst_lp, total_bytes, src_f, dst_f,
                            )?;
                            (h, s, p, "direct_io")
                        }
                    }
                    _ => {
                        let (h, s, p) = run_buffered_pipeline(&cfg, &src_lp, &dst_lp, total_bytes)?;
                        (h, s, p, "buffered")
                    }
                }
            } else {
                let (h, s, p) = run_buffered_pipeline(&cfg, &src_lp, &dst_lp, total_bytes)?;
                (h, s, p, "buffered")
            }
        }
        #[cfg(not(windows))]
        {
            let (h, s, p) = run_buffered_pipeline(&cfg, &src_lp, &dst_lp, total_bytes)?;
            (h, s, p, "buffered")
        }
    };

    // Exact size verification
    let dst_size = fs::metadata(&dst_lp).map(|m| m.len()).unwrap_or(0);
    if dst_size != total_bytes {
        let _ = fs::remove_file(&dst_lp);
        return Err(format!(
            "Size verification mismatch (expected {} bytes, got {} bytes)",
            total_bytes, dst_size
        ));
    }

    if cfg.verify {
        let ok = verify_destination_hash(&dst_lp, src_hash, total_bytes, active_mode)
            .map_err(|e| format!("Verification read error: {}", e))?;
        if !ok {
            let _ = fs::remove_file(&dst_lp);
            return Err("End-to-end byte hash verification mismatch — aborted safely".into());
        }
    }

    let active_secs = started
        .elapsed()
        .saturating_sub(paused_total)
        .as_secs_f64()
        .max(0.05);
    let final_speed = (total_bytes as f64 / (1024.0 * 1024.0)) / active_secs;
    emit_progress(
        total_bytes,
        total_bytes,
        final_speed,
        0,
        false,
        "done",
        active_mode,
    );
    Ok(())
}

fn main() {
    let cfg = match parse_args() {
        Ok(c) => c,
        Err(msg) => {
            eprintln!("ERROR: {}", msg);
            std::process::exit(2);
        }
    };

    if let Err(err) = run_copy(cfg) {
        eprintln!("ERROR: {}", err);
        std::process::exit(1);
    }
}
