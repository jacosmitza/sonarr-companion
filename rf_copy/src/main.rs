// Author: Jaco Smit & Google Gemini
// Date: 2026-12-14
//
// rf_copy — High-throughput double-buffered file copy sidecar for Radarr Companion & Sonarr Companion.
// Inspired by the off-thread high-performance copy architecture of gelenmedya/rustyfiles (MIT License):
//   https://github.com/gelenmedya/rustyfiles
//
// Features:
//   - Concurrent double-buffered Reader + Writer threads (4 MiB buffers via bounded sync_channel)
//     to pipeline Drive A reads and Drive B writes simultaneously.
//   - NTFS destination pre-allocation (set_len) to minimise file fragmentation on spinning HDDs.
//   - Windows extended-length path (\\?\) handling for paths >= 240 characters.
//   - Live JSON-Lines progress on stdout (copied, total, pct, speed_mbs, eta_s, paused).
//   - Optional speed cap (--speed-limit-mbs N), live Pause/Resume (--pause-file <path>),
//     and optional size/FNV-1a+streaming verification (--verify).

use std::env;
use std::fs::{self, File, OpenOptions};
use std::io::{self, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{mpsc, Arc};
use std::thread;
use std::time::{Duration, Instant};

const CHUNK_SIZE: usize = 4 * 1024 * 1024; // 4 MiB per buffer
const QUEUE_DEPTH: usize = 4; // 16 MiB total in-flight pipeline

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
                println!("rf_copy 1.0.0");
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

fn emit_progress(copied: u64, total: u64, speed_mbs: f64, eta_s: u64, paused: bool, phase: &str) {
    let pct = if total > 0 {
        ((copied as f64 / total as f64) * 100.0).min(100.0) as u64
    } else {
        100
    };
    println!(
        "{{\"copied\":{},\"total\":{},\"pct\":{},\"speed_mbs\":{:.1},\"eta_s\":{},\"paused\":{},\"phase\":\"{}\"}}",
        copied, total, pct, speed_mbs, eta_s, paused, phase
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

fn verify_destination_hash(dst_path: &Path, expected_hash: u64, expected_size: u64) -> io::Result<bool> {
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
            emit_progress(read_total, expected_size, 0.0, 0, false, "verify");
        }
    }
    Ok(h == expected_hash)
}

fn run_copy(cfg: Config) -> Result<(), String> {
    let src_lp = to_long_path(&cfg.src);
    let dst_lp = to_long_path(&cfg.dst);

    let src_meta = fs::metadata(&src_lp).map_err(|e| format!("Cannot read source metadata: {}", e))?;
    let total_bytes = src_meta.len();

    if let Some(parent) = dst_lp.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("Cannot create destination directory: {}", e))?;
    }

    let mut dst_file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&dst_lp)
        .map_err(|e| format!("Cannot open destination file: {}", e))?;

    // NTFS destination pre-allocation to minimise disk fragmentation on spinning HDDs
    if total_bytes > 0 {
        let _ = dst_file.set_len(total_bytes);
    }

    let (tx, rx) = mpsc::sync_channel::<Vec<u8>>(QUEUE_DEPTH);
    let abort_flag = Arc::new(AtomicBool::new(false));
    let reader_abort = Arc::clone(&abort_flag);
    let reader_src = src_lp.clone();
    let compute_hash = cfg.verify;

    // Dedicated Reader thread (concurrent with Writer thread)
    let reader_handle = thread::spawn(move || -> Result<u64, String> {
        let mut src_file = File::open(&reader_src).map_err(|e| format!("Cannot open source file: {}", e))?;
        let mut src_hash: u64 = 0xcbf2_9ce4_8422_2325;
        loop {
            if reader_abort.load(Ordering::Relaxed) {
                return Err("Aborted by writer".into());
            }
            let mut buf = vec![0u8; CHUNK_SIZE];
            let n = src_file.read(&mut buf).map_err(|e| format!("Source read error: {}", e))?;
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

    // Main thread acts as Writer + live progress / pause / throttle controller
    let started = Instant::now();
    let mut paused_total = Duration::ZERO;
    let mut copied: u64 = 0;
    let mut last_emit = Instant::now();
    emit_progress(0, total_bytes, 0.0, 0, false, "copy");

    for chunk in rx {
        // Handle live Pause/Resume cleanly via pause_file sentinel
        if let Some(ref pf) = cfg.pause_file {
            if pf.exists() {
                let p_start = Instant::now();
                emit_progress(copied, total_bytes, 0.0, 0, true, "paused");
                while pf.exists() {
                    thread::sleep(Duration::from_millis(150));
                }
                paused_total += p_start.elapsed();
            }
        }

        if let Err(e) = dst_file.write_all(&chunk) {
            abort_flag.store(true, Ordering::Relaxed);
            let _ = reader_handle.join();
            let _ = fs::remove_file(&dst_lp);
            return Err(format!("Destination write error: {}", e));
        }

        copied += chunk.len() as u64;

        // Optional transfer speed cap (MB/s)
        if cfg.speed_limit_mbs > 0 && copied > 0 {
            let active_secs = started.elapsed().saturating_sub(paused_total).as_secs_f64().max(0.01);
            let expected_secs = (copied as f64 / (1024.0 * 1024.0)) / (cfg.speed_limit_mbs as f64);
            if expected_secs > active_secs {
                let sleep_secs = (expected_secs - active_secs).min(1.0);
                if sleep_secs > 0.01 {
                    thread::sleep(Duration::from_secs_f64(sleep_secs));
                }
            }
        }

        if last_emit.elapsed() >= Duration::from_millis(300) || copied >= total_bytes {
            last_emit = Instant::now();
            let active_secs = started.elapsed().saturating_sub(paused_total).as_secs_f64().max(0.05);
            let speed_mbs = (copied as f64 / (1024.0 * 1024.0)) / active_secs;
            let rem_mb = (total_bytes.saturating_sub(copied) as f64) / (1024.0 * 1024.0);
            let eta_s = if speed_mbs > 0.1 { (rem_mb / speed_mbs) as u64 } else { 0 };
            emit_progress(copied, total_bytes, speed_mbs, eta_s, false, "copy");
        }
    }

    dst_file.flush().map_err(|e| format!("Flush failed: {}", e))?;
    drop(dst_file);

    let src_hash = reader_handle
        .join()
        .map_err(|_| "Reader thread panicked".to_string())??;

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
        let ok = verify_destination_hash(&dst_lp, src_hash, total_bytes)
            .map_err(|e| format!("Verification read error: {}", e))?;
        if !ok {
            let _ = fs::remove_file(&dst_lp);
            return Err("End-to-end byte hash verification mismatch — aborted safely".into());
        }
    }

    let active_secs = started.elapsed().saturating_sub(paused_total).as_secs_f64().max(0.05);
    let final_speed = (copied as f64 / (1024.0 * 1024.0)) / active_secs;
    emit_progress(total_bytes, total_bytes, final_speed, 0, false, "done");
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
