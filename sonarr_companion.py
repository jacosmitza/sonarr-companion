# Author: Jaco Smit & Google Gemini
# Date: 2026-12-22
# Sonarr Companion - Local-First Multi-Drive TV Series Organiser for Sonarr v3/v4

from __future__ import annotations

import atexit
import base64
import concurrent.futures
import contextlib
import ctypes
import ctypes.wintypes
import datetime
import html
import http.cookiejar
import http.server
import importlib.util
import json
import logging
import logging.handlers
import os
import pathlib
import re
import shutil
import socketserver
import sqlite3
import subprocess
import sys
import threading
import time
import traceback
import urllib.error
import urllib.parse
import urllib.request
import uuid
import webbrowser
from typing import Any, Dict, List, Optional, Set, Tuple

try:
    from pymediainfo import MediaInfo  # type: ignore
    HAS_PYMEDIAINFO = True
except Exception:
    MediaInfo = None  # type: ignore
    HAS_PYMEDIAINFO = False

try:
    from send2trash import send2trash  # type: ignore
    HAS_SEND2TRASH = True
except Exception:
    send2trash = None  # type: ignore
    HAS_SEND2TRASH = False

APP_NAME = "Sonarr Companion"
APP_VERSION = "v1.2.2"
BIND_HOST = "127.0.0.1"
BIND_PORT = 8086
SERVER_INSTANCE_ID = f"{os.getpid()}-{int(time.time() * 1000)}"
_CLIENT_CONNECTED_EVENT = threading.Event()
_LAST_CLIENT_POLL_TS = 0.0
PEER_APP_NAME = "Radarr Companion"
PEER_HOST = "127.0.0.1"
PEER_PORT = 8085
PEER_BASE_URL = f"http://{PEER_HOST}:{PEER_PORT}"
PEER_SCAN_MUTEX_NAME = "Local\\ArrCompanion_DiskScan_Mutex"
IS_FROZEN = bool(getattr(sys, "frozen", False))
BASE_DIR = pathlib.Path(sys.executable).resolve().parent if IS_FROZEN else pathlib.Path(__file__).resolve().parent
RESOURCE_DIR = pathlib.Path(getattr(sys, "_MEIPASS", BASE_DIR)) if IS_FROZEN else BASE_DIR
DB_PATH = BASE_DIR / "sonarr_companion.db"
DASHBOARD_PATH = RESOURCE_DIR / "dashboard.html"
LOG_PATH = BASE_DIR / "sonarr_companion.log"

LOGGER = logging.getLogger("sonarr_companion")


LOG_RETENTION_DAYS = 2
_LOG_LINE_TS_RE = re.compile(r"^(\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2})\b")


def _prune_old_logs(max_age_days: int = LOG_RETENTION_DAYS) -> None:
    cutoff_ts = time.time() - (max_age_days * 86400)
    cutoff_dt = datetime.datetime.now() - datetime.timedelta(days=max_age_days)
    try:
        for p in BASE_DIR.glob("sonarr_companion.log*"):
            try:
                if not p.is_file():
                    continue
                if p != LOG_PATH:
                    if p.stat().st_mtime < cutoff_ts:
                        p.unlink(missing_ok=True)
                    continue
                # Line-level retention pruning on active logfile
                lines = p.read_text(encoding="utf-8", errors="replace").splitlines(keepends=True)
                kept: List[str] = []
                keep_current = True
                for line in lines:
                    m = _LOG_LINE_TS_RE.match(line)
                    if m:
                        try:
                            line_dt = datetime.datetime.strptime(m.group(1), "%Y-%m-%d %H:%M:%S")
                            keep_current = line_dt >= cutoff_dt
                        except ValueError:
                            keep_current = True
                    if keep_current:
                        kept.append(line)
                if len(kept) < len(lines):
                    p.write_text("".join(kept), encoding="utf-8")
            except OSError:
                continue
    except OSError:
        pass


def setup_logging() -> logging.Logger:
    if LOGGER.handlers:
        return LOGGER
    _prune_old_logs(LOG_RETENTION_DAYS)
    LOGGER.setLevel(logging.INFO)
    fmt = logging.Formatter("%(asctime)s [%(levelname)s] [%(threadName)s] %(message)s", "%Y-%m-%d %H:%M:%S")
    try:
        fh = logging.handlers.RotatingFileHandler(
            str(LOG_PATH), maxBytes=2 * 1024 * 1024, backupCount=3, encoding="utf-8"
        )
        fh.setFormatter(fmt)
        LOGGER.addHandler(fh)
    except OSError:
        pass
    sh = logging.StreamHandler(sys.stdout)
    sh.setFormatter(fmt)
    LOGGER.addHandler(sh)
    return LOGGER


def _log_uncaught_exception(exc_type, exc_value, exc_tb) -> None:
    if issubclass(exc_type, KeyboardInterrupt):
        sys.__excepthook__(exc_type, exc_value, exc_tb)
        return
    LOGGER.error("Uncaught exception:\n%s", "".join(traceback.format_exception(exc_type, exc_value, exc_tb)))


def _log_thread_exception(args) -> None:
    LOGGER.error(
        "Uncaught thread exception in %s:\n%s",
        getattr(args.thread, "name", "unknown"),
        "".join(traceback.format_exception(args.exc_type, args.exc_value, args.exc_traceback)),
    )

VIDEO_EXTENSIONS = {".mkv", ".mp4", ".avi", ".m4v", ".mov", ".wmv", ".ts", ".m2ts"}
SUBTITLE_EXTENSIONS = {".srt", ".ass", ".ssa", ".sub", ".idx", ".vtt"}
CLUTTER_EXTENSIONS = {
    ".nfo", ".txt", ".jpg", ".jpeg", ".png", ".gif", ".bmp", ".sfv",
    ".srr", ".srs", ".nzb", ".url", ".htm", ".html", ".exe", ".bat", ".cmd",
}
SAMPLE_RE = re.compile(
    r"(?:^|[\s._\-\[\(])(sample|trailer|featurette|behind[\s._\-]?the[\s._\-]?scenes|deleted[\s._\-]?scenes|extras?|bonus|teaser|promo)(?:$|[\s._\-\]\)])",
    re.IGNORECASE,
)

COPY_CHUNK_BYTES = 4 * 1024 * 1024  # 4 MiB chunked cross-drive copy
SONARR_WRITE_MIN_INTERVAL = 0.15  # ~150 ms write pacing
RETRY_POLL_INTERVAL = 30.0
RETRY_DUE_INTERVAL = 60.0
DRIVE_PROBE_TIMEOUT = 1.5
DRIVE_CACHE_TTL = 30.0
MASKED_SECRET = "••••••••"

DB_LOCK = threading.RLock()
SONARR_WRITE_LOCK = threading.Lock()
ACTIVE_TRANSFERS_LOCK = threading.Lock()
JOB_LOCK = threading.RLock()
DRIVE_CACHE_LOCK = threading.Lock()
SCAN_STATE_LOCK = threading.RLock()

_LAST_SONARR_WRITE_TS = 0.0
_LAST_SCAN_COMPLETED_TS = 0.0
_ACTIVE_TRANSFERS: Set[str] = set()
_DRIVE_CACHE: Dict[str, Any] = {"ts": 0.0, "drives": []}
_SHUTDOWN_EVENT = threading.Event()
_HTTP_SERVER: Optional[socketserver.ThreadingMixIn] = None

# In-memory live scan & Sonarr sync cache
_SONARR_CACHE: Dict[str, Any] = {
    "synced_at": None,
    "status": None,
    "root_folders": [],
    "series": [],
    "episodes_by_series": {},
    "episode_files_by_series": {},
    "naming": {},
    "tags": [],
    "quality_profiles": [],
    "custom_formats": [],
    "custom_filters": [],
}

_SCAN_RESULTS: Dict[str, Any] = {
    "scan_seq": 0,
    "last_scan_at": None,
    "duplicates": [],
    "stranded": [],
    "unimported_series": [],
    "empty_folders": [],
    "stale_season_folders": [],
    "malformed_episodes": [],
    "ignored_intake": [],
    "missing_roots": [],
    "stats": {
        "video_files_scanned": 0,
        "duplicate_groups": 0,
        "stranded_items": 0,
        "unimported_series": 0,
        "empty_folders": 0,
        "stale_season_folders": 0,
        "malformed_episodes": 0,
        "ignored_intake_count": 0,
        "intake_purged": 0,
    },
}

DEFAULT_CONFIG: Dict[str, Any] = {
    "sonarr_url": "http://127.0.0.1:8989",
    "sonarr_api_key": "",
    "library_folders": [],
    "intake_folders": [],
    "ignored_folders": [],
    "import_marked_folders": [],
    "default_staging_folder": "",
    "quarantine_mode": "recycle_bin",  # recycle_bin | folder
    "min_episode_mb": 45,
    "auto_register_unmapped": False,
    "auto_purge_empty_intake": True,
    "auto_run_library_maintenance": False,
    "quarantine_retention_days": 0,
    "use_sonarr_quality_profiles": True,
    "copy_engine": "rf_copy",  # rf_copy (Rust sidecar) | fast_win32 | python
    "copy_speed_limit_mbs": 0,
    "verify_copied_files": False,
    "post_move_auto_contig": True,
    "wait_for_peer_disk_ops": True,
    "auto_scan_enabled": True,
    "auto_scan_interval_minutes": 5,
    "defrag_x_last_runs": {},
    "torrent_client": "none",  # none | qbittorrent | transmission | deluge
    "torrent_url": "http://127.0.0.1:8080",
    "torrent_username": "",
    "torrent_password": "",
    "series_groups_root_parent": "",
    "skip_zero_kb_series": True,
    "job_sort_order": "newest",  # newest | oldest
    "job_auto_clear": False,
    "job_hung_purge_value": 24,
    "job_hung_purge_unit": "hours",  # hours | days
    "job_hung_auto_purge": True,
    "defrag_schedule": "off",  # off | daily | weekly | biweekly | monthly
    "defrag_contig_path": "",
    "defrag_last_run": "",
    "update_repo": "JacoSmitZA/sonarr-companion",
}


# ---------------------------------------------------------------------------
# 64-bit Windows DPAPI Secret Encryption
# ---------------------------------------------------------------------------

class _DATA_BLOB(ctypes.Structure):
    _fields_ = [
        ("cbData", ctypes.wintypes.DWORD),
        ("pbData", ctypes.POINTER(ctypes.c_ubyte)),
    ]


def _dpapi_available() -> bool:
    return os.name == "nt" and hasattr(ctypes, "windll")


def dpapi_encrypt(plaintext: str) -> str:
    if not plaintext:
        return ""
    if plaintext.startswith("dpapi:"):
        return plaintext
    raw = plaintext.encode("utf-8")
    if not _dpapi_available():
        return "b64:" + base64.b64encode(raw).decode("ascii")
    crypt32 = ctypes.windll.crypt32
    kernel32 = ctypes.windll.kernel32
    crypt32.CryptProtectData.argtypes = [
        ctypes.POINTER(_DATA_BLOB),
        ctypes.c_wchar_p,
        ctypes.POINTER(_DATA_BLOB),
        ctypes.c_void_p,
        ctypes.c_void_p,
        ctypes.wintypes.DWORD,
        ctypes.POINTER(_DATA_BLOB),
    ]
    crypt32.CryptProtectData.restype = ctypes.wintypes.BOOL
    kernel32.LocalFree.argtypes = [ctypes.c_void_p]
    kernel32.LocalFree.restype = ctypes.c_void_p

    buf = (ctypes.c_ubyte * len(raw)).from_buffer_copy(raw)
    blob_in = _DATA_BLOB(len(raw), buf)
    blob_out = _DATA_BLOB()
    # CRYPTPROTECT_UI_FORBIDDEN = 0x01
    ok = crypt32.CryptProtectData(
        ctypes.byref(blob_in),
        APP_NAME,
        None,
        None,
        None,
        0x01,
        ctypes.byref(blob_out),
    )
    if not ok:
        raise OSError("Windows DPAPI CryptProtectData failed.")
    try:
        out_bytes = ctypes.string_at(blob_out.pbData, blob_out.cbData)
        return "dpapi:" + base64.b64encode(out_bytes).decode("ascii")
    finally:
        if blob_out.pbData:
            kernel32.LocalFree(blob_out.pbData)


def dpapi_decrypt(stored: str) -> str:
    if not stored:
        return ""
    if stored.startswith("b64:"):
        try:
            return base64.b64decode(stored[4:].encode("ascii")).decode("utf-8")
        except Exception:
            return ""
    if not stored.startswith("dpapi:"):
        return stored
    if not _dpapi_available():
        return ""
    raw = base64.b64decode(stored[6:].encode("ascii"))
    crypt32 = ctypes.windll.crypt32
    kernel32 = ctypes.windll.kernel32
    crypt32.CryptUnprotectData.argtypes = [
        ctypes.POINTER(_DATA_BLOB),
        ctypes.POINTER(ctypes.c_wchar_p),
        ctypes.POINTER(_DATA_BLOB),
        ctypes.c_void_p,
        ctypes.c_void_p,
        ctypes.wintypes.DWORD,
        ctypes.POINTER(_DATA_BLOB),
    ]
    crypt32.CryptUnprotectData.restype = ctypes.wintypes.BOOL
    kernel32.LocalFree.argtypes = [ctypes.c_void_p]
    kernel32.LocalFree.restype = ctypes.c_void_p

    buf = (ctypes.c_ubyte * len(raw)).from_buffer_copy(raw)
    blob_in = _DATA_BLOB(len(raw), buf)
    blob_out = _DATA_BLOB()
    ok = crypt32.CryptUnprotectData(
        ctypes.byref(blob_in),
        None,
        None,
        None,
        None,
        0x01,
        ctypes.byref(blob_out),
    )
    if not ok:
        return ""
    try:
        out_bytes = ctypes.string_at(blob_out.pbData, blob_out.cbData)
        return out_bytes.decode("utf-8")
    finally:
        if blob_out.pbData:
            kernel32.LocalFree(blob_out.pbData)


# ---------------------------------------------------------------------------
# Path, Transfer & Sample Guards
# ---------------------------------------------------------------------------

def norm_path(p: str) -> str:
    if not p:
        return ""
    cleaned = os.path.normpath(p.strip())
    if len(cleaned) == 2 and cleaned[1] == ":":
        cleaned += os.sep
    return cleaned


def norm_key(p: str) -> str:
    return norm_path(p).lower().rstrip("\\/")


def drive_root(p: str) -> str:
    drive, _ = os.path.splitdrive(norm_path(p))
    if drive:
        return drive.upper() + "\\"
    return ""


def same_drive(p1: str, p2: str) -> bool:
    d1 = os.path.splitdrive(norm_path(p1))[0].lower()
    d2 = os.path.splitdrive(norm_path(p2))[0].lower()
    return bool(d1) and d1 == d2


@contextlib.contextmanager
def track_active_transfer(paths: List[str]):
    keys = [norm_key(p) for p in paths if p]
    with ACTIVE_TRANSFERS_LOCK:
        for k in keys:
            _ACTIVE_TRANSFERS.add(k)
    try:
        yield
    finally:
        with ACTIVE_TRANSFERS_LOCK:
            for k in keys:
                _ACTIVE_TRANSFERS.discard(k)


def is_active_transfer(path: str) -> bool:
    if not path:
        return False
    if path.lower().endswith(".sc_tmp"):
        return True
    key = norm_key(path)
    with ACTIVE_TRANSFERS_LOCK:
        return key in _ACTIVE_TRANSFERS


def is_sample_video_file(path: str, size_bytes: Optional[int] = None) -> bool:
    p = pathlib.Path(path)
    name_no_ext = p.stem
    parent_name = p.parent.name
    if SAMPLE_RE.search(name_no_ext) or SAMPLE_RE.search(parent_name):
        if size_bytes is None:
            try:
                size_bytes = p.stat().st_size
            except OSError:
                size_bytes = 0
        # Small sample/trailer (< 180 MB) or explicitly in a Samples/Extras directory
        if size_bytes < 180 * 1024 * 1024 or parent_name.lower() in {"sample", "samples", "extras", "featurettes", "trailers"}:
            return True
    return False


def is_file_locked(path: str) -> bool:
    if not os.path.exists(path):
        return False
    if is_active_transfer(path):
        return True
    try:
        with open(path, "r+b"):
            pass
    except PermissionError:
        return True
    except OSError:
        return True
    if os.name == "nt":
        # Non-destructive rename self-check detects shared read locks held by torrent clients
        try:
            os.rename(path, path)
        except OSError:
            return True
    return False


def sanitise_filename(name: str) -> str:
    cleaned = re.sub(r'[<>:"/\\|?*\x00-\x1f]', "", name)
    cleaned = re.sub(r"\s+", " ", cleaned).strip(" .")
    return cleaned or "Untitled"


def _win_long_path(path: str) -> str:
    """Apply the Windows extended-length prefix (\\\\?\\) when a path approaches MAX_PATH."""
    p = norm_path(path)
    if os.name != "nt" or len(p) < 240 or p.startswith("\\\\?\\"):
        return p
    if p.startswith("\\\\"):
        return "\\\\?\\UNC\\" + p.lstrip("\\")
    return "\\\\?\\" + p


def utc_now_iso() -> str:
    return datetime.datetime.now(datetime.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


# ---------------------------------------------------------------------------
# Embedded WAL-Mode SQLite Database
# ---------------------------------------------------------------------------

def _get_conn() -> sqlite3.Connection:
    conn = sqlite3.connect(str(DB_PATH), timeout=30.0, check_same_thread=False)
    conn.row_factory = sqlite3.Row
    conn.execute("PRAGMA journal_mode=WAL;")
    conn.execute("PRAGMA synchronous=NORMAL;")
    conn.execute("PRAGMA foreign_keys=ON;")
    return conn


def init_db() -> None:
    with DB_LOCK:
        conn = _get_conn()
        try:
            conn.executescript(
                """
                CREATE TABLE IF NOT EXISTS kv_config (
                    key TEXT PRIMARY KEY,
                    value TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS series_groups (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    group_type TEXT NOT NULL,
                    match_value TEXT NOT NULL DEFAULT '',
                    target_root TEXT NOT NULL DEFAULT '',
                    series_ids TEXT NOT NULL DEFAULT '[]',
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS series_group_ignores (
                    series_id INTEGER PRIMARY KEY,
                    title TEXT NOT NULL,
                    path TEXT NOT NULL DEFAULT '',
                    reason TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS routing_rules (
                    id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    priority INTEGER NOT NULL,
                    enabled INTEGER NOT NULL DEFAULT 1,
                    criteria_json TEXT NOT NULL DEFAULT '{}',
                    target_root TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS routing_ignores (
                    series_id INTEGER PRIMARY KEY,
                    title TEXT NOT NULL,
                    path TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS retry_move_queue (
                    id TEXT PRIMARY KEY,
                    job_type TEXT NOT NULL,
                    label TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    reason TEXT NOT NULL DEFAULT '',
                    attempts INTEGER NOT NULL DEFAULT 0,
                    next_retry_at REAL NOT NULL,
                    created_at TEXT NOT NULL,
                    last_error TEXT NOT NULL DEFAULT ''
                );
                CREATE TABLE IF NOT EXISTS job_history (
                    id TEXT PRIMARY KEY,
                    job_type TEXT NOT NULL,
                    label TEXT NOT NULL,
                    status TEXT NOT NULL,
                    progress REAL NOT NULL DEFAULT 0,
                    message TEXT NOT NULL DEFAULT '',
                    details_json TEXT NOT NULL DEFAULT '{}',
                    created_at REAL NOT NULL,
                    finished_at REAL
                );
                CREATE TABLE IF NOT EXISTS missing_folder_ignores (
                    path_key TEXT PRIMARY KEY,
                    original_path TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS quarantine_log (
                    id TEXT PRIMARY KEY,
                    original_path TEXT NOT NULL,
                    quarantine_path TEXT NOT NULL,
                    size_bytes INTEGER NOT NULL DEFAULT 0,
                    reason TEXT NOT NULL DEFAULT '',
                    created_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS mediainfo_cache (
                    path_key TEXT PRIMARY KEY,
                    size_bytes INTEGER NOT NULL,
                    mtime_ns INTEGER NOT NULL,
                    payload_json TEXT NOT NULL,
                    updated_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS intake_ignores (
                    id TEXT PRIMARY KEY,
                    scope TEXT NOT NULL,
                    series_norm TEXT NOT NULL,
                    season_num INTEGER,
                    episode_key TEXT NOT NULL DEFAULT '',
                    display_label TEXT NOT NULL,
                    created_at TEXT NOT NULL
                );
                """
            )
            conn.commit()
        finally:
            conn.close()


def list_intake_ignores() -> List[Dict[str, Any]]:
    with DB_LOCK:
        conn = _get_conn()
        try:
            rows = conn.execute(
                "SELECT id, scope, series_norm, season_num, episode_key, display_label, created_at "
                "FROM intake_ignores ORDER BY created_at DESC"
            ).fetchall()
            return [dict(r) for r in rows]
        finally:
            conn.close()


def add_intake_ignore(
    scope: str,
    series_title: str,
    season_num: Optional[int] = None,
    episode_key: str = "",
    display_label: str = "",
) -> Dict[str, Any]:
    sc_val = str(scope or "").strip().lower()
    if sc_val not in {"series", "season", "episode"}:
        raise ValueError("Ignore scope must be 'series', 'season', or 'episode'.")
    clean_t, _ = clean_series_folder_title(series_title)
    s_norm = normalise_title(clean_t or series_title)
    if not s_norm:
        raise ValueError("Series title is required to create an intake ignore rule.")
    s_num: Optional[int] = int(season_num) if (sc_val == "season" and season_num is not None) else None
    ep_k = str(episode_key or "").strip().upper() if sc_val == "episode" else ""
    if sc_val == "season" and s_num is None:
        raise ValueError("Season number is required for a season ignore rule.")
    if sc_val == "episode" and not ep_k:
        raise ValueError("Episode key (e.g. S01E03) is required for an episode ignore rule.")

    rule_sig = f"{sc_val}|{s_norm}|{'' if s_num is None else s_num}|{ep_k}"
    rid = uuid.uuid5(uuid.NAMESPACE_DNS, "intake_ignore:" + rule_sig).hex[:12]
    if not display_label:
        base_name = clean_t or series_title
        if sc_val == "series":
            display_label = f"{base_name} (All Seasons)"
        elif sc_val == "season":
            display_label = f"{base_name} — {format_season_folder(s_num)}"
        else:
            display_label = f"{base_name} — {ep_k}"
    created_at = utc_now_iso()
    with DB_LOCK:
        conn = _get_conn()
        try:
            conn.execute(
                "INSERT OR REPLACE INTO intake_ignores(id, scope, series_norm, season_num, episode_key, display_label, created_at) "
                "VALUES(?, ?, ?, ?, ?, ?, ?)",
                (rid, sc_val, s_norm, s_num, ep_k, display_label, created_at),
            )
            conn.commit()
        finally:
            conn.close()
    return {
        "id": rid,
        "scope": sc_val,
        "series_norm": s_norm,
        "season_num": s_num,
        "episode_key": ep_k,
        "display_label": display_label,
        "created_at": created_at,
    }


def remove_intake_ignore(ignore_id: str) -> Dict[str, Any]:
    rid = str(ignore_id or "").strip()
    if not rid:
        raise ValueError("Ignore rule ID is required.")
    with DB_LOCK:
        conn = _get_conn()
        try:
            cur = conn.execute("DELETE FROM intake_ignores WHERE id=?", (rid,))
            conn.commit()
            removed = cur.rowcount
        finally:
            conn.close()
    return {"removed": removed, "id": rid}


def clear_intake_ignores() -> Dict[str, Any]:
    with DB_LOCK:
        conn = _get_conn()
        try:
            cur = conn.execute("DELETE FROM intake_ignores")
            conn.commit()
            removed = cur.rowcount
        finally:
            conn.close()
    return {"removed": removed}


def _is_intake_item_ignored(ep_meta: Dict[str, Any], series_title: str, ignores: List[Dict[str, Any]]) -> bool:
    if not ignores:
        return False
    clean_t, _ = clean_series_folder_title(series_title)
    s_norms = {normalise_title(series_title), normalise_title(clean_t)} - {""}
    ep_season = ep_meta.get("season")
    ep_key = str(ep_meta.get("key") or "").strip().upper()
    for rule in ignores:
        if rule.get("series_norm") not in s_norms:
            continue
        sc_val = rule.get("scope")
        if sc_val == "series":
            return True
        if sc_val == "season" and ep_season is not None and rule.get("season_num") is not None:
            if int(ep_season) == int(rule["season_num"]):
                return True
        if sc_val == "episode" and ep_key and ep_key == str(rule.get("episode_key") or "").strip().upper():
            return True
    return False


def _filter_cached_stranded_against_ignores(ignores: List[Dict[str, Any]]) -> None:
    """Immediately prunes ignored files/entries from cached _SCAN_RESULTS['stranded'] after adding an ignore rule."""
    with SCAN_STATE_LOCK:
        updated: List[Dict[str, Any]] = []
        for s in (_SCAN_RESULTS.get("stranded") or []):
            s_title = s.get("clean_title") or s.get("title") or ""
            kept_files = [
                f for f in (s.get("files") or [])
                if not _is_intake_item_ignored(f.get("ep_meta") or {}, s_title, ignores)
            ]
            if not kept_files:
                continue
            s_copy = dict(s)
            s_copy["files"] = kept_files
            s_copy["kind"] = "season_pack" if len(kept_files) > 1 else "episode"
            s_copy["episode_summary"] = (
                f"{len(kept_files)} episodes"
                if len(kept_files) > 1
                else str((kept_files[0].get("ep_meta") or {}).get("key") or "")
            )
            s_copy["total_bytes"] = sum(int(f.get("size_bytes") or 0) for f in kept_files)
            s_copy["any_seeding"] = any(f.get("seeding") for f in kept_files)
            s_copy["any_locked"] = any(f.get("locked") for f in kept_files)
            updated.append(s_copy)
        _SCAN_RESULTS["stranded"] = updated
        _SCAN_RESULTS["ignored_intake"] = list(ignores)
        _SCAN_RESULTS["stats"]["stranded_items"] = len(updated)
        _SCAN_RESULTS["stats"]["ignored_intake_count"] = len(ignores)


def load_config(include_secrets: bool = False) -> Dict[str, Any]:
    cfg = dict(DEFAULT_CONFIG)
    with DB_LOCK:
        conn = _get_conn()
        try:
            rows = conn.execute("SELECT key, value FROM kv_config").fetchall()
            for r in rows:
                try:
                    cfg[r["key"]] = json.loads(r["value"])
                except Exception:
                    cfg[r["key"]] = r["value"]
        finally:
            conn.close()

    cfg["auto_scan_enabled"] = bool(cfg.get("auto_scan_enabled", True))
    try:
        cfg["auto_scan_interval_minutes"] = max(1, min(1440, int(cfg.get("auto_scan_interval_minutes", 5) or 5)))
    except (TypeError, ValueError):
        cfg["auto_scan_interval_minutes"] = 5

    if include_secrets:
        cfg["sonarr_api_key"] = dpapi_decrypt(str(cfg.get("sonarr_api_key") or ""))
        cfg["torrent_password"] = dpapi_decrypt(str(cfg.get("torrent_password") or ""))
    else:
        cfg["sonarr_api_key_set"] = bool(cfg.get("sonarr_api_key"))
        cfg["torrent_password_set"] = bool(cfg.get("torrent_password"))
        cfg["sonarr_api_key"] = MASKED_SECRET if cfg["sonarr_api_key_set"] else ""
        cfg["torrent_password"] = MASKED_SECRET if cfg["torrent_password_set"] else ""
    return cfg


def save_config(incoming: Dict[str, Any]) -> Dict[str, Any]:
    """Defensive config merge preserving existing settings and DPAPI secrets."""
    with DB_LOCK:
        current_raw = dict(DEFAULT_CONFIG)
        conn = _get_conn()
        try:
            for r in conn.execute("SELECT key, value FROM kv_config").fetchall():
                try:
                    current_raw[r["key"]] = json.loads(r["value"])
                except Exception:
                    current_raw[r["key"]] = r["value"]

            merged_cfg = dict(current_raw)
            for k, v in incoming.items():
                if k in {"sonarr_api_key_set", "torrent_password_set", "clear_sonarr_api_key", "clear_torrent_password"}:
                    continue
                if k == "sonarr_api_key":
                    if incoming.get("clear_sonarr_api_key"):
                        merged_cfg[k] = ""
                    elif isinstance(v, str) and v and v != MASKED_SECRET:
                        merged_cfg[k] = dpapi_encrypt(v.strip())
                    continue
                if k == "torrent_password":
                    if incoming.get("clear_torrent_password"):
                        merged_cfg[k] = ""
                    elif isinstance(v, str) and v and v != MASKED_SECRET:
                        merged_cfg[k] = dpapi_encrypt(v)
                    continue
                if k in {"library_folders", "intake_folders", "ignored_folders", "import_marked_folders"} and isinstance(v, list):
                    deduped: List[str] = []
                    seen: Set[str] = set()
                    for item in v:
                        if isinstance(item, str) and item.strip():
                            np = norm_path(item)
                            nk = norm_key(np)
                            if nk not in seen:
                                seen.add(nk)
                                deduped.append(np)
                    merged_cfg[k] = deduped
                    continue
                if k in {"default_staging_folder", "series_groups_root_parent", "defrag_contig_path"} and isinstance(v, str):
                    merged_cfg[k] = norm_path(v) if v.strip() else ""
                    continue
                merged_cfg[k] = v

            if incoming.get("clear_sonarr_api_key"):
                merged_cfg["sonarr_api_key"] = ""
            if incoming.get("clear_torrent_password"):
                merged_cfg["torrent_password"] = ""
            merged_cfg["auto_scan_enabled"] = bool(merged_cfg.get("auto_scan_enabled", True))
            try:
                merged_cfg["auto_scan_interval_minutes"] = max(
                    1, min(1440, int(merged_cfg.get("auto_scan_interval_minutes", 5) or 5))
                )
            except (TypeError, ValueError):
                merged_cfg["auto_scan_interval_minutes"] = 5

            for k, v in merged_cfg.items():
                conn.execute(
                    "INSERT INTO kv_config(key, value) VALUES(?, ?) "
                    "ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (k, json.dumps(v)),
                )
            conn.commit()
        finally:
            conn.close()
    return load_config(include_secrets=False)


# ---------------------------------------------------------------------------
# Job Queue Manager
# ---------------------------------------------------------------------------

def create_job(job_type: str, label: str, details: Optional[Dict[str, Any]] = None) -> str:
    job_id = uuid.uuid4().hex[:12]
    now = time.time()
    with DB_LOCK:
        conn = _get_conn()
        try:
            conn.execute(
                "INSERT INTO job_history(id, job_type, label, status, progress, message, details_json, created_at, finished_at) "
                "VALUES(?, ?, ?, 'queued', 0, 'Queued', ?, ?, NULL)",
                (job_id, job_type, label, json.dumps(details or {}), now),
            )
            conn.commit()
        finally:
            conn.close()
    return job_id


def update_job(
    job_id: str,
    status: Optional[str] = None,
    progress: Optional[float] = None,
    message: Optional[str] = None,
    details: Optional[Dict[str, Any]] = None,
) -> None:
    fields: List[str] = []
    params: List[Any] = []
    if status is not None:
        fields.append("status=?")
        params.append(status)
        if status in {"completed", "failed", "deferred", "cancelled"}:
            fields.append("finished_at=?")
            params.append(time.time())
    if progress is not None:
        fields.append("progress=?")
        params.append(max(0.0, min(100.0, float(progress))))
    if message is not None:
        fields.append("message=?")
        params.append(str(message))
    if details is not None:
        fields.append("details_json=?")
        params.append(json.dumps(details))
    if not fields:
        return
    params.append(job_id)
    with DB_LOCK:
        conn = _get_conn()
        try:
            conn.execute(f"UPDATE job_history SET {', '.join(fields)} WHERE id=?", params)
            conn.commit()
            if status == "completed":
                cfg = load_config(include_secrets=False)
                if cfg.get("job_auto_clear"):
                    conn.execute("DELETE FROM job_history WHERE status='completed'")
                    conn.commit()
        finally:
            conn.close()
    with LOCAL_SCAN_LOCK:
        if LOCAL_SCAN_STATE.get("job_id") == job_id:
            if progress is not None:
                LOCAL_SCAN_STATE["progress"] = int(round(max(0.0, min(100.0, float(progress)))))
            if message is not None:
                LOCAL_SCAN_STATE["status"] = str(message)


# ---------------------------------------------------------------------------
# Cross-App Peer Disk Scan Coordination (Sonarr Companion <-> Radarr Companion)
# ---------------------------------------------------------------------------

LOCAL_SCAN_LOCK = threading.Lock()
_LOCAL_SCAN_FALLBACK_LOCK = threading.Lock()
PEER_WAKE_EVENT = threading.Event()
LOCAL_SCAN_STATE: Dict[str, Any] = {
    "active": False,
    "waiting_for_peer": False,
    "job_id": None,
    "status": "Idle",
    "progress": 0,
    "started_at": 0.0,
}

PEER_DISK_OP_LOCK = threading.Lock()
PEER_DISK_OP_STATE: Dict[str, Any] = {
    "active": False,
    "operation": "",
    "drives": [],
    "detail": "",
    "progress": 0,
    "started_at": 0.0,
}
_PEER_STATUS_CACHE: Dict[str, Any] = {"ts": 0.0, "data": None}
_PEER_STATUS_CACHE_LOCK = threading.Lock()
PEER_LOCK_STALE_SECONDS = 35.0
PEER_SELF_LOCK_NAME = "sonarr_companion.json"
PEER_OTHER_LOCK_NAME = "radarr_companion.json"


def _get_peer_lock_dir() -> pathlib.Path:
    base = os.environ.get("LOCALAPPDATA") or os.environ.get("TEMP") or str(BASE_DIR)
    lock_dir = pathlib.Path(base) / "ArrCompanion" / "disk_locks"
    try:
        lock_dir.mkdir(parents=True, exist_ok=True)
        return lock_dir
    except OSError:
        fallback = pathlib.Path(os.environ.get("TEMP") or str(BASE_DIR)) / "ArrCompanion" / "disk_locks"
        fallback.mkdir(parents=True, exist_ok=True)
        return fallback


def _normalise_drive_list(drives: Any) -> List[str]:
    out: List[str] = []
    seen: Set[str] = set()
    for d in (drives or []):
        s = str(d or "").strip()
        if not s:
            continue
        drv = os.path.splitdrive(s)[0] if (len(s) > 2 or "\\" in s or "/" in s) else s
        drv = drv.rstrip("\\/").upper()
        if len(drv) == 1 and drv.isalpha():
            drv = drv + ":"
        if drv and drv not in seen:
            seen.add(drv)
            out.append(drv)
    return sorted(out)


def _is_pid_alive(pid: int) -> bool:
    try:
        pid_int = int(pid)
    except (TypeError, ValueError):
        return False
    if pid_int <= 0:
        return False
    if pid_int == os.getpid():
        return True
    if os.name == "nt":
        try:
            k32 = ctypes.windll.kernel32
            k32.OpenProcess.argtypes = [ctypes.wintypes.DWORD, ctypes.wintypes.BOOL, ctypes.wintypes.DWORD]
            k32.OpenProcess.restype = ctypes.wintypes.HANDLE
            k32.GetExitCodeProcess.argtypes = [ctypes.wintypes.HANDLE, ctypes.POINTER(ctypes.wintypes.DWORD)]
            k32.GetExitCodeProcess.restype = ctypes.wintypes.BOOL
            k32.CloseHandle.argtypes = [ctypes.wintypes.HANDLE]
            k32.CloseHandle.restype = ctypes.wintypes.BOOL
            PROCESS_QUERY_LIMITED_INFORMATION = 0x1000
            STILL_ACTIVE = 259
            h = k32.OpenProcess(PROCESS_QUERY_LIMITED_INFORMATION, False, pid_int)
            if not h:
                return False
            try:
                code = ctypes.wintypes.DWORD(0)
                if k32.GetExitCodeProcess(h, ctypes.byref(code)):
                    return int(code.value) == STILL_ACTIVE
                return False
            finally:
                k32.CloseHandle(h)
        except Exception:
            return True
    try:
        os.kill(pid_int, 0)
        return True
    except OSError:
        return False


def _write_self_peer_lockfile() -> None:
    """Atomically writes or clears sonarr_companion.json in the shared ArrCompanion disk_locks directory."""
    try:
        lock_path = _get_peer_lock_dir() / PEER_SELF_LOCK_NAME
        with LOCAL_SCAN_LOCK:
            scan_active = bool(LOCAL_SCAN_STATE.get("active"))
            scan_status = str(LOCAL_SCAN_STATE.get("status") or "")
            scan_progress = int(LOCAL_SCAN_STATE.get("progress") or 0)
            scan_started = float(LOCAL_SCAN_STATE.get("started_at") or 0.0)
        with PEER_DISK_OP_LOCK:
            op_active = bool(PEER_DISK_OP_STATE.get("active"))
            op_type = str(PEER_DISK_OP_STATE.get("operation") or "")
            op_drives = list(PEER_DISK_OP_STATE.get("drives") or [])
            op_detail = str(PEER_DISK_OP_STATE.get("detail") or "")
            op_progress = int(PEER_DISK_OP_STATE.get("progress") or 0)
            op_started = float(PEER_DISK_OP_STATE.get("started_at") or 0.0)

        busy = scan_active or op_active
        if not busy:
            try:
                lock_path.unlink(missing_ok=True)
            except OSError:
                pass
            return

        payload = {
            "app": "sonarr_companion",
            "display_name": APP_NAME,
            "version": APP_VERSION,
            "pid": os.getpid(),
            "port": BIND_PORT,
            "busy": True,
            "scan_active": scan_active,
            "operation": op_type if op_active else "scan",
            "drives": op_drives if op_active else [],
            "detail": op_detail if op_active else scan_status,
            "progress": op_progress if op_active else scan_progress,
            "started_at": op_started if op_active else scan_started,
            "updated_at": time.time(),
        }
        tmp_path = lock_path.with_suffix(f".{os.getpid()}.{threading.get_ident()}.tmp")
        tmp_path.write_text(json.dumps(payload), encoding="utf-8")
        os.replace(str(tmp_path), str(lock_path))
    except Exception:
        pass


def _read_peer_lockfile(lock_dir: Optional[pathlib.Path] = None) -> Optional[Dict[str, Any]]:
    """Reads radarr_companion.json and returns it only if fresh (<= 35s) and PID is alive."""
    try:
        ldir = lock_dir or _get_peer_lock_dir()
        peer_file = ldir / PEER_OTHER_LOCK_NAME
        if not peer_file.is_file():
            return None
        data = json.loads(peer_file.read_text(encoding="utf-8", errors="replace") or "{}")
        if not isinstance(data, dict):
            return None
        updated_at = float(data.get("updated_at") or 0.0)
        if (time.time() - updated_at) > PEER_LOCK_STALE_SECONDS:
            return None
        pid = int(data.get("pid") or 0)
        if pid > 0 and not _is_pid_alive(pid):
            return None
        return data
    except Exception:
        return None


def update_peer_disk_op(detail: Optional[str] = None, progress: Optional[int] = None) -> None:
    changed = False
    with PEER_DISK_OP_LOCK:
        if PEER_DISK_OP_STATE.get("active"):
            if detail is not None:
                PEER_DISK_OP_STATE["detail"] = str(detail)
                changed = True
            if progress is not None:
                PEER_DISK_OP_STATE["progress"] = max(0, min(100, int(progress)))
                changed = True
    if changed:
        _write_self_peer_lockfile()


@contextlib.contextmanager
def track_peer_disk_op(operation: str, drives: List[str], detail: str = ""):
    """Marks a heavy local disk operation active in memory + sonarr_companion.json with 10s heartbeat."""
    norm_drives = _normalise_drive_list(drives)
    with PEER_DISK_OP_LOCK:
        prev_state = dict(PEER_DISK_OP_STATE)
        PEER_DISK_OP_STATE.update({
            "active": True,
            "operation": str(operation or "disk_op"),
            "drives": norm_drives,
            "detail": str(detail or ""),
            "progress": 0,
            "started_at": time.time(),
        })
    _write_self_peer_lockfile()
    stop_hb = threading.Event()

    def _hb_loop() -> None:
        while not stop_hb.wait(10.0):
            _write_self_peer_lockfile()

    hb_thr = threading.Thread(target=_hb_loop, name="sc_peer_lock_hb", daemon=True)
    hb_thr.start()
    try:
        yield
    finally:
        stop_hb.set()
        hb_thr.join(timeout=1.0)
        with PEER_DISK_OP_LOCK:
            PEER_DISK_OP_STATE.update(prev_state)
        _write_self_peer_lockfile()
        notify_peer_scan_event("disk_op_done")


def query_peer_disk_status(
    peer_url: Optional[str] = None,
    use_cache: bool = False,
    lock_dir: Optional[pathlib.Path] = None,
) -> Dict[str, Any]:
    """
    Returns unified Radarr Companion peer disk activity status combining live loopback HTTP
    and the shared radarr_companion.json lockfile (with stale/dead-PID filtering).
    """
    now_ts = time.time()
    if use_cache and lock_dir is None and peer_url is None:
        with _PEER_STATUS_CACHE_LOCK:
            if _PEER_STATUS_CACHE["data"] is not None and (now_ts - _PEER_STATUS_CACHE["ts"]) < 1.5:
                return dict(_PEER_STATUS_CACHE["data"])

    result: Dict[str, Any] = {
        "peer_name": PEER_APP_NAME,
        "peer_port": PEER_PORT,
        "peer_online": False,
        "peer_busy": False,
        "scan_active": False,
        "operation": "",
        "drives": [],
        "detail": "",
        "progress": 0,
        "pid": 0,
    }

    http_data = query_peer_scan_status(peer_url=peer_url, timeout=0.6)
    if http_data:
        result["peer_online"] = True
        result["pid"] = int(http_data.get("pid") or 0)
        scan_act = bool(http_data.get("scan_active"))
        op_act = bool(http_data.get("disk_op_active"))
        busy = bool(http_data.get("busy")) or scan_act or op_act
        result["scan_active"] = scan_act
        result["peer_busy"] = busy
        if op_act:
            result["operation"] = str(http_data.get("disk_op_type") or "disk_op")
            result["drives"] = _normalise_drive_list(http_data.get("disk_op_drives") or [])
            result["detail"] = str(http_data.get("disk_op_detail") or "")
            result["progress"] = int(http_data.get("disk_op_progress") or 0)
        elif scan_act:
            result["operation"] = "scan"
            result["drives"] = []
            result["detail"] = str(http_data.get("scan_status") or "Scanning drives...")
            result["progress"] = int(http_data.get("scan_progress") or 0)

    lf = _read_peer_lockfile(lock_dir=lock_dir)
    if lf and lf.get("busy"):
        result["peer_online"] = True
        result["peer_busy"] = True
        result["pid"] = int(lf.get("pid") or result["pid"] or 0)
        if lf.get("scan_active"):
            result["scan_active"] = True
        if not result["operation"]:
            result["operation"] = str(lf.get("operation") or "disk_op")
        if not result["drives"]:
            result["drives"] = _normalise_drive_list(lf.get("drives") or [])
        if not result["detail"]:
            result["detail"] = str(lf.get("detail") or "")
        if not result["progress"]:
            result["progress"] = int(lf.get("progress") or 0)

    if use_cache and lock_dir is None and peer_url is None:
        with _PEER_STATUS_CACHE_LOCK:
            _PEER_STATUS_CACHE["ts"] = time.time()
            _PEER_STATUS_CACHE["data"] = dict(result)
    return result


def wait_for_peer_drive_idle(
    target_drives: List[str],
    on_wait=None,
    check_cancel=None,
    peer_url: Optional[str] = None,
    poll_interval: float = 2.0,
) -> None:
    """Yields cleanly before heavy disk I/O if Radarr Companion is busy on any overlapping drive."""
    cfg = load_config(include_secrets=False)
    if not bool(cfg.get("wait_for_peer_disk_ops", True)):
        return
    wanted = set(_normalise_drive_list(target_drives))
    logged = False
    while True:
        if check_cancel:
            check_cancel()
        st = query_peer_disk_status(peer_url=peer_url, use_cache=False)
        if not st.get("peer_busy"):
            return
        peer_drives = set(st.get("drives") or [])
        overlap = bool(st.get("scan_active")) or (not peer_drives) or (not wanted) or bool(wanted & peer_drives)
        if not overlap:
            return
        op_name = st.get("operation") or "disk operation"
        drv_txt = f" [{', '.join(sorted(peer_drives))}]" if peer_drives else ""
        pct = int(st.get("progress") or 0)
        wait_msg = f"Waiting for {PEER_APP_NAME} ({op_name}{drv_txt} {pct}%) to release drive..."
        if not logged:
            LOGGER.info("Disk I/O yielding: %s", wait_msg)
            logged = True
        if on_wait:
            on_wait(wait_msg, st)
        PEER_WAKE_EVENT.wait(timeout=poll_interval)
        PEER_WAKE_EVENT.clear()

_WIN_MUTEX_API_READY = False
if os.name == "nt":
    try:
        _k32 = ctypes.windll.kernel32
        _k32.CreateMutexW.argtypes = [ctypes.c_void_p, ctypes.wintypes.BOOL, ctypes.wintypes.LPCWSTR]
        _k32.CreateMutexW.restype = ctypes.wintypes.HANDLE
        _k32.WaitForSingleObject.argtypes = [ctypes.wintypes.HANDLE, ctypes.wintypes.DWORD]
        _k32.WaitForSingleObject.restype = ctypes.wintypes.DWORD
        _k32.ReleaseMutex.argtypes = [ctypes.wintypes.HANDLE]
        _k32.ReleaseMutex.restype = ctypes.wintypes.BOOL
        _k32.CloseHandle.argtypes = [ctypes.wintypes.HANDLE]
        _k32.CloseHandle.restype = ctypes.wintypes.BOOL
        _WIN_MUTEX_API_READY = True
    except Exception:
        _WIN_MUTEX_API_READY = False


def get_local_scan_status_payload() -> Dict[str, Any]:
    """Returns a thread-safe snapshot of this app's local disk scan and disk-op state for peer IPC."""
    with LOCAL_SCAN_LOCK:
        scan_active = bool(LOCAL_SCAN_STATE.get("active"))
        waiting_for_peer = bool(LOCAL_SCAN_STATE.get("waiting_for_peer"))
        scan_job_id = LOCAL_SCAN_STATE.get("job_id")
        scan_status = str(LOCAL_SCAN_STATE.get("status") or "Idle")
        scan_progress = int(LOCAL_SCAN_STATE.get("progress") or 0)
        scan_started_at = float(LOCAL_SCAN_STATE.get("started_at") or 0.0)
    with PEER_DISK_OP_LOCK:
        op_active = bool(PEER_DISK_OP_STATE.get("active"))
        op_type = str(PEER_DISK_OP_STATE.get("operation") or "")
        op_drives = list(PEER_DISK_OP_STATE.get("drives") or [])
        op_detail = str(PEER_DISK_OP_STATE.get("detail") or "")
        op_progress = int(PEER_DISK_OP_STATE.get("progress") or 0)
        op_started_at = float(PEER_DISK_OP_STATE.get("started_at") or 0.0)
    return {
        "app": APP_NAME,
        "version": APP_VERSION,
        "pid": os.getpid(),
        "port": BIND_PORT,
        "busy": scan_active or op_active,
        "scan_active": scan_active,
        "waiting_for_peer": waiting_for_peer,
        "scan_job_id": scan_job_id,
        "scan_status": scan_status,
        "scan_progress": scan_progress,
        "scan_started_at": scan_started_at,
        "disk_op_active": op_active,
        "disk_op_type": op_type,
        "disk_op_drives": op_drives,
        "disk_op_detail": op_detail,
        "disk_op_progress": op_progress,
        "disk_op_started_at": op_started_at,
    }


def query_peer_scan_status(peer_url: Optional[str] = None, timeout: float = 0.8) -> Optional[Dict[str, Any]]:
    """Queries the sibling companion app over loopback HTTP to check if a disk scan is active."""
    base = (peer_url or PEER_BASE_URL).rstrip("/")
    req = urllib.request.Request(f"{base}/api/peer/scan_status", method="GET")
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            if resp.status == 200:
                data = json.loads(resp.read().decode("utf-8", errors="replace") or "{}")
                if isinstance(data, dict) and "scan_active" in data:
                    return data
    except Exception:
        return None
    return None


def notify_peer_scan_event(event_name: str, peer_url: Optional[str] = None, timeout: float = 0.6) -> None:
    """Sends a non-blocking loopback notification to the sibling app so waiting scans wake immediately."""
    base = (peer_url or PEER_BASE_URL).rstrip("/")
    payload = json.dumps({
        "app": APP_NAME,
        "pid": os.getpid(),
        "event": event_name,
        "timestamp": time.time(),
    }).encode("utf-8")

    def _send() -> None:
        try:
            req = urllib.request.Request(
                f"{base}/api/peer/scan_notify",
                data=payload,
                headers={"Content-Type": "application/json"},
                method="POST",
            )
            with urllib.request.urlopen(req, timeout=timeout):
                pass
        except Exception:
            pass

    threading.Thread(target=_send, name="sc_peer_notify", daemon=True).start()


def _try_acquire_os_scan_mutex() -> Any:
    """
    Atomically acquires the shared cross-process disk scan mutex without blocking.
    Uses a Windows Named Mutex (auto-released by the OS on crash) with a local Lock fallback.
    Returns a handle/token if acquired, or None if another scan currently holds it.
    """
    if os.name == "nt" and _WIN_MUTEX_API_READY:
        handle = ctypes.windll.kernel32.CreateMutexW(None, False, PEER_SCAN_MUTEX_NAME)
        if not handle:
            return None
        rc = ctypes.windll.kernel32.WaitForSingleObject(handle, 0)
        # WAIT_OBJECT_0 (0x0) or WAIT_ABANDONED (0x80) both grant ownership
        if rc in (0x00000000, 0x00000080):
            return handle
        ctypes.windll.kernel32.CloseHandle(handle)
        return None
    return "fallback" if _LOCAL_SCAN_FALLBACK_LOCK.acquire(blocking=False) else None


def _release_os_scan_mutex(handle: Any) -> None:
    """Releases the shared cross-process disk scan mutex acquired by _try_acquire_os_scan_mutex."""
    if not handle:
        return
    if os.name == "nt" and _WIN_MUTEX_API_READY and handle != "fallback":
        try:
            ctypes.windll.kernel32.ReleaseMutex(handle)
        except Exception:
            pass
        try:
            ctypes.windll.kernel32.CloseHandle(handle)
        except Exception:
            pass
    elif handle == "fallback":
        try:
            _LOCAL_SCAN_FALLBACK_LOCK.release()
        except RuntimeError:
            pass


def acquire_shared_disk_scan_lock(
    job_id: Optional[str] = None,
    on_wait=None,
    check_cancel=None,
    peer_url: Optional[str] = None,
    poll_interval: float = 2.0,
) -> Any:
    """
    Coordinates with Radarr Companion over loopback HTTP + Windows Named Mutex so the two
    apps never execute heavy disk scans simultaneously. Waits cleanly if the peer is scanning.
    """
    waited = False
    logged_wait = False
    while True:
        if check_cancel:
            check_cancel()

        peer = query_peer_scan_status(peer_url=peer_url)
        if peer and peer.get("scan_active"):
            waited = True
            peer_name = str(peer.get("app") or PEER_APP_NAME)
            peer_pct = int(peer.get("scan_progress") or 0)
            peer_msg = str(peer.get("scan_status") or "Scanning drives...")
            wait_text = f"Waiting for {peer_name} disk scan to finish ({peer_pct}% — {peer_msg})..."
            with LOCAL_SCAN_LOCK:
                LOCAL_SCAN_STATE["waiting_for_peer"] = True
                LOCAL_SCAN_STATE["job_id"] = job_id
                LOCAL_SCAN_STATE["status"] = wait_text
            if not logged_wait:
                LOGGER.info("Disk scan deferred: %s (PID %s) is actively scanning drives. Waiting for completion...", peer_name, peer.get("pid", "?"))
                logged_wait = True
            if on_wait:
                on_wait(wait_text, peer)
            PEER_WAKE_EVENT.wait(timeout=poll_interval)
            PEER_WAKE_EVENT.clear()
            continue

        handle = _try_acquire_os_scan_mutex()
        if handle is not None:
            with LOCAL_SCAN_LOCK:
                LOCAL_SCAN_STATE.update({
                    "active": True,
                    "waiting_for_peer": False,
                    "job_id": job_id,
                    "status": "Starting multi-drive scan...",
                    "progress": 5,
                    "started_at": time.time(),
                })
            if waited:
                LOGGER.info("%s disk scan finished; acquired shared disk scan lock and starting Sonarr Companion scan.", PEER_APP_NAME)
            _write_self_peer_lockfile()
            notify_peer_scan_event("scan_started", peer_url=peer_url)
            return handle

        # Mutex momentarily held by sibling app or another local scan thread
        waited = True
        wait_text = f"Waiting for {PEER_APP_NAME} disk scan lock to release..."
        with LOCAL_SCAN_LOCK:
            LOCAL_SCAN_STATE["waiting_for_peer"] = True
            LOCAL_SCAN_STATE["job_id"] = job_id
            LOCAL_SCAN_STATE["status"] = wait_text
        if not logged_wait:
            LOGGER.info("Disk scan deferred: shared disk scan mutex is currently held. Waiting for completion...")
            logged_wait = True
        if on_wait:
            on_wait(wait_text, peer)
        PEER_WAKE_EVENT.wait(timeout=poll_interval)
        PEER_WAKE_EVENT.clear()


def release_shared_disk_scan_lock(handle: Any, peer_url: Optional[str] = None) -> None:
    """Releases the shared disk scan lock and notifies the sibling companion app."""
    with LOCAL_SCAN_LOCK:
        LOCAL_SCAN_STATE.update({
            "active": False,
            "waiting_for_peer": False,
            "job_id": None,
            "status": "Idle",
            "progress": 0,
            "started_at": 0.0,
        })
    _release_os_scan_mutex(handle)
    _write_self_peer_lockfile()
    notify_peer_scan_event("scan_finished", peer_url=peer_url)


def _job_can_retry(job_type: str, details: Dict[str, Any]) -> bool:
    jt = str(job_type or "")
    d = details if isinstance(details, dict) else {}
    if jt == "scan":
        return True
    if jt == "duplicate_swap":
        return bool(d.get("winner_path") and d.get("target_path"))
    if jt == "intake_route":
        return bool(d.get("files") and d.get("dest_series_dir"))
    if jt == "prune_empty":
        return bool(d.get("paths"))
    if jt == "rescue_stale_season":
        return bool(isinstance(d.get("item"), dict) and d["item"].get("path"))
    if jt == "reconcile_unimported_series":
        return bool(isinstance(d.get("item"), dict) and d["item"].get("path"))
    if jt == "repair_episodes":
        return bool(d.get("items"))
    if jt == "full_library_maintenance":
        return True
    if jt in {"series_move", "routing_move"}:
        return bool(d.get("series_id") is not None and d.get("target_root"))
    if jt == "bulk_delete_series":
        return bool(d.get("series_ids"))
    if jt == "remove_seasons":
        return bool(d.get("series_id") is not None and d.get("season_numbers"))
    if jt == "remove_unimported_series":
        return bool(isinstance(d.get("item"), dict) and d["item"].get("path"))
    if jt == "intake_remove":
        return bool(d.get("file_paths"))
    if jt == "hdd_defrag":
        return True
    return False


def list_jobs() -> List[Dict[str, Any]]:
    cfg = load_config(include_secrets=False)
    order = "ASC" if cfg.get("job_sort_order") == "oldest" else "DESC"
    with DB_LOCK:
        conn = _get_conn()
        try:
            if cfg.get("job_auto_clear"):
                conn.execute("DELETE FROM job_history WHERE status='completed'")
                conn.commit()
            rows = conn.execute(
                f"SELECT * FROM job_history ORDER BY created_at {order} LIMIT 200"
            ).fetchall()
            out = []
            for r in rows:
                d = dict(r)
                try:
                    d["details"] = json.loads(d.pop("details_json") or "{}")
                except Exception:
                    d["details"] = {}
                d["can_retry"] = (
                    d.get("status") in {"failed", "cancelled"}
                    and _job_can_retry(d.get("job_type", ""), d["details"])
                )
                out.append(d)
            return out
        finally:
            conn.close()


def clear_completed_jobs() -> int:
    with DB_LOCK:
        conn = _get_conn()
        try:
            cur = conn.execute("DELETE FROM job_history WHERE status IN ('completed', 'failed', 'cancelled', 'deferred')")
            conn.commit()
            return cur.rowcount
        finally:
            conn.close()


def delete_job(job_id: str) -> Dict[str, Any]:
    jid = str(job_id or "").strip()
    if not jid:
        raise ValueError("Job ID is required.")
    with DB_LOCK:
        conn = _get_conn()
        try:
            row = conn.execute("SELECT id, status FROM job_history WHERE id=?", (jid,)).fetchone()
            if not row:
                return {"id": jid, "deleted": False, "message": "Job not found."}
            if row["status"] in {"queued", "running"}:
                raise ValueError("Cannot remove an active or queued job. Cancel it first.")
            cur = conn.execute("DELETE FROM job_history WHERE id=?", (jid,))
            conn.commit()
            return {"id": jid, "deleted": cur.rowcount > 0}
        finally:
            conn.close()


def _normalise_hung_purge_threshold(value: Any, unit: Any) -> Tuple[int, str, float]:
    try:
        val = int(value)
    except (TypeError, ValueError):
        val = 24
    val = max(1, min(val, 8760))
    u = str(unit or "hours").strip().lower()
    if u not in {"hours", "days"}:
        u = "hours"
    seconds = float(val * (86400 if u == "days" else 3600))
    return val, u, seconds


def purge_hung_jobs(
    max_age_value: Any = None,
    max_age_unit: Any = None,
    recover_orphaned_on_startup: bool = False,
) -> Dict[str, Any]:
    """
    Purges hung queued/running jobs older than the configured threshold (hours or days),
    signalling cancellation and terminating any hung subprocesses first.
    When recover_orphaned_on_startup=True, any younger queued/running rows left over
    from a prior crashed session are marked failed so they can be retried or removed.
    """
    cfg = load_config(include_secrets=False)
    val_raw = cfg.get("job_hung_purge_value", 24) if max_age_value is None else max_age_value
    unit_raw = cfg.get("job_hung_purge_unit", "hours") if max_age_unit is None else max_age_unit
    val, unit, threshold_s = _normalise_hung_purge_threshold(val_raw, unit_raw)
    now_ts = time.time()
    cutoff_ts = now_ts - threshold_s

    with DB_LOCK:
        conn = _get_conn()
        try:
            hung_rows = conn.execute(
                "SELECT id, label, status, created_at FROM job_history "
                "WHERE status IN ('queued', 'running') AND created_at <= ?",
                (cutoff_ts,),
            ).fetchall()
            hung_ids = [r["id"] for r in hung_rows]
        finally:
            conn.close()

    for jid in hung_ids:
        with JOB_LOCK:
            ev = _JOB_CANCEL_EVENTS.pop(jid, None)
            fut = _JOB_FUTURES.pop(jid, None)
            proc = _JOB_SUBPROCESSES.pop(jid, None)
        if ev is not None:
            ev.set()
        if fut is not None:
            try:
                fut.cancel()
            except Exception:
                pass
        if proc is not None and proc.poll() is None:
            try:
                proc.terminate()
            except OSError:
                pass

    purged = 0
    recovered = 0
    with DB_LOCK:
        conn = _get_conn()
        try:
            if hung_ids:
                placeholders = ",".join("?" for _ in hung_ids)
                cur = conn.execute(f"DELETE FROM job_history WHERE id IN ({placeholders})", hung_ids)
                purged = cur.rowcount
            if recover_orphaned_on_startup:
                cur_rec = conn.execute(
                    "UPDATE job_history SET status='failed', progress=100, "
                    "message='Interrupted by previous shutdown/restart.', finished_at=? "
                    "WHERE status IN ('queued', 'running')",
                    (now_ts,),
                )
                recovered = cur_rec.rowcount
            conn.commit()
        finally:
            conn.close()

    if purged > 0:
        LOGGER.warning("Purged %d hung job(s) older than %d %s.", purged, val, unit)
    if recovered > 0:
        LOGGER.warning("Recovered %d orphaned active/queued job(s) from previous session as failed.", recovered)
    return {"purged": purged, "recovered": recovered, "value": val, "unit": unit}


def retry_job(job_id: str) -> Dict[str, Any]:
    jid = str(job_id or "").strip()
    if not jid:
        raise ValueError("Job ID is required.")
    with DB_LOCK:
        conn = _get_conn()
        try:
            row = conn.execute("SELECT * FROM job_history WHERE id=?", (jid,)).fetchone()
            if not row:
                raise ValueError("Job not found.")
            job = dict(row)
        finally:
            conn.close()

    if job["status"] not in {"failed", "cancelled"}:
        raise ValueError(f"Only failed or cancelled jobs can be retried (current status: {job['status']}).")

    try:
        details = json.loads(job.get("details_json") or "{}")
    except Exception:
        details = {}
    if not isinstance(details, dict):
        details = {}

    jt = str(job.get("job_type") or "")
    raw_label = str(job.get("label") or jt)
    label = raw_label if raw_label.startswith("[Retry] ") else f"[Retry] {raw_label}"

    if not _job_can_retry(jt, details):
        raise ValueError("This older failed job does not have saved retry parameters. Remove it and re-run the action from its tab.")

    if jt == "scan":
        new_jid = submit_job("scan", label, lambda j: _run_scan_job(j))
    elif jt == "duplicate_swap":
        payload = dict(details)
        new_jid = submit_job("duplicate_swap", label, lambda j, p=payload: _run_duplicate_swap(j, p), payload)
    elif jt == "intake_route":
        payload = dict(details)
        new_jid = submit_job("intake_route", label, lambda j, p=payload: _run_intake_route(j, p), payload)
    elif jt == "prune_empty":
        paths = list(details.get("paths") or [])
        new_jid = submit_job("prune_empty", label, lambda j, ps=paths: _run_prune_empty(j, ps), {"paths": paths})
    elif jt == "rescue_stale_season":
        item = dict(details.get("item") or {})
        prune_after = bool(details.get("prune_after", True))
        resolve_duplicates = bool(details.get("resolve_duplicates", True))
        new_jid = submit_job(
            "rescue_stale_season",
            label,
            lambda j, it=item, pa=prune_after, rd=resolve_duplicates: _run_rescue_stale_season(j, it, pa, rd),
            {"stale_id": details.get("stale_id", ""), "prune_after": prune_after, "resolve_duplicates": resolve_duplicates, "item": item},
        )
    elif jt == "reconcile_unimported_series":
        item = dict(details.get("item") or {})
        new_jid = submit_job(
            "reconcile_unimported_series",
            label,
            lambda j, it=item: _run_reconcile_unimported_series(j, it),
            {"unimported_id": details.get("unimported_id", ""), "item": item},
        )
    elif jt == "repair_episodes":
        items = list(details.get("items") or [])
        new_jid = submit_job(
            "repair_episodes",
            label,
            lambda j, its=items: _run_repair_episodes(j, its),
            {"items": items},
        )
    elif jt == "full_library_maintenance":
        new_jid = submit_job(
            "full_library_maintenance",
            label,
            lambda j: _run_full_library_maintenance(j),
            {},
        )
    elif jt in {"series_move", "routing_move"}:
        sid = int(details["series_id"])
        tr = norm_path(str(details["target_root"]))
        new_jid = submit_job(jt, label, lambda j, s=sid, t=tr: _run_series_move(j, s, t), {"series_id": sid, "target_root": tr})
    elif jt == "bulk_delete_series":
        sids = [int(x) for x in (details.get("series_ids") or [])]
        add_ex = bool(details.get("add_exclusion", False))
        new_jid = submit_job(
            "bulk_delete_series",
            label,
            lambda j, s=sids, ae=add_ex: _run_bulk_delete_series(j, s, ae),
            {"series_ids": sids, "add_exclusion": add_ex},
        )
    elif jt == "remove_seasons":
        sid = int(details["series_id"])
        snums = [int(x) for x in (details.get("season_numbers") or [])]
        unmon = bool(details.get("unmonitor_seasons", True))
        new_jid = submit_job(
            "remove_seasons",
            label,
            lambda j, s=sid, sn=snums, um=unmon: _run_remove_seasons(j, s, sn, um),
            {"series_id": sid, "season_numbers": snums, "unmonitor_seasons": unmon},
        )
    elif jt == "remove_unimported_series":
        item = dict(details.get("item") or {})
        sfolders = details.get("season_folders")
        new_jid = submit_job(
            "remove_unimported_series",
            label,
            lambda j, it=item, sf=sfolders: _run_remove_unimported_series(j, it, sf),
            {"item": item, "season_folders": sfolders},
        )
    elif jt == "intake_remove":
        payload = dict(details)
        new_jid = submit_job(
            "intake_remove",
            label,
            lambda j, p=payload: _run_intake_remove(j, p),
            payload,
        )
    elif jt == "hdd_defrag":
        if not is_admin():
            raise ValueError("Administrator privileges are required to retry HDD defragmentation.")
        drives = details.get("drives")
        new_jid = submit_job("hdd_defrag", label, lambda j, dr=drives: _run_hdd_defrag(j, dr), {"drives": drives})
    else:
        raise ValueError(f"Unsupported job type for retry: {jt}")

    # Remove the superseded failed/cancelled entry so the queue stays clean
    with DB_LOCK:
        conn = _get_conn()
        try:
            conn.execute("DELETE FROM job_history WHERE id=?", (jid,))
            conn.commit()
        finally:
            conn.close()

    LOGGER.info("Retried job %s (%s) as new job %s.", jid, raw_label, new_jid)
    return {"retried": True, "old_job_id": jid, "new_job_id": new_jid}


def active_jobs_count() -> int:
    with DB_LOCK:
        conn = _get_conn()
        try:
            row = conn.execute(
                "SELECT COUNT(*) AS c FROM job_history WHERE status IN ('queued', 'running')"
            ).fetchone()
            return int(row["c"]) if row else 0
        finally:
            conn.close()


# FIFO background executor & job cancellation tracking
_JOB_EXECUTOR = concurrent.futures.ThreadPoolExecutor(max_workers=1, thread_name_prefix="sc_job")
_JOB_CANCEL_EVENTS: Dict[str, threading.Event] = {}
_JOB_FUTURES: Dict[str, concurrent.futures.Future] = {}
_JOB_SUBPROCESSES: Dict[str, subprocess.Popen] = {}


class JobCancelledError(RuntimeError):
    pass


def is_job_cancelled(job_id: Optional[str]) -> bool:
    if not job_id:
        return False
    with JOB_LOCK:
        ev = _JOB_CANCEL_EVENTS.get(job_id)
    return bool(ev and ev.is_set())


def check_job_cancelled(job_id: Optional[str]) -> None:
    if is_job_cancelled(job_id):
        raise JobCancelledError("Cancelled by user.")


def _register_job_subprocess(job_id: str, proc: Optional[subprocess.Popen]) -> None:
    with JOB_LOCK:
        if proc is None:
            _JOB_SUBPROCESSES.pop(job_id, None)
        else:
            _JOB_SUBPROCESSES[job_id] = proc


def cancel_job(job_id: str) -> Dict[str, Any]:
    with JOB_LOCK:
        ev = _JOB_CANCEL_EVENTS.get(job_id)
        if ev is not None:
            ev.set()
        fut = _JOB_FUTURES.get(job_id)
        proc = _JOB_SUBPROCESSES.get(job_id)

    cancelled_queued = False
    if fut is not None and fut.cancel():
        cancelled_queued = True
        update_job(job_id, status="cancelled", progress=100, message="Cancelled while queued.")
        with JOB_LOCK:
            _JOB_CANCEL_EVENTS.pop(job_id, None)
            _JOB_FUTURES.pop(job_id, None)
        return {"id": job_id, "cancelled": True, "state": "cancelled_queued"}

    if proc is not None and proc.poll() is None:
        try:
            proc.terminate()
        except OSError:
            pass

    if ev is not None:
        update_job(job_id, message="Cancelling...")
        return {"id": job_id, "cancelled": True, "state": "cancelling"}

    # Fallback: if job is stuck in queued state in DB without a live future
    with DB_LOCK:
        conn = _get_conn()
        try:
            cur = conn.execute(
                "UPDATE job_history SET status='cancelled', progress=100, message='Cancelled by user.', finished_at=? "
                "WHERE id=? AND status IN ('queued', 'running')",
                (time.time(), job_id),
            )
            conn.commit()
            return {"id": job_id, "cancelled": cur.rowcount > 0, "state": "cancelled"}
        finally:
            conn.close()


def cancel_all_active_jobs() -> Dict[str, Any]:
    with DB_LOCK:
        conn = _get_conn()
        try:
            rows = conn.execute("SELECT id FROM job_history WHERE status IN ('queued', 'running')").fetchall()
            ids = [r["id"] for r in rows]
        finally:
            conn.close()
    cancelled = 0
    for jid in ids:
        if cancel_job(jid).get("cancelled"):
            cancelled += 1
    return {"cancelled_count": cancelled}


def submit_job(job_type: str, label: str, fn, details: Optional[Dict[str, Any]] = None) -> str:
    job_id = create_job(job_type, label, details)
    ev = threading.Event()
    with JOB_LOCK:
        _JOB_CANCEL_EVENTS[job_id] = ev

    def _runner():
        if ev.is_set():
            update_job(job_id, status="cancelled", progress=100, message="Cancelled while queued.")
            with JOB_LOCK:
                _JOB_CANCEL_EVENTS.pop(job_id, None)
                _JOB_FUTURES.pop(job_id, None)
            return
        update_job(job_id, status="running", progress=1, message="Starting...")
        try:
            result = fn(job_id)
            if ev.is_set():
                raise JobCancelledError("Cancelled by user.")
            if isinstance(result, dict) and result.get("deferred"):
                update_job(
                    job_id,
                    status="deferred",
                    progress=100,
                    message=result.get("message", "Deferred to retry schedule"),
                    details=result,
                )
            else:
                msg = result.get("message", "Completed") if isinstance(result, dict) else "Completed"
                update_job(
                    job_id,
                    status="completed",
                    progress=100,
                    message=msg,
                    details=result if isinstance(result, dict) else {},
                )
        except JobCancelledError:
            LOGGER.info("Job %s (%s) cancelled by user.", job_id, label)
            update_job(job_id, status="cancelled", progress=100, message="Cancelled by user.")
        except Exception as exc:
            LOGGER.error("Job %s (%s) failed: %s\n%s", job_id, label, exc, traceback.format_exc())
            update_job(job_id, status="failed", progress=100, message=str(exc))
        finally:
            with JOB_LOCK:
                _JOB_CANCEL_EVENTS.pop(job_id, None)
                _JOB_FUTURES.pop(job_id, None)
                _JOB_SUBPROCESSES.pop(job_id, None)

    fut = _JOB_EXECUTOR.submit(_runner)
    with JOB_LOCK:
        _JOB_FUTURES[job_id] = fut
    return job_id


# ---------------------------------------------------------------------------
# Module 1: Sonarr v3/v4 API Client & Naming Sync
# ---------------------------------------------------------------------------

class SonarrAPIError(RuntimeError):
    pass


def sonarr_request(
    endpoint: str,
    method: str = "GET",
    payload: Optional[Any] = None,
    timeout: float = 25.0,
    cfg_override: Optional[Dict[str, Any]] = None,
) -> Any:
    global _LAST_SONARR_WRITE_TS
    cfg = cfg_override if cfg_override is not None else load_config(include_secrets=True)
    base_url = str(cfg.get("sonarr_url") or "").strip().rstrip("/")
    api_key = str(cfg.get("sonarr_api_key") or "").strip()
    if not base_url:
        raise SonarrAPIError("Sonarr URL is not configured.")
    if not api_key:
        raise SonarrAPIError("Sonarr API key is not configured.")

    url = f"{base_url}{endpoint if endpoint.startswith('/') else '/' + endpoint}"
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {
        "X-Api-Key": api_key,
        "Accept": "application/json",
        "User-Agent": f"{APP_NAME}/{APP_VERSION}",
    }
    if data is not None:
        headers["Content-Type"] = "application/json"

    is_write = method.upper() in {"POST", "PUT", "DELETE", "PATCH"}
    max_attempts = 4 if is_write else 2

    def _do_call() -> Any:
        nonlocal url
        last_err: Optional[Exception] = None
        for attempt in range(max_attempts):
            try:
                req = urllib.request.Request(url, data=data, headers=headers, method=method.upper())
                with urllib.request.urlopen(req, timeout=timeout) as resp:
                    raw = resp.read()
                    if not raw:
                        return {}
                    return json.loads(raw.decode("utf-8", errors="replace"))
            except urllib.error.HTTPError as exc:
                body = ""
                try:
                    body = exc.read().decode("utf-8", errors="replace")[:400]
                except Exception:
                    pass
                if exc.code in {429, 500, 502, 503, 504} and attempt < max_attempts - 1:
                    time.sleep(0.35 * (2 ** attempt))
                    last_err = SonarrAPIError(f"Sonarr HTTP {exc.code}: {body}")
                    continue
                raise SonarrAPIError(f"Sonarr HTTP {exc.code} on {endpoint}: {body}") from exc
            except urllib.error.URLError as exc:
                if attempt < max_attempts - 1:
                    time.sleep(0.3 * (2 ** attempt))
                    last_err = SonarrAPIError(f"Cannot reach Sonarr at {base_url}: {exc.reason}")
                    continue
                raise SonarrAPIError(f"Cannot reach Sonarr at {base_url}: {exc.reason}") from exc
        if last_err:
            raise last_err
        return {}

    if is_write:
        with SONARR_WRITE_LOCK:
            elapsed = time.monotonic() - _LAST_SONARR_WRITE_TS
            if elapsed < SONARR_WRITE_MIN_INTERVAL:
                time.sleep(SONARR_WRITE_MIN_INTERVAL - elapsed)
            try:
                return _do_call()
            finally:
                _LAST_SONARR_WRITE_TS = time.monotonic()
    return _do_call()


def sync_sonarr_state(auto_merge_roots: bool = True) -> Dict[str, Any]:
    status = sonarr_request("/api/v3/system/status")
    roots = sonarr_request("/api/v3/rootfolder") or []
    series_list = sonarr_request("/api/v3/series") or []
    naming = sonarr_request("/api/v3/config/naming") or {}
    tags = sonarr_request("/api/v3/tag") or []
    quality_profiles = sonarr_request("/api/v3/qualityprofile") or []
    try:
        custom_formats = sonarr_request("/api/v3/customformat") or []
    except Exception:
        custom_formats = []
    try:
        custom_filters = sonarr_request("/api/v3/customfilter") or []
    except Exception:
        custom_filters = []

    _SONARR_CACHE["synced_at"] = utc_now_iso()
    _SONARR_CACHE["status"] = status
    _SONARR_CACHE["root_folders"] = roots
    _SONARR_CACHE["series"] = series_list
    _SONARR_CACHE["naming"] = naming
    _SONARR_CACHE["tags"] = tags
    _SONARR_CACHE["quality_profiles"] = quality_profiles
    _SONARR_CACHE["custom_formats"] = custom_formats
    _SONARR_CACHE["custom_filters"] = custom_filters

    if auto_merge_roots:
        cfg = load_config(include_secrets=False)
        lib = list(cfg.get("library_folders") or [])
        import_marked = {norm_key(p) for p in (cfg.get("import_marked_folders") or [])}
        intake_keys = {norm_key(p) for p in (cfg.get("intake_folders") or [])}
        lib_keys = {norm_key(p) for p in lib}
        changed = False
        for rf in roots:
            p = norm_path(str(rf.get("path") or ""))
            pk = norm_key(p)
            if p and pk not in lib_keys and pk not in import_marked and pk not in intake_keys:
                lib.append(p)
                lib_keys.add(pk)
                changed = True
        if changed:
            save_config({"library_folders": lib})

    return {
        "synced_at": _SONARR_CACHE["synced_at"],
        "version": status.get("version", ""),
        "app_name": status.get("appName", "Sonarr"),
        "root_folder_count": len(roots),
        "series_count": len(series_list),
        "tag_count": len(tags),
        "quality_profile_count": len(quality_profiles),
        "custom_format_count": len(custom_formats),
        "custom_filter_count": len(custom_filters),
        "naming": {
            "renameEpisodes": naming.get("renameEpisodes", True),
            "standardEpisodeFormat": naming.get("standardEpisodeFormat", ""),
            "dailyEpisodeFormat": naming.get("dailyEpisodeFormat", ""),
            "animeEpisodeFormat": naming.get("animeEpisodeFormat", ""),
            "seasonFolderFormat": naming.get("seasonFolderFormat", "Season {season:00}"),
        },
    }


def get_series_episodes(series_id: int) -> List[Dict[str, Any]]:
    cached = _SONARR_CACHE["episodes_by_series"].get(series_id)
    if cached is not None:
        return cached
    try:
        eps = sonarr_request(f"/api/v3/episode?seriesId={series_id}") or []
        _SONARR_CACHE["episodes_by_series"][series_id] = eps
        return eps
    except Exception:
        return []


def trigger_sonarr_rescan(series_id: int) -> Optional[int]:
    try:
        res = sonarr_request("/api/v3/command", method="POST", payload={"name": "RescanSeries", "seriesId": int(series_id)})
        if isinstance(res, dict) and res.get("id") is not None:
            return int(res["id"])
    except Exception:
        pass
    return None


def _sonarr_wait_and_rename_worker(series_id: int, cmd_id: int, wait_timeout: float = 25.0) -> None:
    deadline = time.time() + max(5.0, float(wait_timeout))
    completed = False
    while time.time() < deadline and not _SHUTDOWN_EVENT.is_set():
        try:
            st = sonarr_request(f"/api/v3/command/{int(cmd_id)}")
            status_val = str((st or {}).get("status") or "").lower()
            if status_val == "completed":
                completed = True
                break
            if status_val in {"failed", "aborted", "cancelled"}:
                return
        except Exception:
            return
        _SHUTDOWN_EVENT.wait(1.0)
    if not completed or _SHUTDOWN_EVENT.is_set():
        return
    try:
        renames = sonarr_request(f"/api/v3/rename?seriesId={int(series_id)}") or []
        file_ids = [
            int(r["episodeFileId"])
            for r in renames
            if isinstance(r, dict) and r.get("episodeFileId") is not None
        ]
        if file_ids:
            sonarr_request(
                "/api/v3/command",
                method="POST",
                payload={"name": "RenameFiles", "seriesId": int(series_id), "files": file_ids},
            )
            LOGGER.info("Triggered Sonarr RenameFiles for series %d (%d file(s)).", int(series_id), len(file_ids))
    except Exception as exc:
        LOGGER.warning("Sonarr RenameFiles after rescan failed for series %d: %s", int(series_id), exc)


def trigger_sonarr_rescan_and_rename(series_id: int, wait_timeout: float = 25.0) -> None:
    """Triggers Sonarr RescanSeries, then invokes RenameFiles if Sonarr's renameEpisodes setting is enabled."""
    cmd_id = trigger_sonarr_rescan(int(series_id))
    naming = _SONARR_CACHE.get("naming") or {}
    if cmd_id and bool(naming.get("renameEpisodes", False)):
        threading.Thread(
            target=_sonarr_wait_and_rename_worker,
            args=(int(series_id), int(cmd_id), wait_timeout),
            name=f"sc_rename_{int(series_id)}",
            daemon=True,
        ).start()


def format_sonarr_episode_name(
    series_obj: Optional[Dict[str, Any]],
    ep_info: Dict[str, Any],
    quality_label: str,
    ext: str,
    episode_title: str = "",
    max_dir_len: int = 0,
) -> str:
    naming = _SONARR_CACHE.get("naming") or {}
    title = (series_obj or {}).get("title") or ep_info.get("series_title") or "Unknown Series"
    year = (series_obj or {}).get("year") or ep_info.get("year") or ""
    series_type = ((series_obj or {}).get("seriesType") or ep_info.get("series_type") or "standard").lower()

    if ep_info.get("air_date"):
        base = f"{title} - {ep_info['air_date']}"
    elif ep_info.get("season") is not None and ep_info.get("episodes"):
        eps = ep_info["episodes"]
        ep_part = "".join(f"E{int(e):02d}" for e in eps)
        base = f"{title} - S{int(ep_info['season']):02d}{ep_part}"
    elif ep_info.get("absolute") is not None:
        base = f"{title} - {int(ep_info['absolute']):03d}"
    else:
        # Unparsed fallback: never append internal 'F:...' key or double-append quality tags
        base = strip_mangled_fallback_suffix(str(title)).strip() or "Episode"

    if episode_title:
        base += f" - {episode_title}"
    if quality_label and naming.get("renameEpisodes", True) and f"[{quality_label}]" not in base:
        base += f" [{quality_label}]"
    if year and f"({year})" not in base and "{Series TitleYear}" in str(naming.get("standardEpisodeFormat", "")):
        base = base.replace(title, f"{title} ({year})", 1)

    clean_stem = sanitise_filename(base)
    max_stem = 160
    if max_dir_len > 0:
        # Leave headroom below Windows MAX_PATH (260) including separator, extension, and .sc_tmp suffix
        budget = 236 - max_dir_len - len(ext)
        max_stem = max(32, min(max_stem, budget))
    if len(clean_stem) > max_stem:
        clean_stem = clean_stem[:max_stem].rstrip(" .-")
    return clean_stem + ext.lower()


def format_season_folder(season_num: Optional[int]) -> str:
    naming = _SONARR_CACHE.get("naming") or {}
    fmt = str(naming.get("seasonFolderFormat") or "Season {season:00}")
    if season_num is None:
        return "Season 01"
    if season_num == 0:
        return "Specials"
    if "{season:00}" in fmt:
        return sanitise_filename(fmt.replace("{season:00}", f"{int(season_num):02d}"))
    if "{season}" in fmt:
        return sanitise_filename(fmt.replace("{season}", str(int(season_num))))
    return f"Season {int(season_num):02d}"


def format_sonarr_series_folder_name(title: str, year: Optional[int] = None, tvdb_id: Optional[int] = None) -> str:
    """Formats a series folder name using Sonarr's configured seriesFolderFormat."""
    naming = _SONARR_CACHE.get("naming") or {}
    fmt = str(naming.get("seriesFolderFormat") or "{Series Title}")
    clean_t = str(title or "").strip() or "Untitled Series"
    title_year = f"{clean_t} ({int(year)})" if year else clean_t
    out = fmt
    out = out.replace("{Series TitleYear}", title_year)
    out = out.replace("{Series CleanTitleYear}", title_year)
    out = out.replace("{Series Title}", clean_t)
    out = out.replace("{Series CleanTitle}", clean_t)
    out = out.replace("{Series TitleWithoutYear}", clean_t)
    out = out.replace("{Series CleanTitleWithoutYear}", clean_t)
    if tvdb_id is not None:
        out = out.replace("{TvdbId}", str(int(tvdb_id)))
    # Strip any remaining unexpanded Sonarr tokens gracefully
    out = re.sub(r"\{[^}]+\}", "", out)
    out = re.sub(r"\[\s*\]|\(\s*\)", "", out)
    return sanitise_filename(out)


# ---------------------------------------------------------------------------
# Episode Parsing, MediaInfo & Quality Scoring
# ---------------------------------------------------------------------------

RE_SXXEXX = re.compile(
    r"[Ss](\d{1,2})[\s._\-]*[Ee](\d{1,3})(?:(?:[-–]?[\s._\-]*[Ee](\d{1,3}))+)?",
    re.IGNORECASE,
)
RE_SXXEXX_ALL_EPS = re.compile(r"[Ee](\d{1,3})")
RE_NXNN = re.compile(r"(?:^|[\s._\-])(\d{1,2})x(\d{1,3})(?:$|[\s._\-])", re.IGNORECASE)
RE_DAILY = re.compile(r"(?:^|[\s._\-])((?:19|20)\d{2})[\.\-_](\d{2})[\.\-_](\d{2})(?:$|[\s._\-])")
RE_ANIME_ABS = re.compile(r"(?:[\s._\-]+(?:EP?|#)?|\-\s+)(\d{2,4})(?:v\d)?(?:[\s._\-\[\(]|$)", re.IGNORECASE)
RE_YEAR = re.compile(r"\b((?:19|20)\d{2})\b")
RE_RES = re.compile(r"\b(2160p|4k|uhd|1080p|720p|576p|480p)\b", re.IGNORECASE)
RE_HDR = re.compile(r"\b(dolby[\s._\-]?vision|dovi|dv|hdr10\+|hdr10|hdr|hlg)\b", re.IGNORECASE)
RE_CODEC = re.compile(r"\b(av1|hevc|x265|h[\.\s]?265|x264|h[\.\s]?264|avc|vc-?1|xvid|divx)\b", re.IGNORECASE)
RE_AUDIO = re.compile(r"\b(atmos|truehd|dts-?hd[\s._\-]?ma|dts-?x|dts|ddp|dd\+|eac3|e-ac-3|ac3|aac|flac|opus|7\.1|5\.1|2\.0)\b", re.IGNORECASE)
RE_SOURCE = re.compile(r"\b(remux|blu-?ray|bdrip|web-?dl|webrip|hdtv|dvdrip|pdtv|sdtv)\b", re.IGNORECASE)
RE_GROUP = re.compile(r"-([A-Za-z0-9]{2,20})(?:\[[^\]]+\])?$")
RE_MANGLED_F_CANDIDATE = re.compile(r"\s+-\s+F([a-z0-9][a-z0-9 ]{8,})")
RE_MANGLED_DUP_BRACKET = re.compile(r"(\[[^\]]+\])\s*\1", re.IGNORECASE)
RE_MANGLED_F_TOKENS = re.compile(
    r"\b(?:s\d{1,2}\s*e\d{1,3}|2160p|1080p|720p|480p|web dl|webrip|bluray|hdtv|x264|x265|hevc|h 264|h 265)\b"
)
RE_FOLDER_SEASON_TAIL = re.compile(
    r"(?:[\s._\-]+(?:complete[\s._\-]+)?(?:season[\s._\-]*\d{1,2}|s\d{1,2}(?:[\s._\-]*e\d{1,3})?)(?:\b|[\s._\-\(\[]).*)$",
    re.IGNORECASE,
)
RE_FOLDER_RELEASE_TAIL = re.compile(
    r"(?:[\s._\-\(\[]+(?:2160p|4k|uhd|1080p|720p|576p|480p|web-?dl|webrip|blu-?ray|bdrip|remux|hdtv|dvdrip|x264|x265|hevc|av1|h[\.\s]?264|h[\.\s]?265|amzn|nf|dsnp|atvp|hmax|complete[\s._\-]+series)(?:\b|[\s._\-\)\]]).*)$",
    re.IGNORECASE,
)


def normalise_title(t: str) -> str:
    t = re.sub(r"\(\d{4}\)", "", t)
    t = re.sub(r"[^a-z0-9]+", " ", t.lower()).strip()
    return t


def _is_mangled_f_match(stem: str, match: re.Match) -> bool:
    """Distinguishes legacy '- F<lowercase-slug>' fallback bloat from normal episode titles starting with 'F'."""
    slug = str(match.group(1) or "").strip()
    if not slug:
        return False
    # If the character immediately following the match is uppercase, it's a normal Title-Case episode title (e.g. ' - For The People')
    end_idx = match.end()
    if end_idx < len(stem) and stem[end_idx].isupper():
        return False
    before_norm = normalise_title(stem[: match.start()])
    prefix_len = min(len(before_norm), 6)
    if prefix_len >= 4 and slug.startswith(before_norm[:prefix_len]):
        return True
    if RE_MANGLED_F_TOKENS.search(slug):
        return True
    return False


def is_mangled_fallback_stem(stem: str) -> bool:
    s = str(stem or "")
    if RE_MANGLED_DUP_BRACKET.search(s):
        return True
    for m in RE_MANGLED_F_CANDIDATE.finditer(s):
        if _is_mangled_f_match(s, m):
            return True
    return False


def strip_mangled_fallback_suffix(stem: str) -> str:
    s = str(stem or "")
    for _ in range(4):
        removed = False
        for m in RE_MANGLED_F_CANDIDATE.finditer(s):
            if _is_mangled_f_match(s, m):
                s = (s[: m.start()] + s[m.end() :]).strip()
                removed = True
                break
        if not removed:
            break
    return s


def clean_series_folder_title(folder_name: str) -> Tuple[str, Optional[int]]:
    """
    Extracts a clean series title and optional debut year from a folder name.
    Strips mangled '- F...' suffixes, season-pack suffixes (e.g. 'SUPERGIRL - S03 (2017)'),
    and release/quality tags. Years that appear AFTER a season indicator (like S03 (2017))
    are treated as season air-years and omitted so they do not mis-filter the series debut year.
    """
    raw = str(folder_name or "").strip()
    if not raw:
        return "", None
    raw = strip_mangled_fallback_suffix(raw).strip()
    # Strip season tail first (so a year after S03 like 'SUPERGIRL - S03 (2017)' is discarded)
    season_stripped = RE_FOLDER_SEASON_TAIL.sub("", raw).strip(" .-_")
    # Strip release/quality tail
    rel_stripped = RE_FOLDER_RELEASE_TAIL.sub("", season_stripped).strip(" .-_")
    # Extract trailing (YYYY) or bare trailing YYYY only from the remaining series title
    year_val: Optional[int] = None
    ym = re.search(r"[\s._\-]*\((\d{4})\)\s*$", rel_stripped)
    if ym:
        yr_num = int(ym.group(1))
        if 1950 <= yr_num <= 2035:
            year_val = yr_num
            rel_stripped = rel_stripped[: ym.start()].strip(" .-_")
    cleaned = re.sub(r"[\._]+", " ", rel_stripped)
    cleaned = re.sub(r"\s+", " ", cleaned).strip(" -_")
    return cleaned or raw, year_val


def parse_episode_metadata(file_path: str) -> Dict[str, Any]:
    p = pathlib.Path(file_path)
    stem = strip_mangled_fallback_suffix(p.stem).strip() or p.stem
    parent = p.parent.name
    grandparent = p.parent.parent.name if p.parent.parent else ""

    season: Optional[int] = None
    episodes: List[int] = []
    air_date: Optional[str] = None
    absolute: Optional[int] = None
    series_type = "standard"
    title_raw = stem

    m = RE_SXXEXX.search(stem)
    if m:
        season = int(m.group(1))
        ep_slice = m.group(0)
        ep_nums = [int(x) for x in RE_SXXEXX_ALL_EPS.findall(ep_slice)]
        if "-" in ep_slice and len(ep_nums) == 2 and ep_nums[1] > ep_nums[0] and (ep_nums[1] - ep_nums[0]) <= 12:
            episodes = list(range(ep_nums[0], ep_nums[1] + 1))
        else:
            episodes = sorted(set(ep_nums))
        title_raw = stem[: m.start()]
    else:
        m2 = RE_NXNN.search(stem)
        if m2:
            season = int(m2.group(1))
            episodes = [int(m2.group(2))]
            title_raw = stem[: m2.start()]
        else:
            md = RE_DAILY.search(stem)
            if md:
                air_date = f"{md.group(1)}-{md.group(2)}-{md.group(3)}"
                series_type = "daily"
                title_raw = stem[: md.start()]
            else:
                ma = RE_ANIME_ABS.search(stem)
                if ma:
                    num = int(ma.group(1))
                    if not (1950 <= num <= 2035):
                        absolute = num
                        series_type = "anime"
                        title_raw = stem[: ma.start()]

    cleaned_title = re.sub(r"[\._]+", " ", title_raw).strip(" -_")
    if len(cleaned_title) < 2:
        if re.match(r"^(season\s*\d+|specials|s\d{1,2})$", parent, re.IGNORECASE) and grandparent:
            cleaned_title = grandparent
        else:
            cleaned_title = parent

    ym = RE_YEAR.search(cleaned_title) or RE_YEAR.search(parent) or RE_YEAR.search(grandparent)
    year = int(ym.group(1)) if ym else None

    if air_date:
        ep_key = f"D:{air_date}"
    elif season is not None and episodes:
        ep_key = f"S{season:02d}" + "".join(f"E{e:02d}" for e in episodes)
    elif absolute is not None:
        ep_key = f"A:{absolute:03d}"
    else:
        ep_key = f"F:{normalise_title(stem)}"

    return {
        "series_title": cleaned_title,
        "series_title_norm": normalise_title(cleaned_title),
        "year": year,
        "season": season,
        "episodes": episodes,
        "air_date": air_date,
        "absolute": absolute,
        "series_type": series_type,
        "key": ep_key,
    }


def match_sonarr_series(file_path: str, ep_meta: Dict[str, Any]) -> Optional[Dict[str, Any]]:
    series_list = _SONARR_CACHE.get("series") or []
    if not series_list:
        return None
    fp_key = norm_key(file_path)
    # 1. Exact path prefix match (strongest signal)
    for s in series_list:
        sp = norm_key(str(s.get("path") or ""))
        if sp and (fp_key == sp or fp_key.startswith(sp + "\\") or fp_key.startswith(sp + "/")):
            return s
    # 2. Clean normalised title match
    target_norm = ep_meta.get("series_title_norm") or ""
    if not target_norm:
        return None
    candidates = []
    for s in series_list:
        sn = normalise_title(str(s.get("title") or ""))
        if sn == target_norm:
            candidates.append(s)
        else:
            for alt in (s.get("alternateTitles") or []):
                if normalise_title(str(alt.get("title") or "")) == target_norm:
                    candidates.append(s)
                    break
    if len(candidates) == 1:
        return candidates[0]
    if len(candidates) > 1 and ep_meta.get("year"):
        for c in candidates:
            if c.get("year") == ep_meta["year"]:
                return c
    return candidates[0] if candidates else None


MEDIAINFO_CACHE_LOCK = threading.Lock()
_MEDIAINFO_MEM_CACHE: Dict[str, Tuple[int, int, Dict[str, Any]]] = {}
_MEDIAINFO_CACHE_LOADED = False


def _ensure_mediainfo_cache_loaded() -> None:
    global _MEDIAINFO_CACHE_LOADED
    if _MEDIAINFO_CACHE_LOADED:
        return
    with MEDIAINFO_CACHE_LOCK:
        if _MEDIAINFO_CACHE_LOADED:
            return
        try:
            with DB_LOCK:
                conn = _get_conn()
                try:
                    rows = conn.execute("SELECT path_key, size_bytes, mtime_ns, payload_json FROM mediainfo_cache").fetchall()
                finally:
                    conn.close()
            for r in rows:
                try:
                    _MEDIAINFO_MEM_CACHE[str(r["path_key"])] = (
                        int(r["size_bytes"]),
                        int(r["mtime_ns"]),
                        json.loads(r["payload_json"]),
                    )
                except Exception:
                    pass
        except Exception:
            pass
        _MEDIAINFO_CACHE_LOADED = True


def inspect_video_quality(
    file_path: str,
    use_mediainfo: bool = True,
    size_bytes: Optional[int] = None,
) -> Dict[str, Any]:
    p = pathlib.Path(file_path)
    io_path = _win_long_path(file_path)
    mtime_ns = 0
    try:
        st = os.stat(io_path)
        mtime_ns = int(getattr(st, "st_mtime_ns", int(st.st_mtime * 1e9)))
        if size_bytes is None:
            size_bytes = int(st.st_size)
    except OSError:
        if size_bytes is None:
            size_bytes = 0
    stem = p.stem

    cache_key = norm_key(file_path)
    if use_mediainfo and HAS_PYMEDIAINFO and size_bytes > 0 and mtime_ns > 0:
        _ensure_mediainfo_cache_loaded()
        with MEDIAINFO_CACHE_LOCK:
            cached = _MEDIAINFO_MEM_CACHE.get(cache_key)
        if cached and cached[0] == size_bytes and cached[1] == mtime_ns:
            return dict(cached[2])

    resolution = ""
    height = 0
    codec = ""
    hdr = ""
    audio = ""
    channels = 0
    bitrate_kbps = 0
    source = ""
    release_group = ""
    used_mediainfo = False

    if use_mediainfo and HAS_PYMEDIAINFO and size_bytes > 0:
        try:
            mi = MediaInfo.parse(io_path)
            used_mediainfo = True
            for track in mi.tracks:
                if track.track_type == "General":
                    if track.overall_bit_rate:
                        bitrate_kbps = int(float(track.overall_bit_rate) / 1000)
                elif track.track_type == "Video" and not codec:
                    height = int(track.height or 0)
                    fmt = str(track.format or "").upper()
                    if "HEVC" in fmt or "265" in fmt:
                        codec = "HEVC"
                    elif "AV1" in fmt:
                        codec = "AV1"
                    elif "AVC" in fmt or "264" in fmt:
                        codec = "H.264"
                    else:
                        codec = fmt or ""
                    hdr_str = " ".join(
                        str(x or "") for x in [track.hdr_format, track.hdr_format_compatibility, track.transfer_characteristics]
                    )
                    if "Dolby Vision" in hdr_str:
                        hdr = "Dolby Vision"
                    elif "HDR10+" in hdr_str:
                        hdr = "HDR10+"
                    elif "HDR" in hdr_str or "PQ" in hdr_str:
                        hdr = "HDR10"
                    elif "HLG" in hdr_str:
                        hdr = "HLG"
                elif track.track_type == "Audio" and not audio:
                    audio = str(track.commercial_name or track.format or "")
                    try:
                        channels = int(track.channel_s or 0)
                    except Exception:
                        channels = 0
        except Exception:
            used_mediainfo = False

    # Filename fallback / enrichment
    if height >= 2000:
        resolution = "2160p"
    elif height >= 1000:
        resolution = "1080p"
    elif height >= 680:
        resolution = "720p"
    elif height >= 500:
        resolution = "576p"
    elif height > 0:
        resolution = "480p"
    else:
        rm = RE_RES.search(stem)
        if rm:
            rval = rm.group(1).lower()
            resolution = "2160p" if rval in {"4k", "uhd", "2160p"} else rval

    if not hdr:
        hm = RE_HDR.search(stem)
        if hm:
            hval = hm.group(1).lower()
            if "dv" in hval or "dovi" in hval or "vision" in hval:
                hdr = "Dolby Vision"
            elif "hdr10+" in hval:
                hdr = "HDR10+"
            elif "hlg" in hval:
                hdr = "HLG"
            else:
                hdr = "HDR10"

    if not codec:
        cm = RE_CODEC.search(stem)
        if cm:
            cval = cm.group(1).lower()
            if "av1" in cval:
                codec = "AV1"
            elif "265" in cval or "hevc" in cval:
                codec = "HEVC"
            elif "264" in cval or "avc" in cval:
                codec = "H.264"
            else:
                codec = cm.group(1).upper()

    if not audio:
        am = RE_AUDIO.findall(stem)
        if am:
            audio = " ".join(dict.fromkeys(x.upper() for x in am))
            if "7.1" in audio:
                channels = 8
            elif "5.1" in audio:
                channels = 6
            elif "2.0" in audio:
                channels = 2

    sm = RE_SOURCE.search(stem)
    if sm:
        source = sm.group(1).upper()

    gm = RE_GROUP.search(stem)
    if gm:
        release_group = gm.group(1)

    # Composite quality score
    res_scores = {"2160p": 4000, "1080p": 3000, "720p": 2000, "576p": 1200, "480p": 1000}
    score = res_scores.get(resolution, 800)

    src_scores = {"REMUX": 600, "BLURAY": 450, "BLU-RAY": 450, "WEB-DL": 380, "WEBDL": 380, "WEBRIP": 300, "BDRIP": 260, "HDTV": 200}
    score += src_scores.get(source, 0)

    hdr_scores = {"Dolby Vision": 350, "HDR10+": 300, "HDR10": 240, "HLG": 160}
    score += hdr_scores.get(hdr, 0)

    codec_scores = {"AV1": 220, "HEVC": 200, "H.264": 140}
    score += codec_scores.get(codec, 40)

    audio_upper = audio.upper()
    if "ATMOS" in audio_upper or "TRUEHD" in audio_upper:
        score += 220
    elif "DTS-HD" in audio_upper or "DTS-X" in audio_upper:
        score += 190
    elif "EAC3" in audio_upper or "DDP" in audio_upper or "DD+" in audio_upper:
        score += 130
    elif "DTS" in audio_upper or "AC3" in audio_upper:
        score += 90
    score += min(channels * 15, 120)

    if bitrate_kbps > 0:
        score += min(int(bitrate_kbps / 250), 200)
    else:
        score += min(int(size_bytes / (100 * 1024 * 1024)), 150)

    quality_label = " ".join(x for x in [resolution, source, hdr, codec] if x) or "SD"
    result = {
        "score": score,
        "resolution": resolution or "Unknown",
        "source": source,
        "hdr": hdr,
        "codec": codec or "Unknown",
        "audio": audio or "Unknown",
        "channels": channels,
        "bitrate_kbps": bitrate_kbps,
        "release_group": release_group,
        "size_bytes": size_bytes,
        "quality_label": quality_label,
        "used_mediainfo": used_mediainfo,
    }
    if use_mediainfo and HAS_PYMEDIAINFO and used_mediainfo and size_bytes > 0 and mtime_ns > 0:
        with MEDIAINFO_CACHE_LOCK:
            _MEDIAINFO_MEM_CACHE[cache_key] = (size_bytes, mtime_ns, dict(result))
        try:
            with DB_LOCK:
                conn = _get_conn()
                try:
                    conn.execute(
                        """
                        INSERT INTO mediainfo_cache (path_key, size_bytes, mtime_ns, payload_json, updated_at)
                        VALUES (?, ?, ?, ?, ?)
                        ON CONFLICT(path_key) DO UPDATE SET
                            size_bytes=excluded.size_bytes,
                            mtime_ns=excluded.mtime_ns,
                            payload_json=excluded.payload_json,
                            updated_at=excluded.updated_at
                        """,
                        (cache_key, size_bytes, mtime_ns, json.dumps(result), utc_now_iso()),
                    )
                    conn.commit()
                finally:
                    conn.close()
        except Exception:
            pass
    return result


# ---------------------------------------------------------------------------
# Sonarr Quality Profile & Custom Format Evaluator
# ---------------------------------------------------------------------------

_SONARR_SOURCE_ID_MAP = {
    1: "hdtv",
    2: "hdtv",
    3: "webdl",
    4: "webrip",
    5: "dvd",
    6: "bluray",
    7: "bluray",
}

_ARR_MODIFIER_ID_MAP = {
    0: "none",
    1: "regional",
    2: "screener",
    3: "raw",
    4: "brdisk",
    5: "remux",
}

_ARR_LANGUAGE_ID_MAP = {
    -1: "any",
    -2: "original",
    1: "english",
    2: "french",
    3: "spanish",
    4: "german",
    5: "italian",
    6: "danish",
    7: "dutch",
    8: "japanese",
    9: "icelandic",
    10: "chinese",
    11: "russian",
    12: "polish",
    13: "vietnamese",
    14: "swedish",
    15: "norwegian",
    16: "finnish",
    17: "turkish",
    18: "portuguese",
    19: "flemish",
    20: "greek",
    21: "korean",
    22: "hungarian",
    23: "hebrew",
    24: "lithuanian",
    25: "czech",
    26: "hindi",
    27: "romanian",
    28: "thai",
    29: "bulgarian",
    30: "ukrainian",
}

_RE_LANG_HINTS = {
    "english": re.compile(r"\b(eng|english)\b", re.IGNORECASE),
    "french": re.compile(r"\b(fre|fra|french|vff|vfq|truefrench)\b", re.IGNORECASE),
    "spanish": re.compile(r"\b(spa|spanish|castellano|latino)\b", re.IGNORECASE),
    "german": re.compile(r"\b(ger|deu|german|dl)\b", re.IGNORECASE),
    "italian": re.compile(r"\b(ita|italian)\b", re.IGNORECASE),
    "japanese": re.compile(r"\b(jpn|jap|japanese)\b", re.IGNORECASE),
    "korean": re.compile(r"\b(kor|korean)\b", re.IGNORECASE),
    "chinese": re.compile(r"\b(chi|zho|chinese|mandarin|cantonese)\b", re.IGNORECASE),
    "russian": re.compile(r"\b(rus|russian)\b", re.IGNORECASE),
    "dutch": re.compile(r"\b(dut|nld|dutch)\b", re.IGNORECASE),
    "portuguese": re.compile(r"\b(por|portuguese|dublado)\b", re.IGNORECASE),
    "multi": re.compile(r"\b(multi|dual[\s._-]?audio)\b", re.IGNORECASE),
}


def _normalise_arr_source(raw_source: str, raw_name: str = "", resolution: int = 0) -> str:
    s = str(raw_source or "").strip().lower().replace("-", "").replace("_", "").replace(" ", "")
    n = str(raw_name or "").strip().lower()
    if "remux" in s or "remux" in n:
        return "remux"
    if s in {"bluray", "blurayraw", "bdrip", "brrip"} or "bluray" in n or "blu-ray" in n:
        return "bluray"
    if s in {"web", "webdl"} or "webdl" in n or "web-dl" in n:
        return "webdl"
    if s in {"webrip"} or "webrip" in n:
        return "webrip"
    if s in {"dvd", "dvdr", "dvdrip"} or "dvd" in n:
        return "dvd"
    if s in {"sdtv"} or "sdtv" in n:
        return "sdtv"
    if s in {"television", "televisionraw", "tv", "hdtv", "pdtv", "dsr"} or "hdtv" in n:
        return "sdtv" if (resolution and resolution <= 480 and "hdtv" not in n) else "hdtv"
    return "unknown"


def _extract_arr_candidate_attrs(file_path: str, quality_info: Dict[str, Any], size_bytes: int) -> Dict[str, Any]:
    stem = pathlib.Path(file_path).stem
    raw_res = str(quality_info.get("resolution") or "").lower()
    m_res = re.search(r"(\d{3,4})", raw_res)
    res_int = int(m_res.group(1)) if m_res else 0
    if not res_int:
        rm = RE_RES.search(stem)
        if rm:
            rv = rm.group(1).lower()
            res_int = 2160 if rv in {"4k", "uhd", "2160p"} else int(re.sub(r"\D", "", rv) or 0)

    raw_src = str(quality_info.get("source") or "")
    src_norm = _normalise_arr_source(raw_src, stem, resolution=res_int)
    modifier = "remux" if (src_norm == "remux" or re.search(r"\bremux\b", stem, re.IGNORECASE)) else "none"
    if modifier == "none":
        if re.search(r"\b(bdmv|br-?disk|iso)\b", stem, re.IGNORECASE):
            modifier = "brdisk"
        elif re.search(r"\braw-?hd\b", stem, re.IGNORECASE):
            modifier = "raw"

    release_group = str(quality_info.get("release_group") or "").strip()
    langs: Set[str] = set()
    for lname, lre in _RE_LANG_HINTS.items():
        if lre.search(stem):
            langs.add(lname)
    if not langs:
        langs.add("english")

    return {
        "release_title": stem,
        "release_group": release_group,
        "resolution": res_int,
        "source": src_norm,
        "base_source": "bluray" if src_norm == "remux" else src_norm,
        "modifier": modifier,
        "languages": langs,
        "size_bytes": int(size_bytes or 0),
        "size_gb": float(size_bytes or 0) / (1024 ** 3),
    }


def _spec_fields_dict(spec: Dict[str, Any]) -> Dict[str, Any]:
    fields = spec.get("fields")
    if isinstance(fields, dict):
        return {str(k).lower(): v for k, v in fields.items()}
    out: Dict[str, Any] = {}
    if isinstance(fields, list):
        for f in fields:
            if isinstance(f, dict) and f.get("name"):
                out[str(f["name"]).lower()] = f.get("value")
    return out


def _eval_arr_spec(spec: Dict[str, Any], cand: Dict[str, Any]) -> bool:
    impl = str(spec.get("implementation") or spec.get("implementationName") or "").strip()
    impl_low = impl.lower()
    fields = _spec_fields_dict(spec)
    val = fields.get("value")

    raw_match = False
    if "releasetitle" in impl_low:
        pat = str(val or "")
        if pat:
            try:
                raw_match = bool(re.search(pat, cand["release_title"], re.IGNORECASE))
            except re.error:
                raw_match = pat.lower() in cand["release_title"].lower()
    elif "releasegroup" in impl_low:
        pat = str(val or "")
        if pat and cand.get("release_group"):
            try:
                raw_match = bool(re.search(pat, cand["release_group"], re.IGNORECASE))
            except re.error:
                raw_match = pat.lower() in cand["release_group"].lower()
    elif "source" in impl_low:
        if isinstance(val, int) or (isinstance(val, str) and val.isdigit()):
            target_src = _SONARR_SOURCE_ID_MAP.get(int(val), "unknown")
        else:
            target_src = _normalise_arr_source(str(val or ""))
        raw_match = target_src != "unknown" and (
            cand["base_source"] == target_src
            or cand["source"] == target_src
            or (target_src == "hdtv" and cand["source"] == "sdtv")
        )
    elif "resolution" in impl_low:
        try:
            target_res = int(re.sub(r"\D", "", str(val or "")) or 0)
        except ValueError:
            target_res = 0
        raw_match = target_res > 0 and cand["resolution"] == target_res
    elif "qualitymodifier" in impl_low:
        if isinstance(val, int) or (isinstance(val, str) and val.isdigit()):
            target_mod = _ARR_MODIFIER_ID_MAP.get(int(val), "none")
        else:
            target_mod = str(val or "none").strip().lower().replace("-", "").replace("_", "")
        raw_match = cand["modifier"] == target_mod
    elif "language" in impl_low:
        if isinstance(val, int) or (isinstance(val, str) and re.match(r"^-?\d+$", val.strip())):
            target_lang = _ARR_LANGUAGE_ID_MAP.get(int(val), "")
        else:
            target_lang = str(val or "").strip().lower()
        if target_lang in {"any", "original"}:
            raw_match = True
        elif target_lang:
            raw_match = target_lang in cand["languages"]
    elif "size" in impl_low:
        try:
            min_gb = float(fields.get("min") or 0.0)
            max_gb = float(fields.get("max") or 0.0)
            sz_gb = float(cand["size_gb"])
            raw_match = (sz_gb >= min_gb) and (max_gb <= 0.0 or sz_gb <= max_gb)
        except (TypeError, ValueError):
            raw_match = False

    return (not raw_match) if bool(spec.get("negate")) else raw_match


def evaluate_sonarr_profile_and_cfs(
    file_path: str,
    quality_info: Dict[str, Any],
    size_bytes: int,
    profile: Optional[Dict[str, Any]],
    custom_formats: Optional[List[Dict[str, Any]]] = None,
) -> Optional[Dict[str, Any]]:
    """
    Evaluates a duplicate candidate against a Sonarr Quality Profile's ordered items
    and its scored Custom Formats. Returns None if no profile is provided.
    """
    if not profile or not isinstance(profile, dict):
        return None

    cand = _extract_arr_candidate_attrs(file_path, quality_info, size_bytes)
    items = profile.get("items") or []

    matched_allowed = False
    matched_rank = -1
    matched_q_name = "Unmatched"
    exact_hit = False

    # Higher index in qualityprofile.items = higher quality priority in Sonarr/Radarr
    for idx, entry in enumerate(items):
        if not isinstance(entry, dict):
            continue
        is_allowed = bool(entry.get("allowed", False))
        leaves: List[Dict[str, Any]] = []
        if isinstance(entry.get("quality"), dict):
            leaves.append(entry["quality"])
        for sub in (entry.get("items") or []):
            if isinstance(sub, dict) and isinstance(sub.get("quality"), dict):
                leaves.append(sub["quality"])

        for q in leaves:
            q_name = str(q.get("name") or "")
            q_res = int(q.get("resolution") or 0)
            q_src = _normalise_arr_source(str(q.get("source") or ""), q_name, resolution=q_res)
            if cand["resolution"] > 0 and q_res == cand["resolution"]:
                if cand["source"] != "unknown" and q_src == cand["source"]:
                    matched_allowed = is_allowed
                    matched_rank = idx
                    matched_q_name = q_name or f"{q_src.upper()}-{q_res}p"
                    exact_hit = True
                    break
                if not exact_hit and (cand["source"] == "unknown" or (cand["source"] == "hdtv" and q_src == "sdtv")):
                    if matched_rank < 0 or (is_allowed and not matched_allowed):
                        matched_allowed = is_allowed
                        matched_rank = idx
                        matched_q_name = q_name or f"{q_res}p"
        if exact_hit:
            break

    # Evaluate Custom Formats with non-zero score in profile.formatItems
    cf_by_id: Dict[int, Dict[str, Any]] = {}
    cf_by_name: Dict[str, Dict[str, Any]] = {}
    for cf in (custom_formats or []):
        if not isinstance(cf, dict):
            continue
        if cf.get("id") is not None:
            cf_by_id[int(cf["id"])] = cf
        if cf.get("name"):
            cf_by_name[str(cf["name"]).strip().lower()] = cf

    total_cf_score = 0
    matched_formats: List[Dict[str, Any]] = []
    for fi in (profile.get("formatItems") or []):
        if not isinstance(fi, dict):
            continue
        score = int(fi.get("score") or 0)
        if score == 0:
            continue
        cf_obj = None
        if fi.get("format") is not None:
            try:
                cf_obj = cf_by_id.get(int(fi["format"]))
            except (TypeError, ValueError):
                cf_obj = None
        if cf_obj is None and fi.get("name"):
            cf_obj = cf_by_name.get(str(fi["name"]).strip().lower())
        if not cf_obj:
            continue

        specs = [s for s in (cf_obj.get("specifications") or []) if isinstance(s, dict)]
        if not specs:
            continue
        req_specs = [s for s in specs if s.get("required")]
        opt_specs = [s for s in specs if not s.get("required")]
        req_ok = all(_eval_arr_spec(s, cand) for s in req_specs)
        opt_ok = True if not opt_specs else any(_eval_arr_spec(s, cand) for s in opt_specs)
        if req_ok and opt_ok:
            total_cf_score += score
            matched_formats.append({
                "id": cf_obj.get("id"),
                "name": str(cf_obj.get("name") or fi.get("name") or f"CF #{fi.get('format')}"),
                "score": score,
            })

    min_fmt_score = int(profile.get("minFormatScore") or 0)
    meets_min = total_cf_score >= min_fmt_score

    return {
        "profile_id": profile.get("id"),
        "profile_name": str(profile.get("name") or ""),
        "matched_quality": matched_q_name,
        "allowed": matched_allowed,
        "rank_index": matched_rank,
        "total_cf_score": total_cf_score,
        "min_format_score": min_fmt_score,
        "meets_min_format_score": meets_min,
        "matched_formats": matched_formats,
    }


# ---------------------------------------------------------------------------
# Safe File Operations: Rust rf_copy Sidecar, Fast Win32 CopyFileExW & Python Fallback
# ---------------------------------------------------------------------------

def resolve_rf_copy_executable() -> str:
    """Locates the optional native Rust rf_copy.exe sidecar next to the app, in PyInstaller bundle, or on PATH."""
    candidates = [
        str(BASE_DIR / "rf_copy.exe"),
        str(BASE_DIR / "rf_copy" / "target" / "release" / "rf_copy.exe"),
    ]
    meipass = getattr(sys, "_MEIPASS", "")
    if meipass:
        candidates.insert(0, os.path.join(meipass, "rf_copy.exe"))
    for p in candidates:
        if p and os.path.isfile(p):
            return os.path.abspath(p)
    found = shutil.which("rf_copy.exe")
    return os.path.abspath(found) if found else ""


def _copy_file_rf_sidecar(
    rf_exe: str,
    src_path: str,
    dst_path: str,
    total_bytes: int,
    progress_cb=None,
    cancel_check=None,
    speed_limit_mbs: int = 0,
    verify: bool = False,
    stall_timeout: float = 60.0,
) -> None:
    """
    Runs the native Rust rf_copy.exe sidecar (concurrent double-buffered reader/writer + NTFS pre-allocation)
    and streams its JSON-Lines stdout progress into progress_cb(copied, total_bytes).
    """
    cmd = [rf_exe, "--src", os.path.abspath(src_path), "--dst", os.path.abspath(dst_path)]
    if int(speed_limit_mbs or 0) > 0:
        cmd.extend(["--speed-limit-mbs", str(int(speed_limit_mbs))])
    if verify:
        cmd.append("--verify")

    state = {"last_copied": 0, "last_progress_ts": time.time(), "cancelled": False, "stalled": False}
    proc = subprocess.Popen(
        cmd,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
        bufsize=1,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )
    stop_ctrl = threading.Event()

    def _control_loop() -> None:
        limit = max(15.0, float(stall_timeout or 60.0))
        while not stop_ctrl.wait(0.25):
            if proc.poll() is not None:
                return
            if cancel_check:
                try:
                    cancel_check()
                except JobCancelledError:
                    state["cancelled"] = True
                    try:
                        proc.terminate()
                    except OSError:
                        pass
                    return
            if (time.time() - state["last_progress_ts"]) >= limit:
                state["stalled"] = True
                try:
                    proc.terminate()
                except OSError:
                    pass
                return

    ctrl_thread = threading.Thread(target=_control_loop, name="sc_rf_ctrl", daemon=True)
    ctrl_thread.start()
    try:
        if proc.stdout:
            for raw_line in proc.stdout:
                line = raw_line.strip()
                if not line.startswith("{"):
                    continue
                try:
                    evt = json.loads(line)
                except Exception:
                    continue
                copied = int(evt.get("copied") or 0)
                if copied > state["last_copied"]:
                    state["last_copied"] = copied
                    state["last_progress_ts"] = time.time()
                io_mode = str(evt.get("io_mode") or "buffered").strip().lower()
                io_tag = (
                    "[Rust Direct I/O]" if io_mode == "direct_io"
                    else ("[Rust 64MB Burst]" if io_mode == "same_disk_burst" else "[Rust rf_copy]")
                )
                pct = int(evt.get("pct") or 0)
                spd = float(evt.get("speed_mbs") or 0.0)
                update_peer_disk_op(
                    detail=f"Copying {io_tag} {os.path.basename(src_path)} ({spd:.1f} MB/s — {pct}%)",
                    progress=pct,
                )
                if progress_cb:
                    progress_cb(min(copied, total_bytes), total_bytes)
        proc.wait(timeout=10)
        stderr_out = proc.stderr.read().strip() if proc.stderr else ""
    finally:
        stop_ctrl.set()
        ctrl_thread.join(timeout=1.5)

    if state["cancelled"]:
        raise JobCancelledError("Cancelled by user.")
    if state["stalled"]:
        raise TimeoutError(f"Rust rf_copy stalled with zero progress for {int(stall_timeout)}s: {os.path.basename(src_path)}")
    if proc.returncode != 0:
        raise OSError(f"rf_copy.exe exited with code {proc.returncode}: {stderr_out or 'copy failed'}")


def _copy_file_win32_fast(
    src_path: str,
    dst_path: str,
    total_bytes: int,
    progress_cb=None,
    cancel_check=None,
    speed_limit_mbs: int = 0,
    stall_timeout: float = 60.0,
) -> None:
    """Native 64-bit Windows CopyFileExW fast copy engine with unbuffered I/O for large files (>= 64 MiB)."""
    if os.name != "nt":
        raise RuntimeError("CopyFileExW is Windows-only")

    PROGRESS_CONTINUE = 0
    PROGRESS_CANCEL = 1
    COPY_FILE_NO_BUFFERING = 0x00001000
    is_unc = src_path.startswith("\\\\") or dst_path.startswith("\\\\")
    use_unbuffered = (total_bytes >= 64 * 1024 * 1024) and (not is_unc)

    LPPROGRESS_ROUTINE = ctypes.WINFUNCTYPE(
        ctypes.wintypes.DWORD,
        ctypes.c_int64,
        ctypes.c_int64,
        ctypes.c_int64,
        ctypes.c_int64,
        ctypes.wintypes.DWORD,
        ctypes.wintypes.DWORD,
        ctypes.wintypes.HANDLE,
        ctypes.wintypes.HANDLE,
        ctypes.c_void_p,
    )
    kernel32 = ctypes.windll.kernel32
    CopyFileExW = kernel32.CopyFileExW
    CopyFileExW.argtypes = [
        ctypes.wintypes.LPCWSTR,
        ctypes.wintypes.LPCWSTR,
        LPPROGRESS_ROUTINE,
        ctypes.c_void_p,
        ctypes.POINTER(ctypes.wintypes.BOOL),
        ctypes.wintypes.DWORD,
    ]
    CopyFileExW.restype = ctypes.wintypes.BOOL

    def _run_once(dw_flags: int) -> Tuple[bool, int]:
        cancel_flag = ctypes.wintypes.BOOL(0)
        state = {
            "started_ts": time.time(),
            "last_cb_ts": 0.0,
            "last_bytes": 0,
            "last_progress_ts": time.time(),
            "cancelled": False,
            "stalled": False,
        }

        def _cb(total_size, transferred, _ss, _st, _sn, _reason, _hs, _hd, _data):
            if cancel_check:
                try:
                    cancel_check()
                except JobCancelledError:
                    state["cancelled"] = True
                    cancel_flag.value = 1
                    return PROGRESS_CANCEL
            now_ts = time.time()
            if transferred > state["last_bytes"]:
                state["last_bytes"] = transferred
                state["last_progress_ts"] = now_ts
            if speed_limit_mbs > 0 and transferred > 0:
                elapsed = max(0.05, now_ts - state["started_ts"])
                expected = (transferred / (1024 ** 2)) / float(speed_limit_mbs)
                if expected > elapsed:
                    sleep_for = min(1.0, expected - elapsed)
                    if sleep_for > 0.01:
                        time.sleep(sleep_for)
                        now_ts = time.time()
            if progress_cb and ((now_ts - state["last_cb_ts"]) >= 0.3 or transferred >= total_size):
                state["last_cb_ts"] = now_ts
                progress_cb(int(transferred), int(total_size))
            return PROGRESS_CONTINUE

        cb_ref = LPPROGRESS_ROUTINE(_cb)
        stop_wd = threading.Event()

        def _watchdog() -> None:
            limit = max(15.0, float(stall_timeout or 60.0))
            while not stop_wd.wait(1.0):
                if cancel_check:
                    try:
                        cancel_check()
                    except JobCancelledError:
                        state["cancelled"] = True
                        cancel_flag.value = 1
                        return
                if (time.time() - state["last_progress_ts"]) >= limit:
                    state["stalled"] = True
                    cancel_flag.value = 1
                    return

        wd = threading.Thread(target=_watchdog, name="sc_win32_wd", daemon=True)
        wd.start()
        try:
            ok = CopyFileExW(src_path, dst_path, cb_ref, None, ctypes.byref(cancel_flag), dw_flags)
            win_err = kernel32.GetLastError() if not ok else 0
        finally:
            stop_wd.set()
            wd.join(timeout=1.5)

        if state["cancelled"]:
            raise JobCancelledError("Cancelled by user.")
        if state["stalled"]:
            raise TimeoutError(f"Win32 copy stalled for {int(stall_timeout)}s: {os.path.basename(src_path)}")
        return bool(ok), int(win_err)

    if use_unbuffered:
        try:
            ok, _err = _run_once(COPY_FILE_NO_BUFFERING)
            if ok:
                return
        except TimeoutError as exc:
            LOGGER.warning("Win32 unbuffered copy stalled, retrying buffered mode for %s: %s", os.path.basename(src_path), exc)
        try:
            if os.path.exists(dst_path):
                os.remove(dst_path)
        except OSError:
            pass
    ok, err_code = _run_once(0)
    if not ok:
        raise OSError(f"Win32 CopyFileExW failed (error {err_code}) for {os.path.basename(src_path)}")


def _copy_file_python_chunked(
    src_path: str,
    dst_path: str,
    total_bytes: int,
    progress_cb=None,
    cancel_check=None,
    speed_limit_mbs: int = 0,
) -> None:
    copied = 0
    started_ts = time.time()
    chunk_sz = max(COPY_CHUNK_BYTES, 8 * 1024 * 1024)
    with open(src_path, "rb") as f_in, open(dst_path, "wb") as f_out:
        while True:
            if cancel_check:
                cancel_check()
            chunk = f_in.read(chunk_sz)
            if not chunk:
                break
            f_out.write(chunk)
            copied += len(chunk)
            if speed_limit_mbs > 0 and copied > 0:
                elapsed = max(0.05, time.time() - started_ts)
                expected = (copied / (1024 ** 2)) / float(speed_limit_mbs)
                if expected > elapsed:
                    time.sleep(min(1.0, expected - elapsed))
            if progress_cb:
                progress_cb(copied, total_bytes)
        f_out.flush()
        os.fsync(f_out.fileno())


def _verify_files_byte_equal(src_path: str, dst_path: str, cancel_check=None) -> bool:
    import hashlib
    h_src = hashlib.sha256()
    h_dst = hashlib.sha256()
    buf_sz = 4 * 1024 * 1024
    with open(src_path, "rb") as fs, open(dst_path, "rb") as fd:
        while True:
            if cancel_check:
                cancel_check()
            bs = fs.read(buf_sz)
            bd = fd.read(buf_sz)
            if not bs and not bd:
                break
            if len(bs) != len(bd):
                return False
            h_src.update(bs)
            h_dst.update(bd)
    return h_src.digest() == h_dst.digest()


def copy_file_with_progress(
    src: str,
    dst: str,
    total_bytes: Optional[int] = None,
    progress_cb=None,
    cancel_check=None,
) -> bool:
    """
    Unified cross-drive copy engine with peer drive coordination:
    rf_copy.exe (Adaptive Direct I/O / 64MB Burst / Buffered) -> Native Win32 CopyFileExW -> 8 MiB Python fallback.
    Returns True if rf_copy.exe sidecar was used (and already verified if verify_copied_files is set).
    """
    src = norm_path(src)
    dst = norm_path(dst)
    src_size = os.path.getsize(src) if total_bytes is None else int(total_bytes)
    cfg = load_config(include_secrets=False)
    engine = str(cfg.get("copy_engine") or "rf_copy").strip().lower()
    if engine not in {"rf_copy", "fast_win32", "python"}:
        engine = "rf_copy"
    speed_limit = max(0, int(cfg.get("copy_speed_limit_mbs") or 0))
    verify_files = bool(cfg.get("verify_copied_files", False))

    target_drives = _normalise_drive_list([src, dst])
    wait_for_peer_drive_idle(target_drives, check_cancel=cancel_check)

    used_rf_sidecar = False
    with track_peer_disk_op("copy", target_drives, f"Copying {os.path.basename(src)}"):
        if os.name == "nt" and engine == "rf_copy":
            rf_exe = resolve_rf_copy_executable()
            if rf_exe:
                try:
                    _copy_file_rf_sidecar(
                        rf_exe, src, dst, src_size,
                        progress_cb=progress_cb, cancel_check=cancel_check,
                        speed_limit_mbs=speed_limit, verify=verify_files, stall_timeout=180.0,
                    )
                    used_rf_sidecar = True
                except JobCancelledError:
                    raise
                except Exception as exc:
                    LOGGER.warning("Rust rf_copy.exe fallback to Fast Win32 for %s: %s", os.path.basename(src), exc)
                    try:
                        if os.path.exists(dst):
                            os.remove(dst)
                    except OSError:
                        pass

        if not used_rf_sidecar:
            if os.name == "nt" and engine in {"rf_copy", "fast_win32"}:
                try:
                    _copy_file_win32_fast(
                        src, dst, src_size,
                        progress_cb=progress_cb, cancel_check=cancel_check,
                        speed_limit_mbs=speed_limit, stall_timeout=180.0,
                    )
                except JobCancelledError:
                    raise
                except Exception as exc:
                    LOGGER.warning("Fast Win32 copy fallback to Python chunked copy for %s: %s", os.path.basename(src), exc)
                    try:
                        if os.path.exists(dst):
                            os.remove(dst)
                    except OSError:
                        pass
                    _copy_file_python_chunked(
                        src, dst, src_size,
                        progress_cb=progress_cb, cancel_check=cancel_check,
                        speed_limit_mbs=speed_limit,
                    )
            else:
                _copy_file_python_chunked(
                    src, dst, src_size,
                    progress_cb=progress_cb, cancel_check=cancel_check,
                    speed_limit_mbs=speed_limit,
                )
    return used_rf_sidecar


def safe_move_file(
    src: str,
    dst: str,
    progress_cb=None,
    cancel_check=None,
) -> str:
    src = norm_path(src)
    dst = norm_path(dst)
    if norm_key(src) == norm_key(dst):
        return dst
    src_io = _win_long_path(src)
    dst_io = _win_long_path(dst)
    if not os.path.exists(src_io):
        raise FileNotFoundError(f"Source file not found: {src}")
    if cancel_check:
        cancel_check()

    dst_dir = os.path.dirname(dst)
    os.makedirs(_win_long_path(dst_dir), exist_ok=True)
    src_size = os.path.getsize(src_io)
    tmp_dst = dst + ".sc_tmp"
    tmp_dst_io = _win_long_path(tmp_dst)
    cfg = load_config(include_secrets=False)
    verify_files = bool(cfg.get("verify_copied_files", False))

    with track_active_transfer([src, dst, tmp_dst]):
        if same_drive(src, dst):
            os.replace(src_io, dst_io)
            if progress_cb:
                progress_cb(src_size, src_size)
            enqueue_post_move_contig(dst)
            return dst

        try:
            used_rf_sidecar = copy_file_with_progress(
                src_io, tmp_dst_io, total_bytes=src_size,
                progress_cb=progress_cb, cancel_check=cancel_check,
            )

            tmp_size = os.path.getsize(tmp_dst_io)
            if tmp_size != src_size:
                raise IOError(f"Size verification failed: expected {src_size} B, got {tmp_size} B.")

            if verify_files and not used_rf_sidecar:
                if not _verify_files_byte_equal(src_io, tmp_dst_io, cancel_check=cancel_check):
                    raise IOError(f"End-to-end SHA-256 verification failed for {os.path.basename(src)}.")

            os.replace(tmp_dst_io, dst_io)
            os.remove(src_io)
            enqueue_post_move_contig(dst)
            return dst
        except Exception:
            if os.path.exists(tmp_dst_io):
                try:
                    os.remove(tmp_dst_io)
                except OSError:
                    pass
            raise


def quarantine_path(target_path: str, reason: str = "Quarantined") -> Dict[str, Any]:
    target_path = norm_path(target_path)
    if not os.path.exists(target_path):
        return {"status": "missing", "original_path": target_path, "quarantine_path": ""}

    size_bytes = 0
    if os.path.isfile(target_path):
        try:
            size_bytes = os.path.getsize(target_path)
        except OSError:
            size_bytes = 0
    else:
        for root, _, files in os.walk(target_path):
            for fn in files:
                try:
                    size_bytes += os.path.getsize(os.path.join(root, fn))
                except OSError:
                    pass

    cfg = load_config(include_secrets=False)
    mode = cfg.get("quarantine_mode", "recycle_bin")
    q_dest = ""

    if mode == "recycle_bin" and HAS_SEND2TRASH:
        try:
            send2trash(target_path)
            q_dest = "Windows Recycle Bin"
        except Exception:
            mode = "folder"

    if mode != "recycle_bin" or not q_dest:
        drv = drive_root(target_path) or str(BASE_DIR)
        q_root = os.path.join(drv, "_SonarrCompanion_Quarantine")
        try:
            os.makedirs(q_root, exist_ok=True)
        except OSError:
            q_root = os.path.join(str(BASE_DIR), "_SonarrCompanion_Quarantine")
            os.makedirs(q_root, exist_ok=True)
        stamp = datetime.datetime.now().strftime("%Y%m%d_%H%M%S")
        base_name = os.path.basename(target_path.rstrip("\\/"))
        q_dest = os.path.join(q_root, f"{stamp}_{uuid.uuid4().hex[:6]}_{base_name}")
        shutil.move(target_path, q_dest)

    qid = uuid.uuid4().hex[:12]
    with DB_LOCK:
        conn = _get_conn()
        try:
            conn.execute(
                "INSERT INTO quarantine_log(id, original_path, quarantine_path, size_bytes, reason, created_at) "
                "VALUES(?, ?, ?, ?, ?, ?)",
                (qid, target_path, q_dest, size_bytes, reason, utc_now_iso()),
            )
            conn.commit()
        finally:
            conn.close()

    return {"id": qid, "original_path": target_path, "quarantine_path": q_dest, "size_bytes": size_bytes}


def _get_sonarr_quarantine_roots() -> List[str]:
    """Return existing _SonarrCompanion_Quarantine root folders across online configured drives and BASE_DIR."""
    cfg = load_config(include_secrets=False)
    candidate_drives: List[str] = []
    seen_keys: Set[str] = set()
    all_cfg_paths = (
        list(cfg.get("library_folders") or [])
        + list(cfg.get("intake_folders") or [])
        + ([cfg["default_staging_folder"]] if cfg.get("default_staging_folder") else [])
    )
    for p in all_cfg_paths:
        drv = drive_root(str(p))
        if drv:
            q_dir = norm_path(os.path.join(drv, "_SonarrCompanion_Quarantine"))
            qk = norm_key(q_dir)
            if qk not in seen_keys:
                seen_keys.add(qk)
                candidate_drives.append(q_dir)
    base_q = norm_path(os.path.join(str(BASE_DIR), "_SonarrCompanion_Quarantine"))
    if norm_key(base_q) not in seen_keys:
        seen_keys.add(norm_key(base_q))
        candidate_drives.append(base_q)
    return [q for q in candidate_drives if os.path.isdir(_win_long_path(q))]


def _is_safe_quarantine_target(path: str) -> bool:
    """Ensure a file/folder deletion target sits strictly inside a _SonarrCompanion_Quarantine directory."""
    if not path or path == "Windows Recycle Bin":
        return False
    norm = norm_path(path)
    parts = [seg.lower() for seg in re.split(r"[\\/]+", norm) if seg]
    if "_sonarrcompanion_quarantine" not in parts:
        return False
    # Never delete the _SonarrCompanion_Quarantine directory itself via item purge
    if parts and parts[-1] == "_sonarrcompanion_quarantine":
        return False
    return True


def _measure_path_bytes(target: str) -> int:
    lp = _win_long_path(target)
    try:
        if os.path.isdir(lp):
            total = 0
            for root, _, files in os.walk(lp):
                for fn in files:
                    try:
                        total += os.path.getsize(os.path.join(root, fn))
                    except OSError:
                        pass
            return total
        return os.path.getsize(lp)
    except OSError:
        return 0


def list_quarantine_items() -> List[Dict[str, Any]]:
    tracked_keys: Set[str] = set()
    items: List[Dict[str, Any]] = []
    with DB_LOCK:
        conn = _get_conn()
        try:
            rows = conn.execute("SELECT * FROM quarantine_log ORDER BY created_at DESC").fetchall()
            for r in rows:
                d = dict(r)
                qp = str(d.get("quarantine_path") or "")
                exists = bool(qp and qp != "Windows Recycle Bin" and os.path.exists(_win_long_path(qp)))
                d["exists_on_disk"] = exists
                if qp and qp != "Windows Recycle Bin":
                    tracked_keys.add(norm_key(qp))
                items.append(d)
        finally:
            conn.close()

    # Discover any untracked orphaned files/folders inside _SonarrCompanion_Quarantine roots
    for q_root in _get_sonarr_quarantine_roots():
        try:
            entries = sorted(os.listdir(_win_long_path(q_root)))
        except OSError:
            continue
        for name in entries:
            full_p = norm_path(os.path.join(q_root, name))
            fk = norm_key(full_p)
            if fk in tracked_keys:
                continue
            # Also skip if any tracked path is inside this folder
            if any(tk.startswith(fk + "\\") for tk in tracked_keys):
                continue
            sz = _measure_path_bytes(full_p)
            try:
                mt = datetime.datetime.fromtimestamp(
                    os.path.getmtime(_win_long_path(full_p)), tz=datetime.timezone.utc
                ).strftime("%Y-%m-%dT%H:%M:%SZ")
            except OSError:
                mt = ""
            items.append(
                {
                    "id": f"disk:{full_p}",
                    "original_path": name,
                    "quarantine_path": full_p,
                    "size_bytes": sz,
                    "reason": "Untracked item in _SonarrCompanion_Quarantine",
                    "created_at": mt,
                    "exists_on_disk": True,
                }
            )
    return items


def get_quarantine_overview() -> Dict[str, Any]:
    items = list_quarantine_items()
    disk_count = sum(1 for it in items if it.get("exists_on_disk"))
    stale_log_count = len(items) - disk_count
    total_bytes = sum(int(it.get("size_bytes") or 0) for it in items if it.get("exists_on_disk"))
    return {
        "items": items,
        "total_count": len(items),
        "disk_count": disk_count,
        "stale_log_count": stale_log_count,
        "total_bytes": total_bytes,
        "quarantine_mode": load_config(include_secrets=False).get("quarantine_mode", "recycle_bin"),
    }


def purge_quarantine_item(qid: str) -> Dict[str, Any]:
    if qid.startswith("disk:"):
        qp = norm_path(qid[5:])
        if not _is_safe_quarantine_target(qp):
            raise ValueError("Refused to delete path outside _SonarrCompanion_Quarantine.")
        lp = _win_long_path(qp)
        freed = _measure_path_bytes(qp) if os.path.exists(lp) else 0
        if os.path.exists(lp):
            if os.path.isdir(lp):
                shutil.rmtree(lp)
            else:
                os.remove(lp)
        return {"purged": qid, "freed_bytes": freed}

    with DB_LOCK:
        conn = _get_conn()
        try:
            row = conn.execute("SELECT * FROM quarantine_log WHERE id=?", (qid,)).fetchone()
            if not row:
                raise ValueError("Quarantine record not found.")
            qp = str(row["quarantine_path"] or "")
            freed = 0
            if qp and qp != "Windows Recycle Bin" and os.path.exists(_win_long_path(qp)):
                if not _is_safe_quarantine_target(qp):
                    raise ValueError("Refused to delete path outside _SonarrCompanion_Quarantine.")
                freed = _measure_path_bytes(qp)
                lp = _win_long_path(qp)
                if os.path.isdir(lp):
                    shutil.rmtree(lp)
                else:
                    os.remove(lp)
            conn.execute("DELETE FROM quarantine_log WHERE id=?", (qid,))
            conn.commit()
            return {"purged": qid, "freed_bytes": freed}
        finally:
            conn.close()


def purge_all_quarantine_items(clean_missing_only: bool = False) -> Dict[str, Any]:
    """Purge all quarantined files & log entries, or clean only Recycle Bin / missing log records."""
    if clean_missing_only:
        removed_ids: List[str] = []
        with DB_LOCK:
            conn = _get_conn()
            try:
                rows = conn.execute("SELECT id, quarantine_path FROM quarantine_log").fetchall()
                for r in rows:
                    qp = str(r["quarantine_path"] or "")
                    if not qp or qp == "Windows Recycle Bin" or not os.path.exists(_win_long_path(qp)):
                        removed_ids.append(str(r["id"]))
                for rid in removed_ids:
                    conn.execute("DELETE FROM quarantine_log WHERE id=?", (rid,))
                conn.commit()
            finally:
                conn.close()
        LOGGER.info("Cleaned %d stale / Recycle Bin record(s) from quarantine_log.", len(removed_ids))
        return {"purged": len(removed_ids), "freed_bytes": 0, "clean_missing_only": True, "failed": []}

    items = list_quarantine_items()
    purged_count = 0
    freed_bytes = 0
    failed: List[str] = []
    for it in items:
        qid = str(it.get("id") or "")
        if not qid:
            continue
        try:
            res = purge_quarantine_item(qid)
            purged_count += 1
            freed_bytes += int(res.get("freed_bytes") or 0)
        except Exception as exc:
            failed.append(f"{it.get('original_path') or qid}: {exc}")
            LOGGER.warning("Failed to purge quarantine item %s: %s", qid, exc)
    LOGGER.info("Purged %d quarantine item(s) (%d bytes freed, %d failed).", purged_count, freed_bytes, len(failed))
    return {"purged": purged_count, "freed_bytes": freed_bytes, "clean_missing_only": False, "failed": failed}


def restore_quarantine_item(qid: str) -> Dict[str, Any]:
    with DB_LOCK:
        conn = _get_conn()
        try:
            row = conn.execute("SELECT * FROM quarantine_log WHERE id=?", (qid,)).fetchone()
            if not row:
                raise ValueError("Quarantine record not found.")
            qp = row["quarantine_path"]
            orig = row["original_path"]
            if not qp or qp == "Windows Recycle Bin" or not os.path.exists(qp):
                raise FileNotFoundError("Item cannot be restored from disk (already purged or in Windows Recycle Bin).")
            os.makedirs(os.path.dirname(orig), exist_ok=True)
            shutil.move(qp, orig)
            conn.execute("DELETE FROM quarantine_log WHERE id=?", (qid,))
            conn.commit()
            return {"restored": orig}
        finally:
            conn.close()


def purge_expired_quarantine_items(days: Optional[int] = None) -> Dict[str, Any]:
    """Purges quarantine_log entries older than N days when quarantine_retention_days > 0."""
    if days is None:
        try:
            days = int(load_config(include_secrets=False).get("quarantine_retention_days") or 0)
        except Exception:
            days = 0
    days = max(0, int(days))
    if days <= 0:
        return {"purged": 0, "retention_days": 0}

    cutoff = datetime.datetime.now(datetime.timezone.utc) - datetime.timedelta(days=days)
    expired_ids: List[str] = []
    with DB_LOCK:
        conn = _get_conn()
        try:
            rows = conn.execute("SELECT id, created_at FROM quarantine_log").fetchall()
        finally:
            conn.close()
    for r in rows:
        raw_ts = str(r["created_at"] or "").strip()
        if not raw_ts:
            continue
        try:
            dt = datetime.datetime.strptime(raw_ts, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=datetime.timezone.utc)
        except ValueError:
            try:
                dt = datetime.datetime.fromisoformat(raw_ts.replace("Z", "+00:00"))
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=datetime.timezone.utc)
            except ValueError:
                continue
        if dt < cutoff:
            expired_ids.append(str(r["id"]))

    purged = 0
    for qid in expired_ids:
        try:
            purge_quarantine_item(qid)
            purged += 1
        except Exception:
            pass
    if purged > 0:
        LOGGER.info("Quarantine retention purged %d expired item(s) older than %d day(s).", purged, days)
    return {"purged": purged, "retention_days": days}


# ---------------------------------------------------------------------------
# Module 4: Torrent Client Seeding Guard & Retry Schedule
# ---------------------------------------------------------------------------

def _http_json(url: str, payload: Optional[Dict[str, Any]] = None, headers: Optional[Dict[str, str]] = None, timeout: float = 10.0, opener=None) -> Tuple[int, Dict[str, str], Any]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req_headers = {"Accept": "application/json", "User-Agent": f"{APP_NAME}/{APP_VERSION}"}
    if data is not None:
        req_headers["Content-Type"] = "application/json"
    if headers:
        req_headers.update(headers)
    req = urllib.request.Request(url, data=data, headers=req_headers, method="POST" if data is not None else "GET")
    open_fn = opener.open if opener is not None else urllib.request.urlopen
    try:
        with open_fn(req, timeout=timeout) as resp:
            raw = resp.read().decode("utf-8", errors="replace")
            return resp.status, dict(resp.headers), (json.loads(raw) if raw else {})
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace") if exc.fp else ""
        return exc.code, dict(exc.headers), body


def get_active_torrent_paths(cfg_override: Optional[Dict[str, Any]] = None) -> Tuple[Set[str], Dict[str, Any]]:
    """Returns normalised set of file/folder paths actively seeding or downloading."""
    cfg = cfg_override if cfg_override is not None else load_config(include_secrets=True)
    client = str(cfg.get("torrent_client") or "none").lower()
    base_url = str(cfg.get("torrent_url") or "").strip().rstrip("/")
    username = str(cfg.get("torrent_username") or "")
    password = str(cfg.get("torrent_password") or "")
    active_paths: Set[str] = set()

    if client == "none" or not base_url:
        return active_paths, {"client": "none", "connected": False, "active_torrents": 0}

    if client == "qbittorrent":
        cj = http.cookiejar.CookieJar()
        opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))
        login_data = urllib.parse.urlencode({"username": username, "password": password}).encode("utf-8")
        req = urllib.request.Request(f"{base_url}/api/v2/auth/login", data=login_data, method="POST")
        with opener.open(req, timeout=10.0) as resp:
            txt = resp.read().decode("utf-8", errors="replace").strip()
            if txt.lower() != "ok.":
                raise RuntimeError(f"qBittorrent authentication failed: {txt}")
        with opener.open(f"{base_url}/api/v2/torrents/info", timeout=15.0) as resp:
            torrents = json.loads(resp.read().decode("utf-8", errors="replace"))
        active_states = {
            "uploading", "stalledup", "forcedup", "queuedup", "checkingup",
            "downloading", "stalleddl", "forceddl", "queueddl", "checkingdl", "metadl", "moving",
        }
        active_count = 0
        for t in torrents:
            st = str(t.get("state") or "").lower()
            if st in active_states:
                active_count += 1
                cp = t.get("content_path") or ""
                sp = t.get("save_path") or ""
                nm = t.get("name") or ""
                if cp:
                    active_paths.add(norm_key(cp))
                if sp and nm:
                    active_paths.add(norm_key(os.path.join(sp, nm)))
        return active_paths, {"client": "qbittorrent", "connected": True, "active_torrents": active_count, "total_torrents": len(torrents)}

    if client == "transmission":
        rpc_url = base_url if base_url.endswith("/transmission/rpc") else f"{base_url}/transmission/rpc"
        headers: Dict[str, str] = {}
        if username or password:
            token = base64.b64encode(f"{username}:{password}".encode("utf-8")).decode("ascii")
            headers["Authorization"] = f"Basic {token}"
        payload = {"method": "torrent-get", "arguments": {"fields": ["name", "downloadDir", "status", "files"]}}
        code, resp_hdrs, body = _http_json(rpc_url, payload=payload, headers=headers)
        if code == 409:
            sid = resp_hdrs.get("X-Transmission-Session-Id") or resp_hdrs.get("x-transmission-session-id")
            if sid:
                headers["X-Transmission-Session-Id"] = sid
                code, _, body = _http_json(rpc_url, payload=payload, headers=headers)
        if code != 200 or not isinstance(body, dict):
            raise RuntimeError(f"Transmission RPC error (HTTP {code})")
        torrents = (body.get("arguments") or {}).get("torrents") or []
        active_count = 0
        for t in torrents:
            # status 0 = stopped; 1..6 = checking/downloading/seeding
            if int(t.get("status") or 0) > 0:
                active_count += 1
                ddir = str(t.get("downloadDir") or "")
                for f in (t.get("files") or []):
                    fn = f.get("name")
                    if ddir and fn:
                        active_paths.add(norm_key(os.path.join(ddir, fn)))
                if ddir and t.get("name"):
                    active_paths.add(norm_key(os.path.join(ddir, t["name"])))
        return active_paths, {"client": "transmission", "connected": True, "active_torrents": active_count, "total_torrents": len(torrents)}

    if client == "deluge":
        json_url = base_url if base_url.endswith("/json") else f"{base_url}/json"
        cj = http.cookiejar.CookieJar()
        opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))
        code, _, res = _http_json(json_url, payload={"id": 1, "method": "auth.login", "params": [password]}, opener=opener)
        if code != 200 or not isinstance(res, dict) or not res.get("result"):
            raise RuntimeError("Deluge Web JSON-RPC authentication failed.")
        code, _, res = _http_json(
            json_url,
            payload={"id": 2, "method": "core.get_torrents_status", "params": [{}, ["name", "save_path", "state", "files"]]},
            opener=opener,
        )
        if code != 200 or not isinstance(res, dict):
            raise RuntimeError(f"Deluge RPC query failed (HTTP {code}).")
        torrents = res.get("result") or {}
        active_count = 0
        for _, t in torrents.items():
            state = str(t.get("state") or "").lower()
            if state in {"seeding", "downloading", "checking", "queued", "moving"}:
                active_count += 1
                sp = str(t.get("save_path") or "")
                if sp and t.get("name"):
                    active_paths.add(norm_key(os.path.join(sp, t["name"])))
                for f in (t.get("files") or []):
                    fp = f.get("path")
                    if sp and fp:
                        active_paths.add(norm_key(os.path.join(sp, fp)))
        return active_paths, {"client": "deluge", "connected": True, "active_torrents": active_count, "total_torrents": len(torrents)}

    raise ValueError(f"Unsupported torrent client: {client}")


def is_path_seeding(path: str, active_torrent_paths: Set[str]) -> bool:
    if not active_torrent_paths or not path:
        return False
    pk = norm_key(path)
    if pk in active_torrent_paths:
        return True
    for tp in active_torrent_paths:
        if pk.startswith(tp + "\\") or pk.startswith(tp + "/") or tp.startswith(pk + "\\") or tp.startswith(pk + "/"):
            return True
    return False


def enqueue_retry_move(job_type: str, label: str, payload: Dict[str, Any], reason: str) -> str:
    rid = uuid.uuid4().hex[:12]
    next_ts = time.time() + RETRY_DUE_INTERVAL
    with DB_LOCK:
        conn = _get_conn()
        try:
            conn.execute(
                "INSERT INTO retry_move_queue(id, job_type, label, payload_json, reason, attempts, next_retry_at, created_at, last_error) "
                "VALUES(?, ?, ?, ?, ?, 0, ?, ?, '')",
                (rid, job_type, label, json.dumps(payload), reason, next_ts, utc_now_iso()),
            )
            conn.commit()
        finally:
            conn.close()
    return rid


def list_retry_queue() -> List[Dict[str, Any]]:
    with DB_LOCK:
        conn = _get_conn()
        try:
            rows = conn.execute("SELECT * FROM retry_move_queue ORDER BY created_at ASC").fetchall()
            out = []
            for r in rows:
                d = dict(r)
                try:
                    d["payload"] = json.loads(d.pop("payload_json") or "{}")
                except Exception:
                    d["payload"] = {}
                out.append(d)
            return out
        finally:
            conn.close()


def cancel_retry_item(rid: str) -> bool:
    with DB_LOCK:
        conn = _get_conn()
        try:
            cur = conn.execute("DELETE FROM retry_move_queue WHERE id=?", (rid,))
            conn.commit()
            return cur.rowcount > 0
        finally:
            conn.close()


def execute_retry_item(rid: str) -> Dict[str, Any]:
    with DB_LOCK:
        conn = _get_conn()
        try:
            row = conn.execute("SELECT * FROM retry_move_queue WHERE id=?", (rid,)).fetchone()
            if not row:
                raise ValueError("Retry item not found.")
            item = dict(row)
        finally:
            conn.close()

    payload = json.loads(item["payload_json"])
    job_type = item["job_type"]
    label = item["label"]

    try:
        active_torrents, _ = get_active_torrent_paths()
    except Exception:
        active_torrents = set()

    # Check if still seeding or locked
    check_paths = []
    if job_type == "duplicate_swap":
        check_paths = [payload.get("winner_path", "")] + list(payload.get("loser_paths") or [])
    elif job_type == "intake_route":
        check_paths = list(payload.get("source_files") or [])

    still_blocked = []
    for p in check_paths:
        if p and os.path.exists(p):
            if is_path_seeding(p, active_torrents):
                still_blocked.append(f"SEEDING: {os.path.basename(p)}")
            elif is_file_locked(p):
                still_blocked.append(f"LOCKED: {os.path.basename(p)}")

    if still_blocked:
        with DB_LOCK:
            conn = _get_conn()
            try:
                conn.execute(
                    "UPDATE retry_move_queue SET attempts=attempts+1, next_retry_at=?, last_error=? WHERE id=?",
                    (time.time() + RETRY_DUE_INTERVAL, "; ".join(still_blocked[:3]), rid),
                )
                conn.commit()
            finally:
                conn.close()
        return {"executed": False, "reason": "; ".join(still_blocked[:3])}

    # Clear of locks/seeding -> remove from retry queue and submit job
    cancel_retry_item(rid)
    if job_type == "duplicate_swap":
        jid = submit_job("duplicate_swap", f"[Retry] {label}", lambda j: _run_duplicate_swap(j, payload), payload)
        return {"executed": True, "job_id": jid}
    if job_type == "intake_route":
        jid = submit_job("intake_route", f"[Retry] {label}", lambda j: _run_intake_route(j, payload), payload)
        return {"executed": True, "job_id": jid}
    return {"executed": False, "reason": f"Unknown job type: {job_type}"}


def _retry_worker_loop() -> None:
    while not _SHUTDOWN_EVENT.is_set():
        _SHUTDOWN_EVENT.wait(RETRY_POLL_INTERVAL)
        if _SHUTDOWN_EVENT.is_set():
            break
        now = time.time()
        try:
            items = list_retry_queue()
            for item in items:
                if float(item.get("next_retry_at") or 0) <= now:
                    try:
                        execute_retry_item(item["id"])
                    except Exception:
                        pass
        except Exception:
            pass
        try:
            cfg = load_config(include_secrets=False)
            if cfg.get("job_hung_auto_purge", True):
                purge_hung_jobs()
            if int(cfg.get("quarantine_retention_days") or 0) > 0:
                purge_expired_quarantine_items(int(cfg.get("quarantine_retention_days") or 0))
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Module 9: Non-Blocking In-App Folder & Drive Browser
# ---------------------------------------------------------------------------

def _probe_single_drive(letter: str) -> Optional[Dict[str, Any]]:
    root = f"{letter}:\\"
    try:
        usage = shutil.disk_usage(root)
        return {
            "path": root,
            "letter": letter,
            "online": True,
            "total_gb": round(usage.total / (1024 ** 3), 2),
            "free_gb": round(usage.free / (1024 ** 3), 2),
            "used_gb": round(usage.used / (1024 ** 3), 2),
            "used_pct": round((usage.used / usage.total) * 100, 1) if usage.total else 0.0,
        }
    except OSError:
        return None


def list_system_drives(force_refresh: bool = False) -> List[Dict[str, Any]]:
    now = time.monotonic()
    with DRIVE_CACHE_LOCK:
        if not force_refresh and (now - _DRIVE_CACHE["ts"]) < DRIVE_CACHE_TTL and _DRIVE_CACHE["drives"]:
            return list(_DRIVE_CACHE["drives"])

    candidates: List[str] = []
    if os.name == "nt":
        k32 = ctypes.windll.kernel32
        mask = k32.GetLogicalDrives()
        for idx in range(26):
            if mask & (1 << idx):
                letter = chr(ord("A") + idx)
                # 0=UNKNOWN, 1=NO_ROOT_DIR, 2=REMOVABLE, 3=FIXED, 4=REMOTE, 5=CDROM, 6=RAMDISK
                dtype = k32.GetDriveTypeW(f"{letter}:\\")
                if dtype in {2, 3, 4, 6}:
                    candidates.append(letter)
    else:
        candidates = []

    drives: List[Dict[str, Any]] = []
    if candidates:
        pool = concurrent.futures.ThreadPoolExecutor(max_workers=min(len(candidates), 12))
        futures = {pool.submit(_probe_single_drive, ltr): ltr for ltr in candidates}
        done, _ = concurrent.futures.wait(futures.keys(), timeout=DRIVE_PROBE_TIMEOUT)
        for fut in done:
            try:
                res = fut.result(timeout=0)
                if res:
                    drives.append(res)
            except Exception:
                pass
        pool.shutdown(wait=False, cancel_futures=True)
        drives.sort(key=lambda d: d["letter"])

    with DRIVE_CACHE_LOCK:
        _DRIVE_CACHE["ts"] = time.monotonic()
        _DRIVE_CACHE["drives"] = drives
    return list(drives)


def browse_directory(path: str = "") -> Dict[str, Any]:
    if not path or not path.strip():
        return {"current_path": "", "parent_path": "", "drives": list_system_drives(), "entries": []}
    target = norm_path(path)
    if not os.path.isdir(target):
        raise FileNotFoundError(f"Directory does not exist or is offline: {target}")
    entries: List[Dict[str, Any]] = []
    try:
        with os.scandir(target) as it:
            for entry in it:
                try:
                    if entry.is_dir(follow_symlinks=False):
                        entries.append({"name": entry.name, "path": norm_path(entry.path), "is_dir": True})
                except OSError:
                    continue
    except OSError as exc:
        raise OSError(f"Cannot read directory {target}: {exc}") from exc
    entries.sort(key=lambda e: e["name"].lower())
    parent = os.path.dirname(target.rstrip("\\/"))
    if parent == target or len(target) <= 3:
        parent = ""
    return {
        "current_path": target,
        "parent_path": parent,
        "drives": list_system_drives(),
        "entries": entries,
    }


def browse_mkdir(parent_path: str, folder_name: str) -> Dict[str, Any]:
    clean = sanitise_filename(folder_name)
    if not clean:
        raise ValueError("Folder name cannot be empty.")
    target = norm_path(os.path.join(norm_path(parent_path), clean))
    os.makedirs(target, exist_ok=True)
    return {"created_path": target}


# ---------------------------------------------------------------------------
# Module 7: Drives & Folders Overview + Missing-on-Online-Drive Detection
# ---------------------------------------------------------------------------

def _get_missing_ignores() -> Dict[str, str]:
    with DB_LOCK:
        conn = _get_conn()
        try:
            return {r["path_key"]: r["original_path"] for r in conn.execute("SELECT path_key, original_path FROM missing_folder_ignores").fetchall()}
        finally:
            conn.close()


def get_drives_overview() -> Dict[str, Any]:
    cfg = load_config(include_secrets=False)
    ignored_keys = {norm_key(p) for p in (cfg.get("ignored_folders") or [])}
    missing_ignores = _get_missing_ignores()
    online_drives = {d["letter"]: d for d in list_system_drives()}

    def _inspect_folder(p: str, role: str) -> Dict[str, Any]:
        np = norm_path(p)
        nk = norm_key(np)
        drv = os.path.splitdrive(np)[0].rstrip(":").upper()
        drive_info = online_drives.get(drv)
        drive_online = bool(drive_info)
        exists = os.path.isdir(np) if drive_online else False
        return {
            "path": np,
            "role": role,
            "ignored": nk in ignored_keys,
            "drive_letter": drv,
            "drive_online": drive_online,
            "exists": exists,
            "missing_on_online_drive": drive_online and not exists and (nk not in missing_ignores),
            "missing_ignored": nk in missing_ignores,
            "total_gb": drive_info["total_gb"] if drive_info else 0,
            "free_gb": drive_info["free_gb"] if drive_info else 0,
            "used_gb": drive_info["used_gb"] if drive_info else 0,
            "used_pct": drive_info["used_pct"] if drive_info else 0,
        }

    library = [_inspect_folder(p, "library") for p in (cfg.get("library_folders") or [])]
    intake = [_inspect_folder(p, "intake") for p in (cfg.get("intake_folders") or [])]
    missing_prompts = [f for f in (library + intake) if f["missing_on_online_drive"]]
    missing_ignored_list = [{"path_key": k, "path": v} for k, v in missing_ignores.items()]

    return {
        "library_folders": library,
        "intake_folders": intake,
        "missing_prompts": missing_prompts,
        "missing_ignored": missing_ignored_list,
        "drives": list(online_drives.values()),
    }


# ---------------------------------------------------------------------------
# Modules 2, 3 & 8: Unified Multi-Drive Scan (Duplicates, Stranded, Empty)
# ---------------------------------------------------------------------------

def _prune_empty_ancestors(start_dir: str, stop_roots: Set[str]) -> List[str]:
    removed: List[str] = []
    cur = norm_path(start_dir)
    for _ in range(4):
        ck = norm_key(cur)
        if not cur or ck in stop_roots or len(cur) <= 3:
            break
        if not os.path.isdir(cur):
            break
        try:
            items = list(os.scandir(cur))
        except OSError:
            break
        if len(items) == 0:
            try:
                os.rmdir(cur)
                removed.append(cur)
                cur = norm_path(os.path.dirname(cur))
            except OSError:
                break
        else:
            break
    return removed


def _auto_purge_empty_intake_subfolders(intake_folders: List[str], active_torrents: Set[str]) -> List[str]:
    """Automatically quarantine leftovers and purge intake subfolders containing zero non-sample video files."""
    purged: List[str] = []
    seen_roots: Set[str] = set()
    for inf in intake_folders:
        inf_key = norm_key(inf)
        if inf_key in seen_roots or not os.path.isdir(inf):
            continue
        seen_roots.add(inf_key)
        try:
            children = [
                e for e in os.scandir(inf)
                if e.is_dir(follow_symlinks=False) and e.name.lower() != "_sonarrcompanion_quarantine"
            ]
        except OSError:
            continue
        for child in children:
            cpath = norm_path(child.path)
            if not os.path.isdir(cpath) or is_path_seeding(cpath, active_torrents):
                continue
            has_video = False
            blocked = False
            leftover_files: List[str] = []
            for root, _, fns in os.walk(cpath):
                for fn in fns:
                    fp = norm_path(os.path.join(root, fn))
                    if is_active_transfer(fp) or is_path_seeding(fp, active_torrents):
                        blocked = True
                        break
                    ext = os.path.splitext(fn)[1].lower()
                    if ext in VIDEO_EXTENSIONS and not is_sample_video_file(fp):
                        has_video = True
                        break
                    leftover_files.append(fp)
                if has_video or blocked:
                    break
            if has_video or blocked:
                continue
            # Only probe file locks once confirmed zero videos exist
            if any(is_file_locked(fp) for fp in leftover_files):
                continue
            for fp in leftover_files:
                try:
                    quarantine_path(fp, reason=f"Leftover file in auto-purged empty intake folder: {child.name}")
                except Exception:
                    pass
            if not os.path.exists(cpath):
                continue
            try:
                shutil.rmtree(cpath)
                purged.append(cpath)
                LOGGER.info("Auto-purged empty/no-video intake folder: %s", cpath)
            except FileNotFoundError:
                continue
            except OSError as exc:
                LOGGER.warning("Could not remove empty intake folder %s: %s", cpath, exc)
    return purged


def _expected_sonarr_season_folders(series_obj: Dict[str, Any]) -> Tuple[Set[str], List[str]]:
    """Return (lowercase_set, display_list) of season folder names expected by Sonarr for this series."""
    seasons = series_obj.get("seasons") or []
    expected_display: List[str] = []
    expected_lower: Set[str] = set()
    for s in seasons:
        snum = s.get("seasonNumber")
        if snum is None:
            continue
        fname = format_season_folder(int(snum))
        if fname.lower() not in expected_lower:
            expected_lower.add(fname.lower())
            expected_display.append(fname)
    if not expected_display:
        # Fallback if Sonarr series object had no seasons array
        f1 = format_season_folder(1)
        expected_display.append(f1)
        expected_lower.add(f1.lower())
    return expected_lower, expected_display


def run_full_scan(job_id: Optional[str] = None) -> Dict[str, Any]:
    cfg = load_config(include_secrets=True)
    ignored_keys = {norm_key(p) for p in (cfg.get("ignored_folders") or [])}
    lib_folders = [norm_path(p) for p in (cfg.get("library_folders") or []) if norm_key(p) not in ignored_keys]
    intake_folders = [norm_path(p) for p in (cfg.get("intake_folders") or []) if norm_key(p) not in ignored_keys]
    staging_folder = norm_path(cfg.get("default_staging_folder") or "")
    min_ep_bytes = int(cfg.get("min_episode_mb") or 45) * 1024 * 1024

    try:
        active_torrents, _ = get_active_torrent_paths(cfg)
    except Exception:
        active_torrents = set()

    # Pre-build O(1) Sonarr series lookup maps
    series_list = _SONARR_CACHE.get("series") or []
    series_by_id: Dict[int, Dict[str, Any]] = {}
    series_by_path: Dict[str, Dict[str, Any]] = {}
    series_by_norm_title: Dict[str, List[Dict[str, Any]]] = {}
    for s in series_list:
        if s.get("id") is not None:
            series_by_id[int(s["id"])] = s
        sp = norm_key(str(s.get("path") or ""))
        if sp:
            series_by_path[sp] = s
        sn = normalise_title(str(s.get("title") or ""))
        if sn:
            series_by_norm_title.setdefault(sn, []).append(s)
        for alt in (s.get("alternateTitles") or []):
            an = normalise_title(str(alt.get("title") or ""))
            if an:
                series_by_norm_title.setdefault(an, []).append(s)

    def _fast_match_series(file_path: str, ep_meta: Dict[str, Any], series_dir_key: str = "") -> Optional[Dict[str, Any]]:
        if series_dir_key and series_dir_key in series_by_path:
            return series_by_path[series_dir_key]
        # Walk up 2 ancestor directories for O(1) path hit
        parent = os.path.dirname(file_path)
        for _ in range(3):
            pk = norm_key(parent)
            if pk in series_by_path:
                return series_by_path[pk]
            nxt = os.path.dirname(parent)
            if nxt == parent:
                break
            parent = nxt
        target_norm = ep_meta.get("series_title_norm") or ""
        cands = series_by_norm_title.get(target_norm)
        if not cands:
            return None
        if len(cands) == 1:
            return cands[0]
        if ep_meta.get("year"):
            for c in cands:
                if c.get("year") == ep_meta["year"]:
                    return c
        return cands[0]

    episode_groups: Dict[str, List[Dict[str, Any]]] = {}
    stranded_items: List[Dict[str, Any]] = []
    unimported_series: List[Dict[str, Any]] = []
    empty_folders: List[Dict[str, Any]] = []
    stale_season_folders: List[Dict[str, Any]] = []
    malformed_episodes: List[Dict[str, Any]] = []
    video_count = 0

    def _scan_root(root_dir: str, role: str) -> None:
        nonlocal video_count
        if not os.path.isdir(root_dir):
            return
        # Fast os.scandir traversal (caches stat sizes on Windows; zero MediaInfo/lock I/O here)
        stack = [root_dir]
        while stack:
            if job_id:
                check_job_cancelled(job_id)
            cur_dir = stack.pop()
            try:
                with os.scandir(cur_dir) as it:
                    for entry in it:
                        try:
                            if entry.is_dir(follow_symlinks=False):
                                if entry.name.lower() != "_sonarrcompanion_quarantine":
                                    stack.append(entry.path)
                                continue
                            ext = os.path.splitext(entry.name)[1].lower()
                            if ext not in VIDEO_EXTENSIONS:
                                continue
                            full_path = norm_path(entry.path)
                            if is_active_transfer(full_path):
                                continue
                            sz = entry.stat(follow_symlinks=False).st_size
                            if is_sample_video_file(full_path, sz):
                                continue
                            video_count += 1
                            ep_meta = parse_episode_metadata(full_path)
                            matched_series = _fast_match_series(full_path, ep_meta)
                            if matched_series:
                                group_key = f"tvdb:{matched_series.get('tvdbId') or matched_series.get('id')}|{ep_meta['key']}"
                                display_series = matched_series.get("title") or ep_meta["series_title"]
                                series_id = matched_series.get("id")
                                series_path = norm_path(str(matched_series.get("path") or ""))
                            else:
                                group_key = f"local:{ep_meta['series_title_norm']}|{ep_meta['key']}"
                                display_series = ep_meta["series_title"]
                                series_id = None
                                series_path = ""
                            episode_groups.setdefault(group_key, []).append(
                                {
                                    "path": full_path,
                                    "filename": entry.name,
                                    "root": root_dir,
                                    "role": role,
                                    "size_bytes": sz,
                                    "ep_meta": ep_meta,
                                    "quality": None,
                                    "series_id": series_id,
                                    "series_title": display_series,
                                    "series_path": series_path,
                                    "seeding": False,
                                    "locked": False,
                                }
                            )
                        except OSError:
                            continue
            except OSError:
                continue

    if job_id:
        update_job(job_id, progress=15, message="Scanning library & intake directories...")
    for lf in lib_folders:
        _scan_root(lf, "library")
    for inf in intake_folders:
        _scan_root(inf, "intake")
    if staging_folder and norm_key(staging_folder) not in {norm_key(p) for p in lib_folders + intake_folders}:
        _scan_root(staging_folder, "staging")

    # 1. Build Duplicate Groups (lazy MediaInfo + lock/seeding check ONLY on actual duplicates!)
    if job_id:
        check_job_cancelled(job_id)
        update_job(job_id, progress=45, message=f"Analysing duplicates across {video_count} video(s)...")
    use_qp_scoring = bool(cfg.get("use_sonarr_quality_profiles", True))
    qp_by_id: Dict[int, Dict[str, Any]] = {
        int(p["id"]): p for p in (_SONARR_CACHE.get("quality_profiles") or []) if isinstance(p, dict) and p.get("id") is not None
    }
    cached_cfs: List[Dict[str, Any]] = list(_SONARR_CACHE.get("custom_formats") or [])

    duplicates: List[Dict[str, Any]] = []
    duplicate_paths: Set[str] = set()
    for gkey, items in episode_groups.items():
        if len(items) < 2:
            continue
        if job_id:
            check_job_cancelled(job_id)

        group_series_id = next((it["series_id"] for it in items if it.get("series_id") is not None), None)
        group_series_obj = series_by_id.get(int(group_series_id)) if group_series_id is not None else None
        assigned_qp = None
        if use_qp_scoring and group_series_obj and group_series_obj.get("qualityProfileId") is not None:
            assigned_qp = qp_by_id.get(int(group_series_obj["qualityProfileId"]))

        for it in items:
            it["quality"] = inspect_video_quality(it["path"], use_mediainfo=True, size_bytes=it["size_bytes"])
            it["seeding"] = is_path_seeding(it["path"], active_torrents)
            it["locked"] = is_file_locked(it["path"])
            it["profile_eval"] = (
                evaluate_sonarr_profile_and_cfs(it["path"], it["quality"], it["size_bytes"], assigned_qp, cached_cfs)
                if assigned_qp is not None
                else None
            )

        if assigned_qp is not None:
            ranked = sorted(
                items,
                key=lambda x: (
                    1 if (x["profile_eval"] and x["profile_eval"]["allowed"]) else 0,
                    int(x["profile_eval"]["rank_index"]) if x["profile_eval"] else -1,
                    1 if (x["profile_eval"] and x["profile_eval"]["meets_min_format_score"]) else 0,
                    int(x["profile_eval"]["total_cf_score"]) if x["profile_eval"] else 0,
                    1 if x["role"] == "library" else 0,
                    int(x["quality"]["score"]),
                    int(x["size_bytes"]),
                ),
                reverse=True,
            )
        else:
            # Graceful fallback to built-in quality scorer
            ranked = sorted(
                items,
                key=lambda x: (x["quality"]["score"], 1 if x["role"] == "library" else 0, x["size_bytes"]),
                reverse=True,
            )
        winner = ranked[0]
        losers = ranked[1:]
        for it in ranked:
            duplicate_paths.add(norm_key(it["path"]))

        # Compute target destination path
        target_series_path = winner["series_path"]
        series_obj = series_by_id.get(int(winner["series_id"])) if winner["series_id"] is not None else None
        ext = os.path.splitext(winner["path"])[1].lower()
        target_name = format_sonarr_episode_name(series_obj, winner["ep_meta"], winner["quality"]["quality_label"], ext)
        if target_series_path and norm_key(os.path.dirname(target_series_path)) not in ignored_keys:
            season_dir = format_season_folder(winner["ep_meta"].get("season"))
            target_path = norm_path(os.path.join(target_series_path, season_dir, target_name))
        else:
            target_path = norm_path(os.path.join(os.path.dirname(winner["path"]), target_name))

        duplicates.append(
            {
                "id": uuid.uuid5(uuid.NAMESPACE_DNS, gkey).hex[:12],
                "group_key": gkey,
                "series_id": winner["series_id"],
                "series_title": winner["series_title"],
                "episode_key": winner["ep_meta"]["key"],
                "quality_profile_name": assigned_qp.get("name", "") if assigned_qp else "",
                "scoring_mode": "sonarr_profile" if assigned_qp else "builtin",
                "winner": winner,
                "losers": losers,
                "target_path": target_path,
                "any_seeding": any(x["seeding"] for x in ranked),
                "any_locked": any(x["locked"] for x in ranked),
            }
        )
    duplicates.sort(key=lambda d: (d["series_title"].lower(), d["episode_key"]))

    # 2. Build Stranded Intake Items (single episodes & season packs)
    if job_id:
        check_job_cancelled(job_id)
        update_job(job_id, progress=65, message="Triaging stranded intake items...")
    active_intake_ignores = list_intake_ignores()
    intake_buckets: Dict[str, List[Dict[str, Any]]] = {}
    for items in episode_groups.values():
        for it in items:
            if it["role"] != "intake":
                continue
            if norm_key(it["path"]) in duplicate_paths:
                continue
            if it["size_bytes"] < min_ep_bytes:
                continue
            if _is_intake_item_ignored(it.get("ep_meta") or {}, it.get("series_title") or "", active_intake_ignores):
                continue
            if it["quality"] is None:
                it["quality"] = inspect_video_quality(it["path"], use_mediainfo=False, size_bytes=it["size_bytes"])
            it["seeding"] = is_path_seeding(it["path"], active_torrents)
            it["locked"] = is_file_locked(it["path"])
            parent_dir = norm_path(os.path.dirname(it["path"]))
            # Group files inside the same subfolder of intake as a Season Pack if > 1 video
            is_top_level = norm_key(parent_dir) == norm_key(it["root"])
            bucket_key = norm_key(it["path"]) if is_top_level else norm_key(parent_dir)
            intake_buckets.setdefault(bucket_key, []).append(it)

    intake_root_keys = {norm_key(p) for p in intake_folders if p}
    lib_root_keys = {norm_key(p) for p in lib_folders if p}
    staging_is_intake = bool(staging_folder) and (
        norm_key(staging_folder) in intake_root_keys
        or any(norm_key(staging_folder).startswith(ik + "\\") for ik in intake_root_keys)
    )
    available_dest_roots: List[str] = [norm_path(p) for p in lib_folders if p]
    if staging_folder and not staging_is_intake and norm_key(staging_folder) not in lib_root_keys:
        available_dest_roots.append(staging_folder)

    for bkey, files in intake_buckets.items():
        first = files[0]
        is_pack = len(files) > 1
        total_bytes = sum(f["size_bytes"] for f in files)
        series_id = first["series_id"]
        series_path = first["series_path"]
        clean_title, clean_year = clean_series_folder_title(first["series_title"])
        suggested_year = clean_year or first["ep_meta"].get("year")
        # Check if series root is ignored
        dest_root_ignored = any(
            norm_key(series_path).startswith(ik + "\\") or norm_key(series_path) == ik
            for ik in ignored_keys
        ) if series_path else False

        if series_path and not dest_root_ignored:
            dest_series_dir = series_path
            route_mode = "sonarr_series"
        elif staging_folder and not staging_is_intake:
            yr = f" ({clean_year})" if clean_year else ""
            dest_series_dir = norm_path(os.path.join(staging_folder, sanitise_filename(f"{clean_title}{yr}")))
            route_mode = "staging"
        elif available_dest_roots:
            yr = f" ({clean_year})" if clean_year else ""
            dest_series_dir = norm_path(os.path.join(available_dest_roots[0], sanitise_filename(f"{clean_title}{yr}")))
            route_mode = "library_pick"
        else:
            dest_series_dir = ""
            route_mode = "unconfigured"

        stranded_items.append(
            {
                "id": uuid.uuid5(uuid.NAMESPACE_DNS, bkey).hex[:12],
                "kind": "season_pack" if is_pack else "episode",
                "title": first["series_title"],
                "clean_title": clean_title,
                "suggested_year": suggested_year,
                "episode_summary": f"{len(files)} episodes" if is_pack else first["ep_meta"]["key"],
                "series_id": series_id,
                "source_dir": norm_path(os.path.dirname(first["path"])),
                "intake_root": first["root"],
                "files": files,
                "total_bytes": total_bytes,
                "dest_series_dir": dest_series_dir,
                "available_roots": list(available_dest_roots),
                "route_mode": route_mode,
                "any_seeding": any(f["seeding"] for f in files),
                "any_locked": any(f["locked"] for f in files),
            }
        )
    stranded_items.sort(key=lambda s: s["title"].lower())

    # 3. Empty / No-Video Series & Season Folder Detection, Unimported Root Series, Redundant Season & Malformed Episode Audit
    _re_season_like = re.compile(r"^(?:season[\s._-]*\d+|s\d{1,3}|specials?)(?:\b|[\s._(\[-])", re.IGNORECASE)
    inspect_roots: List[str] = list(lib_folders)
    if staging_folder and not staging_is_intake and norm_key(staging_folder) not in lib_root_keys:
        inspect_roots.append(staging_folder)

    for lf in inspect_roots:
        if not os.path.isdir(lf):
            continue
        try:
            children = [e for e in os.scandir(lf) if e.is_dir(follow_symlinks=False) and e.name.lower() != "_sonarrcompanion_quarantine"]
        except OSError:
            continue
        for child in children:
            cpath = norm_path(child.path)
            ckey = norm_key(cpath)
            series_obj = series_by_path.get(ckey)
            is_tracked_series = series_obj is not None
            expected_lower: Set[str] = set()
            expected_display: List[str] = []
            real_season_ep_paths: Dict[str, str] = {}
            if is_tracked_series and series_obj is not None:
                expected_lower, expected_display = _expected_sonarr_season_folders(series_obj)
            else:
                # For untracked folders, still derive Sonarr's canonical season folder naming for seasons 0..50
                for snum in range(0, 51):
                    sf = format_season_folder(snum)
                    expected_lower.add(sf.lower())
                    if snum <= 3:
                        expected_display.append(sf)
            expected_hint = ", ".join(expected_display[:5]) + ("..." if len(expected_display) > 5 else "")

            # Pre-index episode keys & paths already present directly inside canonical Sonarr season folders
            try:
                for sub_entry in os.scandir(cpath):
                    if sub_entry.is_dir(follow_symlinks=False) and sub_entry.name.lower() in expected_lower:
                        for f_entry in os.scandir(sub_entry.path):
                            if f_entry.is_file(follow_symlinks=False):
                                rfp = norm_path(f_entry.path)
                                if os.path.splitext(f_entry.name)[1].lower() in VIDEO_EXTENSIONS and not is_sample_video_file(rfp):
                                    ep_k = parse_episode_metadata(rfp)["key"]
                                    real_season_ep_paths.setdefault(ep_k, rfp)
            except OSError:
                pass

            has_video = False
            child_video_paths: List[str] = []
            child_video_bytes = 0
            leftover_files: List[str] = []
            season_empty: List[Dict[str, Any]] = []
            loose_root_videos: List[str] = []
            stale_claimed_paths: Set[str] = set()

            for root, _, fns in os.walk(cpath):
                dir_has_video = False
                dir_leftovers: List[str] = []
                is_series_root_dir = norm_key(root) == ckey
                for fn in fns:
                    fp = norm_path(os.path.join(root, fn))
                    ext = os.path.splitext(fn)[1].lower()
                    if ext in VIDEO_EXTENSIONS and not is_sample_video_file(fp):
                        has_video = True
                        dir_has_video = True
                        child_video_paths.append(fp)
                        if is_series_root_dir:
                            loose_root_videos.append(fp)
                        try:
                            child_video_bytes += os.path.getsize(_win_long_path(fp))
                        except OSError:
                            pass
                    else:
                        leftover_files.append(fp)
                        dir_leftovers.append(fp)

                # Inspect immediate subfolders of the series folder
                if not is_series_root_dir and norm_key(os.path.dirname(root)) == ckey:
                    sub_name = os.path.basename(root)
                    sub_vid_count = 0
                    sub_leftover_count = 0
                    for sroot, _, sfns in os.walk(root):
                        for sfn in sfns:
                            sfp = norm_path(os.path.join(sroot, sfn))
                            if os.path.splitext(sfn)[1].lower() in VIDEO_EXTENSIONS and not is_sample_video_file(sfp):
                                sub_vid_count += 1
                            else:
                                sub_leftover_count += 1

                    # Flag any non-canonical subfolder inside a tracked series, OR any season-like redundant folder (e.g. S01 vs Season 01)
                    is_stale_name = (
                        (is_tracked_series and (sub_name.lower() not in expected_lower))
                        or ((not is_tracked_series) and bool(_re_season_like.match(sub_name)) and (sub_name.lower() not in expected_lower))
                    )

                    if sub_vid_count == 0:
                        if is_stale_name:
                            season_empty.append(
                                {
                                    "id": uuid.uuid5(uuid.NAMESPACE_DNS, norm_key(root)).hex[:12],
                                    "path": norm_path(root),
                                    "name": f"{child.name}\\{sub_name}",
                                    "scope": "season",
                                    "sonarr_tracked": False,
                                    "stale_season": True,
                                    "badge": "STALE SEASON (NO VIDEO)",
                                    "detail": f"Does not match Sonarr season naming (expected: {expected_hint})",
                                    "leftover_count": sub_leftover_count,
                                }
                            )
                        else:
                            season_empty.append(
                                {
                                    "id": uuid.uuid5(uuid.NAMESPACE_DNS, norm_key(root)).hex[:12],
                                    "path": norm_path(root),
                                    "name": f"{child.name}\\{sub_name}",
                                    "scope": "season",
                                    "sonarr_tracked": is_tracked_series,
                                    "stale_season": False,
                                    "badge": "SONARR TRACKED" if is_tracked_series else "ORPHANED (NO VIDEO)",
                                    "detail": "",
                                    "leftover_count": sub_leftover_count,
                                }
                            )
                    elif is_stale_name:
                        missing_eps: List[Dict[str, Any]] = []
                        dup_eps: List[Dict[str, Any]] = []
                        for sroot, _, sfns in os.walk(root):
                            for sfn in sfns:
                                sfp = norm_path(os.path.join(sroot, sfn))
                                ext = os.path.splitext(sfn)[1].lower()
                                if ext not in VIDEO_EXTENSIONS or is_sample_video_file(sfp):
                                    continue
                                stale_claimed_paths.add(norm_key(sfp))
                                ep_meta = parse_episode_metadata(sfp)
                                qual = inspect_video_quality(sfp, use_mediainfo=False)
                                t_season = format_season_folder(ep_meta.get("season"))
                                t_season_dir = norm_path(os.path.join(cpath, t_season))
                                t_name = format_sonarr_episode_name(series_obj, ep_meta, qual["quality_label"], ext, max_dir_len=len(t_season_dir))
                                t_path = norm_path(os.path.join(t_season_dir, t_name))
                                try:
                                    sz = os.path.getsize(_win_long_path(sfp))
                                except OSError:
                                    sz = 0
                                ep_entry = {
                                    "src_path": sfp,
                                    "filename": sfn,
                                    "episode_key": ep_meta["key"],
                                    "target_season": t_season,
                                    "target_path": t_path,
                                    "size_bytes": sz,
                                    "quality_label": qual["quality_label"],
                                }
                                if ep_meta["key"] in real_season_ep_paths:
                                    ep_entry["existing_path"] = real_season_ep_paths[ep_meta["key"]]
                                    dup_eps.append(ep_entry)
                                else:
                                    missing_eps.append(ep_entry)
                        stale_season_folders.append(
                            {
                                "id": uuid.uuid5(uuid.NAMESPACE_DNS, norm_key(root)).hex[:12],
                                "path": norm_path(root),
                                "name": f"{child.name}\\{sub_name}",
                                "kind": "redundant_season",
                                "prune_dir": True,
                                "series_id": (series_obj or {}).get("id"),
                                "series_title": (series_obj or {}).get("title") or child.name,
                                "series_path": cpath,
                                "folder_name": sub_name,
                                "video_count": sub_vid_count,
                                "missing_episodes": missing_eps,
                                "duplicate_episodes": dup_eps,
                                "missing_count": len(missing_eps),
                                "duplicate_count": len(dup_eps),
                                "expected_seasons": expected_hint,
                                "badge": "REDUNDANT SEASON (HAS VIDEO)",
                            }
                        )
                    else:
                        # Canonical season folder: check for nested per-episode release subfolders (e.g. Season 01\Show.S01E01.1080p\)
                        try:
                            for nested in os.scandir(root):
                                if not nested.is_dir(follow_symlinks=False):
                                    continue
                                n_missing: List[Dict[str, Any]] = []
                                n_dup: List[Dict[str, Any]] = []
                                n_vid_cnt = 0
                                for nroot, _, nfns in os.walk(nested.path):
                                    for nfn in nfns:
                                        nfp = norm_path(os.path.join(nroot, nfn))
                                        ext = os.path.splitext(nfn)[1].lower()
                                        if ext not in VIDEO_EXTENSIONS or is_sample_video_file(nfp):
                                            continue
                                        n_vid_cnt += 1
                                        stale_claimed_paths.add(norm_key(nfp))
                                        ep_meta = parse_episode_metadata(nfp)
                                        qual = inspect_video_quality(nfp, use_mediainfo=False)
                                        t_season = format_season_folder(ep_meta.get("season"))
                                        t_season_dir = norm_path(os.path.join(cpath, t_season))
                                        t_name = format_sonarr_episode_name(series_obj, ep_meta, qual["quality_label"], ext, max_dir_len=len(t_season_dir))
                                        t_path = norm_path(os.path.join(t_season_dir, t_name))
                                        try:
                                            sz = os.path.getsize(_win_long_path(nfp))
                                        except OSError:
                                            sz = 0
                                        ep_entry = {
                                            "src_path": nfp,
                                            "filename": nfn,
                                            "episode_key": ep_meta["key"],
                                            "target_season": t_season,
                                            "target_path": t_path,
                                            "size_bytes": sz,
                                            "quality_label": qual["quality_label"],
                                        }
                                        if ep_meta["key"] in real_season_ep_paths and norm_key(real_season_ep_paths[ep_meta["key"]]) != norm_key(nfp):
                                            ep_entry["existing_path"] = real_season_ep_paths[ep_meta["key"]]
                                            n_dup.append(ep_entry)
                                        else:
                                            n_missing.append(ep_entry)
                                if n_vid_cnt > 0:
                                    stale_season_folders.append(
                                        {
                                            "id": uuid.uuid5(uuid.NAMESPACE_DNS, "nested:" + norm_key(nested.path)).hex[:12],
                                            "path": norm_path(nested.path),
                                            "name": f"{child.name}\\{sub_name}\\{nested.name}",
                                            "kind": "nested_release_folder",
                                            "prune_dir": True,
                                            "series_id": (series_obj or {}).get("id"),
                                            "series_title": (series_obj or {}).get("title") or child.name,
                                            "series_path": cpath,
                                            "folder_name": nested.name,
                                            "video_count": n_vid_cnt,
                                            "missing_episodes": n_missing,
                                            "duplicate_episodes": n_dup,
                                            "missing_count": len(n_missing),
                                            "duplicate_count": len(n_dup),
                                            "expected_seasons": sub_name,
                                            "badge": "NESTED RELEASE FOLDER",
                                        }
                                    )
                        except OSError:
                            pass

            # Check for loose episode video files sitting directly in the series root folder
            if loose_root_videos:
                l_missing: List[Dict[str, Any]] = []
                l_dup: List[Dict[str, Any]] = []
                for lfp in loose_root_videos:
                    stale_claimed_paths.add(norm_key(lfp))
                    lfn = os.path.basename(lfp)
                    ext = os.path.splitext(lfn)[1].lower()
                    ep_meta = parse_episode_metadata(lfp)
                    qual = inspect_video_quality(lfp, use_mediainfo=False)
                    t_season = format_season_folder(ep_meta.get("season"))
                    t_season_dir = norm_path(os.path.join(cpath, t_season))
                    t_name = format_sonarr_episode_name(series_obj, ep_meta, qual["quality_label"], ext, max_dir_len=len(t_season_dir))
                    t_path = norm_path(os.path.join(t_season_dir, t_name))
                    try:
                        sz = os.path.getsize(_win_long_path(lfp))
                    except OSError:
                        sz = 0
                    ep_entry = {
                        "src_path": lfp,
                        "filename": lfn,
                        "episode_key": ep_meta["key"],
                        "target_season": t_season,
                        "target_path": t_path,
                        "size_bytes": sz,
                        "quality_label": qual["quality_label"],
                    }
                    if ep_meta["key"] in real_season_ep_paths:
                        ep_entry["existing_path"] = real_season_ep_paths[ep_meta["key"]]
                        l_dup.append(ep_entry)
                    else:
                        l_missing.append(ep_entry)
                stale_season_folders.append(
                    {
                        "id": uuid.uuid5(uuid.NAMESPACE_DNS, "loose:" + ckey).hex[:12],
                        "path": cpath,
                        "name": f"{child.name}\\(Loose Root Episodes)",
                        "kind": "loose_root_files",
                        "prune_dir": False,
                        "series_id": (series_obj or {}).get("id"),
                        "series_title": (series_obj or {}).get("title") or child.name,
                        "series_path": cpath,
                        "folder_name": "(Loose Root Episodes)",
                        "video_count": len(loose_root_videos),
                        "missing_episodes": l_missing,
                        "duplicate_episodes": l_dup,
                        "missing_count": len(l_missing),
                        "duplicate_count": len(l_dup),
                        "expected_seasons": expected_hint,
                        "badge": "LOOSE ROOT EPISODES",
                    }
                )

            # Check canonical season files for mangled '- F...' bloat or wrong-season placement
            for vfp in child_video_paths:
                if norm_key(vfp) in stale_claimed_paths:
                    continue
                vfn = os.path.basename(vfp)
                vstem = pathlib.Path(vfp).stem
                is_mangled = is_mangled_fallback_stem(vstem)
                ep_meta = parse_episode_metadata(vfp)
                exp_season_num = ep_meta.get("season")
                cur_parent = norm_path(os.path.dirname(vfp))
                t_season = format_season_folder(exp_season_num) if exp_season_num is not None else os.path.basename(cur_parent)
                t_season_dir = norm_path(os.path.join(cpath, t_season))
                is_wrong_season = (
                    exp_season_num is not None
                    and norm_key(os.path.dirname(cur_parent)) == ckey
                    and norm_key(cur_parent) != norm_key(t_season_dir)
                )
                if is_mangled or is_wrong_season:
                    ext = os.path.splitext(vfn)[1].lower()
                    qual = inspect_video_quality(vfp, use_mediainfo=False)
                    t_name = format_sonarr_episode_name(series_obj, ep_meta, qual["quality_label"], ext, max_dir_len=len(t_season_dir))
                    t_path = norm_path(os.path.join(t_season_dir, t_name))
                    if norm_key(t_path) != norm_key(vfp):
                        existing_t = real_season_ep_paths.get(ep_meta["key"])
                        if existing_t and norm_key(existing_t) == norm_key(vfp):
                            existing_t = None
                        reason_lbl = "MANGLED FILENAME & WRONG SEASON" if (is_mangled and is_wrong_season) else (
                            "MANGLED FILENAME" if is_mangled else "WRONG SEASON FOLDER"
                        )
                        malformed_episodes.append(
                            {
                                "id": uuid.uuid5(uuid.NAMESPACE_DNS, "mal:" + norm_key(vfp)).hex[:12],
                                "src_path": vfp,
                                "filename": vfn,
                                "series_id": (series_obj or {}).get("id"),
                                "series_title": (series_obj or {}).get("title") or child.name,
                                "series_path": cpath,
                                "episode_key": ep_meta["key"],
                                "current_folder": os.path.basename(cur_parent),
                                "target_season": t_season,
                                "target_path": t_path,
                                "reason": reason_lbl,
                                "existing_target": existing_t or "",
                            }
                        )

            if not has_video:
                empty_folders.append(
                    {
                        "id": uuid.uuid5(uuid.NAMESPACE_DNS, ckey).hex[:12],
                        "path": cpath,
                        "name": child.name,
                        "scope": "series",
                        "sonarr_tracked": is_tracked_series,
                        "stale_season": False,
                        "badge": "SONARR TRACKED" if is_tracked_series else "ORPHANED (NO VIDEO)",
                        "detail": "",
                        "leftover_count": len(leftover_files),
                    }
                )
            else:
                empty_folders.extend(season_empty)
                if not is_tracked_series:
                    # Series folder in a configured Library / Staging root that is NOT imported into Sonarr
                    clean_c_title, clean_c_year = clean_series_folder_title(child.name)
                    norm_child_exact = normalise_title(re.sub(r"\(\d{4}\)$", "", child.name).strip())
                    norm_child_clean = normalise_title(clean_c_title)
                    matched_cands = series_by_norm_title.get(norm_child_exact) or series_by_norm_title.get(norm_child_clean) or []
                    matched_s = matched_cands[0] if matched_cands else None
                    if len(matched_cands) > 1 and clean_c_year:
                        for mc in matched_cands:
                            if mc.get("year") == clean_c_year:
                                matched_s = mc
                                break
                    dup_cnt = sum(1 for vp in child_video_paths if norm_key(vp) in duplicate_paths)
                    uniq_cnt = max(0, len(child_video_paths) - dup_cnt)
                    is_dup_folder = matched_s is not None
                    unimported_series.append(
                        {
                            "id": uuid.uuid5(uuid.NAMESPACE_DNS, "unimp:" + ckey).hex[:12],
                            "folder_name": child.name,
                            "clean_title": clean_c_title,
                            "clean_year": clean_c_year,
                            "path": cpath,
                            "root_folder": lf,
                            "video_count": len(child_video_paths),
                            "duplicate_count": dup_cnt,
                            "unique_count": uniq_cnt,
                            "total_bytes": child_video_bytes,
                            "status": "duplicate_series_folder" if is_dup_folder else "not_in_sonarr",
                            "badge": "DUPLICATE SERIES FOLDER" if is_dup_folder else "NOT IN SONARR",
                            "matched_series_id": matched_s.get("id") if matched_s else None,
                            "matched_series_title": matched_s.get("title") if matched_s else "",
                            "matched_series_path": norm_path(str(matched_s.get("path") or "")) if matched_s else "",
                        }
                    )
    empty_folders.sort(key=lambda e: (e["sonarr_tracked"], not e.get("stale_season", False), e["name"].lower()))
    stale_season_folders.sort(key=lambda s: s["name"].lower())
    malformed_episodes.sort(key=lambda m: (m["series_title"].lower(), m["episode_key"]))
    unimported_series.sort(key=lambda u: (u["status"] != "not_in_sonarr", u["folder_name"].lower()))

    # 4. Auto-purge Download / Intake subfolders containing zero non-sample video media files
    purged_intake: List[str] = []
    if cfg.get("auto_purge_empty_intake", True):
        purged_intake = _auto_purge_empty_intake_subfolders(intake_folders, active_torrents)

    global _LAST_SCAN_COMPLETED_TS
    with SCAN_STATE_LOCK:
        _SCAN_RESULTS["scan_seq"] = int(_SCAN_RESULTS.get("scan_seq") or 0) + 1
        _SCAN_RESULTS["last_scan_at"] = utc_now_iso()
        _LAST_SCAN_COMPLETED_TS = time.time()
        _SCAN_RESULTS["duplicates"] = duplicates
        _SCAN_RESULTS["stranded"] = stranded_items
        _SCAN_RESULTS["unimported_series"] = unimported_series
        _SCAN_RESULTS["empty_folders"] = empty_folders
        _SCAN_RESULTS["stale_season_folders"] = stale_season_folders
        _SCAN_RESULTS["malformed_episodes"] = malformed_episodes
        _SCAN_RESULTS["ignored_intake"] = active_intake_ignores
        _SCAN_RESULTS["stats"] = {
            "video_files_scanned": video_count,
            "duplicate_groups": len(duplicates),
            "stranded_items": len(stranded_items),
            "unimported_series": len(unimported_series),
            "empty_folders": len(empty_folders),
            "stale_season_folders": len(stale_season_folders),
            "malformed_episodes": len(malformed_episodes),
            "ignored_intake_count": len(active_intake_ignores),
            "intake_purged": len(purged_intake),
        }
    return dict(_SCAN_RESULTS)


# ---------------------------------------------------------------------------
# Duplicate Swap & Stranded Intake Execution Jobs
# ---------------------------------------------------------------------------

def _move_matching_subtitles(video_src: str, video_dst: str) -> List[str]:
    moved = []
    src_dir = os.path.dirname(video_src)
    src_stem = os.path.splitext(os.path.basename(video_src))[0].lower()
    dst_dir = os.path.dirname(video_dst)
    dst_stem = os.path.splitext(os.path.basename(video_dst))[0]
    if not os.path.isdir(src_dir):
        return moved
    try:
        for entry in os.scandir(src_dir):
            if not entry.is_file():
                continue
            ext = os.path.splitext(entry.name)[1].lower()
            if ext not in SUBTITLE_EXTENSIONS:
                continue
            stem_lower = os.path.splitext(entry.name)[0].lower()
            if stem_lower.startswith(src_stem):
                lang_suffix = os.path.splitext(entry.name)[0][len(src_stem):]
                sub_dst = norm_path(os.path.join(dst_dir, dst_stem + lang_suffix + ext))
                try:
                    safe_move_file(entry.path, sub_dst)
                    moved.append(sub_dst)
                except Exception:
                    pass
    except OSError:
        pass
    return moved


def _run_duplicate_swap(job_id: str, payload: Dict[str, Any]) -> Dict[str, Any]:
    winner_path = norm_path(payload["winner_path"])
    loser_paths = [norm_path(p) for p in (payload.get("loser_paths") or [])]
    target_path = norm_path(payload["target_path"])
    series_id = payload.get("series_id")
    label = payload.get("label") or os.path.basename(winner_path)

    cfg = load_config(include_secrets=True)
    stop_roots = {norm_key(p) for p in (cfg.get("library_folders") or []) + (cfg.get("intake_folders") or [])}
    if cfg.get("default_staging_folder"):
        stop_roots.add(norm_key(cfg["default_staging_folder"]))

    try:
        active_torrents, _ = get_active_torrent_paths(cfg)
    except Exception:
        active_torrents = set()

    # Check locks/seeding mid-move; defer to persistent retry schedule if blocked
    for p in [winner_path] + loser_paths:
        if os.path.exists(p):
            if is_path_seeding(p, active_torrents):
                rid = enqueue_retry_move("duplicate_swap", label, payload, f"SEEDING: {os.path.basename(p)}")
                return {"deferred": True, "retry_id": rid, "message": f"Deferred (seeding): {os.path.basename(p)}"}
            if is_file_locked(p):
                rid = enqueue_retry_move("duplicate_swap", label, payload, f"LOCKED: {os.path.basename(p)}")
                return {"deferred": True, "retry_id": rid, "message": f"Deferred (file locked): {os.path.basename(p)}"}

    # Quarantine inferior duplicates
    quarantined = []
    for idx, lp in enumerate(loser_paths):
        check_job_cancelled(job_id)
        if os.path.exists(lp) and norm_key(lp) != norm_key(winner_path):
            update_job(job_id, progress=10 + (idx * 20 / max(1, len(loser_paths))), message=f"Quarantining {os.path.basename(lp)}...")
            quarantined.append(quarantine_path(lp, reason=f"Inferior duplicate of {os.path.basename(winner_path)}"))
            _prune_empty_ancestors(os.path.dirname(lp), stop_roots)

    # Promote winner to target path
    if os.path.exists(winner_path) and norm_key(winner_path) != norm_key(target_path):
        check_job_cancelled(job_id)
        winner_parent = os.path.dirname(winner_path)

        def _prog(done_b: int, total_b: int):
            pct = 35 + (55 * (done_b / total_b)) if total_b > 0 else 85
            update_job(job_id, progress=pct, message=f"Promoting winner ({done_b // (1024*1024)} / {total_b // (1024*1024)} MB)...")

        safe_move_file(winner_path, target_path, progress_cb=_prog, cancel_check=lambda: check_job_cancelled(job_id))
        _move_matching_subtitles(winner_path, target_path)
        _prune_empty_ancestors(winner_parent, stop_roots)

    if series_id:
        update_job(job_id, progress=95, message="Triggering Sonarr RescanSeries & Rename...")
        trigger_sonarr_rescan_and_rename(int(series_id))

    # Remove resolved item from cached scan results
    with SCAN_STATE_LOCK:
        _SCAN_RESULTS["duplicates"] = [d for d in _SCAN_RESULTS["duplicates"] if d["id"] != payload.get("duplicate_id")]
        _SCAN_RESULTS["stats"]["duplicate_groups"] = len(_SCAN_RESULTS["duplicates"])

    return {
        "target_path": target_path,
        "quarantined_count": len(quarantined),
        "message": f"Promoted {os.path.basename(target_path)} and quarantined {len(quarantined)} duplicate(s).",
    }


def _auto_register_series(title: str, dest_series_dir: str) -> Optional[int]:
    try:
        results = sonarr_request(f"/api/v3/series/lookup?term={urllib.parse.quote(title)}")
        if not results:
            return None
        best = results[0]
        qps = _SONARR_CACHE.get("quality_profiles") or sonarr_request("/api/v3/qualityprofile") or []
        qp_id = qps[0]["id"] if qps else 1
        root_folder = os.path.dirname(dest_series_dir)
        payload = {
            "title": best.get("title"),
            "tvdbId": best.get("tvdbId"),
            "qualityProfileId": qp_id,
            "rootFolderPath": root_folder,
            "path": dest_series_dir,
            "monitored": True,
            "seasonFolder": True,
            "seriesType": best.get("seriesType", "standard"),
            "addOptions": {"searchForMissingEpisodes": False, "ignoreEpisodesWithFiles": False},
        }
        created = sonarr_request("/api/v3/series", method="POST", payload=payload)
        return created.get("id")
    except Exception:
        return None


def _run_intake_route(job_id: str, payload: Dict[str, Any]) -> Dict[str, Any]:
    files = list(payload.get("files") or [])
    dest_series_dir = norm_path(payload.get("dest_series_dir") or "")
    source_dir = norm_path(payload.get("source_dir") or "")
    intake_root = norm_path(payload.get("intake_root") or "")
    series_id = payload.get("series_id")
    title = payload.get("title") or "Series"
    label = payload.get("label") or title

    if not dest_series_dir:
        raise ValueError("No destination folder configured. Configure a Library Root or Default Staging Folder in Settings.")

    cfg = load_config(include_secrets=True)
    intake_keys_guard = {norm_key(p) for p in (cfg.get("intake_folders") or []) if p}
    if intake_root:
        intake_keys_guard.add(norm_key(intake_root))
    dst_k_guard = norm_key(dest_series_dir)
    if (
        (source_dir and dst_k_guard == norm_key(source_dir))
        or any(dst_k_guard == ik or dst_k_guard.startswith(ik + "\\") for ik in intake_keys_guard)
    ):
        raise ValueError("Destination cannot be inside an Intake Folder. Choose a Library Root Folder or a Default Staging Folder outside Intake.")

    stop_roots = {norm_key(p) for p in (cfg.get("library_folders") or []) + (cfg.get("intake_folders") or [])}
    if cfg.get("default_staging_folder"):
        stop_roots.add(norm_key(cfg["default_staging_folder"]))

    try:
        active_torrents, _ = get_active_torrent_paths(cfg)
    except Exception:
        active_torrents = set()

    for f in files:
        fp = norm_path(f["path"])
        if os.path.exists(fp):
            if is_path_seeding(fp, active_torrents):
                rid = enqueue_retry_move("intake_route", label, payload, f"SEEDING: {os.path.basename(fp)}")
                return {"deferred": True, "retry_id": rid, "message": f"Deferred (seeding): {os.path.basename(fp)}"}
            if is_file_locked(fp):
                rid = enqueue_retry_move("intake_route", label, payload, f"LOCKED: {os.path.basename(fp)}")
                return {"deferred": True, "retry_id": rid, "message": f"Deferred (file locked): {os.path.basename(fp)}"}

    series_obj = next((s for s in (_SONARR_CACHE.get("series") or []) if s.get("id") == series_id), None)
    moved_count = 0
    total_files = max(1, len(files))

    used_dst_keys: Set[str] = set()
    for idx, f in enumerate(files):
        check_job_cancelled(job_id)
        src = norm_path(f["path"])
        if not os.path.exists(_win_long_path(src)):
            continue
        # Always fresh-parse metadata so retried jobs never reuse stale/legacy ep_meta
        ep_meta = parse_episode_metadata(src)
        qual = f.get("quality") or inspect_video_quality(src)
        ext = os.path.splitext(src)[1].lower()
        season_folder = format_season_folder(ep_meta.get("season"))
        dest_season_dir = norm_path(os.path.join(dest_series_dir, season_folder))
        target_name = format_sonarr_episode_name(
            series_obj,
            ep_meta,
            qual.get("quality_label", ""),
            ext,
            max_dir_len=len(dest_season_dir),
        )
        dst = norm_path(os.path.join(dest_season_dir, target_name))
        # Prevent silent overwrite if multi-part files (e.g. S03 E08a & S03 E08b) map to the same filename
        if norm_key(dst) in used_dst_keys and norm_key(src) != norm_key(dst):
            stem_d, ext_d = os.path.splitext(target_name)
            part_m = re.search(r"[Ee]\d{1,3}([a-d])\b", pathlib.Path(src).stem)
            suffix_tag = f" - Part {part_m.group(1).upper()}" if part_m else " (2)"
            cand_dst = norm_path(os.path.join(dest_season_dir, f"{stem_d}{suffix_tag}{ext_d}"))
            counter = 2
            while norm_key(cand_dst) in used_dst_keys or (os.path.exists(_win_long_path(cand_dst)) and norm_key(cand_dst) != norm_key(src)):
                counter += 1
                cand_dst = norm_path(os.path.join(dest_season_dir, f"{stem_d} ({counter}){ext_d}"))
            dst = cand_dst
        used_dst_keys.add(norm_key(dst))

        def _prog(done_b: int, total_b: int, i=idx):
            base_pct = (i / total_files) * 80
            span = 80 / total_files
            pct = base_pct + (span * (done_b / total_b) if total_b > 0 else span)
            update_job(job_id, progress=pct, message=f"Moving {os.path.basename(src)} ({i + 1}/{total_files})...")

        safe_move_file(src, dst, progress_cb=_prog, cancel_check=lambda: check_job_cancelled(job_id))
        _move_matching_subtitles(src, dst)
        moved_count += 1

    # Quarantine leftover torrent clutter inside subfolder (never the intake root itself)
    if source_dir and norm_key(source_dir) != norm_key(intake_root) and os.path.isdir(source_dir):
        update_job(job_id, progress=85, message="Cleaning leftover torrent clutter...")
        for root, _, fns in os.walk(source_dir):
            for fn in fns:
                fp = norm_path(os.path.join(root, fn))
                ext = os.path.splitext(fn)[1].lower()
                if ext in CLUTTER_EXTENSIONS or is_sample_video_file(fp):
                    try:
                        quarantine_path(fp, reason="Torrent intake clutter")
                    except Exception:
                        pass
        _prune_empty_ancestors(source_dir, stop_roots)

    if not series_id and cfg.get("auto_register_unmapped"):
        update_job(job_id, progress=92, message=f"Auto-registering {title} in Sonarr...")
        series_id = _auto_register_series(title, dest_series_dir)

    if series_id:
        update_job(job_id, progress=96, message="Triggering Sonarr RescanSeries & Rename...")
        trigger_sonarr_rescan_and_rename(int(series_id))

    with SCAN_STATE_LOCK:
        _SCAN_RESULTS["stranded"] = [s for s in _SCAN_RESULTS["stranded"] if s["id"] != payload.get("stranded_id")]
        _SCAN_RESULTS["stats"]["stranded_items"] = len(_SCAN_RESULTS["stranded"])

    return {"moved_count": moved_count, "dest_series_dir": dest_series_dir, "message": f"Routed {moved_count} episode(s) to {dest_series_dir}."}


# ---------------------------------------------------------------------------
# Module 5: Series Groupings & Rust rf_copy Cross-Drive Series Move
# ---------------------------------------------------------------------------

def _dir_size_bytes(path: str) -> int:
    total = 0
    if not os.path.isdir(path):
        return 0
    for root, _, files in os.walk(path):
        for fn in files:
            try:
                total += os.path.getsize(os.path.join(root, fn))
            except OSError:
                pass
    return total


def _run_series_move(job_id: str, series_id: int, target_root: str) -> Dict[str, Any]:
    series_obj = sonarr_request(f"/api/v3/series/{int(series_id)}")
    src_path = norm_path(str(series_obj.get("path") or ""))
    target_root = norm_path(target_root)
    folder_name = os.path.basename(src_path.rstrip("\\/"))
    dst_path = norm_path(os.path.join(target_root, folder_name))

    if norm_key(src_path) == norm_key(dst_path):
        return {"message": f"{series_obj.get('title')} is already in {target_root}."}

    os.makedirs(target_root, exist_ok=True)
    if os.path.isdir(src_path):
        src_bytes = max(1, _dir_size_bytes(src_path))
        rf_active = bool(resolve_rf_copy_executable())
        engine_label = "Rust rf_copy" if rf_active else "Fast Win32"
        update_job(job_id, progress=5, message=f"Moving {series_obj.get('title')} via {engine_label}...")

        if same_drive(src_path, dst_path):
            shutil.move(src_path, dst_path)
            update_job(job_id, progress=85, message="Same-drive move complete. Updating Sonarr...")
        else:
            os.makedirs(dst_path, exist_ok=True)
            file_pairs: List[Tuple[str, str, int]] = []
            for cur_root, dirnames, filenames in os.walk(src_path):
                rel_dir = os.path.relpath(cur_root, src_path)
                target_sub = dst_path if rel_dir == "." else os.path.join(dst_path, rel_dir)
                os.makedirs(target_sub, exist_ok=True)
                for fn in filenames:
                    sf = os.path.join(cur_root, fn)
                    df = os.path.join(target_sub, fn)
                    try:
                        fsz = os.path.getsize(sf)
                    except OSError:
                        fsz = 0
                    file_pairs.append((sf, df, fsz))

            moved_bytes = 0
            title = str(series_obj.get("title") or folder_name)
            total_mb = max(1, src_bytes // (1024 * 1024))
            for idx, (sf, df, fsz) in enumerate(file_pairs, start=1):
                check_job_cancelled(job_id)

                def _cb(copied_now: int, _file_total: int, base: int = moved_bytes, fname: str = os.path.basename(sf)) -> None:
                    cur_total = base + int(copied_now)
                    pct = min(85.0, 5.0 + (cur_total / src_bytes) * 80.0)
                    update_job(
                        job_id,
                        progress=pct,
                        message=f"Moving {title} [{engine_label}] ({idx}/{len(file_pairs)}): {fname} ({cur_total // (1024*1024)} / {total_mb} MB)...",
                    )

                safe_move_file(
                    sf,
                    df,
                    progress_cb=_cb,
                    cancel_check=lambda: check_job_cancelled(job_id),
                )
                moved_bytes += fsz

            # Remove now-empty source directory tree bottom-up
            for cur_root, _, _ in os.walk(src_path, topdown=False):
                try:
                    if not os.listdir(cur_root):
                        os.rmdir(cur_root)
                except OSError:
                    pass

    update_job(job_id, progress=90, message="Updating series path in Sonarr...")
    series_obj["path"] = dst_path
    series_obj["rootFolderPath"] = target_root
    sonarr_request(f"/api/v3/series/{int(series_id)}", method="PUT", payload=series_obj)
    trigger_sonarr_rescan(int(series_id))
    return {"series_id": series_id, "new_path": dst_path, "message": f"Moved {series_obj.get('title')} to {dst_path}."}


def list_series_groups_view() -> Dict[str, Any]:
    cfg = load_config(include_secrets=False)
    skip_zero_kb = bool(cfg.get("skip_zero_kb_series", True))
    series_list = _SONARR_CACHE.get("series") or []
    tags_by_id = {t["id"]: t["label"] for t in (_SONARR_CACHE.get("tags") or [])}

    with DB_LOCK:
        conn = _get_conn()
        try:
            custom_rows = [dict(r) for r in conn.execute("SELECT * FROM series_groups ORDER BY name ASC").fetchall()]
            ignored_rows = {r["series_id"]: dict(r) for r in conn.execute("SELECT * FROM series_group_ignores").fetchall()}
        finally:
            conn.close()

    for r in custom_rows:
        try:
            r["series_ids"] = json.loads(r["series_ids"] or "[]")
        except Exception:
            r["series_ids"] = []

    enriched_series = []
    networks: Dict[str, List[int]] = {}
    genres: Dict[str, List[int]] = {}
    tag_groups: Dict[str, List[int]] = {}

    for s in series_list:
        sid = s.get("id")
        stats = s.get("statistics") or {}
        size_on_disk = int(stats.get("sizeOnDisk") or 0)
        if skip_zero_kb and size_on_disk == 0:
            continue
        s_tags = [tags_by_id.get(tid, str(tid)) for tid in (s.get("tags") or [])]
        net = str(s.get("network") or "").strip()
        if net:
            networks.setdefault(net, []).append(sid)
        for g in (s.get("genres") or []):
            genres.setdefault(str(g), []).append(sid)
        for tl in s_tags:
            tag_groups.setdefault(tl, []).append(sid)
        enriched_series.append(
            {
                "id": sid,
                "title": s.get("title", ""),
                "year": s.get("year"),
                "path": norm_path(str(s.get("path") or "")),
                "rootFolderPath": norm_path(str(s.get("rootFolderPath") or "")),
                "network": net,
                "genres": s.get("genres") or [],
                "tags": s_tags,
                "seriesType": s.get("seriesType", "standard"),
                "status": s.get("status", ""),
                "sizeOnDisk": size_on_disk,
                "ignored": sid in ignored_rows,
            }
        )

    sonarr_roots = [norm_path(str(r.get("path") or "")) for r in (_SONARR_CACHE.get("root_folders") or []) if r.get("path")]
    sonarr_root_keys = {norm_key(p) for p in sonarr_roots}
    ignored_keys = {norm_key(p) for p in (cfg.get("ignored_folders") or [])}
    preset_parent = norm_path(cfg.get("series_groups_root_parent") or "")

    unregistered_roots: List[Dict[str, Any]] = []
    seen_unreg: Set[str] = set()

    def _add_unreg(folder_path: str, source: str) -> None:
        np = norm_path(folder_path)
        nk = norm_key(np)
        if not np or nk in sonarr_root_keys or nk in ignored_keys or nk in seen_unreg:
            return
        if not os.path.isdir(np):
            return
        seen_unreg.add(nk)
        sub_count = 0
        try:
            sub_count = sum(1 for e in os.scandir(np) if e.is_dir(follow_symlinks=False) and e.name.lower() != "_sonarrcompanion_quarantine")
        except OSError:
            sub_count = 0
        unregistered_roots.append(
            {
                "path": np,
                "name": os.path.basename(np.rstrip("\\/")) or np,
                "source": source,
                "subfolder_count": sub_count,
            }
        )

    for lf in (cfg.get("library_folders") or []):
        _add_unreg(lf, "Library Folder")

    if preset_parent and os.path.isdir(preset_parent):
        try:
            for entry in os.scandir(preset_parent):
                if entry.is_dir(follow_symlinks=False) and entry.name.lower() != "_sonarrcompanion_quarantine":
                    _add_unreg(entry.path, "Preset Parent Subfolder")
        except OSError:
            pass

    unregistered_roots.sort(key=lambda r: r["path"].lower())

    return {
        "custom_groups": custom_rows,
        "tag_groups": [{"name": k, "series_ids": v} for k, v in sorted(tag_groups.items())],
        "network_groups": [{"name": k, "series_ids": v} for k, v in sorted(networks.items())],
        "genre_groups": [{"name": k, "series_ids": v} for k, v in sorted(genres.items())],
        "series": sorted(enriched_series, key=lambda x: x["title"].lower()),
        "ignored_series": list(ignored_rows.values()),
        "root_folders": sonarr_roots,
        "unregistered_root_folders": unregistered_roots,
        "preset_parent": preset_parent,
        "skip_zero_kb_series": skip_zero_kb,
    }


def create_group_root_folder(folder_name: str, group_id: Optional[str] = None) -> Dict[str, Any]:
    cfg = load_config(include_secrets=False)
    parent = norm_path(cfg.get("series_groups_root_parent") or "")
    if not parent:
        raise ValueError("Preset Parent Folder is not configured.")
    clean = sanitise_filename(folder_name)
    if not clean:
        raise ValueError("Folder name is required.")
    new_path = norm_path(os.path.join(parent, clean))
    os.makedirs(new_path, exist_ok=True)
    # Register in Sonarr /api/v3/rootfolder
    sonarr_registered = False
    try:
        sonarr_request("/api/v3/rootfolder", method="POST", payload={"path": new_path})
        sonarr_registered = True
    except SonarrAPIError as exc:
        if "already exists" not in str(exc).lower() and "400" not in str(exc):
            raise
    # Add to library folders
    libs = list(cfg.get("library_folders") or [])
    if norm_key(new_path) not in {norm_key(p) for p in libs}:
        libs.append(new_path)
        save_config({"library_folders": libs})
    if group_id:
        with DB_LOCK:
            conn = _get_conn()
            try:
                conn.execute("UPDATE series_groups SET target_root=? WHERE id=?", (new_path, group_id))
                conn.commit()
            finally:
                conn.close()
    return {"path": new_path, "sonarr_registered": sonarr_registered}


# ---------------------------------------------------------------------------
# Module 6: Routing Flows & Rules Engine
# ---------------------------------------------------------------------------

def list_routing_rules() -> List[Dict[str, Any]]:
    with DB_LOCK:
        conn = _get_conn()
        try:
            rows = conn.execute("SELECT * FROM routing_rules ORDER BY priority ASC, created_at ASC").fetchall()
            out = []
            for r in rows:
                d = dict(r)
                try:
                    d["criteria"] = json.loads(d.pop("criteria_json") or "{}")
                except Exception:
                    d["criteria"] = {}
                d["enabled"] = bool(d["enabled"])
                out.append(d)
            return out
        finally:
            conn.close()


def _series_matches_criteria(series_obj: Dict[str, Any], criteria: Dict[str, Any], tags_by_id: Dict[int, str]) -> bool:
    if not criteria:
        return False
    # Tags
    req_tags = [t.strip().lower() for t in (criteria.get("tags") or []) if str(t).strip()]
    if req_tags:
        s_tags = {tags_by_id.get(tid, "").lower() for tid in (series_obj.get("tags") or [])}
        if not any(rt in s_tags for rt in req_tags):
            return False
    # Genres
    req_genres = [g.strip().lower() for g in (criteria.get("genres") or []) if str(g).strip()]
    if req_genres:
        s_genres = {str(g).lower() for g in (series_obj.get("genres") or [])}
        if not any(rg in s_genres for rg in req_genres):
            return False
    # Network
    req_net = str(criteria.get("network") or "").strip().lower()
    if req_net and req_net not in str(series_obj.get("network") or "").lower():
        return False
    # Series type
    req_type = str(criteria.get("seriesType") or "").strip().lower()
    if req_type and str(series_obj.get("seriesType") or "").lower() != req_type:
        return False
    # Status
    req_status = str(criteria.get("status") or "").strip().lower()
    if req_status and str(series_obj.get("status") or "").lower() != req_status:
        return False
    # Quality profile
    if criteria.get("qualityProfileId"):
        if int(series_obj.get("qualityProfileId") or 0) != int(criteria["qualityProfileId"]):
            return False
    # Year range
    yr = int(series_obj.get("year") or 0)
    if criteria.get("yearMin") and yr < int(criteria["yearMin"]):
        return False
    if criteria.get("yearMax") and yr > int(criteria["yearMax"]):
        return False
    # Runtime range
    rt = int(series_obj.get("runtime") or 0)
    if criteria.get("runtimeMin") and rt < int(criteria["runtimeMin"]):
        return False
    if criteria.get("runtimeMax") and rt > int(criteria["runtimeMax"]):
        return False
    # Title keywords
    kws = [k.strip().lower() for k in (criteria.get("titleKeywords") or []) if str(k).strip()]
    if kws:
        title_l = str(series_obj.get("title") or "").lower()
        if not any(kw in title_l for kw in kws):
            return False
    return True


def preview_routing_rules() -> Dict[str, Any]:
    cfg = load_config(include_secrets=False)
    ignored_folders = {norm_key(p) for p in (cfg.get("ignored_folders") or [])}
    skip_zero_kb = bool(cfg.get("skip_zero_kb_series", True))
    rules = [r for r in list_routing_rules() if r["enabled"] and r["target_root"]]
    series_list = _SONARR_CACHE.get("series") or []
    tags_by_id = {t["id"]: t["label"] for t in (_SONARR_CACHE.get("tags") or [])}

    with DB_LOCK:
        conn = _get_conn()
        try:
            routing_ignores = {r["series_id"] for r in conn.execute("SELECT series_id FROM routing_ignores").fetchall()}
        finally:
            conn.close()

    proposals = []
    for s in series_list:
        sid = s.get("id")
        if sid in routing_ignores:
            continue
        cur_root = norm_path(str(s.get("rootFolderPath") or os.path.dirname(str(s.get("path") or ""))))
        if norm_key(cur_root) in ignored_folders:
            continue
        stats = s.get("statistics") or {}
        size_on_disk = int(stats.get("sizeOnDisk") or 0)
        if skip_zero_kb and size_on_disk == 0:
            continue
        for rule in rules:
            if _series_matches_criteria(s, rule["criteria"], tags_by_id):
                target_root = norm_path(rule["target_root"])
                if norm_key(cur_root) != norm_key(target_root):
                    proposals.append(
                        {
                            "series_id": sid,
                            "title": s.get("title", ""),
                            "current_path": norm_path(str(s.get("path") or "")),
                            "current_root": cur_root,
                            "target_root": target_root,
                            "rule_id": rule["id"],
                            "rule_name": rule["name"],
                            "size_on_disk": size_on_disk,
                        }
                    )
                break
    return {"proposals": proposals, "count": len(proposals)}


def import_sonarr_custom_filters() -> Dict[str, Any]:
    filters = sonarr_request("/api/v3/customfilter") or []
    existing = list_routing_rules()
    max_prio = max((r["priority"] for r in existing), default=0)
    imported = 0
    tags_by_id = {t["id"]: t["label"] for t in (_SONARR_CACHE.get("tags") or [])}

    with DB_LOCK:
        conn = _get_conn()
        try:
            for cf in filters:
                if str(cf.get("type") or "").lower() not in {"series", ""}:
                    continue
                label = str(cf.get("label") or "Sonarr Filter").strip()
                criteria: Dict[str, Any] = {}
                for f in (cf.get("filters") or []):
                    key = str(f.get("key") or "").lower()
                    val = f.get("value")
                    if key == "tags" and isinstance(val, list):
                        criteria["tags"] = [tags_by_id.get(v, str(v)) for v in val]
                    elif key == "genres" and isinstance(val, list):
                        criteria["genres"] = [str(v) for v in val]
                    elif key == "network":
                        criteria["network"] = val[0] if isinstance(val, list) and val else str(val or "")
                    elif key == "seriestype":
                        criteria["seriesType"] = val[0] if isinstance(val, list) and val else str(val or "")
                    elif key == "status":
                        criteria["status"] = val[0] if isinstance(val, list) and val else str(val or "")
                    elif key == "qualityprofileid":
                        criteria["qualityProfileId"] = int(val[0] if isinstance(val, list) and val else val)
                max_prio += 10
                rid = uuid.uuid4().hex[:12]
                conn.execute(
                    "INSERT INTO routing_rules(id, name, priority, enabled, criteria_json, target_root, created_at) "
                    "VALUES(?, ?, ?, 0, ?, '', ?)",
                    (rid, f"[Sonarr] {label}", max_prio, json.dumps(criteria), utc_now_iso()),
                )
                imported += 1
            conn.commit()
        finally:
            conn.close()
    return {"imported": imported}


# ---------------------------------------------------------------------------
# Module 10: Library Maintenance (Spinning HDD Defragmentation) + UAC
# ---------------------------------------------------------------------------

def is_admin() -> bool:
    if os.name != "nt":
        return False
    try:
        return bool(ctypes.windll.shell32.IsUserAnAdmin())
    except Exception:
        return False


# ---------------------------------------------------------------------------
# Post-Move Fragmentation Check, Auto-Contig & Free-Space Consolidation (/X)
# ---------------------------------------------------------------------------

POST_MOVE_CONTIG_MIN_BYTES = 500 * 1024 * 1024  # 500 MiB
_CONTIG_QUEUE_LOCK = threading.Lock()
_CONTIG_QUEUE: List[str] = []
_CONTIG_WAKE_EVENT = threading.Event()
_MEDIA_CACHE_LOCK = threading.Lock()
_MEDIA_CACHE: Dict[str, Any] = {"ts": 0.0, "disks": []}


def _get_cached_physical_drive_media(max_age: float = 300.0) -> List[Dict[str, Any]]:
    now = time.time()
    with _MEDIA_CACHE_LOCK:
        if _MEDIA_CACHE["disks"] and (now - _MEDIA_CACHE["ts"]) < max_age:
            return list(_MEDIA_CACHE["disks"])
    disks = detect_physical_drive_media()
    with _MEDIA_CACHE_LOCK:
        _MEDIA_CACHE["ts"] = time.time()
        _MEDIA_CACHE["disks"] = list(disks)
    return disks


def _resolve_contig_executable(cfg: Optional[Dict[str, Any]] = None) -> str:
    c = cfg or load_config(include_secrets=False)
    contig_path = str(c.get("defrag_contig_path") or "").strip()
    if contig_path and os.path.isfile(contig_path):
        return contig_path
    for local_name in ("Contig64.exe", "contig64.exe", "contig.exe"):
        cand = BASE_DIR / local_name
        if cand.is_file():
            return str(cand)
    found = shutil.which("contig64.exe") or shutil.which("contig.exe")
    return found or ""


def get_file_fragment_count(filepath: str) -> Optional[int]:
    """
    Returns exact NTFS fragment (extent) count using Win32 DeviceIoControl
    FSCTL_GET_RETRIEVAL_POINTERS (0x00090073) (< 1 ms, zero subprocess overhead),
    falling back to Contig64.exe -a if unavailable.
    """
    if not filepath or not os.path.isfile(filepath):
        return None

    if os.name == "nt":
        try:
            import struct
            k32 = ctypes.windll.kernel32
            k32.CreateFileW.argtypes = [
                ctypes.wintypes.LPCWSTR, ctypes.wintypes.DWORD, ctypes.wintypes.DWORD,
                ctypes.c_void_p, ctypes.wintypes.DWORD, ctypes.wintypes.DWORD, ctypes.wintypes.HANDLE,
            ]
            k32.CreateFileW.restype = ctypes.wintypes.HANDLE
            k32.DeviceIoControl.argtypes = [
                ctypes.wintypes.HANDLE, ctypes.wintypes.DWORD, ctypes.c_void_p, ctypes.wintypes.DWORD,
                ctypes.c_void_p, ctypes.wintypes.DWORD, ctypes.POINTER(ctypes.wintypes.DWORD), ctypes.c_void_p,
            ]
            k32.DeviceIoControl.restype = ctypes.wintypes.BOOL
            k32.CloseHandle.argtypes = [ctypes.wintypes.HANDLE]
            k32.CloseHandle.restype = ctypes.wintypes.BOOL

            FILE_READ_ATTRIBUTES = 0x0080
            FILE_SHARE_ALL = 0x00000001 | 0x00000002 | 0x00000004
            OPEN_EXISTING = 3
            INVALID_HANDLE_VALUE = ctypes.wintypes.HANDLE(-1).value
            FSCTL_GET_RETRIEVAL_POINTERS = 0x00090073
            ERROR_MORE_DATA = 234
            ERROR_HANDLE_EOF = 38

            handle = k32.CreateFileW(os.path.abspath(filepath), FILE_READ_ATTRIBUTES, FILE_SHARE_ALL, None, OPEN_EXISTING, 0, None)
            if handle and handle != INVALID_HANDLE_VALUE:
                try:
                    extents = 0
                    starting_vcn = 0
                    out_buf = ctypes.create_string_buffer(16 + 16 * 1024)
                    bytes_ret = ctypes.wintypes.DWORD(0)
                    for _ in range(128):
                        in_buf = struct.pack("<q", starting_vcn)
                        ok = k32.DeviceIoControl(
                            handle, FSCTL_GET_RETRIEVAL_POINTERS,
                            in_buf, len(in_buf),
                            out_buf, len(out_buf),
                            ctypes.byref(bytes_ret), None,
                        )
                        err = 0 if ok else k32.GetLastError()
                        if not ok and err not in (ERROR_MORE_DATA, ERROR_HANDLE_EOF):
                            if extents > 0:
                                return extents
                            break
                        if err == ERROR_HANDLE_EOF:
                            return max(1, extents)
                        raw = out_buf.raw[: bytes_ret.value]
                        if len(raw) < 16:
                            return max(1, extents)
                        ecount = struct.unpack_from("<I", raw, 0)[0]
                        if ecount == 0:
                            return max(1, extents)
                        last_next_vcn = starting_vcn
                        for idx in range(ecount):
                            off = 16 + idx * 16
                            if off + 16 > len(raw):
                                break
                            next_vcn, lcn = struct.unpack_from("<qq", raw, off)
                            if lcn != -1:
                                extents += 1
                            last_next_vcn = next_vcn
                        if ok:
                            return max(1, extents)
                        if last_next_vcn <= starting_vcn:
                            return max(1, extents)
                        starting_vcn = last_next_vcn
                    if extents > 0:
                        return extents
                finally:
                    k32.CloseHandle(handle)
        except Exception:
            pass

    # Fallback: Contig64.exe -a -nobanner -accepteula
    contig_exe = _resolve_contig_executable()
    if contig_exe:
        try:
            proc = subprocess.run(
                [contig_exe, "-a", "-nobanner", "-accepteula", filepath],
                capture_output=True, text=True, timeout=20,
                creationflags=0x08000000 if os.name == "nt" else 0,
            )
            out = (proc.stdout or "") + "\n" + (proc.stderr or "")
            m = re.search(r"is in\s+(\d+)\s+fragment", out, re.IGNORECASE)
            if m:
                return int(m.group(1))
            if re.search(r"is defragmented|average fragmentation:\s*1(\.0+)?\s+frag", out, re.IGNORECASE):
                return 1
        except Exception:
            pass
    return None


def start_free_space_consolidation(
    drive: str,
    trigger_source: str = "manual",
    media_list: Optional[List[Dict[str, Any]]] = None,
    free_pct_override: Optional[float] = None,
    is_admin_override: Optional[bool] = None,
) -> Dict[str, Any]:
    """
    Runs Windows defrag.exe <X:> /X /U /V (Free-Space Consolidation) with 4 safety guardrails:
      1. Target drive must be a confirmed spinning HDD (never SSD or Unknown).
      2. Drive must have >= 10% free space (for trigger_source='auto').
      3. Drive must not have run defrag /X within the last 7 days (for trigger_source='auto').
      4. Process must be running as Administrator (logs actionable warning if not).
    """
    drv_letter = str(drive or "").strip().rstrip(":\\/").upper()
    if len(drv_letter) != 1 or not drv_letter.isalpha():
        return {"ok": False, "reason": "invalid_drive", "message": f"Invalid drive letter: {drive}"}
    drv_colon = f"{drv_letter}:"
    drv_root = f"{drv_letter}:\\"

    disks = media_list if media_list is not None else _get_cached_physical_drive_media()
    disk_info = next((d for d in disks if str(d.get("drive_letter") or "").upper() == drv_letter), None)
    if not disk_info or not disk_info.get("defrag_eligible") or str(disk_info.get("media_type") or "").upper() != "HDD":
        mtype = (disk_info or {}).get("media_type", "Unknown")
        msg = f"Free-space consolidation skipped for {drv_colon}: drive is '{mtype}' (only confirmed spinning HDDs allowed)."
        LOGGER.warning(msg)
        return {"ok": False, "reason": "not_hdd", "message": msg}

    if free_pct_override is not None:
        free_pct = float(free_pct_override)
    else:
        try:
            usage = shutil.disk_usage(drv_root)
            free_pct = (usage.free / usage.total) * 100.0 if usage.total > 0 else 0.0
        except OSError:
            free_pct = 0.0

    if trigger_source == "auto" and free_pct < 10.0:
        msg = f"Auto free-space consolidation skipped for {drv_colon}: only {free_pct:.1f}% free space (minimum 10% required)."
        LOGGER.info(msg)
        return {"ok": False, "reason": "low_free_space", "message": msg}

    cfg = load_config(include_secrets=False)
    last_runs = dict(cfg.get("defrag_x_last_runs") or {})
    last_ts = float(last_runs.get(drv_colon) or last_runs.get(drv_letter) or 0.0)
    cooldown_s = 7 * 86400
    if trigger_source == "auto" and last_ts > 0 and (time.time() - last_ts) < cooldown_s:
        rem_days = (cooldown_s - (time.time() - last_ts)) / 86400.0
        msg = f"Auto free-space consolidation skipped for {drv_colon}: ran recently ({rem_days:.1f} day(s) left in 7-day cooldown)."
        LOGGER.info(msg)
        return {"ok": False, "reason": "cooldown_active", "message": msg}

    admin_ok = is_admin() if is_admin_override is None else bool(is_admin_override)
    if not admin_ok:
        msg = (
            f"Free-space consolidation (defrag {drv_colon} /X) requires Administrator privileges. "
            "Use 'Restart as Administrator (UAC)' in Maintenance."
        )
        LOGGER.warning(msg)
        return {"ok": False, "reason": "admin_required", "message": msg}

    jid = submit_job(
        "defrag_x",
        f"Free-Space Consolidation ({drv_colon} /X)",
        lambda j, d=drv_colon: _run_free_space_consolidation_job(j, d),
        {"drive": drv_colon, "trigger_source": trigger_source},
    )
    return {"ok": True, "job_id": jid, "drive": drv_colon, "message": f"Queued free-space consolidation (defrag {drv_colon} /X)."}


def _run_free_space_consolidation_job(job_id: str, drv_colon: str) -> Dict[str, Any]:
    wait_for_peer_drive_idle(
        [drv_colon],
        on_wait=lambda msg, _st: update_job(job_id, progress=5, message=msg),
        check_cancel=lambda: check_job_cancelled(job_id),
    )
    with track_peer_disk_op("defrag_x", [drv_colon], f"Consolidating free space on {drv_colon} (defrag /X)"):
        update_job(job_id, progress=15, message=f"Running defrag.exe {drv_colon} /X /U /V...")
        proc = subprocess.Popen(
            ["defrag.exe", drv_colon, "/X", "/U", "/V"],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
            creationflags=0x08000000 if os.name == "nt" else 0,
        )
        _register_job_subprocess(job_id, proc)
        try:
            while proc.poll() is None:
                if is_job_cancelled(job_id):
                    proc.terminate()
                    raise JobCancelledError("Cancelled by user.")
                time.sleep(1.0)
        finally:
            _register_job_subprocess(job_id, None)
        if proc.returncode != 0:
            err_txt = (proc.stderr.read() if proc.stderr else "").strip()[:240]
            raise RuntimeError(f"defrag.exe {drv_colon} /X exited with code {proc.returncode}: {err_txt}")

    cfg = load_config(include_secrets=False)
    last_runs = dict(cfg.get("defrag_x_last_runs") or {})
    last_runs[drv_colon] = time.time()
    save_config({"defrag_x_last_runs": last_runs})
    return {"drive": drv_colon, "message": f"Free-space consolidation complete for {drv_colon}."}


def enqueue_post_move_contig(filepath: str) -> None:
    """Enqueues moved video files >= 500 MiB for non-blocking background HDD fragmentation check."""
    if not filepath:
        return
    ext = os.path.splitext(filepath)[1].lower()
    if ext not in VIDEO_EXTENSIONS:
        return
    try:
        if not os.path.isfile(filepath) or os.path.getsize(filepath) < POST_MOVE_CONTIG_MIN_BYTES:
            return
    except OSError:
        return
    with _CONTIG_QUEUE_LOCK:
        if filepath not in _CONTIG_QUEUE:
            _CONTIG_QUEUE.append(filepath)
    _CONTIG_WAKE_EVENT.set()


def _post_move_contig_worker() -> None:
    """Single non-blocking background worker checking moved video files on confirmed spinning HDDs."""
    while not _SHUTDOWN_EVENT.is_set():
        _CONTIG_WAKE_EVENT.wait(timeout=5.0)
        _CONTIG_WAKE_EVENT.clear()
        while not _SHUTDOWN_EVENT.is_set():
            with _CONTIG_QUEUE_LOCK:
                if not _CONTIG_QUEUE:
                    break
                fpath = _CONTIG_QUEUE.pop(0)
            try:
                cfg = load_config(include_secrets=False)
                if not bool(cfg.get("post_move_auto_contig", True)):
                    continue
                if not os.path.isfile(fpath) or os.path.getsize(fpath) < POST_MOVE_CONTIG_MIN_BYTES:
                    continue
                drv_colon = os.path.splitdrive(norm_path(fpath))[0].upper()
                drv_letter = drv_colon.rstrip(":")
                if not drv_letter:
                    continue
                disks = _get_cached_physical_drive_media()
                disk_info = next((d for d in disks if str(d.get("drive_letter") or "").upper() == drv_letter), None)
                if not disk_info or not disk_info.get("defrag_eligible") or str(disk_info.get("media_type") or "").upper() != "HDD":
                    continue

                # Yield while local transfers or Radarr Companion are busy on the same drive
                while not _SHUTDOWN_EVENT.is_set():
                    with ACTIVE_TRANSFERS_LOCK:
                        local_busy = bool(_ACTIVE_TRANSFERS)
                    if local_busy:
                        _SHUTDOWN_EVENT.wait(2.0)
                        continue
                    break
                if _SHUTDOWN_EVENT.is_set():
                    return
                wait_for_peer_drive_idle([drv_colon])

                frags = get_file_fragment_count(fpath)
                if frags is None or frags <= 2:
                    continue
                contig_exe = _resolve_contig_executable(cfg)
                if not contig_exe:
                    LOGGER.info("Post-move check: %s has %d fragment(s) on HDD %s, but Contig64.exe is not configured.", os.path.basename(fpath), frags, drv_colon)
                    continue

                LOGGER.info("Post-move auto-contig: %s has %d fragment(s) on HDD %s — running Contig64.exe...", os.path.basename(fpath), frags, drv_colon)
                with track_peer_disk_op("contig", [drv_colon], f"Defragmenting {os.path.basename(fpath)} ({frags} fragments)"):
                    subprocess.run(
                        [contig_exe, "-nobanner", "-accepteula", fpath],
                        capture_output=True, text=True, timeout=600,
                        creationflags=0x08000000 if os.name == "nt" else 0,
                    )
                after_frags = get_file_fragment_count(fpath)
                LOGGER.info("Post-move auto-contig finished for %s: %s -> %s fragment(s).", os.path.basename(fpath), frags, after_frags)
                if after_frags is not None and after_frags > 2:
                    start_free_space_consolidation(drv_colon, trigger_source="auto", media_list=disks)
            except Exception as exc:
                LOGGER.warning("Post-move auto-contig worker warning for %s: %s", os.path.basename(fpath), exc)


def detect_physical_drive_media() -> List[Dict[str, Any]]:
    if os.name != "nt":
        return []
    ps_script = (
        "$ErrorActionPreference='SilentlyContinue'; "
        "$disks = Get-PhysicalDisk | Select-Object DeviceId, FriendlyName, MediaType, BusType, Size; "
        "$parts = Get-Partition | Where-Object { $_.DriveLetter } | Select-Object DiskNumber, DriveLetter; "
        "$out = foreach ($p in $parts) { "
        "  $d = $disks | Where-Object { [string]$_.DeviceId -eq [string]$p.DiskNumber } | Select-Object -First 1; "
        "  [PSCustomObject]@{ DriveLetter = [string]$p.DriveLetter; FriendlyName = if($d){$d.FriendlyName}else{'Unknown'}; "
        "    MediaType = if($d){[string]$d.MediaType}else{'Unspecified'}; BusType = if($d){[string]$d.BusType}else{''} } "
        "}; "
        "$out | ConvertTo-Json -Compress"
    )
    try:
        proc = subprocess.run(
            ["powershell.exe", "-NoProfile", "-NonInteractive", "-Command", ps_script],
            capture_output=True,
            text=True,
            timeout=12,
            creationflags=0x08000000,
        )
        raw = (proc.stdout or "").strip()
        if not raw:
            return []
        parsed = json.loads(raw)
        if isinstance(parsed, dict):
            parsed = [parsed]
        results = []
        for item in parsed:
            mtype = str(item.get("MediaType") or "Unspecified").upper()
            eligible = (mtype == "HDD")
            results.append(
                {
                    "drive_letter": str(item.get("DriveLetter") or "").upper(),
                    "friendly_name": str(item.get("FriendlyName") or "Unknown"),
                    "media_type": mtype,
                    "bus_type": str(item.get("BusType") or ""),
                    "defrag_eligible": eligible,
                }
            )
        results.sort(key=lambda x: x["drive_letter"])
        return results
    except Exception:
        return []


def _run_hdd_defrag(job_id: str, drive_letters: Optional[List[str]] = None) -> Dict[str, Any]:
    if not is_admin():
        raise PermissionError("Administrator privileges are required for HDD defragmentation. Use 'Restart as Administrator (UAC)'.")
    cfg = load_config(include_secrets=False)
    media_list = detect_physical_drive_media()
    hdd_map = {m["drive_letter"]: m for m in media_list if m["defrag_eligible"]}

    lib_drives = {
        os.path.splitdrive(norm_path(p))[0].rstrip(":").upper()
        for p in (cfg.get("library_folders") or [])
        if os.path.splitdrive(norm_path(p))[0]
    }
    requested = {d.rstrip(":\\").upper() for d in (drive_letters or lib_drives)}
    targets = sorted(d for d in requested if d in hdd_map)
    skipped = sorted(d for d in requested if d not in hdd_map)

    if not targets:
        return {"defragged": [], "skipped": skipped, "message": "No verified spinning HDDs selected (SSDs and unverified drives skipped)."}

    contig_path = str(cfg.get("defrag_contig_path") or "").strip()
    if contig_path and not os.path.isfile(contig_path):
        contig_path = ""
    if not contig_path:
        found = shutil.which("contig64.exe") or shutil.which("contig.exe")
        if found:
            contig_path = found

    completed = []
    for idx, drv in enumerate(targets):
        update_job(job_id, progress=10 + (idx / len(targets)) * 80, message=f"Defragmenting verified HDD {drv}:\\...")
        if contig_path:
            # Defragment library folders on this HDD using contig64.exe
            folders_on_drv = [
                norm_path(p) for p in (cfg.get("library_folders") or [])
                if os.path.splitdrive(norm_path(p))[0].rstrip(":").upper() == drv and os.path.isdir(norm_path(p))
            ]
            for folder in (folders_on_drv or [f"{drv}:\\"]):
                for ext in VIDEO_EXTENSIONS:
                    subprocess.run(
                        [contig_path, "-accepteula", "-s", os.path.join(folder, f"*{ext}")],
                        capture_output=True,
                        timeout=3600,
                        creationflags=0x08000000 if os.name == "nt" else 0,
                    )
            completed.append({"drive": f"{drv}:\\", "tool": "contig64.exe"})
        else:
            subprocess.run(
                ["defrag.exe", f"{drv}:", "/D", "/U"],
                capture_output=True,
                timeout=7200,
                creationflags=0x08000000 if os.name == "nt" else 0,
            )
            completed.append({"drive": f"{drv}:\\", "tool": "defrag.exe"})

    save_config({"defrag_last_run": utc_now_iso()})
    return {
        "defragged": completed,
        "skipped": skipped,
        "message": f"Defragmented {len(completed)} HDD(s); skipped {len(skipped)} non-HDD/unverified drive(s).",
    }


def _defrag_scheduler_loop() -> None:
    intervals_days = {"daily": 1, "weekly": 7, "biweekly": 14, "monthly": 30}
    while not _SHUTDOWN_EVENT.is_set():
        _SHUTDOWN_EVENT.wait(300.0)
        if _SHUTDOWN_EVENT.is_set():
            break
        try:
            cfg = load_config(include_secrets=False)
            sched = str(cfg.get("defrag_schedule") or "off").lower()
            days = intervals_days.get(sched)
            if not days or not is_admin():
                continue
            last_str = str(cfg.get("defrag_last_run") or "")
            due = True
            if last_str:
                try:
                    last_dt = datetime.datetime.strptime(last_str, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=datetime.timezone.utc)
                    elapsed = (datetime.datetime.now(datetime.timezone.utc) - last_dt).total_seconds()
                    due = elapsed >= (days * 86400)
                except Exception:
                    due = True
            if due:
                submit_job("hdd_defrag", f"Scheduled HDD Defragmentation ({sched})", lambda j: _run_hdd_defrag(j, None))
        except Exception:
            pass


def _auto_scan_scheduler_loop() -> None:
    """In-app background scheduler loop scanning all online drives every X minutes (default 5)."""
    global _LAST_SCAN_COMPLETED_TS
    _SHUTDOWN_EVENT.wait(20.0)
    while not _SHUTDOWN_EVENT.is_set():
        try:
            cfg = load_config(include_secrets=False)
            if cfg.get("auto_scan_enabled", True) and (cfg.get("library_folders") or cfg.get("intake_folders")):
                interval_min = max(1, min(1440, int(cfg.get("auto_scan_interval_minutes", 5) or 5)))
                due = (_LAST_SCAN_COMPLETED_TS <= 0.0) or ((time.time() - _LAST_SCAN_COMPLETED_TS) >= (interval_min * 60))
                if due and active_jobs_count() == 0:
                    with ACTIVE_TRANSFERS_LOCK:
                        transfer_busy = bool(_ACTIVE_TRANSFERS)
                    peer_busy = False
                    if not transfer_busy and cfg.get("wait_for_peer_disk_ops", True):
                        try:
                            p_scan = query_peer_scan_status()
                            p_disk = query_peer_disk_status(use_cache=False)
                            peer_busy = bool(
                                (p_scan and (p_scan.get("scan_active") or p_scan.get("waiting_for_peer")))
                                or (p_disk and p_disk.get("peer_busy"))
                            )
                        except Exception:
                            peer_busy = False
                    if not transfer_busy and not peer_busy:
                        _LAST_SCAN_COMPLETED_TS = time.time()
                        submit_job("scan", f"Auto Multi-Drive Scan ({interval_min}m)", lambda j: _run_scan_job(j))
        except Exception as exc:
            LOGGER.warning("Auto-scan scheduler error: %s", exc)
        _SHUTDOWN_EVENT.wait(10.0)


def restart_as_admin() -> Dict[str, Any]:
    if os.name != "nt":
        raise OSError("UAC elevation is only supported on Windows.")
    if is_admin():
        return {"already_admin": True, "message": "Already running with Administrator privileges."}
    exe = sys.executable
    params = "" if IS_FROZEN else f'"{os.path.abspath(__file__)}"'
    rc = ctypes.windll.shell32.ShellExecuteW(None, "runas", exe, params, str(BASE_DIR), 1)
    if rc <= 32:
        raise PermissionError("UAC elevation was cancelled or denied.")
    # Schedule graceful exit of current non-elevated instance
    threading.Timer(1.0, _trigger_server_shutdown).start()
    return {"elevating": True, "message": "Elevated instance launched. Restarting..."}


# ---------------------------------------------------------------------------
# Module 11: Opt-In GitHub Update Check & Graceful Shutdown
# ---------------------------------------------------------------------------

def check_github_update() -> Dict[str, Any]:
    cfg = load_config(include_secrets=False)
    repo = str(cfg.get("update_repo") or DEFAULT_CONFIG["update_repo"]).strip()
    if not re.match(r"^[A-Za-z0-9_.\-]+/[A-Za-z0-9_.\-]+$", repo):
        raise ValueError("Invalid GitHub repository format (expected owner/repo).")
    url = f"https://api.github.com/repos/{repo}/releases/latest"
    req = urllib.request.Request(url, headers={"Accept": "application/vnd.github+json", "User-Agent": f"{APP_NAME}/{APP_VERSION}"})
    with urllib.request.urlopen(req, timeout=10.0) as resp:
        data = json.loads(resp.read().decode("utf-8", errors="replace"))
    latest = str(data.get("tag_name") or "").strip()
    return {
        "current_version": APP_VERSION,
        "latest_version": latest,
        "update_available": bool(latest and latest != APP_VERSION),
        "release_url": data.get("html_url", ""),
        "published_at": data.get("published_at", ""),
    }


def _trigger_server_shutdown() -> None:
    _SHUTDOWN_EVENT.set()
    if _HTTP_SERVER is not None:
        try:
            _HTTP_SERVER.shutdown()
        except Exception:
            pass


# ---------------------------------------------------------------------------
# HTTP Server & REST API Routing
# ---------------------------------------------------------------------------

class ThreadingHTTPServer(socketserver.ThreadingMixIn, http.server.HTTPServer):
    daemon_threads = True
    allow_reuse_address = True


class SonarrCompanionHandler(http.server.BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def log_message(self, format: str, *args: Any) -> None:
        # Keep console output clean and avoid leaking query/header secrets
        return

    def _send_json(self, data: Any, status: int = 200) -> None:
        raw = json.dumps(data, ensure_ascii=False).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.send_header("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("X-Frame-Options", "DENY")
        self.end_headers()
        self.wfile.write(raw)

    def _send_html(self, content: bytes, status: int = 200) -> None:
        self.send_response(status)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(content)))
        self.send_header("Cache-Control", "no-store, no-cache, must-revalidate, max-age=0")
        self.send_header("X-Content-Type-Options", "nosniff")
        self.send_header("Referrer-Policy", "no-referrer")
        self.send_header("X-Frame-Options", "DENY")
        self.end_headers()
        self.wfile.write(content)

    def _read_json_body(self) -> Dict[str, Any]:
        length = int(self.headers.get("Content-Length") or 0)
        if length <= 0:
            return {}
        if length > 10 * 1024 * 1024:
            raise ValueError("Request payload too large.")
        raw = self.rfile.read(length)
        return json.loads(raw.decode("utf-8"))

    def do_GET(self) -> None:
        global _LAST_CLIENT_POLL_TS
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path

        try:
            if path in {"/", "/index.html", "/dashboard.html"}:
                if not str(self.headers.get("User-Agent") or "").startswith("Python-urllib"):
                    _CLIENT_CONNECTED_EVENT.set()
                    _LAST_CLIENT_POLL_TS = time.time()
                if not DASHBOARD_PATH.is_file():
                    self._send_html(b"<h1>dashboard.html not found</h1>", status=404)
                    return
                self._send_html(DASHBOARD_PATH.read_bytes())
                return

            if path == "/api/health":
                if not str(self.headers.get("User-Agent") or "").startswith("Python-urllib"):
                    _CLIENT_CONNECTED_EVENT.set()
                    _LAST_CLIENT_POLL_TS = time.time()
                scan_snap = get_local_scan_status_payload()
                self._send_json(
                    {
                        "app": APP_NAME,
                        "version": APP_VERSION,
                        "server_instance_id": SERVER_INSTANCE_ID,
                        "port": BIND_PORT,
                        "is_admin": is_admin(),
                        "has_pymediainfo": HAS_PYMEDIAINFO,
                        "has_send2trash": HAS_SEND2TRASH,
                        "has_rf_copy": bool(resolve_rf_copy_executable()),
                        "active_jobs": active_jobs_count(),
                        "sonarr_synced_at": _SONARR_CACHE["synced_at"],
                        "sonarr_series_count": len(_SONARR_CACHE["series"]),
                        "scan_active": scan_snap["scan_active"],
                        "waiting_for_peer": scan_snap["waiting_for_peer"],
                    }
                )
                return

            if path == "/api/peer/scan_status":
                self._send_json(get_local_scan_status_payload())
                return

            if path == "/api/peer/status":
                self._send_json(query_peer_disk_status(use_cache=False))
                return

            if path == "/api/config":
                if not str(self.headers.get("User-Agent") or "").startswith("Python-urllib"):
                    _CLIENT_CONNECTED_EVENT.set()
                    _LAST_CLIENT_POLL_TS = time.time()
                self._send_json(load_config(include_secrets=False))
                return

            if path == "/api/scan/results":
                if not str(self.headers.get("User-Agent") or "").startswith("Python-urllib"):
                    _CLIENT_CONNECTED_EVENT.set()
                    _LAST_CLIENT_POLL_TS = time.time()
                ignores_now = list_intake_ignores()
                with SCAN_STATE_LOCK:
                    snap = dict(_SCAN_RESULTS)
                    snap["ignored_intake"] = ignores_now
                    st_copy = dict(snap.get("stats") or {})
                    st_copy["ignored_intake_count"] = len(ignores_now)
                    snap["stats"] = st_copy
                self._send_json(snap)
                return

            if path == "/api/drives/overview":
                self._send_json(get_drives_overview())
                return

            if path == "/api/jobs" or path == "/api/job_status":
                if not str(self.headers.get("User-Agent") or "").startswith("Python-urllib"):
                    _CLIENT_CONNECTED_EVENT.set()
                    _LAST_CLIENT_POLL_TS = time.time()
                cfg = load_config(include_secrets=False)
                self._send_json(
                    {
                        "server_instance_id": SERVER_INSTANCE_ID,
                        "jobs": list_jobs(),
                        "active_count": active_jobs_count(),
                        "sort_order": cfg.get("job_sort_order", "newest"),
                        "auto_clear": bool(cfg.get("job_auto_clear", False)),
                        "hung_purge_value": int(cfg.get("job_hung_purge_value", 24) or 24),
                        "hung_purge_unit": str(cfg.get("job_hung_purge_unit", "hours") or "hours"),
                        "hung_auto_purge": bool(cfg.get("job_hung_auto_purge", True)),
                        "retry_queue": list_retry_queue(),
                        "peer_status": query_peer_disk_status(use_cache=True),
                        "scan_seq": int(_SCAN_RESULTS.get("scan_seq") or 0),
                        "last_scan_at": _SCAN_RESULTS.get("last_scan_at"),
                        "auto_scan_enabled": bool(cfg.get("auto_scan_enabled", True)),
                        "auto_scan_interval_minutes": int(cfg.get("auto_scan_interval_minutes", 5) or 5),
                    }
                )
                return

            if path == "/api/retry_queue":
                self._send_json({"items": list_retry_queue()})
                return

            if path == "/api/series_groups":
                self._send_json(list_series_groups_view())
                return

            if path == "/api/routing/rules":
                self._send_json(
                    {
                        "rules": list_routing_rules(),
                        "quality_profiles": _SONARR_CACHE.get("quality_profiles") or [],
                        "tags": _SONARR_CACHE.get("tags") or [],
                        "root_folders": [norm_path(str(r.get("path") or "")) for r in (_SONARR_CACHE.get("root_folders") or [])],
                    }
                )
                return

            if path == "/api/quarantine":
                self._send_json(get_quarantine_overview())
                return

            if path == "/api/maintenance/status":
                cfg = load_config(include_secrets=False)
                self._send_json(
                    {
                        "is_admin": is_admin(),
                        "disks": detect_physical_drive_media(),
                        "defrag_schedule": cfg.get("defrag_schedule", "off"),
                        "defrag_contig_path": cfg.get("defrag_contig_path", ""),
                        "defrag_last_run": cfg.get("defrag_last_run", ""),
                        "defrag_x_last_runs": cfg.get("defrag_x_last_runs", {}),
                        "peer_status": query_peer_disk_status(use_cache=True),
                    }
                )
                return

            self._send_json({"error": f"Unknown endpoint: {path}"}, status=404)
        except (ConnectionAbortedError, ConnectionResetError, BrokenPipeError):
            return
        except Exception as exc:
            LOGGER.error("GET %s error: %s", path, exc)
            try:
                self._send_json({"error": str(exc)}, status=500)
            except (ConnectionAbortedError, ConnectionResetError, BrokenPipeError, OSError):
                pass

    def do_POST(self) -> None:
        parsed = urllib.parse.urlparse(self.path)
        path = parsed.path

        try:
            body = self._read_json_body()

            # Config
            if path == "/api/config":
                updated = save_config(body)
                self._send_json(updated)
                return

            # Sonarr Test & Sync
            if path == "/api/sonarr/test":
                test_cfg = load_config(include_secrets=True)
                if body.get("sonarr_url"):
                    test_cfg["sonarr_url"] = body["sonarr_url"]
                if body.get("sonarr_api_key") and body["sonarr_api_key"] != MASKED_SECRET:
                    test_cfg["sonarr_api_key"] = body["sonarr_api_key"]
                st = sonarr_request("/api/v3/system/status", cfg_override=test_cfg)
                self._send_json({"ok": True, "version": st.get("version", ""), "appName": st.get("appName", "Sonarr")})
                return

            if path == "/api/sonarr/sync":
                res = sync_sonarr_state(auto_merge_roots=True)
                self._send_json(res)
                return

            # Torrent Client Test
            if path == "/api/torrent/test":
                test_cfg = load_config(include_secrets=True)
                for k in ("torrent_client", "torrent_url", "torrent_username"):
                    if k in body:
                        test_cfg[k] = body[k]
                if body.get("torrent_password") and body["torrent_password"] != MASKED_SECRET:
                    test_cfg["torrent_password"] = body["torrent_password"]
                _, info = get_active_torrent_paths(cfg_override=test_cfg)
                self._send_json({"ok": True, **info})
                return

            # Unified Scan
            if path == "/api/scan":
                jid = submit_job("scan", "Multi-Drive Library & Intake Scan", lambda j: _run_scan_job(j))
                self._send_json({"job_id": jid})
                return

            # Duplicate Approve / Approve All
            if path == "/api/duplicates/approve":
                dup_id = body.get("id")
                with SCAN_STATE_LOCK:
                    dup = next((d for d in _SCAN_RESULTS["duplicates"] if d["id"] == dup_id), None)
                if not dup:
                    self._send_json({"error": "Duplicate group not found. Run a fresh scan."}, status=404)
                    return
                res = _queue_duplicate_item(dup)
                self._send_json(res)
                return

            if path == "/api/duplicates/approve_all":
                with SCAN_STATE_LOCK:
                    all_dups = list(_SCAN_RESULTS["duplicates"])
                queued = 0
                deferred = 0
                for dup in all_dups:
                    r = _queue_duplicate_item(dup)
                    if r.get("deferred"):
                        deferred += 1
                    else:
                        queued += 1
                self._send_json({"queued": queued, "deferred": deferred})
                return

            # Stranded Intake Route / Route All
            if path == "/api/intake/route":
                sid = body.get("id")
                dest_root_override = norm_path(str(body.get("dest_root") or ""))
                with SCAN_STATE_LOCK:
                    item = next((s for s in _SCAN_RESULTS["stranded"] if s["id"] == sid), None)
                    item = dict(item) if item else None
                if not item:
                    self._send_json({"error": "Stranded item not found. Run a fresh scan."}, status=404)
                    return
                if dest_root_override and item.get("route_mode") != "sonarr_series":
                    cfg_cur = load_config(include_secrets=False)
                    intake_ks = {norm_key(p) for p in (cfg_cur.get("intake_folders") or []) if p}
                    ov_k = norm_key(dest_root_override)
                    if any(ov_k == ik or ov_k.startswith(ik + "\\") for ik in intake_ks):
                        self._send_json({"error": "Destination root cannot be inside an Intake Folder."}, status=400)
                        return
                    clean_t = item.get("clean_title") or clean_series_folder_title(item.get("title") or "")[0] or item.get("title") or "Series"
                    item["dest_series_dir"] = norm_path(os.path.join(dest_root_override, sanitise_filename(clean_t)))
                res = _queue_stranded_item(item)
                self._send_json(res)
                return

            if path == "/api/intake/route_all":
                with SCAN_STATE_LOCK:
                    all_items = list(_SCAN_RESULTS["stranded"])
                queued = 0
                deferred = 0
                for item in all_items:
                    if item.get("dest_series_dir"):
                        r = _queue_stranded_item(item)
                        if r.get("deferred"):
                            deferred += 1
                        else:
                            queued += 1
                self._send_json({"queued": queued, "deferred": deferred})
                return

            if path == "/api/intake/remove":
                sid = str(body.get("id") or "")
                req_paths = [norm_path(str(p)) for p in (body.get("file_paths") or []) if str(p).strip()]
                with SCAN_STATE_LOCK:
                    item = next((s for s in (_SCAN_RESULTS.get("stranded") or []) if s["id"] == sid), None)
                    item = dict(item) if item else None
                if not item:
                    self._send_json({"error": "Stranded intake item not found. Run a fresh scan."}, status=404)
                    return
                all_item_files = [norm_path(str(f["path"])) for f in (item.get("files") or []) if f.get("path")]
                if req_paths:
                    allowed_keys = {norm_key(p) for p in all_item_files}
                    target_files = [p for p in req_paths if norm_key(p) in allowed_keys]
                else:
                    target_files = all_item_files
                if not target_files:
                    self._send_json({"error": "No valid stranded intake files selected for removal."}, status=400)
                    return
                payload = {
                    "stranded_id": sid,
                    "title": item.get("title") or "Intake Item",
                    "source_dir": item.get("source_dir") or "",
                    "intake_root": item.get("intake_root") or "",
                    "file_paths": target_files,
                    "remove_all_in_bucket": len(target_files) >= len(all_item_files),
                }
                jid = submit_job(
                    "intake_remove",
                    f"Remove Intake: {payload['title']} ({len(target_files)} file(s))",
                    lambda j, p=payload: _run_intake_remove(j, p),
                    payload,
                )
                self._send_json({"job_id": jid, "count": len(target_files)})
                return

            if path == "/api/intake/ignore":
                scope = str(body.get("scope") or "").strip().lower()
                sid = str(body.get("id") or "")
                season_nums = body.get("season_numbers")
                episode_keys = body.get("episode_keys")
                series_title = str(body.get("series_title") or "").strip()
                item = None
                if sid:
                    with SCAN_STATE_LOCK:
                        item = next((s for s in (_SCAN_RESULTS.get("stranded") or []) if s["id"] == sid), None)
                        item = dict(item) if item else None
                if item and not series_title:
                    series_title = str(item.get("clean_title") or item.get("title") or "")
                if not series_title:
                    self._send_json({"error": "Series title is required."}, status=400)
                    return

                created_rules: List[Dict[str, Any]] = []
                if scope == "series":
                    created_rules.append(add_intake_ignore("series", series_title))
                elif scope == "season":
                    snums = [int(x) for x in (season_nums or []) if str(x).strip() != ""]
                    if not snums and item:
                        snums = sorted({
                            int(f["ep_meta"]["season"])
                            for f in (item.get("files") or [])
                            if isinstance(f.get("ep_meta"), dict) and f["ep_meta"].get("season") is not None
                        })
                    if not snums:
                        self._send_json({"error": "Select at least one season to ignore."}, status=400)
                        return
                    for sn in snums:
                        created_rules.append(add_intake_ignore("season", series_title, season_num=sn))
                elif scope == "episode":
                    eks = [str(x).strip().upper() for x in (episode_keys or []) if str(x).strip()]
                    if not eks and item:
                        eks = sorted({
                            str((f.get("ep_meta") or {}).get("key") or "").strip().upper()
                            for f in (item.get("files") or [])
                            if (f.get("ep_meta") or {}).get("key")
                        })
                    if not eks:
                        self._send_json({"error": "Select at least one episode to ignore."}, status=400)
                        return
                    for ek in eks:
                        created_rules.append(add_intake_ignore("episode", series_title, episode_key=ek))
                else:
                    self._send_json({"error": "Invalid scope (expected 'series', 'season', or 'episode')."}, status=400)
                    return

                all_ignores = list_intake_ignores()
                _filter_cached_stranded_against_ignores(all_ignores)
                self._send_json({"ok": True, "added": len(created_rules), "rules": created_rules, "ignored_intake": all_ignores})
                return

            if path == "/api/intake/unignore":
                if bool(body.get("all", False)):
                    res = clear_intake_ignores()
                else:
                    res = remove_intake_ignore(str(body.get("id") or ""))
                all_ignores = list_intake_ignores()
                with SCAN_STATE_LOCK:
                    _SCAN_RESULTS["ignored_intake"] = all_ignores
                    _SCAN_RESULTS["stats"]["ignored_intake_count"] = len(all_ignores)
                self._send_json({"ok": True, **res, "ignored_intake": all_ignores})
                return

            # Empty / No-Video Folder Pruning
            if path == "/api/empty_folders/prune":
                paths_to_prune = body.get("paths") or []
                include_tracked = bool(body.get("include_tracked", False))
                with SCAN_STATE_LOCK:
                    known = {norm_key(e["path"]): e for e in _SCAN_RESULTS["empty_folders"]}
                selected = []
                for p in paths_to_prune:
                    meta = known.get(norm_key(p))
                    if meta and (include_tracked or not meta["sonarr_tracked"]):
                        selected.append(meta["path"])
                if not selected:
                    self._send_json({"error": "No eligible empty folders selected."}, status=400)
                    return
                jid = submit_job(
                    "prune_empty",
                    f"Prune {len(selected)} Empty Folder(s)",
                    lambda j: _run_prune_empty(j, selected),
                    {"paths": list(selected)},
                )
                self._send_json({"job_id": jid, "count": len(selected)})
                return

            # Rescue missing episodes & consolidate duplicates from a stale/redundant season folder (and optionally prune it)
            if path == "/api/stale_seasons/rescue_and_prune":
                stale_id = str(body.get("id") or "")
                prune_after = bool(body.get("prune_after", True))
                resolve_dups = bool(body.get("resolve_duplicates", True))
                with SCAN_STATE_LOCK:
                    item = next((s for s in _SCAN_RESULTS.get("stale_season_folders") or [] if s["id"] == stale_id), None)
                if not item:
                    self._send_json({"error": "Stale season folder not found. Run a fresh scan."}, status=404)
                    return
                jid = submit_job(
                    "rescue_stale_season",
                    f"Consolidate & Prune: {item['name']}",
                    lambda j, it=dict(item), pa=prune_after, rd=resolve_dups: _run_rescue_stale_season(j, it, pa, rd),
                    {"stale_id": stale_id, "prune_after": prune_after, "resolve_duplicates": resolve_dups, "item": dict(item)},
                )
                self._send_json({"job_id": jid})
                return

            if path == "/api/stale_seasons/consolidate_all":
                with SCAN_STATE_LOCK:
                    all_stale = list(_SCAN_RESULTS.get("stale_season_folders") or [])
                if not all_stale:
                    self._send_json({"queued": 0, "message": "No redundant season folders to consolidate."})
                    return
                job_ids = []
                for item in all_stale:
                    jid = submit_job(
                        "rescue_stale_season",
                        f"Consolidate & Prune: {item['name']}",
                        lambda j, it=dict(item): _run_rescue_stale_season(j, it, True, True),
                        {"stale_id": item["id"], "prune_after": True, "resolve_duplicates": True, "item": dict(item)},
                    )
                    job_ids.append(jid)
                self._send_json({"queued": len(job_ids), "job_ids": job_ids})
                return

            # Unimported Series Lookup, Import Preview & Reconcile Duplicate Folder
            if path == "/api/unimported_series/lookup":
                raw_query = str(body.get("query") or "").strip()
                folder_path = str(body.get("folder_path") or "").strip()
                if not raw_query and folder_path:
                    raw_query, _ = clean_series_folder_title(os.path.basename(folder_path))
                if not raw_query:
                    self._send_json({"error": "Search query is required."}, status=400)
                    return
                raw_results = sonarr_request(f"/api/v3/series/lookup?term={urllib.parse.quote(raw_query)}") or []
                qps = _SONARR_CACHE.get("quality_profiles") or []
                if not qps:
                    try:
                        qps = sonarr_request("/api/v3/qualityprofile") or []
                        _SONARR_CACHE["quality_profiles"] = qps
                    except Exception:
                        qps = []
                if not _SONARR_CACHE.get("naming"):
                    try:
                        _SONARR_CACHE["naming"] = sonarr_request("/api/v3/config/naming") or {}
                    except Exception:
                        pass
                cfg_cur = load_config(include_secrets=False)
                intake_ks = {norm_key(p) for p in (cfg_cur.get("intake_folders") or []) if p}
                avail_roots = [norm_path(p) for p in (cfg_cur.get("library_folders") or []) if p]
                for rf in (_SONARR_CACHE.get("root_folders") or []):
                    rp = norm_path(str(rf.get("path") or ""))
                    if rp and norm_key(rp) not in {norm_key(x) for x in avail_roots} and norm_key(rp) not in intake_ks:
                        avail_roots.append(rp)
                candidates = []
                for c in raw_results[:15]:
                    if not isinstance(c, dict):
                        continue
                    c_title = str(c.get("title") or "")
                    c_year = c.get("year")
                    c_tvdb = c.get("tvdbId")
                    candidates.append(
                        {
                            "tvdbId": c_tvdb,
                            "title": c_title,
                            "year": c_year,
                            "seriesType": c.get("seriesType", "standard"),
                            "seasonCount": len(c.get("seasons") or []),
                            "overview": str(c.get("overview") or "")[:240],
                            "network": str(c.get("network") or ""),
                            "status": str(c.get("status") or ""),
                            "existingId": c.get("id"),
                            "suggestedFolderName": format_sonarr_series_folder_name(c_title, c_year, c_tvdb),
                        }
                    )
                self._send_json(
                    {
                        "query": raw_query,
                        "candidates": candidates,
                        "quality_profiles": [{"id": p["id"], "name": p["name"]} for p in qps if isinstance(p, dict) and p.get("id") is not None],
                        "root_folders": avail_roots,
                    }
                )
                return

            if path == "/api/unimported_series/import":
                unimp_id = str(body.get("id") or "")
                stranded_id = str(body.get("stranded_id") or "")
                opts = {
                    "tvdb_id": body.get("tvdb_id"),
                    "quality_profile_id": body.get("quality_profile_id"),
                    "monitor_mode": str(body.get("monitor_mode") or "all"),
                    "series_type": str(body.get("series_type") or ""),
                    "rename_folder": bool(body.get("rename_folder", False)),
                    "root_folder": norm_path(str(body.get("root_folder") or "")),
                    "query": str(body.get("query") or ""),
                }
                if stranded_id:
                    with SCAN_STATE_LOCK:
                        s_item = next((s for s in _SCAN_RESULTS.get("stranded") or [] if s["id"] == stranded_id), None)
                        s_item = dict(s_item) if s_item else None
                    if not s_item:
                        self._send_json({"error": "Stranded intake item not found. Run a fresh scan."}, status=404)
                        return
                    target_root = opts["root_folder"] or (s_item.get("available_roots") or [""])[0]
                    if not target_root:
                        self._send_json({"error": "Select a target Library Root Folder to import this series into."}, status=400)
                        return
                    imp_res = import_unimported_series_to_sonarr(
                        {
                            "id": "",
                            "folder_name": s_item.get("clean_title") or s_item.get("title") or "Series",
                            "path": "",
                            "root_folder": target_root,
                            "create_dir": True,
                        },
                        options=opts,
                    )
                    s_item["series_id"] = imp_res.get("series_id")
                    s_item["dest_series_dir"] = imp_res.get("path")
                    s_item["title"] = imp_res.get("title") or s_item.get("title")
                    route_res = _queue_stranded_item(s_item)
                    imp_res["route"] = route_res
                    imp_res["message"] = f"{imp_res['message']} Intake routing queued."
                    self._send_json(imp_res)
                    return

                with SCAN_STATE_LOCK:
                    item = next((u for u in _SCAN_RESULTS.get("unimported_series") or [] if u["id"] == unimp_id), None)
                if not item:
                    self._send_json({"error": "Unimported series not found. Run a fresh scan."}, status=404)
                    return
                res = import_unimported_series_to_sonarr(item, options=opts)
                self._send_json(res)
                return

            if path == "/api/unimported_series/reconcile":
                unimp_id = str(body.get("id") or "")
                with SCAN_STATE_LOCK:
                    item = next((u for u in _SCAN_RESULTS.get("unimported_series") or [] if u["id"] == unimp_id), None)
                if not item:
                    self._send_json({"error": "Unimported series folder not found. Run a fresh scan."}, status=404)
                    return
                jid = submit_job(
                    "reconcile_unimported_series",
                    f"Reconcile & Prune: {item['folder_name']}",
                    lambda j, it=dict(item): _run_reconcile_unimported_series(j, it),
                    {"item": dict(item)},
                )
                self._send_json({"job_id": jid})
                return

            if path == "/api/unimported_series/remove":
                unimp_id = str(body.get("id") or "")
                season_folders = body.get("season_folders")
                with SCAN_STATE_LOCK:
                    item = next((u for u in _SCAN_RESULTS.get("unimported_series") or [] if u["id"] == unimp_id), None)
                    item = dict(item) if item else None
                if not item:
                    self._send_json({"error": "Unimported series folder not found. Run a fresh scan."}, status=404)
                    return
                lbl = (
                    f"Remove {len(season_folders)} Season(s): {item['folder_name']}"
                    if isinstance(season_folders, list) and season_folders
                    else f"Remove Unimported Series: {item['folder_name']}"
                )
                jid = submit_job(
                    "remove_unimported_series",
                    lbl,
                    lambda j, it=item, sf=season_folders: _run_remove_unimported_series(j, it, sf),
                    {"item": item, "season_folders": season_folders},
                )
                self._send_json({"job_id": jid})
                return

            # Drives Management: Toggle Ignore, Move Library -> Intake, Missing Folder actions
            if path == "/api/drives/toggle_ignore":
                folder = norm_path(body.get("path") or "")
                cfg = load_config(include_secrets=False)
                ignored = list(cfg.get("ignored_folders") or [])
                fk = norm_key(folder)
                if fk in {norm_key(x) for x in ignored}:
                    ignored = [x for x in ignored if norm_key(x) != fk]
                else:
                    ignored.append(folder)
                save_config({"ignored_folders": ignored})
                self._send_json(get_drives_overview())
                return

            if path == "/api/drives/move_to_intake":
                folder = norm_path(body.get("path") or "")
                cfg = load_config(include_secrets=False)
                fk = norm_key(folder)
                libs = [x for x in (cfg.get("library_folders") or []) if norm_key(x) != fk]
                intakes = list(cfg.get("intake_folders") or [])
                if fk not in {norm_key(x) for x in intakes}:
                    intakes.append(folder)
                marked = list(cfg.get("import_marked_folders") or [])
                if fk not in {norm_key(x) for x in marked}:
                    marked.append(folder)
                save_config({"library_folders": libs, "intake_folders": intakes, "import_marked_folders": marked})
                self._send_json(get_drives_overview())
                return

            if path == "/api/drives/missing_action":
                action = body.get("action")
                folder = norm_path(body.get("path") or "")
                fk = norm_key(folder)
                if action == "recreate":
                    os.makedirs(folder, exist_ok=True)
                elif action == "ignore":
                    with DB_LOCK:
                        conn = _get_conn()
                        try:
                            conn.execute(
                                "INSERT OR REPLACE INTO missing_folder_ignores(path_key, original_path, created_at) VALUES(?, ?, ?)",
                                (fk, folder, utc_now_iso()),
                            )
                            conn.commit()
                        finally:
                            conn.close()
                elif action == "restore":
                    with DB_LOCK:
                        conn = _get_conn()
                        try:
                            conn.execute("DELETE FROM missing_folder_ignores WHERE path_key=?", (fk,))
                            conn.commit()
                        finally:
                            conn.close()
                self._send_json(get_drives_overview())
                return

            # In-App Folder Browser
            if path == "/api/browse_dir":
                self._send_json(browse_directory(str(body.get("path") or "")))
                return

            if path == "/api/browse_mkdir":
                self._send_json(browse_mkdir(str(body.get("parent_path") or ""), str(body.get("folder_name") or "")))
                return

            # Series Groupings
            if path == "/api/series_groups/save":
                gid = body.get("id") or uuid.uuid4().hex[:12]
                name = str(body.get("name") or "").strip()
                if not name:
                    raise ValueError("Group name is required.")
                gtype = str(body.get("group_type") or "custom")
                mval = str(body.get("match_value") or "")
                troot = norm_path(str(body.get("target_root") or "")) if body.get("target_root") else ""
                sids = json.dumps([int(x) for x in (body.get("series_ids") or [])])
                with DB_LOCK:
                    conn = _get_conn()
                    try:
                        conn.execute(
                            "INSERT INTO series_groups(id, name, group_type, match_value, target_root, series_ids, created_at) "
                            "VALUES(?, ?, ?, ?, ?, ?, ?) "
                            "ON CONFLICT(id) DO UPDATE SET name=excluded.name, group_type=excluded.group_type, "
                            "match_value=excluded.match_value, target_root=excluded.target_root, series_ids=excluded.series_ids",
                            (gid, name, gtype, mval, troot, sids, utc_now_iso()),
                        )
                        conn.commit()
                    finally:
                        conn.close()
                self._send_json(list_series_groups_view())
                return

            if path == "/api/series_groups/delete":
                gid = str(body.get("id") or "")
                with DB_LOCK:
                    conn = _get_conn()
                    try:
                        conn.execute("DELETE FROM series_groups WHERE id=?", (gid,))
                        conn.commit()
                    finally:
                        conn.close()
                self._send_json(list_series_groups_view())
                return

            if path == "/api/series_groups/create_folder":
                res = create_group_root_folder(str(body.get("folder_name") or ""), body.get("group_id"))
                self._send_json(res)
                return

            if path == "/api/series_groups/import_root_folder":
                folder_path = norm_path(str(body.get("path") or ""))
                if not folder_path or not os.path.isdir(folder_path):
                    raise FileNotFoundError(f"Root folder does not exist on disk: {folder_path}")
                try:
                    sonarr_request("/api/v3/rootfolder", method="POST", payload={"path": folder_path})
                except SonarrAPIError as exc:
                    if "already exists" not in str(exc).lower() and "400" not in str(exc):
                        raise
                try:
                    _SONARR_CACHE["root_folders"] = sonarr_request("/api/v3/rootfolder") or _SONARR_CACHE["root_folders"]
                except Exception:
                    pass
                cfg_cur = load_config(include_secrets=False)
                libs = list(cfg_cur.get("library_folders") or [])
                if norm_key(folder_path) not in {norm_key(p) for p in libs}:
                    libs.append(folder_path)
                    save_config({"library_folders": libs})
                self._send_json(list_series_groups_view())
                return

            if path == "/api/series_groups/move":
                series_ids = [int(x) for x in (body.get("series_ids") or [])]
                target_root = norm_path(str(body.get("target_root") or ""))
                if not series_ids or not target_root:
                    raise ValueError("Select at least one series and a target root folder.")
                job_ids = []
                for sid in series_ids:
                    sobj = next((s for s in (_SONARR_CACHE.get("series") or []) if s.get("id") == sid), None)
                    title = sobj["title"] if sobj else f"Series #{sid}"
                    jid = submit_job(
                        "series_move",
                        f"Move Series: {title}",
                        lambda j, s=sid, tr=target_root: _run_series_move(j, s, tr),
                        {"series_id": sid, "target_root": target_root},
                    )
                    job_ids.append(jid)
                self._send_json({"job_ids": job_ids, "count": len(job_ids)})
                return

            if path == "/api/series_groups/ignore":
                sid = int(body["series_id"])
                action = body.get("action", "ignore")
                with DB_LOCK:
                    conn = _get_conn()
                    try:
                        if action == "restore":
                            conn.execute("DELETE FROM series_group_ignores WHERE series_id=?", (sid,))
                        else:
                            conn.execute(
                                "INSERT OR REPLACE INTO series_group_ignores(series_id, title, path, reason, created_at) VALUES(?, ?, ?, ?, ?)",
                                (sid, str(body.get("title") or ""), str(body.get("path") or ""), str(body.get("reason") or "Location override"), utc_now_iso()),
                            )
                        conn.commit()
                    finally:
                        conn.close()
                self._send_json(list_series_groups_view())
                return

            if path == "/api/series_groups/bulk_delete":
                series_ids = [int(x) for x in (body.get("series_ids") or [])]
                add_exclusion = bool(body.get("add_exclusion", False))
                if not series_ids:
                    raise ValueError("No series selected.")
                jid = submit_job(
                    "bulk_delete_series",
                    f"Quarantine & Delete {len(series_ids)} Series",
                    lambda j: _run_bulk_delete_series(j, series_ids, add_exclusion),
                    {"series_ids": list(series_ids), "add_exclusion": add_exclusion},
                )
                self._send_json({"job_id": jid})
                return

            if path == "/api/series/seasons":
                sid = int(body.get("series_id") or 0)
                if sid <= 0:
                    raise ValueError("Valid series_id is required.")
                self._send_json(get_series_seasons_detail(sid))
                return

            if path == "/api/series/remove_seasons":
                sid = int(body.get("series_id") or 0)
                snums = sorted({int(x) for x in (body.get("season_numbers") or [])})
                unmon = bool(body.get("unmonitor_seasons", True))
                if sid <= 0 or not snums:
                    raise ValueError("Select a series and at least one season to remove.")
                sobj = next((s for s in (_SONARR_CACHE.get("series") or []) if s.get("id") == sid), None)
                stitle = sobj.get("title") if sobj else f"Series #{sid}"
                jid = submit_job(
                    "remove_seasons",
                    f"Remove {len(snums)} Season(s): {stitle}",
                    lambda j, s=sid, sn=snums, um=unmon: _run_remove_seasons(j, s, sn, um),
                    {"series_id": sid, "season_numbers": snums, "unmonitor_seasons": unmon},
                )
                self._send_json({"job_id": jid})
                return

            # Routing Flows & Rules Engine
            if path == "/api/routing/rules/save":
                rid = body.get("id") or uuid.uuid4().hex[:12]
                name = str(body.get("name") or "").strip()
                if not name:
                    raise ValueError("Rule name is required.")
                existing = list_routing_rules()
                prio = int(body.get("priority") or (max((r["priority"] for r in existing), default=0) + 10))
                enabled = 1 if body.get("enabled", True) else 0
                criteria = json.dumps(body.get("criteria") or {})
                target_root = norm_path(str(body.get("target_root") or "")) if body.get("target_root") else ""
                with DB_LOCK:
                    conn = _get_conn()
                    try:
                        conn.execute(
                            "INSERT INTO routing_rules(id, name, priority, enabled, criteria_json, target_root, created_at) "
                            "VALUES(?, ?, ?, ?, ?, ?, ?) "
                            "ON CONFLICT(id) DO UPDATE SET name=excluded.name, priority=excluded.priority, "
                            "enabled=excluded.enabled, criteria_json=excluded.criteria_json, target_root=excluded.target_root",
                            (rid, name, prio, enabled, criteria, target_root, utc_now_iso()),
                        )
                        conn.commit()
                    finally:
                        conn.close()
                self._send_json({"rules": list_routing_rules()})
                return

            if path == "/api/routing/rules/delete":
                rid = str(body.get("id") or "")
                with DB_LOCK:
                    conn = _get_conn()
                    try:
                        conn.execute("DELETE FROM routing_rules WHERE id=?", (rid,))
                        conn.commit()
                    finally:
                        conn.close()
                self._send_json({"rules": list_routing_rules()})
                return

            if path == "/api/routing/rules/reorder":
                rid = str(body.get("id") or "")
                direction = str(body.get("direction") or "up")
                rules = list_routing_rules()
                idx = next((i for i, r in enumerate(rules) if r["id"] == rid), -1)
                if idx >= 0:
                    swap_idx = idx - 1 if direction == "up" else idx + 1
                    if 0 <= swap_idx < len(rules):
                        rules[idx], rules[swap_idx] = rules[swap_idx], rules[idx]
                        with DB_LOCK:
                            conn = _get_conn()
                            try:
                                for i, r in enumerate(rules):
                                    conn.execute("UPDATE routing_rules SET priority=? WHERE id=?", ((i + 1) * 10, r["id"]))
                                conn.commit()
                            finally:
                                conn.close()
                self._send_json({"rules": list_routing_rules()})
                return

            if path == "/api/routing/import_custom_filters":
                self._send_json(import_sonarr_custom_filters())
                return

            if path == "/api/routing/preview":
                self._send_json(preview_routing_rules())
                return

            if path == "/api/routing/apply":
                proposals = body.get("proposals") or preview_routing_rules()["proposals"]
                job_ids = []
                for p in proposals:
                    sid = int(p["series_id"])
                    tr = norm_path(p["target_root"])
                    title = p.get("title") or f"Series #{sid}"
                    jid = submit_job(
                        "routing_move",
                        f"Route Series: {title}",
                        lambda j, s=sid, t=tr: _run_series_move(j, s, t),
                        {"series_id": sid, "target_root": tr},
                    )
                    job_ids.append(jid)
                self._send_json({"job_ids": job_ids, "count": len(job_ids)})
                return

            if path == "/api/routing/ignore":
                sid = int(body["series_id"])
                with DB_LOCK:
                    conn = _get_conn()
                    try:
                        conn.execute(
                            "INSERT OR REPLACE INTO routing_ignores(series_id, title, path, created_at) VALUES(?, ?, ?, ?)",
                            (sid, str(body.get("title") or ""), str(body.get("path") or ""), utc_now_iso()),
                        )
                        conn.commit()
                    finally:
                        conn.close()
                self._send_json({"ok": True})
                return

            # Retry Queue Actions
            if path == "/api/retry_queue/retry_now":
                res = execute_retry_item(str(body.get("id") or ""))
                self._send_json(res)
                return

            if path == "/api/retry_queue/cancel":
                ok = cancel_retry_item(str(body.get("id") or ""))
                self._send_json({"cancelled": ok})
                return

            # Job Queue Controls
            if path == "/api/jobs/clear":
                removed = clear_completed_jobs()
                self._send_json({"removed": removed})
                return

            if path == "/api/jobs/cancel":
                if body.get("all"):
                    self._send_json(cancel_all_active_jobs())
                else:
                    self._send_json(cancel_job(str(body.get("id") or "")))
                return

            if path == "/api/jobs/delete":
                self._send_json(delete_job(str(body.get("id") or "")))
                return

            if path == "/api/jobs/retry":
                self._send_json(retry_job(str(body.get("id") or "")))
                return

            if path == "/api/jobs/purge_hung":
                val = body.get("value")
                unit = body.get("unit")
                if val is not None or unit is not None:
                    norm_v, norm_u, _ = _normalise_hung_purge_threshold(val, unit)
                    save_config({"job_hung_purge_value": norm_v, "job_hung_purge_unit": norm_u})
                    res = purge_hung_jobs(max_age_value=norm_v, max_age_unit=norm_u)
                else:
                    res = purge_hung_jobs()
                self._send_json(res)
                return

            # Quarantine Manager
            if path == "/api/quarantine/purge":
                if body.get("all"):
                    self._send_json(purge_all_quarantine_items(clean_missing_only=False))
                elif body.get("clean_missing_only"):
                    self._send_json(purge_all_quarantine_items(clean_missing_only=True))
                else:
                    self._send_json(purge_quarantine_item(str(body.get("id") or "")))
                return

            if path == "/api/quarantine/restore":
                self._send_json(restore_quarantine_item(str(body.get("id") or "")))
                return

            # Maintenance: HDD Defrag & UAC Elevation
            if path == "/api/maintenance/defrag":
                if not is_admin():
                    self._send_json({"error": "Administrator privileges are required. Click 'Restart as Administrator (UAC)' first."}, status=403)
                    return
                drives = body.get("drives")
                jid = submit_job(
                    "hdd_defrag",
                    "Spinning HDD Defragmentation",
                    lambda j: _run_hdd_defrag(j, drives),
                    {"drives": drives},
                )
                self._send_json({"job_id": jid})
                return

            if path == "/api/maintenance/consolidate_free_space":
                res = start_free_space_consolidation(str(body.get("drive") or ""), trigger_source="manual")
                self._send_json(res, status=200 if res.get("ok") else 400)
                return

            if path == "/api/maintenance/elevate":
                self._send_json(restart_as_admin())
                return

            if path == "/api/maintenance/repair_episodes":
                repair_all = bool(body.get("all", False))
                rep_id = str(body.get("id") or "")
                with SCAN_STATE_LOCK:
                    all_mal = list(_SCAN_RESULTS.get("malformed_episodes") or [])
                if repair_all:
                    selected = all_mal
                else:
                    selected = [m for m in all_mal if m["id"] == rep_id]
                if not selected:
                    self._send_json({"queued": 0, "message": "No mangled or misplaced episodes to repair."})
                    return
                jid = submit_job(
                    "repair_episodes",
                    f"Repair {len(selected)} Mangled/Misplaced Episode(s)",
                    lambda j, its=list(selected): _run_repair_episodes(j, its),
                    {"items": list(selected)},
                )
                self._send_json({"job_id": jid, "queued": len(selected)})
                return

            if path == "/api/maintenance/run_full_library":
                jid = submit_job(
                    "full_library_maintenance",
                    "Full Library Maintenance Sweep",
                    lambda j: _run_full_library_maintenance(j),
                    {},
                )
                self._send_json({"job_id": jid})
                return

            # Cross-App Peer Scan & Disk-Op Notification (Radarr Companion -> Sonarr Companion)
            if path == "/api/peer/scan_notify":
                ev = str(body.get("event") or "").strip().lower()
                peer_app = str(body.get("app") or PEER_APP_NAME)
                if ev in {"scan_finished", "disk_op_done"}:
                    LOGGER.info("Received '%s' signal from %s; waking any waiting disk job.", ev, peer_app)
                    PEER_WAKE_EVENT.set()
                elif ev == "scan_started":
                    LOGGER.info("Peer %s started a disk scan.", peer_app)
                self._send_json({"ok": True, "app": APP_NAME})
                return

            # Opt-In Update Check
            if path == "/api/check_update":
                self._send_json(check_github_update())
                return

            # Active-Job Shutdown Guard
            if path == "/api/shutdown":
                force = bool(body.get("force", False))
                running = active_jobs_count()
                if running > 0 and not force:
                    self._send_json(
                        {
                            "error": "Active jobs are currently running.",
                            "active_jobs": running,
                            "requires_confirmation": True,
                        },
                        status=409,
                    )
                    return
                self._send_json({"shutting_down": True})
                threading.Timer(0.4, _trigger_server_shutdown).start()
                return

            self._send_json({"error": f"Unknown endpoint: {path}"}, status=404)
        except (ConnectionAbortedError, ConnectionResetError, BrokenPipeError):
            return
        except Exception as exc:
            LOGGER.error("POST %s error: %s", path, exc)
            try:
                self._send_json({"error": str(exc)}, status=400)
            except (ConnectionAbortedError, ConnectionResetError, BrokenPipeError, OSError):
                pass


# ---------------------------------------------------------------------------
# Helper Job Wrappers
# ---------------------------------------------------------------------------

def _run_scan_job(job_id: str) -> Dict[str, Any]:
    mutex_handle = None
    try:
        mutex_handle = acquire_shared_disk_scan_lock(
            job_id=job_id,
            on_wait=lambda msg, _peer: update_job(job_id, progress=2, message=msg),
            check_cancel=lambda: check_job_cancelled(job_id),
        )
        update_job(job_id, progress=5, message="Starting multi-drive scan...")
        res = run_full_scan(job_id=job_id)
        st = res["stats"]
        maint_note = ""
        try:
            cfg_now = load_config(include_secrets=False)
            if cfg_now.get("auto_run_library_maintenance", False):
                has_actionable = bool(
                    res.get("stale_season_folders")
                    or res.get("malformed_episodes")
                    or any(u.get("status") == "duplicate_series_folder" for u in (res.get("unimported_series") or []))
                    or any(not e.get("sonarr_tracked") for e in (res.get("empty_folders") or []))
                )
                if has_actionable:
                    update_job(job_id, progress=82, message="Auto-running Full Library Maintenance...")
                    m_res = _run_full_library_maintenance(job_id, rescan_after=True)
                    maint_note = f" | Maintenance: {m_res.get('summary', 'done')}"
                    with SCAN_STATE_LOCK:
                        st = dict(_SCAN_RESULTS["stats"])
        except Exception as exc:
            LOGGER.warning("Auto library maintenance after scan failed: %s", exc)
        return {
            "stats": st,
            "message": (
                f"Scanned {st['video_files_scanned']} video(s): {st['duplicate_groups']} duplicate(s), "
                f"{st['stranded_items']} stranded, {st.get('unimported_series', 0)} unimported root series, "
                f"{st['empty_folders']} empty/stale folder(s), "
                f"{st.get('stale_season_folders', 0)} redundant season/structure item(s), "
                f"{st.get('malformed_episodes', 0)} mangled/wrong-season episode(s), "
                f"{st.get('intake_purged', 0)} empty intake folder(s) auto-purged.{maint_note}"
            ),
        }
    finally:
        if mutex_handle is not None:
            release_shared_disk_scan_lock(mutex_handle)
        else:
            with LOCAL_SCAN_LOCK:
                if LOCAL_SCAN_STATE.get("job_id") == job_id:
                    LOCAL_SCAN_STATE["waiting_for_peer"] = False
                    LOCAL_SCAN_STATE["job_id"] = None
                    LOCAL_SCAN_STATE["status"] = "Idle"


def _queue_duplicate_item(dup: Dict[str, Any]) -> Dict[str, Any]:
    payload = {
        "duplicate_id": dup["id"],
        "winner_path": dup["winner"]["path"],
        "loser_paths": [l["path"] for l in dup["losers"]],
        "target_path": dup["target_path"],
        "series_id": dup["series_id"],
        "label": f"{dup['series_title']} {dup['episode_key']}",
    }
    if dup.get("any_seeding") or dup.get("any_locked"):
        reason = "SEEDING" if dup.get("any_seeding") else "LOCKED"
        rid = enqueue_retry_move("duplicate_swap", payload["label"], payload, f"{reason}: queued for automatic retry")
        return {"deferred": True, "retry_id": rid}
    jid = submit_job("duplicate_swap", f"Swap Duplicate: {payload['label']}", lambda j: _run_duplicate_swap(j, payload), payload)
    return {"deferred": False, "job_id": jid}


def _queue_stranded_item(item: Dict[str, Any]) -> Dict[str, Any]:
    payload = {
        "stranded_id": item["id"],
        "title": item["title"],
        "series_id": item["series_id"],
        "source_dir": item["source_dir"],
        "intake_root": item["intake_root"],
        "dest_series_dir": item["dest_series_dir"],
        "files": item["files"],
        "source_files": [f["path"] for f in item["files"]],
        "label": f"{item['title']} ({item['episode_summary']})",
    }
    if item.get("any_seeding") or item.get("any_locked"):
        reason = "SEEDING" if item.get("any_seeding") else "LOCKED"
        rid = enqueue_retry_move("intake_route", payload["label"], payload, f"{reason}: queued for automatic retry")
        return {"deferred": True, "retry_id": rid}
    jid = submit_job("intake_route", f"Route Intake: {payload['label']}", lambda j: _run_intake_route(j, payload), payload)
    return {"deferred": False, "job_id": jid}


def _is_candidate_better_than_existing(cand_path: str, existing_path: str, series_obj: Optional[Dict[str, Any]] = None) -> bool:
    """Compares two episode files using Sonarr Quality Profile + Custom Formats (when available) or MediaInfo score."""
    cfg = load_config(include_secrets=False)
    use_qp = bool(cfg.get("use_sonarr_quality_profiles", True))
    q_cand = inspect_video_quality(cand_path, use_mediainfo=True)
    q_exist = inspect_video_quality(existing_path, use_mediainfo=True)

    assigned_qp = None
    if use_qp and series_obj and series_obj.get("qualityProfileId") is not None:
        qp_id = int(series_obj["qualityProfileId"])
        assigned_qp = next(
            (p for p in (_SONARR_CACHE.get("quality_profiles") or []) if isinstance(p, dict) and p.get("id") == qp_id),
            None,
        )
    if assigned_qp is not None:
        cfs = list(_SONARR_CACHE.get("custom_formats") or [])
        ev_c = evaluate_sonarr_profile_and_cfs(cand_path, q_cand, q_cand["size_bytes"], assigned_qp, cfs)
        ev_e = evaluate_sonarr_profile_and_cfs(existing_path, q_exist, q_exist["size_bytes"], assigned_qp, cfs)
        key_c = (
            1 if (ev_c and ev_c["allowed"]) else 0,
            int(ev_c["rank_index"]) if ev_c else -1,
            1 if (ev_c and ev_c["meets_min_format_score"]) else 0,
            int(ev_c["total_cf_score"]) if ev_c else 0,
            0,  # existing canonical copy wins exact ties
            int(q_cand["score"]),
            int(q_cand["size_bytes"]),
        )
        key_e = (
            1 if (ev_e and ev_e["allowed"]) else 0,
            int(ev_e["rank_index"]) if ev_e else -1,
            1 if (ev_e and ev_e["meets_min_format_score"]) else 0,
            int(ev_e["total_cf_score"]) if ev_e else 0,
            1,
            int(q_exist["score"]),
            int(q_exist["size_bytes"]),
        )
        return key_c > key_e

    return (int(q_cand["score"]), 0, int(q_cand["size_bytes"])) > (int(q_exist["score"]), 1, int(q_exist["size_bytes"]))


def import_unimported_series_to_sonarr(item: Dict[str, Any], options: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """Looks up an unimported series folder in Sonarr and adds it at its root folder & path."""
    opts = options if isinstance(options, dict) else {}
    folder_name = str(item.get("folder_name") or "").strip()
    create_dir = bool(item.get("create_dir", False))
    series_path = norm_path(str(item.get("path") or "")) if item.get("path") else ""
    root_folder = norm_path(str(opts.get("root_folder") or item.get("root_folder") or (os.path.dirname(series_path) if series_path else "")))
    if not create_dir and (not folder_name or not series_path or not os.path.isdir(series_path)):
        raise ValueError(f"Series folder does not exist on disk: {series_path}")
    if not root_folder:
        raise ValueError("Root folder path is required.")

    clean_q, year_val = clean_series_folder_title(folder_name)
    lookup_query = str(opts.get("query") or "").strip() or clean_q or folder_name
    req_tvdb_id = opts.get("tvdb_id")

    results = sonarr_request(f"/api/v3/series/lookup?term={urllib.parse.quote(lookup_query)}") or []
    if not results and req_tvdb_id:
        results = sonarr_request(f"/api/v3/series/lookup?term=tvdb:{int(req_tvdb_id)}") or []
    if not results:
        raise ValueError(f"Sonarr lookup found no matching TV series for '{lookup_query}'.")

    best = results[0]
    if req_tvdb_id is not None and str(req_tvdb_id).strip() != "":
        req_tvdb_int = int(req_tvdb_id)
        for cand in results:
            if cand.get("tvdbId") == req_tvdb_int:
                best = cand
                break
    elif year_val:
        for cand in results:
            if cand.get("year") == year_val:
                best = cand
                break

    existing_id = best.get("id")
    if existing_id:
        raise ValueError(f"'{best.get('title')}' is already registered in Sonarr (ID {existing_id}). Use Reconcile & Prune instead.")

    suggested_folder = format_sonarr_series_folder_name(str(best.get("title") or folder_name), best.get("year"), best.get("tvdbId"))
    if create_dir:
        series_path = norm_path(os.path.join(root_folder, suggested_folder))
        os.makedirs(_win_long_path(series_path), exist_ok=True)
    elif bool(opts.get("rename_folder", False)) and suggested_folder:
        new_series_path = norm_path(os.path.join(root_folder, suggested_folder))
        if norm_key(new_series_path) != norm_key(series_path):
            if os.path.exists(_win_long_path(new_series_path)):
                raise ValueError(
                    f"Target folder '{suggested_folder}' already exists in {root_folder}. "
                    "Uncheck 'Rename folder' or use Reconcile & Prune to merge into it."
                )
            os.rename(_win_long_path(series_path), _win_long_path(new_series_path))
            series_path = new_series_path

    qps = _SONARR_CACHE.get("quality_profiles") or sonarr_request("/api/v3/qualityprofile") or []
    if opts.get("quality_profile_id") is not None and str(opts.get("quality_profile_id")).strip() != "":
        qp_id = int(opts["quality_profile_id"])
    else:
        qp_id = qps[0]["id"] if qps else 1

    monitor_mode = str(opts.get("monitor_mode") or "all").strip()
    valid_monitors = {"all", "future", "missing", "existing", "firstSeason", "lastSeason", "pilot", "none"}
    if monitor_mode not in valid_monitors:
        monitor_mode = "all"
    series_type = str(opts.get("series_type") or best.get("seriesType") or "standard").strip().lower()
    if series_type not in {"standard", "daily", "anime"}:
        series_type = "standard"

    payload = {
        "title": best.get("title"),
        "tvdbId": best.get("tvdbId"),
        "qualityProfileId": qp_id,
        "rootFolderPath": root_folder,
        "path": series_path,
        "monitored": monitor_mode != "none",
        "seasonFolder": True,
        "seriesType": series_type,
        "addOptions": {
            "monitor": monitor_mode,
            "searchForMissingEpisodes": False,
            "ignoreEpisodesWithFiles": False,
        },
    }
    created = sonarr_request("/api/v3/series", method="POST", payload=payload)
    new_id = created.get("id") if isinstance(created, dict) else None
    if new_id:
        trigger_sonarr_rescan_and_rename(int(new_id))
        try:
            _SONARR_CACHE["series"] = sonarr_request("/api/v3/series") or _SONARR_CACHE.get("series") or []
        except Exception:
            pass

    if item.get("id"):
        with SCAN_STATE_LOCK:
            _SCAN_RESULTS["unimported_series"] = [
                u for u in (_SCAN_RESULTS.get("unimported_series") or []) if u["id"] != item["id"]
            ]
            _SCAN_RESULTS["stats"]["unimported_series"] = len(_SCAN_RESULTS.get("unimported_series") or [])

    return {
        "ok": True,
        "series_id": new_id,
        "title": best.get("title") or folder_name,
        "path": series_path,
        "message": f"Imported '{best.get('title') or folder_name}' into Sonarr (ID {new_id}) and triggered Rescan & Rename.",
    }


def _run_reconcile_unimported_series(job_id: str, item: Dict[str, Any]) -> Dict[str, Any]:
    """
    Reconciles a duplicate/extra series folder against its tracked Sonarr series folder:
    - Compares duplicate episodes (keeps best candidate, quarantines inferior fallout),
    - Moves & renames unique episodes into Sonarr's canonical season folders,
    - Quarantines leftovers and prunes the emptied extra folder.
    """
    src_dir = norm_path(str(item.get("path") or ""))
    target_series_dir = norm_path(str(item.get("matched_series_path") or ""))
    series_id = item.get("matched_series_id")
    if not target_series_dir or not os.path.isdir(src_dir):
        raise ValueError("Matched Sonarr series path is missing or source folder no longer exists.")

    series_obj = next((s for s in (_SONARR_CACHE.get("series") or []) if s.get("id") == series_id), None)

    existing_eps: Dict[str, str] = {}
    if os.path.isdir(target_series_dir):
        for rroot, _, rfns in os.walk(target_series_dir):
            for rfn in rfns:
                rfp = norm_path(os.path.join(rroot, rfn))
                if os.path.splitext(rfn)[1].lower() in VIDEO_EXTENSIONS and not is_sample_video_file(rfp):
                    existing_eps.setdefault(parse_episode_metadata(rfp)["key"], rfp)

    src_videos: List[str] = []
    for sroot, _, sfns in os.walk(src_dir):
        for sfn in sfns:
            sfp = norm_path(os.path.join(sroot, sfn))
            if os.path.splitext(sfn)[1].lower() in VIDEO_EXTENSIONS and not is_sample_video_file(sfp):
                src_videos.append(sfp)

    moved = 0
    promoted = 0
    quarantined = 0
    total = max(1, len(src_videos))
    for idx, sfp in enumerate(src_videos):
        check_job_cancelled(job_id)
        if not os.path.exists(sfp):
            continue
        if is_file_locked(sfp):
            raise OSError(f"File is locked: {os.path.basename(sfp)}")
        ep_meta = parse_episode_metadata(sfp)
        ext = os.path.splitext(sfp)[1].lower()
        qual = inspect_video_quality(sfp, use_mediainfo=True)
        t_season = format_season_folder(ep_meta.get("season"))
        t_name = format_sonarr_episode_name(series_obj, ep_meta, qual["quality_label"], ext)
        t_path = norm_path(os.path.join(target_series_dir, t_season, t_name))

        existing_fp = existing_eps.get(ep_meta["key"])
        if existing_fp and os.path.exists(existing_fp):
            if _is_candidate_better_than_existing(sfp, existing_fp, series_obj):
                quarantine_path(existing_fp, reason=f"Inferior duplicate replaced during reconcile: {item['folder_name']}")
                safe_move_file(sfp, t_path, cancel_check=lambda: check_job_cancelled(job_id))
                _move_matching_subtitles(sfp, t_path)
                existing_eps[ep_meta["key"]] = t_path
                promoted += 1
            else:
                quarantine_path(sfp, reason=f"Inferior duplicate in extra folder: {item['folder_name']}")
                quarantined += 1
        else:
            safe_move_file(sfp, t_path, cancel_check=lambda: check_job_cancelled(job_id))
            _move_matching_subtitles(sfp, t_path)
            existing_eps[ep_meta["key"]] = t_path
            moved += 1
        update_job(job_id, progress=10 + ((idx + 1) / total) * 70, message=f"Reconciled {idx + 1}/{total}: {os.path.basename(sfp)}")

    rem_vids = 0
    if os.path.isdir(src_dir):
        for rroot, _, rfns in os.walk(src_dir):
            for rfn in rfns:
                rfp = norm_path(os.path.join(rroot, rfn))
                if os.path.splitext(rfn)[1].lower() in VIDEO_EXTENSIONS and not is_sample_video_file(rfp):
                    rem_vids += 1
        if rem_vids == 0:
            for rroot, _, rfns in os.walk(src_dir):
                for rfn in rfns:
                    try:
                        quarantine_path(norm_path(os.path.join(rroot, rfn)), reason=f"Leftover in pruned extra folder: {item['folder_name']}")
                    except Exception:
                        pass
            shutil.rmtree(src_dir, ignore_errors=True)

    if series_id:
        trigger_sonarr_rescan_and_rename(int(series_id))

    with SCAN_STATE_LOCK:
        _SCAN_RESULTS["unimported_series"] = [
            u for u in (_SCAN_RESULTS.get("unimported_series") or []) if u["id"] != item["id"]
        ]
        _SCAN_RESULTS["stats"]["unimported_series"] = len(_SCAN_RESULTS.get("unimported_series") or [])

    return {
        "moved": moved,
        "promoted": promoted,
        "quarantined": quarantined,
        "message": f"Reconciled {item['folder_name']}: {moved} moved, {promoted} upgraded, {quarantined} inferior quarantined, folder pruned.",
    }


def _run_rescue_stale_season(
    job_id: str,
    item: Dict[str, Any],
    prune_after: bool = True,
    resolve_duplicates: bool = True,
) -> Dict[str, Any]:
    stale_dir = norm_path(item["path"])
    missing_eps = list(item.get("missing_episodes") or [])
    dup_eps = list(item.get("duplicate_episodes") or [])
    series_id = item.get("series_id")
    series_obj = next((s for s in (_SONARR_CACHE.get("series") or []) if s.get("id") == series_id), None) if series_id else None

    moved = 0
    upgraded = 0
    quarantined_dups = 0
    total = max(1, len(missing_eps) + (len(dup_eps) if resolve_duplicates else 0))
    step_idx = 0

    for ep in missing_eps:
        check_job_cancelled(job_id)
        src = norm_path(ep["src_path"])
        dst = norm_path(ep["target_path"])
        if not os.path.exists(src):
            step_idx += 1
            continue
        if is_file_locked(src):
            raise OSError(f"File is locked and cannot be moved right now: {os.path.basename(src)}")

        def _prog(done_b: int, total_b: int, i=step_idx, fn=ep["filename"]):
            base_pct = (i / total) * 75.0
            span = 75.0 / total
            pct = base_pct + (span * (done_b / total_b) if total_b > 0 else span)
            update_job(job_id, progress=pct, message=f"Moving {fn} ({i + 1}/{total})...")

        safe_move_file(src, dst, progress_cb=_prog, cancel_check=lambda: check_job_cancelled(job_id))
        _move_matching_subtitles(src, dst)
        moved += 1
        step_idx += 1

    if resolve_duplicates:
        for ep in dup_eps:
            check_job_cancelled(job_id)
            src = norm_path(ep["src_path"])
            existing_fp = norm_path(str(ep.get("existing_path") or ""))
            dst = norm_path(ep["target_path"])
            if not os.path.exists(src):
                step_idx += 1
                continue
            if is_file_locked(src) or (existing_fp and os.path.exists(existing_fp) and is_file_locked(existing_fp)):
                raise OSError(f"File is locked and cannot be reconciled right now: {os.path.basename(src)}")
            update_job(job_id, progress=min(78.0, (step_idx / total) * 75.0), message=f"Comparing duplicate {ep['filename']}...")
            if existing_fp and os.path.exists(existing_fp):
                if _is_candidate_better_than_existing(src, existing_fp, series_obj):
                    quarantine_path(existing_fp, reason=f"Inferior duplicate replaced from redundant season {item['name']}")
                    safe_move_file(src, dst, cancel_check=lambda: check_job_cancelled(job_id))
                    _move_matching_subtitles(src, dst)
                    upgraded += 1
                else:
                    quarantine_path(src, reason=f"Inferior duplicate in redundant season {item['name']}")
                    quarantined_dups += 1
            else:
                safe_move_file(src, dst, cancel_check=lambda: check_job_cancelled(job_id))
                _move_matching_subtitles(src, dst)
                moved += 1
            step_idx += 1

    allow_prune_dir = bool(item.get("prune_dir", True)) and item.get("kind") != "loose_root_files" and (
        norm_key(stale_dir) != norm_key(str(item.get("series_path") or ""))
    )

    remaining_videos = 0
    if allow_prune_dir and os.path.isdir(stale_dir):
        for root, _, fns in os.walk(stale_dir):
            for fn in fns:
                fp = norm_path(os.path.join(root, fn))
                if os.path.splitext(fn)[1].lower() in VIDEO_EXTENSIONS and not is_sample_video_file(fp):
                    remaining_videos += 1
    elif not allow_prune_dir and os.path.isdir(stale_dir):
        # For loose root files, only count remaining video files directly in the series root
        try:
            for entry in os.scandir(stale_dir):
                if entry.is_file(follow_symlinks=False):
                    if os.path.splitext(entry.name)[1].lower() in VIDEO_EXTENSIONS and not is_sample_video_file(entry.path):
                        remaining_videos += 1
        except OSError:
            pass

    pruned = False
    if prune_after and allow_prune_dir and remaining_videos == 0 and os.path.isdir(stale_dir):
        update_job(job_id, progress=85, message="Quarantining leftovers and removing redundant season folder...")
        for root, _, fns in os.walk(stale_dir):
            for fn in fns:
                fp = norm_path(os.path.join(root, fn))
                try:
                    quarantine_path(fp, reason=f"Leftover file in pruned redundant season folder: {item['name']}")
                except Exception:
                    pass
        try:
            shutil.rmtree(stale_dir)
            pruned = True
        except OSError:
            pass

    if series_id:
        update_job(job_id, progress=95, message="Triggering Sonarr RescanSeries & Rename...")
        trigger_sonarr_rescan_and_rename(int(series_id))

    with SCAN_STATE_LOCK:
        if pruned or remaining_videos == 0:
            _SCAN_RESULTS["stale_season_folders"] = [
                s for s in (_SCAN_RESULTS.get("stale_season_folders") or []) if s["id"] != item["id"]
            ]
        else:
            for s in (_SCAN_RESULTS.get("stale_season_folders") or []):
                if s["id"] == item["id"]:
                    s["missing_episodes"] = []
                    s["missing_count"] = 0
                    s["video_count"] = remaining_videos
        _SCAN_RESULTS["stats"]["stale_season_folders"] = len(_SCAN_RESULTS.get("stale_season_folders") or [])

    if pruned:
        msg = (
            f"Consolidated {item['name']}: {moved} moved, {upgraded} upgraded, "
            f"{quarantined_dups} inferior quarantined, and redundant folder pruned."
        )
    elif remaining_videos > 0:
        msg = f"Moved {moved} missing episode(s); {remaining_videos} video(s) left in {item['name']}."
    else:
        msg = f"Moved & renamed {moved} episode(s) ({upgraded} upgraded, {quarantined_dups} inferior quarantined) from {item['name']}."
    return {"moved": moved, "upgraded": upgraded, "quarantined": quarantined_dups, "pruned": pruned, "remaining_videos": remaining_videos, "message": msg}


def _run_repair_episodes(job_id: str, items: List[Dict[str, Any]]) -> Dict[str, Any]:
    """Repairs mangled '- F...' filenames and wrong-season episode placements."""
    repaired = 0
    upgraded = 0
    quarantined = 0
    repaired_ids: Set[str] = set()
    touched_series_ids: Set[int] = set()
    total = max(1, len(items))

    for idx, item in enumerate(items):
        check_job_cancelled(job_id)
        src = norm_path(str(item.get("src_path") or ""))
        series_path = norm_path(str(item.get("series_path") or ""))
        series_id = item.get("series_id")
        series_obj = next((s for s in (_SONARR_CACHE.get("series") or []) if s.get("id") == series_id), None) if series_id else None
        if not src or not os.path.exists(_win_long_path(src)):
            repaired_ids.add(str(item.get("id") or ""))
            continue
        if is_file_locked(src):
            LOGGER.warning("Skipping locked file during episode repair: %s", src)
            continue
        ep_meta = parse_episode_metadata(src)
        ext = os.path.splitext(src)[1].lower()
        qual = inspect_video_quality(src, use_mediainfo=True)
        t_season = format_season_folder(ep_meta.get("season")) if ep_meta.get("season") is not None else os.path.basename(os.path.dirname(src))
        t_season_dir = norm_path(os.path.join(series_path, t_season)) if series_path else os.path.dirname(src)
        t_name = format_sonarr_episode_name(series_obj, ep_meta, qual["quality_label"], ext, max_dir_len=len(t_season_dir))
        dst = norm_path(os.path.join(t_season_dir, t_name))

        existing_fp = norm_path(str(item.get("existing_target") or ""))
        if not existing_fp and os.path.exists(_win_long_path(dst)) and norm_key(dst) != norm_key(src):
            existing_fp = dst

        if existing_fp and os.path.exists(_win_long_path(existing_fp)) and norm_key(existing_fp) != norm_key(src):
            if _is_candidate_better_than_existing(src, existing_fp, series_obj):
                quarantine_path(existing_fp, reason="Inferior duplicate replaced during episode repair")
                safe_move_file(src, dst, cancel_check=lambda: check_job_cancelled(job_id))
                _move_matching_subtitles(src, dst)
                upgraded += 1
            else:
                quarantine_path(src, reason="Inferior mangled/misplaced duplicate quarantined during repair")
                quarantined += 1
        elif norm_key(src) != norm_key(dst):
            safe_move_file(src, dst, cancel_check=lambda: check_job_cancelled(job_id))
            _move_matching_subtitles(src, dst)
            repaired += 1

        repaired_ids.add(str(item.get("id") or ""))
        if series_id:
            touched_series_ids.add(int(series_id))
        update_job(job_id, progress=10 + ((idx + 1) / total) * 80, message=f"Repaired {idx + 1}/{total}: {os.path.basename(src)}")

    for sid in touched_series_ids:
        trigger_sonarr_rescan_and_rename(sid)

    with SCAN_STATE_LOCK:
        _SCAN_RESULTS["malformed_episodes"] = [
            m for m in (_SCAN_RESULTS.get("malformed_episodes") or []) if m["id"] not in repaired_ids
        ]
        _SCAN_RESULTS["stats"]["malformed_episodes"] = len(_SCAN_RESULTS.get("malformed_episodes") or [])

    return {
        "repaired": repaired,
        "upgraded": upgraded,
        "quarantined": quarantined,
        "message": f"Repaired {repaired} episode(s), upgraded {upgraded}, quarantined {quarantined} inferior duplicate(s).",
    }


def _run_full_library_maintenance(job_id: str, rescan_after: bool = True) -> Dict[str, Any]:
    """
    Unified one-click Full Library Maintenance sweep:
    1. Consolidates & prunes redundant season folders, loose root episodes & nested release folders,
    2. Repairs mangled '- F...' filenames & wrong-season episode placements,
    3. Reconciles & prunes duplicate series folders against tracked Sonarr series,
    4. Prunes eligible non-tracked empty folders,
    5. Purges expired Quarantine items when retention > 0,
    6. Leaves unknown NOT IN SONARR shows untouched for user import.
    """
    with SCAN_STATE_LOCK:
        has_scan = bool(_SCAN_RESULTS.get("last_scan_at"))
    if not has_scan:
        update_job(job_id, progress=5, message="Running library scan before maintenance...")
        run_full_scan(job_id=job_id)

    with SCAN_STATE_LOCK:
        stale_list = list(_SCAN_RESULTS.get("stale_season_folders") or [])
        malformed_list = list(_SCAN_RESULTS.get("malformed_episodes") or [])
        dup_series_list = [u for u in (_SCAN_RESULTS.get("unimported_series") or []) if u.get("status") == "duplicate_series_folder"]
        empty_paths = [e["path"] for e in (_SCAN_RESULTS.get("empty_folders") or []) if not e.get("sonarr_tracked")]

    stale_done = 0
    for idx, item in enumerate(stale_list):
        check_job_cancelled(job_id)
        update_job(job_id, progress=15 + (idx / max(1, len(stale_list))) * 20, message=f"Consolidating {item['name']}...")
        try:
            _run_rescue_stale_season(job_id, item, prune_after=True, resolve_duplicates=True)
            stale_done += 1
        except Exception as exc:
            LOGGER.warning("Maintenance skipped stale folder '%s': %s", item.get("name"), exc)

    repaired_cnt = 0
    if malformed_list:
        check_job_cancelled(job_id)
        update_job(job_id, progress=40, message=f"Repairing {len(malformed_list)} mangled/wrong-season episode(s)...")
        try:
            r_out = _run_repair_episodes(job_id, malformed_list)
            repaired_cnt = int(r_out.get("repaired", 0)) + int(r_out.get("upgraded", 0)) + int(r_out.get("quarantined", 0))
        except Exception as exc:
            LOGGER.warning("Maintenance episode repair error: %s", exc)

    reconciled_cnt = 0
    for idx, u_item in enumerate(dup_series_list):
        check_job_cancelled(job_id)
        update_job(job_id, progress=55 + (idx / max(1, len(dup_series_list))) * 20, message=f"Reconciling {u_item['folder_name']}...")
        try:
            _run_reconcile_unimported_series(job_id, u_item)
            reconciled_cnt += 1
        except Exception as exc:
            LOGGER.warning("Maintenance skipped duplicate series '%s': %s", u_item.get("folder_name"), exc)

    pruned_empty_cnt = 0
    if empty_paths:
        check_job_cancelled(job_id)
        update_job(job_id, progress=78, message=f"Pruning {len(empty_paths)} empty folder(s)...")
        try:
            p_out = _run_prune_empty(job_id, empty_paths)
            pruned_empty_cnt = int(p_out.get("pruned", 0))
        except Exception as exc:
            LOGGER.warning("Maintenance empty folder prune error: %s", exc)

    q_out = purge_expired_quarantine_items()
    q_purged = int(q_out.get("purged", 0))

    if rescan_after:
        update_job(job_id, progress=88, message="Refreshing scan results after maintenance...")
        run_full_scan(job_id=job_id)

    summary = (
        f"{stale_done} structure item(s) consolidated, {repaired_cnt} episode(s) repaired, "
        f"{reconciled_cnt} duplicate series folder(s) reconciled, {pruned_empty_cnt} empty folder(s) pruned"
        + (f", {q_purged} expired quarantine item(s) purged" if q_purged else "")
    )
    return {
        "stale_consolidated": stale_done,
        "episodes_repaired": repaired_cnt,
        "duplicate_series_reconciled": reconciled_cnt,
        "empty_pruned": pruned_empty_cnt,
        "quarantine_purged": q_purged,
        "summary": summary,
        "message": f"Full Library Maintenance complete: {summary}.",
    }


def _run_prune_empty(job_id: str, paths: List[str]) -> Dict[str, Any]:
    pruned = 0
    for idx, folder in enumerate(paths):
        check_job_cancelled(job_id)
        update_job(job_id, progress=(idx / max(1, len(paths))) * 90, message=f"Pruning {os.path.basename(folder)}...")
        if not os.path.isdir(folder):
            continue
        # Quarantine leftover non-video files first for reversibility
        for root, _, fns in os.walk(folder):
            for fn in fns:
                fp = norm_path(os.path.join(root, fn))
                try:
                    quarantine_path(fp, reason="Leftover non-video file in pruned folder")
                except Exception:
                    pass
        try:
            shutil.rmtree(folder)
            pruned += 1
        except OSError:
            pass
    with SCAN_STATE_LOCK:
        pruned_keys = {norm_key(p) for p in paths}
        _SCAN_RESULTS["empty_folders"] = [e for e in _SCAN_RESULTS["empty_folders"] if norm_key(e["path"]) not in pruned_keys]
        _SCAN_RESULTS["stats"]["empty_folders"] = len(_SCAN_RESULTS["empty_folders"])
    return {"pruned": pruned, "message": f"Pruned {pruned} empty/no-video folder(s)."}


def _run_bulk_delete_series(job_id: str, series_ids: List[int], add_exclusion: bool) -> Dict[str, Any]:
    deleted = 0
    for idx, sid in enumerate(series_ids):
        check_job_cancelled(job_id)
        update_job(job_id, progress=(idx / max(1, len(series_ids))) * 90, message=f"Processing series #{sid}...")
        sobj = sonarr_request(f"/api/v3/series/{sid}")
        spath = norm_path(str(sobj.get("path") or ""))
        if spath and os.path.isdir(spath):
            quarantine_path(spath, reason=f"Bulk deleted series: {sobj.get('title')}")
        excl = "true" if add_exclusion else "false"
        sonarr_request(f"/api/v3/series/{sid}?deleteFiles=false&addImportListExclusion={excl}", method="DELETE")
        deleted += 1
    try:
        sync_sonarr_state(auto_merge_roots=False)
    except Exception:
        pass
    return {"deleted": deleted, "message": f"Quarantined and removed {deleted} series from Sonarr."}


def get_series_seasons_detail(series_id: int) -> Dict[str, Any]:
    """Fetches a Sonarr series' seasons with Sonarr stats and on-disk folder/size inspection."""
    sobj = sonarr_request(f"/api/v3/series/{int(series_id)}")
    if not isinstance(sobj, dict):
        raise ValueError(f"Series #{series_id} not found in Sonarr.")
    spath = norm_path(str(sobj.get("path") or ""))
    ep_files = []
    try:
        ep_files = sonarr_request(f"/api/v3/episodefile?seriesId={int(series_id)}") or []
    except Exception:
        ep_files = []

    files_by_season: Dict[int, List[Dict[str, Any]]] = {}
    for ef in ep_files:
        if isinstance(ef, dict) and ef.get("seasonNumber") is not None:
            files_by_season.setdefault(int(ef["seasonNumber"]), []).append(ef)

    seasons_out: List[Dict[str, Any]] = []
    for s in (sobj.get("seasons") or []):
        if not isinstance(s, dict) or s.get("seasonNumber") is None:
            continue
        snum = int(s["seasonNumber"])
        stats = s.get("statistics") or {}
        folder_name = format_season_folder(snum)
        folder_path = norm_path(os.path.join(spath, folder_name)) if spath else ""
        exists_on_disk = bool(folder_path and os.path.isdir(_win_long_path(folder_path)))
        ef_list = files_by_season.get(snum) or []
        ep_count = int(stats.get("episodeFileCount") or len(ef_list))
        size_bytes = int(stats.get("sizeOnDisk") or sum(int(x.get("size") or 0) for x in ef_list))
        if exists_on_disk and size_bytes == 0:
            size_bytes = _dir_size_bytes(folder_path)
        seasons_out.append(
            {
                "seasonNumber": snum,
                "label": folder_name,
                "monitored": bool(s.get("monitored", False)),
                "episodeFileCount": ep_count,
                "totalEpisodeCount": int(stats.get("totalEpisodeCount") or 0),
                "sizeOnDisk": size_bytes,
                "folderPath": folder_path,
                "existsOnDisk": exists_on_disk,
            }
        )
    seasons_out.sort(key=lambda x: x["seasonNumber"])
    return {
        "series": {
            "id": sobj.get("id"),
            "title": sobj.get("title", ""),
            "year": sobj.get("year"),
            "path": spath,
            "monitored": bool(sobj.get("monitored", False)),
        },
        "seasons": seasons_out,
    }


def _run_remove_seasons(
    job_id: str,
    series_id: int,
    season_numbers: List[int],
    unmonitor_seasons: bool = True,
) -> Dict[str, Any]:
    """Quarantines selected season files/folders on disk, optionally unmonitors them in Sonarr, and rescans."""
    target_nums = sorted({int(x) for x in season_numbers})
    if not target_nums:
        raise ValueError("No seasons selected for removal.")

    sobj = sonarr_request(f"/api/v3/series/{int(series_id)}")
    if not isinstance(sobj, dict):
        raise ValueError(f"Series #{series_id} not found in Sonarr.")
    title = str(sobj.get("title") or f"Series #{series_id}")
    spath = norm_path(str(sobj.get("path") or ""))

    cfg = load_config(include_secrets=True)
    try:
        active_torrents, _ = get_active_torrent_paths(cfg)
    except Exception:
        active_torrents = set()

    ep_files = []
    try:
        ep_files = sonarr_request(f"/api/v3/episodefile?seriesId={int(series_id)}") or []
    except Exception:
        ep_files = []

    target_set = set(target_nums)
    paths_to_quarantine: List[str] = []
    season_dirs_to_quarantine: List[str] = []

    for snum in target_nums:
        if spath:
            sdir = norm_path(os.path.join(spath, format_season_folder(snum)))
            if os.path.isdir(_win_long_path(sdir)):
                season_dirs_to_quarantine.append(sdir)
    sdir_keys = {norm_key(d) for d in season_dirs_to_quarantine}

    for ef in ep_files:
        if isinstance(ef, dict) and ef.get("seasonNumber") is not None and int(ef["seasonNumber"]) in target_set:
            fp = norm_path(str(ef.get("path") or ""))
            if fp and os.path.exists(_win_long_path(fp)):
                # Skip individual files already inside a season directory we will quarantine as a whole
                if not any(norm_key(fp).startswith(dk + "\\") for dk in sdir_keys):
                    paths_to_quarantine.append(fp)

    # Pre-check seeding and locks on every file to be quarantined
    for d in season_dirs_to_quarantine:
        for root, _, fns in os.walk(_win_long_path(d)):
            for fn in fns:
                fp = norm_path(os.path.join(root, fn))
                if is_path_seeding(fp, active_torrents):
                    raise OSError(f"Cannot remove season: file is actively seeding ({os.path.basename(fp)}).")
                if is_file_locked(fp):
                    raise OSError(f"Cannot remove season: file is locked ({os.path.basename(fp)}).")
    for fp in paths_to_quarantine:
        if is_path_seeding(fp, active_torrents):
            raise OSError(f"Cannot remove season: file is actively seeding ({os.path.basename(fp)}).")
        if is_file_locked(fp):
            raise OSError(f"Cannot remove season: file is locked ({os.path.basename(fp)}).")

    quarantined_cnt = 0
    all_targets = season_dirs_to_quarantine + paths_to_quarantine
    for idx, tp in enumerate(all_targets):
        check_job_cancelled(job_id)
        update_job(job_id, progress=10 + ((idx + 1) / max(1, len(all_targets))) * 65, message=f"Quarantining {os.path.basename(tp)}...")
        quarantine_path(tp, reason=f"Removed season from Companion: {title}")
        quarantined_cnt += 1

    if unmonitor_seasons and isinstance(sobj.get("seasons"), list):
        update_job(job_id, progress=82, message=f"Unmonitoring {len(target_nums)} season(s) in Sonarr...")
        put_payload = dict(sobj)
        for ro_key in ("statistics", "movieFile", "collection"):
            put_payload.pop(ro_key, None)
        new_seasons = []
        for s in (put_payload.get("seasons") or []):
            s_copy = dict(s)
            s_copy.pop("statistics", None)
            if s_copy.get("seasonNumber") is not None and int(s_copy["seasonNumber"]) in target_set:
                s_copy["monitored"] = False
            new_seasons.append(s_copy)
        put_payload["seasons"] = new_seasons
        sonarr_request(f"/api/v3/series/{int(series_id)}", method="PUT", payload=put_payload)

    update_job(job_id, progress=92, message="Triggering Sonarr RescanSeries...")
    trigger_sonarr_rescan(int(series_id))
    try:
        sync_sonarr_state(auto_merge_roots=False)
    except Exception:
        pass

    return {
        "series_id": int(series_id),
        "removed_seasons": target_nums,
        "quarantined_count": quarantined_cnt,
        "unmonitored": unmonitor_seasons,
        "message": (
            f"Removed {len(target_nums)} season(s) from {title} ({quarantined_cnt} item(s) quarantined"
            + (", unmonitored in Sonarr" if unmonitor_seasons else "")
            + ")."
        ),
    }


def _run_remove_unimported_series(
    job_id: str,
    item: Dict[str, Any],
    season_folders: Optional[List[str]] = None,
) -> Dict[str, Any]:
    """Quarantines an unimported series folder (or specific season subfolders inside it)."""
    src_dir = norm_path(str(item.get("path") or ""))
    if not src_dir or not os.path.isdir(_win_long_path(src_dir)):
        raise FileNotFoundError(f"Unimported series folder not found: {src_dir}")

    cfg = load_config(include_secrets=True)
    try:
        active_torrents, _ = get_active_torrent_paths(cfg)
    except Exception:
        active_torrents = set()

    targets: List[str] = []
    if season_folders:
        for sf in season_folders:
            cand = norm_path(os.path.join(src_dir, os.path.basename(str(sf))))
            if os.path.isdir(_win_long_path(cand)):
                targets.append(cand)
    else:
        targets = [src_dir]

    if not targets:
        raise ValueError("No matching folders found to remove.")

    for t in targets:
        for root, _, fns in os.walk(_win_long_path(t)):
            for fn in fns:
                fp = norm_path(os.path.join(root, fn))
                if is_path_seeding(fp, active_torrents):
                    raise OSError(f"Cannot remove folder: file is actively seeding ({os.path.basename(fp)}).")
                if is_file_locked(fp):
                    raise OSError(f"Cannot remove folder: file is locked ({os.path.basename(fp)}).")

    quarantined = 0
    for idx, t in enumerate(targets):
        check_job_cancelled(job_id)
        update_job(job_id, progress=15 + ((idx + 1) / max(1, len(targets))) * 75, message=f"Quarantining {os.path.basename(t)}...")
        quarantine_path(t, reason=f"Removed unimported series from Companion: {item.get('folder_name', '')}")
        quarantined += 1

    # Check if any video files remain in src_dir
    still_has_video = False
    if os.path.isdir(_win_long_path(src_dir)):
        for root, _, fns in os.walk(_win_long_path(src_dir)):
            for fn in fns:
                if os.path.splitext(fn)[1].lower() in VIDEO_EXTENSIONS and not is_sample_video_file(os.path.join(root, fn)):
                    still_has_video = True
                    break
            if still_has_video:
                break
        if not still_has_video:
            shutil.rmtree(_win_long_path(src_dir), ignore_errors=True)

    if not still_has_video:
        with SCAN_STATE_LOCK:
            _SCAN_RESULTS["unimported_series"] = [
                u for u in (_SCAN_RESULTS.get("unimported_series") or []) if u["id"] != item.get("id")
            ]
            _SCAN_RESULTS["stats"]["unimported_series"] = len(_SCAN_RESULTS.get("unimported_series") or [])

    return {
        "quarantined": quarantined,
        "removed_folder": not still_has_video,
        "message": f"Quarantined {item.get('folder_name', os.path.basename(src_dir))} ({quarantined} item(s)).",
    }


def _run_intake_remove(job_id: str, payload: Dict[str, Any]) -> Dict[str, Any]:
    """Quarantines selected stranded intake episode(s) or an entire season pack and cleans empty intake dirs."""
    file_paths = [norm_path(p) for p in (payload.get("file_paths") or []) if p]
    source_dir = norm_path(str(payload.get("source_dir") or ""))
    intake_root = norm_path(str(payload.get("intake_root") or ""))
    stranded_id = str(payload.get("stranded_id") or "")
    title = str(payload.get("title") or "Intake Item")
    remove_all = bool(payload.get("remove_all_in_bucket", False))

    cfg = load_config(include_secrets=True)
    stop_roots = {norm_key(p) for p in (cfg.get("library_folders") or []) + (cfg.get("intake_folders") or []) if p}
    if cfg.get("default_staging_folder"):
        stop_roots.add(norm_key(cfg["default_staging_folder"]))
    if intake_root:
        stop_roots.add(norm_key(intake_root))

    try:
        active_torrents, _ = get_active_torrent_paths(cfg)
    except Exception:
        active_torrents = set()

    for fp in file_paths:
        if os.path.exists(_win_long_path(fp)):
            if is_path_seeding(fp, active_torrents):
                raise OSError(f"Cannot remove stranded intake: file is actively seeding ({os.path.basename(fp)}).")
            if is_file_locked(fp):
                raise OSError(f"Cannot remove stranded intake: file is locked ({os.path.basename(fp)}).")

    removed_cnt = 0
    removed_keys: Set[str] = set()
    for idx, fp in enumerate(file_paths):
        check_job_cancelled(job_id)
        if not os.path.exists(_win_long_path(fp)):
            removed_keys.add(norm_key(fp))
            continue
        update_job(job_id, progress=10 + ((idx + 1) / max(1, len(file_paths))) * 65, message=f"Quarantining {os.path.basename(fp)}...")
        # Quarantine matching subtitles alongside the video file
        src_dir = os.path.dirname(fp)
        src_stem = os.path.splitext(os.path.basename(fp))[0].lower()
        if os.path.isdir(_win_long_path(src_dir)):
            try:
                for sub_fn in os.listdir(_win_long_path(src_dir)):
                    sub_fp = norm_path(os.path.join(src_dir, sub_fn))
                    sub_ext = os.path.splitext(sub_fn)[1].lower()
                    if sub_ext in SUBTITLE_EXTENSIONS and sub_fn.lower().startswith(src_stem):
                        try:
                            quarantine_path(sub_fp, reason=f"Stranded intake subtitle removed: {title}")
                        except Exception:
                            pass
            except OSError:
                pass
        quarantine_path(fp, reason=f"Stranded intake removed: {title}")
        removed_cnt += 1
        removed_keys.add(norm_key(fp))

    # Clean leftover clutter & empty ancestors if source_dir is a subfolder of intake_root and has no remaining videos
    if source_dir and norm_key(source_dir) != norm_key(intake_root) and os.path.isdir(_win_long_path(source_dir)):
        rem_vids = 0
        for root, _, fns in os.walk(_win_long_path(source_dir)):
            for fn in fns:
                fp = norm_path(os.path.join(root, fn))
                if os.path.splitext(fn)[1].lower() in VIDEO_EXTENSIONS and not is_sample_video_file(fp):
                    rem_vids += 1
        if rem_vids == 0:
            if remove_all:
                update_job(job_id, progress=85, message="Cleaning leftover intake clutter...")
                for root, _, fns in os.walk(_win_long_path(source_dir)):
                    for fn in fns:
                        fp = norm_path(os.path.join(root, fn))
                        try:
                            quarantine_path(fp, reason=f"Leftover intake clutter removed: {title}")
                        except Exception:
                            pass
            _prune_empty_ancestors(source_dir, stop_roots)

    with SCAN_STATE_LOCK:
        updated_stranded: List[Dict[str, Any]] = []
        for s in (_SCAN_RESULTS.get("stranded") or []):
            if s["id"] != stranded_id:
                updated_stranded.append(s)
                continue
            rem_files = [f for f in (s.get("files") or []) if norm_key(str(f.get("path") or "")) not in removed_keys]
            if not rem_files:
                continue
            s_copy = dict(s)
            s_copy["files"] = rem_files
            s_copy["kind"] = "season_pack" if len(rem_files) > 1 else "episode"
            s_copy["episode_summary"] = (
                f"{len(rem_files)} episodes"
                if len(rem_files) > 1
                else str((rem_files[0].get("ep_meta") or {}).get("key") or "")
            )
            s_copy["total_bytes"] = sum(int(f.get("size_bytes") or 0) for f in rem_files)
            updated_stranded.append(s_copy)
        _SCAN_RESULTS["stranded"] = updated_stranded
        _SCAN_RESULTS["stats"]["stranded_items"] = len(updated_stranded)

    return {
        "removed": removed_cnt,
        "message": f"Quarantined {removed_cnt} stranded intake file(s) from {title}.",
    }


# ---------------------------------------------------------------------------
# Entrypoint
# ---------------------------------------------------------------------------

def ensure_dependencies() -> None:
    """Install missing runtime libraries (pymediainfo, send2trash) automatically via pip."""
    global MediaInfo, HAS_PYMEDIAINFO, send2trash, HAS_SEND2TRASH
    if IS_FROZEN or "--no-auto-install" in sys.argv or os.environ.get("SC_NO_AUTO_INSTALL") == "1":
        return
    required = [
        ("pymediainfo", "pymediainfo>=6.1.0"),
        ("send2trash", "send2trash>=1.8.3"),
    ]
    missing = [spec for mod, spec in required if importlib.util.find_spec(mod) is None]
    if not missing:
        return
    LOGGER.info("Missing Python libraries detected (%s). Attempting automatic pip install...", ", ".join(missing))
    try:
        proc = subprocess.run(
            [sys.executable, "-m", "pip", "install", "--quiet", "--disable-pip-version-check", *missing],
            capture_output=True,
            text=True,
            timeout=90,
            creationflags=0x08000000 if os.name == "nt" else 0,
        )
        if proc.returncode == 0:
            LOGGER.info("Successfully installed missing libraries: %s", ", ".join(missing))
        else:
            LOGGER.warning("pip install returned exit code %d: %s", proc.returncode, (proc.stderr or proc.stdout or "").strip()[:300])
    except Exception as exc:
        LOGGER.warning("Automatic library installation skipped/failed: %s", exc)

    if not HAS_PYMEDIAINFO:
        try:
            from pymediainfo import MediaInfo as _MI  # type: ignore
            MediaInfo = _MI
            HAS_PYMEDIAINFO = True
        except Exception:
            pass
    if not HAS_SEND2TRASH:
        try:
            from send2trash import send2trash as _S2T  # type: ignore
            send2trash = _S2T
            HAS_SEND2TRASH = True
        except Exception:
            pass


def _shutdown_existing_instance(host: str, port: int, timeout_s: float = 8.0) -> None:
    """Gracefully shut down any previous Sonarr Companion instance listening on host:port."""
    health_url = f"http://{host}:{port}/api/health"
    shutdown_url = f"http://{host}:{port}/api/shutdown"
    try:
        with urllib.request.urlopen(health_url, timeout=0.5) as resp:
            if resp.status != 200:
                return
            info = json.loads(resp.read().decode("utf-8", errors="replace"))
            if info.get("app") != APP_NAME:
                return
    except Exception:
        return

    LOGGER.info("Existing %s session detected on http://%s:%d — requesting graceful shutdown...", APP_NAME, host, port)
    try:
        req = urllib.request.Request(
            shutdown_url,
            data=json.dumps({"force": False}).encode("utf-8"),
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=3.0):
            pass
    except urllib.error.HTTPError as exc:
        if exc.code == 409:
            if "--force-restart" in sys.argv:
                LOGGER.warning("Previous session has active jobs running (HTTP 409); forcing shutdown (--force-restart).")
                req_f = urllib.request.Request(
                    shutdown_url,
                    data=json.dumps({"force": True}).encode("utf-8"),
                    headers={"Content-Type": "application/json"},
                    method="POST",
                )
                try:
                    with urllib.request.urlopen(req_f, timeout=3.0):
                        pass
                except Exception:
                    pass
            else:
                LOGGER.warning("Previous session has active jobs running (HTTP 409); keeping existing session active.")
                if "--no-browser" not in sys.argv and os.environ.get("SC_NO_BROWSER") != "1":
                    _open_dashboard_tab(f"http://{host}:{port}")
                sys.exit(0)
    except Exception:
        pass

    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(health_url, timeout=0.6):
                time.sleep(0.35)
        except Exception:
            LOGGER.info("Previous %s session stopped cleanly.", APP_NAME)
            time.sleep(0.3)
            return
    LOGGER.warning("Timed out waiting for previous %s session to release port %d.", APP_NAME, port)


def _auto_sync_sonarr_on_startup() -> None:
    """Automatically sync with Sonarr on startup if URL and API key are configured."""
    try:
        cfg = load_config(include_secrets=True)
        url = str(cfg.get("sonarr_url") or "").strip()
        api_key = str(cfg.get("sonarr_api_key") or "").strip()
        if not url or not api_key:
            LOGGER.info("Startup Sonarr auto-sync skipped (Sonarr URL or API key not configured).")
            return
        res = sync_sonarr_state(auto_merge_roots=True)
        LOGGER.info(
            "Startup Sonarr auto-sync succeeded (%s %s): %d series, %d root folder(s).",
            res.get("app_name", "Sonarr"),
            res.get("version", ""),
            res.get("series_count", 0),
            res.get("root_folder_count", 0),
        )
    except Exception as exc:
        LOGGER.warning("Startup Sonarr auto-sync failed (Sonarr unreachable or misconfigured): %s", exc)


def _focus_existing_browser_window(title_keyword: str = APP_NAME) -> bool:
    """Attempts to bring an existing browser window containing title_keyword to the foreground on Windows."""
    if os.name != "nt":
        return False
    found_hwnds: List[int] = []
    try:
        user32 = ctypes.windll.user32
        WNDENUMPROC = ctypes.WINFUNCTYPE(ctypes.wintypes.BOOL, ctypes.wintypes.HWND, ctypes.wintypes.LPARAM)
        needle = title_keyword.lower()

        def _enum_cb(hwnd, _lparam):
            if user32.IsWindowVisible(hwnd):
                length = user32.GetWindowTextLengthW(hwnd)
                if length > 0:
                    buf = ctypes.create_unicode_buffer(length + 1)
                    user32.GetWindowTextW(hwnd, buf, length + 1)
                    low = buf.value.lower()
                    if needle in low and "log console" not in low:
                        found_hwnds.append(hwnd)
                        return False
            return True

        user32.EnumWindows(WNDENUMPROC(_enum_cb), 0)
        if found_hwnds:
            hwnd = found_hwnds[0]
            if user32.IsIconic(hwnd):
                user32.ShowWindow(hwnd, 9)  # SW_RESTORE
            user32.SetForegroundWindow(hwnd)
            return True
    except Exception:
        return False
    return False


def _open_dashboard_tab(url: str) -> None:
    try:
        if _focus_existing_browser_window(APP_NAME):
            LOGGER.info("Focused existing browser window for %s.", APP_NAME)
            return
        opened = webbrowser.open_new_tab(url)
        if not opened and os.name == "nt":
            os.startfile(url)
        LOGGER.info("Opened dashboard in default browser: %s", url)
    except Exception as exc:
        LOGGER.warning("Could not open browser tab automatically: %s", exc)


def _open_or_reuse_dashboard_tab(url: str, wait_seconds: float = 3.8) -> None:
    """
    Waits briefly for an already-open dashboard tab to reconnect and auto-refresh.
    If an existing tab reconnects, focuses its browser window instead of opening a duplicate tab.
    """
    _focus_existing_browser_window(APP_NAME)
    if _CLIENT_CONNECTED_EVENT.wait(timeout=wait_seconds):
        LOGGER.info("Reused and refreshed existing browser tab for %s (skipped opening duplicate tab).", APP_NAME)
        _focus_existing_browser_window(APP_NAME)
        return
    if _SHUTDOWN_EVENT.is_set():
        return
    try:
        opened = webbrowser.open(url, new=2)
        if not opened and os.name == "nt":
            os.startfile(url)
        LOGGER.info("Opened dashboard in default browser: %s", url)
    except Exception as exc:
        LOGGER.warning("Could not open browser tab automatically: %s", exc)


# --- Windows Notification Area (System Tray) & Log Console Controller ---
_TRAY_GLYPHS = {
    "R": [
        "1111100",
        "1100110",
        "1100011",
        "1100110",
        "1111100",
        "1101100",
        "1100110",
        "1100011",
        "1100011",
    ],
    "S": [
        "0111110",
        "1100011",
        "1100000",
        "0111100",
        "0001110",
        "0000011",
        "0000011",
        "1100011",
        "0111110",
    ],
    "P": [
        "1111100",
        "1100110",
        "1100011",
        "1100110",
        "1111100",
        "1100000",
        "1100000",
        "1100000",
        "1100000",
    ],
}


def _create_brand_hicon(bg_rgb: Tuple[int, int, int], fg_rgb: Tuple[int, int, int], letter: str) -> Any:
    """Creates a 32x32 32-bit ARGB Win32 HICON with a rounded brand badge and bold letter."""
    if os.name != "nt":
        return None
    try:
        wintypes = ctypes.wintypes
        user32 = ctypes.windll.user32
        gdi32 = ctypes.windll.gdi32

        class BITMAPINFOHEADER(ctypes.Structure):
            _fields_ = [
                ("biSize", wintypes.DWORD),
                ("biWidth", wintypes.LONG),
                ("biHeight", wintypes.LONG),
                ("biPlanes", wintypes.WORD),
                ("biBitCount", wintypes.WORD),
                ("biCompression", wintypes.DWORD),
                ("biSizeImage", wintypes.DWORD),
                ("biXPelsPerMeter", wintypes.LONG),
                ("biYPelsPerMeter", wintypes.LONG),
                ("biClrUsed", wintypes.DWORD),
                ("biClrImportant", wintypes.DWORD),
            ]

        class ICONINFO(ctypes.Structure):
            _fields_ = [
                ("fIcon", wintypes.BOOL),
                ("xHotspot", wintypes.DWORD),
                ("yHotspot", wintypes.DWORD),
                ("hbmMask", wintypes.HBITMAP),
                ("hbmColor", wintypes.HBITMAP),
            ]

        gdi32.CreateDIBSection.argtypes = [
            wintypes.HDC, ctypes.c_void_p, wintypes.UINT,
            ctypes.POINTER(ctypes.c_void_p), wintypes.HANDLE, wintypes.DWORD,
        ]
        gdi32.CreateDIBSection.restype = wintypes.HBITMAP
        gdi32.CreateBitmap.argtypes = [ctypes.c_int, ctypes.c_int, wintypes.UINT, wintypes.UINT, ctypes.c_void_p]
        gdi32.CreateBitmap.restype = wintypes.HBITMAP
        gdi32.DeleteObject.argtypes = [wintypes.HGDIOBJ]
        gdi32.DeleteObject.restype = wintypes.BOOL
        user32.CreateIconIndirect.argtypes = [ctypes.POINTER(ICONINFO)]
        user32.CreateIconIndirect.restype = wintypes.HICON

        size = 32
        bmi = BITMAPINFOHEADER()
        bmi.biSize = ctypes.sizeof(BITMAPINFOHEADER)
        bmi.biWidth = size
        bmi.biHeight = -size
        bmi.biPlanes = 1
        bmi.biBitCount = 32
        bmi.biCompression = 0

        bits_ptr = ctypes.c_void_p()
        hbm_color = gdi32.CreateDIBSection(None, ctypes.byref(bmi), 0, ctypes.byref(bits_ptr), None, 0)
        if not hbm_color or not bits_ptr.value:
            return None

        br, bg, bb = bg_rgb
        fr, fg, fb = fg_rgb
        buf = bytearray(size * size * 4)
        radius = 6
        for y in range(size):
            for x in range(size):
                dx = max(radius - x, x - (size - 1 - radius), 0)
                dy = max(radius - y, y - (size - 1 - radius), 0)
                if dx * dx + dy * dy <= radius * radius:
                    idx = (y * size + x) * 4
                    buf[idx] = bb
                    buf[idx + 1] = bg
                    buf[idx + 2] = br
                    buf[idx + 3] = 255

        glyph = _TRAY_GLYPHS.get(str(letter).upper(), _TRAY_GLYPHS["S"])
        ox, oy = 9, 7
        for gy, row in enumerate(glyph):
            for gx, ch in enumerate(row):
                if ch == "1":
                    for sy in range(2):
                        for sx in range(2):
                            px, py = ox + gx * 2 + sx, oy + gy * 2 + sy
                            if 0 <= px < size and 0 <= py < size:
                                idx = (py * size + px) * 4
                                buf[idx] = fb
                                buf[idx + 1] = fg
                                buf[idx + 2] = fr
                                buf[idx + 3] = 255

        ctypes.memmove(bits_ptr.value, (ctypes.c_ubyte * len(buf)).from_buffer(buf), len(buf))
        mask_buf = (ctypes.c_ubyte * (size * 4))()
        hbm_mask = gdi32.CreateBitmap(size, size, 1, 1, ctypes.byref(mask_buf))

        ii = ICONINFO(True, 0, 0, hbm_mask, hbm_color)
        hicon = user32.CreateIconIndirect(ctypes.byref(ii))
        gdi32.DeleteObject(hbm_color)
        if hbm_mask:
            gdi32.DeleteObject(hbm_mask)
        return hicon or None
    except Exception:
        return None


class _WindowsTrayController:
    """Pure Win32 Notification Area (System Tray) icon and console log window controller."""

    def __init__(self, app_name: str, tooltip: str, bg_rgb: Tuple[int, int, int], letter: str, on_open_dashboard: Any, on_exit: Any) -> None:
        self.app_name = app_name
        self.console_title = f"{app_name} — Log Console"
        self.tooltip = str(tooltip)[:127]
        self.bg_rgb = bg_rgb
        self.letter = letter
        self.on_open_dashboard = on_open_dashboard
        self.on_exit = on_exit
        self._hwnd = None
        self._hicon = None
        self._nid = None
        self._tray_added = False
        self._console_hwnd = None
        self._console_hidden = False
        self._wndproc_ref = None
        self._thread: Optional[threading.Thread] = None
        self._stopped = threading.Event()

    def _resolve_console_hwnd(self) -> Any:
        if os.name != "nt":
            return None
        try:
            wintypes = ctypes.wintypes
            kernel32 = ctypes.windll.kernel32
            user32 = ctypes.windll.user32
            kernel32.GetConsoleWindow.restype = wintypes.HWND
            user32.IsWindowVisible.argtypes = [wintypes.HWND]
            user32.IsWindowVisible.restype = wintypes.BOOL
            user32.GetClassNameW.argtypes = [wintypes.HWND, wintypes.LPWSTR, ctypes.c_int]
            user32.GetClassNameW.restype = ctypes.c_int

            chwnd = kernel32.GetConsoleWindow()
            if chwnd and user32.IsWindowVisible(chwnd):
                return chwnd

            found: List[Any] = []
            needle = self.console_title.lower()
            WNDENUMPROC = ctypes.WINFUNCTYPE(wintypes.BOOL, wintypes.HWND, wintypes.LPARAM)

            def _cb(hwnd, _lp):
                if user32.IsWindowVisible(hwnd):
                    cls_buf = ctypes.create_unicode_buffer(128)
                    user32.GetClassNameW(hwnd, cls_buf, 128)
                    if cls_buf.value in ("ConsoleWindowClass", "CASCADIA_HOSTING_WINDOW_CLASS"):
                        tlen = user32.GetWindowTextLengthW(hwnd)
                        if tlen > 0:
                            tbuf = ctypes.create_unicode_buffer(tlen + 1)
                            user32.GetWindowTextW(hwnd, tbuf, tlen + 1)
                            if needle in tbuf.value.lower():
                                found.append(hwnd)
                                return False
                return True

            user32.EnumWindows(WNDENUMPROC(_cb), 0)
            if found:
                return found[0]
            return chwnd or None
        except Exception:
            return None

    def hide_console(self) -> None:
        if not self._tray_added:
            return
        chwnd = self._console_hwnd or self._resolve_console_hwnd()
        if chwnd:
            self._console_hwnd = chwnd
            try:
                user32 = ctypes.windll.user32
                user32.ShowWindow(chwnd, 6)  # SW_MINIMIZE
                time.sleep(0.06)
                user32.ShowWindow(chwnd, 0)  # SW_HIDE
                self._console_hidden = True
            except Exception:
                pass

    def show_console(self) -> None:
        chwnd = self._console_hwnd or self._resolve_console_hwnd()
        if chwnd:
            self._console_hwnd = chwnd
            try:
                user32 = ctypes.windll.user32
                user32.ShowWindow(chwnd, 9)  # SW_RESTORE
                user32.SetForegroundWindow(chwnd)
                self._console_hidden = False
            except Exception:
                pass

    def start(self) -> None:
        if os.name != "nt" or "--no-tray" in sys.argv:
            return
        try:
            ctypes.windll.kernel32.SetConsoleTitleW(self.console_title)
        except Exception:
            pass
        self._console_hwnd = self._resolve_console_hwnd()
        self._thread = threading.Thread(target=self._run_loop, name="sc_tray_loop", daemon=True)
        self._thread.start()
        atexit.register(self.stop)

    def stop(self) -> None:
        if self._stopped.is_set():
            return
        self._stopped.set()
        if os.name != "nt":
            return
        try:
            if self._tray_added and self._nid is not None:
                ctypes.windll.shell32.Shell_NotifyIconW(2, ctypes.byref(self._nid))
                self._tray_added = False
            if self._hwnd:
                ctypes.windll.user32.PostMessageW(self._hwnd, 0x0010, 0, 0)
        except Exception:
            pass

    def _run_loop(self) -> None:
        try:
            wintypes = ctypes.wintypes
            user32 = ctypes.windll.user32
            shell32 = ctypes.windll.shell32
            kernel32 = ctypes.windll.kernel32

            WNDPROC = ctypes.WINFUNCTYPE(ctypes.c_ssize_t, wintypes.HWND, wintypes.UINT, wintypes.WPARAM, wintypes.LPARAM)

            class WNDCLASSEXW(ctypes.Structure):
                _fields_ = [
                    ("cbSize", wintypes.UINT),
                    ("style", wintypes.UINT),
                    ("lpfnWndProc", WNDPROC),
                    ("cbClsExtra", ctypes.c_int),
                    ("cbWndExtra", ctypes.c_int),
                    ("hInstance", wintypes.HINSTANCE),
                    ("hIcon", wintypes.HICON),
                    ("hCursor", wintypes.HANDLE),
                    ("hbrBackground", wintypes.HBRUSH),
                    ("lpszMenuName", wintypes.LPCWSTR),
                    ("lpszClassName", wintypes.LPCWSTR),
                    ("hIconSm", wintypes.HICON),
                ]

            class GUID(ctypes.Structure):
                _fields_ = [
                    ("Data1", wintypes.DWORD),
                    ("Data2", wintypes.WORD),
                    ("Data3", wintypes.WORD),
                    ("Data4", ctypes.c_ubyte * 8),
                ]

            class NOTIFYICONDATAW(ctypes.Structure):
                _fields_ = [
                    ("cbSize", wintypes.DWORD),
                    ("hWnd", wintypes.HWND),
                    ("uID", wintypes.UINT),
                    ("uFlags", wintypes.UINT),
                    ("uCallbackMessage", wintypes.UINT),
                    ("hIcon", wintypes.HICON),
                    ("szTip", wintypes.WCHAR * 128),
                    ("dwState", wintypes.DWORD),
                    ("dwStateMask", wintypes.DWORD),
                    ("szInfo", wintypes.WCHAR * 256),
                    ("uTimeoutOrVersion", wintypes.UINT),
                    ("szInfoTitle", wintypes.WCHAR * 64),
                    ("dwInfoFlags", wintypes.DWORD),
                    ("guidItem", GUID),
                    ("hBalloonIcon", wintypes.HICON),
                ]

            user32.DefWindowProcW.argtypes = [wintypes.HWND, wintypes.UINT, wintypes.WPARAM, wintypes.LPARAM]
            user32.DefWindowProcW.restype = ctypes.c_ssize_t
            user32.RegisterClassExW.argtypes = [ctypes.POINTER(WNDCLASSEXW)]
            user32.RegisterClassExW.restype = wintypes.ATOM
            user32.CreateWindowExW.argtypes = [
                wintypes.DWORD, wintypes.LPCWSTR, wintypes.LPCWSTR, wintypes.DWORD,
                ctypes.c_int, ctypes.c_int, ctypes.c_int, ctypes.c_int,
                wintypes.HWND, wintypes.HMENU, wintypes.HINSTANCE, ctypes.c_void_p,
            ]
            user32.CreateWindowExW.restype = wintypes.HWND
            user32.SetTimer.argtypes = [wintypes.HWND, ctypes.c_size_t, wintypes.UINT, ctypes.c_void_p]
            user32.SetTimer.restype = ctypes.c_size_t
            user32.KillTimer.argtypes = [wintypes.HWND, ctypes.c_size_t]
            user32.KillTimer.restype = wintypes.BOOL
            user32.CreatePopupMenu.restype = wintypes.HMENU
            user32.AppendMenuW.argtypes = [wintypes.HMENU, wintypes.UINT, ctypes.c_size_t, wintypes.LPCWSTR]
            user32.AppendMenuW.restype = wintypes.BOOL
            user32.SetMenuDefaultItem.argtypes = [wintypes.HMENU, wintypes.UINT, wintypes.UINT]
            user32.SetMenuDefaultItem.restype = wintypes.BOOL
            user32.TrackPopupMenu.argtypes = [
                wintypes.HMENU, wintypes.UINT, ctypes.c_int, ctypes.c_int,
                ctypes.c_int, wintypes.HWND, ctypes.c_void_p,
            ]
            user32.TrackPopupMenu.restype = wintypes.BOOL
            user32.DestroyMenu.argtypes = [wintypes.HMENU]
            user32.DestroyMenu.restype = wintypes.BOOL
            user32.DestroyWindow.argtypes = [wintypes.HWND]
            user32.DestroyWindow.restype = wintypes.BOOL
            user32.DestroyIcon.argtypes = [wintypes.HICON]
            user32.DestroyIcon.restype = wintypes.BOOL
            user32.LoadIconW.argtypes = [wintypes.HINSTANCE, wintypes.LPCWSTR]
            user32.LoadIconW.restype = wintypes.HICON
            user32.GetCursorPos.argtypes = [ctypes.POINTER(wintypes.POINT)]
            user32.GetCursorPos.restype = wintypes.BOOL
            user32.SetForegroundWindow.argtypes = [wintypes.HWND]
            user32.SetForegroundWindow.restype = wintypes.BOOL
            user32.ShowWindow.argtypes = [wintypes.HWND, ctypes.c_int]
            user32.ShowWindow.restype = wintypes.BOOL
            user32.IsIconic.argtypes = [wintypes.HWND]
            user32.IsIconic.restype = wintypes.BOOL
            user32.PostMessageW.argtypes = [wintypes.HWND, wintypes.UINT, wintypes.WPARAM, wintypes.LPARAM]
            user32.PostMessageW.restype = wintypes.BOOL
            user32.PostQuitMessage.argtypes = [ctypes.c_int]
            kernel32.GetModuleHandleW.argtypes = [wintypes.LPCWSTR]
            kernel32.GetModuleHandleW.restype = wintypes.HINSTANCE
            shell32.Shell_NotifyIconW.argtypes = [wintypes.DWORD, ctypes.POINTER(NOTIFYICONDATAW)]
            shell32.Shell_NotifyIconW.restype = wintypes.BOOL

            WM_TRAY = 0x8000 + 20
            WM_TIMER = 0x0113
            WM_CLOSE = 0x0010
            WM_DESTROY = 0x0002
            WM_LBUTTONUP = 0x0202
            WM_LBUTTONDBLCLK = 0x0203
            WM_RBUTTONUP = 0x0205
            ID_OPEN = 1001
            ID_TOGGLE = 1002
            ID_EXIT = 1003

            def _show_menu(hwnd):
                menu = user32.CreatePopupMenu()
                if not menu:
                    return
                try:
                    user32.AppendMenuW(menu, 0x0000, ID_OPEN, "Open Dashboard")
                    user32.SetMenuDefaultItem(menu, ID_OPEN, 0)
                    toggle_lbl = "Show Log Window" if self._console_hidden else "Hide Log Window"
                    user32.AppendMenuW(menu, 0x0000, ID_TOGGLE, toggle_lbl)
                    user32.AppendMenuW(menu, 0x0800, 0, None)
                    user32.AppendMenuW(menu, 0x0000, ID_EXIT, f"Exit {self.app_name}")
                    pt = wintypes.POINT()
                    user32.GetCursorPos(ctypes.byref(pt))
                    user32.SetForegroundWindow(hwnd)
                    cmd = user32.TrackPopupMenu(menu, 0x0100 | 0x0080 | 0x0002, pt.x, pt.y, 0, hwnd, None)
                    user32.PostMessageW(hwnd, 0, 0, 0)
                    if cmd == ID_OPEN:
                        threading.Thread(target=self.on_open_dashboard, daemon=True).start()
                    elif cmd == ID_TOGGLE:
                        if self._console_hidden:
                            self.show_console()
                        else:
                            self.hide_console()
                    elif cmd == ID_EXIT:
                        self.stop()
                        threading.Thread(target=self.on_exit, daemon=True).start()
                finally:
                    user32.DestroyMenu(menu)

            def _wndproc(hwnd, msg, wparam, lparam):
                if msg == WM_TRAY:
                    ev = int(lparam) & 0xFFFF
                    if ev == WM_LBUTTONDBLCLK:
                        threading.Thread(target=self.on_open_dashboard, daemon=True).start()
                    elif ev in (WM_RBUTTONUP, WM_LBUTTONUP):
                        _show_menu(hwnd)
                    return 0
                if msg == WM_TIMER:
                    if not self._console_hidden and self._console_hwnd:
                        try:
                            if user32.IsIconic(self._console_hwnd):
                                user32.ShowWindow(self._console_hwnd, 0)
                                self._console_hidden = True
                        except Exception:
                            pass
                    return 0
                if msg == WM_CLOSE:
                    user32.DestroyWindow(hwnd)
                    return 0
                if msg == WM_DESTROY:
                    user32.KillTimer(hwnd, 1)
                    if self._tray_added and self._nid is not None:
                        shell32.Shell_NotifyIconW(2, ctypes.byref(self._nid))
                        self._tray_added = False
                    user32.PostQuitMessage(0)
                    return 0
                return user32.DefWindowProcW(hwnd, msg, wparam, lparam)

            self._wndproc_ref = WNDPROC(_wndproc)
            hinst = kernel32.GetModuleHandleW(None)
            cls_name = f"ArrCompanionTray_{os.getpid()}_{int(time.time() * 1000)}"
            wc = WNDCLASSEXW()
            wc.cbSize = ctypes.sizeof(WNDCLASSEXW)
            wc.lpfnWndProc = self._wndproc_ref
            wc.hInstance = hinst
            wc.lpszClassName = cls_name
            if not user32.RegisterClassExW(ctypes.byref(wc)):
                return

            hwnd = user32.CreateWindowExW(0, cls_name, self.app_name, 0, 0, 0, 0, 0, None, None, hinst, None)
            if not hwnd:
                return
            self._hwnd = hwnd

            hicon = _create_brand_hicon(self.bg_rgb, (0x18, 0x18, 0x18), self.letter)
            custom_icon = bool(hicon)
            if not hicon:
                hicon = user32.LoadIconW(None, ctypes.cast(32512, wintypes.LPCWSTR))
            self._hicon = hicon

            nid = NOTIFYICONDATAW()
            nid.cbSize = ctypes.sizeof(NOTIFYICONDATAW)
            nid.hWnd = hwnd
            nid.uID = 1
            nid.uFlags = 0x01 | 0x02 | 0x04
            nid.uCallbackMessage = WM_TRAY
            nid.hIcon = hicon
            nid.szTip = self.tooltip
            self._nid = nid

            if shell32.Shell_NotifyIconW(0, ctypes.byref(nid)):
                self._tray_added = True
                self.hide_console()
                user32.SetTimer(hwnd, 1, 350, None)
                msg = wintypes.MSG()
                while user32.GetMessageW(ctypes.byref(msg), None, 0, 0) > 0:
                    user32.TranslateMessage(ctypes.byref(msg))
                    user32.DispatchMessageW(ctypes.byref(msg))
            if custom_icon and hicon:
                user32.DestroyIcon(hicon)
        except Exception as exc:
            LOGGER.warning("Notification area tray unavailable (%s); keeping console window visible.", exc)


def start_server(host: str = BIND_HOST, port: int = BIND_PORT, open_browser: bool = True) -> None:
    global _HTTP_SERVER
    setup_logging()
    sys.excepthook = _log_uncaught_exception
    threading.excepthook = _log_thread_exception

    LOGGER.info("Starting %s %s (Python %s) on http://%s:%d", APP_NAME, APP_VERSION, sys.version.split()[0], host, port)
    LOGGER.info("Database: %s | Logfile: %s | Admin: %s", DB_PATH, LOG_PATH, is_admin())
    ensure_dependencies()
    _shutdown_existing_instance(host, port)
    init_db()
    try:
        startup_cfg = load_config(include_secrets=False)
        if startup_cfg.get("job_hung_auto_purge", True):
            purge_hung_jobs(recover_orphaned_on_startup=True)
        if int(startup_cfg.get("quarantine_retention_days") or 0) > 0:
            purge_expired_quarantine_items(int(startup_cfg.get("quarantine_retention_days") or 0))
    except Exception as exc:
        LOGGER.warning("Startup hung-job cleanup skipped: %s", exc)

    # Background daemon threads
    threading.Thread(target=_retry_worker_loop, name="sc_retry_worker", daemon=True).start()
    threading.Thread(target=_defrag_scheduler_loop, name="sc_defrag_sched", daemon=True).start()
    threading.Thread(target=_post_move_contig_worker, name="sc_post_move_contig", daemon=True).start()
    threading.Thread(target=_auto_sync_sonarr_on_startup, name="sc_startup_sync", daemon=True).start()
    threading.Thread(target=_auto_scan_scheduler_loop, name="sc_auto_scan", daemon=True).start()

    try:
        _HTTP_SERVER = ThreadingHTTPServer((host, port), SonarrCompanionHandler)
    except OSError as exc:
        LOGGER.error("Failed to bind http://%s:%d: %s", host, port, exc)
        raise

    url = f"http://{host}:{port}"
    LOGGER.info("%s %s listening on %s", APP_NAME, APP_VERSION, url)
    tray_controller = _WindowsTrayController(
        app_name=APP_NAME,
        tooltip=f"{APP_NAME} {APP_VERSION} ({host}:{port})",
        bg_rgb=(0x35, 0xC5, 0xF4),
        letter="S",
        on_open_dashboard=lambda: _open_dashboard_tab(url),
        on_exit=_trigger_server_shutdown,
    )
    tray_controller.start()
    if open_browser and os.environ.get("SC_NO_BROWSER") != "1":
        threading.Thread(
            target=_open_or_reuse_dashboard_tab,
            args=(url,),
            name="sc_browser_handoff",
            daemon=True,
        ).start()
    try:
        _HTTP_SERVER.serve_forever()
    except KeyboardInterrupt:
        LOGGER.info("Shutdown requested via KeyboardInterrupt.")
    finally:
        LOGGER.info("Shutting down %s...", APP_NAME)
        tray_controller.stop()
        _SHUTDOWN_EVENT.set()
        _HTTP_SERVER.server_close()
        _JOB_EXECUTOR.shutdown(wait=False)
        LOGGER.info("%s stopped cleanly.", APP_NAME)


if __name__ == "__main__":
    no_browser = "--no-browser" in sys.argv
    start_server(open_browser=not no_browser)
