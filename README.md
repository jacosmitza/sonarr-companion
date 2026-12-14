# Sonarr Companion

**100% local-first, single-machine Windows 10/11 Pro (64-bit) web utility (`http://127.0.0.1:8086`) that extends Sonarr v3/v4 for multi-drive TV series libraries.**

See the full formatted [User Manual (PDF)](Sonarr_Companion_User_Manual.pdf) or [User Manual (`MANUAL.html`)](MANUAL.html) for detailed step-by-step instructions.

---

## Core Features
- **Sonarr v3/v4/v5 REST API, Auto-Sync & Quality Profiles:** Communicates exclusively via `/api/v3/*` (strictly never opens or modifies Sonarr's own `sonarr.db`) with automatic sync on startup/load, serialised write pacing (~150 ms), and automatic retry/backoff.
- **Quality Profile & Custom Format-Aware Duplicate Eliminator:** Matches episodes across drives by Sonarr `tvdbId` / `seriesId` + `SxxExx` (including spaced `S03 E08a`, multi-episode `S01E01E02`, daily `YYYY-MM-DD`, and anime absolute numbering). Ranks duplicates using each series' assigned Sonarr Quality Profile order and Custom Format scores (with transparent profile/CF breakdowns on every duplicate card and graceful fallback to the built-in `pymediainfo` scorer), promotes winners via instant same-drive moves or 4 MiB verified chunked copies with atomic `os.replace`, and quarantines inferior copies reversibly.
- **Cross-App Disk Scan Coordination (Sonarr ↔ Radarr Companion):** Coordinates directly with Radarr Companion (`127.0.0.1:8085` ↔ `127.0.0.1:8086`) over loopback IPC + a crash-safe Windows Named Mutex so both apps never thrash drives by scanning simultaneously.
- **Stranded Intake Triage & Auto-Purge Empty Intake:** Routes stranded non-sample episodes and season packs into Sonarr's established Series/Season folder or a configured Default Staging Folder, moves matching subtitles, quarantines leftover torrent clutter, auto-purges empty/no-video intake subfolders during scans (skipping seeding/locked transfers), optionally auto-registers unmapped series (`searchForMissingEpisodes: false`), and triggers `RescanSeries`.
- **Torrent Client Seeding Guard & Persistent Retry Schedule:** Supports **qBittorrent** (WebUI API v2), **Transmission** (RPC), and **Deluge** (Web JSON-RPC). Locked or actively seeding items approved individually or via **Approve All** are saved in SQLite (`retry_move_queue`) and automatically retried every 60 seconds until locks and seeding clear.
- **Series Groupings, Unregistered Root Folder Import & Routing Flows:** Organise series by Sonarr Tags, Networks/Genres, Custom Groups, or priority-ordered Routing Rules (with one-click **Import Sonarr Custom Filters**, dry-run preview, unregistered on-disk root folder detection with one-click **Import to Sonarr**, and cross-drive Rust `rf_copy.exe` pipelined relocations with automatic Fast Win32 fallback).
- **Empty & Stale Season Folder Rescue & Pruning:** Detects empty/no-video series and season folders as well as stale or differently named season folders that do not match Sonarr's naming format. Before pruning invalid season folders that still contain video files, inspects their contents and suggests **Move, Rename & Prune** for any episodes missing from the real season folders.
- **Library Maintenance (Spinning HDD Defragmentation) & UAC Elevation:** Detects physical disk media types via Windows PowerShell `Get-PhysicalDisk`, strictly skips SSDs and unverified drives, and runs Sysinternals `contig64.exe` with automatic Windows `defrag.exe` fallback plus one-click **Restart as Administrator (UAC)**.
- **Job Queue — Live Cancellation, Retry/Remove & Auto-Purge Hung Jobs:** Cancel queued or in-progress jobs cleanly from the live progress banner or Job Queue modal, retry or remove individual failed/cancelled jobs, bulk-clear finished/failed entries, and automatically purge hung jobs older than `X` hours/days (with startup orphan recovery and active-job shutdown guard).
- **Radarr-Style Sidebar Layout & Smart Browser Tab Reuse:** Features a dark left-sidebar layout with live global search filtering, card-based duplicate comparisons, and automatic reuse/refresh of already-open browser tabs on restart instead of spawning duplicate tabs.

---

## Quick Start

### Option 1: Standalone Windows Executable (Recommended)
1. Download `SonarrCompanion.exe` from the [Releases](https://github.com/jacosmitza/sonarr-companion/releases) page.
2. Place it in a dedicated folder (e.g. `C:\Tools\SonarrCompanion\`) and run `SonarrCompanion.exe`.
3. Your default browser will automatically open `http://127.0.0.1:8086` in a new tab.
4. Re-launching while already running gracefully shuts down the previous session and starts a fresh session.

### Option 2: Run from Source (Python 3.10+ 64-bit)
1. Double-click `Launch_Sonarr_Companion.bat` (or run `python sonarr_companion.py`).
2. Missing optional libraries (`pymediainfo`, `send2trash`) are detected and installed automatically on startup.
3. Open **Settings** to configure your Sonarr URL, Sonarr API key, optional torrent client, and Default Staging Folder, then click **Sync Sonarr** and **Scan All Drives**.

### Diagnostics & Logging
- Timestamped startup, job, and error logs are written to `sonarr_companion.log` alongside the application (rotating at 2 MiB × 3 backups, auto-pruned after 2 days, with zero secrets logged).

---

## Privacy & Security
- **100% Local-First:** Bound strictly to `127.0.0.1:8086` with zero background telemetry, zero analytics, and zero external CDNs.
- **Windows DPAPI Encryption:** Your Sonarr API key and torrent client password are encrypted at rest in `sonarr_companion.db` using 64-bit Windows DPAPI (`CryptProtectData`), bound to the current Windows user account.
- **Opt-In Update Check:** No automatic phone-home; GitHub release checks occur only when explicitly confirmed by the user.

---

## Code signing policy

Free code signing provided by [SignPath.io](https://signpath.io/), certificate by [SignPath Foundation](https://signpath.org/).

### Team Roles
- **Committers & Reviewers:** `@jacosmitza` (Jaco Smit)
- **Approvers:** `@jacosmitza` (Jaco Smit)

### Privacy Policy
"This program will not transfer any information to other networked systems unless specifically requested by the user or the person installing or operating it."
