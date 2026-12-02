# Sonarr Companion

**100% local-first, single-machine Windows 10/11 Pro (64-bit) web utility (`http://127.0.0.1:8086`) that extends Sonarr v3/v4 for multi-drive TV series libraries.**

*Co-authored by Jaco Smit & Google Gemini*

## Features
- **Sonarr v3/v4 API Client & Naming Sync:** Communicates exclusively via `/api/v3/*` (never opens or touches `sonarr.db`) with serialised write pacing and retry/backoff.
- **Smart Multi-Drive Episode Duplicate Eliminator:** Matches episodes across drives (`SxxExx`, multi-episode, daily `YYYY-MM-DD`, anime absolute), scores quality via `pymediainfo` + filename metadata, promotes winners via 4 MiB verified chunked copy / atomic replace, and quarantines inferior duplicates reversibly.
- **Stranded Intake Triage:** Routes stranded single episodes and season packs with subtitle matching, clutter cleanup, optional auto-registration (`searchForMissingEpisodes: false`), and `RescanSeries`.
- **Torrent Seeding Guard & Persistent Retry Schedule:** Supports qBittorrent (WebUI API v2), Transmission (RPC), and Deluge (Web JSON-RPC) with automatic SQLite-persisted retries every 60s.
- **Series Groupings & Routing Flows:** Organise series across root folders by Tags, Networks/Genres, Custom Groups, or Priority-Ordered Rules (with Sonarr Custom Filter import, unregistered root folder import, and two-phase `robocopy.exe` moves).
- **Empty & Stale Season Folder Pruning:** Detects empty/no-video folders and stale/differently named season folders, suggesting **Move, Rename & Prune** for missing episodes before removing invalid season folders.
- **Spinning HDD Maintenance & UAC Elevation:** Detects physical disk media types via PowerShell and strictly skips SSDs and unverified drives.
- **Job Queue with Live Cancellation & Shutdown Guard:** Cancel queued or in-progress jobs cleanly, sort newest/oldest, auto-clear completed jobs, and protect active transfers on shutdown.

## Quick Start
- **Standalone EXE:** Download `SonarrCompanion.exe` from Releases and run it — your default browser will automatically open `http://127.0.0.1:8086`.
- **From Source:** Double-click `Launch_Sonarr_Companion.bat` (or run `python sonarr_companion.py`). Missing Python libraries (`pymediainfo`, `send2trash`) are installed automatically.

## Privacy & Security
- Bound strictly to `127.0.0.1:8086` with zero telemetry, zero analytics, and zero external CDNs.
- Sonarr API key and torrent client password are encrypted at rest inside `sonarr_companion.db` using 64-bit Windows DPAPI (`CryptProtectData`).
