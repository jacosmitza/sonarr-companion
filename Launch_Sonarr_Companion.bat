@echo off
REM Author: Jaco Smit & Google Gemini
REM Date: 2026-12-01
REM Sonarr Companion Windows Launcher with Verified Python Detection, Logfile & Shutdown Guard

setlocal enabledelayedexpansion
cd /d "%~dp0"

set "LOG_FILE=%~dp0sonarr_companion.log"
echo ============================================================ >> "%LOG_FILE%"
echo [%DATE% %TIME%] Launcher started >> "%LOG_FILE%"

set "PY_EXE="

REM 1. Probe all python / python3 executables on PATH (skips broken WindowsApps Store aliases)
for %%N in (python.exe python3.exe) do (
    if "!PY_EXE!"=="" (
        for /f "delims=" %%P in ('where %%N 2^>nul') do (
            if "!PY_EXE!"=="" (
                "%%P" -c "import sys; sys.exit(0 if sys.version_info >= (3, 10) else 1)" >nul 2>&1
                if !errorlevel! equ 0 (
                    set "PY_EXE=%%P"
                )
            )
        )
    )
)

REM 2. Fallback to common local Windows Python installation paths
if "!PY_EXE!"=="" (
    for %%P in (
        "%LOCALAPPDATA%\Python\bin\python3.exe"
        "%LOCALAPPDATA%\Python\bin\python.exe"
        "%LOCALAPPDATA%\Programs\Python\Python314\python.exe"
        "%LOCALAPPDATA%\Programs\Python\Python313\python.exe"
        "%LOCALAPPDATA%\Programs\Python\Python312\python.exe"
        "%LOCALAPPDATA%\Programs\Python\Python311\python.exe"
        "%LOCALAPPDATA%\Programs\Python\Python310\python.exe"
    ) do (
        if "!PY_EXE!"=="" if exist %%~P (
            "%%~P" -c "import sys; sys.exit(0 if sys.version_info >= (3, 10) else 1)" >nul 2>&1
            if !errorlevel! equ 0 (
                set "PY_EXE=%%~P"
            )
        )
    )
)

if "!PY_EXE!"=="" (
    echo [ERROR] No working Python 3.10+ interpreter found. >> "%LOG_FILE%"
    echo [ERROR] No working Python 3.10+ interpreter was found.
    echo Note: Windows Store aliases under WindowsApps were skipped if inactive.
    echo See logfile: "%LOG_FILE%"
    pause
    exit /b 1
)

echo [%DATE% %TIME%] Using Python: !PY_EXE! >> "%LOG_FILE%"
echo Starting Sonarr Companion using: !PY_EXE!
echo Logfile: "%LOG_FILE%"

REM Verify required Python libraries and auto-install if missing
"!PY_EXE!" -c "import pymediainfo, send2trash" >nul 2>&1
if errorlevel 1 (
    if exist "%~dp0requirements.txt" (
        echo Missing Python libraries detected. Installing from requirements.txt...
        echo [%DATE% %TIME%] Installing missing libraries from requirements.txt >> "%LOG_FILE%"
        "!PY_EXE!" -m pip install --disable-pip-version-check -r "%~dp0requirements.txt" >> "%LOG_FILE%" 2>&1
        if errorlevel 1 (
            echo [WARNING] Automatic pip install failed; continuing with built-in fallbacks. See logfile.
            echo [%DATE% %TIME%] Automatic pip install failed; continuing with fallbacks >> "%LOG_FILE%"
        ) else (
            echo Libraries installed successfully.
            echo [%DATE% %TIME%] Libraries installed successfully >> "%LOG_FILE%"
        )
    )
)

REM If an existing session is running on port 8086, gracefully shut it down before starting a new session
:CHECK_EXISTING
set "EXISTING_CODE="
for /f %%c in ('curl -s -o nul -w "%%{http_code}" http://127.0.0.1:8086/api/health 2^>nul') do set "EXISTING_CODE=%%c"
if "%EXISTING_CODE%"=="200" (
    echo Existing Sonarr Companion session detected. Requesting graceful shutdown...
    echo [%DATE% %TIME%] Existing session detected; requesting graceful shutdown >> "%LOG_FILE%"
    set "STOP_CODE="
    for /f %%c in ('curl -s -o nul -w "%%{http_code}" -X POST -H "Content-Type: application/json" -d "{\"force\":false}" http://127.0.0.1:8086/api/shutdown 2^>nul') do set "STOP_CODE=%%c"
    if "!STOP_CODE!"=="409" (
        echo [WARNING] Previous session has active jobs running.
        choice /C WFC /N /M "Choose [W] Wait for jobs, [F] Force Close & Restart, or [C] Cancel: "
        if errorlevel 3 exit /b 0
        if errorlevel 2 (
            curl -s -o nul -X POST -H "Content-Type: application/json" -d "{\"force\":true}" http://127.0.0.1:8086/api/shutdown 2>nul
        ) else (
            echo Waiting 5 seconds for active jobs to finish...
            timeout /t 5 /nobreak >nul
            goto CHECK_EXISTING
        )
    )
    REM Wait up to 8 seconds for port 8086 to be released
    set "FREED=0"
    for /L %%i in (1,1,8) do (
        if "!FREED!"=="0" (
            timeout /t 1 /nobreak >nul
            set "PROBE_CODE=000"
            for /f %%c in ('curl -s -o nul -w "%%{http_code}" http://127.0.0.1:8086/api/health 2^>nul') do set "PROBE_CODE=%%c"
            if not "!PROBE_CODE!"=="200" set "FREED=1"
        )
    )
    echo [%DATE% %TIME%] Previous session stopped; starting fresh session >> "%LOG_FILE%"
)

start "Sonarr Companion Server" /B "!PY_EXE!" "%~dp0sonarr_companion.py" >> "%LOG_FILE%" 2>&1

REM Poll /api/health up to 8 seconds to confirm startup
set "STARTED=0"
for /L %%i in (1,1,8) do (
    if "!STARTED!"=="0" (
        timeout /t 1 /nobreak >nul
        for /f %%c in ('curl -s -o nul -w "%%{http_code}" http://127.0.0.1:8086/api/health 2^>nul') do (
            if "%%c"=="200" set "STARTED=1"
        )
    )
)

if "!STARTED!"=="0" (
    echo.
    echo [ERROR] Sonarr Companion failed to start on http://127.0.0.1:8086.
    echo Review the latest log entries below ^("%LOG_FILE%"^):
    echo ------------------------------------------------------------
    powershell -NoProfile -Command "if (Test-Path '%LOG_FILE%') { Get-Content '%LOG_FILE%' -Tail 25 }"
    echo ------------------------------------------------------------
    pause
    exit /b 1
)

echo [%DATE% %TIME%] Server confirmed healthy on http://127.0.0.1:8086 >> "%LOG_FILE%"

:MENU
echo.
echo Sonarr Companion is running at http://127.0.0.1:8086
echo Logfile: "%LOG_FILE%"
echo Press [S] to stop the server safely, or [O] to re-open the dashboard.
choice /C SO /N /M "Select [S] Stop or [O] Open Dashboard: "
if errorlevel 2 (
    start "" "http://127.0.0.1:8086"
    goto MENU
)

:TRY_SHUTDOWN
for /f %%c in ('curl -s -o nul -w "%%{http_code}" -X POST -H "Content-Type: application/json" -d "{\"force\":false}" http://127.0.0.1:8086/api/shutdown 2^>nul') do set "HTTP_CODE=%%c"

if "%HTTP_CODE%"=="200" (
    echo [%DATE% %TIME%] Server stopped cleanly >> "%LOG_FILE%"
    echo Server stopped cleanly.
    timeout /t 1 /nobreak >nul
    exit /b 0
)

if "%HTTP_CODE%"=="409" (
    echo.
    echo [WARNING] Active jobs or defragmentation are currently running.
    choice /C WFC /N /M "Choose [W] Wait for jobs, [F] Force Close, or [C] Cancel: "
    if errorlevel 3 goto MENU
    if errorlevel 2 (
        curl -s -o nul -X POST -H "Content-Type: application/json" -d "{\"force\":true}" http://127.0.0.1:8086/api/shutdown
        echo [%DATE% %TIME%] Force close requested >> "%LOG_FILE%"
        echo Force close requested.
        timeout /t 1 /nobreak >nul
        exit /b 0
    )
    echo Waiting 5 seconds for active jobs to finish...
    timeout /t 5 /nobreak >nul
    goto TRY_SHUTDOWN
)

echo Could not reach local server (HTTP %HTTP_CODE%). It may already be stopped.
exit /b 0
