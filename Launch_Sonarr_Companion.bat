@echo off
REM Author: Jaco Smit & Google Gemini
REM Date: 2026-12-22
REM Sonarr Companion Windows Launcher — Reliable Python Detection & Notification-Area Minimise

setlocal EnableExtensions EnableDelayedExpansion
title Sonarr Companion — Log Console
cd /d "%~dp0"

set "LOG_FILE=%~dp0sonarr_companion.log"
echo [%DATE% %TIME%] Launcher started >> "%LOG_FILE%"

set "PY_EXE="

REM 1. Prefer project virtual environment if present
if exist "%~dp0.venv\Scripts\python.exe" (
    set "PY_EXE=%~dp0.venv\Scripts\python.exe"
)

REM 2. Check standard local Windows Python installation paths first
if not defined PY_EXE (
    for %%P in (
        "%LOCALAPPDATA%\Python\bin\python.exe"
        "%LOCALAPPDATA%\Python\bin\python3.exe"
        "%LOCALAPPDATA%\Programs\Python\Python314\python.exe"
        "%LOCALAPPDATA%\Programs\Python\Python313\python.exe"
        "%LOCALAPPDATA%\Programs\Python\Python312\python.exe"
        "%LOCALAPPDATA%\Programs\Python\Python311\python.exe"
        "%LOCALAPPDATA%\Programs\Python\Python310\python.exe"
    ) do (
        if not defined PY_EXE if exist %%~P (
            "%%~P" -c "import sys; sys.exit(0 if sys.version_info >= (3, 10) else 1)" >nul 2>&1
            if !errorlevel! equ 0 set "PY_EXE=%%~P"
        )
    )
)

REM 3. Probe PATH for a real Python 3.10+ interpreter (skips broken WindowsApps Store aliases)
if not defined PY_EXE (
    for %%N in (python.exe python3.exe) do (
        if not defined PY_EXE (
            for /f "delims=" %%P in ('where %%N 2^>nul') do (
                if not defined PY_EXE (
                    echo "%%P" | findstr /i "WindowsApps" >nul
                    if errorlevel 1 (
                        "%%P" -c "import sys; sys.exit(0 if sys.version_info >= (3, 10) else 1)" >nul 2>&1
                        if !errorlevel! equ 0 set "PY_EXE=%%P"
                    )
                )
            )
        )
    )
)

if not defined PY_EXE (
    echo [ERROR] No working Python 3.10+ interpreter found. >> "%LOG_FILE%"
    echo [ERROR] No working Python 3.10+ interpreter was found.
    echo See logfile: "%LOG_FILE%"
    pause
    exit /b 1
)

echo [%DATE% %TIME%] Using Python: !PY_EXE! >> "%LOG_FILE%"
echo [*] Starting Sonarr Companion using: !PY_EXE!
echo [*] Logfile: "%LOG_FILE%"

REM Verify optional Python libraries and auto-install if missing
"!PY_EXE!" -c "import pymediainfo, send2trash" >nul 2>&1
if errorlevel 1 (
    if exist "%~dp0requirements.txt" (
        echo [*] Installing optional libraries from requirements.txt...
        "!PY_EXE!" -m pip install --disable-pip-version-check -r "%~dp0requirements.txt" >> "%LOG_FILE%" 2>&1
    )
)

echo [*] Log window will minimise to the Windows Notification Area once ready.
"!PY_EXE!" "%~dp0sonarr_companion.py" %*
set "EXIT_CODE=!errorlevel!"

if not "!EXIT_CODE!"=="0" (
    echo.
    echo [ERROR] Sonarr Companion stopped unexpectedly ^(exit code !EXIT_CODE!^).
    echo Check "%LOG_FILE%" for details.
    pause
)
endlocal
exit /b %EXIT_CODE%
