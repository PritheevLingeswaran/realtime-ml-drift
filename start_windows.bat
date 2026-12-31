@echo off
rem Double-click this file to start the project on Windows.
rem   start_windows.bat              watches the weather of the world live
rem   start_windows.bat wikipedia    follows the edits of Wikipedia live
setlocal
cd /d "%~dp0"
set PYTHONPATH=.
set PYTHONUTF8=1
set CONFIG=configs\live_weather.yaml
if /i "%~1"=="wikipedia" set CONFIG=configs\live_wikipedia.yaml

py -3.11 --version >nul 2>&1
if errorlevel 1 goto no_python

if exist .venv\installed.txt goto run
echo First start: installing what the project needs. This takes a few minutes.
py -3.11 -m venv .venv
if errorlevel 1 goto failed
.venv\Scripts\python.exe -m pip install --disable-pip-version-check -r requirements.txt
if errorlevel 1 goto failed
echo done> .venv\installed.txt

:run
if /i "%~1"=="install-only" exit /b 0
echo.
echo Starting. Your browser opens http://localhost:8000 in about 15 seconds.
echo To stop, press Ctrl+C in this window.
if /i "%~1"=="wikipedia" echo Wikipedia needs a lot of data: almost 2 GB at the first start, then about 300 MB per hour.
echo.
start "" /min cmd /c "ping -n 16 127.0.0.1 >nul & start http://localhost:8000"
.venv\Scripts\python.exe scripts\run_all.py --config %CONFIG%
pause
exit /b 0

:no_python
echo Python 3.11 was not found. Install it with this command, then open a new window and try again:
echo   winget install Python.Python.3.11
pause
exit /b 1

:failed
echo Something went wrong. The lines above say what.
pause
exit /b 1
