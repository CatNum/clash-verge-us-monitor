@echo off
setlocal
cd /d "%~dp0service" || exit /b 1
go test ./... || exit /b 1
go build -trimpath -ldflags="-s -w" -o "..\US-Monitor.exe" . || exit /b 1
echo Built US-Monitor.exe
