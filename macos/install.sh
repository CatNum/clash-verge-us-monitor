#!/bin/bash
# 在当前用户目录安装监控，不改订阅、规则或系统代理。
set -euo pipefail
umask 077
cd "$(dirname "$0")/service"
label=local.v2free1.us-monitor
domain="gui/$(id -u)"
base="$HOME/Library/Application Support/io.github.clash-verge-rev.clash-verge-rev/us-monitor"
agent="$HOME/Library/LaunchAgents/$label.plist"
/usr/bin/python3 -IB -c 'import runpy; runpy.run_path("monitor.py")'
mkdir -p "$base/backup" "$HOME/Library/LaunchAgents"
backup=$(mktemp -d "$base/backup/restore.XXXXXXXX")
if [ -f "$base/monitor.py" ]; then cp -p "$base/monitor.py" "$backup/monitor.py"; fi
if [ -f "$agent" ]; then cp -p "$agent" "$backup/$label.plist"; fi
echo "原文件备份目录 $backup"
/usr/bin/python3 -IB - "$label.plist.in" "$base/monitor.py" "$backup/new.plist" <<'PY'
import plistlib, sys
from pathlib import Path
template, script, output = map(Path, sys.argv[1:])
settings = plistlib.loads(template.read_bytes())
settings['ProgramArguments'][-1] = str(script)
output.write_bytes(plistlib.dumps(settings))
PY
/usr/bin/plutil -lint "$backup/new.plist"
if launchctl print "$domain/$label" >/dev/null 2>&1; then
    launchctl bootout "$domain/$label"
fi
install -m 600 monitor.py "$base/monitor.py"
install -m 600 "$backup/new.plist" "$agent"
launchctl bootstrap "$domain" "$agent"
echo "已加载监控，打开 http://127.0.0.1:17896/"
