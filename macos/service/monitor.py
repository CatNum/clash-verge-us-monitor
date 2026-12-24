"""只监听本机连接事件。没有触发事件时不进行节点测速。"""
import http.client
import json
import os
import re
import socket
import stat
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from threading import Lock, Thread
from pathlib import Path
from urllib.parse import quote, urlencode

SWITCH_MS = 500
CONNECT_MS = 500
LIMIT_MS = 500
PARENT = '🇺🇸 美国节点'
AUTO = '♻️ 美国自动故障转移'
PROVIDER = 'US-OnDemand'
URL = 'https://www.gstatic.com/generate_204'
SOCKET = f'/var/run/clash-verge-service/users/{os.getuid()}/verge-mihomo.sock'
STATUS = Path(__file__).with_name('status.json')


BACKUP_URL = 'https://cp.cloudflare.com/generate_204'
TIMEOUT_MS = 4000
BATCH_SIZE = 8


def category(message):
    # 只解析明确的错误信号，URL、IP、域名和原始报错不进入日志。
    text = message.lower()
    for kind, terms in (
        ('dns', ('no such host', 'dns lookup', 'dns resolve', 'dns query', 'lookup ', 'resolve ip', 'resolve error')),
        ('tls', ('tls:', 'tls handshake', 'x509:', 'certificate verify', 'ssl handshake')),
        ('refused', ('connection refused', 'actively refused')),
        ('timeout', ('timeout', 'timed out', 'deadline exceeded')),
        ('reset', ('connection reset', 'broken pipe', 'unexpected eof')),
        ('network', ('no route to host', 'network is unreachable', 'network is down')),
    ):
        if any(term in text for term in terms):
            return kind
    return 'unknown'


class TestFailure(Exception):
    def __init__(self, kind, status=None):
        self.kind = kind
        self.status = status


class Local(http.client.HTTPConnection):
    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(6)
        self.sock.connect(SOCKET)


def api(path, target=None, probe=False):
    conn = Local('localhost')
    try:
        body = json.dumps({'name': target}) if target else None
        conn.request('PUT' if target else 'GET', path, body, {'Content-Type': 'application/json'})
        res = conn.getresponse()
        data = res.read()
        if probe and res.status in (503, 504):
            # 503 通常只有泛化消息，504 才明确表示超时。
            kind = 'timeout' if res.status == 504 else category(data.decode('utf-8', 'replace'))
            raise TestFailure(kind, res.status)
        if res.status != (204 if target else 200):
            raise OSError('controller HTTP %d' % res.status)
        return json.loads(data) if data else {}
    finally:
        conn.close()


def proxy(name):
    return '/proxies/' + quote(name, safe='')


def active():
    if api(proxy(PARENT))['now'] != AUTO:
        return None
    group = api(proxy(AUTO))
    if group['type'] != 'Fallback' or group['testUrl'] != URL:
        return None
    return group


def test(name, url=None):
    url = url or URL
    # 测组本身可避免当前节点超时时，内核立刻改用未经验证的下一个节点。
    if name == AUTO:
        path, suffix = proxy(AUTO), '/delay'
    else:
        path = '/providers/proxies/' + PROVIDER + '/' + quote(name, safe='')
        suffix = '/healthcheck'
    query = urlencode(dict(url=url, timeout=TIMEOUT_MS, expected=204))
    result = api(path + suffix + '?' + query, probe=True)
    if not result.get('delay'):
        raise TestFailure('unknown')
    if not api(path)['extra'][url]['alive']:
        raise TestFailure('unexpected_status')
    return result['delay']


def rate(name):
    match = re.search(r'(\d+(?:\.\d+)?)\s*倍率', name)
    return float(match[1]) if match else 1


def acceptable(ms):
    return ms is not None and 0 < ms <= LIMIT_MS


def measure(name, alternate=False):
    start = time.monotonic()
    info = {'target': 'cloudflare' if alternate else 'gstatic'}
    try:
        ms = test(name, BACKUP_URL) if alternate else test(name)
        if ms:
            info['ms'] = ms
        else:
            info['kind'] = 'unknown'
    except TestFailure as failure:
        info['kind'] = failure.kind
        if failure.status:
            info['http'] = failure.status
    except (OSError, http.client.HTTPException, KeyError, ValueError):
        info['kind'] = 'controller'
    info['elapsed'] = round((time.monotonic() - start) * 1000)
    return info


def candidate_batches(nodes, current):
    tiers = {}
    for node in nodes:
        if node != current:
            tiers.setdefault(rate(node), []).append(node)

    for multiplier in sorted(tiers):
        names = tiers[multiplier]
        for start in range(0, len(names), BATCH_SIZE):
            yield multiplier, names[start:start + BATCH_SIZE]


def check(reason, observed_node):
    group = active()
    if not group:
        return {'state': 'paused'}
    current, nodes = group['now'], group['all']
    if observed_node and observed_node != current:
        return {'state': 'selection_changed'}

    def unchanged():
        live = active()
        return live and live['now'] == current and live['all'] == nodes

    attempts = [measure(AUTO)]

    def result(state, **fields):
        return dict(state=state, checked=current, attempts=attempts, **fields)

    if attempts[0].get('kind') == 'controller':
        return result('controller_error')
    if not attempts[0].get('ms'):
        if not unchanged():
            return result('selection_changed')
        attempts.append(measure(AUTO, alternate=True))
        if attempts[-1].get('kind') == 'controller':
            return result('controller_error')
    if not unchanged():
        return result('selection_changed')
    delay = attempts[-1].get('ms')
    if delay and delay <= SWITCH_MS:
        return result('ok', current=current, delay=delay)

    with ThreadPoolExecutor(max_workers=BATCH_SIZE) as pool:
        for multiplier, names in candidate_batches(nodes, current):
            if not unchanged():
                return result('selection_changed')
            reports = dict(zip(names, pool.map(measure, names)))
            readings = {n: v.get('ms') for n, v in reports.items() if v.get('kind') != 'controller'}
            failures = {n: v for n, v in reports.items() if 'kind' in v}
            if history is not None:
                try:
                    history.candidates(readings, failures)
                except OSError:
                    print("候选统计写入失败，本轮继续选点", flush=True)
            if not readings:
                return result('controller_error')
            name = min((n for n, ms in readings.items() if acceptable(ms)),
                       key=readings.get, default=None)
            if name is None:
                continue
            ms = readings[name]
            if not unchanged():
                return result('selection_changed')
            api(proxy(AUTO), target=name)
            if api(proxy(AUTO))['now'] != name:
                raise OSError('switch not confirmed')
            switch = dict(at=int(time.time()), old=current, new=name,
                          rate=multiplier, delay=ms, trigger_ms=delay, reason=reason)
            return result('switched', current=name, delay=ms, last_switch=switch)
    if not unchanged():
        return result('selection_changed')
    return result('no_candidate', current=current, delay=delay)


DAY = 86400
KEEP_DAYS = 30
history = None


class History:
    """按 UTC 日分片。自动切换、在用复测和候选批次分别记录。"""
    def __init__(self, directory, previous):
        self.directory = directory
        self.lock = Lock()
        self.today = 0
        directory.mkdir(exist_ok=True, mode=0o700)
        meta = directory / 'start.json'
        if not meta.exists():
            now = int(time.time())
            events = [e for e in reversed(previous) if e['state'] in ('ok', 'switched', 'no_candidate')
                      and e['at'] // DAY >= now // DAY - KEEP_DAYS + 1]
            for event in events:
                self.record(event)
            meta.write_text(json.dumps(dict(since=events[0]['at'] if events else now)))
        self.meta = {'since': json.loads(meta.read_text())['since']}
        self.expire(int(time.time()) // DAY)

    def expire(self, today):
        if today == self.today:
            return
        for path in self.directory.glob('*.jsonl'):
            if path.stem.isdecimal() and int(path.stem) < today - KEEP_DAYS + 1:
                path.unlink()
        self.today = today

    def append(self, item):
        day = item['at'] // DAY
        self.expire(int(time.time()) // DAY)
        with (self.directory / f'{day}.jsonl').open('a', encoding='utf-8') as dest:
            dest.write(json.dumps(item, ensure_ascii=False, separators=(',', ':')) + '\n')

    def record(self, event):
        if event['state'] in ('ok', 'switched', 'no_candidate'):
            with self.lock:
                self.append(event)

    def candidates(self, readings, failures):
        # 复用本轮选点的结果，不额外测速，也不纳入在用节点统计。
        with self.lock:
            self.append(dict(at=int(time.time()), state='candidates', readings=readings, failures=failures))

    def read(self, day):
        today = int(time.time()) // DAY
        if not today - KEEP_DAYS < day <= today:
            raise ValueError('day out of range')
        with self.lock:
            self.expire(today)
            path = self.directory / f'{day}.jsonl'
            buf = path.read_bytes() if path.exists() else b''
        return json.dumps(self.meta).encode() + b'\n' + buf


EVENT_LIMIT = 50


def event_entry(data):
    # 白名单只保留监控结果，不落盘原始连接日志或访问地址。
    fields = ('at', 'state', 'reason', 'current', 'delay', 'error', 'connect_ms',
              'attempts', 'checked', 'dial_kind')
    item = {key: data[key] for key in fields if key in data}
    if data.get('state') == 'switched' and 'last_switch' in data:
        switch = data['last_switch']
        item.update(old=switch['old'], before=switch['trigger_ms'], current=switch['new'],
                    delay=switch['delay'], reason=switch['reason'], rate=switch['rate'])
    return item


def recent_events(previous, result):
    items = previous.get('events', [])
    if 'events' not in previous:
        # 旧状态文件仅能还原最后一次切换与最后一条结果。
        switch = previous.get('last_switch')
        if switch and 'trigger_ms' in switch:
            items.append(event_entry(dict(state='switched', at=switch['at'], last_switch=switch)))
        if previous.get('state') and previous['state'] != 'switched':
            items.insert(0, event_entry(previous))
    entry = event_entry(result)
    if items and entry['state'] in ('disconnected', 'paused', 'controller_error'):
        if items[0]['state'] == entry['state'] and items[0].get('error') == entry.get('error'):
            return items
    return [entry] + items[:EVENT_LIMIT - 1]


def save(result):
    previous = json.loads(STATUS.read_text()) if STATUS.exists() else {}
    if 'last_switch' in previous:
        result.setdefault('last_switch', previous['last_switch'])
    result['at'] = int(time.time())
    result['mode'] = 'events'
    sample = result if 'delay' in result else previous.get('last_sample', previous)
    if 'delay' in sample:
        result['last_sample'] = {key: sample[key] for key in ('current', 'delay', 'at')}
    result['events'] = recent_events(previous, result)
    tmp = STATUS.with_suffix('.tmp')
    tmp.write_text(json.dumps(result, ensure_ascii=False))
    tmp.replace(STATUS)
    if history is not None:
        history.record(result['events'][0])


def handle(reason, node, connect_ms=None, dial_kind=None):
    try:
        result = check(reason, node)
    except (OSError, http.client.HTTPException, KeyError, ValueError) as exc:
        result = dict(state='controller_error', error=type(exc).__name__)
    if dial_kind:
        result['dial_kind'] = dial_kind
    if connect_ms is not None:
        result['connect_ms'] = connect_ms
    save(dict(result, reason=reason))


class Events:
    """按客户端端口配对本地代理连接，只保留开始时间，不记录目标地址。"""
    def __init__(self):
        self.starts = {}

    def receive(self, message, now):
        self.connect_ms = None
        self.dial_kind = None
        if message.startswith('Auth success from '):
            fields = message.split()
            if len(fields) >= 4:
                if len(self.starts) >= 1024:
                    self.starts.pop(next(iter(self.starts)))
                self.starts[fields[3]] = now
            return None
        if message.startswith(('[TCP] dial ' + PARENT + ' ', '[TCP] dial ' + AUTO + ' ')):
            self.dial_kind = category(message.partition(' error: ')[2])
            return ('dial_failed', None)
        if not message.startswith('[TCP] ') or ' --> ' not in message:
            return None
        source = message.split()[1].split('(')[0]
        start = self.starts.pop(source, None)
        if start is None:
            return None
        elapsed_ns = round((now - start) * 1_000_000_000)
        if not CONNECT_MS * 1_000_000 <= elapsed_ns <= 60_000_000_000:
            return None
        for name in (PARENT, AUTO):
            marker = ' using ' + name + '['
            if marker in message and message.endswith(']'):
                self.connect_ms = elapsed_ns // 1_000_000
                return ('slow_connect', message.rsplit(marker, 1)[1][:-1])
        return None


def listen():
    info = os.stat(SOCKET, follow_symlinks=False)
    if info.st_uid != os.getuid() or not stat.S_ISSOCK(info.st_mode):
        raise OSError('unexpected socket')
    conn = Local('localhost')
    try:
        conn.request('GET', '/logs?level=debug')
        conn.sock.settimeout(None)
        save(dict(state='listening'))
        response = conn.getresponse()
        if response.status != 200:
            raise OSError('log stream unavailable')
        with ThreadPoolExecutor(max_workers=1) as worker:
            task = None
            parse = Events()
            for line in response:
                now = time.monotonic()
                event = parse.receive(json.loads(line)['payload'], now)
                if not event or (task and not task.done()):
                    continue
                if task:
                    task.result()
                task = worker.submit(handle, *event, parse.connect_ms, parse.dial_kind)
    finally:
        conn.close()


# 与事件监听共用进程，页面只读已有记录，不调用测速或切换接口。
PANEL = ('127.0.0.1', 17896)
PAGE = r"""<!doctype html>
<html lang="zh-CN"><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>节点监控</title><link rel="icon" href="data:,">
<style>
:root{color-scheme:light dark;--bg:#f1f5f9;--surface:#fff;--ink:#192f47;--sub:#586e83;--edge:#dce5ef;--tone:#067869;--warm:#a85609;--hot:#c13e32;--blue:#315ccc;--wash:#eff4ff;--soft:#f6f9fc}
@media(prefers-color-scheme:dark){:root{--bg:#111923;--surface:#1c2838;--ink:#f0f6ff;--sub:#afc1d5;--edge:#384c62;--tone:#61d5b9;--warm:#ffbf68;--hot:#ff9483;--blue:#99baff;--wash:#273e62;--soft:#182333}}
*{box-sizing:border-box}
body{margin:0;color:var(--ink);background:var(--bg);font:14px/1.5 -apple-system,BlinkMacSystemFont,"PingFang SC","Microsoft Yahei",sans-serif;font-variant-numeric:tabular-nums}
main{width:min(1000px,calc(100vw - 40px));margin:28px auto 60px;background:var(--surface);border:1px solid var(--edge);border-radius:22px;padding:25px 30px;box-shadow:0 12px 42px #15365a0a}
h1,h2,h3,p{margin:0}h1{font-size:clamp(18px,3vw,25px);font-weight:600;overflow-wrap:anywhere}h2,summary{font-size:16px;font-weight:600}
header,section,.flex,.toolbar,.metrics,.legend,nav,summary,.loghead,label{display:flex;align-items:center;gap:10px}
header,section,.toolbar,.loghead,.apart{justify-content:space-between}
header,.sub,.legend,.loghead,.hint{font-size:12px;color:var(--sub)}
header span{display:flex;align-items:center;gap:7px;font-size:13px}
header svg{color:var(--accent,var(--sub));width:19px;height:19px}
section{margin:6px 0 20px}
output{font-size:clamp(33px,6vw,45px);color:var(--accent,var(--sub));font-weight:600;line-height:1.15;letter-spacing:-.04em;white-space:nowrap}
small{font-size:16px;font-weight:500;letter-spacing:0;margin-left:5px}
main[data-state="ok"]{--accent:var(--tone)}
main[data-state="warm"]{--accent:var(--warm)}
main[data-state="hot"]{--accent:var(--hot)}
main[data-state="hot"] output:has(small[hidden]){font-size:21px}
button,input,select{font:inherit;color:inherit;accent-color:var(--blue)}
button,select{cursor:pointer}
button,select,input[type=datetime-local]{border-radius:7px;border:1px solid var(--edge);background:var(--surface);font-size:13px;padding:6px 10px}
button:disabled{opacity:.38;cursor:default}button:not(:disabled):hover{color:var(--blue);border-color:var(--blue)}
button:focus-visible,summary:focus-visible,select:focus-visible,input:focus-visible,#plot:focus-visible{outline:2px solid var(--blue);outline-offset:2px}
.toolbar,details{border-top:1px solid var(--edge);padding-top:18px}
.toolbar,.legend,#custom{flex-wrap:wrap}
nav{gap:3px;border-radius:9px;background:var(--soft);padding:3px}
nav button{background:none;border-color:transparent;color:var(--sub);font-size:13px;white-space:nowrap}
nav button[aria-pressed=true]{color:var(--blue);font-weight:600;background:var(--surface);border-color:var(--edge);box-shadow:0 1px 3px #0e26450b}
#custom{margin:12px 0;color:var(--sub);justify-content:end;font-size:13px}
[hidden]{display:none!important}
.metrics{margin:20px 0 6px;gap:0}
.metrics div{flex:1;border-left:1px solid var(--edge);padding-left:clamp(14px,3.5vw,42px)}
.metrics div:first-child{padding:0;border:0}
.metrics strong{display:block;line-height:1.4;font-size:clamp(19px,3vw,27px);font-weight:600}
.metrics span{font-size:13px;color:var(--sub)}
#coverage{min-height:19px}
.chartTitle{margin-top:22px;flex-wrap:wrap}
.chartTitle h2{font-size:15px}
.legend{gap:15px}
.legend span::before{content:"";display:inline-block;background:var(--tone);width:14px;height:3px;vertical-align:middle;margin-right:5px;border-radius:2px}
.legend span:nth-child(2)::before{background:var(--blue);width:9px;height:9px;border-radius:50%}
.legend span:nth-child(3)::before{background:var(--warm);width:8px;height:8px;transform:rotate(45deg);border-radius:0}
#plot{position:relative;margin-top:8px;cursor:crosshair;touch-action:pan-y;user-select:none}
#plot svg{display:block;width:100%;height:240px;overflow:visible}
#plot text{font:11px -apple-system,BlinkMacSystemFont,sans-serif;fill:var(--sub)}
#emptyPlot{position:absolute;inset:0;display:grid;place-items:center;color:var(--sub);font-size:13px}
#detail{background:var(--wash);border-radius:10px;padding:12px 15px;min-height:72px;margin:8px 0 16px}
#route{font-size:14px;font-weight:550;overflow-wrap:anywhere}
#cursorTitle{font-size:12px;color:var(--blue);margin-bottom:3px}
#detail button{color:var(--blue);font-size:18px;padding:1px 9px}
#detail .flex{gap:5px}
#route span{color:var(--blue)}
#usage{border-top:1px solid var(--edge);padding-top:20px;margin-top:22px}
.scroll{max-height:315px;overflow:auto;margin-top:10px}
table{width:100%;border-collapse:collapse;font-size:13px;text-align:right;white-space:nowrap}
th,td{padding:9px 10px;border-bottom:1px solid var(--edge)}
th{font-weight:500;color:var(--sub);background:var(--soft);position:sticky;top:0}
td:first-child,th:first-child{text-align:left}
td:first-child{white-space:normal;overflow-wrap:anywhere}
td:last-child{min-width:95px}
#usage .hint{margin-top:10px}
details{margin-top:22px}summary{padding:0;list-style:none;cursor:pointer}
summary::-webkit-details-marker{display:none}
summary::after{content:"";width:6px;height:6px;transform:rotate(45deg);border-right:1.7px solid var(--sub);border-bottom:1.7px solid var(--sub);margin:0 4px 3px auto}
details[open] summary::after{transform:rotate(225deg);margin-bottom:-3px}
#count{font-size:12px;color:var(--sub)}
.loghead{margin:10px 0}label{cursor:pointer;gap:6px}
ol{margin:0;list-style:none;padding:0;max-height:315px;overflow:auto}
li{display:grid;grid-template-columns:12px 1fr auto;align-items:baseline;column-gap:7px;padding:12px 8px 12px 0;font-size:13px}
li+li{border-top:1px solid var(--edge)}
li::before{content:"";width:7px;height:7px;align-self:start;margin:6px 0 0 2px;border-radius:50%;background:var(--mark,var(--sub))}
li b{font-weight:550}li time{color:var(--sub);font-size:12px;white-space:nowrap}
li p{grid-column:2/-1;color:var(--sub);margin-top:4px;overflow-wrap:anywhere}
li[data-kind=ok]{--mark:var(--tone)}li[data-kind=switched]{--mark:var(--blue)}
li[data-kind=no_candidate],li[data-kind=disconnected],li[data-kind=controller_error]{--mark:var(--hot)}
#empty{text-align:center;color:var(--sub);padding:15px 0}
@media(max-width:700px){
main{width:100%;padding:18px 15px;margin:0;border:0;border-radius:0;box-shadow:none}
body{background:var(--surface)}nav{width:100%;justify-content:space-between;gap:0}nav button{padding:6px 3px;flex:1;font-size:12px}
.metrics{flex-wrap:wrap;row-gap:14px}.metrics div{flex:0 0 50%}.metrics div:nth-child(3){padding:0;border:0}
#custom{justify-content:start}.legend{gap:10px}
#detail{padding:10px}.chartTitle{gap:5px}#route{font-size:13px}
th,td{padding:8px 5px}td:last-child{min-width:0}
}
.reportbar,.filters{flex-wrap:wrap}
#search{border:1px solid var(--edge);border-radius:7px;font-size:13px;width:135px;background:var(--surface);padding:6px 10px}
.scroll{max-height:392px}
th,td{padding:10px 8px}
td.node{text-align:left;white-space:normal;min-width:117px;overflow-wrap:anywhere}
td:last-child{min-width:0}
th button{font-size:12px;font-weight:500;background:transparent;border:0;padding:4px 0;line-height:1.4}
th[aria-sort=ascending] button,th[aria-sort=descending] button{color:var(--blue)}
th[aria-sort=ascending] button:after{content:" ↑"}
th[aria-sort=descending] button:after{content:" ↓"}
.entries{font-weight:600}
.meter{display:inline-flex;width:58px;height:6px;overflow:hidden;border-radius:3px;vertical-align:middle;margin-right:8px}
td:has(.meter){min-width:134px}
tr:hover td{background:var(--soft)}
td.fail{color:var(--hot)}td.slow{color:var(--warm)}
sup{font-size:11px;color:var(--sub);margin-left:2px}
.scale{color:var(--sub);font-size:12px;margin-top:10px}
.scale i{background:var(--tone);border-radius:50%;width:7px;height:7px;display:inline-block;vertical-align:middle;margin:0 5px 2px 12px}
.scale i:first-child{margin-left:0}
.scale i:nth-child(2){background:var(--warm)}
.scale i:nth-child(3){background:var(--hot)}
@media(max-width:700px){.filters{gap:5px;width:100%}#search{min-width:75px;width:0;flex:1}.filters select{padding:6px 4px}td.node{max-width:126px}td,th{padding:8px 6px}.meter{width:31px}td:has(.meter){min-width:101px}}
#globalRange{margin-left:auto}
#globalInfo{display:flex;align-items:center;gap:10px;justify-content:flex-end;font-size:12px;color:var(--sub);flex-wrap:wrap}
#globalInfo:not(:has(button:not([hidden]))):has(#globalDates:empty){display:none}
#globalInfo>*:empty{display:none}
#resetAll,#follow{color:var(--blue);background:var(--wash);border:0;font-size:12px}
#globalInfo{margin-top:6px}
.overview{margin-top:18px}
.scope{display:inline-flex;align-items:center;gap:6px;color:var(--sub);font-size:12px;font-weight:400;line-height:1.4;padding:4px 8px;background:var(--soft);border:1px solid transparent;max-width:100%}
.scope::after{content:'';width:5px;height:5px;flex-shrink:0;border:solid currentColor;border-width:0 1.4px 1.4px 0;transform:rotate(45deg);margin:0 2px 3px 1px}
.scope.independent{background:var(--wash);color:var(--blue)}
.metrics{margin-top:12px;align-items:flex-start}
.metrics div{min-width:0}
.metrics .scope{background:transparent;gap:5px;padding:3px 0;font-size:13px;border:0;text-align:left}
.metrics .scope .value:empty{display:none}
.metrics .scope.independent .value{display:block;color:var(--blue);font-size:11px}
.metrics .scope.independent{flex-wrap:wrap}
.metrics .scope.independent .value{order:3;flex-basis:100%}
.metrics .scope.independent::after{order:2}
.metrics div{display:flex;flex-direction:column;align-items:flex-start}
.metrics strong{margin-top:auto}
.metrics{align-items:stretch}
.scope:hover,button.scope:not(:disabled):hover{border-color:transparent;background:var(--wash)}
#picker{border:1px solid var(--edge);border-radius:18px;padding:22px;width:min(440px,94vw);color:var(--ink);background:var(--surface);box-shadow:0 16px 65px #101f3530}
#picker::backdrop{background:#0c1f3e55}
#choices{margin:18px 0 10px;display:flex;flex-wrap:wrap;gap:6px}
#choices button{flex:1;white-space:nowrap;padding:6px 4px}
#choices [aria-pressed=true],#apply{background:var(--blue);color:var(--surface);border-color:var(--blue)}
#follow{width:100%;padding:8px}
#custom{margin:18px 0 0;padding-top:16px;border-top:1px solid var(--edge)}
#custom label{display:flex;justify-content:space-between;margin:10px 0;cursor:auto}
#custom input{width:75%;min-width:0}
#custom .flex{justify-content:end;margin-top:12px}
#dateError{color:var(--hot)}
#pickerTitle{font-size:16px}
#coverage{margin-top:8px}
.chartTitle .flex,.reportbar .flex,.loghead{flex-wrap:wrap}
@media(max-width:700px){
 #globalRange{margin-left:0}
 .metrics div{flex:0 0 50%}
 .metrics .scope{font-size:12px}
 .metrics .scope.independent .value{font-size:11px}
 .filters{flex:1 1 300px}
 .filters #search{min-width:70px}
 #custom input{width:78%;padding:5px 3px}
}
#faults{margin-top:14px;padding-top:12px}
#faults summary{font-size:14px}
#faultCount{font-size:12px;font-weight:500;color:var(--sub)}
#faultStats{font-variant-numeric:tabular-nums;margin-top:10px}
#faultRows{max-height:320px}
#faultRows b{overflow-wrap:anywhere}
#pageControls{justify-content:flex-end;margin-top:9px}
li[data-kind="probe_error"]{--mark:var(--hot)}
li .diagnosis{color:var(--warm)}
.loghead{flex-wrap:wrap}
.viewTools{margin-top:16px;flex-wrap:wrap}
#views{background:var(--soft);gap:2px;padding:3px;border-radius:9px}
#views button{display:flex;align-items:center;gap:6px;color:var(--sub);border-color:transparent;background:transparent;padding:5px 11px}
#views button[aria-pressed=true]{border-color:var(--edge);background:var(--surface);color:var(--blue);font-weight:600;box-shadow:0 1px 3px #0e26450b}
#views svg{height:16px;width:16px;stroke:currentColor;stroke-width:2;stroke-linecap:round;fill:none}
#views button:hover,#direction:hover{color:var(--blue)}
#chartTools{gap:7px}
#chartTools>*{font-size:12px}
.barInfo{margin:10px 0 6px;flex-wrap:wrap;gap:4px}
#barLegend,#usage #barHelp{font-size:12px;margin:0}
#bars{max-height:421px;overflow-y:auto;overscroll-behavior:contain;scrollbar-width:thin;scroll-padding-top:37px}
.barGrid{display:grid;width:100%;grid-template-columns:minmax(118px,21%) minmax(0,1fr) 76px 56px;align-items:center;gap:13px;text-align:right;padding:0 10px}
.barGrid>span:first-child{text-align:left;overflow-wrap:anywhere}
#axis{position:sticky;top:0;z-index:1;background:var(--soft);color:var(--sub);font-size:12px;height:35px;border-radius:6px}
#ticks{display:flex;justify-content:space-between;font-size:11px}
button.barGrid{min-height:38px;line-height:1.35;border:0;border-radius:0;background:transparent;font-size:13px;padding-block:6px}
button.barGrid:hover,button.barGrid[aria-pressed=true]{background:var(--wash);color:var(--blue)}
button.barGrid:focus-visible{outline-offset:-2px}
.barGrid>span:last-child{color:var(--sub);font-size:12px}
.barGrid b{font-weight:600;white-space:nowrap}
.track{height:15px;border-radius:4px;display:flex;overflow:hidden;position:relative;background:var(--soft)}
.track::after{content:'';position:absolute;inset:0;background:linear-gradient(90deg,transparent calc(100% - 1px),var(--edge) 0);background-size:25% 100%;opacity:.55}
.track i{display:block}
.track.missing{background:repeating-linear-gradient(-45deg,var(--soft),var(--soft) 4px,var(--edge) 4px,var(--edge) 5px)}
.barPeriod{font-size:12px;color:var(--sub);font-weight:600;padding:10px 10px 4px;border-top:1px solid var(--edge)}
#barExtra{background:var(--wash);padding:11px 13px;border-radius:8px;overflow-wrap:anywhere;line-height:1.75}
#barRows .blank{padding:25px 0;text-align:center}
#usage .scaleNote{margin:8px 0 0}
@media(max-width:640px){
 .barGrid{grid-template-columns:minmax(92px,30%) minmax(0,1fr) 56px 34px;gap:6px;padding-inline:2px}
 button.barGrid{font-size:12px;min-height:42px}
 .track{height:14px}
 #ticks span:nth-child(even):not(:last-child){visibility:hidden;width:0}
 .viewTools{gap:7px}
 #views button{font-size:12px;gap:4px;padding:5px 7px}
 #chartTools{gap:4px}
 #chartTools>*{padding:6px 4px}
 #barLegend,#usage #barHelp{font-size:11px}
}
</style></head>
<body><main>
<header><span><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.3" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M1 12h5l4-9 4 18 4-9h5"/></svg>当前节点</span><time>读取中…</time></header>
<section aria-live="polite"><h1>—</h1><output aria-label="最近延迟"><bdi>—</bdi><small hidden>ms</small></output></section>
<div id="stats">
<div class="toolbar">
<h2>全局时间范围</h2>
<nav id="globalRange" aria-label="全局时间范围">
<button data-sec="900">15 分钟</button>
<button data-sec="3600" aria-pressed="true">1 小时</button>
<button data-sec="21600">6 小时</button>
<button data-sec="86400">24 小时</button>
<button data-sec="604800">7 天</button>
<button data-sec="0">自定义</button>
</nav>
</div>
<div id="globalInfo"><span id="globalDates"></span><span id="separate"></span><button id="resetAll" hidden>全部跟随全局</button></div>
<dialog id="picker" aria-labelledby="pickerTitle">
<h2 id="pickerTitle">选择时间范围</h2>
<div id="choices"></div>
<button id="follow" type="button">跟随全局</button>
<form id="custom">
<h3>自定义时间</h3>
<label>开始<input type="datetime-local" id="from" required></label>
<label>结束<input type="datetime-local" id="to" required></label>
<p id="dateError" role="alert"></p>
<div class="flex"><button id="cancel" type="button">取消</button><button id="apply">应用范围</button></div>
</form>
</dialog>
<div class="overview flex"><h2>切换统计</h2><button type="button" class="scope" aria-haspopup="dialog" data-scope="overview"><span class="value"></span></button></div>
<div id="error" role="alert" style="color:var(--hot)"></div>
<div class="metrics">
<div><button type="button" class="scope" aria-haspopup="dialog" data-scope="total">切换次数<span class="value"></span></button><strong id="total">—</strong></div>
<div><button type="button" class="scope" aria-haspopup="dialog" data-scope="frequency">切换频率 · 次/小时<span class="value"></span></button><strong id="frequency">—</strong></div>
<div><button type="button" class="scope" aria-haspopup="dialog" data-scope="average">平均切换间隔<span class="value"></span></button><strong id="average">—</strong></div>
<div><button type="button" class="scope" aria-haspopup="dialog" data-scope="distinct">切入节点数<span class="value"></span></button><strong id="distinct">—</strong></div>
</div>
<p id="coverage" class="hint"></p>
<div class="flex apart chartTitle"><div class="flex"><h2>延迟与切换 <small class="sub">ms</small></h2><button type="button" class="scope" aria-haspopup="dialog" data-scope="chart"><span class="value"></span></button></div>
<div class="legend"><span>节点延迟</span><span>切入新节点</span><span>切换前</span></div></div>
<div id="plot" tabindex="0" aria-label="节点延迟时间图，左右方向键逐次查看切换，拖选时间段放大">
<svg role="img" aria-label="时间与延迟折线图"></svg>
<div id="emptyPlot" hidden>这段时间没有测速记录</div>
</div>
<div id="detail" class="flex apart">
<div><div id="cursorTitle"></div><div id="route"></div></div>
<div class="flex"><button id="prev" aria-label="上一次切换">‹</button><button id="next" aria-label="下一次切换">›</button></div>
</div>
<div class="hint">悬停或点选查看节点，横向拖选只放大此图，选择“跟随全局”还原。橙色虚线为 500 ms 阈值，测速失败不记为 0 ms。</div>
<div id="usage">
<div class="flex apart reportbar"><div class="flex"><h2>节点稳定性</h2><button type="button" class="scope" aria-haspopup="dialog" data-scope="stability"><span class="value"></span></button></div>
<div class="flex filters">
<input id="search" type="search" placeholder="查找节点" aria-label="查找节点">
<select id="source" aria-label="测速场景"><option value="live">在用节点</option><option value="candidate">候选节点</option></select>
<select id="grouping" aria-label="按时间分组"><option value="all">所选时段</option><option value="hour">按小时</option><option value="day">按天</option></select>
</div></div>
<p class="hint" id="reasonText"></p>
<div class="flex apart viewTools">
<div class="flex" role="group" aria-label="节点稳定性视图" id="views">
<button type="button" data-view="bars" aria-controls="barArea" aria-pressed="true"><svg viewBox="0 0 18 18" aria-hidden="true"><path d="M3 4h10M3 9h6M3 14h13"/></svg>柱状图</button>
<button type="button" data-view="list" aria-controls="listArea" aria-pressed="false"><svg viewBox="0 0 18 18" aria-hidden="true"><path d="M2 4h.1M2 9h.1M2 14h.1M6 4h10M6 9h10M6 14h10"/></svg>列表</button>
</div>
<div class="flex" id="chartTools">
<select id="barMetric" aria-label="柱状图指标">
<option value="ratio">复测达标率</option>
<option value="incoming">切入次数</option>
<option value="tests">样本数</option>
<option value="slow">超限次数</option>
<option value="failed">失败次数</option>
<option value="median">延迟中位数</option>
<option value="spread">波动幅度</option>
<option value="p90">P90 延迟</option>
</select>
<button type="button" id="direction" aria-label="切换柱状图排序方向">降序 ↓</button>
</div>
</div>
<div id="barArea">
<div class="barInfo flex apart">
<div class="scale" id="barLegend"><i></i>达标<i></i>超限<i></i>失败</div>
<span class="hint" id="barHelp">点击柱条查看明细</span>
</div>
<div id="bars" role="region" aria-label="节点稳定性柱状图" tabindex="0">
<div id="axis" class="barGrid"><span>节点</span><div id="ticks"></div><span id="barUnit"></span><span>样本</span></div>
<div id="barRows"></div>
</div>
<p id="barExtra" class="hint" aria-live="polite" hidden></p>
</div>
<div class="scroll" id="listArea" tabindex="0" aria-label="节点稳定性明细" hidden>
<table><thead><tr>
<th id="period" hidden>时段</th><th>节点</th>
<th data-field="incoming" id="incomingHead"><button>切入次数</button></th>
<th data-field="tests"><button>样本</button></th>
<th data-field="ratio"><button id="rateLabel">复测达标率</button></th>
<th data-field="slow"><button id="slowLabel">超 500 ms</button></th>
<th data-field="failed"><button>失败</button></th>
<th data-field="median"><button>中位数</button></th>
<th data-field="spread"><button>波动幅度</button></th>
<th data-field="p90"><button>P90</button></th>
</tr></thead><tbody></tbody></table>
</div>
<div id="listLegend" class="scale" hidden><i></i>达标<i></i>超限<i></i>失败　·　延迟单位 ms</div>
<p class="hint">* 表示不足 10 次。达标率包含失败样本。延迟只统计成功值，中位数代表典型延迟，波动幅度为中间 50% 的跨度（至少 4 次成功），P90 反映较慢时的表现（至少 10 次成功）。</p>
<details id="faults">
<summary>测速异常明细 <span id="faultCount"></span></summary>
<p class="hint">按节点稳定性时段和搜索条件筛选。主测速异常即记录，备用成功也会保留。稳定性表按本轮最终结果统计，控制接口故障不计入节点失败。</p>
<p id="faultStats"></p>
<ol id="faultRows" aria-label="异常测速记录" tabindex="0"></ol>
<p id="noFaults" class="hint">此范围暂无测速异常</p>
<div id="pageControls" class="flex" hidden><button id="newer">上一页</button><span id="pageNumber"></span><button id="older">下一页</button></div>
</details>
</div>
</div>
<details open id="recent">
<summary>最近事件 <span id="count"></span></summary>
<div class="loghead"><div class="flex">本机保留最近 50 条<button type="button" class="scope" aria-haspopup="dialog" data-scope="events"><span class="value"></span></button></div><div class="flex"><label><input type="checkbox" id="errorsOnly">只看测速异常</label><label><input type="checkbox" id="only">只看切换</label></div></div>
<ol aria-label="监控日志" tabindex="0"></ol>
<p id="empty" hidden>暂无记录</p>
</details>
</main>
<script>
const $=s=>document.querySelector(s);
let rows=[], previous='';
function stampAt(at){
  const t=new Date(at*1000),pad=n=>String(n).padStart(2,'0');
  const date=t.toDateString()===new Date().toDateString()?'':(t.getMonth()+1)+'月'+t.getDate()+'日 ';
  return date+[t.getHours(),t.getMinutes(),t.getSeconds()].map(pad).join(':');
}
const failureNames={timeout:'请求超时',refused:'连接被拒绝',dns:'DNS 解析失败',tls:'TLS 握手或证书异常',reset:'连接中断',network:'网络不可达',unexpected_status:'响应不符合 204 要求',controller:'本机控制接口异常',unknown:'内核未细分',legacy:'旧记录未分类'};
function probeText(a){
  const result=a.kind?(failureNames[a.kind]||failureNames.unknown):a.ms+' ms';
  const status=a.http?' · 接口 '+a.http:'';
  const time=a.elapsed!=null?' · 耗时 '+a.elapsed+' ms':'';
  const site=a.target==='cloudflare'?'Cloudflare':a.target==='gstatic'?'Gstatic':'';
  return (site?site+' ':'')+result+status+time;
}
function failedProbes(e){
  if(e.attempts?.length)return e.attempts.filter(a=>a.kind);
  if((e.state==='switched'&&!e.before)||(e.state==='no_candidate'&&!e.delay))return [{kind:'legacy'}];
  return [];
}
function diagnosticRows(data,candidates,query){
  const rows=[];
  function add(e,node,a,backup){
    if(node&&node.toLowerCase().includes(query))rows.push({at:e.at,node,a,backup});
  }
  for(const e of data){
    if(candidates){
      if(e.state!=='candidates')continue;
      for(const [node,a] of Object.entries(e.failures||{}))add(e,node,a);
      for(const [node,ms] of Object.entries(e.readings)){
        if(!ms&&!e.failures?.[node])add(e,node,{kind:'legacy'});
      }
    }else if(e.state!=='candidates'){
      const faults=failedProbes(e);
      if(faults.length)add(e,e.checked||e.old||e.current,faults[0],e.attempts?.[1]);
    }
  }
  return rows.reverse();
}
let faults=[],pageIndex=0;
function showFaults(){
  const list=$('#faultRows'), counts=new Map();
  let recovered=0;
  for(const r of faults){
    counts.set(r.a.kind,1+(counts.get(r.a.kind)||0));
    if(r.backup?.ms>0)recovered++;
  }
  $('#faultCount').textContent=faults.length+' 条';
  $('#faultStats').textContent=[...counts].sort((a,b)=>b[1]-a[1]).map(([k,n])=>(failureNames[k]||'未分类')+' '+n).join('　')+(recovered?'　备用测速成功 '+recovered:'');
  const size=12,pages=Math.ceil(faults.length/size);
  pageIndex=Math.min(pageIndex,Math.max(0,pages-1));
  $('#pageControls').hidden=pages<=1;
  $('#pageNumber').textContent=(pageIndex+1)+' / '+pages;
  $('#older').disabled=pageIndex+1>=pages;
  $('#newer').disabled=!pageIndex;
  const items= faults.slice(pageIndex*size,(pageIndex+1)*size).map(({at,node,a,backup})=>{
    const li=document.createElement('li');
    li.dataset.kind='probe_error';
    for(const [tag,value] of [['b',short(node)],['time',stampAt(at)],['p',probeText(a)],['p',backup?'复核 · '+probeText(backup):'']]){
      if(value){const label=document.createElement(tag);label.textContent=value;li.append(label)}
    }
    return li;
  });
  list.replaceChildren(...items);
  $('#noFaults').hidden=!!items.length;
}
function showDiagnostics(){
  faults=diagnosticRows(records,$('#source').value==='candidate',$('#search').value.trim().toLowerCase());
  showFaults();
}
$('#older').onclick=()=>{pageIndex++;showFaults();$('#faultRows').scrollTop=0};
$('#newer').onclick=()=>{pageIndex--;showFaults();$('#faultRows').scrollTop=0};

function describe(e){
  const reason={slow_connect:e.connect_ms?'建连 '+e.connect_ms+' ms':'建连慢',dial_failed:'建连失败'+(e.dial_kind&&e.dial_kind!=='unknown'?'（'+failureNames[e.dial_kind]+'）':'')}[e.reason];
  const delay=n=>n>0?n+' ms':'测速失败';
  const name=s=>(s||'').replace(/^🇺🇸\s*/,'');
  const cause=reason?reason+'，':'';
  switch(e.state){
    case 'ok': return [cause+'保留当前节点',name(e.current)+' · '+delay(e.delay)];
    case 'switched': if(!e.old)return ['已切换节点',name(e.current)+' · '+delay(e.delay)]; return [cause+'已切换至 '+e.rate+' 倍节点',
      name(e.old)+' ('+delay(e.before)+') → '+name(e.current)+' ('+delay(e.delay)+')'];
    case 'no_candidate': return [cause+'没有合格的候选节点',name(e.current)+' · '+delay(e.delay)+'，保留原节点'];
    case 'selection_changed':return ['节点选择已变化','本轮自动切换已取消'];
    case 'paused':return ['自动监控已暂停','美国自动组未启用或配置已变化'];
    case 'controller_error':return ['控制接口异常，已停止本轮处理',e.checked||e.error];
    case 'listening':return ['开始监听连接事件'];
    case 'disconnected':return ['与 Clash 断开连接','等待重新连接'];
    default:return ['监控状态已变化'];
  }
}
function render(list){
  rows=list;
  const interval=bounds(effective(ranges,'events'),now());
  const filtered=rows.filter(e=>within(e,interval)&&(!$('#errorsOnly').checked||failedProbes(e).length>0)&&(!$('#only').checked||e.state==='switched'));
  const key=JSON.stringify(filtered)+$('#errorsOnly').checked+$('#only').checked+new Date().toDateString();
  if(key===previous)return;
  previous=key;
  $('#count').textContent=filtered.length+' 条';
  $('#empty').hidden=filtered.length>0;
  $('#empty').textContent=$('#only').checked?'所选时段内没有切换记录':'最近 50 条事件中没有符合所选时段的记录';
  const log=$('#recent ol'), offset=log.scrollTop;
  const entries=filtered.map(e=>{
    const li=document.createElement('li');
    const [title,desc]=describe(e);
    li.dataset.kind=e.state;
    for(const [tag,text] of [['b',title],['time',stampAt(e.at)],['p',desc]]){
      if(!text)continue;
      const child=document.createElement(tag);
      child.textContent=text;
      li.append(child);
    }
    if(e.attempts?.length){
      const info=document.createElement('p');
      if(failedProbes(e).length)info.className='diagnosis';
      info.textContent=e.attempts.map(probeText).join(' ｜ ');
      li.append(info);
    }
    return li;
  });
  log.replaceChildren(...entries);
  log.scrollTop=offset;
}
$('#only').addEventListener('change',()=>{render(rows);$('#recent ol').scrollTop=0});
$('#errorsOnly').onchange=()=>{render(rows);$('#recent ol').scrollTop=0};
if(innerHeight<300)$('#recent').open=false;
function show(node,ms,at){
  const valid=ms>0, value=valid?String(ms):at?'失败':'—';
  let stamp=node?'等待测速':'暂时无法读取';
  if(at)stamp='上次测速 '+stampAt(at);
  $('main').dataset.state=!at?'':!valid||ms>delayLimit?'hot':ms>250?'warm':'ok';
  $('h1').textContent=node||'未连接';
  $('time').textContent=stamp;
  $('bdi').textContent=value;
  $('small').hidden=!valid;
  document.title=value+(valid?' ms':'')+' · '+(node||'未连接');
}
async function refresh(){
  try{
    const r=await fetch('/status',{cache:'no-store',signal:AbortSignal.timeout(5000)});
    if(!r.ok)throw Error();
    const {node,ms,at,events}=await r.json();
    render(events);
    syncStats(events);
    show(node,ms,at);
  }catch{show(null)}
  setTimeout(refresh,document.hidden?12000:2500);
}
const DAY=86400, pad=n=>String(n).padStart(2,'0'), now=()=>Math.floor(Date.now()/1000);
const local=t=>new Date(t*1000);
function clock(t,seconds=false){
  const d=local(t);
  return pad(d.getHours())+':'+pad(d.getMinutes())+(seconds?':'+pad(d.getSeconds()):'');
}
function day(t){const d=local(t);return pad(d.getMonth()+1)+'/'+pad(d.getDate())}
function dateTime(t){return day(t)+' '+clock(t)}
function asInput(t){const d=local(t);return d.getFullYear()+'-'+day(t).replace('/','-')+'T'+clock(t)}
const short=n=>(n||'').replace(/^🇺🇸\s*/,'');
const delayText=n=>n>0?n+' ms':'测速失败';
const pretty=n=>n.toLocaleString('zh-CN');
function duration(s){
  s=Math.round(s);
  if(s<60)return s+' 秒';
  if(s<3600)return Math.floor(s/60)+' 分 '+s%60+' 秒';
  return Math.floor(s/3600)+' 时 '+Math.floor(s%3600/60)+' 分';
}
// A range is a rolling duration (seconds) or a fixed half-open [from,to) interval.
const metrics=['total','frequency','average','distinct'];
const scopes=['overview','chart','stability','events',...metrics];
const titles={global:'全局',overview:'切换统计',chart:'延迟与切换',stability:'节点稳定性',events:'最近事件',
  total:'切换次数',frequency:'切换频率',average:'平均切换间隔',distinct:'切入节点数'};
const presets=new Map([[900,'15 分钟'],[3600,'1 小时'],[21600,'6 小时'],[86400,'24 小时'],[604800,'7 天']]);
function parentOf(id){return metrics.includes(id)?'overview':'global'}
function effective(ranges,id){
  return ranges[id]??ranges[parentOf(id)]??ranges.global;
}
function bounds(value,t){
  return Array.isArray(value)?value:[t+1-value,t+1];
}
function validRange(value,t){
  return presets.has(value)||(Array.isArray(value)&&value.length===2&&value.every(Number.isSafeInteger)
    && value[0]>= (Math.floor(t/DAY)-29)*DAY && value[0]<t && value[1]>value[0] && value[1]<=Math.ceil(t/60)*60);
}
function within(e,window){return e.at>=window[0]&&e.at<window[1]}
function summaryFor(entries,window,since,t){
  const elapsed=Math.min(window[1],t+1)-Math.max(window[0],since);
  const matches=entries.filter(e=>e.state==='switched'&&within(e,window));
  const count=matches.length;
  return {
    total:elapsed>0?pretty(count):'—',
    frequency:elapsed>=60?(3600*count/elapsed).toFixed(2):'—',
    average:count<2?'—':duration((matches[count-1].at-matches[0].at)/(count-1)),
    distinct:elapsed>0?pretty(new Set(matches.map(e=>e.current)).size):'—'
  };
}
const ranges={global:3600};
const cache=new Map();
let seq=0,start,end,records=[],switches=[],samples=[],selected=null,editing='global';
const picker=$('#picker');
function caption(value){
  if(!Array.isArray(value))return presets.get(value);
  return dateTime(value[0])+' – '+(day(value[0])===day(value[1])?clock(value[1]):dateTime(value[1]));
}
function showRanges(){
  const global=ranges.global;
  for(const btn of document.querySelectorAll('#globalRange button')){
    btn.setAttribute('aria-pressed',String(+btn.dataset.sec===(Array.isArray(global)?0:global)));
  }
  $('#globalDates').textContent=Array.isArray(global)?caption(global):'';
  const count=scopes.filter(id=>ranges[id]!=null).length;
  $('#resetAll').hidden=!count;
  $('#separate').textContent=count?count+' 项单独设置':'';
  for(const id of scopes){
    const button=$('[data-scope="'+id+'"]');
    const own=ranges[id]!=null, metric=metrics.includes(id);
    const text=own?caption(ranges[id]):metric?'跟随切换统计':'跟随全局';
    button.classList.toggle('independent',own);
    button.querySelector('.value').textContent=metric&&!own?'':text;
    button.title=titles[id]+' · '+text+(own?'':'（'+caption(effective(ranges,id))+'）');
    button.setAttribute('aria-label',titles[id]+'时间范围，'+text);
  }
}
function updateRange(id,value){
  if(['stability','global','reset'].includes(id))pageIndex=0;
  const old=effective(ranges,'chart');
  if(id==='reset'){
    for(const scope of scopes)delete ranges[scope];
  }else if(value===null)delete ranges[id];
  else ranges[id]=value;
  if(old!==effective(ranges,'chart'))selected=null;
  showRanges();
  render(rows);
  loadStats();
}
function openPicker(id){
  editing=id;
  const value=effective(ranges,id),[a,b]=bounds(value,now());
  $('#pickerTitle').textContent=titles[id]+'时间范围';
  $('#follow').hidden=id==='global';
  if(id!=='global'){
    const p=parentOf(id);
    $('#follow').textContent='跟随'+titles[p]+' · '+caption(effective(ranges,p));
  }
  $('#from').value=asInput(Math.floor(a/60)*60);
  $('#to').value=asInput(Math.ceil(b/60)*60);
  $('#dateError').textContent='';
  for(const btn of document.querySelectorAll('#choices button')){
    btn.setAttribute('aria-pressed',String(+btn.dataset.sec===value&&ranges[id]!=null));
  }
  picker.showModal();
}
function apply(value){
  picker.close();
  updateRange(editing,value);
}
for(const btn of document.querySelectorAll('#globalRange button')){
  const seconds=+btn.dataset.sec;
  btn.onclick=()=>seconds?updateRange('global',seconds):openPicker('global');
  if(seconds){
    const choice=btn.cloneNode(true);
    choice.onclick=()=>apply(seconds);
    $('#choices').append(choice);
  }
}
for(const btn of document.querySelectorAll('[data-scope]'))btn.onclick=()=>openPicker(btn.dataset.scope);
$('#resetAll').onclick=()=>updateRange('reset');
$('#follow').onclick=()=>apply(null);
$('#cancel').onclick=()=>picker.close();
picker.addEventListener('click',e=>{
  if(e.target===picker){
    const box=picker.getBoundingClientRect();
    if(e.clientX<box.left||e.clientX>box.right||e.clientY<box.top||e.clientY>box.bottom)picker.close();
  }
});
$('#custom').onsubmit=ev=>{
  ev.preventDefault();
  const value=[Date.parse($('#from').value)/1000,Date.parse($('#to').value)/1000];
  if(!validRange(value,now())){
    $('#dateError').textContent='请选择最近 30 天内的有效起止时间。';return;
  }
  apply(value);
};
showRanges();

async function loadStats(){
  const key=++seq,t=now(),today=Math.floor(t/DAY);
  const windows=Object.fromEntries(scopes.map(id=>[id,bounds(effective(ranges,id),t)]));
  const days=new Set();
  for(const [id,[a,b]] of Object.entries(windows)){
    if(id==='events')continue;
    for(let d=Math.max(today-29,Math.floor(a/DAY));d<=Math.min(today,Math.floor((b-1)/DAY));d++)days.add(d);
  }
  const data=[];
  let since=Infinity;
  try{
    for(const d of days){
      if(!cache.has(d)||d===today||cache.get(d).live){
        const res=await fetch('/history/'+d,{cache:'no-store'});
        if(!res.ok)throw Error();
        const items=(await res.text()).trim().split('\n').filter(Boolean).map(JSON.parse);
        if(key!==seq)return;
        cache.set(d,{meta:items.shift(),items,live:d===today});
      }
      const batch=cache.get(d);
      since=Math.min(since,batch.meta.since);
      for(const event of batch.items)if(!event.count)data.push(event);
    }
    if(key!==seq)return;
    for(const d of cache.keys())if(d<today-29)cache.delete(d);
    $('#error').textContent='';
    data.sort((a,b)=>a.at-b.at);
    const changes=data.filter(e=>e.state==='switched');
    const reports=new Map();
    for(const id of metrics){
      const win=windows[id],key=win.join(',');
      if(!reports.has(key))reports.set(key,summaryFor(changes,win,since,t));
      $('#'+id).textContent=reports.get(key)[id];
      $('#'+id).title=dateTime(win[0])+' 至 '+dateTime(win[1])+
        (since>=win[1]?' · 暂无记录':since>win[0]?' · 记录始于 '+dateTime(since):'');
    }
    const [a,b]=windows.overview,frequency=windows.frequency;
    $('#coverage').textContent='切换统计 '+dateTime(a)+' 至 '+dateTime(b)+
      (since>=frequency[1]?' · 频率所选时段暂无记录':since>frequency[0]?' · 频率从 '+dateTime(since)+' 起折算':' · 频率按所选时长折算');
    [start,end]=windows.chart;
    samples=data.filter(e=>within(e,windows.chart)&&['ok','no_candidate','switched'].includes(e.state));
    switches=samples.filter(e=>e.state==='switched');
    records=data.filter(e=>within(e,windows.stability));
    if(selected)selected=samples.find(e=>e.at===selected.at&&e.current===selected.current&&e.state===selected.state)||null;
    usage();draw();
  }catch(err){if(key===seq)$('#error').textContent='统计未能更新，显示上次成功读取的数据。'}
}
// In-use probes and candidate batches are counted separately.
function percentile(values,q){
  if(!values.length)return null;
  const pos=(values.length-1)*q,i=Math.floor(pos),fraction=pos-i;
  return values[i]+fraction*(values[Math.ceil(pos)]-values[i]);
}
const delayLimit=500;
function summarize(events,mode,candidates){
  const groups=new Map();
  function nodeAt(at,node){
    const stamp=new Date(at*1000);
    if(mode==='hour')stamp.setMinutes(0,0,0);
    if(mode==='day')stamp.setHours(0,0,0,0);
    const t=mode==='all'?0:stamp.getTime()/1000;
    const key=t+'|'+node;
    if(!groups.has(key))groups.set(key,{t,node,incoming:0,valid:[],slow:0,failed:0});
    return groups.get(key);
  }
  function sample(at,node,ms){
    const item=nodeAt(at,node);
    if(!Number.isFinite(ms)||ms<=0)item.failed++;
    else{
      item.valid.push(ms);
      if(ms>delayLimit)item.slow++;
    }
  }
  for(const e of events){
    if(e.state==='switched'){
      if(!candidates)nodeAt(e.at,e.current).incoming++;
      if(!candidates&&e.old)sample(e.at,e.old,e.before);
    }else if(!candidates&&(e.state==='ok'||e.state==='no_candidate')){
      sample(e.at,e.current,e.delay);
    }else if(candidates&&e.state==='candidates'){
      for(const [node,ms] of Object.entries(e.readings))sample(e.at,node,ms);
    }
  }
  for(const v of groups.values()){
    const vals=v.valid.sort((a,b)=>a-b);
    v.tests=vals.length+v.failed;
    v.good=vals.length-v.slow;
    v.ratio=v.tests?v.good/v.tests:null;
    v.median=percentile(vals,.5);
    v.spread=vals.length>=4?percentile(vals,.75)-percentile(vals,.25):null;
    v.p90=vals.length>=10?percentile(vals,.90):null;
  }
  return [...groups.values()];
}
const sort={field:'ratio',desc:true};
const formatMS=v=>v===null?'—':Number(v.toFixed(1)).toLocaleString('zh-CN');
const percent=v=>v===null?'—':Number((v*100).toFixed(1))+'%';
const msFields=['median','spread','p90'];
function metricValue(row,field){
  if(!row.tests&&(field==='slow'||field==='failed'))return null;
  return row[field];
}
function metricMax(list,field){
  if(field==='ratio')return 1;
  const max=list.reduce((n,v)=>Math.max(n,metricValue(v,field)||0),0);
  if(max<=4)return Math.max(1,Math.ceil(max));
  const step=10**Math.floor(Math.log10(max/4));
  return Math.ceil(max/(4*step))*step*4;
}
function barParts(row,field,maximum){
  const value=metricValue(row,field);
  if(value===null)return [];
  if(field==='ratio')return [['tone',row.good],['warm',row.slow],['hot',row.failed]]
    .filter(([,n])=>n>0).map(([color,n])=>[color,100*n/row.tests]);
  return [[field==='failed'?'hot':field==='slow'?'warm':'blue',100*value/maximum]];
}
function barValue(v,field){
  const n=metricValue(v,field);
  if(n===null)return '—';
  if(field==='ratio')return percent(n);
  if(msFields.includes(field))return formatMS(n);
  return pretty(n);
}
function periodLabel(t,mode){return mode==='hour'?dateTime(t):mode==='day'?day(t):''}
function rowInfo(v,mode,candidates){
  const info=[periodLabel(v.t,mode),short(v.node)];
  if(!candidates)info.push('切入 '+v.incoming+' 次');
  info.push('样本 '+v.tests+' 次');
  if(v.tests){
    info.push('达标 '+v.good+' 次','超限 '+v.slow+' 次','失败 '+v.failed+' 次');
    for(const [field,label] of [['median','中位数'],['spread','波动幅度'],['p90','P90']]){
      if(v[field]!==null)info.push(label+' '+formatMS(v[field])+' ms');
    }
  }
  return info.filter(Boolean).join(' · ');
}
let viewMode='bars',activeBar='',renderKey='';
try{if(localStorage.getItem('stabilityView')==='list')viewMode='list'}catch{}
function setView(mode){
  viewMode=mode;
  const bars=mode==='bars';
  $('#barArea').hidden=$('#chartTools').hidden=!bars;
  $('#listArea').hidden=$('#listLegend').hidden=bars;
  for(const btn of document.querySelectorAll('#views button'))btn.setAttribute('aria-pressed',String(btn.dataset.view===mode));
}
setView(viewMode);
for(const btn of document.querySelectorAll('#views button')){
  btn.onclick=()=>{
    setView(btn.dataset.view);
    try{localStorage.setItem('stabilityView',viewMode)}catch{}
    usage();
  };
}
function changeBars(){
  activeBar='';
  $('#bars').scrollTop=0;
  usage();
}
$('#barMetric').onchange=()=>{
  sort.field=$('#barMetric').value;
  sort.desc=!msFields.includes(sort.field);
  changeBars();
};
$('#direction').onclick=()=>{sort.desc=!sort.desc;changeBars()};
function emptyMessage(query,candidates){
  return query?'未找到匹配节点':candidates?'这段时间还没有候选批次记录。下次筛选时会自动记录。':'这段时间没有切换或在用复测记录。';
}
function renderBars(list,mode,candidates,query){
  const field=sort.field, ratio=field==='ratio', ms=msFields.includes(field);
  const max=metricMax(list,field);
  const select=$('#barMetric');
  select.querySelector('[value=incoming]').hidden=candidates;
  select.querySelector('[value=incoming]').disabled=candidates;
  select.querySelector('[value=ratio]').textContent=candidates?'入选达标率':'复测达标率';
  select.value=field;
  $('#direction').textContent=sort.desc?'降序 ↓':'升序 ↑';
  $('#barUnit').textContent=ratio?'达标率':ms?'毫秒':'次数';
  $('#barLegend').hidden=!ratio;
  $('#barHelp').textContent=(ratio?'':select.selectedOptions[0].textContent+' · ')+(list.some(v=>metricValue(v,field)===null)?'斜纹表示样本不足 · ':'')+'点击柱条查看明细';
  const key=JSON.stringify([mode,candidates,field,sort.desc,query,list.map(v=>[v.t,v.node,v.tests,v.incoming,v.slow,v.failed,v.median,v.spread,v.p90])]);
  if(key===renderKey)return;
  renderKey=key;
  const container=$('#barRows'),hadFocus=container.contains(document.activeElement);
  const focused=hadFocus?document.activeElement.dataset.id:'';
  function make(tag,text,cls){
    const el=document.createElement(tag);
    if(text!=null)el.textContent=text;
    if(cls)el.className=cls;
    return el;
  }
  const parts=!ratio&&max<4?1:4;
  $('#ticks').replaceChildren(...Array.from({length:parts+1},(_,i)=>make('span',ratio?percent(i/parts):pretty(max*i/parts))));
  const frag=document.createDocumentFragment();
  let period=null,focus=null,selected=null;
  for(const v of list){
    if(mode!=='all'&&period!==v.t){
      period=v.t;
      frag.append(make('h3',periodLabel(period,mode),'barPeriod'));
    }
    const row=make('button',null,'barGrid'),id=v.t+'|'+v.node;
    row.type='button';row.dataset.id=id;
    row.title=rowInfo(v,mode,candidates);
    row.setAttribute('aria-label',row.title+' · '+select.selectedOptions[0].textContent+' '+barValue(v,field));
    row.setAttribute('aria-pressed',String(activeBar===id));
    const track=make('span',null,'track');
    if(metricValue(v,field)===null)track.classList.add('missing');
    for(const [tone,width] of barParts(v,field,max)){
      const segment=make('i');
      segment.style.background='var(--'+tone+')';
      segment.style.width=width+'%';
      track.append(segment);
    }
    const tests=make('span',pretty(v.tests));
    if(v.tests>0&&v.tests<10)tests.append(make('sup','*'));
    row.append(make('span',short(v.node)),track,make('b',barValue(v,field)),tests);
    if(id===activeBar)selected=row;
    if(id===focused)focus=row;
    frag.append(row);
  }
  if(!list.length)frag.append(make('p',emptyMessage(query,candidates),'hint blank'));
  container.replaceChildren(frag);
  showBarDetail(selected);
  if(focus)focus.focus({preventScroll:true});
}
function showBarDetail(row){
  const detail=$('#barExtra');
  activeBar=row?row.dataset.id:'';
  detail.hidden=!row;
  detail.textContent=row?row.title:'';
}
$('#barRows').onclick=e=>{
  const row=e.target.closest('button');
  if(!row)return;
  const open=activeBar!==row.dataset.id;
  const old=$('#barRows [aria-pressed=true]');
  if(old)old.setAttribute('aria-pressed','false');
  row.setAttribute('aria-pressed',String(open));
  showBarDetail(open?row:null);
};
let tableSource=null,view='',tableRows=[];
function usage(){
  const mode=$('#grouping').value,candidates=$('#source').value==='candidate';
  if(tableSource!==records||view!==mode+candidates){
    tableRows=summarize(records,mode,candidates);
    view=mode+candidates;tableSource=records;
  }
  $('#period').hidden=mode==='all';
  $('#incomingHead').hidden=candidates;
  $('#rateLabel').textContent=candidates?'入选达标率':'复测达标率';
  $('#slowLabel').textContent='超 '+delayLimit+' ms';
  $('#reasonText').textContent=candidates?
    '按倍率从低到高，每批最多测 8 个。遇到有节点 ≤500 ms 的批次，选该批最快的并停止。历史候选也按此标准统计。':
    '切入只计监控确认的自动切换。仅在 TCP 建连 ≥500 ms 或拨号失败时复测，复测延迟 ≤500 ms 达标。没有定时测速。';
  const query=$('#search').value.trim().toLowerCase();
  const list=tableRows.filter(v=>v.node.toLowerCase().includes(query));
  for(const th of document.querySelectorAll('th[data-field]')){
    th.setAttribute('aria-sort',th.dataset.field===sort.field?(sort.desc?'descending':'ascending'):'none');
  }
  list.sort((a,b)=>{
    if(a.t!==b.t)return b.t-a.t;
    const x=metricValue(a,sort.field),y=metricValue(b,sort.field);
    if((x===null)!==(y===null))return x===null?1:-1;
    return (sort.desc?-1:1)*(x-y)||b.tests-a.tests||a.node.localeCompare(b.node);
  });
  showDiagnostics();
  if(viewMode==='bars'){
    renderBars(list,mode,candidates,query);
    return;
  }
  const fragment=document.createDocumentFragment();
  for(const v of list){
    const tr=document.createElement('tr');
    function cell(val){const td=tr.insertCell();td.textContent=val;return td}
    if(mode!=='all')cell(mode==='hour'?dateTime(v.t):day(v.t));
    const name=cell(short(v.node));
    name.className='node'; name.title=v.node;
    if(!candidates)cell(pretty(v.incoming)).className='entries';
    const count=cell(pretty(v.tests));
    if(v.tests>0&&v.tests<10){
      const mark=document.createElement('sup');
      mark.textContent='*';mark.title='不足 10 次，仅供参考';count.append(mark);
    }
    const ratio=cell(percent(v.ratio));
    if(v.tests){
      ratio.title=v.good+' 次达标，'+v.slow+' 次超限，'+v.failed+' 次失败';
      const meter=document.createElement('div');meter.className='meter';
      for(const [n,tone] of [[v.good,'tone'],[v.slow,'warm'],[v.failed,'hot']]){
        if(n){const part=document.createElement('i');part.style.width=100*n/v.tests+'%';part.style.background='var(--'+tone+')';meter.append(part)}
      }
      ratio.prepend(meter);
    }
    cell(v.tests?pretty(v.slow):'—').className=v.slow?'slow':'';
    cell(v.tests?pretty(v.failed):'—').className=v.failed?'fail':'';
    cell(formatMS(v.median));cell(formatMS(v.spread));cell(formatMS(v.p90));
    fragment.append(tr);
  }
  if(!list.length){
    const tr=document.createElement('tr'),td=tr.insertCell();td.colSpan=10;
    td.textContent=emptyMessage(query,candidates);    td.className='hint';fragment.append(tr);
  }
  $('tbody').replaceChildren(fragment);
}
$('#grouping').onchange=()=>{changeBars();$('#listArea').scrollTop=0};
$('#search').oninput=()=>{pageIndex=0;changeBars();$('#listArea').scrollTop=0};
$('#source').onchange=()=>{
  pageIndex=0;
  if(sort.field==='incoming'&&$('#source').value==='candidate'){sort.field='ratio';sort.desc=true}
  changeBars();$('#listArea').scrollTop=0;
};
for(const th of document.querySelectorAll('th[data-field]')){
  th.querySelector('button').onclick=()=>{
    const field=th.dataset.field;
    sort.desc=field===sort.field?!sort.desc:!['median','p90','spread'].includes(field);
    sort.field=field;changeBars();$('#listArea').scrollTop=0;
  };
}
const plot=$('#plot'), svg=$('#plot svg');
let xFor, yFor, toTime, anchor=null;
function draw(){
  if(!start||!plot.clientWidth)return;
  const width=plot.clientWidth, left=39, right=width-19, top=16,bottom=210;
  const high=samples.reduce((m,e)=>Math.max(m,e.before||0,e.delay||0),delayLimit);
  const step=Math.ceil(high/400)*100;
  const ceil=step*4;
  xFor=t=>left+(t-start)/(end-start)*(right-left);
  yFor=n=>bottom-(bottom-top)*n/ceil;
  toTime=x=>start+(end-start)*Math.min(1,Math.max(0,(x-left)/(right-left)));
  svg.setAttribute('viewBox','0 0 '+width+' 240');
  const parts=[];
  const line=(x1,y1,x2,y2,tone,more='')=>parts.push('<line x1="'+x1+'" y1="'+y1+'" x2="'+x2+'" y2="'+y2+'" stroke="var(--'+tone+')" '+more+'/>');
  function text(x,y,label,align='middle'){parts.push('<text x="'+x+'" y="'+y+'" text-anchor="'+align+'">'+label+'</text>')}
  for(let i=0;i<=4;i++){
    const y=yFor(i*step);
    line(left,y,right,y,'edge');
    text(left-8,y+4,i*step,'end');
  }
  const long=end-start>DAY, ticks=Math.max(1,Math.min(6,Math.floor((right-left)/(long?112:74))));
  for(let i=0;i<=ticks;i++){
    const t=start+(end-start)*i/ticks;
    text(xFor(t),232,long?dateTime(t):clock(t,end-start<360),i===0?'start':i===ticks?'end':'middle');
  }
  line(left,yFor(delayLimit),right,yFor(delayLimit),'warm','stroke-dasharray="4 5" opacity=".65"');
  const nearestTick=Math.round(delayLimit/step)*step;
  if(Math.abs(yFor(nearestTick)-yFor(delayLimit))>=14)text(left-8,yFor(delayLimit)+4,delayLimit,'end');
  let path='',last=null;
  for(const e of samples){
    const x=xFor(e.at);
    const changed=e.state==='switched',val=changed?e.before:e.delay;
    if(val>0){
      const join=last&&last.delay>0&&last.current===(changed?e.old:e.current);
      path+=(join?'L':'M')+x+','+yFor(val)+' ';
    }
    if(changed&&e.delay>0){
      if(!val && last?.delay>0 && last.current===e.old)
        line(xFor(last.at),yFor(last.delay),x,yFor(e.delay),'tone','stroke-dasharray="3 4" opacity=".6"');
      path+='M'+x+','+yFor(e.delay)+' ';
    }
    last=e;
  }
  parts.push('<path d="'+path+'" stroke="var(--tone)" stroke-width="2" fill="none" stroke-linejoin="round"/>');
  for(const e of samples){
    const x=xFor(e.at),y=yFor(e.delay||0);
    if(e.state==='switched'){
      if(e.before>0){
        const prev=yFor(e.before);
        line(x,prev,x,y,'warm','stroke-width="1.7" stroke-dasharray="3 3"');
        parts.push('<path d="M'+x+' '+(prev-5)+'l5 5 -5 5 -5 -5Z" fill="var(--warm)"/>');
      }else{
        line(x,top,x,y,'blue','opacity=".25" stroke-dasharray="3 4"');
      }
      parts.push('<circle cx="'+x+'" cy="'+y+'" r="5" stroke="var(--surface)" stroke-width="1.5" fill="var(--blue)"/>');
    }else if(e.delay>0)parts.push('<circle cx="'+x+'" cy="'+y+'" r="2.8" fill="var(--tone)"/>');
  }
  parts.push('<rect id="brush" y="12" height="198" fill="var(--blue)" opacity=".15" width="0"/>',
    '<g id="pointer" visibility="hidden" stroke="var(--blue)"><line y1="12" y2="210" stroke-dasharray="3 3"/><circle r="8" fill="none" stroke-width="1.6"/></g>');
  svg.innerHTML=parts.join('');
  $('#emptyPlot').hidden=samples.some(e=>e.delay>0);
  inspect(selected||switches.at(-1)||samples.at(-1));
}
function inspect(e){
  const pointer=$('#pointer');
  pointer.setAttribute('visibility',e&&e.delay>0?'visible':'hidden');
  if(e){
    pointer.setAttribute('transform','translate('+xFor(e.at)+',0)');
    $('#pointer circle').setAttribute('cy',yFor(e.delay||0));
  }
  const changed=e&&e.state==='switched',index=switches.indexOf(e);
  $('#cursorTitle').textContent=e?day(e.at)+' '+clock(e.at,true)+(changed?'　切换 '+(index+1)+' / '+switches.length:'　节点测速'):'切换详情';
  $('#route').textContent=e?(changed?short(e.old)+' ('+delayText(e.before)+') → ':'')+short(e.current)+' ('+delayText(e.delay)+')':'所选时段没有记录';
  if(e?.attempts?.length && failedProbes(e).length)$('#route').textContent+=' · '+e.attempts.map(probeText).join(' ｜ ');
  $('#prev').disabled=!switches.length||!e||e.at<=switches[0].at;
  $('#next').disabled=!switches.length||!e||e.at>=switches.at(-1).at;
  plot.viewed=e;
}
function move(dir){
  if(!plot.viewed)return;
  const choice=dir<0?switches.slice().reverse().find(e=>e.at<plot.viewed.at):switches.find(e=>e.at>plot.viewed.at);
  if(choice){selected=choice;inspect(choice)}
}
$('#prev').onclick=()=>move(-1);$('#next').onclick=()=>move(1);
plot.onkeydown=e=>{if(e.key==='ArrowLeft'||e.key==='ArrowRight'){e.preventDefault();move(e.key==='ArrowLeft'?-1:1)}};
const px=e=>e.clientX-plot.getBoundingClientRect().left;
function nearest(x){
  const t=toTime(x);
  let lo=0,hi=samples.length;
  while(lo<hi){const mid=(hi+lo)>>1;if(samples[mid].at<t)lo=mid+1;else hi=mid}
  return lo&&(!samples[lo]||t-samples[lo-1].at<samples[lo].at-t)?samples[lo-1]:samples[lo];
}
plot.onpointerdown=e=>{
  if(!toTime||e.button!==0)return;
  anchor=px(e);plot.setPointerCapture(e.pointerId);
};
plot.onpointermove=e=>{
  if(!toTime)return;
  const x=px(e);
  if(anchor!==null){
    $('#brush').setAttribute('x',Math.min(anchor,x));
    $('#brush').setAttribute('width',Math.abs(anchor-x));
  }else if(samples.length)inspect(nearest(x));
};
plot.onpointerup=e=>{
  if(anchor===null)return;
  const x=px(e),a=anchor;
  anchor=null;$('#brush').setAttribute('width',0);
  if(Math.abs(x-a)<7){selected=nearest(x);inspect(selected);return}
  const t0=Math.floor(toTime(Math.min(a,x))/60)*60,t1=Math.ceil(toTime(Math.max(a,x))/60)*60;
  if(t1>t0)updateRange('chart',[t0,t1]);
};
plot.onpointercancel=()=>{anchor=null;draw()};
plot.onpointerleave=()=>{if(!anchor&&start)inspect(selected||switches.at(-1)||samples.at(-1))};
window.addEventListener('resize',draw);
let latestEvent='';
function syncStats(events){
  const key=JSON.stringify(events[0]);
  if(latestEvent!==key){latestEvent=key;loadStats()}
}
setInterval(()=>{if(!document.hidden&&anchor===null&&scopes.some(id=>id!=='events'&&!Array.isArray(effective(ranges,id))))loadStats()},15000);
document.addEventListener('visibilitychange',()=>{if(!document.hidden)loadStats()});
refresh();
</script></body></html>""".encode()


def snapshot(data=None):
    selected = api(proxy(PARENT))['now']
    automatic = selected == AUTO
    node = api(proxy(AUTO))['now'] if automatic else selected
    if data is None:
        data = json.loads(STATUS.read_text()) if STATUS.exists() else {}
    sample = data.get('last_sample', {})
    if automatic and sample.get('current') == node:
        return dict(node=node, ms=sample['delay'], at=sample['at'])
    # 手动选中或刚发生原生切换时，只能用对应单节点自己的记录。
    path = '/providers/proxies/' + PROVIDER + '/' + quote(node, safe='') if automatic else proxy(node)
    history = api(path).get('history', [])
    if history:
        last = history[-1]
        at = datetime.fromisoformat(last['time'][:19]).timestamp()
        return dict(node=node, ms=last['delay'], at=int(at))
    return dict(node=node, ms=None, at=None)


class PanelHandler(BaseHTTPRequestHandler):
    timeout = 8

    def log_message(self, *args):
        pass

    def do_GET(self):
        if self.headers.get('Host') != '%s:%s' % PANEL or self.headers.get('Sec-Fetch-Site') == 'cross-site' and self.path != '/':
            return self.send_error(403)
        if self.path == '/':
            content, mime = PAGE, 'text/html'
        elif re.fullmatch(r'/history/[0-9]{1,7}', self.path):
            try:
                content = history.read(int(self.path.split('/')[-1]))
                mime = 'application/x-ndjson'
            except ValueError:
                return self.send_error(404)
            except OSError:
                return self.send_error(503)
        elif self.path == '/status':
            try:
                data = json.loads(STATUS.read_text()) if STATUS.exists() else {}
            except (OSError, ValueError):
                return self.send_error(503)
            try:
                payload = snapshot(data)
            except (OSError, http.client.HTTPException, KeyError, ValueError):
                payload = dict(node=None, ms=None, at=None)
            payload['events'] = data.get('events', [])
            content, mime = json.dumps(payload, ensure_ascii=False).encode(), 'application/json'
        else:
            return self.send_error(404)
        self.send_response(200)
        self.send_header('Content-Type', mime + '; charset=utf-8')
        self.send_header('Cache-Control', 'no-store')
        self.send_header('X-Content-Type-Options', 'nosniff')
        self.send_header('Content-Security-Policy', "default-src 'none'; connect-src 'self'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; img-src data:; frame-ancestors 'none'")
        self.send_header('Cross-Origin-Resource-Policy', 'same-origin')
        self.send_header('Content-Length', str(len(content)))
        self.end_headers()
        self.wfile.write(content)


def serve_panel():
    with ThreadingHTTPServer(PANEL, PanelHandler) as server:
        server.serve_forever(poll_interval=5)


if __name__ == '__main__':
    previous = json.loads(STATUS.read_text()) if STATUS.exists() else {}
    history = History(STATUS.parent / 'statistics', previous.get('events', []))
    Thread(target=serve_panel, daemon=True, name='panel').start()
    while True:
        try:
            listen()
        except (OSError, http.client.HTTPException, ValueError, KeyError):
            pass
        save(dict(state='disconnected'))
        time.sleep(10)  # 只在控制接口断开时重连本地日志流。
