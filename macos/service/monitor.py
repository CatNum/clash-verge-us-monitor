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
from threading import Thread
from pathlib import Path
from urllib.parse import quote, urlencode

TRIGGER_MS = 300
LIMIT_MS = 250
PARENT = '🇺🇸 美国节点'
AUTO = '♻️ 美国自动故障转移'
PROVIDER = 'US-OnDemand'
URL = 'https://www.gstatic.com/generate_204'
SOCKET = f'/var/run/clash-verge-service/users/{os.getuid()}/verge-mihomo.sock'
STATUS = Path(__file__).with_name('status.json')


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
            return None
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


def test(name):
    # 测组本身可避免当前节点超时时，内核立刻改用未经验证的下一个节点。
    if name == AUTO:
        path, suffix = proxy(AUTO), '/delay'
    else:
        path = '/providers/proxies/' + PROVIDER + '/' + quote(name, safe='')
        suffix = '/healthcheck'
    query = urlencode(dict(url=URL, timeout=3000, expected=204))
    result = api(path + suffix + '?' + query, probe=True)
    if result and api(path)['extra'][URL]['alive']:
        return result['delay']
    return None


def rate(name):
    match = re.search(r'(\d+(?:\.\d+)?)\s*倍率', name)
    return float(match[1]) if match else 1


def acceptable(ms):
    return ms is not None and 0 < ms <= LIMIT_MS


def probe(name):
    try:
        return test(name)
    except socket.timeout:
        # 单个代理响应太慢，不中止整批候选测速。
        return None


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

    delay = test(AUTO)
    if delay and delay <= TRIGGER_MS:
        return dict(state='ok', current=current, delay=delay)

    tiers = {}
    for node in nodes:
        if node != current:
            tiers.setdefault(rate(node), []).append(node)

    with ThreadPoolExecutor(max_workers=12) as pool:
        for multiplier in sorted(tiers):
            if not unchanged():
                return {'state': 'selection_changed'}
            names = tiers[multiplier]
            results = pool.map(probe, names)
            best = min(((ms, n) for n, ms in zip(names, results) if acceptable(ms)), default=None)
            if not best:
                continue
            ms, name = best
            if not unchanged():
                return {'state': 'selection_changed'}
            api(proxy(AUTO), target=name)
            if api(proxy(AUTO))['now'] != name:
                raise OSError('switch not confirmed')
            switch = dict(at=int(time.time()), old=current, new=name,
                          rate=multiplier, delay=ms, trigger_ms=delay, reason=reason)
            return dict(state='switched', current=name, delay=ms, last_switch=switch)
    if not unchanged():
        return {'state': 'selection_changed'}
    return dict(state='no_candidate', current=current, delay=delay)


EVENT_LIMIT = 50


def event_entry(data):
    # 白名单只保留监控结果，不落盘原始连接日志或访问地址。
    fields = ('at', 'state', 'reason', 'current', 'delay', 'error', 'connect_ms')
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


def handle(reason, node, connect_ms=None):
    try:
        result = check(reason, node)
    except (OSError, http.client.HTTPException, KeyError, ValueError) as exc:
        result = dict(state='controller_error', error=type(exc).__name__)
    if connect_ms is not None:
        result['connect_ms'] = connect_ms
    save(dict(result, reason=reason))


class Events:
    """按客户端端口配对本地代理连接，只保留开始时间，不记录目标地址。"""
    def __init__(self):
        self.starts = {}

    def receive(self, message, now):
        self.connect_ms = None
        if message.startswith('Auth success from '):
            fields = message.split()
            if len(fields) >= 4:
                if len(self.starts) >= 1024:
                    self.starts.pop(next(iter(self.starts)))
                self.starts[fields[3]] = now
            return None
        if message.startswith(('[TCP] dial ' + PARENT + ' ', '[TCP] dial ' + AUTO + ' ')):
            return ('dial_failed', None)
        if not message.startswith('[TCP] ') or ' --> ' not in message:
            return None
        source = message.split()[1].split('(')[0]
        start = self.starts.pop(source, None)
        if start is None or not TRIGGER_MS < (now - start) * 1000 <= 60000:
            return None
        for name in (PARENT, AUTO):
            marker = ' using ' + name + '['
            if marker in message and message.endswith(']'):
                self.connect_ms = round((now - start) * 1000)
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
                event = parse.receive(json.loads(line)['payload'], time.monotonic())
                if not event or (task and not task.done()):
                    continue
                if task:
                    task.result()
                task = worker.submit(handle, *event, parse.connect_ms)
    finally:
        conn.close()


# 与事件监听共用进程，页面只读已有记录，不调用测速或切换接口。
PANEL = ('127.0.0.1', 17896)
PAGE = r"""<!doctype html>
<html lang="zh-CN"><head>
<meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>节点延迟</title><link rel="icon" href="data:,">
<style>
:root{color-scheme:light dark;--bg:#edf2f7;--surface:#fff;--ink:#18293f;--sub:#586e83;--edge:#dce5ef;--tone:#087b67;--warm:#ab5f06;--hot:#c13e32}
@media(prefers-color-scheme:dark){:root{--bg:#111923;--surface:#1c2838;--ink:#f0f6ff;--sub:#afc1d5;--edge:#304359;--tone:#68ddbd;--warm:#ffbf68;--hot:#ff9483}}
*{box-sizing:border-box}
body{margin:0;min-height:100vh;display:grid;place-items:center;background:var(--bg);color:var(--ink);font:normal 14px -apple-system,BlinkMacSystemFont,"PingFang SC","Microsoft Yahei",sans-serif;font-variant-numeric:tabular-nums}
main{width:min(508px,calc(100vw - 32px));padding:24px 28px 25px;border:1px solid var(--edge);border-radius:22px;background:var(--surface);box-shadow:0 10px 35px #1b365410,0 2px 5px #1b365406}
header,section,span{display:flex;align-items:center}
section,header{justify-content:space-between;gap:14px}
header{color:var(--sub);font-size:13px;margin-bottom:14px}
span{gap:7px;white-space:nowrap}
svg{color:var(--accent,var(--sub));width:19px;height:19px}
h1{font-size:clamp(18px,5.1vw,25px);font-weight:600;line-height:1.35;margin:0;overflow-wrap:anywhere}
output{font-size:clamp(34px,9vw,48px);color:var(--accent,var(--sub));font-weight:600;line-height:1.1;letter-spacing:-.04em;white-space:nowrap}
small{font-size:16px;font-weight:500;letter-spacing:0;margin-left:5px}
main[data-state="ok"]{--accent:var(--tone)}
main[data-state="warm"]{--accent:var(--warm)}
main[data-state="hot"]{--accent:var(--hot)}
main[data-state="hot"] output:has(small[hidden]){font-size:21px}
@media(max-width:420px),(max-height:165px){main{width:100%;border-radius:0;padding:18px;box-shadow:none;border:0}body{background:var(--surface)}header{margin-bottom:10px}}
@media(max-width:335px){main{padding:14px}h1{font-size:16px}header{font-size:12px}output{font-size:28px}small{font-size:13px}section{gap:8px}}
details{border-top:1px solid var(--edge);margin-top:20px}
summary{cursor:pointer;display:flex;align-items:center;gap:8px;padding-top:17px;font-size:14px;font-weight:600;list-style:none}
summary::-webkit-details-marker{display:none}
summary::after{content:"";width:6px;height:6px;transform:rotate(45deg);border-right:1.7px solid var(--sub);border-bottom:1.7px solid var(--sub);margin:0 4px 3px auto}
details[open] summary::after{transform:rotate(225deg);margin-bottom:-3px}
#count{font-weight:500;color:var(--sub);font-size:12px}
.loghead{display:flex;justify-content:space-between;align-items:center;color:var(--sub);font-size:12px;margin:12px 0 4px}
label{display:flex;gap:5px;align-items:center;cursor:pointer;padding:3px 0}
input{margin:0;accent-color:var(--tone)}
ol{padding:0;margin:0 -6px 0 0;max-height:min(320px,45vh);overflow:auto;scrollbar-width:thin;overscroll-behavior:contain}
li{display:grid;grid-template-columns:12px 1fr auto;align-items:baseline;column-gap:7px;padding:12px 8px 12px 0;font-size:13px;line-height:1.5}
li+li{border-top:1px solid var(--edge)}
li::before{content:"";width:7px;height:7px;align-self:start;margin:6px 0 0 2px;border-radius:50%;background:var(--mark,var(--sub))}
li b{font-weight:550}
li time{color:var(--sub);font-size:12px;white-space:nowrap}
li p{grid-column:2/-1;color:var(--sub);margin:4px 0 0;overflow-wrap:anywhere}
li[data-kind="ok"]{--mark:var(--tone)}
li[data-kind="switched"]{--mark:light-dark(#315ac9,#90b9ff)}
li[data-kind="no_candidate"],li[data-kind="disconnected"],li[data-kind="controller_error"]{--mark:var(--hot)}
#empty{text-align:center;color:var(--sub);font-size:13px;padding:15px 0 5px}
@media(max-height:250px){body{align-items:start}details{margin-top:8px}summary{padding-top:9px}}
</style></head>
<body><main>
<header><span><svg viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2.3" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M1 12h5l4-9 4 18 4-9h5"/></svg>当前节点</span><time>读取中…</time></header>
<section aria-live="polite"><h1>—</h1><output aria-label="最近延迟"><bdi>—</bdi><small hidden>ms</small></output></section>
<details open>
<summary>最近事件 <span id="count"></span></summary>
<div class="loghead">本机保留最近 50 条<label><input type="checkbox" id="only">只看切换</label></div>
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
function describe(e){
  const reason={slow_connect:e.connect_ms?'建连 '+e.connect_ms+' ms':'建连慢',dial_failed:'建连失败'}[e.reason];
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
    case 'controller_error':return ['读取或切换节点失败',e.error];
    case 'listening':return ['开始监听连接事件'];
    case 'disconnected':return ['与 Clash 断开连接','等待重新连接'];
    default:return ['监控状态已变化'];
  }
}
function render(list){
  rows=list;
  const filtered=$('#only').checked?rows.filter(e=>e.state==='switched'):rows;
  const key=JSON.stringify(filtered)+$('#only').checked+new Date().toDateString();
  if(key===previous)return;
  previous=key;
  $('#count').textContent=filtered.length+' 条';
  $('#empty').hidden=filtered.length>0;
  $('#empty').textContent=$('#only').checked?'最近记录中没有节点切换':'等待监控事件';
  const log=$('ol'), offset=log.scrollTop;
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
    return li;
  });
  log.replaceChildren(...entries);
  log.scrollTop=offset;
}
$('#only').addEventListener('change',()=>{render(rows);$('ol').scrollTop=0});
if(innerHeight<300)$('details').open=false;
function show(node,ms,at){
  const valid=ms>0, value=valid?String(ms):at?'超时':'—';
  let stamp=node?'等待测速':'暂时无法读取';
  if(at)stamp='上次测速 '+stampAt(at);
  $('main').dataset.state=!at?'':!valid||ms>300?'hot':ms>250?'warm':'ok';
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
    show(node,ms,at);
  }catch{show(null)}
  setTimeout(refresh,document.hidden?12000:2500);
}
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
    Thread(target=serve_panel, daemon=True, name='panel').start()
    while True:
        try:
            listen()
        except (OSError, http.client.HTTPException, ValueError, KeyError):
            pass
        save(dict(state='disconnected'))
        time.sleep(10)  # 只在控制接口断开时重连本地日志流。
