# -*- coding: utf-8 -*-
"""本地可视化服务：通过 SSH 轮询远端事件文件，把页面与事件提供给浏览器。

用法（Windows 本地）：
    python work/viz_server.py
然后浏览器打开 http://127.0.0.1:8899（页面来自同目录 flow.html）

远端事件文件由 viz/emitter.py 追加写：默认 /tmp/ceres_viz.ndjson
前提：实验进程带 CERES_VIZ=1 启动。
"""
import json
import os
import sys
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import paramiko

# 运行参数（均可用环境变量覆盖）
LOCAL_PORT = int(os.environ.get("CERES_VIZ_LOCAL_PORT", "8899"))
REMOTE = os.environ.get("CERES_VIZ_REMOTE", "/tmp/ceres_viz.ndjson")



_ssh = {"cli": None, "sftp": None, "lock": threading.Lock()}
_cache = {"mtime": None, "size": -1, "events": []}


def _load_local_cfg():
    """连接参数优先取环境变量；缺失时读同目录 .viz_env（该文件不进仓库）。"""
    cfg = os.path.join(os.path.dirname(os.path.abspath(__file__)), ".viz_env")
    if not os.path.isfile(cfg):
        return
    try:
        with open(cfg, encoding="utf-8-sig") as fh:
            d = json.load(fh)
    except Exception:  # noqa: BLE001
        return
    for k, env in (("host", "CERES_VIZ_HOST"), ("port", "CERES_VIZ_PORT"),
                   ("user", "CERES_VIZ_USER"), ("pw", "CERES_VIZ_PW"),
                   ("remote_root", "CERES_REMOTE_ROOT")):
        if d.get(k) is not None and not os.environ.get(env):
            os.environ[env] = str(d[k])


def _connect():
    _load_local_cfg()
    host = os.environ.get("CERES_VIZ_HOST", "")
    port = int(os.environ.get("CERES_VIZ_PORT", "22"))
    user = os.environ.get("CERES_VIZ_USER", "")
    pw = os.environ.get("CERES_VIZ_PW", "")
    with _ssh["lock"]:
        if _ssh["cli"] is not None:
            try:
                _ssh["sftp"].stat(REMOTE)
                return
            except Exception:
                pass
        if not host or not user:
            raise RuntimeError("缺少 CERES_VIZ_HOST / CERES_VIZ_USER（或同目录 .viz_env）")
        cli = paramiko.SSHClient()
        cli.set_missing_host_key_policy(paramiko.AutoAddPolicy())
        cli.connect(host, port=port, username=user, password=pw, timeout=8,
                    banner_timeout=8, auth_timeout=8,
                    allow_agent=False, look_for_keys=False)
        _ssh["cli"] = cli
        _ssh["sftp"] = cli.open_sftp()


def fetch_events():
    """读远端事件文件；文件没变就复用缓存。"""
    try:
        _connect()
        st = _ssh["sftp"].stat(REMOTE)
        sig = (st.st_mtime, st.st_size)
        if sig == _cache["mtime"]:
            return _cache["events"]
        with _ssh["sftp"].open(REMOTE, "r") as fh:
            raw = fh.read().decode("utf-8", "replace")
        events = []
        for line in raw.splitlines():
            line = line.strip()
            if not line:
                continue
            try:
                events.append(json.loads(line))
            except json.JSONDecodeError:
                continue
        _cache["mtime"] = sig
        _cache["events"] = events
        return events
    except Exception as exc:  # noqa: BLE001
        return [{"seq": 0, "kind": "error", "msg": "remote unavailable: %s" % exc}]


CONTROL = {"busy": False, "last": "", "mode": "", "step": "", "stop": False, "gen": 0}
STATUS = {"engines": 0, "updated": 0.0, "epoch": 0, "inflight": []}
EVENTS = {"items": [], "seq": 0, "updated": 0.0, "run": 0, "gen": 0}
_EV_LOCK = threading.Lock()
LOG = []
_LOG_LOCK = threading.Lock()
_LOG_MAX = 500


def log(msg, level="info"):
    """记录一行可读日志（给页面日志面板用）。"""
    try:
        with _LOG_LOCK:
            LOG.append({"seq": len(LOG) + 1, "t": time.strftime("%H:%M:%S"),
                        "level": level, "msg": str(msg)[:500]})
            if len(LOG) > _LOG_MAX:
                del LOG[: len(LOG) - _LOG_MAX]
    except Exception:  # noqa: BLE001
        pass


def events_loop():
    """后台每秒把远端事件文件同步到内存，/events 只读内存、永不阻塞。"""
    while True:
        try:
            items = fetch_events()
            with _EV_LOCK:
                EVENTS["items"] = items
                EVENTS["seq"] = len(items)
                EVENTS["updated"] = time.time()
        except Exception:  # noqa: BLE001
            pass
        time.sleep(1.0)


_LEDGER_CLI = {"cli": None, "lock": threading.Lock()}


def _ledger_client():
    """复用同一条 SSH：每秒一次探测时不再重新握手。"""
    cli = _LEDGER_CLI["cli"]
    if cli is not None:
        try:
            if cli.get_transport() is not None and cli.get_transport().is_active():
                return cli
        except Exception:  # noqa: BLE001
            pass
    host = os.environ.get("CERES_VIZ_HOST", "")
    port = int(os.environ.get("CERES_VIZ_PORT", "22"))
    user = os.environ.get("CERES_VIZ_USER", "")
    pw = os.environ.get("CERES_VIZ_PW", "")
    cli = paramiko.SSHClient()
    cli.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    cli.connect(host, port=port, username=user, password=pw, timeout=10,
                banner_timeout=10, auth_timeout=10, allow_agent=False, look_for_keys=False)
    _LEDGER_CLI["cli"] = cli
    return cli


def remote_ledger():
    """读派发器 /ledger 的 inflight（当前每台引擎在途请求数）。"""
    cmd = "curl -s --max-time 2 http://127.0.0.1:8280/ledger"
    try:
        with _LEDGER_CLI["lock"]:
            cli = _ledger_client()
            _in, out, _err = cli.exec_command(cmd, timeout=5)
            txt = out.read().decode("utf-8", "replace").strip()
        obj = json.loads(txt.splitlines()[-1]) if txt else {}
        v = obj.get("inflight") or []
        return [int(x) for x in v]
    except Exception:  # noqa: BLE001
        _LEDGER_CLI["cli"] = None
        return []


def inflight_loop():
    """每 1 秒刷新一次在途（页面上的"在途 x/8"要能跟上亚秒级变化）。"""
    while True:
        try:
            v = remote_ledger()
            if v:                       # 取不到（[]）就保留上一次有效值
                STATUS["inflight"] = v
        except Exception:  # noqa: BLE001
            pass
        time.sleep(1.0)


def status_loop():
    """后台每 5 秒探一次引擎，页面轮询只读缓存，永不阻塞。"""
    while True:
        try:
            n = remote_status()
            STATUS["engines"] = n
            STATUS["inflight"] = remote_ledger()
            STATUS["updated"] = time.time()
        except Exception as exc:  # noqa: BLE001
            log("状态探测失败: %s" % exc, "warn")
        time.sleep(5)

_REMOTE_ROOT_DEFAULT = "~/ceres_portable"


def _remote_root():
    return os.environ.get("CERES_REMOTE_ROOT", _REMOTE_ROOT_DEFAULT)


def remote_run(cmd, timeout=1800):
    """在实验机上执行命令（独立连接，避免阻塞 /events 轮询）。"""
    host = os.environ.get("CERES_VIZ_HOST", "")
    port = int(os.environ.get("CERES_VIZ_PORT", "22"))
    user = os.environ.get("CERES_VIZ_USER", "")
    pw = os.environ.get("CERES_VIZ_PW", "")
    cli = paramiko.SSHClient()
    cli.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    cli.connect(host, port=port, username=user, password=pw, timeout=10,
                banner_timeout=10, auth_timeout=10, allow_agent=False, look_for_keys=False)
    try:
        _in, out, err = cli.exec_command(cmd, timeout=timeout)
        return out.read().decode("utf-8", "replace") + err.read().decode("utf-8", "replace")
    finally:
        cli.close()


def remote_stream(cmd, timeout=3600, stop_flag=None):
    """在实验机上执行命令，逐行产出输出（用于页面实时日志）。"""
    host = os.environ.get("CERES_VIZ_HOST", "")
    port = int(os.environ.get("CERES_VIZ_PORT", "22"))
    user = os.environ.get("CERES_VIZ_USER", "")
    pw = os.environ.get("CERES_VIZ_PW", "")
    cli = paramiko.SSHClient()
    cli.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    cli.connect(host, port=port, username=user, password=pw, timeout=10,
                banner_timeout=10, auth_timeout=10, allow_agent=False, look_for_keys=False)
    try:
        chan = cli.get_transport().open_session()
        chan.settimeout(60)
        chan.exec_command(cmd)
        buf = b""
        while True:
            if stop_flag is not None and stop_flag():
                try:
                    chan.close()
                except Exception:  # noqa: BLE001
                    pass
                return
            try:
                data = chan.recv(4096)
            except Exception:  # noqa: BLE001  （超时/通道关闭）
                break
            if not data:
                break
            buf += data
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                yield line.decode("utf-8", "replace").rstrip()
        if buf:
            yield buf.decode("utf-8", "replace").rstrip()
    finally:
        try:
            cli.close()
        except Exception:  # noqa: BLE001
            pass


def remote_engines():
    """只启动引擎并等待全部就绪（不派发）。"""
    CONTROL["busy"] = True
    CONTROL["mode"] = "engines"
    CONTROL["last"] = "running"
    CONTROL["stop"] = False
    my_gen = CONTROL.get("gen", 0)

    def aborted():
        return CONTROL.get("gen", 0) != my_gen

    log("开始：启动引擎（不派发），就绪后请点【派发请求】")
    try:
        cmd = "cd %s && bash viz/demo_run.sh --engines-only" % _remote_root()
        log("执行远端命令：%s" % cmd)
        for line in remote_stream(cmd, stop_flag=aborted):
            line = line.strip()
            if line:
                log(line)
        if aborted():
            log("引擎启动已被【释放】中止", "warn")
            CONTROL["last"] = "stopped"
        else:
            CONTROL["last"] = "engines_ready"
            log("引擎启动流程结束", "ok")
    except Exception as exc:  # noqa: BLE001
        CONTROL["last"] = "error: %s" % exc
        log("启动引擎失败：%s" % exc, "error")
    finally:
        CONTROL["busy"] = False


def remote_demo(mode):
    """派发一轮（引擎必须已就绪）；mode=once 结束后自动释放。"""
    CONTROL["busy"] = True
    CONTROL["mode"] = mode
    CONTROL["last"] = "running"
    CONTROL["stop"] = False
    my_gen = CONTROL.get("gen", 0)

    def aborted():
        return CONTROL.get("gen", 0) != my_gen

    STATUS["epoch"] = STATUS.get("epoch", 0) + 1
    log("开始：派发请求（引擎需已就绪）")
    try:
        rounds = 0
        while not aborted():
            rounds += 1
            flag = " --demo-only"
            cmd = "cd %s && bash viz/demo_run.sh%s" % (_remote_root(), flag)
            # 每轮开始：清空事件缓存并让 run+1，页面据此清零并重播本轮
            with _EV_LOCK:
                EVENTS["items"] = []
                EVENTS["run"] = EVENTS.get("run", 0) + 1
                EVENTS["gen"] = EVENTS.get("gen", 0) + 1
            log("执行远端命令：%s" % cmd)
            lines = []
            for line in remote_stream(cmd, stop_flag=aborted):
                line = line.strip()
                if not line:
                    continue
                lines.append(line)
                log(line)
            CONTROL["log"] = "\n".join(lines)[-4000:]
            if aborted():
                log("已被【释放】中止", "warn")
                break
            if mode != "loop" or CONTROL["stop"]:
                break
            log("循环：准备下一轮")
        CONTROL["last"] = "done"
        log("派发流程结束（引擎保持在线，需要时点【释放】）", "ok")
    except Exception as exc:  # noqa: BLE001
        CONTROL["last"] = "error: %s" % exc
        log("失败：%s" % exc, "error")
    finally:
        CONTROL["busy"] = False


def remote_status():
    """探测 4 个引擎是否可服务（用 /health，够用且快）。"""
    cmd = ("n=0; for p in 8210 8211 8212 8213; do "
           "c=$(curl -s -o /dev/null -w '%{http_code}' -m 2 http://127.0.0.1:$p/health); "
           "[ \"$c\" = \"200\" ] && n=$((n+1)); done; echo $n")
    try:
        out = remote_run(cmd, timeout=20).strip().splitlines()
        return int(out[-1]) if out and out[-1].isdigit() else 0
    except Exception:  # noqa: BLE001
        return 0


HTML = r"""<!doctype html>
<html lang="zh">
<head>
<meta charset="utf-8">
<title>DAGRelay 运行时视图</title>
<style>
:root{--bg:#0f1419;--panel:#171d25;--line:#2a333f;--fg:#e6edf3;--dim:#8b98a5;
      --blue:#3b82f6;--green:#22c55e;--orange:#f59e0b;--gray:#475569;--red:#ef4444}
*{box-sizing:border-box}
body{margin:0;background:var(--bg);color:var(--fg);font:13px/1.45 ui-monospace,Menlo,Consolas,monospace}
header{padding:10px 16px;border-bottom:1px solid var(--line);display:flex;gap:22px;align-items:center}
header h1{font-size:15px;margin:0;font-weight:600;letter-spacing:.5px}
.stat{color:var(--dim)}
.stat b{color:var(--fg);font-size:15px}
main{display:grid;grid-template-columns:1fr 380px;height:calc(100vh - 52px)}
#cards{overflow:auto;padding:12px;display:flex;flex-direction:column;gap:10px}
#side{border-left:1px solid var(--line);display:flex;flex-direction:column;min-height:0}
#engines{padding:10px 12px;border-bottom:1px solid var(--line)}
#log{overflow:auto;padding:8px 12px;flex:1;font-size:11.5px;color:var(--dim)}
.card{background:var(--panel);border:1px solid var(--line);border-radius:8px;padding:8px 10px}
.card .head{display:flex;justify-content:space-between;margin-bottom:4px}
.card .qid{color:var(--fg);font-weight:600}
.card .meta{color:var(--dim);font-size:11.5px}
.badge{display:inline-block;padding:1px 6px;border-radius:999px;font-size:11px;margin-left:6px}
.b-hit{background:rgba(34,197,94,.18);color:#4ade80}
.b-cut{background:rgba(245,158,11,.18);color:#fbbf24}
.b-run{background:rgba(59,130,246,.18);color:#93c5fd}
.node text{font-size:10px;fill:var(--fg);dominant-baseline:middle}
.node rect{rx:4;ry:4}
.eng{display:flex;justify-content:space-between;padding:2px 0}
.bar{height:6px;border-radius:3px;background:#243040;flex:1;margin:0 8px;align-self:center}
.bar i{display:block;height:100%;border-radius:3px}
</style>
</head>
<body>
<header>
  <h1>DAGRelay 运行时视图</h1>
  <div class="stat">请求 <b id="s-req">0</b></div>
  <div class="stat">L1 命中 <b id="s-hit">0</b></div>
  <div class="stat">命中率 <b id="s-rate">-</b></div>
  <div class="stat">LAS 提前退出 <b id="s-cut">0</b></div>
  <div class="stat">派发次数 <b id="s-disp">0</b></div>
  <div class="stat" id="s-status">连接中…</div>
</header>
<main>
  <div id="cards"></div>
  <div id="side">
    <div id="engines"></div>
    <div id="log"></div>
  </div>
</main>
<script>
const ENGC = {"8210":"#3b82f6","8211":"#22c55e","8212":"#f59e0b","8213":"#a855f7"};
const reqs = new Map();   // key -> state
const openByQid = {};     // qid -> [key...]（同一题可能并发出现多次）
let reqSeq = 0;
let since = 0, nReq = 0, nHit = 0, nCut = 0, nDisp = 0, nTotal = 0;
const engCount = {};

function layersOf(steps){
  const by = {}; steps.forEach(s => by[s.sid] = s);
  const lv = {};
  function L(sid, guard){
    if (lv[sid] !== undefined) return lv[sid];
    if (guard.has(sid)) return 0;
    guard.add(sid);
    const s = by[sid] || {deps:[]};
    const ds = (s.deps||[]).filter(d => by[d]);
    lv[sid] = ds.length ? 1 + Math.max(...ds.map(d => L(d, new Set(guard)))) : 0;
    return lv[sid];
  }
  steps.forEach(s => L(s.sid, new Set()));
  const n = Math.max(0, ...Object.values(lv)) + 1;
  const out = Array.from({length:n}, () => []);
  steps.forEach(s => out[lv[s.sid] || 0].push(s.sid));
  return out;
}

function drawCard(key){
  const st = reqs.get(key); const qid = st.qid;
  const W = 620, NODE_W = 104, NODE_H = 26, GAP_X = 40, GAP_Y = 12;
  const layers = st.layers;
  const height = 16 + layers.length * (NODE_H + GAP_Y);
  let svg = `<svg width="100%" viewBox="0 0 ${W} ${height}" preserveAspectRatio="xMinYMin meet">`;
  const pos = {};
  layers.forEach((ids, li) => {
    ids.forEach((sid, i) => {
      const x = 8 + li * (NODE_W + GAP_X);
      const y = 8 + i * (NODE_H + GAP_Y);
      pos[sid] = {x, y};
    });
  });
  // 连线
  st.steps.forEach(s => (s.deps||[]).forEach(d => {
    if (!pos[d] || !pos[s.sid]) return;
    const a = pos[d], b = pos[s.sid];
    const x1 = a.x + NODE_W, y1 = a.y + NODE_H/2, x2 = b.x, y2 = b.y + NODE_H/2;
    const mid = (x1 + x2)/2;
    svg += `<path d="M${x1},${y1} C${mid},${y1} ${mid},${y2} ${x2},${y2}" fill="none" stroke="#2f3a48" stroke-width="1.2"/>`;
  }));
  // 节点
  st.steps.forEach(s => {
    const p = pos[s.sid] || {x:8,y:8};
    const n = st.nodes[s.sid] || {};
    let fill = "#1f2733", stroke = "#39424f", label = s.sid, sub = "";
    if (n.state === "hit"){ fill = "rgba(34,197,94,.22)"; stroke = "#22c55e"; sub = "L1 命中"; }
    else if (n.state === "run"){ fill = "rgba(59,130,246,.20)"; stroke = "#3b82f6"; sub = "运行中"; }
    else if (n.state === "done"){ const e = n.engine||"?"; stroke = ENGC[e]||"#f59e0b";
      fill = "rgba(245,158,11,.13)"; sub = "引擎 " + e; }
    else if (n.state === "skip"){ fill = "rgba(148,163,184,.10)"; stroke = "#64748b";
      label = s.sid + "（跳过）"; }
    svg += `<g class="node"><rect x="${p.x}" y="${p.y}" width="${NODE_W}" height="${NODE_H}"
             fill="${fill}" stroke="${stroke}" stroke-width="1.3"/>
             <text x="${p.x+8}" y="${p.y+9}">${label}</text>
             <text x="${p.x+8}" y="${p.y+20}" opacity="0.75">${sub}${n.ms?(" "+n.ms+"ms"):""}</text></g>`;
  });
  svg += "</svg>";
  const badges = [];
  if (st.cut) badges.push(`<span class="badge b-cut">LAS 提前退出（跳过 ${st.cut} 步）</span>`);
  if (st.hit) badges.push(`<span class="badge b-hit">L1 命中 ${st.hit}</span>`);
  if (!st.done && !st.cut) badges.push(`<span class="badge b-run">执行中</span>`);
  const meta = st.done
    ? `耗时 ${st.duration}s · 模型调用 ${st.calls} · ${st.pred||""}`
    : `已发出 ${st.dispatched} 次调用`;
  return `<div class="card"><div class="head"><span class="qid">${qid} ${badges.join("")}</span>
          <span class="meta">${meta}</span></div>${svg}</div>`;
}

function render(){
  const cards = document.getElementById("cards");
  const keys = Array.from(reqs.keys()).slice(-12).reverse();
  cards.innerHTML = keys.map(drawCard).join("") || "<div class='meta'>等待请求…</div>";
  document.getElementById("s-req").textContent = nReq;
  document.getElementById("s-hit").textContent = nHit;
  document.getElementById("s-rate").textContent = nTotal ? (100*nHit/nTotal).toFixed(1) + "%" : "-";
  document.getElementById("s-cut").textContent = nCut;
  document.getElementById("s-disp").textContent = nDisp;
  const max = Math.max(1, ...Object.values(engCount));
  document.getElementById("engines").innerHTML = "<div class='meta' style='margin-bottom:6px'>逐引擎派发分布</div>" +
    Object.keys(ENGC).map(e => {
      const c = engCount[e]||0;
      return `<div class="eng"><span style="color:${ENGC[e]}">:${e}</span>
        <div class="bar"><i style="width:${100*c/max}%;background:${ENGC[e]}"></i></div>
        <span>${c}</span></div>`;
    }).join("");
}

function curOf(ev){
  const st = openByQid[ev.qid] || [];
  return st.length ? st[st.length - 1] : null;
}

function handle(ev){
  const qid = ev.qid;
  if (ev.kind === "req_start"){
    const key = qid + "#" + (++reqSeq);
    reqs.set(key, {key: key, qid: qid, steps: ev.steps, layers: layersOf(ev.steps),
                   nodes: {}, dispatched: 0, hit: 0, cut: 0, done: false});
    (openByQid[qid] = openByQid[qid] || []).push(key);
  } else if (ev.kind === "step_start"){
    const kk = curOf(ev); const st = kk ? reqs.get(kk) : null; if (!st) return;
    st.nodes[ev.sid] = Object.assign(st.nodes[ev.sid]||{}, {state:"run"});
  } else if (ev.kind === "dispatch"){
    const kk = curOf(ev); const st = kk ? reqs.get(kk) : null; if (!st) return;
    st.dispatched++;
    nDisp++;
    engCount[ev.engine] = (engCount[ev.engine]||0) + 1;
    st.nodes[ev.sid] = Object.assign(st.nodes[ev.sid]||{}, {state:"done",
       engine: ev.engine, ms: Math.round((ev.dt||0)*1000)});
  } else if (ev.kind === "las_exit"){
    const kk = curOf(ev); const st = kk ? reqs.get(kk) : null; if (!st) return;
    st.cut = (ev.skipped||[]).length;
    nCut++;
    (ev.skipped||[]).forEach(s => { st.nodes[s] = {state:"skip"}; });
  } else if (ev.kind === "req_end"){
    const kk = curOf(ev); const st = kk ? reqs.get(kk) : null; if (!st) return;
    const arr = openByQid[qid] || []; const pos = arr.indexOf(kk);
    if (pos >= 0) arr.splice(pos, 1);
    st.done = true; st.duration = ev.duration; st.calls = ev.calls;
    st.pred = ev.pred;
    st.hit = ev.hit || 0;
    nReq++; nTotal += 1; nHit += (ev.hit||0) > 0 ? 1 : 0;
    Object.entries(ev.steps||{}).forEach(([sid, info]) => {
      const cur = st.nodes[sid] || {};
      if (cur.state !== "done" && cur.state !== "skip"){
        st.nodes[sid] = {state: (info.url ? "done" : "hit"),
                         engine: info.url, ms: cur.ms};
      }
    });
    // 没有派发记录的步骤 = 被 L1 命中
    (st.steps||[]).forEach(s0 => {
      const c2 = st.nodes[s0.sid] || {};
      if (c2.state !== "done" && c2.state !== "skip") st.nodes[s0.sid] = {state: "hit"};
    });
  }
}

async function tick(){
  try{
    const r = await fetch(`/events?since=${since}&t=${Date.now()}`);
    const data = await r.json();
    document.getElementById("s-status").textContent = "已连接 · " + new Date().toLocaleTimeString();
    (data.events||[]).forEach(ev => { if (ev.seq > since){ since = ev.seq; if (ev.kind!=="error") handle(ev); }});
    render();
  }catch(e){
    document.getElementById("s-status").textContent = "断线，重试中…";
  }
}
setInterval(tick, 700); tick();
</script>
</body>
</html>
"""


class Handler(BaseHTTPRequestHandler):
    def log_message(self, fmt, *args):
        try:
            with open(os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                   "_viz_access.log"), "a", encoding="utf-8") as fh:
                fh.write("%s %s\n" % (self.client_address[0], fmt % args))
        except Exception:
            pass

    def do_POST(self):
        self.do_GET()

    def do_GET(self):
        parsed = urllib.parse.urlparse(self.path)
        if parsed.path == "/events":
            qs = urllib.parse.parse_qs(parsed.query)
            try:
                since = int(qs.get("since", ["0"])[0])
            except ValueError:
                since = 0
            with _EV_LOCK:
                cached = list(EVENTS["items"])
            # since 作为"已读位置"（第几条），而不是事件里的 seq ——
            # 每轮演示都会清空事件文件、seq 从 1 重新计数，用位置更稳。
            body = json.dumps({"events": cached[since:] if since > 0 else cached,
                               "total": len(cached), "gen": EVENTS.get("gen", 0)},
                              ensure_ascii=False).encode("utf-8")
            ctype = "application/json; charset=utf-8"
        elif parsed.path == "/api/status":
            body = json.dumps({"engines": STATUS["engines"], "busy": CONTROL["busy"],
                               "last": CONTROL["last"], "epoch": STATUS.get("epoch", 0),
                               "event_seq": EVENTS["seq"], "run": EVENTS.get("run", 0),
                               "inflight": STATUS.get("inflight", []),
                               "guard_cap": int(os.environ.get("CERES_GUARD_CAP", "8")),
                               "updated": int(time.time() - STATUS["updated"])
                               if STATUS["updated"] else -1},
                              ensure_ascii=False).encode("utf-8")
            ctype = "application/json; charset=utf-8"
        elif parsed.path == "/api/log":
            qs2 = urllib.parse.parse_qs(parsed.query)
            try:
                since = int(qs2.get("since", ["0"])[0])
            except ValueError:
                since = 0
            with _LOG_LOCK:
                items = [e for e in LOG if e["seq"] > since]
            body = json.dumps({"log": items}, ensure_ascii=False).encode("utf-8")
            ctype = "application/json; charset=utf-8"
        elif parsed.path == "/api/engines":
            if CONTROL["busy"]:
                log("忽略：已有任务在跑", "warn")
                body = json.dumps({"ok": False, "msg": "已有任务在跑"}, ensure_ascii=False).encode("utf-8")
            else:
                log("收到指令：启动引擎")
                threading.Thread(target=remote_engines, daemon=True).start()
                body = json.dumps({"ok": True}, ensure_ascii=False).encode("utf-8")
            ctype = "application/json; charset=utf-8"
        elif parsed.path == "/api/demo":
            mode = "once"
            qs = urllib.parse.parse_qs(parsed.query)
            if qs.get("mode", ["once"])[0] == "loop":
                mode = "loop"
            eng_now = remote_status()
            STATUS["engines"] = eng_now
            if CONTROL["busy"] or eng_now < 4:
                msg = "已有任务在跑" if CONTROL["busy"] else ("引擎只有 %d/4，请先点【启动引擎】" % eng_now)
                log("拒绝派发：" + msg, "warn")
                body = json.dumps({"ok": False, "msg": msg}, ensure_ascii=False).encode("utf-8")
                ctype = "application/json; charset=utf-8"
            else:
                STATUS["epoch"] = STATUS.get("epoch", 0) + 1
                log("收到指令：启动演示（mode=%s）" % mode)
                threading.Thread(target=remote_demo, args=(mode,), daemon=True).start()
                body = json.dumps({"ok": True, "mode": mode}, ensure_ascii=False).encode("utf-8")
                ctype = "application/json; charset=utf-8"
        elif parsed.path == "/api/stop":
            CONTROL["stop"] = True
            CONTROL["busy"] = False
            CONTROL["gen"] = CONTROL.get("gen", 0) + 1
            STATUS["epoch"] = STATUS.get("epoch", 0) + 1
            log("收到指令：释放（立即返回，后台清理远端）")

            def _remote_stop():
                try:
                    remote_run("pkill -9 -f 'viz/demo_run.sh --demo-only' 2>/dev/null; "
                               "pkill -9 -f 'Kairos/serving/run_trace.sh' 2>/dev/null; sleep 1",
                               timeout=30)
                except Exception:  # noqa: BLE001
                    pass
                try:
                    remote_run("cd %s && bash viz/demo_run.sh --stop" % _remote_root(), timeout=120)
                    log("引擎与派发器已停止，GPU 已释放", "ok")
                except Exception as exc:  # noqa: BLE001
                    log("远端清理失败: %s" % exc, "error")

            threading.Thread(target=_remote_stop, daemon=True).start()
            body = json.dumps({"ok": True, "msg": "已发送释放指令，后台清理中"}, ensure_ascii=False).encode("utf-8")
            ctype = "application/json; charset=utf-8"
        elif parsed.path in ("/", "/index.html"):
            flow = os.path.join(os.path.dirname(os.path.abspath(__file__)), "flow.html")
            try:
                with open(flow, "rb") as fh:
                    body = fh.read()
            except OSError:
                body = HTML.encode("utf-8")
            ctype = "text/html; charset=utf-8"
        else:
            self.send_response(404)
            self.end_headers()
            return
        self.send_response(200)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)


def main():
    bind = os.environ.get("CERES_VIZ_BIND", "0.0.0.0")
    threading.Thread(target=status_loop, daemon=True).start()
    threading.Thread(target=inflight_loop, daemon=True).start()
    threading.Thread(target=events_loop, daemon=True).start()
    log("视图服务启动，监听 %s:%d" % (bind, LOCAL_PORT))
    srv = ThreadingHTTPServer((bind, LOCAL_PORT), Handler)
    print("可视化服务已启动: 监听 %s:%d（本机 http://127.0.0.1:%d）"
          % (bind, LOCAL_PORT, LOCAL_PORT))
    print("远端事件文件: %s" % REMOTE)
    print("（实验需带 CERES_VIZ=1 启动）")
    srv.serve_forever()


if __name__ == "__main__":
    main()
