# -*- coding: utf-8 -*-
"""运行时可观测事件发射器（默认关闭，只有 CERES_VIZ=1 时才工作）。

设计原则：
- 关闭时零开销（只做一次环境变量判断）；
- 任何异常都吞掉，绝不能影响实验；
- 事件追加写入单个 JSONL 文件，一行一个事件，按 seq 单调递增；
- 不依赖网络：可视化端（本地）轮询这个文件即可。

事件类型：
  req_start  {qid, steps:[{sid,kind,deps}]}
  step_start {qid, sid, kind}
  dispatch   {qid, sid, engine, dt, ctok}
  las_exit   {qid, sid, skipped:[sid...]}
  req_end    {qid, calls, duration, cache_hit, pred, ok, steps:{sid:{url,ctok}}}
"""
import json
import os
import threading
import time

_ENABLED = os.environ.get("CERES_VIZ", "0") == "1"
_PATH = os.environ.get("CERES_VIZ_FILE", "/tmp/ceres_viz.ndjson")
_LOCK = threading.Lock()
_SEQ = [0]
_T0 = time.time()


def enabled():
    return _ENABLED


def reset():
    """清空事件文件（一次运行只做一次）。"""
    if not _ENABLED:
        return
    try:
        with open(_PATH, "w", encoding="utf-8"):
            pass
    except OSError:
        pass


_CTX = threading.local()


def set_request(rid):
    """当前线程正在处理的 request_id（事件自动带上，便于并发同题配对）。"""
    _CTX.rid = str(rid or "")


def _emit(_kind, **kw):
    if not _ENABLED:
        return
    try:
        with _LOCK:
            _SEQ[0] += 1
            rec = {"seq": _SEQ[0], "t": round(time.time() - _T0, 3), "kind": _kind}
            _rid = getattr(_CTX, "rid", "")
            if _rid:
                rec["rid"] = _rid
            rec.update(kw)
            line = json.dumps(rec, ensure_ascii=False, default=str)
            with open(_PATH, "a", encoding="utf-8") as fh:
                fh.write(line + "\n")
    except Exception:  # noqa: BLE001
        pass


def request(qid, steps):
    _emit("req_start", qid=str(qid),
          steps=[{"sid": s[0], "kind": s[1], "deps": list(s[2] or [])} for s in steps])


def step_start(qid, sid, step_kind):
    _emit("step_start", qid=str(qid), sid=str(sid), step_kind=str(step_kind or ""))


def _engine_port(url):
    """从 http://host:port/generate 里取端口号作为引擎标识。"""
    try:
        import urllib.parse
        u = urllib.parse.urlparse(str(url or ""))
        if u.port:
            return str(u.port)
        return str(url or "")
    except Exception:  # noqa: BLE001
        return str(url or "")


def dispatch(qid, sid, engine, dt, ctok):
    eng = _engine_port(engine)
    _emit("dispatch", qid=str(qid), sid=str(sid), engine=eng,
          dt=round(float(dt or 0), 4), ctok=int(ctok or 0))


def las_judge(qid, sid, decided):
    """记录候选输出的门控结果（decided=True 表示门控通过）。"""
    _emit("las_judge", qid=qid, sid=sid, decided=bool(decided))


def las_exit(qid, sid, skipped):
    """记录跳过的节点。"""
    _emit("las_exit", qid=str(qid), sid=str(sid), skipped=[str(x) for x in skipped])


def request_end(qid, calls, duration, cache_hit, pred, ok, steps):
    _emit("req_end", qid=str(qid), calls=int(calls), duration=round(float(duration or 0), 4),
          cache_hit=int(cache_hit), pred=str(pred or "")[:80], ok=bool(ok),
          steps={str(k): {"url": str((v or {}).get("url") or ""),
                          "ctok": int((v or {}).get("completion_tokens") or 0)}
                 for k, v in (steps or {}).items()})
