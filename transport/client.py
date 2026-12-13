# -*- coding: utf-8 -*-
"""由 S1 分层重构自动生成（import 块复用原文，常量集中在 core.constants）。"""
from __future__ import annotations
import argparse
import hashlib
import json
import sys
import subprocess
import os
from cache_key import make_key  # LTS 结构化缓存键
import re
import threading
import time
from sig import build as _sps_sig, uniform as _sps_sig_uniform
from concurrent.futures import ThreadPoolExecutor
import urllib.error
import urllib.request
import os as _os, sys as _sys
_ROOT = _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__)))
if _ROOT not in _sys.path:
    _sys.path.insert(0, _ROOT)
from core.constants import *  # noqa: F401,F403


# 与 decide 的循环依赖在函数体内延迟导入


def _req_timeout() -> float:
    try:
        v = float(os.environ.get("CERES_REQ_TIMEOUT", "120"))
    except (TypeError, ValueError):
        v = 120.0
    return v if v > 0 else 120.0

# 真实模型调用计数（P1 计量）：attempt=发出的请求，ok=成功，fail=失败
_CALL_STAT = {"attempt": 0, "ok": 0, "fail": 0}


class BackendError(RuntimeError):
    """上游（派发器/引擎）明确返回失败时抛出，携带 err_kind 以区分 timeout/backend。"""

    def __init__(self, msg, err_kind="", status=None):
        super().__init__(msg)
        self.err_kind = err_kind or "backend"
        self.status = status


def _post(url: str, payload: dict, timeout=None) -> dict:
    if timeout is None:
        timeout = _req_timeout()
    body = json.dumps(payload).encode()
    req = urllib.request.Request(url, data=body,
                                 headers={"Content-Type": "application/json"})
    _TIMEOUTS["total"] += 1
    try:
        with urllib.request.urlopen(req, timeout=timeout) as r:
            return json.loads(r.read().decode())
    except urllib.error.HTTPError as e:
        # FAIL_PROP（①修复）：原来这里直接抛 urllib 的 HTTPError，
        # 响应体（含 err_kind/error 说明）被丢弃，上层只能看到 "HTTP Error 502"，
        # 于是 timeout 与 backend 失败无法区分，summary 的 timeout 恒为 0。
        _TIMEOUTS["n"] += 1
        body = ""
        try:
            body = e.read().decode("utf-8", "replace")
        except Exception:                  # noqa: BLE001
            pass
        kind = "timeout" if e.code == 504 else "backend"
        detail = body[:300]
        try:
            j = json.loads(body)
            kind = str(j.get("err_kind") or kind)
            detail = str(j.get("error") or detail)[:300]
        except Exception:                  # noqa: BLE001
            pass
        raise BackendError("HTTP %s: %s" % (e.code, detail), err_kind=kind, status=e.code)
    except Exception:
        _TIMEOUTS["n"] += 1
        raise

def _stop_list():
    """CERES_STOP='["\\n\\nQuestion:"]' → list；默认空。"""
    global _STOP
    if _STOP is None:
        import json as _json
        raw = os.environ.get("CERES_STOP", "")
        try:
            _STOP = _json.loads(raw) if raw else []
        except Exception:
            _STOP = []
    return _STOP

def ask_direct(balancer_url: str, prompt: str, max_tokens: int, sig: str,
               temperature: float = 0.0, stop=None, agent: str = "solve") -> tuple:
    t0 = time.time()
    # ===== A1 / A2（§157）：统一共享前缀 =====
    #
    # A1 的目的：把"跨请求前缀共享率"拉起来，让 Preble 的 L2 有东西可复用。
    #   Preble 论文实测真实 agent 负载的前缀共享率是 85%~97%，而我们的 wf200 只有 1.1%。
    #
    # **A2 由构造保证**：这段加在 ask_direct() 内部、**所有键计算之后**
    #   （reuse_key 由 own_prompt/skey_body 算、struct key 由 make_key 算，
    #    都在调用 ask_direct 之前完成）。
    #   ⇒ LTS 的键**完全不含 preamble**；改 preamble 不会让缓存失效。
    #   这是把"键的稳定性"与"prompt 的前缀性"解耦的关键。
    #
    # 开关：CERES_SHARED_PREAMBLE（默认空 = 关闭，对既有路径零影响）
    _pre = os.environ.get("CERES_SHARED_PREAMBLE", "")
    if _pre:
        prompt = _pre + prompt
    body = {"prompt": prompt, "max_tokens": max_tokens, "signature": sig,
            "temperature": temperature}
    # CERES_METADATA_D1 (P7/D1)：真基线 Ceres-main 的 /generate **强制**要 metadata
    # （它 pop 出来后读 agent_name 与 msg_id 去查 PRIORITY_TABLE / 事件表）。
    # 我们的前端默认不带，所以在跑真基线对照时必须补上；跑我们自己的 balancer 时不需要。
    if os.environ.get("CERES_METADATA", "0") == "1":
        _MSG_SEQ[0] += 1
        # start_time 是基线排序键 (priority, start_time) 的一部分，
        # 它自己只加 priority、不加 start_time —— 必须由调用方给。
        body["metadata"] = {"agent_name": str(agent or "solve"),
                            "msg_id": f"m{_MSG_SEQ[0]}",
                            "start_time": time.time()}
    stops = stop if stop is not None else _stop_list()
    if stops:
        body["stop"] = stops
    _CALL_STAT["attempt"] += 1
    try:
        if os.environ.get("CERES_TRANSPORT", "direct") == "kafka":
            global _KAFKA
            with _KAFKA_LOCK:
                if _KAFKA is None:
                    from transport.kafka.transport import KafkaRequester
                    _KAFKA = KafkaRequester()
            out = _KAFKA.call(body)
        else:
            out = _post(balancer_url.rstrip("/") + "/generate", body)
    except Exception:
        _CALL_STAT["fail"] += 1
        raise
    _CALL_STAT["ok"] += 1
    dt = time.time() - t0
    # C2：观测 L2 前缀命中率（只有 Preble 派发器的响应带这个字段）
    from decide.gate import _observe_prefix_coverage, _observe_queue_pressure
    _observe_prefix_coverage(out)
    _observe_queue_pressure(out.get("inflight_max"))
    return (out.get("text") or [""])[0], dt, {
        "url": out.get("url", ""),
        # P1 可观测：派发三态与在途快照（非 Preble 后端时为空）
        "dispatch_cand": out.get("dispatch_cand"),
        "preble_pick": out.get("preble_pick"),
        "final_pick": out.get("final_pick"),
        "guard_over": out.get("guard_over"),
        "inflight_dispatch": out.get("inflight_dispatch"),
        "inflight_done": out.get("inflight_done"),
        "preble_hit_rates": out.get("preble_hit_rates"),
        "preble_highest": out.get("preble_highest"),
        "finish_reason": out.get("finish_reason"),
        "completion_tokens": out.get("completion_tokens"),
                                              "wait_ms": out.get("wait_ms"),
                                              "gen_ms": out.get("gen_ms"),
                                              "finish_reason": out.get("finish_reason"),
                                              "completion_tokens": out.get("completion_tokens")}

def ask_orchestrator(orch_url: str, qid: str, prompt: str, task_type: str) -> tuple:
    t0 = time.time()
    out = _post(orch_url.rstrip("/") + "/solve",
                {"qid": qid, "question": prompt, "task_type": task_type})
    return out.get("answer", ""), time.time() - t0, out

__all__ = ['BackendError', '_post', '_req_timeout', '_stop_list', 'ask_direct', 'ask_orchestrator']
