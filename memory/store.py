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
import urllib.request
import os as _os, sys as _sys
_ROOT = _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__)))
if _ROOT not in _sys.path:
    _sys.path.insert(0, _ROOT)
from core.constants import *  # noqa: F401,F403




def _skey_normalize(text):
    """把子问题文本规范化后取哈希 —— **结构键必须由系统自己算**。

    WF_SKEY_RUNTIME（P9）：此前 reuse_key 完全由离线脚本写进数据集，
    前端只"消费"不"生产"，所以严格说不是工作流执行器在给 LTS 提供复用前提。
    这里让运行时自己从 own_prompt 派生键，使"分解产物 → 复用单元"这一环闭合。

    规范化：去首尾空白、折叠所有空白为单空格、小写。
    与离线脚本 gk.py 的 hkey() 完全同构，因此两者可互相复现。
    """
    import hashlib
    import re as _re
    t = _re.sub(r"\s+", " ", (text or "").strip().lower())
    return "h:" + hashlib.md5(t.encode("utf-8")).hexdigest()[:12]

def _plan_numbers(txt):
    return set(re.findall(r"\d+(?:\.\d+)?", str(txt or "")))

def _plan_guard(plan_text, question):
    """计划里出现的数字必须来自本题题面（允许 1/2/3 这类步骤序号）。"""
    allowed = set(re.findall(r"\d+(?:\.\d+)?", str(question or ""))) | {"1", "2", "3", "4", "5"}
    extra = _plan_numbers(plan_text) - allowed
    return not extra, extra

def _vh(txt) -> str:
    import hashlib as _hl
    return _hl.md5(str(txt).encode("utf-8", "replace")).hexdigest()[:12]

def _plan_value(h: str) -> float:
    u = _PLAN_USE.get(h, 0)
    t = _PLAN_TRY.get(h, 0)
    return (u + 1.0) / (t + 2.0)

def _lts_note_service(dt: float) -> None:
    """记录一次实际调用的耗时（供 LTS 估算"节省时间"）。"""
    if dt and dt > 0:
        a = _LTS_SVC["avg"]
        n = _LTS_SVC["n"]
        _LTS_SVC["avg"] = dt if n <= 0 else (0.8 * a + 0.2 * dt)
        _LTS_SVC["n"] = n + 1

def _lts_avg_service() -> float:
    v = _LTS_SVC["avg"]
    return v if v > 0 else 0.5      # 冷启动兜底（plan 步骤约 0.5s）

def _lts_key_value(k) -> float:
    """某个缓存键的预期净收益。"""
    h = _vh(k)
    u = _PLAN_USE.get(h, 0)
    t = _PLAN_TRY.get(h, 0)
    p = (u + 1.0) / (t + 2.0)           # Laplace 平滑的命中率
    return p * _lts_avg_service()

def _lts_enforce_capacity() -> None:
    """全局条目超限时按 value 淘汰（不是按新旧）。"""
    import os as _os
    try:
        cap = int(_os.environ.get("CERES_LTS_MAX_ENTRIES", "512"))
    except (TypeError, ValueError):
        cap = 512
    if cap <= 0:
        return
    total = len(_PLAN_CACHE) + len(_WF_CACHE)
    if total <= cap:
        return
    # 收集 (value, kind, key)
    items = []
    for k in list(_PLAN_CACHE):
        items.append((_lts_key_value(k), 0, k))
    for k in list(_WF_CACHE):
        items.append((_lts_key_value(k), 1, k))
    items.sort()
    need = total - cap
    for _, kind, k in items[:need]:
        if kind == 0:
            _PLAN_CACHE.pop(k, None)
        else:
            _WF_CACHE.pop(k, None)

def _plan_key(r, steps, sp):
    """计划缓存的 key。

    2026-11-30 修正：原来只用 (expert, fmt, dataset, skeleton)，跨题共享。
    实测证明这会导致**错误复用**（_plan_guard 拦不住，因为不同题的
    数字常常重叠），4 步题准确率从 36/60 掉到 5/60。

    现在默认把 question 的哈希也放进 key —— 只允许**同题**复用。
    这样在重复实验（同一 trace 跑多次）时仍能命中，且不会跨题串味。
    可用 CERES_PLAN_KEY_QUESTION=0 回退到旧行为（仅用于复现旧实验）。
    """
    import hashlib as _hl
    skeleton = tuple((x.get("kind"), len(x.get("deps") or [])) for x in steps.values())
    base = (str(r.get("expert") or ""), str(r.get("fmt") or ""),
            str(r.get("dataset") or ""), skeleton)
    if os.environ.get("CERES_PLAN_KEY_QUESTION", "1") == "1":
        q = str(r.get("question") or "")
        qh = _hl.md5(q.encode("utf-8")).hexdigest()[:16]
        return base + (qh,)
    return base

__all__ = ['_lts_avg_service', '_lts_enforce_capacity', '_lts_key_value', '_lts_note_service', '_plan_guard', '_plan_key', '_plan_numbers', '_plan_value', '_skey_normalize', '_vh']
