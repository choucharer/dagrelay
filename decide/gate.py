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


from workflow.answers import extract_answer
from transport.client import ask_direct


def _get_early_exit_mode():
    # P1 已通过预注册判据（调用 −27.3%、acc −1.5pp，3 次重复），按原则②进主路径：
    # 默认开启；CERES_LAS_EXIT=0 为明确命名的消融/复现路径。
    v = os.environ.get("CERES_LAS_EXIT", "1")
    return "" if v in ("0", "", "off") else v

def _get_prefix_weight():
    try:
        return float(os.environ.get("CERES_LAS_PFXW", "0"))
    except (TypeError, ValueError):
        return 0.0

def _observe_prefix_coverage(out):
    """从 balancer 响应读 preble_hit_rates 并更新 EMA。

    只有接了 Preble 派发器时响应里才有这个字段；没有就什么都不做，
    因此对"用我们自己的 balancer"的路径完全无副作用。
    """
    try:
        hr = (out or {}).get("preble_hit_rates")
        if not hr:
            return
        mx = max(float(x) for x in hr)
    except Exception:
        return
    try:
        a = float(os.environ.get("CERES_LAS_PFX_ALPHA", "0.3"))
    except (TypeError, ValueError):
        a = 0.3
    _EARLY_EXIT_PREFIX["ema"] = (1.0 - a) * _EARLY_EXIT_PREFIX["ema"] + a * mx
    _EARLY_EXIT_PREFIX["n"] += 1

# LAS_QUEUE（新增）：真实排队压力通道。
# 由 balancer 响应的 inflight_max 驱动（transport/client 调 _observe_queue_pressure）。
# 默认关闭（CERES_LAS_USE_QUEUE=0），保证既有基线与 smoke 完全不变。
_EARLY_EXIT_QUEUE = {"ema": 0.0, "n": 0}


def _observe_queue_pressure(v):
    """记录一次"派发瞬间的最大在飞数"，转成 0~1 的压力 EMA。

    归一化：1 个在飞 = 空闲(0)，每引擎容量上限 cap = 满载(1)。
    cap 取 PREBLE_GUARD_CAP（默认 8），与实际并发上限一致。
    """
    try:
        if v is None:
            return
        x = float(v)
    except (TypeError, ValueError):
        return
    try:
        cap = float(os.environ.get("PREBLE_GUARD_CAP", "8"))
    except (TypeError, ValueError):
        cap = 8.0
    cap = max(1.0, cap)
    p = min(1.0, max(0.0, (x - 1.0) / cap))
    try:
        a = float(os.environ.get("CERES_LAS_Q_ALPHA", "0.5"))
    except (TypeError, ValueError):
        a = 0.5
    _EARLY_EXIT_QUEUE["ema"] = (1.0 - a) * _EARLY_EXIT_QUEUE["ema"] + a * p
    _EARLY_EXIT_QUEUE["n"] += 1


def _estimate_exit_pressure():
    # LAS_QUEUE：开关打开且有真实队列样本时，用它（否则回退到旧的耗时比）
    if os.environ.get("CERES_LAS_USE_QUEUE", "0") == "1" and _EARLY_EXIT_QUEUE["n"] > 0:
        return min(1.0, max(0.0, _EARLY_EXIT_QUEUE["ema"]))
    if len(_EARLY_EXIT_LATENCIES) < 8:
        return 0.0
    recent = sorted(_EARLY_EXIT_LATENCIES[-32:])
    med = recent[len(recent) // 2]
    if med <= 0:
        return 0.0
    return min(1.0, max(0.0, _EARLY_EXIT_LATENCIES[-1] / med - 1.0))

def _probe_exit_candidate(balancer_url, question, answer):
    """LAS 的 s_lite 替代：用一个 4-token 的极小探针判断答案对不对。

    论文用 DistilBERT 做质量信号；我们没有，故用同一个模型的最小调用代替。
    成本约 4 token + 一次往返（~0.2s），换来省掉 s2b+combine（约 1.1s）——
    只要探针的准确率高于 20%，净收益仍为正。
    """
    if not balancer_url:
        return False
    q = (question or "").replace("\n", " ")[:600]
    a = (answer or "").replace("\n", " ")[:80]
    prompt = (q + "\n\nProposed final answer: " + a +
              "\n\nIs the proposed answer correct? Reply with only yes or no.\nAnswer:")
    try:
        txt, _dt, _m = ask_direct(balancer_url, prompt, 4, "s=1|b=1|m=0|w=4", 0.0, [])
        return "yes" in (txt or "").strip().lower()
    except Exception:
        return False

def _passes_early_exit_gate(answer, kind="?", question=None, balancer=None):
    a = (answer or "").strip()
    if not a:
        return False
    num = extract_answer(a)
    if os.environ.get("CERES_LAS_ALLOW_TEXT", "0") == "1":
        # LAS_TEXT：允许非数值答案退出；但要求够长且不是截断态
        _tail = a.rstrip()
        if len(a) < 3 or _tail.endswith((":", "=", "...", ",", "(", "->")):
            return False
    else:
        # 旧行为：必须抽到含数字的答案
        if not num or not any(ch.isdigit() for ch in num):
            return False
    try:
        base = float(os.environ.get("CERES_LAS_THETA", "0.0"))
    except (TypeError, ValueError):
        base = 0.0
    if _get_early_exit_mode() == "probe":
        return _probe_exit_candidate(balancer, question, num)
    # C2：第三信号 —— 前缀命中率高 ⇒ 继续算便宜 ⇒ 抬高左边 ⇒ 不退出
    _pfx_term = _get_prefix_weight() * _EARLY_EXIT_PREFIX["ema"]
    try:
        _pw = float(os.environ.get("CERES_LAS_PW", "0.15"))
    except (TypeError, ValueError):
        _pw = 0.15
    _r = (base - _pw * _estimate_exit_pressure() + _pfx_term) <= 0.0
    return _r

__all__ = ['_get_early_exit_mode', '_passes_early_exit_gate', '_observe_prefix_coverage', '_get_prefix_weight', '_estimate_exit_pressure', '_probe_exit_candidate', '_observe_queue_pressure', '_las_enabled', '_las_gate', '_las_pfx_observe', '_las_pfx_w', '_las_pressure', '_las_probe', '_las_note_queue']

# ---- 兼容别名：旧接口与新接口共享同一对象 ----
_las_enabled = _get_early_exit_mode
_las_pfx_w = _get_prefix_weight
_las_pfx_observe = _observe_prefix_coverage
_las_note_queue = _observe_queue_pressure
_las_pressure = _estimate_exit_pressure
_las_probe = _probe_exit_candidate
_las_gate = _passes_early_exit_gate
_LAS_Q = _EARLY_EXIT_QUEUE

