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
from concurrent.futures import ThreadPoolExecutor
import urllib.request
import os as _os, sys as _sys
_ROOT = _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__)))
if _ROOT not in _sys.path:
    _sys.path.insert(0, _ROOT)
from core.constants import *  # noqa: F401,F403




def plan_suffix_for(kind: str = "plan", default: str = "") -> str:
    """按 CERES_WF_PLAN_MODE 返回 plan 步骤的 suffix。"""
    import os as _os
    if kind != "plan":
        return default
    mode = _os.environ.get("CERES_WF_PLAN_MODE", "dynamic")
    return _PLAN_SUFFIX.get(mode, default or _PLAN_SUFFIX["basic"])

def _critical_path_remaining(steps: dict, done: set) -> int:
    """剩余未完成节点构成子图的**最长链**长度（步数）。

    为什么不用总步数（P4，修 D-3）：
      DAG 允许并行。4 步结构 (plan -> solve,solve -> combine) 的总步数是 4，
      但墙钟时间由最长链决定：plan -> solve -> combine = 3 步。
      用总步数会高估 33%，导致 LAS 把这类请求当成"更重"排到后面。

    这是"这个请求还要占用多久"的正确度量；总 token（w=）仍然是
    "总计算量"的正确度量 —— 两者服务于不同问题，不应混用。
    """
    todo = [sid for sid in steps if sid not in done]
    if not todo:
        return 0
    todo_set = set(todo)
    memo = {}

    def depth(sid: str, seen: frozenset) -> int:
        if sid in memo:
            return memo[sid]
        if sid in seen:                       # 环保护
            return 1
        seen2 = seen | {sid}
        succ = [x for x in todo_set
                if sid in (steps[x].get("deps") or [])]
        d = 1
        if succ:
            d = 1 + max(depth(x, seen2) for x in succ)
        memo[sid] = d
        return d

    return max(depth(sid, frozenset()) for sid in todo)

def _max_width_remaining(steps: dict, done: set) -> int:
    """剩余 DAG 的**层宽**（同一拓扑层里最多有几个步骤可并行）。

    为什么不用 len(ready)（P4 的遗留项）：
      ready 是"此刻就能派发"的步骤数。4 步结构 (plan -> solve,solve -> combine)
      在 plan 完成后 ready=2，但在 combine 阶段 ready=1 —— 同一个请求的 b 值
      随执行进度剧烈变化，LAS 拿到的"并行度"信号不稳定。

      层宽衡量的是"这个请求最多会同时占用几个引擎槽位"，它是结构属性，
      不随进度跳变。这才是调度需要的信号（并行占用影响整体吞吐）。

    例：4 步结构全部未完成 -> 层 {0:[plan], 1:[solve,solve], 2:[combine]}
        层宽 = 2；只剩 combine 时层宽 = 1（此时确实串行了）。
    """
    todo = [sid for sid in steps if sid not in done]
    if not todo:
        return 1
    todo_set = set(todo)
    level = {}

    def lv(sid: str, seen: frozenset) -> int:
        if sid in level:
            return level[sid]
        if sid in seen:
            return 0
        seen2 = seen | {sid}
        deps = [x for x in (steps[sid].get("deps") or []) if x in todo_set]
        level[sid] = 0 if not deps else 1 + max(lv(x, seen2) for x in deps)
        return level[sid]

    for sid in todo:
        lv(sid, frozenset())
    counts = {}
    for sid in todo:
        L = level.get(sid, 0)
        counts[L] = counts.get(L, 0) + 1
    return max(counts.values()) if counts else 1

def _intrinsic_level(question: str) -> int:
    """题目内在复杂度：0=easy 1=medium 2=hard。

    依据（§185）：现有的分解深度与题目难度无关（三个步数组的
    数字个数/运算数中位数几乎相同）。所以需要一个不依赖数据集的
    难度代理，用来约束模型的分解提议，防止"简单题被过度分解"。
    """
    import re as _re
    q = str(question or "")
    nums = len(_re.findall(r"\d+(?:\.\d+)?", q))
    L = len(q)
    if nums >= 5 or L > 380:
        return 2
    if nums >= 3 or L > 240:
        return 1
    return 0

def _calibrate_subs(spec: dict, question: str):
    """按难度校准子问题数量；返回 (subs, level, 是否被裁剪)。

    模型自报的 difficulty 与题目内在复杂度取**较小者**（更保守），
    避免模型把简单题拆成 4 个子问题 —— 那会显著拉高延迟而不提升准确率。
    """
    subs = [str(x).strip() for x in (spec.get("subproblems") or [])
            if str(x).strip()]
    if not subs:
        return [], 0, False

    order = {"easy": 0, "medium": 1, "hard": 2}
    m_level = order.get(str(spec.get("difficulty") or "").lower())
    i_level = _intrinsic_level(question)
    level = i_level if m_level is None else min(m_level, i_level)

    floor, cap = _LEVEL_CAP[level]
    n = max(floor, min(cap, len(subs)))
    trimmed = n < len(subs)
    return subs[:n], level, trimmed

def _extract_json_obj(txt: str):
    """从模型输出里抠出第一个 JSON 对象（容忍前后噪音）。"""
    import json as _json
    if not txt:
        return None
    s2 = str(txt)
    # 逐个 '{' 尝试做括号配对（LLM 常重复输出多个 JSON）
    n = len(s2)
    found = []
    for i, ch in enumerate(s2):
        if ch != "{":
            continue
        depth = 0
        end = -1
        for j in range(i, min(n, i + 8000)):
            c = s2[j]
            if c == "{":
                depth += 1
            elif c == "}":
                depth -= 1
                if depth == 0:
                    end = j
                    break
        if end < 0:
            continue
        try:
            obj = _json.loads(s2[i:end + 1])
        except Exception:                                # noqa: BLE001
            continue
        if not isinstance(obj, dict):
            continue
        subs = obj.get("subproblems")
        if not isinstance(subs, list):
            continue
        subs = [str(x).strip() for x in subs if str(x).strip()]
        if not subs:
            continue
        found.append({"subproblems": subs,
                      "combine": str(obj.get("combine") or ""),
                      "difficulty": str(obj.get("difficulty") or "")})
    if not found:
        return None
    # LLM 常输出多个 JSON（难度递增 easy->medium->hard）。
    # 取第一个 = 总拿到最保守的 easy，校准后几乎总是 1 个子问题。
    # 默认取最后一个（模型收敛后的判断），可用 CERES_PLAN_JSON_PICK=first 切回。
    import os as _os
    pick = _os.environ.get("CERES_PLAN_JSON_PICK", "last")
    return found[0] if pick == "first" else found[-1]

__all__ = ['_calibrate_subs', '_critical_path_remaining', '_extract_json_obj', '_intrinsic_level', '_max_width_remaining', 'plan_suffix_for']
