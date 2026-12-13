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


_ANSWER_RE = re.compile(r"final answer\s*[:：]\s*(.+)", re.I)

_BOXED_RE = re.compile(r"\\boxed\{([^}]*)\}")

_NUM_RE = re.compile(r"-?\d+(?:\.\d+)?")

_PLAN_SUFFIX = {
    "basic": "\n\nFirst, write a one-line plan for solving this problem "
             "(no numbers yet).\nPlan:",
    "rich": "\n\nFirst, outline how you would solve this problem. "
            "Use the actual numbers from the question and state the "
            "intermediate value you expect to compute at each step. "
            "Keep it under 4 lines.\nPlan:",
    "dynamic": "\n\nAnalyze this problem and output ONLY a JSON object:\n"
               '{"difficulty": "easy|medium|hard", '
               '"subproblems": ["<subproblem 1>", "..."], '
               '"combine": "<how to combine the sub-answers>"}\n'
               "Rules: an easy problem needs NO decomposition -> exactly 1 subproblem "
               "(the whole problem) and empty combine; a medium problem -> 2-3 "
               "subproblems; a hard problem -> 3-4 subproblems.\n"
               "Keep each subproblem under 12 words. "
               "Keep combine under 12 words. "
               "Output the JSON exactly once, on one line, nothing before or after.\n"
               "No other text.\nJSON:",
}

_LEVEL_CAP = {0: (1, 1), 1: (2, 3), 2: (3, 4)}   # level -> (floor, cap)

_TIMEOUTS = {"n": 0, "total": 0}

_LLM_STAT = {"calls": 0, "ctok": 0, "ptok": 0, "hit": 0}

_LTS_SEEN = {}

_EARLY_EXIT_STATS = {"n": 0, "exit": 0, "skip": 0}

_EARLY_EXIT_LATENCIES = []

_EARLY_EXIT_PREFIX = {"ema": 0.0, "n": 0}

SIG_TABLE = {    # (剩余步数 s, 分支数 b)
    "gsm8k": (2, 1),
    "math": (2, 1),
    "mmlu": (1, 1),
    "mbpp": (1, 1),
    "multihop": (3, 2),
}

_L2_ENABLED = os.environ.get("CERES_L2", "1") == "1"

_KAFKA = None

_KAFKA_LOCK = threading.Lock()

_WF_CACHE = {}

_PLAN_CACHE = {}

_plan_stats = {"hit": 0, "miss": 0, "fallback": 0}

_PLAN_USE = {}      # 版本 hash -> 被采用的次数

_PLAN_TRY = {}      # 版本 hash -> 被尝试的次数

_LTS_SVC = {"avg": 0.0, "n": 0}          # 实测平均服务时间（秒）

_PREFIX_PAD = None

_L2 = {}

_L2_STATS = {"hits": 0, "misses": 0}

_L2_LOCK = threading.Lock()

TASK_TYPE_ALIAS = {"mmlu": "multihop"}

_SIG_MEASURED = None

_STOP = None

_MSG_SEQ = [0]

__all__ = ['SIG_TABLE', 'TASK_TYPE_ALIAS', '_ANSWER_RE', '_BOXED_RE', '_KAFKA', '_KAFKA_LOCK', '_L2', '_L2_ENABLED', '_L2_LOCK', '_L2_STATS', '_EARLY_EXIT_LATENCIES', '_EARLY_EXIT_PREFIX', '_EARLY_EXIT_STATS', '_LEVEL_CAP', '_LLM_STAT', '_LTS_SEEN', '_LTS_SVC', '_MSG_SEQ', '_NUM_RE', '_PLAN_CACHE', '_PLAN_SUFFIX', '_PLAN_TRY', '_PLAN_USE', '_PREFIX_PAD', '_SIG_MEASURED', '_STOP', '_TIMEOUTS', '_WF_CACHE', '_plan_stats', '_LAS_STAT', '_LAS_LAT', '_LAS_PFX']

# ---- 兼容别名：旧接口与新接口共享同一对象 ----
_LAS_STAT = _EARLY_EXIT_STATS
_LAS_LAT = _EARLY_EXIT_LATENCIES
_LAS_PFX = _EARLY_EXIT_PREFIX

