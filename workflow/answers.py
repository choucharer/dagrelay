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




def extract_answer(text: str) -> str:
    # HASH_FIRST_FIX：优先取 "#### <num>"，与 correct() 对 gold 的提取方式一致。
    m = re.search(r"####\s*(-?[\d,]+(?:\.\d+)?)", text or "")
    if m:
        return m.group(1).replace(",", "").strip()
    m = _ANSWER_RE.search(text or "")
    if m:
        # ANSWER_NUM_ONLY：只取该行第一个数字（原来返回整行会取错）
        _line = m.group(1).strip()
        _nm = re.search(r"-?[\d,]+(?:\.\d+)?", _line)
        return _nm.group(0).replace(",", "") if _nm else _line
    m = _BOXED_RE.search(text or "")
    if m:
        return m.group(1).strip()
    nums = _NUM_RE.findall(text or "")
    return nums[-1] if nums else ""

def norm(x):
    if x is None:
        return None
    s = str(x).replace(",", "").replace("$", "").strip()
    m = _NUM_RE.search(s)
    return m.group(0) if m else s.lower()

def _clean(x) -> str:
    import re as _re
    s = str(x).strip()
    for a, b in ((" ", ""), ("$", ""), ("\\left", ""), ("\\right", ""),
                 ("\\!", ""), ("\\,", ""), ("{", ""), ("}", ""), (",", ""),
                 ("\\circ", ""), ("^\\circ", ""), ("**", ""), ("\\boxed", "")):
        s = s.replace(a, b)
    s = s.replace("\\dfrac", "\\frac")
    s = _re.sub(r"\\text\{[^}]*\}", "", s)
    return s.lower()

def _latex_to_expr(x: str) -> str:
    """把简单 LaTeX 转成 sympy 可解析的表达式。"""
    import re as _re
    s = str(x).strip()
    s = s.replace("$", "").replace("\\left", "").replace("\\right", "")
    s = s.replace("\\!", "").replace("\\,", "").replace("\\;", "")
    s = s.replace("\\circ", "").replace("^\\circ", "")
    s = s.replace("\\dfrac", "\\frac").replace("\\tfrac", "\\frac")
    s = s.replace("\\cdot", "*").replace("\\times", "*")
    s = s.replace("\\infty", "oo").replace("\\pi", "pi")
    s = s.replace("\\cup", "+").replace("\\leq", "<=").replace("\\geq", ">=")
    # frac{a}{b} -> (a)/(b)，支持一层嵌套
    for _ in range(3):
        s = _re.sub(r"\\frac\{([^{}]*)\}\{([^{}]*)\}", r"((\1)/(\2))", s)
    s = s.replace("{", "(").replace("}", ")")
    s = s.replace("^", "**")
    s = _re.sub(r"(\d)\s*\(?\\?circ\)?", r"\1", s)
    return s.strip()

def _math_equal(pred: str, gold: str) -> bool:
    try:
        import sympy as sp
    except Exception:
        return _clean(pred) == _clean(gold)
    a, b = _latex_to_expr(pred), _latex_to_expr(gold)
    if not a or not b:
        return False
    try:
        ea, eb = sp.sympify(a), sp.sympify(b)
        d = sp.simplify(ea - eb)
        return bool(d == 0)
    except Exception:
        return _clean(pred) == _clean(gold)

def _extract_code(text: str) -> str:
    import re as _re
    m = _re.search(r"```(?:python)?\s*(.*?)```", text or "", _re.S)
    return (m.group(1) if m else (text or "")).strip()

def run_mbpp(pred: str, tests, setup: str = "", timeout: float = 6.0) -> bool:
    """执行预测代码 + 官方断言，全部通过才算对。"""
    import subprocess
    import sys as _sys
    if not tests:
        return False
    code = _extract_code(pred)
    if "def " not in code:
        return False
    script = "\n".join([setup or "", code, "\n".join(tests)])
    try:
        p = subprocess.run([_sys.executable, "-c", script], timeout=timeout,
                           capture_output=True, text=True)
        return p.returncode == 0
    except Exception:
        return False

def _value(x):
    """把答案解析成数值：支持整数、小数、分数（a/b，含负数），其它返回 None。"""
    import re as _re
    if x is None:
        return None
    t = str(x).strip()
    m = _re.search(r"####\s*(-?[\d,.]+(?:/\d+)?)", t)
    if m:
        t = m.group(1)
    t = t.replace(",", "").replace("$", "").strip()
    m = _re.fullmatch(r"(-?\d+(?:\.\d+)?)\s*/\s*(-?\d+(?:\.\d+)?)", t)
    if m:
        a, b = float(m.group(1)), float(m.group(2))
        return None if abs(b) < 1e-12 else a / b
    m = _re.fullmatch(r"-?\d+(?:\.\d+)?", t)
    return float(t) if m else None


def correct(pred: str, gold: str) -> bool:
    if pred is None or gold is None:
        return False
    if not str(pred).strip() or not str(gold).strip():
        return False
    # GOLD_HASH_FIX：gsm8k 的 gold 是**完整解题过程**，形如
    #   "Natalia sold 48/2 = <<48/2=24>>24 clips ... #### 72"
    # 而 norm() 用 _NUM_RE.search() 只取**第一个**数字 -> 得到 48（错的）。
    # 标准做法是取 "#### " 之后的最终答案。
    #
    # 影响：修复前所有 gsm8k 运行的准确率都是错的（实测 1.5%）。
    # 这个 bug 让"我们的系统准确率极低"这一结论完全失真。
    import re as _re2
    g_raw = str(gold)
    _m = _re2.search(r"####\s*(-?[\d,.]+)", g_raw)
    if _m:
        g_norm = _m.group(1).replace(",", "").rstrip(".")
        p_norm = norm(pred)
        pv, gv = _value(pred), _value(g_norm)
        if pv is not None and gv is not None:
            return abs(pv - gv) < 1e-6
        # FINAL_ANSWER_ONLY：gold 带 #### 时，**只能**按最终数值判分。
        # 修复前的缺陷：比较失败后会掉进下面的 norm(gold)，而 norm() 取全文
        # **第一个**数字（形如 "### sold 48/2 = ... #### 72" 会取到 48），
        # 于是 "预测48 vs 最终72" 被判成**对**。
        # 例：gold 前文 48、最终 72、预测 48 → 必须判错。
        return False
    pv, gv = _value(pred), _value(gold)
    if pv is not None and gv is not None:
        return abs(pv - gv) < 1e-6
    p, g = norm(pred), norm(gold)
    if p is None or g is None:
        return False
    try:
        if abs(float(p) - float(g)) < 1e-6:
            return True
    except ValueError:
        pass
    # 表达式类答案：先试符号等价，再退回字符串比较
    if _math_equal(pred, gold):
        return True
    return _clean(pred) == _clean(gold)

__all__ = ['_clean', '_extract_code', '_latex_to_expr', '_math_equal', 'correct', 'extract_answer', 'norm', 'run_mbpp']
