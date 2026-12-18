# -*- coding: utf-8 -*-
"""在途请求共享与关键路径松弛感知的等待/重算决策。

设计边界
--------
* 只对“可共享且计算指纹相同”的步骤生效；显式独立采样（independent）步骤不注册、不加入、不等待。
* 表按进程内运行时计算指纹索引：leader 是第一个登记该指纹并真正发起模型调用的步骤；
  后续并发到达的相同步骤是 follower。
* follower 不盲目等待：用 leader 的已运行时间与预期服务时间估计剩余等待 W；
  用 DAG 剩余关键路径估计等待预算 B = R + slack（R 为本步骤重算预期耗时）。
  W <= B 时等待并共享输出；W > B 时立即重算，不把自身关键路径拖长。
* leader 超时/失败/空输出时，等待者被唤醒后回退重算；等待本身有硬超时（预算），
  不会无限阻塞。leader 在发起调用后从不等待其他条目，因此不存在等待环。
* 所有估计都是启发式，不改变答案：共享的文本就是同一计算指纹下 leader 的输出。
"""
from __future__ import annotations

import os
import threading
import time

_DEFAULT_DUR = {
    "plan": 0.25,
    "solve": 0.75,
    "refine": 0.40,
    "combine": 0.35,
    "vote": 0.05,
}


class InFlightEntry(object):
    __slots__ = ("key", "kind", "started_at", "est_dur", "event", "state", "text", "ok", "leader_tag")

    def __init__(self, key, kind, est_dur, started_at, leader_tag=""):
        self.key = key
        self.kind = kind
        self.started_at = float(started_at)
        self.est_dur = float(max(1e-6, est_dur))
        self.event = threading.Event()
        self.state = "running"
        self.text = None
        self.ok = False
        self.leader_tag = leader_tag


class InFlightTable(object):
    """进程内按计算指纹索引的在途表（线程安全）。"""

    def __init__(self):
        self._lock = threading.Lock()
        self._entries = {}

    def try_lead(self, key, est_dur, kind="", leader_tag="", now=None):
        """返回 (role, entry)。role == 'leader' 时调用方负责 complete()。"""
        now = time.monotonic() if now is None else now
        with self._lock:
            ent = self._entries.get(key)
            if ent is not None and ent.state == "running":
                return "follower", ent
            ent = InFlightEntry(key, kind, est_dur, now, leader_tag)
            self._entries[key] = ent
            return "leader", ent

    def complete(self, key, entry, text, ok=True):
        with self._lock:
            if self._entries.get(key) is entry:
                del self._entries[key]
            entry.text = text
            entry.ok = bool(ok)
            entry.state = "done" if ok else "failed"
        entry.event.set()

    def wait(self, entry, timeout):
        return entry.event.wait(max(0.0, float(timeout)))

    def active_count(self):
        with self._lock:
            return len(self._entries)

    def clear(self):
        with self._lock:
            self._entries.clear()


INFLIGHT = InFlightTable()


class ActiveCallTracker(object):
    """进程内当前真实模型调用并发数（所有 kind 合计），用于负载感知耗时估计。"""

    def __init__(self):
        self._lock = threading.Lock()
        self._n = 0

    def enter(self):
        with self._lock:
            self._n += 1
            return self._n

    def leave(self):
        with self._lock:
            if self._n > 0:
                self._n -= 1
            return self._n

    def count(self):
        with self._lock:
            return self._n


ACTIVE = ActiveCallTracker()
# 当前活跃工作流请求数（含等待在途共享的请求；由执行器在请求入口/出口维护）
REQUESTS = ActiveCallTracker()


class StepDurationEstimator(object):
    """按步骤 kind 的负载感知在线服务时间估计。

    把观测时长按发起调用时的并发度归一化，得到“低负载基准耗时”EMA，
    再用当前并发度放大，得到当前批处理/排队条件下的预计服务时长：
        R_est(kind, active) = base_ema(kind) * F(active)
        F(A) = 1 + beta * max(0, A - 1) / cap
    active 为本进程当前在飞模型调用数（含将发起的本次调用）；cap 默认 32
    （4 引擎 × max-num-seqs 8）。高并发下重算也要排队/在更大批里跑，
    预计重算耗时随之上升，从而调整等待预算；低负载时退回单请求估计。
    环境变量 CERES_INFLIGHT_EST_<KIND> 可覆盖基准耗时（仍受负载因子作用）；
    CERES_INFLIGHT_LOAD_BETA / CERES_INFLIGHT_BATCH_CAP 可调负载模型。
    """

    def __init__(self, alpha=0.3):
        self._lock = threading.Lock()
        self._ema = {}
        self._n = {}
        try:
            self.alpha = float(os.environ.get("CERES_INFLIGHT_EMA_ALPHA", alpha))
        except (TypeError, ValueError):
            self.alpha = float(alpha)
        try:
            self.beta = float(os.environ.get("CERES_INFLIGHT_LOAD_BETA", "2.0"))
        except (TypeError, ValueError):
            self.beta = 2.0
        try:
            self.cap = max(1.0, float(os.environ.get("CERES_INFLIGHT_BATCH_CAP", "32")))
        except (TypeError, ValueError):
            self.cap = 32.0

    def load_factor(self, active):
        try:
            a = float(active or 0.0)
        except (TypeError, ValueError):
            a = 0.0
        if self.beta <= 0.0:
            return 1.0
        return 1.0 + self.beta * max(0.0, a - 1.0) / self.cap

    def base(self, kind):
        k = str(kind or "solve")
        env = os.environ.get("CERES_INFLIGHT_EST_" + k.upper())
        if env:
            try:
                return max(1e-6, float(env))
            except (TypeError, ValueError):
                pass
        with self._lock:
            v = self._ema.get(k)
        if v is not None:
            return v
        return float(_DEFAULT_DUR.get(k, 0.5))

    def estimate(self, kind, active=None):
        """当前并发 active 下的预计服务时长；active=None 时按单请求估计。"""
        if active is None:
            try:
                active = ACTIVE.count()
            except Exception:
                active = 0
        return max(1e-6, self.base(kind) * self.load_factor(active))

    def observe(self, kind, dt, active=None):
        try:
            dt = float(dt)
        except (TypeError, ValueError):
            return
        if not (dt > 0.0):
            return
        k = str(kind or "solve")
        if active is None:
            try:
                active = ACTIVE.count()
            except Exception:
                active = 1
        sample = dt / max(1e-9, self.load_factor(active))
        with self._lock:
            old = self._ema.get(k)
            self._ema[k] = sample if old is None else (1.0 - self.alpha) * old + self.alpha * sample
            self._n[k] = self._n.get(k, 0) + 1

    def snapshot(self):
        with self._lock:
            return {"base_ema": {k: round(v, 4) for k, v in self._ema.items()}, "n": dict(self._n),
                    "beta": self.beta, "cap": self.cap}


ESTIMATOR = StepDurationEstimator()


def estimate_remaining(est_dur, elapsed):
    """估计 leader 还需多久。

    * 未超过预期：按 est_dur - elapsed；
    * 已超期（elapsed >= est_dur）：视为慢实例/排队，剩余按已运行时间保守估计，
      让后续到达的 follower 倾向立即重算而不是继续等。
    """
    est = float(max(1e-6, est_dur))
    el = float(max(0.0, elapsed))
    if el < est:
        return max(0.0, est - el)
    return el


def compute_wait_budget(steps, done, sid, est_kind_fn):
    """计算 sid 的等待预算（秒）。

    记 R=本步骤重算估计耗时，D=sid 下游关键路径（不含自身），
    M=其余未完成且不依赖 sid 的分支的最长路径（从当前就绪/待执行状态起算）。
    若立即重算，经过 sid 的路径耗时 R+D；等待 W 后总耗时 W+D。
    等待不超过预算 B = R + slack（slack = max(0, M - (R+D))）时，
    预测的工作流完成时间不超过“立即重算”的完成时间；超出则重算。

    返回 (budget, slack, through_path, other_path)。
    """
    if sid not in steps:
        return float(est_kind_fn(sid)), 0.0, 0.0, 0.0
    memo = {}

    def cp(x):
        if x in memo:
            return memo[x]
        succ = []
        for y, ysp in steps.items():
            if y in done or y == x:
                continue
            if x in (ysp.get("deps") or []):
                succ.append(y)
        own = float(max(0.0, est_kind_fn(x)))
        val = own + (max(cp(y) for y in succ) if succ else 0.0)
        memo[x] = val
        return val

    through = cp(sid)
    # descendants of sid
    desc = set()
    stack = [sid]
    while stack:
        cur = stack.pop()
        for y, ysp in steps.items():
            if y in done or y in desc or y == sid:
                continue
            if cur in (ysp.get("deps") or []):
                desc.add(y)
                stack.append(y)
    others = [x for x in steps if x not in done and x != sid and x not in desc]
    other = max([cp(x) for x in others]) if others else 0.0
    R = float(max(0.0, est_kind_fn(sid)))
    downstream = max(0.0, through - R)
    slack = max(0.0, other - (R + downstream))
    budget = max(R, R + slack)  # = R + slack
    return budget, slack, through, other


def decide_wait(remaining_est, recompute_est, slack):
    """等待/重算决策；返回 (should_wait, reason, budget)。"""
    R = float(max(1e-6, recompute_est))
    W = float(max(0.0, remaining_est))
    S = float(max(0.0, slack))
    budget = R + S
    if W <= R + 1e-9:
        return True, "faster_or_equal", budget
    if W <= budget + 1e-9:
        return True, "slack_absorbs", budget
    return False, "recompute_over_budget", budget


def reset_estimator_for_tests():
    global ESTIMATOR
    ESTIMATOR = StepDurationEstimator()
    return ESTIMATOR


__all__ = [
    "InFlightTable", "INFLIGHT", "ActiveCallTracker", "ACTIVE", "REQUESTS",
    "StepDurationEstimator", "ESTIMATOR",
    "estimate_remaining", "compute_wait_budget", "decide_wait",
]
