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


def _model_fp():
    """G4/L1：模型版本指纹 = 权重路径 basename + mtime。

    同一路径换权重、或换模型，指纹都会变 ⇒ 旧缓存自然失效。
    只 stat 一次（模块导入时），不进入请求热路径。
    """
    p = os.environ.get("CERES_MODEL", "") or ""
    try:
        return "%s@%d" % (os.path.basename(p), int(os.stat(p).st_mtime))
    except Exception:                      # noqa: BLE001
        return (os.path.basename(p) or "unknown") + "@0"


_MODEL_FP = _model_fp()

# 提前退出触发条件埋点（只读计数，用于定位"为什么没有触发提前退出"）
_EARLY_EXIT_TRIGGERS = {"see2": 0, "all_solve": 0, "same_dep": 0, "dup_ev": 0,
             "branch": 0, "gate_pass": 0}

# ---- P0-4：开销计时（毫秒）----
_LTS_EVICT = [0]   # 修复：原 self.stats 在闭包里不存在
_COST = {"key": [], "get": []}


def _cost_pct(vals):
    if not vals:
        return (0.0, 0.0)
    v = sorted(vals)
    n = len(v)
    return (v[min(n - 1, int(0.5 * n))], v[min(n - 1, int(0.99 * n))])



from workflow.answers import *

# VIZ：运行时可观测（默认关闭；CERES_VIZ=1 才写事件，且任何异常都被吞掉）
try:
    from viz import emitter as _viz
    if _viz.enabled():
        _viz.reset()
except Exception:  # noqa: BLE001
    _viz = None

from workflow.structure import *

from memory.store import *

from decide.gate import *

from transport.client import *

from dispatch.signature import *

def are_steps_equivalent(steps, a, b):
    """两个步骤是否是"同一子问题的重复"：kind 相同，且 reuse_key 相同或 suffix 相同。"""
    A, B = steps.get(a) or {}, steps.get(b) or {}
    if (A.get("kind") or "") != (B.get("kind") or ""):
        return False
    ra, rb = (A.get("reuse_key") or ""), (B.get("reuse_key") or "")
    if ra and rb:
        return str(ra) == str(rb)
    sa, sb = (A.get("suffix") or ""), (B.get("suffix") or "")
    return bool(sa) and sa == sb


def find_redundant_siblings(steps, ready, sid0):
    """并行分支：只返回与 sid0 等价的兄弟（这些才可以跳过）。"""
    return [x for x in ready if x != sid0 and are_steps_equivalent(steps, x, sid0)]


def can_exit_workflow(steps, sid0, done):
    """单步分支：仅当剩余步全部是"等价兄弟"（且不引入新依赖）时才允许整图提前交付。"""
    rem = [s for s in steps if s not in done and s != sid0]
    if not rem:
        return True
    done2 = set(done) | {sid0}
    for s in rem:
        if not set(steps[s].get("deps") or []) <= done2:
            return False
        if not are_steps_equivalent(steps, s, sid0):
            return False
    return True


def validate_workflow(r):
    """检查工作流图：重复 sid、缺失依赖、环。返回错误列表（空表示合法）。"""
    errs = []
    steps = {x.get("sid"): x for x in (r.get("steps") or [])}
    if len(steps) != len(r.get("steps") or []):
        errs.append("duplicate sid")
    for sid, sp in steps.items():
        for d in (sp.get("deps") or []):
            if d not in steps:
                errs.append("missing dep %s->%s" % (sid, d))
    indeg = {sid: len([d for d in (sp.get("deps") or []) if d in steps])
             for sid, sp in steps.items()}
    ready = [sid for sid, v in indeg.items() if v == 0]
    seen = 0
    while ready:
        s0 = ready.pop()
        seen += 1
        for sid, sp in steps.items():
            if s0 in (sp.get("deps") or []):
                indeg[sid] -= 1
                if indeg[sid] == 0:
                    ready.append(sid)
    if seen != len(steps):
        errs.append("cycle")
    return errs


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", required=True)
    ap.add_argument("--count", type=int, default=50)
    ap.add_argument("--rate", type=float, default=4.0)
    ap.add_argument("--mode", default="direct", choices=["direct", "ab", "wf"])
    ap.add_argument("--balancer", default="http://127.0.0.1:8080")
    ap.add_argument("--orchestrator", default="http://127.0.0.1:8081")
    ap.add_argument("--max-tokens", type=int, default=256)
    ap.add_argument("--out", default="runs/msg_data.json")
    ap.add_argument("--warmup", type=int, default=0)
    ap.add_argument("--concurrency", type=int, default=1,
                    help="并发数；>1 时按速率发车、异步等待")
    ap.add_argument("--trace", default="",
                    help="trace CSV（含 TIMESTAMP 列）：按其中的到达时间回放，忽略 --rate")
    a = ap.parse_args()


    rows = []
    with open(a.dataset, encoding="utf-8") as fh:
        for line in fh:
            if line.strip():
                rows.append(json.loads(line))
    if len(rows) < a.count:
        print("[engine] ERROR: dataset rows (%d) < requested count (%d); "
              "trace/dataset 长度不匹配，拒绝静默截断" % (len(rows), a.count), flush=True)
        sys.exit(2)
    rows = rows[: a.count]

    os.makedirs(os.path.dirname(a.out) or ".", exist_ok=True)
    interval = 1.0 / max(1e-6, a.rate)
    results = []
    _WHOLE_CACHE = {}      # 整题精确缓存：question -> pred（B 组基线）
    _RUN_ID = os.environ.get("CERES_RUN_ID") or time.strftime("%Y%m%d-%H%M%S")

    def _stamp(r, idx, target):
        """记录计划到达 / 实际提交 / 唯一 request_id。"""
        r["_plan_at"] = target
        r["_submit_at"] = time.time()
        r["_rid"] = "%s-%04d" % (_RUN_ID, idx)

    def _use_orch(qid: str) -> bool:
        """选择性路由：只有一部分题走编排。

        早前那套 DyFlow 的增益来自"路由一部分题去多步、其余直连"，而不是把全部题都塞进编排。
        这里用稳定的 qid 哈希做比例路由，保证同一题在同一 frac 下走同一条路，可复现。
        """
        if a.mode == "orchestrator":
            return True
        if a.mode != "mix":
            return False
        frac = float(os.environ.get("CERES_ROUTE_FRAC", "0.5"))
        h = int(hashlib.md5(qid.encode()).hexdigest()[:8], 16) % 1000
        return (h / 1000.0) < frac

    results_hits = [0]
    early_skips = [0]
    # plan 的 stop 生效率（可观测：若 <90% 说明依赖格式不稳）
    _plan_stop_stat = {"n": 0, "stopped": 0, "tok_sum": 0}

    agree_obs = {"n": 0, "same": 0, "diff": 0}

    def run_workflow(r, warm=False):
        """按 DAG 执行一个工作流任务；每一步的签名带上剩余步数 r、并行分支数 b、复用标记 u。

        结构由调用方（数据集里的 DAG）直接给出，工作流执行器只做"翻译"，不额外调用模型。
        """
        _verr = validate_workflow(r)
        if _verr:
            raise ValueError("invalid workflow graph: " + "; ".join(_verr))
        _whole_key = None
        if os.environ.get("CERES_WHOLE_CACHE", "0") == "1" and not warm:
            _whole_key = hashlib.sha1(str(r.get("question", "")).encode()).hexdigest()
            with lock:
                _wh = _WHOLE_CACHE.get(_whole_key)
            if _wh is not None:
                _wh_correct = correct(_wh, r.get("answer"))
                with lock:
                    results.append({
                        "qid": str(r.get("tid") or r.get("qid")), "gold": r.get("answer"),
                        "pred": _wh, "correct": _wh_correct, "ok": True,
                        "duration": 0.0, "calls": 0, "cache_hit": 0, "whole_hit": 1,
                        "request_id": str(r.get("_rid") or ""),
                        "steps_logical": len(r.get("steps") or []),
                        "model_attempt": 0, "model_ok": 0, "model_fail": 0,
                        "e2e_ms": round(1000.0 * (time.time() - float(r.get("_plan_at") or time.time())), 1),
                        "queue_ms": 0.0, "submit_lag_ms": 0.0,
                        "url": "", "shape": r.get("shape"), "n_steps": r.get("n_steps")})
                if _viz is not None and _viz.enabled():
                    try:
                        _viz.request_end(str(r.get("tid") or r.get("qid")), 0, 0.0, 0, _wh, True, {})
                    except Exception:
                        pass
                return
        try:
            import transport.client as _tc
            _att0 = dict(_tc._CALL_STAT)
        except Exception:                      # noqa: BLE001
            _tc, _att0 = None, {"attempt": 0, "ok": 0, "fail": 0}
        steps = {x["sid"]: x for x in r["steps"]}
        order_sids = [x["sid"] for x in r["steps"]]
        if _viz is not None and _viz.enabled():
            try:
                _viz.request(str(r.get("tid") or r.get("qid")),
                             [(x["sid"], x.get("kind"), x.get("deps") or []) for x in r["steps"]])
            except Exception:
                pass
        outs, done = {}, set()
        _hits_local = [0]   # 本请求的命中计数（局部，避免并发污染）      # 本请求开始时的命中计数（用于逐请求复用率）

        # SKIP_PLAN：跳过 plan 类步骤（结构性优化，见拆解文档 §172）。
        #
        # 依据：`CERES_WF_PLAN_INJECT=0`（默认）时，plan 步骤的输出**完全不被使用**：
        #   · 下游 prompt 的 _deps 显式过滤掉 kind=="plan"（第 390-393 行）
        #   · 最终答案只取 order_sids[-1]（plan 从不是最后一个）
        # 所以 s2a 的 prompt == base_q + suffix，与"没有 s1"时逐字节相同。
        #
        # 也就是说 plan 步骤是一次**纯开销**的 LLM 调用。
        #
        # 实测（wf200 结构）：所有多步请求都以 plan 开头且 plan 数恰为 1
        #   2 步 (plan,solve)                      : 2 往返 -> 1  (-50%)
        #   4 步 (plan,solve,solve,combine)        : 3 往返 -> 2  (-33%)
        #   7 步 (plan,solve x3,vote,verify,refine): 4 往返 -> 3  (-25%)
        # 加权（80x1+60x2+60x3=380 -> 80+60+120=260）：总往返 -31.6%
        #
        # 由于 prompt 不变，**准确率不应变化**（待 GPU 验证）。
        if os.environ.get("CERES_WF_SKIP_PLAN", "0") == "1":
            for _sid in order_sids:
                if steps[_sid].get("kind") == "plan":
                    outs[_sid] = ""      # 空输出；下游 _deps 本来就会过滤它
                    done.add(_sid)
        # 记录每一步的排队/生成时间，便于事后算"纯服务时间"（排序准确率评估要用）
        _meta_by_sid = {}
        t_start = time.time()
        calls = 0
        _mt = int(os.environ.get("MAX_TOKENS", "128"))
        base_q = r["question"]
        if os.environ.get("CERES_Q_WRAP", "list") == "list":
            base_q = f"['{base_q}']"
        if task_type_or(r) == "gsm8k":
            base_q = ("You are a math expert. Solve the problem step by step.\n"
                      "Keep each step to one short line. Do not restate the question.\n"
                      f"\nQuestion: {base_q}")

        # DYNAMIC_PLAN：让 plan 的输出决定图结构（层次 2，§183）
        #
        # 与 SKIP_PLAN 互斥且优先级更高：dynamic 模式下必须真的执行 plan，
        # 因为它的输出就是后续步骤的规格说明。
        #
        # 流程：
        #   1. 先单独执行 plan 步骤，要求它输出 JSON 子问题列表
        #   2. 解析成功且 1<=N<=4 -> 用 N 个 solve + 1 个 combine 替换原 DAG
        #   3. 解析失败 / N 越界 -> 回退到数据集的静态 DAG（保证不会崩）
        # PLAN_DEFAULT_BASIC：默认改为 basic —— 与设计文档一致（用数据集预定义的静态 DAG）。
        # 要启用动态重写必须显式 CERES_WF_PLAN_MODE=dynamic（它会重写 DAG 并丢掉 reuse_key）。
        _dyn = os.environ.get("CERES_WF_PLAN_MODE", "basic") == "dynamic"
        # 重规划只在"关键路径够长"时才值得（实测 60 题，同模型，按数据集结构分组）：
        #   n_steps=1 (cp=1): 准确率 -4.2pp，延迟 +0.14s  -> 不值得
        #   n_steps=2 (cp=2): 准确率 +0.0pp，延迟 +4.75s  -> 完全不值得
        #   n_steps=4 (cp=3): 准确率 +27.8pp，延迟 +1.88s -> 值得
        # 门槛用"关键路径长度"（DAG 结构信号，也是 P4 的共享状态），
        # 不是题目难度阈值：路径越长，结构重排的空间越大。
        _dyn_min_cp = int(os.environ.get("CERES_DYN_MIN_CP", "3"))
        if _dyn:
            _cp_now = 0
            try:
                _cp_now = int(_critical_path_remaining(steps, frozenset()))
            except Exception:                       # noqa: BLE001
                _cp_now = len(steps)
            if _cp_now < _dyn_min_cp:
                _dyn = False
                print(f"[dynamic-plan] skip (cp={_cp_now} < {_dyn_min_cp}, "
                      f"structure too shallow to benefit)", flush=True)

        if _dyn:
            _plan_sid = next((x for x in order_sids
                              if steps[x].get("kind") == "plan"), None)
            if _plan_sid is not None:
                _pp = base_q + plan_suffix_for("plan", "")
                # plan 输出 JSON。先用较小预算（多数够用，延迟低），
                # 解析失败再用大预算重试一次（保证不因截断丢结构）。
                _plan_mt = int(os.environ.get("CERES_PLAN_MAX_TOKENS", "192"))
                _plan_mt2 = int(os.environ.get("CERES_PLAN_MAX_TOKENS_RETRY", "512"))
                _ptxt, _pdt, _pmeta = ask_direct(a.balancer, _pp,
                                                 _plan_mt,
                                                 "s=1|b=1|m=0")
                _spec = _extract_json_obj(_ptxt)
                if _spec is None and _plan_mt2 > _plan_mt:
                    _ptxt2, _pdt2, _pmeta2 = ask_direct(a.balancer, _pp,
                                                        _plan_mt2,
                                                        "s=1|b=1|m=0")
                    _spec2 = _extract_json_obj(_ptxt2)
                    if _spec2 is not None:
                        _ptxt, _pdt, _pmeta = _ptxt2, _pdt2, _pmeta2
                        _spec = _spec2
                        print("[dynamic-plan] retry with %d tokens -> ok" % _plan_mt2,
                              flush=True)
                # 自适应分解深度（§185）：按题目难度校准子问题数量，
                # 而不是接受模型给什么就是什么。模型自报 difficulty 与
                # 题目内在复杂度取较小者（更保守），防止简单题被拆成 4 个。
                _subs, _lvl, _trimmed = ([], 0, False)
                if _spec:
                    _subs, _lvl, _trimmed = _calibrate_subs(
                        _spec, r.get("question") or "")
                if _subs:
                    _ns = {_plan_sid: steps[_plan_sid]}
                    _no = [_plan_sid]
                    for _i, _sub in enumerate(_subs):
                        _sid = "d%d" % _i
                        _ns[_sid] = {
                            "sid": _sid, "kind": "solve", "deps": [_plan_sid],
                            "suffix": ("\n\nSolve this subproblem step by step: "
                                       + _sub
                                       + "\nEnd with 'Final answer: <number>'.\nSolution:"),
                        }
                        _no.append(_sid)
                    if len(_subs) > 1:
                        _comb = _spec.get("combine") or "Combine the sub-answers above."
                        _ns["dc"] = {
                            "sid": "dc", "kind": "combine",
                            "deps": ["d%d" % i for i in range(len(_subs))],
                            "suffix": ("\n\n" + _comb
                                       + "\nEnd with 'Final answer: <number>'.\n"),
                        }
                        _no.append("dc")
                    steps, order_sids = _ns, _no
                    outs[_plan_sid] = _ptxt
                    done.add(_plan_sid)
                    calls += 1
                    _meta_by_sid[_plan_sid] = _pmeta or {}
                    _lvl_name = ("easy", "medium", "hard")[_lvl]
                    _orig_n = len(_spec.get("subproblems") or [])
                    print(f"[dynamic-plan] level={_lvl_name} n={len(_subs)}"
                          + (f" (trimmed from {_orig_n})" if _trimmed else "")
                          + f" -> {len(steps)} steps", flush=True)
                else:
                    print(f"[dynamic-plan] parse failed, fallback to static DAG "
                          f"(got {str(_ptxt)[:60]!r})", flush=True)
        _early_exit_result = None
        while len(done) < len(steps):
            ready = [sid for sid in order_sids
                     if sid not in done and all(d in done for d in steps[sid]["deps"])]
            if not ready:
                break
            remaining = len(steps) - len(done)
            # P4 遗留修正：b 用**层宽**（结构属性）而不是 len(ready)
            # （后者随执行进度跳变，不是稳定的并行度信号）
            nbranch = _max_width_remaining(steps, done)
            _early_exit_mode = _get_early_exit_mode()

            def do(sid):
                sp = steps[sid]
                if _viz is not None and _viz.enabled():
                    try:
                        _viz.step_start(str(r.get("tid") or r.get("qid")), sid, sp.get("kind"))
                    except Exception:
                        pass
                # 聚合步骤：用确定性投票代替一次 LLM 调用（可复现、无损）
                # 记录子答案一致性（供分析是否需要冗余分支检测/裁决）
                if sp.get("kind") in ("vote", "combine") and len(sp["deps"]) >= 2:
                    _ans_probe = [extract_answer(outs.get(d, "")) for d in sp["deps"]]
                    _ans_probe = [a for a in _ans_probe if a]
                    if len(_ans_probe) >= 2:
                        with lock:
                            agree_obs["n"] += 1
                            if len(set(_ans_probe)) == 1:
                                agree_obs["same"] += 1
                            else:
                                agree_obs["diff"] += 1

                if sp.get("kind") == "vote" and len(sp["deps"]) >= 2 \
                        and os.environ.get("CERES_WF_EARLY", "1") == "1":
                    _ans = [extract_answer(outs.get(d, "")) for d in sp["deps"]]
                    _ans = [a for a in _ans if a]
                    if len(_ans) >= 2 and len(set(_ans)) == 1:
                        with lock:
                            early_skips[0] += 1
                        return sid, f"Final answer: {_ans[0]}"
                if sp.get("kind") == "vote" and \
                        os.environ.get("CERES_WF_VOTE", "0") == "1" and len(sp["deps"]) >= 2:
                    cand = []
                    for d in sp["deps"]:
                        v = extract_answer(outs.get(d, ""))
                        if v:
                            cand.append(v)
                    if cand:
                        from collections import Counter as _C
                        top = _C(cand).most_common()
                        return sid, f"Final answer: {top[0][0]}"
                # A1：plan 类步骤的输出不注入解题提示（实测注入会拉低准确率）
                _deps = [d for d in sp["deps"]
                         if not (steps[d].get("kind") == "plan"
                                 and os.environ.get("CERES_WF_PLAN_INJECT", "0") != "1")]
                ctx = "\n\n".join(f"[{d}] {outs[d]}" for d in _deps)
                # plan 步骤的 suffix 由 CERES_WF_PLAN_MODE 决定（§183）：
                #   basic   -> 原始（一行、禁数字）
                #   rich    -> 允许数字、要求中间值
                #   dynamic -> 要求输出 JSON 子问题（供动态建图用）
                # DYN_SKIPPED：dynamic 被 cp 门槛跳过时，plan 必须回退到 basic suffix。
                # 否则 plan 仍被要求输出长 JSON（白生成 + prompt 变长），
                # 实测让 cp=2 的请求单次生成慢 23%、延迟 +0.39s。
                if sp.get("kind") == "plan" and not _dyn:
                    _sfx = _PLAN_SUFFIX["basic"]
                else:
                    _sfx = plan_suffix_for(sp.get("kind"), sp.get("suffix") or "")
                # OWN_PROMPT_F2 (P3/F2)：子问题必须**自包含**才能在跨题之间复用。
                #
                # 原来 prompt 恒为  base_q + ctx + suffix，而 base_q 是**整道题**。
                # 于是"同一个子问题"在不同题目里的 prompt 并不相同 => 按子问题文本缓存
                # 必然返回在别的语境下算出的答案（E8 实测 acc −14.6pp）。
                #
                # 现在：若 step 自带 own_prompt，就**只用它**（自包含、与整题无关），
                # 这样"文本相同 ⇒ prompt 相同 ⇒ 答案可安全复用"成立。
                _own = sp.get("own_prompt")
                if _own:
                    prompt = str(_own)
                else:
                    prompt = base_q + ("\n\n" + ctx if ctx else "") + _sfx
                if os.environ.get("CERES_SCHED", "srpt") == "fcfs":
                    # 对照组：抹掉结构信息，调度退化为先来先服务
                    sig = _sps_sig_uniform()
                else:
                    # w= 预估总 token 数（工作量维度，§169）。
                    # 现有 s= 只有 1/2/4/7 几档，在异构多应用负载里
                    # 同步数但 token 差 10 倍的请求会得到相同优先级，
                    # 排序退化为 FCFS（仿真：p90 差 40~54%）。
                    # w = 剩余步数 × 每步预算，是服务时间的良好代理
                    # （仿真中与 oracle 结果完全一致）。
                    _w_est = int(remaining) * int(_mt)
                    # P4：s= / r= 用**关键路径**而不是总步数。
                    # 并行分支的墙钟时间由最长链决定；总步数会高估。
                    # w= 仍用总 token（总计算量），两者回答不同问题。
                    _cp = _critical_path_remaining(steps, done)
                    _cp = _cp if _cp > 0 else 1
                    # LAS_ATTAINED (R56)：a= 表示本请求**已完成**的步数。
                    # 队列里每个步骤是独立条目，balancer 不知道它属于哪个 workflow、
                    # 已经做过几步 —— 所以必须由前端显式告知，才能实现
                    # Least Attained Service（按"已获得的服务量"排序，饥饿自由）。
                    sig = _sps_sig(critical_path=_cp, branches=nbranch,
                                   attained=len(done), budget=_w_est,
                                   has_key=bool(sp.get("reuse_key")),
                                   key=sp.get("reuse_key"),
                                   tid=r.get("tid", ""))
                # LTS 缓存键：prompt=旧行为；struct=结构化键（同题不同格式/空白也能命中）
                # STEP_KEY_T1 (P3/T1)：如果这一步带了 reuse_key，就用它当缓存键。
                #
                # 原来的缓存键由 **整题文本**（question=base_q）参与构造，
                # 所以两道不同的题即使共享同一个子步骤，键也必然不同 => 跨题复用率恒为 0。
                # 这正是 R57 查到的 `reuse_key = plan:<qid>` 那个机械缺陷的同源问题。
                #
                # 现在：step 的 reuse_key 由上游（DyFlow/数据集）给出，且按 T3 第②层
                # 用"子问题文本哈希"而不是结果值构造 => 文本相同才命中，天然安全。
                # 只在显式开启时使用（CERES_STEP_KEY=1），验证通过后再进主路径。
                # STEP_KEY_LEAF_ONLY (P3/T3 第②层)：**只有叶子步骤**（无 deps）才能用
                # reuse_key 当缓存键。
                #
                # 反例（E8 实测）：knob 数据集的 combine 步 reuse_key 是常量 `combine:sum2`，
                # 与题目无关 => 第一题的合并答案被返回给所有题 => 命中 151 次、
                # 准确率从 58.3% 崩到 23.3%。
                #
                # 原则：叶子步骤的答案**只依赖它自己的文本** => 按文本哈希缓存是安全的；
                # 非叶子步骤的答案依赖**输入值** => 必须把 deps 的答案也放进键（或干脆不缓存）。
                # 这里采用后者（不缓存），因为它天然安全且不需要额外指纹。
                # P3 已通过预注册判据（knob40：均值 −14.0%、acc +0.0pp、3 次重复，
                # 对照 knob0 只有 −1.6%）=> 按原则②进主路径，默认开启。
                # CERES_STEP_KEY=0 为明确命名的消融/复现路径。
                _is_leaf = not (sp.get("deps") or [])
                # WF_SKEY_RUNTIME：系统自己产键（不依赖数据集是否填了 reuse_key）
                #
                # SKEY_DEFAULT_ON（R87）：默认值由 "0" 改为 "1"。
                #   E14 已用 3 次重复验证"运行时产键 ≡ 离线产键"
                #   （命中 84 vs 84、token +0.9%、acc 相同），故提升为主路径。
                #   语义：**数据集给了键就用数据集的；没给就由系统从 own_prompt 补算**。
                #   因此对已有的 A/B/D/E（wf200 的 plan:<qid> 键、knob 的显式键）是 no-op，
                #   只对"有 own_prompt 但没给键"的数据集起作用（如 knob40_nokey）。
                #
                # ⚠️ 与 Preble 改造（目标 A1/A2）的冲突点，务必注意：
                #   A1 会给所有子问题加统一的 SHARED_PREAMBLE，而这里哈希的是
                #   **整个 own_prompt**。若 preamble 写进 own_prompt 后再产键，
                #   键就会**包含 preamble** ⇒ 一旦调整 preamble，全部键失效（缓存雪崩）。
                #   因此 A1 落地时必须改为"只哈希子问题本体"（例如给 step 增加
                #   `skey_body` 字段，或在此处剥掉 preamble 前缀）。见目标 A2。
                if (os.environ.get("CERES_WF_SKEY", "1") == "1"
                        and _is_leaf and not sp.get("reuse_key")
                        and sp.get("own_prompt")):
                    _body = sp.get("skey_body")
                    sp["reuse_key"] = _skey_normalize(
                        _body if _body else sp["own_prompt"])
                    # L1_STRICT：标记"键由 prompt 派生"（等价性由构造保证）
                    sp["_skey_auto"] = True
                # L1_STRICT（④）：先把"这一步实际会用的生成预算"确定下来，
                # 好把它与模型版本一起写进缓存键——否则同 reuse_key 但预算不同会误命中。
                _bud = _mt
                _kind = sp.get("kind")
                if os.environ.get("CERES_WF_BUDGET", "1") == "1":
                    if _kind in ("plan", "vote", "combine"):
                        _bud = min(_mt, 64)
                _cfg_fp = "|cfg:%s|%d|%s" % (_MODEL_FP, _bud,
                                             "plan-stop" if _kind == "plan" else "gen")
                _step_key = (sp.get("reuse_key")
                             if (os.environ.get("CERES_STEP_KEY", "1") == "1" and _is_leaf)
                             else None)
                _t_key0 = time.perf_counter()
                if _step_key:
                    _ckey = "step:" + str(_step_key) + _cfg_fp
                    # L1_STRICT：**数据集自带**的 reuse_key 并不能保证"同一个有效 prompt"
                    # （反例：knob 的 combine 常量键 combine:sum2 被不同题共用）。
                    # 因此这类键必须再带上有效 prompt 指纹；自动键由构造保证等价，不加。
                    if not sp.get("_skey_auto"):
                        _ckey += "|p:" + hashlib.sha1(
                            str(prompt).encode("utf-8", "ignore")).hexdigest()[:12]
                elif os.environ.get("CERES_CACHE_KEY", "struct") == "struct":
                    _ckey = make_key("struct", prompt=prompt, question=base_q,
                                     expert=r.get("expert", ""), fmt=r.get("fmt", ""),
                                     kind=sp.get("kind", ""), step_id=sid,
                                     dep_answers=[outs.get(d, "") for d in sp.get("deps", [])]) + _cfg_fp
                else:
                    _ckey = prompt + _cfg_fp
                _COST["key"].append((time.perf_counter() - _t_key0) * 1000.0)
                if os.environ.get("CERES_WF_CACHE", "1") == "1":
                    _t_get0 = time.perf_counter()
                    hit = _WF_CACHE.get(_ckey)
                    _COST["get"].append((time.perf_counter() - _t_get0) * 1000.0)
                    if hit is not None:
                        with lock:
                            results_hits[0] += 1
                            _hits_local[0] += 1
                        return sid, hit
                # ---- M4：计划级复用（只作用于 plan 步骤）----
                _pkey = None
                # PLAN_CACHE 默认关（2026-11-30 实测）：plan 按结构跨题复用后，
                # _plan_guard 拦不住（数字重叠时通过），导致多步请求
                # 用错 plan、准确率腰斩（61.5% -> 31.0%，n4: 36/60 -> 5/60）。
                # 延迟收益（p90 -38%）是这个错误复用的假象。
                if _kind == "plan" and os.environ.get("CERES_PLAN_CACHE", "0") == "1":
                    _pkey = _plan_key(r, steps, sp)
                    # PLAN_MULTI：多版本计划缓存（结构性改进，见拆解文档 §162）
                    #
                    # 原来的缓存是"一个 skeleton 只存一个 plan"，命中后若 _plan_guard
                    # 发现它引用了本题没有的数字，就只能 fallback 重新生成。
                    # 实测 fallback 占 23%（hit=79 miss=41 fallback=35）。
                    #
                    # 单版本缓存的问题：plan 是对"这类题"的通用描述，不同题的数字不同，
                    # 一个 plan 不可能适配所有题。多版本缓存保留若干个不同的 plan，
                    # 命中时选一个 guard 通过的，从而把 fallback 转成 hit。
                    _cands = _PLAN_CACHE.get(_pkey)
                    if _cands is not None:
                        if isinstance(_cands, str):       # 兼容旧的单版本数据
                            _cands = [_cands]
                            _PLAN_CACHE[_pkey] = _cands
                            _lts_enforce_capacity()      # P6：超限按净收益淘汰
                        for _c in _cands:
                            _ok, _extra = _plan_guard(_c, base_q)
                            # 价值感知统计（187）：记录尝试与采用
                            _h = _vh(_c)
                            with lock:
                                _PLAN_TRY[_h] = _PLAN_TRY.get(_h, 0) + 1
                                if _ok:
                                    _PLAN_USE[_h] = _PLAN_USE.get(_h, 0) + 1
                            if _ok:
                                with lock:
                                    _plan_stats["hit"] += 1
                                    results_hits[0] += 1
                                    _hits_local[0] += 1
                                return sid, _c
                        with lock:
                            _plan_stats["fallback"] += 1
                # dynamic 拆出的子问题比原题简单，_mt(128) 常过剩。
                # 收窄预算以降低单次生成时间（实测 dynamic 的 gen 比 basic 多 27%）。
                if _dyn and str(sp.get("sid", "")).startswith(("d", "dc")):
                    try:
                        _bud = min(_bud, int(os.environ.get("CERES_DYN_SOLVE_TOKENS",
                                                           "128")))
                    except Exception:               # noqa: BLE001
                        pass
                # plan 步骤只要"一句话的方法"：用 stop 截断。
                # 实测（R18）：不加 stop 时 LLM 输出完整解题（192 tokens 打满），
                # 加 stop 后只有 10 tokens（' Convert minutes to hours, multiply...'）。
                # 端到端：延迟 -15%，注入从有害(-4pp)变无害。
                # AGENT_NAME_PASS (P7/D1)：把 step 的 kind 作为 agent_name 传给 /generate。
                # 真基线的 PRIORITY_TABLE / PREDICT_TIME_TABLE 都是按 agent_name 索引的，
                # 不传就无法复现它的调度语义。
                _agent = str(sp.get("kind") or "solve")
                if sp.get("kind") == "plan":
                    txt, _dt, _meta = ask_direct(a.balancer, prompt, _bud, sig,
                                                 stop=["\n\n"], agent=_agent)
                    with lock:
                        _LLM_STAT["calls"] += 1
                        _LLM_STAT["ctok"] += int((_meta or {}).get("completion_tokens") or 0)
                    # PLAN_STOP_OBSERVED：记录 stop 是否真的生效
                    with lock:
                        _plan_stop_stat["n"] += 1
                        if (_meta or {}).get("finish_reason") == "stop":
                            _plan_stop_stat["stopped"] += 1
                        _tk = (_meta or {}).get("completion_tokens")
                        if _tk is not None:
                            _plan_stop_stat["tok_sum"] += int(_tk)
                else:
                    txt, _dt, _meta = ask_direct(a.balancer, prompt, _bud, sig,
                                                 agent=_agent)
                    with lock:
                        _LLM_STAT["calls"] += 1
                        _LLM_STAT["ctok"] += int((_meta or {}).get("completion_tokens") or 0)
                _lts_note_service(_dt)     # P6：记录实测耗时，供 LTS 估值
                with lock:
                    _meta_by_sid[sid] = _meta or {}
                if _viz is not None and _viz.enabled():
                    try:
                        _viz.dispatch(str(r.get("tid") or r.get("qid")), sid,
                                      (_meta or {}).get("url"),
                                      _dt or 0, (_meta or {}).get("completion_tokens") or 0)
                    except Exception:
                        pass
                if _pkey is not None and txt:
                    _MAXV = int(os.environ.get("CERES_PLAN_VERSIONS", "4"))
                    _lst = _PLAN_CACHE.get(_pkey)
                    if _lst is None:
                        _lst = []
                        _PLAN_CACHE[_pkey] = _lst
                        _lts_enforce_capacity()      # P6：超限按净收益淘汰
                    elif isinstance(_lst, str):
                        _lst = [_lst]
                        _PLAN_CACHE[_pkey] = _lst
                        _lts_enforce_capacity()      # P6：超限按净收益淘汰
                    if txt not in _lst:
                        _lst.append(txt)
                        if len(_lst) > _MAXV:
                            # 价值感知淘汰（187）：删"价值最低"的版本，
                            # 而不是最旧的。价值 = Laplace 平滑后的采用率。
                            # 若目标版本的价值显著更低（< half of 最低保留者），
                            # 连新版本也不收（避免把高价值版本挤掉）。
                            _vals = [(_plan_value(_vh(x)), i, x) for i, x in enumerate(_lst)]
                            _vals.sort()
                            _worst_v, _worst_i, _worst_txt = _vals[0]
                            if _worst_txt == txt:
                                _lst.pop(_worst_i)
                            else:
                                _lst.pop(_worst_i)
                                _LTS_EVICT[0] = _LTS_EVICT[0] + 1
                    with lock:
                        _plan_stats["miss"] += 1
                if os.environ.get("CERES_WF_CACHE", "1") == "1":
                    try:
                        _min_seen = int(os.environ.get("CERES_LTS_MIN_SEEN", "1"))
                    except (TypeError, ValueError):
                        _min_seen = 1
                    with lock:
                        _LTS_SEEN[_ckey] = _LTS_SEEN.get(_ckey, 0) + 1
                        _seen_now = _LTS_SEEN[_ckey]
                    if _seen_now >= _min_seen and str(txt or "").strip():
                        _WF_CACHE[_ckey] = txt   # 修复：空响应不写缓存（防污染）
                        _lts_enforce_capacity()      # P6：超限按净收益淘汰
                return sid, txt

            # 冗余分支检测：真正的冗余是**并行兄弟**，不是串行的多余一步。
            # wf200 的 4 步题中 s2a/s2b 都只依赖 s1 => 同时 ready => 并行派发。
            # 所以必须在这里拦：只跑第一个，gate 通过就退出（跳过 s2b 与 combine）。
            if _early_exit_mode and _early_exit_result is None and len(ready) >= 2:
                _all_solve = all(steps[_x].get("kind") in ("solve", "vote") for _x in ready)
                _same_dep = len({tuple(sorted(steps[_x].get("deps") or [])) for _x in ready}) == 1
                # 重复证据：光"同 deps + 都是 solve"**不足以**判定它们是重复任务。
                # 反例（E8 实测）：knob 数据集里 s1/s2 的 deps 都是 []，但它们是**两个不同的
                # 子问题**；按旧判据会被当成重复对、跳掉第二个 => acc 从 58.3% 掉到 44.2%。
                # 现在要求**有「确实是同一件事」的证据**，两种任一成立：
                #   ① 两者都有 reuse_key 且相同（说明是同一个子问题）
                #   ② 两者都没有 reuse_key，且后者的 suffix 含 "again"
                #      （wf200 的四步题正是 s2a="Solve it step by step" / s2b="Solve it **again** independently"）
                _rks = [(steps[_x].get("reuse_key") or "") for _x in ready]
                _sufs = [((steps[_x].get("suffix") or "").lower()) for _x in ready]
                _dup_ev = False
                if all(_rks):
                    _dup_ev = len(set(_rks)) == 1
                elif not any(_rks):
                    _dup_ev = any("again" in _t for _t in _sufs[1:])
                _EARLY_EXIT_TRIGGERS["see2"] += 1
                if _all_solve:
                    _EARLY_EXIT_TRIGGERS["all_solve"] += 1
                if _same_dep:
                    _EARLY_EXIT_TRIGGERS["same_dep"] += 1
                if _dup_ev:
                    _EARLY_EXIT_TRIGGERS["dup_ev"] += 1
                if _all_solve and _same_dep and _dup_ev:
                    _EARLY_EXIT_TRIGGERS["branch"] += 1
                    _pt0 = time.time()
                    _sid0 = ready[0]
                    _, _txt0 = do(_sid0)
                    outs[_sid0] = _txt0
                    done.add(_sid0)
                    calls += 1
                    with lock:
                        _EARLY_EXIT_LATENCIES.append(max(1e-3, time.time() - _pt0))
                        _EARLY_EXIT_STATS["n"] += 1
                    _rem_pair = len(steps) - len(done)
                    _dec_pair = bool(_rem_pair > 0 and _passes_early_exit_gate(
                        _txt0, steps[_sid0].get("kind"), base_q, a.balancer))
                    if _viz is not None and _viz.enabled():
                        try:
                            _viz.las_judge(str(r.get("tid") or r.get("qid")), _sid0, _dec_pair)
                        except Exception:
                            pass
                    if _dec_pair:
                        _EARLY_EXIT_TRIGGERS["gate_pass"] += 1
                        _legacy = os.environ.get("CERES_LAS_MODE", "siblings") == "legacy"
                        _skip_now = ([x for x in order_sids if x not in done and x != _sid0]
                                     if _legacy else find_redundant_siblings(steps, ready, _sid0))
                        with lock:
                            _EARLY_EXIT_STATS["exit"] += 1
                            _EARLY_EXIT_STATS["skip"] += len(_skip_now)
                            _EARLY_EXIT_STATS["skip_sib"] = _EARLY_EXIT_STATS.get("skip_sib", 0) + len(_skip_now)
                        for _x in _skip_now:
                            done.add(_x)
                            outs[_x] = _txt0   # 等价兄弟复用同一输出，避免后继取 outs 时 KeyError
                        if _viz is not None and _viz.enabled():
                            try:
                                _viz.las_exit(str(r.get("tid") or r.get("qid")), _sid0, _skip_now)
                            except Exception:
                                pass
                        if _legacy:
                            _early_exit_result = _txt0
                            break
                        # siblings 模式：只跳过等价兄弟，其余步继续执行
                        if len(done) < len(steps):
                            continue
                    # gate 未通过 => 补跑兄弟，保持原语义
                    for _x in ready[1:]:
                        _, _tx = do(_x)
                        outs[_x] = _tx
                        done.add(_x)
                        calls += 1
                    continue

            _early_exit_start = time.time()
            if len(ready) == 1:
                sid, txt = do(ready[0])
                outs[sid] = txt
                done.add(sid)
                calls += 1
            else:
                with ThreadPoolExecutor(max_workers=len(ready)) as pool:
                    for sid, txt in pool.map(do, ready):
                        outs[sid] = txt
                        done.add(sid)
                        calls += 1

            # 提前退出控制器：每步后判断是否提前退出（仅单步派发，避免与并行冲突）
            _early_exit_mode = _get_early_exit_mode()
            if _early_exit_mode and len(ready) == 1 and _early_exit_result is None:
                with lock:
                    _EARLY_EXIT_LATENCIES.append(max(1e-3, time.time() - _early_exit_start))
                    _EARLY_EXIT_STATS["n"] += 1
                _rem_now = len(steps) - len(done)
                _kind_now = steps[ready[0]].get("kind")
                if _kind_now in ("solve", "vote") and _rem_now > 0:
                    _dec_one = bool(_passes_early_exit_gate(outs.get(ready[0], ""), _kind_now, base_q, a.balancer))
                    if _viz is not None and _viz.enabled():
                        try:
                            _viz.las_judge(str(r.get("tid") or r.get("qid")), ready[0], _dec_one)
                        except Exception:
                            pass
                    if _dec_one:
                        _legacy = os.environ.get("CERES_LAS_MODE", "siblings") == "legacy"
                        _can_exit = _legacy or can_exit_workflow(steps, ready[0], done)
                        if _can_exit:
                            _early_exit_result = outs.get(ready[0], "")
                            _skip_now = [x for x in order_sids if x not in done and x != ready[0]]
                            with lock:
                                _EARLY_EXIT_STATS["exit"] += 1
                                _EARLY_EXIT_STATS["skip"] += len(_skip_now)
                                _EARLY_EXIT_STATS["exit_graph"] = _EARLY_EXIT_STATS.get("exit_graph", 0) + 1
                            if _viz is not None and _viz.enabled():
                                try:
                                    _viz.las_exit(str(r.get("tid") or r.get("qid")), ready[0], _skip_now)
                                except Exception:
                                    pass
                            break
                        # 不能整图交付：继续执行剩余步骤（不设 _early_exit_result）

        dt = time.time() - t_start
        final = outs.get(order_sids[-1], "") or ""
        if _early_exit_result is not None:
            final = _early_exit_result
        pred = extract_answer(final) if task_type_or(r) == "gsm8k" else final
        if not warm:
            if _viz is not None and _viz.enabled():
                try:
                    _viz.request_end(str(r.get("tid") or r.get("qid")), calls, dt,
                                     int(_hits_local[0]), pred, True, _meta_by_sid)
                except Exception:
                    pass
            with lock:
                # url 必须真的记录，否则实验跑完无法分析派发（DualMap）
                # 一个多步请求可能被派到多个引擎 -> 记成逗号分隔的序列
                _url_seq = []
                for _s in order_sids:
                    if _s in done:
                        _u = (_meta_by_sid.get(_s) or {}).get("url") or ""
                        if _u:
                            _url_seq.append(str(_u).rsplit(":", 1)[-1])
                _url_list = ",".join(_url_seq) if _url_seq else ""

                try:
                    _att = dict(_tc._CALL_STAT) if _tc is not None else {"attempt": 0, "ok": 0, "fail": 0}
                    _att_d = (_att["attempt"] - _att0["attempt"],
                              _att["ok"] - _att0["ok"],
                              _att["fail"] - _att0["fail"])
                except Exception:              # noqa: BLE001
                    _att_d = (0, 0, 0)
                results.append({"qid": str(r.get("tid") or r.get("qid")), "gold": r.get("answer"),
                                "pred": pred, "correct": correct(pred, r.get("answer")),
                                "ok": True, "duration": dt, "calls": calls,
                                "shape": r.get("shape"), "n_steps": r.get("n_steps"),
                                "url": _url_list,
                                "cache_hit": int(_hits_local[0]),
                                # P1：逻辑步骤 / 真实模型尝试 分开记录
                                "request_id": str(r.get("_rid") or ""),
                                "preble_pick_seq": ",".join(
                                    str((_meta_by_sid.get(_s) or {}).get("preble_pick") or "")
                                    for _s in order_sids if _s in done).strip(","),
                                "final_pick_seq": ",".join(
                                    str((_meta_by_sid.get(_s) or {}).get("final_pick") or "")
                                    for _s in order_sids if _s in done).strip(","),
                                "guard_over_n": sum(1 for _s in done
                                                    if (_meta_by_sid.get(_s) or {}).get("guard_over")),
                                "plan_at": round(float(r.get("_plan_at") or 0.0), 6),
                                "submit_at": round(float(r.get("_submit_at") or 0.0), 6),
                                "worker_start": round(float(r.get("_worker_start") or 0.0), 6),
                                "done_at": round(time.time(), 6),
                                "e2e_ms": round(1000.0 * (time.time() - float(r.get("_plan_at") or time.time())), 1),
                                "queue_ms": round(1000.0 * (float(r.get("_worker_start") or 0.0)
                                                          - float(r.get("_submit_at") or 0.0)), 1),
                                "submit_lag_ms": round(1000.0 * (float(r.get("_submit_at") or 0.0)
                                                                - float(r.get("_plan_at") or 0.0)), 1),
                                "steps_logical": len(order_sids),
                                "whole_hit": 0,
                                "model_attempt": int(_att_d[0]),
                                "model_ok": int(_att_d[1]),
                                "model_fail": int(_att_d[2]),
                                "sub_agree": (round(agree_obs["same"] / agree_obs["n"], 3)
                                              if agree_obs["n"] else None),
                                "sub_combines": agree_obs["n"],
                                "wait_ms": round(sum(float((_meta_by_sid.get(_s) or {}).get("wait_ms") or 0)
                                                     for _s in done), 1),
                                "gen_ms": round(sum(float((_meta_by_sid.get(_s) or {}).get("gen_ms") or 0)
                                                    for _s in done), 1),
                                # P0-1：本请求的生成 token 总数（供 s/token 指标）
                                "ctok": int(sum(int((_meta_by_sid.get(_s) or {}).get("completion_tokens") or 0)
                                                for _s in done))})
            if _whole_key is not None:
                with lock:
                    _WHOLE_CACHE[_whole_key] = pred

    def task_type_or(r):
        return r.get("dataset") or r.get("task_type") or ""

    def run_one(r, warm=False):
        if _viz is not None and _viz.enabled():
            try:
                _viz.set_request(str(r.get("_rid") or ""))
            except Exception:
                pass
        if a.mode == "wf" and r.get("steps"):
            return run_workflow(r, warm=warm)
        qid = str(r.get("qid", ""))
        task_type = r.get("dataset") or r.get("task_type") or ""
        # 按题目长度路由：长题（更难）走多步编排，短题直连。
        # 依据：分档分析显示长题上编排(256)准确率 50% 高于直连(192) 40%，而短题上编排明显更差。
        if a.mode == "route" and str(task_type) == "gsm8k":
            thresh = int(os.environ.get("CERES_ROUTE_LEN", "200"))
            force_orch = len(str(r.get("question", ""))) >= thresh
        else:
            force_orch = None
        use_orch_now = force_orch if force_orch is not None else _use_orch(qid)
        if use_orch_now:
            # 数据集名 → 我们内部的题型名（不映射的话 rule designer 会落到默认分支，只跑一步）
            orch_type = TASK_TYPE_ALIAS.get(str(task_type), str(task_type))
            ans, dt, meta = ask_orchestrator(a.orchestrator, qid, r["question"], orch_type)
            # 编排层的 answer 有时是原始文本，统一走和 direct 相同的抽取口径
            raw = meta.get("raw") or ans
            pred = extract_answer(raw) if str(task_type) in ("gsm8k", "math") else raw
            calls = meta.get("calls", 0)
        else:
            sig = build_signature(task_type, maxtok=int(r.get("maxtok") or 0))
            if os.environ.get("CERES_EXPERT", "0") in ("1", "2") and r.get("expert"):
                # 异构多智能体：按 expert 标签选人格（同一套模板，只换人格行）
                _exp = str(r.get("expert"))
                if os.environ.get("CERES_EXPERT") == "2":
                    _exp = "helpful assistant"   # 对照：同样的模板，只换人格
                _q = r.get("question")
                if r.get("fmt") == "numeric":
                    q_expert = ("You are a " + _exp + " expert. Solve the problem step by step.\n"
                                "Keep each step to one short line. Do not restate the question.\n"
                                f"\nQuestion: {_q}\n\nSolution:")
                else:
                    q_expert = ("You are a " + _exp + " expert. Read the question and pick the "
                                "correct option.\nAnswer with a single letter (A/B/C/D).\n"
                                f"\nQuestion: {_q}\n\nAnswer:")
                text, dt, meta = ask_direct(a.balancer, q_expert,
                                            int(r.get("maxtok") or a.max_tokens), sig)
                _lts_note_service(dt)      # P6
                pred, calls = extract_answer(text) if r.get("fmt") == "numeric" else text, 1
                if not warm:
                    ok = correct(pred, r.get("answer"))
                    with lock:
                        results.append({"qid": str(r.get("qid")), "gold": r.get("answer"),
                                        "pred": pred, "correct": ok, "ok": True,
                                        "duration": dt,
                                        "calls": calls, "expert": _exp,
                                        "url": meta.get("url", ""),
                                        "wait_ms": meta.get("wait_ms"),
                                        "gen_ms": meta.get("gen_ms")})
                return
            q = r["question"]
            # 基线那边数据集把 question 存成 list，格式化进提示后是 ['...']。
            # 要做到"逐字一致"，这里必须复刻，否则比的是两种提示格式。
            if os.environ.get("CERES_Q_WRAP", "list") == "list":
                q = f"['{q}']"
            _pad = _pad_text()
            if _pad:
                q = _pad + "\n" + q
            # 与基线 MathAgent 等价的数学提示：不然比较的是 "有没有给 CoT 提示" 而不是系统设计
            if task_type == "gsm8k":
                # 与基线 MathAgent 的提示逐字一致，把"提示差异"这一项消掉
                q = ("You are a math expert. Solve the problem step by step.\n"
                     "Keep each step to one short line. Do not restate the question.\n"
                     f"\nQuestion: {q}\n\nSolution:")
            if a.mode == "ab" and task_type == "gsm8k" and not warm:
                # 自适应预算（编排层的"这一步要想多久"）：长题多给、短题少给，
                # 目标是"平均 token 不高于直连，但准确率更高"。
                _thr = int(os.environ.get("CERES_AB_LEN", "200"))
                _hi = int(os.environ.get("CERES_AB_HI", "256"))
                _lo = int(os.environ.get("CERES_AB_LO", "64"))
                _budget = _hi if len(str(r.get("question", ""))) >= _thr else _lo
                text, dt, meta = ask_direct(a.balancer, q, _budget, sig)
                _lts_note_service(dt)      # P6
                pred, calls = extract_answer(text), 1
            elif a.mode == "esc" and task_type == "gsm8k" and not warm:
                # 按需升级：先给 128；若被截断（finish_reason=length）再用 256 重生成。
                # 这是"只在需要时多花算力"的 DyFlow 式动态策略。
                _lo = int(os.environ.get("CERES_ESC_LO", "128"))
                _hi = int(os.environ.get("CERES_ESC_HI", "256"))
                text, dt, meta = ask_direct(a.balancer, q, _lo, sig)
                _lts_note_service(dt)      # P6
                calls = 1
                if str(meta.get("finish_reason") or "") == "length":
                    text2, dt2, meta = ask_direct(a.balancer, q, _hi, sig)
                    text, dt, calls = text2, dt + dt2, 2
                pred = extract_answer(text)
            elif a.mode == "sv" and task_type == "gsm8k" and not warm:
                # 求解 → 校对 两段式（DyFlow 的 VERIFY 算子）：
                # 第一段 128 写草稿，第二段 128 拿到草稿做核对与改错。
                # 与分支采样不同，第二段看到的是第一段的输出，属于新增信息而非重复采样。
                half = max(32, a.max_tokens // 2)
                draft, dt1, _ = ask_direct(a.balancer, q, half, sig)
                draft_ans = extract_answer(draft)
                vprompt = (q + " " + (draft or "") +
                           "\n\nCheck the solution above carefully. If any step or the final "
                           "number is wrong, fix it and recompute.\n"
                           "The last line must be exactly: Final answer: <number>")
                text, dt2, meta = ask_direct(a.balancer, vprompt, half, sig)
                fixed = extract_answer(text)
                pred, calls, dt = (fixed or draft_ans), 2, dt1 + dt2
            else:
                # 逐请求预算：混合成本负载用（数据集里的 maxtok 字段优先）
                _mt = int(r.get("maxtok") or a.max_tokens)
                text, dt, meta = ask_direct(a.balancer, q, _mt, sig)
                pred, calls = extract_answer(text), 1
            # ---- LTS L2：跨请求复用（只在 temperature=0 的确定性解码下启用，
            # 同一 prompt 重算会得到同一答案，所以复用不改变质量）
            if _L2_ENABLED and not warm:
                with _L2_LOCK:
                    hit_ans = _L2.get(q)
                    if hit_ans is not None:
                        _L2_STATS["hits"] += 1
                        pred, calls, dt = hit_ans, 0, 0.0
                    else:
                        _L2_STATS["misses"] += 1
                        _L2[q] = pred
            # 分支采样（DyFlow 的 b 算子）：b 条短采样 + 多数投票，总 token 与直连相同
            if a.mode == "sc2" and not warm:
                b = int(os.environ.get("CERES_BRANCH", "2"))
                per = max(16, a.max_tokens // b)
                outs = [None] * b

                def _one(k):
                    outs[k] = ask_direct(a.balancer, q, per, sig)[0]

                ths = [threading.Thread(target=_one, args=(k,)) for k in range(b)]
                for t in ths:
                    t.start()
                for t in ths:
                    t.join()
                preds = [extract_answer(o or "") for o in outs]
                from collections import Counter as _C
                pred = _C(preds).most_common(1)[0][0] if preds else ""
                calls = b
        if warm:
            return
        if str(r.get("dataset") or task_type) == "mbpp":
            ok = run_mbpp(pred, r.get("test_list"), r.get("test_setup_code", ""))
        else:
            ok = correct(pred, r.get("answer"))
        with lock:
            results.append({"qid": qid, "gold": r.get("answer"), "pred": pred,
                            "correct": ok, "duration": dt, "calls": calls,
                            "url": meta.get("url", "") if a.mode == "direct" else "",
                            "wait_ms": meta.get("wait_ms") if a.mode == "direct" else None,
                            "gen_ms": meta.get("gen_ms") if a.mode == "direct" else None})

    t0 = time.time()
    for r in rows[: a.warmup]:
        try:
            run_one(r, warm=True)
        except Exception as e:                 # 预热失败不致命
            print('[warmup] failed:', e, flush=True)

    lock = threading.Lock()

    def safe_run(r):
        if "_submit_at" not in r:
            r["_submit_at"] = time.time()
            r["_plan_at"] = r["_submit_at"]
            r["_rid"] = "%s-%04d" % (_RUN_ID, len(results))
        r["_worker_start"] = time.time()
        try:
            run_one(r)
        except Exception as e:                     # 单条失败不拖垮整轮
            with lock:
                # FAIL_PROP（①）：失败请求 **不得** 记 duration=0.0。
                # 原来记 0.0 会被下游当作"0 秒完成"，于是失败请求反而**抬高**
                # goodput@1s / 拉低 mean——这是会污染论文数据的缺陷。
                # 现在：duration=None（从延迟统计里剔除）+ ok=False（单独计数）。
                # 带上 err_kind（timeout / backend / conn），供 summary 分辨超时
                _ek = getattr(e, "err_kind", "") or ""
                if not _ek:
                    _low = str(e).lower()
                    _ek = "timeout" if "timeout" in _low or "timed out" in _low else "error"
                results.append({"qid": str(r.get("qid", "")), "gold": r.get("answer"),
                                "pred": "", "correct": False, "ok": False,
                                "err_kind": _ek,
                                "duration": None, "calls": 0, "ctok": 0,
                                "error": "%s: %s" % (type(e).__name__, e)})

    if a.rate <= 0:
        # 闭环压测：K 个 worker 各自循环取题，稳定 K 在飞
        import queue as _q
        work = _q.Queue()
        for r in rows:
            work.put(r)

        def worker():
            while True:
                try:
                    r = work.get_nowait()
                except _q.Empty:
                    return
                safe_run(r)

        threads = [threading.Thread(target=worker) for _ in range(max(1, a.concurrency))]
        for t in threads:
            t.start()
        for t in threads:
            t.join()
    elif a.trace:
        # 按 trace 回放：与 Ceres 的 RequestGenerator 同一种到达时间（可跨系统对比）
        from datetime import datetime
        offs = []
        with open(a.trace, encoding="utf-8") as fh:
            for line in fh:
                line = line.strip()
                if not line or line.upper().startswith("TIMESTAMP"):
                    continue
                # Ceres 的 trace 是 7 位小数（100ns），Python 的 %f 只吃 6 位
                head, _, frac = line.partition(".")
                ts = datetime.strptime(head + "." + frac[:6], "%Y-%m-%d %H:%M:%S.%f")
                offs.append(ts.timestamp())
        base = offs[0] if offs else 0.0
        targets = [t0 + (x - base) for x in offs]
        if a.concurrency > 1:
            with ThreadPoolExecutor(max_workers=a.concurrency) as pool:
                for _i, (r, target) in enumerate(zip(rows, targets)):
                    now = time.time()
                    if target > now:
                        time.sleep(target - now)
                    _stamp(r, _i, target)
                    pool.submit(safe_run, r)
        else:
            for _i, (r, target) in enumerate(zip(rows, targets)):
                now = time.time()
                if target > now:
                    time.sleep(target - now)
                _stamp(r, _i, target)
                safe_run(r)
    elif a.concurrency > 1:
        with ThreadPoolExecutor(max_workers=a.concurrency) as pool:
            for i, r in enumerate(rows):
                target = t0 + i * interval
                now = time.time()
                if target > now:
                    time.sleep(target - now)
                _stamp(r, i, target)
                pool.submit(safe_run, r)
    else:
        for i, r in enumerate(rows):
            target = t0 + i * interval
            now = time.time()
            if target > now:
                time.sleep(target - now)
            _stamp(r, i, target)
            safe_run(r)

    with open(a.out, "w", encoding="utf-8") as fh:
        json.dump(results, fh, ensure_ascii=False)

    n = len(results)
    _e2e = sorted(x["e2e_ms"] for x in results if x.get("e2e_ms") is not None)
    if _e2e:
        _m = len(_e2e)
        print("[latency] plan2done mean=%.1fms p90=%.1fms p99=%.1fms max=%.1fms n=%d"
              % (sum(_e2e) / _m, _e2e[int(0.9 * (_m - 1))], _e2e[int(0.99 * (_m - 1))],
                 _e2e[-1], _m), flush=True)
    acc = 100.0 * sum(1 for x in results if x["correct"]) / max(1, n)
    durs = sorted(x["duration"] for x in results if x.get("duration") is not None)
    calls = sum(x["calls"] for x in results) / max(1, n)
    if os.environ.get("CERES_PLAN_CACHE", "0") == "1":
        _tot = _plan_stats["hit"] + _plan_stats["miss"] + _plan_stats["fallback"]
        print(f"[plan_cache] hit={_plan_stats['hit']} miss={_plan_stats['miss']} "
              f"fallback={_plan_stats['fallback']} "
              f"hit_rate={100 * _plan_stats['hit'] / max(1, _tot):.1f}%", flush=True)
    if _plan_stop_stat["n"] > 0:
        _sr = 100.0 * _plan_stop_stat["stopped"] / _plan_stop_stat["n"]
        _avg = _plan_stop_stat["tok_sum"] / max(1, _plan_stop_stat["n"])
        print(f'[plan_stop] stopped={_plan_stop_stat["stopped"]}/'
              f'{_plan_stop_stat["n"]} ({_sr:.0f}%) avg_tok={_avg:.0f}',
              flush=True)
    # REQ_TIMEOUT_REPORT (R45)：超时作为一等观测指标打印出来。
    # 没有它，"跑不动"（大量超时）与"跑得慢"（都成功但慢）在日志里无法区分。
    if _TIMEOUTS["total"] > 0:
        _to = _TIMEOUTS["n"]
        print(f"[timeout] n={_to} / total={_TIMEOUTS['total']} "
              f"({100.0 * _to / _TIMEOUTS['total']:.1f}%) "
              f"limit={_req_timeout():.0f}s", flush=True)
    # WF_HIT_REPORT (R52)：WF 缓存命中数（这才是 LTS 真正生效的路径）。
    # 背景：calls += 1 在缓存检查之外，所以 calls 计量的是"执行的步数"，
    # 结构上无法反映缓存收益。results_hits[0] 是 do() 里命中缓存时累加的。
    print(f"[wf_cache] hits={results_hits[0]} n_req={n}", flush=True)
    _nn = max(1, n)
    try:
        import transport.client as _tc2
        _cs = dict(_tc2._CALL_STAT)
    except Exception:                          # noqa: BLE001
        _cs = {"attempt": 0, "ok": 0, "fail": 0}
    print(f"[llm_stat] calls={_LLM_STAT['calls']} "
          f"calls_per_req={_LLM_STAT['calls']/_nn:.3f} "
          f"ctok={_LLM_STAT['ctok']} ctok_per_req={_LLM_STAT['ctok']/_nn:.1f} "
          f"attempt={_cs['attempt']} ok={_cs['ok']} fail={_cs['fail']}",
          flush=True)
    _kp, _kq = _cost_pct(_COST["key"])
    _gp, _gq = _cost_pct(_COST["get"])
    print(f"[cost] key_p50={_kp:.3f}ms key_p99={_kq:.3f}ms "
          f"lts_p50={_gp:.3f}ms lts_p99={_gq:.3f}ms "
          f"samples={len(_COST['key'])}", flush=True)
    print(f"[las_pfx] ema={_EARLY_EXIT_PREFIX['ema']:.3f} n={_EARLY_EXIT_PREFIX['n']} w={_get_prefix_weight()}", flush=True)
    print(f"[las_exit] mode={_get_early_exit_mode() or 'off'} exit={_EARLY_EXIT_STATS['exit']}/"
          f"{_EARLY_EXIT_STATS['n']} skip_steps={_EARLY_EXIT_STATS['skip']} "
          f"skip_sib={_EARLY_EXIT_STATS.get('skip_sib', 0)} exit_graph={_EARLY_EXIT_STATS.get('exit_graph', 0)} "
          f"theta={os.environ.get('CERES_LAS_THETA', '0.0')}", flush=True)
    print("[las_trig] " + " ".join("%s=%d" % (k, v) for k, v in _EARLY_EXIT_TRIGGERS.items()),
          flush=True)
    print(json.dumps({"mode": a.mode, "n": n, "acc": round(acc, 1),
                      "mean": round(sum(durs) / max(1, n), 2),
                      "p90": round(durs[int(0.9 * (n - 1))], 2) if durs else 0,
                      "calls_per_req": round(calls, 2), "out": a.out},
                     ensure_ascii=False))

# ---- 兼容别名：旧接口与新接口共享同一对象 ----
las_equivalent = are_steps_equivalent
las_skip_siblings = find_redundant_siblings
las_can_exit_graph = can_exit_workflow
_LAS_TRIG = _EARLY_EXIT_TRIGGERS

