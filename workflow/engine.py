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

from workflow.reuse import (
    compute_signature as _compute_reuse_sig,
    classify_execution as _classify_execution,
    static_recipe_signature as _static_recipe,
    group_ready_equivalents as _group_ready_equiv,
)

from workflow.inflight import (
    INFLIGHT as _INFLIGHT,
    ACTIVE as _ACTIVE_CALLS,
    REQUESTS as _ACTIVE_REQUESTS,
    ESTIMATOR as _STEP_DUR_EST,
    estimate_remaining as _inflight_remaining_est,
    compute_wait_budget as _inflight_wait_budget,
    decide_wait as _inflight_decide,
)

from memory.store import *

from decide.gate import *

from transport.client import *


def are_steps_equivalent(steps, a, b, infos=None):
    """统一等价判定（P0/P1）：优先用运行期计算签名；无签名上下文时只比较静态配方。"""
    A, B = steps.get(a) or {}, steps.get(b) or {}
    if str(A.get("kind") or "") != str(B.get("kind") or ""):
        return False
    if infos is not None and a in infos and b in infos:
        ia, ib = infos[a], infos[b]
        if not (ia.get("shareable") and ib.get("shareable")):
            return False
        ka = ia.get("equiv_key") or ia.get("sig") or ""
        kb = ib.get("equiv_key") or ib.get("sig") or ""
        return bool(ka) and ka == kb
    return _static_recipe(A) == _static_recipe(B)


def find_redundant_siblings(steps, ready, sid0, infos=None):
    """只返回与 sid0 等价的 shareable 兄弟；独立采样步骤（independent）永不列入。"""
    return [x for x in ready if x != sid0 and are_steps_equivalent(steps, x, sid0, infos)]


def can_exit_workflow(steps, sid0, done, infos=None):
    """单步分支：仅当剩余步全是等价且可共享的兄弟（且不引入新依赖）时才允许整图交付。"""
    rem = [s for s in steps if s not in done and s != sid0]
    if not rem:
        return True
    done2 = set(done) | {sid0}
    for s in rem:
        if not set(steps[s].get("deps") or []) <= done2:
            return False
        if not are_steps_equivalent(steps, s, sid0, infos):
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
                                                 _plan_mt)
                _spec = _extract_json_obj(_ptxt)
                if _spec is None and _plan_mt2 > _plan_mt:
                    _ptxt2, _pdt2, _pmeta2 = ask_direct(a.balancer, _pp,
                                                        _plan_mt2)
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
        _sig_on = os.environ.get("CERES_REUSE_SIG", "1") == "1"
        _sem_on = _sig_on and os.environ.get("CERES_REUSE_SEMANTIC", "0") == "1"
        _sem_mode = os.environ.get("CERES_REUSE_SEMANTIC_MODE", "verify")
        try:
            _sim_thr = float(os.environ.get("CERES_REUSE_SIM_THRESHOLD", "0.35"))
        except (TypeError, ValueError):
            _sim_thr = 0.35
        _reuse_obs = {}
        _prep = {}

        def _ro_inc(k, n=1):
            with lock:
                _reuse_obs[k] = int(_reuse_obs.get(k, 0)) + int(n)

        def _make_step_info(sid):
            """P0/P1：在冗余检测之前，为 ready 步骤生成有效 prompt、配置和运行期计算签名。"""
            sp = steps[sid]
            kind = str(sp.get("kind") or "")
            own = sp.get("own_prompt")
            if own:
                prompt = str(own)
                used_deps = []
            else:
                _deps_u = [d for d in (sp.get("deps") or [])
                           if not (steps[d].get("kind") == "plan"
                                   and os.environ.get("CERES_WF_PLAN_INJECT", "0") != "1")]
                ctx_u = "\n\n".join("[%s] %s" % (d, outs.get(d, "")) for d in _deps_u)
                if kind == "plan" and not _dyn:
                    sfx_u = _PLAN_SUFFIX["basic"]
                else:
                    sfx_u = plan_suffix_for(kind, sp.get("suffix") or "")
                prompt = base_q + ("\n\n" + ctx_u if ctx_u else "") + sfx_u
                used_deps = _deps_u
            bud_u = _mt
            if os.environ.get("CERES_WF_BUDGET", "1") == "1" and kind in ("plan", "vote", "combine"):
                bud_u = min(_mt, 64)
            try:
                temp_u = float(sp.get("temperature", os.environ.get("CERES_WF_TEMP", "0.0")) or 0.0)
            except (TypeError, ValueError):
                temp_u = 0.0
            if kind == "plan":
                temp_u = 0.0
            cfg_u = {"model_fp": _MODEL_FP, "budget": int(bud_u), "max_tokens": int(_mt),
                     "stop_mode": "plan-stop" if kind == "plan" else "gen",
                     "temperature": round(float(temp_u), 4)}
            if _sig_on:
                dep_ctx_u = [[str(d), hashlib.sha256(str(outs.get(d, "")).encode("utf-8", "ignore")).hexdigest()]
                             for d in used_deps]
                sig_u = _compute_reuse_sig(kind, prompt, dep_ctx_u, cfg_u)
            else:
                sig_u = ""
                _is_leaf_u = not (sp.get("deps") or [])
                # 兼容路径：仍把运行期复用键生成提前到检测之前（仅叶子 own_prompt 且无显式键）
                if (os.environ.get("CERES_WF_SKEY", "1") == "1" and _is_leaf_u
                        and not sp.get("reuse_key") and sp.get("own_prompt")):
                    _body_u = sp.get("skey_body")
                    sp["reuse_key"] = _skey_normalize(_body_u if _body_u else sp["own_prompt"])
                    sp["_skey_auto"] = True
            policy_u = _classify_execution(sp, steps)
            cfg_fp_u = "|cfg:%s|%d|%s|t%.4g" % (_MODEL_FP, int(bud_u), cfg_u["stop_mode"], float(temp_u))
            return {"sid": sid, "kind": kind, "prompt": prompt, "budget": int(bud_u),
                    "temperature": float(temp_u), "cfg_fp": cfg_fp_u, "sig": sig_u,
                    "shareable": (policy_u != "independent"), "policy": policy_u,
                    "is_leaf": not (sp.get("deps") or []), "own": bool(own),
                    "model_cfg": cfg_u, "equiv_key": sig_u}

        while len(done) < len(steps):
            ready = [sid for sid in order_sids
                     if sid not in done and all(d in done for d in steps[sid]["deps"])]
            if not ready:
                break
            _prep = {}
            for _s in ready:
                _prep[_s] = _make_step_info(_s)
            if _sig_on:
                _ro_inc("sig_ready", len(ready))
                _gst = _group_ready_equiv(ready, _prep, _sem_on, _sem_mode, _sim_thr)
                for _k, _v in _gst.items():
                    if _v:
                        _ro_inc(_k, _v)
                for _s in ready:
                    if not _prep[_s]["shareable"]:
                        _ro_inc("indep_ready")
            # P4 遗留修正：b 用**层宽**（结构属性）而不是 len(ready)
            # （后者随执行进度跳变，不是稳定的并行度信号）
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
                _info = _prep.get(sid)
                if _info is None:
                    _info = _make_step_info(sid)
                prompt = _info["prompt"]
                _bud = _info["budget"]
                _kind = _info["kind"]
                _cfg_fp = _info["cfg_fp"]
                _temp = _info["temperature"]
                _cache_ok = True
                _t_key0 = time.perf_counter()
                if _sig_on:
                    if _info["shareable"]:
                        _ckey = "sig:" + _info["sig"]
                    else:
                        _ckey = None
                        _cache_ok = False
                        _ro_inc("l1_indep_bypass")
                else:
                    _is_leaf = _info["is_leaf"]
                    _step_key = (sp.get("reuse_key")
                                 if (os.environ.get("CERES_STEP_KEY", "1") == "1" and _is_leaf)
                                 else None)
                    if _step_key:
                        _ckey = "step:" + str(_step_key) + _cfg_fp
                        if not sp.get("_skey_auto"):
                            _ckey += "|p:" + hashlib.sha1(str(prompt).encode("utf-8", "ignore")).hexdigest()[:12]
                    elif os.environ.get("CERES_CACHE_KEY", "struct") == "struct":
                        _ckey = make_key("struct", prompt=prompt, question=base_q,
                                         expert=r.get("expert", ""), fmt=r.get("fmt", ""),
                                         kind=sp.get("kind", ""), step_id=sid,
                                         dep_answers=[outs.get(d, "") for d in sp.get("deps", [])]) + _cfg_fp
                    else:
                        _ckey = prompt + _cfg_fp
                _COST["key"].append((time.perf_counter() - _t_key0) * 1000.0)
                if _cache_ok and _ckey is not None and os.environ.get("CERES_WF_CACHE", "1") == "1":
                    _t_get0 = time.perf_counter()
                    hit = _WF_CACHE.get(_ckey)
                    _COST["get"].append((time.perf_counter() - _t_get0) * 1000.0)
                    if hit is not None:
                        with lock:
                            results_hits[0] += 1
                            _hits_local[0] += 1
                            if _sig_on:
                                _reuse_obs["l1_sig_hit"] = int(_reuse_obs.get("l1_sig_hit", 0)) + 1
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
                # 加 stop 后只有 10 tokens。端到端延迟下降；这里保留原有语义。
                # AGENT_NAME_PASS (P7/D1)：把 step 的 kind 作为 agent_name 传给 /generate。
                _agent = str(sp.get("kind") or "solve")
                # ---- 在途请求共享 + 关键路径松弛感知的等待/重算（默认关闭，需 CERES_INFLIGHT=1 开启）----
                _inf_on = (os.environ.get("CERES_INFLIGHT", "0") == "1" and _sig_on
                           and bool(_info.get("shareable")) and bool(_info.get("sig")))
                _inf_policy = str(os.environ.get("CERES_INFLIGHT_POLICY", "slack")).lower()
                _inf_key = ("inf:" + _info["sig"]) if _inf_on else None
                # 当前并发需求：真实模型调用数（含本次若重算/领头将占用的槽位）与活跃工作流请求数取大；
                # 等待共享的 follower 不占模型槽位但若重算会加入批处理/排队，故需求侧也要计入。
                _active_now = max(_ACTIVE_CALLS.count() + 1, _ACTIVE_REQUESTS.count())
                _inf_est = _STEP_DUR_EST.estimate(_kind, _active_now) if _inf_on else 0.0
                _inf_role, _inf_entry, _inf_shared, _inf_wait_ms = None, None, False, 0.0
                if _inf_on:
                    _tag = str(r.get("tid") or r.get("qid") or "")
                    _inf_role, _inf_entry = _INFLIGHT.try_lead(_inf_key, _inf_est, _kind, _tag)
                    if _inf_role == "follower":
                        _elapsed = max(0.0, time.monotonic() - _inf_entry.started_at)
                        _rem_est = _inflight_remaining_est(_inf_entry.est_dur, _elapsed)
                        try:
                            _inf_est_map = {_x: _STEP_DUR_EST.estimate(str(steps[_x].get("kind") or ""), _active_now) for _x in steps}
                            _wait_budget, _slack, _through, _other = _inflight_wait_budget(
                                steps, set(done), sid, lambda _x: _inf_est_map.get(_x, _inf_est))
                        except Exception:
                            _wait_budget, _slack = _inf_est, 0.0
                        if _inf_policy == "always_wait":
                            _do_wait, _why = True, "always_wait"
                            _wait_budget = max(_wait_budget, float(os.environ.get("CERES_INFLIGHT_MAX_WAIT", "30")))
                        else:
                            _do_wait, _why, _ = _inflight_decide(_rem_est, _inf_est, _slack)
                        if _do_wait:
                            _ro_inc("inflight_joined")
                            _tw0 = time.monotonic()
                            _got = _INFLIGHT.wait(_inf_entry, _wait_budget)
                            _inf_wait_ms = (time.monotonic() - _tw0) * 1000.0
                            _ro_inc("inflight_wait_ms", int(_inf_wait_ms))
                            if _got and _inf_entry.state == "done" and _inf_entry.text is not None:
                                _inf_shared = True
                                _ro_inc("inflight_shared")
                                _ro_inc("inflight_avoided_calls")
                                if _why == "slack_absorbs":
                                    _ro_inc("inflight_shared_by_slack")
                            else:
                                _ro_inc("inflight_wait_timeout" if not _got else "inflight_leader_failed")
                                _ro_inc("inflight_recompute_fallback")
                                _inf_role = "recompute"
                        else:
                            _ro_inc("inflight_recompute_decision")
                            _ro_inc("inflight_recompute_" + _why)
                            _inf_role = "recompute"
                    else:
                        _ro_inc("inflight_leader")
                if _inf_shared:
                    txt = _inf_entry.text
                    _dt = _inf_wait_ms / 1000.0
                    _meta = {"shared_inflight": True, "inflight_leader": _inf_entry.leader_tag}
                else:
                    _t_call0 = time.monotonic()
                    _active_start = _ACTIVE_CALLS.enter()
                    try:
                        if sp.get("kind") == "plan":
                            txt, _dt, _meta = ask_direct(a.balancer, prompt, _bud,
                                                         stop=["\n\n"], agent=_agent,
                                                         temperature=0.0)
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
                            txt, _dt, _meta = ask_direct(a.balancer, prompt, _bud,
                                                         agent=_agent, temperature=_temp)
                            with lock:
                                _LLM_STAT["calls"] += 1
                                _LLM_STAT["ctok"] += int((_meta or {}).get("completion_tokens") or 0)
                    except BaseException:
                        _ACTIVE_CALLS.leave()
                        if _inf_role == "leader" and _inf_entry is not None:
                            _INFLIGHT.complete(_inf_key, _inf_entry, None, ok=False)
                            _ro_inc("inflight_leader_error")
                        raise
                    else:
                        _wall = time.monotonic() - _t_call0
                        _obs_dt = max(float(_dt or 0.0), _wall)
                        _active_obs = max(_active_start, _ACTIVE_REQUESTS.count())
                        _STEP_DUR_EST.observe(_kind, _obs_dt, active=_active_obs)
                        if _inf_role == "leader" and _inf_entry is not None:
                            _ok_txt = bool(str(txt or "").strip())
                            _INFLIGHT.complete(_inf_key, _inf_entry, txt, ok=_ok_txt)
                            _ro_inc("inflight_leader_done")
                        _ACTIVE_CALLS.leave()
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
                if _cache_ok and _ckey is not None and os.environ.get("CERES_WF_CACHE", "1") == "1":
                    try:
                        _min_seen = int(os.environ.get("CERES_LTS_MIN_SEEN", "1"))
                    except (TypeError, ValueError):
                        _min_seen = 1
                    with lock:
                        _LTS_SEEN[_ckey] = _LTS_SEEN.get(_ckey, 0) + 1
                        _seen_now = _LTS_SEEN[_ckey]
                        if _sig_on and _seen_now >= _min_seen and str(txt or "").strip():
                            _reuse_obs["l1_sig_store"] = int(_reuse_obs.get("l1_sig_store", 0)) + 1
                    if _seen_now >= _min_seen and str(txt or "").strip():
                        _WF_CACHE[_ckey] = txt   # 修复：空响应不写缓存（防污染）
                        _lts_enforce_capacity()      # P6：超限按净收益淘汰
                return sid, txt

            # P0/P1：冗余检测只用统一的“运行期计算签名 + 共享策略”，不再依赖 reuse_key/again。
            if _early_exit_mode and _early_exit_result is None and len(ready) >= 2:
                _EARLY_EXIT_TRIGGERS["see2"] += 1
                _all_solve = all(steps[_x].get("kind") in ("solve", "vote") for _x in ready)
                _same_dep = len({tuple(sorted(steps[_x].get("deps") or [])) for _x in ready}) == 1
                if _all_solve:
                    _EARLY_EXIT_TRIGGERS["all_solve"] += 1
                if _same_dep:
                    _EARLY_EXIT_TRIGGERS["same_dep"] += 1
                _sid0, _sibs = None, []
                for _cand in ready:
                    if _sig_on:
                        _cs = find_redundant_siblings(steps, ready, _cand, _prep)
                    else:
                        # 兼容路径（CERES_REUSE_SIG=0）：仅显式且相同的 reuse_key，不使用关键词
                        _rk0 = steps[_cand].get("reuse_key") or ""
                        _cs = [x for x in ready if x != _cand and _rk0
                               and steps[x].get("kind") == steps[_cand].get("kind")
                               and (steps[x].get("reuse_key") or "") == _rk0]
                    if _cs:
                        _sid0, _sibs = _cand, _cs
                        break
                if _sid0 is not None:
                    _EARLY_EXIT_TRIGGERS["dup_ev"] += 1
                    _EARLY_EXIT_TRIGGERS["branch"] += 1
                    if _sig_on:
                        _ro_inc("sig_dup_groups")
                        _ro_inc("sig_dup_sibs", len(_sibs))
                    _pt0 = time.time()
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
                        with lock:
                            _EARLY_EXIT_STATS["exit"] += 1
                            _EARLY_EXIT_STATS["skip"] += len(_sibs)
                            _EARLY_EXIT_STATS["skip_sib"] = _EARLY_EXIT_STATS.get("skip_sib", 0) + len(_sibs)
                        if _sig_on:
                            _ro_inc("sig_skipped_sibs", len(_sibs))
                        for _x in _sibs:
                            done.add(_x)
                            outs[_x] = _txt0
                        if _viz is not None and _viz.enabled():
                            try:
                                _viz.las_exit(str(r.get("tid") or r.get("qid")), _sid0, _sibs)
                            except Exception:
                                pass
                    else:
                        if _sig_on:
                            _ro_inc("gate_fail_fallback", len(_sibs))
                    # 补跑本轮其余尚未完成的 ready（含 gate 失败时被暂缓的兄弟）
                    _others = [x for x in ready if x not in done]
                    for _x in _others:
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
                        _can_exit = can_exit_workflow(steps, ready[0], done, _prep if _sig_on else None)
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
                                                for _s in done)),
                                "reuse": {str(_k): int(_v) for _k, _v in _reuse_obs.items()}})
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
                                            int(r.get("maxtok") or a.max_tokens))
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
                text, dt, meta = ask_direct(a.balancer, q, _budget)
                _lts_note_service(dt)      # P6
                pred, calls = extract_answer(text), 1
            elif a.mode == "esc" and task_type == "gsm8k" and not warm:
                # 按需升级：先给 128；若被截断（finish_reason=length）再用 256 重生成。
                # 这是"只在需要时多花算力"的 DyFlow 式动态策略。
                _lo = int(os.environ.get("CERES_ESC_LO", "128"))
                _hi = int(os.environ.get("CERES_ESC_HI", "256"))
                text, dt, meta = ask_direct(a.balancer, q, _lo)
                _lts_note_service(dt)      # P6
                calls = 1
                if str(meta.get("finish_reason") or "") == "length":
                    text2, dt2, meta = ask_direct(a.balancer, q, _hi)
                    text, dt, calls = text2, dt + dt2, 2
                pred = extract_answer(text)
            elif a.mode == "sv" and task_type == "gsm8k" and not warm:
                # 求解 → 校对 两段式（DyFlow 的 VERIFY 算子）：
                # 第一段 128 写草稿，第二段 128 拿到草稿做核对与改错。
                # 与分支采样不同，第二段看到的是第一段的输出，属于新增信息而非重复采样。
                half = max(32, a.max_tokens // 2)
                draft, dt1, _ = ask_direct(a.balancer, q, half)
                draft_ans = extract_answer(draft)
                vprompt = (q + " " + (draft or "") +
                           "\n\nCheck the solution above carefully. If any step or the final "
                           "number is wrong, fix it and recompute.\n"
                           "The last line must be exactly: Final answer: <number>")
                text, dt2, meta = ask_direct(a.balancer, vprompt, half)
                fixed = extract_answer(text)
                pred, calls, dt = (fixed or draft_ans), 2, dt1 + dt2
            else:
                # 逐请求预算：混合成本负载用（数据集里的 maxtok 字段优先）
                _mt = int(r.get("maxtok") or a.max_tokens)
                text, dt, meta = ask_direct(a.balancer, q, _mt)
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
                    outs[k] = ask_direct(a.balancer, q, per)[0]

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
        _ACTIVE_REQUESTS.enter()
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
        finally:
            _ACTIVE_REQUESTS.leave()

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
    _rsum = {}
    for _x in results:
        for _rk, _rv in (_x.get("reuse") or {}).items():
            _rsum[_rk] = _rsum.get(_rk, 0) + int(_rv)
    print("[reuse] " + " ".join("%s=%d" % (_k, _rsum[_k]) for _k in sorted(_rsum)),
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

