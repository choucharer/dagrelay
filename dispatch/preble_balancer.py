# -*- coding: utf-8 -*-
"""preble_balancer.py —— 把 Preble 的调度栈当 balancer 用，并**自己补上它缺的输入**。

背景（R98 已实测确认）：
  Preble 的 `GlobalSchedulerWithTime` **算法是好的** —— 喂入真实 hit_rates 后
  100% 按前缀路由（探针 v4）。但 `runtime_urls` 路径把输入关掉了
  （server.py:174-180 整段注释，hit_rates 恒为 0）。
  它原本的输入来自引擎的 `/windowed_prefix_hit_ratio` —— SGLang 补丁才有的端点，
  我们的 vLLM shim 没有。

本模块的做法：
  **自己维护"哪台引擎见过哪些前缀"，据此构造 hit_rates 喂给 Preble 的调度器。**

  ⚠️ 关键设计：L2 的键必须是 **token 级前缀**，不能用 LTS 的语义键 `reuse_key`。
     原因：多轮对话里 turn2 的 prompt 以 turn1 的 ctx 为前缀，但两者的语义键不同。
     L2 关心的是"这段前缀的 KV 在不在那台"，所以要用**最长公共前缀**来度量。

  实现：保留最近 HISTORY_MAX 条 (prompt, engine)，
       对新请求计算与每条历史的最长公共前缀，
       按引擎取最大值 / len(prompt) 作为该引擎的命中率，再用 0.7 阈值定 highest_idx。
       这与 model_runtime_manager.py 里那段被注释的逻辑同构。

设计原则（遵守目标【五】）：
  · 不修改 Preble 任何文件；调度仍由他们的 router + GlobalSchedulerWithTime 决策。
  · 只替换 HTTP/流式传输层（他们要 stream=True，我们的引擎非流式）。
"""
import json
import os
import socket
import threading
import time
import urllib.error
import uuid

import preble_boot  # noqa: F401  —— 必须先于任何 preble 模块导入

from fastapi import FastAPI
from fastapi.responses import JSONResponse
import uvicorn

from data_parallel_request_cache import (
    DataParallelRequestRouter, DataParallelRuntimeSelectionPolicy)
from global_scheduler_with_time import GlobalSchedulerWithTime
from benchmarks.benchmark_utils import RequestFuncOutput

RUNTIMES = [u.strip() for u in os.environ.get(
    "PREBLE_RUNTIMES",
    "http://127.0.0.1:8010/generate,http://127.0.0.1:8011/generate,"
    "http://127.0.0.1:8012/generate,http://127.0.0.1:8014/generate").split(",") if u.strip()]
POLICY = os.environ.get("PREBLE_POLICY", "custom").lower()
N = len(RUNTIMES)

# L2 前缀知识（我们自己补的输入）
HISTORY = []                       # [(prompt, engine_idx)]
HISTORY_MAX = int(os.environ.get("PREBLE_HISTORY", "600"))
PREFIX_THRESHOLD = float(os.environ.get("PREBLE_HIT_THRESHOLD", "0.7"))
FEED_HITS = os.environ.get("PREBLE_FEED_HITS", "1") == "1"

STATS = {"n": 0, "hits_fed": 0, "err_select": 0, "err_finish": 0, "err_forward": 0,
         "ok": 0, "fail": 0, "timeout": 0, "guard_ledger_fix": 0}
# FAIL_PROP（①）：逐引擎的成功/失败/超时，用于分辨"哪台坏了"
ENG_STATS = [{"ok": 0, "fail": 0, "timeout": 0, "conn": 0} for _ in range(N)]
STATS.setdefault("t_hitrates", [])
STATS.setdefault("t_select", [])
TOKENIZER = preble_boot.get_tokenizer()


def _lcp(a, b):
    n = min(len(a), len(b))
    i = 0
    while i < n and a[i] == b[i]:
        i += 1
    return i


# ---- token 级前缀估计（P2-1 改进）----
# 默认 char：token 级 + block 对齐经实测**更差**（低估 2.95x vs 2.06x），
# 保留 token 模式仅用于对比实验（PREBLE_HITMODE=token）。
HITMODE = os.environ.get("PREBLE_HITMODE", "char")
# 路由决策模式：rank（序数，用"领先差距"）| abs（旧的绝对阈值）
ROUTE_MODE = os.environ.get("PREBLE_ROUTE", "rank")
RANK_MARGIN = int(os.environ.get("PREBLE_RANK_MARGIN", "32"))   # 2×block
RANK_MIN_LCP = int(os.environ.get("PREBLE_RANK_MIN_LCP", "64"))
BLOCK = int(os.environ.get("PREBLE_BLOCK", "16"))
TOK_BUDGET = int(os.environ.get("PREBLE_TOK_BUDGET", "400000"))
TOK_HIST = [[] for _ in range(N)]      # 每引擎: [(ids_tuple, n_tokens)]
TOK_TOTAL = [0] * N
TOK_LOCK = threading.Lock()


def _tok_lcp(a, b):
    """两个 token 序列的最长公共前缀长度。"""
    n = min(len(a), len(b))
    i = 0
    while i < n and a[i] == b[i]:
        i += 1
    return i


def _remember_tokens(idx, ids):
    """把该请求的 token 序列记到引擎 idx（按 token 总量淘汰最旧的）。"""
    with TOK_LOCK:
        TOK_HIST[idx].append(tuple(ids))
        TOK_TOTAL[idx] += len(ids)
        while TOK_TOTAL[idx] > TOK_BUDGET and len(TOK_HIST[idx]) > 1:
            old = TOK_HIST[idx].pop(0)
            TOK_TOTAL[idx] -= len(old)


def _lcp_tokens_per_engine(ids):
    """每引擎与该请求的最长公共前缀长度（token，已按 block 对齐）。"""
    L = max(1, len(ids))
    lcps = []
    with TOK_LOCK:                      # 修复：读遍历也要加锁（并发下会 RuntimeError）
        _snap = [list(x) for x in TOK_HIST]
    for i in range(N):
        best = 0
        for prev in _snap[i]:
            l = _tok_lcp(ids, prev)
            if l > best:
                best = l
                if best == L:
                    break
        lcps.append((best // BLOCK) * BLOCK)     # 与 vLLM 的 block 缓存对齐
    return lcps, L


def compute_hit_rates_tokens(ids):
    """token 级命中率 + **序数路由**。

    rank 模式：领先者比第二名胜出 >= RANK_MARGIN 且绝对前缀 >= RANK_MIN_LCP 才硬指定。
    这样决策只依赖"差距是否显著"，不依赖绝对率是否准确。
    """
    if not FEED_HITS:
        return [0.0] * N, None
    lcps, L = _lcp_tokens_per_engine(ids)
    rates = [c / float(L) for c in lcps]

    hi = None
    if N > 1 and any(c > 0 for c in lcps):
        order = sorted(range(N), key=lambda g: lcps[g], reverse=True)
        first, second = order[0], order[1]
        if ROUTE_MODE == "rank":
            if lcps[first] >= RANK_MIN_LCP and (lcps[first] - lcps[second]) >= RANK_MARGIN:
                hi = first
        else:                                   # abs：旧的绝对阈值
            if rates[first] >= PREFIX_THRESHOLD:
                hi = first
    return rates, hi


def compute_hit_rates(prompt):
    """按引擎返回"该 prompt 的前缀有多大比例已在它上面被服务过"。"""
    if not FEED_HITS or not HISTORY:
        return [0.0] * N, None
    best = {}
    for p, e in HISTORY:
        l = _lcp(prompt, p)
        if l > best.get(e, 0):
            best[e] = l
    L = max(1, len(prompt))
    rates = [best.get(i, 0) / L for i in range(N)]
    hi = None
    if any(v > 0 for v in rates):
        cand = max(range(N), key=lambda g: rates[g])
        if rates[cand] >= PREFIX_THRESHOLD:
            hi = cand
    return rates, hi


SCHED = None   # 诊断用：指向 GlobalSchedulerWithTime 实例


# ---- 基线：Topo 的"剩余工作量"累积（仅 POLICY=topo 使用）----
TOPO_LOAD = [0.0] * N
TOPO_LOCK = threading.Lock()


def _parse_remaining(sig):
    """从签名里取 s=<剩余步数>；取不到按 1 计。"""
    try:
        for part in str(sig or "").split("|"):
            if part.startswith("s="):
                return max(1.0, float(part[2:]))
    except Exception:
        pass
    return 1.0


def _topo_selector(text=None, request_id=None, input_ids=None,
                   sampling_params=None, runtime_id_with_highest_hit_rate=None,
                   hit_rates=None, **kw):
    """Topo 近似：选"剩余工作量"最小的引擎。"""
    with TOPO_LOCK:
        return int(min(range(N), key=lambda i: TOPO_LOAD[i]))


def build_router():
    if POLICY == "custom":
        global SCHED
        sel = GlobalSchedulerWithTime(
            num_nodes=N,
            enable_eviction=os.environ.get("PREBLE_EVICT", "0") == "1",
            enable_rebalancing=os.environ.get("PREBLE_REBAL", "1") == "1",
            enable_miss_rate=os.environ.get("PREBLE_MISS", "1") == "1")
        SCHED = sel          # 诊断用引用（须在 return 之前）
        return DataParallelRequestRouter(
            DataParallelRuntimeSelectionPolicy.CUSTOM, total_nodes=N,
            custom_runtime_selector=sel), "custom"
    if POLICY == "round_robin":
        return DataParallelRequestRouter(
            DataParallelRuntimeSelectionPolicy.ROUND_ROBIN, total_nodes=N), "round_robin"
    if POLICY == "fcfs":
        # FCFS + RR：无内部队列的派发器里，FCFS 等价于提交顺序，分配用轮转
        return DataParallelRequestRouter(
            DataParallelRuntimeSelectionPolicy.ROUND_ROBIN, total_nodes=N), "fcfs"
    if POLICY == "topo":
        return DataParallelRequestRouter(
            DataParallelRuntimeSelectionPolicy.CUSTOM, total_nodes=N,
            custom_runtime_selector=_topo_selector), "topo"
    if POLICY == "least":
        return DataParallelRequestRouter(
            DataParallelRuntimeSelectionPolicy.LEAST_OUTSTANDING_REQUESTS,
            total_nodes=N), "least"
    if POLICY == "random":
        return DataParallelRequestRouter(
            DataParallelRuntimeSelectionPolicy.RANDOM, total_nodes=N), "random"
    raise SystemExit(f"未知策略 {POLICY}")


ROUTER, POLICY_NAME = build_router()
app = FastAPI()


# ---- 负载感知改派：排队感知的均衡兜底（**默认开启，是系统设计的一部分**）----
#
# 为什么必须有它：
#   Preble 的 handle_important_node_stealing 在 Σper_gpu_load < 50*num_gpus 时直接 return
#   （4 卡 = 200）。我们在 4 引擎、数十并发的规模下**永远达不到**这个门槛，
#   于是前缀粘滞会把 4 台收缩成 1~2 台（实测 per_gpu_load = {0:3, 1:3, 2:0, 3:0}）。
#   实测代价：均值 +46%、p90 +89%（E42 的 preble_pure vs least）。
#
# 规则（不是"关掉前缀亲和"，而是"排队时让路"）：
#   若被选中的引擎**已经出现排队**——即在飞数 ≥ 每引擎并发容量（默认 8）
#   或明显高于最闲引擎（≥ 最闲 + SLACK）——就把这一请求改投最闲的引擎。
#   否则保持 Preble 的选择（前缀亲和照旧）。
#
# PREBLE_GUARD=0 只用于消融（= 纯 Preble，无兜底）。
INFLIGHT = [0] * N
PREBLE_GUARD = os.environ.get("PREBLE_GUARD", "1") == "1"
GUARD_SLACK = int(os.environ.get("PREBLE_GUARD_SLACK", "1"))
GUARD_CAP = int(os.environ.get("PREBLE_GUARD_CAP", "8"))   # 每引擎并发容量水位
# 转发超时（秒）。默认 600 与旧行为一致；隔离测试可调小以覆盖 timeout 分支。
FORWARD_TIMEOUT = float(os.environ.get("PREBLE_FORWARD_TIMEOUT", "600"))


@app.post("/generate")
def generate(req: dict):
    prompt = req.get("prompt") or ""
    maxtok = int(req.get("max_tokens") or 128)
    temperature = float(req.get("temperature") or 0.0)
    stop = req.get("stop") or []
    rid = str(uuid.uuid4())
    t_arrive = time.time()

    # ---- 前缀匹配 ----
    input_ids = TOKENIZER.encode(prompt)
    _t_hr0 = time.perf_counter()
    # rank 模式必须有 token 级 LCP 才能算"领先差距"，因此强制走 token 路径
    if HITMODE == "token" or ROUTE_MODE == "rank":
        hit_rates, highest = compute_hit_rates_tokens(input_ids)
    else:
        hit_rates, highest = compute_hit_rates(prompt)
    STATS["t_hitrates"].append((time.perf_counter() - _t_hr0) * 1000.0)
    # E2_SOFT：强制不传 highest_idx，让 Preble 的 runtime_selector 走 E2 计分分支
    # （传了 highest 会直接采用、绕过负载项；且 stealing 需要 50*num_gpus 并发才触发）
    if os.environ.get("PREBLE_FORCE_SOFT", "0") == "1":
        highest = None

    try:
        _t_sel0 = time.perf_counter()
        # ---- 基于 Preble 的实例选择（初选 sel_idx）----
        idx = ROUTER.select_runtime(
            text=prompt, experiment_id="ours", request_id=rid,
            input_ids=input_ids,
            sampling_params={"max_new_tokens": maxtok, "temperature": temperature},
            current_time_stamp=time.time(),
            runtime_id_with_highest_hit_rate=highest,
            hit_rates=hit_rates)
        STATS["t_select"].append((time.perf_counter() - _t_sel0) * 1000.0)
        if highest is not None:
            STATS["hits_fed"] += 1
    except Exception as e:
        STATS["err_select"] += 1
        print(f"[preble] select 失败 {type(e).__name__}: {e}", flush=True)
        idx = STATS["n"] % N
    idx = int(idx) % N
    # P1 可观测：前缀候选（按前缀命中率排序的前 4 个）
    try:
        _cand = sorted(range(N), key=lambda _i: -(hit_rates[_i] if hit_rates else 0))[:4]
        _cand_rates = [round(float(hit_rates[_i]), 3) if hit_rates else 0.0 for _i in _cand]
    except Exception:                  # noqa: BLE001
        _cand, _cand_rates = [idx], [0.0]
    # LEDGER（②）：记住 Preble **本次选择**的引擎。
    # Preble 在 select_runtime 里已按这个引擎 +1（least 的 outstanding、
    # custom 的 current_decode_lengths_per_gpu），而 finish_request 按
    # func_output.runtime_selected -1。若 guard 改派后仍回传新引擎，
    # 旧引擎 +1 永不归还、新引擎 -1 变成负数——账本漂移。
    sel_idx = idx

    # 负载感知改派：**只有选中的引擎真的在排队**（在飞数达到每引擎并发容量）才让路。
    # 不用"比最闲的多 1 个"这种相对条件：单步负载并发低、没排队，
    # 相对条件会误触发并吃掉前缀亲和的收益（实测 preble_mt_t10：0.316s -> 0.466s）。
    # ---- 负载感知改派（初选 -> 最终 idx，记账同步修正）----
    if PREBLE_GUARD and N > 1:
        if INFLIGHT[idx] >= GUARD_CAP:
            _alt = min(range(N), key=lambda i: INFLIGHT[i])
            if _alt != idx:
                STATS["guard_override"] = STATS.get("guard_override", 0) + 1
                idx = _alt

    # LEDGER（②）：把 select_runtime 记在 sel_idx 名下的那一笔搬到最终引擎 idx，
    # 这样 finish_request(runtime_selected=idx) 才能精确抵消，账本回到初值。
    # A/B 开关：PREBLE_LEDGER_FIX=0 复现修复前的漂移（仅用于证明修复必要性）
    if idx != sel_idx and os.environ.get("PREBLE_LEDGER_FIX", "1") == "1":
        moved = False
        try:
            if getattr(ROUTER, "runtime_selection_policy", None) is not None and \
                    POLICY_NAME == "least":
                with ROUTER.lock:
                    ROUTER.outstanding_requests[sel_idx] -= 1
                    ROUTER.outstanding_requests[idx] += 1
                moved = True
            elif POLICY_NAME == "custom" and SCHED is not None:
                # 把按 GPU 记的解码长度从 sel_idx 搬到 idx（同锁保护）
                with SCHED.lock:
                    _cd = SCHED.histogram.current_decode_lengths_per_gpu
                    try:
                        _mv = float(maxtok)
                        if isinstance(_cd, list):        # 可能是 list
                            _cd[sel_idx] -= _mv
                            _cd[idx] += _mv
                        else:                            # 也可能是 dict/ndarray
                            _cd[sel_idx] = _cd.get(sel_idx, 0) - _mv
                            _cd[idx] = _cd.get(idx, 0) + _mv
                        moved = True
                    except Exception:      # noqa: BLE001
                        moved = False
        except Exception:                  # noqa: BLE001
            moved = False
        STATS["guard_ledger_fix"] += (1 if moved else 0)

    INFLIGHT[idx] += 1
    _infl_dispatch = list(INFLIGHT)
    if POLICY_NAME == "topo":
        _rem = _parse_remaining(req.get("signature"))
        with TOPO_LOCK:
            TOPO_LOAD[idx] += _rem

    body = {"prompt": prompt, "max_tokens": maxtok, "temperature": temperature}
    if stop:
        body["stop"] = stop
    t0 = time.time()
    # FAIL_PROP（①）：把"失败"与"成功但内容为空"分开计数，并分类 timeout/conn/backend。
    ok, err_kind, err_msg = True, "", ""
    out = {}
    try:
        import urllib.request
        rq = urllib.request.Request(RUNTIMES[idx], data=json.dumps(body).encode(),
                                    headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(rq, timeout=FORWARD_TIMEOUT) as r:
            out = json.loads(r.read().decode())
        if out.get("ok") is False:
            ok, err_kind = False, str(out.get("err_kind") or "backend")
            err_msg = str(out.get("error") or "")[:300]
    except urllib.error.HTTPError as e:
        ok, err_kind = False, "backend"
        try:
            err_msg = ("HTTP %s " % e.code) + e.read().decode("utf-8", "replace")[:200]
        except Exception:                  # noqa: BLE001
            err_msg = "HTTP %s" % e.code
    except urllib.error.URLError as e:
        if isinstance(getattr(e, "reason", None), (socket.timeout, TimeoutError)):
            ok, err_kind = False, "timeout"
        else:
            ok, err_kind = False, "conn"
        err_msg = str(e)[:300]
    except (socket.timeout, TimeoutError) as e:
        ok, err_kind, err_msg = False, "timeout", "%s: %s" % (type(e).__name__, e)
    except Exception as e:                 # noqa: BLE001
        ok, err_kind, err_msg = False, "other", "%s: %s" % (type(e).__name__, e)
    finally:
        INFLIGHT[idx] -= 1
        _infl_done = list(INFLIGHT)
        if POLICY_NAME == "topo":
            _rem = _parse_remaining(req.get("signature"))
            with TOPO_LOCK:
                TOPO_LOAD[idx] = max(0.0, TOPO_LOAD[idx] - _rem)
    dt = time.time() - t0
    if ok:
        STATS["ok"] += 1
        ENG_STATS[idx]["ok"] += 1
    else:
        STATS["err_forward"] += 1
        STATS["fail"] += 1
        if err_kind == "timeout":
            STATS["timeout"] += 1
        _ek = err_kind if err_kind in ("timeout", "conn") else "fail"
        ENG_STATS[idx][_ek] += 1
        print(f"[preble] forward 失败 engine={idx} kind={err_kind} {err_msg[:120]}", flush=True)
    txt = (out.get("text") or [""])[0] if isinstance(out.get("text"), list) \
        else str(out.get("text") or "")

    # 回写 radix 树（Preble）与我们自己的前缀知识（L2）
    # LEDGER（补充验收②）：finish_request 内部先扣 decode_len 再断言，
    # 万一在**扣账之后**抛异常，事后无条件补账会变成"重复补偿"（账本变负）。
    # 所以在调用前记录基线，异常时先比较再决定补不补。
    _pre_dec = None
    if POLICY_NAME == "custom" and SCHED is not None:
        try:
            _pre_dec = float(SCHED.histogram.current_decode_lengths_per_gpu[idx])
        except Exception:                  # noqa: BLE001
            _pre_dec = None
    try:
        fo = RequestFuncOutput(
            rid=rid, prompt_text=prompt[:64], generated_text=txt, success=ok,
            # ttft 置 0 = "未知"。
            # 原实现（model_runtime_manager.py:462-464）用**流式首 chunk**测真实 TTFT，
            # 而我们的引擎 shim 目前不转发 stream，拿不到首 token 时间。
            # 编造一个值（原为 dt*0.3）会污染 overload_detector（它据此判断
            # is_node_overloaded，进而影响 stealing），比不给更糟。
            # ttft=0 时 tpot=(dt-0)/output_len，恰好等于原实现在 ttft=0 时的口径。
            request_latency=dt, normalized_latency=dt, ttft=0.0, itl=[],
            prompt_len=len(input_ids), output_len=float(out.get("completion_tokens") or 0),
            tpot=dt / max(1, int(out.get("completion_tokens") or 1)),
            prefill_decode_ratio=len(input_ids) / max(1.0, float(out.get("completion_tokens") or 1)),
            send_out_time=t_arrive, arrival_time=t_arrive, append_to_queue_time=t_arrive,
            global_time=time.time(), route_dest=idx, scheduling_overhead=0.001,
            runtime_selected=idx, max_new_tokens=maxtok)
        ROUTER.finish_request(text=prompt, experiment_id="ours", request_id=rid,
                              input_ids=input_ids, func_output=fo)
    except Exception as e:
        STATS["err_finish"] += 1
        # LEDGER（②）：vendor 的 finish_request 可能因内部断言抛异常
        # （global_scheduler_with_time.py:373 甚至留着 `breakpoint()`）。
        # 一旦抛了，"select 时 +max_tokens" 就永远没人抵消 ⇒ 账本永久漂移、
        # 并持续污染 calculate_min_load_cost。这里只补我们确知的那一笔。
        try:
            if POLICY_NAME == "custom" and SCHED is not None and _pre_dec is not None:
                with SCHED.lock:
                    _cd = SCHED.histogram.current_decode_lengths_per_gpu
                    _mv = float(maxtok)
                    _post = float(_cd[idx] if isinstance(_cd, list) else _cd.get(idx, 0))
                    # 只有"确实没扣"（差值远小于 maxtok）才补；若已扣过就不再动
                    if (_pre_dec - _post) < 0.5 * _mv:
                        if isinstance(_cd, list):
                            _cd[idx] -= _mv
                        else:
                            _cd[idx] = _cd.get(idx, 0) - _mv
                        STATS["ledger_repair"] = STATS.get("ledger_repair", 0) + 1
                    else:
                        STATS["ledger_repair_skip"] = STATS.get("ledger_repair_skip", 0) + 1
        except Exception:                  # noqa: BLE001
            pass
        if STATS["err_finish"] <= 5:
            print(f"[preble] finish 失败 {type(e).__name__}: {e}", flush=True)

    # FAIL_PROP（①）：只有**成功**的请求才写入 L2 的前缀知识。
    # 原来失败也写，导致"引擎从没见过这个前缀"却被标记为见过 ⇒ 后续误判亲和。
    if ok:
        if HITMODE == "token" or ROUTE_MODE == "rank":
            _remember_tokens(idx, input_ids)
        HISTORY.append((prompt, idx))
        if len(HISTORY) > HISTORY_MAX:
            HISTORY.pop(0)

    STATS["n"] += 1
    if STATS["n"] % 20 == 0:
        print(f"[preble] n={STATS['n']} policy={POLICY_NAME} fed_hits={STATS['hits_fed']} "
              f"guard={STATS.get('guard_override', 0)} "
              f"err(s/f/w)={STATS['err_select']}/{STATS['err_finish']}/{STATS['err_forward']}",
              flush=True)

    if not ok:
        # 超时用 504，其余用 502 —— 让状态码本身就能被判类（不必解析响应体）
        _code = 504 if err_kind == "timeout" else 502
        return JSONResponse({"ok": False, "error": err_msg, "err_kind": err_kind,
                             "engine": idx, "url": RUNTIMES[idx],
                             "preble_pick": int(sel_idx), "final_pick": int(idx),
                             "guard_over": bool(idx != sel_idx),
                             "inflight_dispatch": _infl_dispatch},
                            status_code=_code)

    return JSONResponse({
        "ok": True, "text": [txt], "url": RUNTIMES[idx],
        # P1 三态：前缀候选 / 上游 Preble 选择 / 护栏后的最终引擎
        "dispatch_cand": _cand, "cand_rates": _cand_rates,
        "preble_pick": int(sel_idx), "final_pick": int(idx),
        "guard_over": bool(idx != sel_idx),
        "inflight_dispatch": _infl_dispatch, "inflight_done": _infl_done,
        "finish_reason": out.get("finish_reason"),
        "completion_tokens": out.get("completion_tokens"),
        "preble_runtime": idx, "preble_policy": POLICY_NAME,
        "preble_hit_rates": [round(v, 3) for v in hit_rates],
        # 负载感知改派：本请求派发瞬间的最大在飞数（真实排队信号）
        "inflight_max": max(INFLIGHT) if INFLIGHT else 0,
        "preble_highest": highest,
    })


@app.get("/stats")
def stats_ep():
    """P0-4：派发器内部开销（ms）p50/p99。"""
    def _pc(v):
        if not v:
            return {"n": 0}
        w = sorted(v)
        n = len(w)
        return {"n": n,
                "p50": round(w[min(n - 1, int(0.5 * n))], 4),
                "p99": round(w[min(n - 1, int(0.99 * n))], 4),
                "max": round(w[-1], 4)}
    return JSONResponse({
        "policy": POLICY_NAME,
        "compute_hit_rates_ms": _pc(STATS.get("t_hitrates", [])),
        "select_runtime_ms": _pc(STATS.get("t_select", [])),
        "guard_override": STATS.get("guard_override", 0),
        "guard_ledger_fix": STATS.get("guard_ledger_fix", 0),
        "n": STATS.get("n", 0),
        "ok": STATS.get("ok", 0), "fail": STATS.get("fail", 0),
        "timeout": STATS.get("timeout", 0),
        "err_finish": STATS.get("err_finish", 0),
        "err_select": STATS.get("err_select", 0),
        "ledger_repair": STATS.get("ledger_repair", 0),
        "ledger_repair_skip": STATS.get("ledger_repair_skip", 0),
        "per_engine": ENG_STATS,
    })


@app.get("/ledger")
def ledger_ep():
    """LEDGER（②）：把记账暴露出来，供"账本是否回到初值"的测试断言。"""
    d = {"inflight": list(INFLIGHT), "topo_load": list(TOPO_LOAD)}
    try:
        d["least_outstanding"] = list(ROUTER.outstanding_requests)
    except Exception:                      # noqa: BLE001
        d["least_outstanding"] = None
    if SCHED is not None:
        try:
            d["decode_len_per_gpu"] = [round(float(x), 3) for x in
                                       SCHED.histogram.current_decode_lengths_per_gpu]
        except Exception:                  # noqa: BLE001
            d["decode_len_per_gpu"] = None
        try:
            d["per_gpu_load"] = [int(v) for v in SCHED.per_gpu_load.values()]
        except Exception:                  # noqa: BLE001
            d["per_gpu_load"] = None
        # LEDGER（补充验收③）：custom 的其它状态也要能在测试里断言
        try:
            d["per_node_total_decode_sum"] = round(
                float(sum(getattr(SCHED.histogram, "per_node_total_decode_lengths", {}).values())), 3)
        except Exception:                  # noqa: BLE001
            d["per_node_total_decode_sum"] = None
        try:
            d["n_hist_nodes"] = len(getattr(SCHED.histogram, "histogram", {}))
        except Exception:                  # noqa: BLE001
            d["n_hist_nodes"] = None
        try:
            d["n_gpu_alloc_nodes"] = len(getattr(SCHED, "gpu_allocations", {}))
        except Exception:                  # noqa: BLE001
            d["n_gpu_alloc_nodes"] = None
        try:
            d["cache_alloc_size_per_gpu"] = [round(float(SCHED.cache.allocated_size(g)), 3)
                                             for g in range(N)]
        except Exception:                  # noqa: BLE001
            d["cache_alloc_size_per_gpu"] = None
        try:
            d["avg_topt_samples"] = [len(x) for x in SCHED.avg_topt_per_gpu]
        except Exception:                  # noqa: BLE001
            d["avg_topt_samples"] = None
    d["stats_finish"] = {"err_finish": STATS.get("err_finish", 0),
                         "ledger_repair": STATS.get("ledger_repair", 0),
                         "ledger_repair_skip": STATS.get("ledger_repair_skip", 0)}
    return JSONResponse(d)


@app.get("/health")
def health():
    return {"status": "ok", "policy": POLICY_NAME, "runtimes": RUNTIMES,
            "feed_hits": FEED_HITS, "history": len(HISTORY), "stats": STATS}


@app.get("/debug_sched")
def debug_sched():
    """只读诊断：把 Preble 调度器的内部状态吐出来。
    用来判断"为什么 argmin 总是选 0"——大概率是 avg_topt_per_gpu 为空导致 cost=nan。"""
    if SCHED is None:
        return JSONResponse({"mode": "not_custom"})
    try:
        alloc = SCHED.histogram.current_allocation_per_gpu()
    except Exception as e:  # noqa: BLE001
        alloc = f"{type(e).__name__}: {e}"
    def _num(a):
        try:
            f = float(a)
            return None if f != f else round(f, 3)     # nan -> null
        except Exception:
            return str(a)
    return JSONResponse({
        "policy": POLICY_NAME,
        "topt_samples_per_gpu": [len(x) for x in SCHED.avg_topt_per_gpu],
        "allocation_per_gpu": [_num(a) for a in alloc] if isinstance(alloc, list) else alloc,
        "per_gpu_load": dict(SCHED.per_gpu_load),
        "n_hist_nodes": len(SCHED.histogram.histogram),
        "n_gpu_alloc_nodes": len(SCHED.gpu_allocations),
        "enable_eviction": bool(SCHED.enable_eviction),
        "enable_rebalancing": bool(SCHED.enable_rebalancing),
    })



if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=int(os.environ.get("PREBLE_PORT", "8080")))
    ap.add_argument("--host", default="0.0.0.0")
    a = ap.parse_args()
    print(f"[preble-balancer] policy={POLICY_NAME} feed_hits={FEED_HITS} "
          f"runtimes={RUNTIMES} port={a.port}", flush=True)
    uvicorn.run(app, host=a.host, port=a.port, log_level="warning")
