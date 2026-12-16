# -*- coding: utf-8 -*-
"""Balancer：调度（结构优先级 + 老化）→ 派发（DualMap 双哈希两候选）→ 代理到引擎。

只依赖标准库。

一次 `/generate`：
1. 包成 Slot 入队（带结构签名 s/b/m）；
2. 调度线程按优先级排序，用 DualMap 选候选实例；实例有空位才派发，否则留队；
3. 派发后置 `slot.url` 并唤醒调用方；
4. 调用方代理转发，返回结果，并释放该实例的在途计数。
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import sys
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

_PKG = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for _p in (_PKG, os.path.join(_PKG, "Kairos"), os.path.join(_PKG, "Kairos", "serving")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from framework.v2.scheduler import Pending, order, set_load, get_load  # noqa: E402



# ---- P0 闸门哨兵：证明 ../dispatch/balancer.py 被真正加载 ----
# 用途：防止"以为在跑当前代码，实际跑到了旧版本/别的文件"。
# 与 Ceres_sw 的 /tmp/sentinel_import.txt 对应。
def _write_sentinel():
    try:
        import hashlib
        import time
        h = hashlib.md5(open(__file__, "rb").read()).hexdigest()[:12]
        with open("/tmp/sentinel_kairos.txt", "a", encoding="utf-8") as f:
            f.write(f"{__file__} sha={h} pid={os.getpid()} t={time.time():.3f}\n")
    except Exception:
        pass


_write_sentinel()


class Slot:
    __slots__ = ("pending", "prompt", "max_tokens", "sig", "url", "event",
                 "assigned_at", "enqueued_at", "temperature", "stop", "w")

    def __init__(self, key, prompt, max_tokens, sig, s, b, m, temperature=0.0,
                 stop=None, w=0, a=0):
        # w = 预估总 token 数（工作量维度，§169）。旧签名没有 w=，默认 0。
        # a = 已完成步数（LAS_ATTAINED，R56）。旧签名没有 a=，默认 0。
        self.pending = Pending(key=key, s=s, b=b, m=m, w=int(w or 0), a=int(a or 0))
        self.w = int(w or 0)
        self.prompt = prompt
        self.max_tokens = max_tokens
        self.temperature = temperature
        self.stop = stop or []
        self.sig = sig
        self.url = None
        self.event = threading.Event()
        self.assigned_at = 0.0
        self.enqueued_at = time.time()


def _parse_sig(sig: str):
    """解析签名。w= 是"预估总 token 数"（工作量维度，§169）。

    向后兼容：没有 w= 的旧签名返回 w=0，此时 struct_priority 退回按 s 排序。
    """
    s, b, m, w = 2, 1, 0, 0
    for part in (sig or "").split("|"):
        if part.startswith("s="):
            s = int(part[2:] or 2)
        elif part.startswith("b="):
            b = int(part[2:] or 1)
        elif part.startswith("m="):
            m = int(part[2:] or 0)
        elif part.startswith("w="):
            try:
                w = int(part[2:] or 0)
            except ValueError:
                w = 0
    return s, b, m, w


def _parse_attained(sig: str) -> int:
    """LAS_ATTAINED：从签名里取 a=（本请求已完成步数）。缺失时为 0。"""
    for part in (sig or "").split("|"):
        if part.startswith("a="):
            try:
                return max(0, int(part[2:] or 0))
            except ValueError:
                return 0
    return 0


# ============================================================================
# ServiceModel —— 四模块共享的"请求要多久"（目标第 2 步 P1）
#
# 替代原来在 Balancer 里内联的两点法：
#   旧：取 token 最大/最小的两个观测点解 a+b*t，其余样本丢弃；写入是覆盖式，
#       没有置信度，探测值被在线值直接顶掉。
#   新：最小二乘用上全部样本；探测值作为**先验**，按样本数加权融合；
#       暴露 confidence 供调用方决定要不要信。
#
# 融合公式（连续，无阈值分档）：
#   w = n / (n + k_prior)
#   fixed   = w*观测 + (1-w)*先验
#   per_tok = w*观测 + (1-w)*先验
#
# 消费方：LAS（算 workload）、DualMap（算 busy_until/service）、LTS（算缓存节省）。
# 三者从此用同一个数 —— 这是诊断 D-2 的修复。
# ============================================================================
class ServiceModel:
    __slots__ = ("prior", "post", "obs", "k_prior", "k_min")

    def __init__(self, k_prior: int = 20, k_min: int = 3):
        self.prior = {}          # url -> (fixed, per_tok)     探测值
        self.post = {}           # url -> (fixed, per_tok, n)  在线拟合
        self.obs = {}            # url -> [(tokens, elapsed)]
        self.k_prior = max(1, int(k_prior))
        self.k_min = max(2, int(k_min))

    def set_prior(self, url: str, fixed: float, per_tok: float) -> None:
        """探测结果作为先验。两者都为 0 表示"没有信息"。"""
        self.prior[url] = (float(fixed), float(per_tok))

    def has_prior(self, url: str) -> bool:
        f, p = self.prior.get(url, (0.0, 0.0))
        return (f > 0 or p > 0)

    def observe(self, url: str, tokens: float, elapsed: float) -> None:
        if tokens <= 0 or elapsed <= 0:
            return
        lst = self.obs.setdefault(url, [])
        lst.append((float(tokens), float(elapsed)))
        if len(lst) > 64:
            del lst[:-64]
        self._refit(url)

    def _refit(self, url: str) -> None:
        pts = self.obs.get(url) or []
        n = len(pts)
        if n < self.k_min:
            return
        ts = [p[0] for p in pts]
        es = [p[1] for p in pts]
        t_mean = sum(ts) / n
        e_mean = sum(es) / n
        num = sum((t - t_mean) * (e - e_mean) for t, e in pts)
        den = sum((t - t_mean) ** 2 for t in ts)
        if den <= 1e-9:
            return
        b = num / den
        a = e_mean - b * t_mean
        if b > 0 and a >= 0:
            self.post[url] = (a, b, n)

    def confidence(self, url: str) -> float:
        """0~1：在线观测占多大权重。"""
        o = self.post.get(url)
        n = o[2] if o else 0
        return n / float(n + self.k_prior)

    def est(self, url: str, tokens: float):
        """返回预计服务时间；完全没有信息时返回 None。"""
        tokens = max(0.0, float(tokens))
        p_fix, p_pt = self.prior.get(url, (0.0, 0.0))
        o = self.post.get(url)
        if o is None:
            if p_fix > 0 or p_pt > 0:
                return p_fix + tokens * p_pt
            return None
        a, b, n = o
        w = n / float(n + self.k_prior)
        fix = w * a + (1.0 - w) * p_fix
        pt = w * b + (1.0 - w) * p_pt
        if pt <= 0:
            pt = b
        return fix + tokens * pt


class Balancer:
    def __init__(self, engine_urls, aging: float = 0.0, seq_cap: int = 4,
                 dispatch: str = "dualmaps", dispatch_key: str = "struct+rid"):
        # 派发逻辑全部在本文件的 _pick_url 里实现；
        # 不引入基线（Ceres）的 Dispatcher/RRDispatcher，避免"把基线机制搬进我们系统"。
        self.dispatch_key = dispatch_key
        self.aging = aging
        self.seq_cap = seq_cap
        self.dispatch = dispatch          # dualmaps | least
        # 准入方式：per_engine（按各引擎真实并发容量）| uniform（一律按 seq_cap，对照组）
        # 实测：按"在途上限=引擎并发数"的准入反而更慢（弱引擎没有排队缓冲，GPU 会空转），
        # 所以默认用 uniform（所有引擎同样在途上限，靠引擎自己的调度器排队）
        # D-1 修复（P3）：默认用**探测到的容量**（capacitated）。
        # 原来默认 "uniform" 会让 PROBE_STARTUP 探测出的每引擎容量被完全忽略，
        # 统一按 seq_cap 判定 —— "探测了却不用"是缺陷，不是设计选择。
        # uniform 保留为显式消融（CERES_ADMISSION=uniform），仅用于对照实验。
        self.admission = os.environ.get("CERES_ADMISSION", "capacitated")
        self.lock = threading.Lock()
        self.queue = []
        self.task_engines = {}  # tid -> (engines, ts)
        self.inflight = {u: 0 for u in engine_urls}
        # DualMap v2 用：在途请求的 token 工作量（按 max_tokens 估），以及轮询指针
        self.inflight_work = {u: 0 for u in engine_urls}
        self._rr_cursor = -1
        # decision-cost counters (vs Kairos 8ms priority / 4.1ms dispatch)
        self._perf = {"order_us": 0.0, "pick_us": 0.0, "n": 0,
                      "adm_us": 0.0, "inflight_sum": 0.0, "ticks": 0}
        self._adm_samples = []
        self.stats = {"enqueued": 0, "dispatched": 0, "blocked": 0, "done": 0,
                      "forced": 0, "rejected": 0,
                      "pick_primary": 0, "pick_fallback": 0, "pick_none": 0,
                      "las_dispatch": 0, "las_reordered": 0,
                      "las_distinct_s_max": 0, "las_cross_class_waits": 0,
                      "dm_rr": 0, "dm_dev": 0, "dm_kv": 0}
        self.served_tokens = {u: 0 for u in engine_urls}
        # 每个引擎的服务时间 EWMA（秒/请求）；CERES_DM_LAT=1 时用它算完成时间成本
        self.svc_ewma = {u: 0.0 for u in engine_urls}
        # 每引擎最快的一次"每 token 耗时"。排队只会让它变大、不会变小，
        # 所以它是"固有速度"的干净估计，不受负载污染（见拆解文档 §138）。
        self.svc_min = {u: 0.0 for u in engine_urls}
        # DEAD_ENGINE_FIX (R31)：连续失败计数（供健康判断/可观测性）
        self.consec_fail = {u: 0 for u in engine_urls}
        # ---- DualMap 的结构性改进：affine 服务模型 ----
        # 依据（拆解文档 §158）：现有 cost = work/rate 假设"服务时间正比于 token 数"，
        # 但慢机有 6s 固定开销，短请求的相对代价被严重低估、长请求被高估。
        # 这里显式维护 est_service(u, tok) = fixed(u) + tok * per_tok(u)：
        #   svc_fixed[u]  : 观测到的最小 elapsed（小 token 时接近固定开销）
        #   svc_pertok[u] : 观测到的最小 per-token 时间（大 token 时接近斜率）
        self.svc_fixed = {u: 0.0 for u in engine_urls}
        self.svc_pertok = {u: 0.0 for u in engine_urls}
        # 四模块共享的服务时间模型（P1）：融合探测先验与在线观测
        self.service_model = ServiceModel(
            k_prior=int(os.environ.get("CERES_SM_K_PRIOR", "20")),
            k_min=int(os.environ.get("CERES_SM_K_MIN", "3")))
        self.svc_obs = {u: [] for u in engine_urls}   # 最近若干次 (tokens, elapsed)
        # ---- DualMap 结构性改造（186）----
        # 请求大小历史：用于 (a) 估计"排空时的平均请求大小"，
        # (b) 给 DM_CHEAP 提供自适应分位数阈值（取代固定 96 tok）。
        from collections import deque as _dq
        self._tok_hist = _dq(maxlen=64)
        # 平局打破计数器（P5 的单一出口在成本相同时总是选第一个引擎，
        # 会导致 8010 拿到约 2.8 倍的负载。用递增计数器轮转打破平局。）
        self._tie_seq = 0
        # 启动探测完成的信号：do_POST 会等它，避免探测期间连接失败
        import threading as _th
        self._probe_done = _th.Event()
        self._probe_done.set()   # 默认视为已完成（未开启探测时）
        # P0 打点：每个引擎被派发了多少次（用于验证"H1 只用少数引擎"）
        self.pick_hist = {u: 0 for u in engine_urls}
        # 诊断：pick_none 时刻的"已用槽位/总槽位"（判断是真空满还是记账错误）
        self.blocked_probe = {"n": 0, "used": 0, "cap": 0, "min_used": 10**9}
        self.served_time = {u: 0.0 for u in engine_urls}
        self._seq = 0
        # 引擎侧真实状态（Kairos 的"内存感知"就靠这个）：每 300ms 拉一次 /metrics
        self.engine_waiting = {u: 0.0 for u in engine_urls}
        self.engine_kv = {u: 0.0 for u in engine_urls}
        # TIMESLOT_BASELINE (R34)：复刻基线 Ceres-main 的派发策略，用于公平对照。
        #
        # 基线 `select_req_and_decide_llm` 每 0.1s 做三件事：
        #   1) 按优先级排序取队首（对应我们的 LAS 队列，已由 scheduler 负责）
        #   2) 跳过 metrics 报 waiting 的引擎
        #   3) 基线的容量预留接口（基线的容量预留逻辑）：把请求的**预测时长**映射到 0.1s 时间槽上
        #      做 KV 预留；成功的引擎里选 预测峰值 KV 最小的那台
        #
        # 这里只复刻"选哪台引擎"这部分（2 和 3），优先级排序由调用方负责。
        self._ts_slots = {}                      # url -> {slot_idx: 已占用数}
        # TIMESLOT_RELEASE (R34)：预留必须在请求完成时释放。
        #
        # 基线 Ceres-main 在请求结束时调 基线的容量预留组件.基线的预留释放，
        # 把该请求占的时间槽还回去。我最初的复刻**没有释放**，于是：
        #   槽位只增不减 → 所有引擎很快"全满" → _ts_pick 返回 None → 请求无限排队
        # 实测后果：p90 = 9.91s（比 rr 的 3.29s 还差 3 倍），根本不像基线。
        # 这里按 url 维护一个 FIFO 列表，release 时弹出最早的那笔预留。
        self._ts_res = {}                        # url -> [(start_idx, n_slots), ...]
        try:
            self._ts_len = float(os.environ.get("CERES_TS_SLOT", "0.1"))
        except (TypeError, ValueError):
            self._ts_len = 0.1
        if self._ts_len <= 0:
            self._ts_len = 0.1
        # 逐引擎并发容量（异构实验用）：CERES_SEQ_CAPS="8,8,2,2"，按引擎顺序对齐
        caps_env = [x for x in os.environ.get("CERES_SEQ_CAPS", "").split(",") if x.strip()]
        self.engine_cap = {}
        for i, u in enumerate(engine_urls):
            try:
                self.engine_cap[u] = int(caps_env[i % len(caps_env)]) if caps_env else seq_cap
            except (ValueError, IndexError):
                self.engine_cap[u] = seq_cap
        if os.environ.get("CERES_ENGINE_METRICS", "1") == "1":
            threading.Thread(target=self._metrics_loop, daemon=True).start()
        threading.Thread(target=self._schedule_loop, daemon=True).start()

    # ---- 引擎侧指标轮询
    def _poll_metrics(self):
        for u in list(self.engine_waiting):
            try:
                with urllib.request.urlopen(u.rstrip("/") + "/metrics", timeout=0.3) as r:
                    text = r.read().decode("utf-8", "replace")
            except Exception:
                continue
            waiting = kv = None
            for line in text.splitlines():
                if line.startswith("vllm:num_requests_waiting"):
                    try:
                        waiting = float(line.rsplit(" ", 1)[1])
                    except (IndexError, ValueError):
                        pass
                elif line.startswith("vllm:kv_cache_usage_perc"):
                    try:
                        kv = float(line.rsplit(" ", 1)[1])
                    except (IndexError, ValueError):
                        pass
            with self.lock:
                if waiting is not None:
                    self.engine_waiting[u] = waiting
                if kv is not None:
                    self.engine_kv[u] = kv

    def _metrics_loop(self):
        while True:
            try:
                self._poll_metrics()
            except Exception:
                pass
            time.sleep(0.3)

    # ---- 入队
    def submit(self, prompt: str, max_tokens: int, sig: str, temperature: float = 0.0, stop=None) -> Slot:
        with self.lock:
            self._seq += 1
            s, b, m, w = _parse_sig(sig)
            slot = Slot(str(self._seq), prompt, max_tokens, sig, s, b, m, temperature, stop, w,
                        _parse_attained(sig))
            self._tok_hist.append(int(max_tokens or 0))
            self.queue.append(slot)
            self.stats["enqueued"] += 1
            return slot

    # ---- 调度
    def _lane_urls(self, slot: Slot):
        """成本车道：短/长请求限定到不相交的引擎集合。
        CERES_LANES="0,1,2|3" → 短请求（预算<=128）只用 0,1,2；长请求只用 3。"""
        spec = os.environ.get("CERES_LANES", "")
        if "|" not in spec:
            return None
        left, right = spec.split("|", 1)
        urls = sorted(self.inflight)
        idx = [int(x) for x in left.split(",") if x.strip().isdigit()]
        idy = [int(x) for x in right.split(",") if x.strip().isdigit()]
        short_lane = [urls[i] for i in idx if i < len(urls)]
        long_lane = [urls[i] for i in idy if i < len(urls)]
        lane = short_lane if int(slot.max_tokens) <= 128 else long_lane
        return lane or None

    # 说明：prefix / p2c / cost-lane / fallback=work 四种实验分支已从 CLI 移除，
    # 它们在本项目中均未取得正收益（见《四模块机制与总贡献拆解》§11-§17）。
    # 代码暂时保留以便复现历史实验，但正常配置下不可达。
    def _pick_url(self, slot: Slot):
        _t0 = time.perf_counter()
        _url = self._pick_url_inner(slot)
        self._perf["pick_us"] += (time.perf_counter() - _t0) * 1e6
        self._perf["n"] += 1
        if _url is not None:
            self.pick_hist[_url] = self.pick_hist.get(_url, 0) + 1
        if self._perf["n"] % 200 == 0:
            _n = self._perf["n"]
            _s = sorted(self._adm_samples)
            _adm_p90 = _s[int(0.9 * (len(_s) - 1))] if _s else 0.0
            print(f"[perf] n={_n} "
                  f"order_us={self._perf['order_us']/max(1,_n):.1f} "
                  f"pick_us={self._perf['pick_us']/max(1,_n):.1f} "
                  f"pick_none={self.stats.get('pick_none',0)} "
                  f"({100.0*self.stats.get('pick_none',0)/max(1,_n):.1f}%) "
                  f"adm_us={self._perf['adm_us']/max(1,self.stats.get('dispatched',1)):.0f} "
                  f"adm_p90={_adm_p90:.0f} "
                  f"inflight={self._perf['inflight_sum']/max(1,self._perf['ticks']):.1f} "
                  # QUEUE_LEN_DBG (R45)：队列长度与派发尝试次数。
                  # 用来分离两种过饱和解释：(a) 准入循环吞吐塌陷（q 长且 n 涨得慢）
                  # (b) 引擎侧排队（q 长但 n 涨得快）。
                  f"q={len(self.queue)} "
                  f"ticks={self._perf['ticks']} "
                  f"blk_used={self.blocked_probe['used']}/{self.blocked_probe['cap']} "
                  f"blk_min={self.blocked_probe['min_used'] if self.blocked_probe['n'] else -1} "
                  f"slow_def={self.stats.get('slow_deferred', 0)} "
                  f"svcmin_dbg[" + " ".join(
                      f"{u.rsplit(':',1)[-1]}={v*1e6:.0f}"
                      for u, v in sorted(self.svc_min.items())) + "] "
                  f"dist[" + " ".join(
                      f"{u.rsplit(':',1)[-1]}={100*v/max(1,sum(self.pick_hist.values())):.0f}%"
                      for u, v in sorted(self.pick_hist.items())) + "]", flush=True)
        return _url

    # STALL_WATCHDOG (R62)：把"静默挂起"变成可诊断事件。
    #
    # 现象（R45、R61 各一次）：frontend 起来了，但 balancer 一条 [perf] 都没有，
    # 队列里有请求却一个都没派出去 —— 日志里**完全看不出原因**
    # （caps？waiting？还是 _pick_url 一直返回 None？）。
    #
    # 这里每 30 秒检查一次：若"队列非空且自上次检查以来没有任何派发"，
    # 就打一行 [stall]，把当时的 caps / inflight / waiting / kv 全部倒出来。
    # 目的是让下一次发生时**能定位**，而不是继续靠猜。
    def _stall_check(self):
        now = time.time()
        last = getattr(self, "_stall_last", None)
        if last is None:
            self._stall_last = (now, self.stats.get("dispatched", 0))
            return
        last_t, last_d = last
        if now - last_t < 30.0:
            return
        d_now = self.stats.get("dispatched", 0)
        q = len(self.queue)
        if q > 0 and d_now == last_d:
            _caps = {u.rsplit(":", 1)[-1]: self.engine_cap.get(u) for u in self.inflight}
            _inf = {u.rsplit(":", 1)[-1]: self.inflight.get(u, 0) for u in self.inflight}
            _wt = {u.rsplit(":", 1)[-1]: round(self.engine_waiting.get(u, 0.0), 1)
                   for u in self.inflight}
            _kv = {u.rsplit(":", 1)[-1]: round(self.engine_kv.get(u, 0.0), 2)
                   for u in self.inflight}
            print(f"[stall] q={q} dispatched={d_now} (30s 无进展) "
                  f"caps={_caps} inflight={_inf} waiting={_wt} kv={_kv} "
                  f"admission={os.environ.get('CERES_ADMISSION', '?')}", flush=True)
        self._stall_last = (now, d_now)

    def _pick_url_inner(self, slot: Slot):
        try:
            self._stall_check()
        except Exception:
            pass
        # 冷启动保护：吞吐估计还没稳定时，前 N 次按轮转派发，
        # 避免把请求集中打到慢机（异构集群上这是真实存在的风险）。
        # 更新负载信号（供 LAS 的多维度优先级自适应权重用，§184）
        # util = 总在飞 / 总容量；多维度模式的权重随它变化
        try:
            _tot = sum(self.inflight.values())
            _cap = sum(max(1, int(self.engine_cap.get(u, self.seq_cap)))
                       for u in self.inflight)
            set_load(_tot / float(max(1, _cap)))
        except Exception:
            pass

        # WARMUP_FIXED：修复冷启动保护的逻辑。
        #
        # 原实现用"轮转"：_cand = sorted(urls)[warm_n % len(urls)]
        # 引擎排序后慢机在最后一位，所以轮转必然每 4 个请求打到慢机 1 次。
        # 实测：WARMUP=8 -> 2 个请求派给慢机（各 8.5s）；
        #       WARMUP=16 -> 4 个。
        # 注释写的是"避免把请求集中打到慢机"，但轮转恰恰是"均匀地打到慢机"。
        # 目标（避开慢机）与手段（轮转）不一致。
        #
        # 修复为"最小 inflight"：慢机服务慢，它的 inflight 会自然累积，
        # 于是后续请求会避开它——不需要预先知道谁是慢机。
        _w = int(os.environ.get("CERES_DM_WARMUP", "0"))
        if _w > 0:
            self._warm_n = getattr(self, "_warm_n", 0) + 1
            if self._warm_n <= _w:
                _cands = [u for u in self.inflight
                          if self.inflight.get(u, 0) < max(1, int(self.engine_cap.get(u, self.seq_cap)))]
                if _cands:
                    # 先按 inflight 升序；并列时用"每 token 最快耗时"兜底
                    # （self.svc_min 是实例属性，此处一定可用；rates 在该位置尚未定义）
                    return min(_cands, key=lambda u: (self.inflight.get(u, 0),
                                                      self.svc_min.get(u, 0.0) or 0.0,
                                                      u))
        # ---- RR dispatch (= Parrot) : uniform rotation, ignore load info ----
        if self.dispatch == "rr":
            _urls = sorted(self.inflight)
            for _ in range(len(_urls)):
                self._rr_cursor = (self._rr_cursor + 1) % len(_urls)
                _u = _urls[self._rr_cursor]
                if self.inflight.get(_u, 0) < max(1, int(self.engine_cap.get(_u, self.seq_cap))):
                    return _u
            return None

        # DEAD_ENGINE_FIX (R31)：未知引擎的默认速率必须保守。
        #
        # 原来无数据的引擎一律按 900 tok/s 估，而实测快机约 210 tok/s
        # （per_tok 2.8ms）—— 于是"没测过的引擎"永远比"测过的引擎"便宜，
        # 冷启动/探测失败时会把它推成最优。这是"未知即最优"的方向性错误。
        #
        # 修复：默认值取"已知引擎里最慢的那个"；一个都没测到时才退回 900
        # （冷启动阶段全体同值，退化为公平竞争，不引入偏好）。
        _known_rates = [self.served_tokens[u] / self.served_time[u]
                        for u in self.inflight
                        if self.served_time[u] > 0.5 and self.served_tokens[u] > 0]
        _default_rate = min(_known_rates) if _known_rates else 900.0
        # COSTS_INIT_FIX (R34)：`costs` 必须在分支外初始化。
        #
        # 原来它只在 `dualmaps` 分支里赋值，但**公共尾部**（"工作大小感知派发"等）
        # 会无条件引用 costs。于是 `least` / `p2c` / `prefix` / `wrr` 四个分支
        # 每次请求都抛：
        #   schedule error: cannot access local variable 'costs' where it is not
        #   associated with a value
        # 实测：`--dispatch least` 跑 200 题，200 条 pred 全空、url 全空、acc 0.0%。
        # 而 argparse 的 choices 里恰恰有 least —— 也就是说这是一个
        # "入口可达、实现必崩"的既有缺陷，此前一直没被发现。
        costs = {}

        rates = {u: (self.served_tokens[u] / self.served_time[u]
                     if (self.served_time[u] > 0.5 and self.served_tokens[u] > 0)
                     else _default_rate)
                 for u in self.inflight}
        if self.dispatch == "p2c":
            # Power-of-two choices：保留"双哈希候选"这一特色，
            # 把"选择依据"换成【容量归一化的在飞负载】：
            #   load(u) = (在飞数 + 1) / 容量(u)
            # 这样 8 并发引擎上的 7 个在飞（87%）优于 2 并发引擎上的 2 个（100%）。
            urls = sorted(self.inflight)
            n = len(urls)
            h = int(hashlib.md5(f"{slot.sig}#{slot.pending.key}".encode()).hexdigest()[:8], 16)
            c1 = urls[h % n]
            c2 = urls[((h // n) + 1) % n]
            caps = self.engine_cap

            def _load(u):
                cap = max(1.0, float(caps.get(u, self.seq_cap)))
                return (self.inflight.get(u, 0) + 1) / cap

            primary = c1 if _load(c1) <= _load(c2) else c2
            self._p2c_pair = (c1, c2)
        elif self.dispatch == "prefix":
            # 前缀亲和：按提示前 80 字符哈希固定到某引擎，配合 vLLM 前缀缓存，
            # 让相同前缀的请求复用 KV，省掉 prefill。
            urls = sorted(self.inflight)
            h = int(hashlib.md5(str(slot.prompt)[:80].encode()).hexdigest()[:8], 16)
            primary = urls[h % len(urls)]
        elif self.dispatch == "least":
            # 按"实测吞吐"加权的负载，而不是单纯数在途请求：
            # 一个 2 并发的引擎和一个 8 并发的引擎，在途数相同但预计完成时间差 4 倍。
            primary = min(self.inflight,
                          key=lambda u: self.inflight.get(u, 0) / max(1e-6, rates.get(u, 900.0)))
        elif self.dispatch == "wrr":
            # 按吞吐比例分配（等价于"容量感知的加权轮询"）
            total = sum(rates.values()) or 1.0
            acc = 0.0
            h = int(hashlib.md5(str(slot.pending.key).encode()).hexdigest()[:8], 16) % 1000 / 1000.0
            primary = None
            for u in sorted(self.inflight):
                acc += rates.get(u, 1.0) / total
                if h <= acc:
                    primary = u
                    break
            primary = primary or sorted(self.inflight)[-1]
        elif self.dispatch == "timeslot":
            # TIMESLOT_BASELINE：完全走基线策略，**不回落到我们的任何机制**
            # （提前 return，避免后面的 DM_CHEAP / PREFER_FAST 等改写结果）
            _u = self._ts_pick(slot)
            return _u
        elif self.dispatch in ("dualmaps", "dualmaps2"):
            # DualMap v2：成本按"在途 token 数 ÷ 实测吞吐"估（不是数请求个数），
            # 且只在真的出现失衡时才介入，均衡时退回轮询——这样它不会比轮询更差。
            urls = sorted(self.inflight)
            # §95：DualMap 原来在"全部引擎"里按成本选，选中一个已满的引擎后
            # 只能退到回退链路，导致 pick_none 高、排队暴涨（实测排队 0.84s→2.85s）。
            # 这里先按 RR 的语义把候选限制在"有空位"的引擎里（可用 CERES_DM_FREEONLY=0 关闭）。
            if os.environ.get("CERES_DM_FREEONLY", "1") == "1":
                _free = [u for u in urls
                         if self.inflight.get(u, 0) < max(1, int(self.engine_cap.get(u, self.seq_cap)))]
                if _free:
                    urls = _free
            costs = {}
            # CERES_DM_LAT=1：改用"预计完成时间"（在飞数 x 服务时间 + 排队）。
            # 原因见拆解文档 §91：吞吐被 token 数污染，高负载会把请求推给慢机。
            _lat_mode = os.environ.get("CERES_DM_LAT", "0") == "1"
            _predict = os.environ.get("CERES_DM_PREDICT", "1") == "1"
            _svc_map = {}
            # ---- 结构性改进：affine 成本模型（CERES_DM_AFFINE=1）----
            # cost(u, req) = inflight(u) * est(u, avg_tok) + est(u, req_tokens)
            # 其中 est(u, t) = fixed(u) + t * per_tok(u)
            # 与旧模型（work/rate）的区别：显式区分"固定开销"与"边际成本"，
            # 因此能判断"短请求给慢机周转快"与"快机满载时慢机接大请求反而对"。
            _affine = os.environ.get("CERES_DM_AFFINE", "0") == "1"

            def _est(u, tok):
                # P1：优先用共享 ServiceModel（融合探测先验 + 在线观测）
                _v = self.service_model.est(u, tok)
                if _v is not None:
                    return _v
                # 完全没有信息时退回旧口径（保持行为可解释）
                fx = self.svc_fixed.get(u, 0.0)
                pt = self.svc_pertok.get(u, 0.0)
                if fx <= 0 and pt <= 0:
                    # UNKNOWN_PESSIMISTIC (R32)：完全没有信息的引擎按"已知最慢"估。
                    #
                    # 走过的弯路：R31 把默认速率从 900 tok/s 改成"已知引擎里最慢的速率"，
                    # 但**速率口径无法表示固定开销**。实测快机是 fixed=0.18s + 2.8ms/tok，
                    # 用速率表示要 0.54s/128tok；而按 1/per_tok=357 tok/s 去算只要 0.36s ——
                    # 于是"未知"仍然比"已测"便宜，DualMap 继续把流量推给没起来的引擎
                    # （实测 dist[8014=86%]、svcmin_dbg[8014=0]）。
                    #
                    # 正确做法：用 affine 口径（fixed + tok×per_tok）取所有已知引擎里的最大值。
                    # 这样"未知"永远不优于"已测"，只有在其他引擎都排满时才可能被选中 ——
                    # 既没有永久排除慢机，也没有让"未知"冒充最优。
                    _worst = None
                    for _u2 in self.inflight:
                        _f2 = self.svc_fixed.get(_u2, 0.0)
                        _p2 = self.svc_pertok.get(_u2, 0.0)
                        if _f2 > 0 or _p2 > 0:
                            _v2 = _f2 + tok * _p2
                            if _worst is None or _v2 > _worst:
                                _worst = _v2
                    if _worst is not None:
                        return _worst
                    return (tok + self.inflight_work.get(u, 0)) / max(1e-6, rates.get(u, 900.0))
                if pt <= 0:
                    pt = self.svc_min.get(u, 0.0) or 1e-3
                return fx + tok * pt

            # P5：成本必须在**全部引擎**上算。
            # 原来 FREEONLY 先把"已满"的引擎从 urls 剔除，导致下面的成本
            # 循环看不到它们 —— 于是"等快机 vs 用慢机"的比较根本没法做，
            # 只能无条件用慢机（或无条件排队）。
            _all_engines = list(self.inflight)
            for u in _all_engines:
                work = self.inflight_work.get(u, 0) + max(0, slot.max_tokens)
                # 成本 = 引擎自己报的排队数 + 我们估的在途工作量 / 实测吞吐
                if _predict:
                    # ---- 预测式成本 + 系统级尾部惩罚（186）----
                    # 与 affine 的差别：
                    #   1) 平均请求大小用**实测历史**，不是固定 128
                    #   2) busy_until 用实测平均服务时间外推
                    #   3) 加入尾部惩罚：若该引擎服务时间是"最快引擎"的
                    #      TAIL_RATIO 倍以上，额外惩罚 —— 因为把请求交给它
                    #      会直接推高全局 p99，而不只是拖慢这一个请求
                    _tok_hist_list = list(self._tok_hist)
                    _avg_tok = (sum(_tok_hist_list) / len(_tok_hist_list)
                                if _tok_hist_list else 128.0)
                    _svc_req = _est(u, max(0, slot.max_tokens))
                    _avg_svc = _est(u, _avg_tok)
                    # 量纲修正（P5）：engine_waiting 是 vLLM 的**排队请求数**，
                    # 不是秒。原来直接加到成本上（请求数 + 秒）量纲不一致，
                    # 导致成本排序失真、慢机永远选不中。
                    # 正确：排队时间 = (在飞请求数 + 排队请求数) × 平均服务时间
                    _waiting_n = float(self.engine_waiting.get(u, 0.0))
                    _busy = (self.inflight.get(u, 0) + _waiting_n) * _avg_svc
                    costs[u] = _busy + _svc_req
                    _svc_map[u] = _svc_req
                elif _affine:
                    # 该引擎"排空"所需时间 + 本请求的服务时间
                    _avg_tok = 128.0
                    _drain = ((self.inflight.get(u, 0)
                               + float(self.engine_waiting.get(u, 0.0)))
                              * _est(u, _avg_tok))
                    costs[u] = _drain + _est(u, max(0, slot.max_tokens))
                elif _lat_mode:
                    lat = self.svc_ewma.get(u, 0.0)
                    if lat <= 0:
                        known = [v for v in self.svc_ewma.values() if v > 0]
                        lat = (sum(known) / len(known)) if known else 1.0
                    costs[u] = (self.engine_waiting.get(u, 0.0)
                                + (self.inflight.get(u, 0) + 1) * lat)
                else:
                    costs[u] = (self.engine_waiting.get(u, 0.0)
                                + work / max(1e-6, rates.get(u, 900.0)))
            # 不确定性调整（P9）：ServiceModel 的置信度低时，成本估计不可靠。
            #
            # 为什么需要：P1 引入了 confidence()，但没有任何模块消费它 ——
            # 新引擎只有 2 个探测样本（confidence=0），跑了 20 个请求后是 0.5。
            # 如果不确定性不加区分，可能因为"新引擎看起来空闲"就派过去，
            # 而它的真实性能画像其实很模糊。
            #
            # 做法：cost *= (1 + w * (1 - confidence))。连续加权，不是阈值：
            #   · 确定（conf=1）：cost 不变
            #   · 完全不确定（conf=0）：cost × (1+w)，温和压制
            # 效果只在"部分引擎有观测、部分没有"时显现，全无观测时相对关系不变。
            if _predict and os.environ.get("CERES_DM_UNCERTAINTY", "1") == "1":
                try:
                    _uw = float(os.environ.get("CERES_DM_UNC_W", "0.15"))
                except (TypeError, ValueError):
                    _uw = 0.15
                if _uw > 0:
                    for u in list(costs):
                        _conf = self.service_model.confidence(u)
                        costs[u] = costs[u] * (1.0 + _uw * (1.0 - _conf))

            # 尾部惩罚（仅 predict 模式）：让"选慢机"承担 p99 风险，
            # 但**不是一票否决** —— 权重必须 < 1，否则慢机永远算不出更优，
            # 等价于"禁用慢机"（那就是歪门邪道）。
            #
            # 为什么需要 TAIL_WEIGHT：若权重 = 1，在容量 8 的快机集群里，
            # 慢机（9x）要等快机排到 12 个才可能更优，实际永不发生。
            # 取 0.3 后，快机排队很深时慢机才会被选中 —— 这才是"最后手段"。
            if _predict and _svc_map:
                _fastest = min(_svc_map.values())
                _tail_ratio = float(os.environ.get("CERES_DM_TAIL_RATIO", "3.0"))
                _tail_w = float(os.environ.get("CERES_DM_TAIL_WEIGHT", "0.3"))
                if _fastest > 0 and _tail_w > 0:
                    for u, _sv in _svc_map.items():
                        _excess = _sv - _tail_ratio * _fastest
                        if _excess > 0:
                            costs[u] = costs.get(u, 0.0) + _tail_w * _excess

            vals = sorted(costs.values())
            med = vals[len(vals) // 2] if vals else 0.0
            spread = (vals[-1] / med) if med > 1e-9 else 1.0
            max_wait = max((self.engine_waiting.get(u, 0.0) for u in urls), default=0.0)
            kv_hi = float(os.environ.get("CERES_DM_KV_HI", "0.9"))
            over = [u for u in urls if self.engine_kv.get(u, 0.0) > kv_hi]
            # 只有"真的有人排队"时才偏离轮询：队列空时任何偏离都会引入抖动（实测 +1%）
            # 默认改为"始终按成本选"（wait=0）：异构集群上这是有收益的模式；
            # 同构集群上与轮询持平（实测差异在 1% 内）。
            trigger = float(os.environ.get("CERES_DM_WAIT", "0"))
            if over and len(over) < len(urls):
                # 显存快满的引擎先排除（论文里的"内存感知"）
                cand = [u for u in urls if u not in over]
                primary = min(cand, key=lambda u: costs[u])
                self.stats["dm_kv"] += 1
            elif max_wait < trigger:
                self._rr_cursor = (self._rr_cursor + 1) % len(urls)
                primary = urls[self._rr_cursor]
                self.stats["dm_rr"] += 1
            elif spread < float(os.environ.get("CERES_DM_SPREAD", "0")):
                self._rr_cursor = (self._rr_cursor + 1) % len(urls)
                primary = urls[self._rr_cursor]
                self.stats["dm_rr"] += 1
            else:
                # 有积压：按"容量归一化负载"选（不是简单避开慢引擎）。
                # 8 并发和 2 并发的引擎，正确做法是按 8:2 分配，而不是全压到强的那台。
                # DualMap：两个独立哈希各给一个候选，只在候选对里比成本。
                # （原来还有一次"按在途条数/容量"的选择，但结果总被下面这行覆盖，
                #   属于死代码，已清理：costs 才是论文里声明的成本口径。）
                _pool = _all_engines or urls
                h = int(hashlib.md5(f"{slot.sig}#{slot.pending.key}".encode()).hexdigest()[:8], 16)
                # PAIR_DISTINCT_FIX (R31)：双哈希必须给**两个不同**的候选。
                #
                # 原来 c2 的下标是 (h//len+1) % len。len=2 时它与 h%2 会相等
                # （h=1 → c1=c2=下标1；h=2 → c1=c2=下标0），于是约一半的请求
                # 根本没有成本比较，被哈希强行钉在同一台引擎上。
                # 实测后果：2 引擎（1 快 1 死）下死引擎仍能拿到约 50% 的流量，
                # 即便成本模型已经正确判断它更贵 —— 破坏了"按成本选"的前提。
                #
                # 修复：第二个下标在"除 i1 之外的 n-1 个"里取，保证 i2 != i1。
                # 候选仍由哈希决定（保持分散性），只是保证互不相同。
                # P2C_SMALL_N —— 已回退（R35 实测该改动使 p90 恶化）。
                #
                # 曾经的假设：n=4 时两个随机候选常不含最空的那台，比"全局最小"多出噪声。
                # 于是把候选 B 换成贪婪臂（全局最小成本），期望 min(A,B) ≡ 全局最优、
                # 从而不劣于 least。
                #
                # 实测（λ=32/48，各 1 次，4 引擎 3 快 1 慢）：
                #   λ=32: p90 3.13s → 3.62s（恶化 16%）
                #   λ=48: p90 4.93s → 4.66s（仅好 5%）
                # 而 least 在 λ=32/48 分别是 3.00s / 4.56s，仍然更优。
                #
                # 结论：**P2C 的随机性不是噪声，而是抗羊群效应（anti-herding）。**
                # 贪婪臂永远选当前最便宜的那台，4 台引擎会因同步初始化而"撞"在一起，
                # 形成排队冲撞；随机候选天然把请求错开。
                # **单步决策不劣，不代表排队动力学不劣** —— 这是排队系统里的经典陷阱。
                #
                # 按目标第 2 条（无效改动应回退，不保留为默认路径），恢复随机双候选。
                _n = len(_pool)
                i1 = h % _n
                if _n > 1:
                    i2 = (i1 + 1 + (h // _n) % (_n - 1)) % _n
                else:
                    i2 = i1
                c1 = _pool[i1]
                c2 = _pool[i2]
                primary = c1 if costs.get(c1, 1e9) <= costs.get(c2, 1e9) else c2
                if os.environ.get("CERES_PICK_DBG", "0") == "1":
                    # PICK_DBG：临时诊断，打印每一对候选的成本（默认关）
                    _dbg = {u.rsplit(":", 1)[-1]: round(costs.get(u, -1), 4) for u in costs}
                    _sm = {u.rsplit(":", 1)[-1]: round(v, 4) for u, v in _svc_map.items()}
                    _wt = {u.rsplit(":", 1)[-1]: self.engine_waiting.get(u, 0.0)
                           for u in costs}
                    _inf = {u.rsplit(":", 1)[-1]: self.inflight.get(u, 0) for u in costs}
                    print(f"[pick] pool={[u.rsplit(':',1)[-1] for u in _pool]} "
                          f"costs={_dbg} svc_req={_sm} waiting={_wt} inflight={_inf} "
                          f"avg_tok={_avg_tok:.0f} -> {primary.rsplit(':',1)[-1]}", flush=True)
                self.stats["dm_dev"] += 1
        else:
            # 兜底：按在飞条数最少选（本地实现，不依赖基线组件）
            # PREFIX_AFFINITY（SPS 第四步 / Preble 思路）：
            # least 只在"在途数相同"时才有自由度，这里把这份自由度用来做**键粘连**：
            #   同一个 reuse_key 尽量送到同一台引擎 => 命中该引擎的前缀缓存。
            # 这把 LTS 的"进程内键复用"扩展成"集群级键复用"。
            # 注意：只有在**并列**时才用亲和打破，绝不为了亲和而牺牲负载均衡。
            # 默认关闭：只有显式 CERES_PREFIX_AFF=1 时才启用键粘连，
            # 以免污染"纯 least"的对照实验。
            _kfp = (str(getattr(self, "_cur_k", "") or "")
                    if os.environ.get("CERES_PREFIX_AFF", "0") == "1" else "")
            _owner = getattr(self, "_KEY_OWNER", None)
            if _owner is None:
                self._KEY_OWNER = {}
                _owner = self._KEY_OWNER

            # DISPATCH_SCORE（鲁棒性增强）：least 的打分维度可选。
            #
            #   count    = 按**在途条数**（原行为，默认）
            #   work     = 按**在途工作量 / 容量** —— 修正两个缺陷：
            #              ① 容量异构：cap=8 与 cap=1 的引擎不再被当成等价
            #              ② 工作量异构：8192-token 的请求不再与 128-token 的等价
            #   workrate = 再除以实测吞吐（token/s），同时修掉"速度异构"
            #
            # 三个变体都保留前缀亲和作为**并列打破**，且亲和只在并列时生效。
            _mode = os.environ.get("CERES_DISPATCH_SCORE", "count")
            _w_new = max(0, int(getattr(self, "_cur_w", 0) or 0))

            def _rate(u):
                _t = getattr(self, "served_tokens", {}).get(u, 0)
                _s = getattr(self, "served_time", {}).get(u, 0.0)
                if _t and _s and _s > 1e-6:
                    return max(1.0, _t / _s)
                return 900.0          # 未知时的中性默认（与既有代码一致）

            def _least_key(u):
                cap = max(1, int(self.engine_cap.get(u, self.seq_cap)))
                if _mode == "work":
                    load = (self.inflight_work.get(u, 0) + _w_new) / float(cap)
                elif _mode in ("workrate", "lightp2c"):
                    load = ((self.inflight_work.get(u, 0) + _w_new)
                            / float(cap) / _rate(u))
                else:
                    load = float(self.inflight.get(u, 0))
                # (负载, 是否非亲和, url) —— 并列时亲和者优先
                return (load,
                        0 if (_kfp and _owner.get(_kfp) == u) else 1,
                        u)

            # ================= LIGHT_P2C：轻量、签名驱动的采样派发 =================
            #
            # 与旧的 P2C 的本质区别：
            #   旧：先按成本算出全局最优 primary，**再把候选砍到随机那对** —— 会丢弃已知最优。
            #   新：**先抽 d 台候选，再在候选内选最优** —— 永远不会丢弃候选内的最优，
            #       而且 d 可变，不会像旧版那样在 n=4 时永久损失 1/2 的信息。
            #
            # d 的三条来源（都来自结构签名，不需要新观测）：
            #   ① 基线 d=2（经典 JSQ(2)）
            #   ② 大请求多采样：放错一个 w 大的请求代价更高
            #        d = 2 + ceil(log2(w / w_ref))，上限 n
            #   ③ 快完成的请求（a/(a+s) 高）不需要多采样 —— 它马上释放资源
            #
            # d=n 时**严格退化为全扫的 least**（无损），
            # d=2 时退化为经典 JSQ(2)（抗羊群）。
            # 所以它是一条从 "全信息" 到 "采样" 的**连续插值**，而不是二选一。
            _pool = list(self.inflight.keys())
            if _mode == "lightp2c" and _pool:
                import math as _math
                _n = len(_pool)
                _w_ref = 128                                    # 单步预算
                _d = 2
                if _w_new > 0:
                    _d = 2 + int(_math.ceil(_math.log2(max(1.0, _w_new / _w_ref))))
                # 快完成的请求：不需要额外采样宽度
                _a = int(getattr(self, "_cur_a", 0) or 0)
                _s = int(getattr(self, "_cur_s", 2) or 2)
                if _a > 0 and _a / float(_a + max(1, _s)) > 0.6:
                    _d = min(_d, 2)
                _d = max(1, min(_n, _d))
                # 确定性伪随机起点（可复现；不用真随机，避免不可重复的测量）
                self._p2c_n = getattr(self, "_p2c_n", 0) + 1
                _start = (self._p2c_n * 2654435761) % _n
                _pool = [_pool[(_start + _j) % _n] for _j in range(_d)]

            primary = min(_pool or self.inflight, key=_least_key)
            if _kfp:
                _owner[_kfp] = primary
        # ---- 工作大小感知派发：便宜的步骤交给慢引擎，贵的步骤留给快引擎 ----
        # DM_CHEAP_FIXED：修复后的工作大小感知派发。
        #
        # 原实现（有严重 bug）：只判断"_free = 引擎未满"，没有判断"快机是否已满"。
        # 于是哪怕 3 台快机全空，min(rates) 仍会选慢机。
        # 实测量化：4 步请求从 2.01s 恶化到 15.46s（7.7 倍），慢机被调用 400/600 次。
        #
        # 正确语义：只有当快机都已满、慢机空闲时，"把短步骤交给慢机"才比排队划算。
        # 所以先区分快/慢机，仅在 _fast_free 为空时才启用慢机。
        # P5：DM_CHEAP 的语义已被成本函数吸收，默认关闭（保留为消融）
        if os.environ.get("CERES_DM_CHEAP", "0") == "1":
            _free = [u for u in self.inflight
                     if self.inflight.get(u, 0) < max(1, int(self.engine_cap.get(u, self.seq_cap)))]
            if _free:
                _known = [v for v in rates.values() if v > 0]
                _med = sorted(_known)[len(_known) // 2] if _known else 900.0
                _thr = float(os.environ.get("CERES_PF_RATIO", "3.0"))
                _slow = {u for u in _free if rates.get(u, 900.0) > 0
                         and rates.get(u, 900.0) * _thr < _med}
                _fast_free = [u for u in _free if u not in _slow]
                # 大小判据（186）：用**当前请求分布的分位数**，而不是固定 96 tok。
                # 固定阈值的毛病：若实际请求都 <= 96（例如全 64 tok 的 plan 步骤），
                # 该分支永远只走 "cheap"；若都 >= 128，则永远不触发。
                # 分位数阈值随实际分布移动，始终把"较小的那一半"判为 cheap。
                _hist_now = sorted(self._tok_hist)
                if _hist_now:
                    _q = float(os.environ.get("CERES_DM_CHEAP_Q", "0.5"))
                    _q = max(0.05, min(0.95, _q))
                    _idx = min(len(_hist_now) - 1,
                               int(_q * (len(_hist_now) - 1)))
                    _cheap_thr = _hist_now[_idx]
                else:
                    # 冷启动兜底：还没有历史时用固定值
                    _cheap_thr = int(os.environ.get("CERES_DM_CHEAP_TOK", "96"))
                _cheap = int(slot.max_tokens) <= int(_cheap_thr)
                self.stats["cheap_thr_last"] = int(_cheap_thr)
                # P5_SINGLE_EXIT：DM_CHEAP 不再覆盖 primary。
                #
                # 原来这里是第二段决策：`primary = min(_fast_free, key=costs)`
                # 或 `primary = min(_slow, key=rates)`。它覆盖了上面按成本
                # 比较出来的结果，于是：
                #   · 候选集从"全部引擎"缩小到"_fast_free"
                #   · 排序键从 costs 变成 rates（吞吐），量纲又变了
                # 结果：DualMap 声明的是"成本最小"，实际生效的是这两行。
                #
                # 现在把"小请求给慢机更划算"这件事交给成本函数自然处理：
                #   快机排队深 -> busy_until 大 -> 慢机若 service 更短就自然胜出
                #   快机空闲   -> busy_until≈0 -> 快机永远更优
                # 这里只保留统计，用于观测（不参与决策）。
                self.stats["dm_cheap"] = self.stats.get("dm_cheap", 0) + 1
                if _cheap:
                    self.stats["dm_cheap_would"] = (
                        self.stats.get("dm_cheap_would", 0) + 1)
        # ---- 分支亲和：同一任务的并行分支尽量分到不同引擎 ----
        if os.environ.get("CERES_BRANCH_AFFINITY", "0") == "1":
            _tid, _b = "", 1
            for _p in (slot.sig or "").split("|"):
                if _p.startswith("t="):
                    _tid = _p[2:]
                elif _p.startswith("b="):
                    _b = int(_p[2:] or 1)
            now_b = time.time()
            if _tid:
                ent = self.task_engines.get(_tid)
                busy = ent[0] if ent else set()
                if _b >= 2 and len(busy) < len(self.inflight):
                    # 只在"有空位"的引擎里挑，避免把分支塞进已满的引擎导致 503
                    alt = [u for u in self.inflight
                           if u not in busy
                           and self.inflight.get(u, 0) < max(1, int(self.engine_cap.get(u, self.seq_cap)))]
                    if alt:
                        primary = min(alt, key=lambda u: costs.get(u, 0.0))
                        self.stats["dm_branch"] = self.stats.get("dm_branch", 0) + 1
                cur = self.task_engines.setdefault(_tid, (set(), now_b))
                cur[0].add(primary)
                self.task_engines[_tid] = (cur[0], now_b)
            if len(self.task_engines) > 512:
                self.task_engines = {k: v for k, v in self.task_engines.items()
                                     if now_b - v[1] < 60.0}
        # 容量检查：先试首选，再按负载依次退让；全满返回 None（留在队列等下一轮）
        # 退让判据：默认按"在飞条数"；CERES_FALLBACK=work 时按"预计剩余工作量"排序
        #（在飞 token / 实测吞吐）。容量异构时条数不等于负载：8/8 满载与 2/2 满载
        # 都算"满了"，但条数差 4 倍，按条数排序会系统性地偏向小容量引擎。
        _mode = os.environ.get("CERES_FALLBACK", "count")
        if _mode == "work":
            _key = lambda u: (self.inflight_work.get(u, 0) + 1) / max(1e-6, rates.get(u, 900.0))
        else:
            _key = lambda u: self.inflight.get(u, 0)
        # ---- P5_WAIT_VS_SLOW：单一出口 ----
        # 问题：原来的 `for url in order` 只看 `inflight < cap`，
        # 快机一满就滑到慢机，**从不比较"等快机"和"用慢机"哪个更快**。
        # 于是慢机要么被滥用（旧 DM_CHEAP），要么被永久排除 —— 两个极端。
        #
        # 正确做法：比成本。costs 已含 busy_until（排空时间），
        # 所以"成本最低的引擎即使满了"也说明等它比用别人划算。
        #   · 最优引擎有空位        -> 用它
        #   · 最优满了，但等它更快   -> 返回 None（请求排队）
        #   · 最优满了，次优空闲更快 -> 用次优（可能是慢机）
        if os.environ.get("CERES_DM_SINGLE_EXIT", "1") == "1" and costs:
            _cap = {u: max(1, int(self.engine_cap.get(u, self.seq_cap)))
                    for u in self.inflight}
            _free_now = [u for u in self.inflight
                         if self.inflight.get(u, 0) < _cap[u]]
            # 平局打破：成本相同时按 (inflight, 轮转计数器) 分散
            self._tie_seq = (self._tie_seq + 1) % 100003
            def _pick_key(u):
                return (round(costs.get(u, 1e9), 9),
                        self.inflight.get(u, 0),
                        (hash(u) + self._tie_seq) % 997)
            _best_any = min(self.inflight, key=_pick_key)
            if _free_now:
                _best_free = min(_free_now, key=_pick_key)
                if self.inflight.get(_best_any, 0) < _cap[_best_any]:
                    primary = _best_any
                elif costs.get(_best_any, 1e9) < costs.get(_best_free, 1e9):
                    # 等最优比用次优划算 -> 让请求排队（下一轮再试）
                    self.stats["wait_for_best"] = self.stats.get("wait_for_best", 0) + 1
                    return None
                else:
                    primary = _best_free
            else:
                self.stats["all_full"] = self.stats.get("all_full", 0) + 1
                return None

        order = [primary] + sorted((u for u in self.inflight if u != primary), key=_key)
        # P2C_REMOVED（SPS 重构）：双候选**默认关闭**。
        #
        # 证据链：
        #  · E15 λ=16：带 P2C 的 dm 的 p99 比 nop2c 差 +25%（2.483s vs 1.980s）
        #  · E15 λ=48 / E12 / E13：三者差距 1.5% 以内，噪声级
        #  · 羊群检测（从 wf.json 的派发序列算 P(同上一台)）：
        #      least 0.241~0.276  <  i.i.d. 基线 0.282~0.291
        #    ⇒ 分配**比随机更分散**，负反馈天然成立，**羊群不存在**
        #
        # 机理：inflight 在派发时立即递增，下一个请求自然避开上一台。这是负反馈。
        # P2C 注入随机性 = 把这个负反馈拆掉，而它的理论前提（拿不到全局状态）
        # 在我们这里不成立（inflight 是进程内计数，精确且免费），n=4 也远小于
        # P2C 的适用区间。
        #
        # 保留 `CERES_P2C_LOCAL=1` 作为显式开启的消融路径（用于复现 R35）。
        if getattr(self, "_p2c_pair", None) and os.environ.get("CERES_P2C_LOCAL", "0") == "1":
            _pair = set(self._p2c_pair)
            _f = [u for u in order if u in _pair]
            if _f:
                order = _f
        _lane = self._lane_urls(slot)
        if _lane:
            _filtered = [u for u in order if u in _lane]
            if _filtered:
                order = _filtered
        # CERES_PREFER_FAST=1：把"慢引擎"降级为最后手段。
        # 依据（拆解文档 §129）：p99 从 λ=10 起就是 62~84s，与负载几乎无关，
        # 根因是慢机被多步请求打到（4 步 x 6s = 24s，再加它自己的队列）。
        # 做法：在可派发集合里把慢引擎挪到最后，仅当所有快引擎都满时才用它。
        if os.environ.get("CERES_PREFER_FAST", "0") == "1":
            _slow = set()
            _spec = os.environ.get("CERES_SLOW_URLS", "")
            if _spec:
                _want = [x.strip() for x in _spec.split(",") if x.strip()]
                _slow = {u for u in order if any(w in u for w in _want)}
            else:
                # 判据：用"总耗时"而不是"每 token 耗时"。
                # 原因（§138 诊断）：per-token 会被请求长度差异污染——
                # 固定开销摊到短请求上会放大 10 倍，导致同构下误判。
                # 阈值默认 3 倍（异构 6.7 倍能识别，同构 1 倍不会误判）。
                _ratio = float(os.environ.get("CERES_PF_RATIO", "3.0"))
                _lat = {}
                for u in order:
                    _e = self.svc_ewma.get(u, 0.0)
                    if _e > 0:
                        _lat[u] = _e
                _vals = sorted(_lat.values())
                if len(_vals) >= 2:
                    _med = _vals[len(_vals) // 2]
                    _slow = {u for u, v in _lat.items() if v > _ratio * _med}
                else:
                    _slow = set()
                # 容量保护：被判为慢机的引擎数达到一半时，
                # 说明是系统容量不足而不是"确实有慢机"，此时再减容量只会更糟。
                if len(order) >= 2 and len(_slow) * 2 >= len(order):
                    _slow = set()
            if _slow and len(_slow) < len(order):
                order = ([u for u in order if u not in _slow]
                         + [u for u in order if u in _slow])
                self.stats["slow_deferred"] = self.stats.get("slow_deferred", 0) + 1
        for url in order:
            # CERES_ADMISSION=uniform 时退回"所有引擎同样容量"的朴素准入（对照用）
            if self.admission == "uniform":
                cap_u = self.seq_cap
            else:
                cap_u = self.engine_cap.get(url, self.seq_cap)
            if self.inflight.get(url, 0) < cap_u:
                if url == primary:
                    self.stats["pick_primary"] += 1
                else:
                    self.stats["pick_fallback"] += 1
                return url
        self.stats["pick_none"] += 1
        try:
            _used = sum(self.inflight.values())
            _cap = sum(max(1, int(self.engine_cap.get(u, self.seq_cap))) for u in self.inflight)
            _p = self.blocked_probe
            _p["n"] += 1
            _p["used"] = _used
            _p["cap"] = _cap
            if _used < _p["min_used"]:
                _p["min_used"] = _used
        except Exception:
            pass
        return None

    def _schedule_loop(self):
        while True:
            time.sleep(0.005)
            try:
                self._schedule_once()
            except Exception as e:                 # 调度线程不能死
                print("[balancer] schedule error:", e, flush=True)

    def _schedule_once(self):
        if True:
            with self.lock:
                self._perf["ticks"] += 1
                self._perf["inflight_sum"] += sum(self.inflight.values())
                if not self.queue:
                    return
                _t_order = time.perf_counter()
                pend = [s.pending for s in self.queue]
                _mix = os.environ.get("CERES_MIX", "")
                if _mix:
                    # 混合策略：以概率 f 按成本优先级派发，否则按到达顺序（FCFS）。
                    # 用来逼近"优先级 / FCFS"两点连成的时延前沿。
                    import random as _random
                    if _random.random() < float(_mix):
                        ordered = order(pend, aging=self.aging)
                    else:
                        ordered = sorted(pend, key=lambda p: p.enqueued_at)
                else:
                    ordered = order(pend, aging=self.aging)
                # 用对象身份而不是 signature 做映射：同一批请求的 signature 往往完全相同
                # （例如都是 "s=2|b=1|m=0"），按 key 建字典会让它们互相覆盖，
                # 结果是把 A 的槽位当成分派给 B，甚至同一槽位被分派两次。
                self._perf["order_us"] += (time.perf_counter() - _t_order) * 1e6
                by_id = {id(s.pending): s for s in self.queue}
                # LAS 生效性统计：FIFO 队首 vs 优先级队首
                _fifo_head = min(self.queue, key=lambda x: x.pending.enqueued_at).pending
                _s_vals = {int(x.pending.s) for x in self.queue}
                self.stats["las_dispatch"] += 1
                self.stats["las_distinct_s_max"] = max(
                    self.stats["las_distinct_s_max"], len(_s_vals))
                if ordered and ordered[0] is not _fifo_head:
                    self.stats["las_reordered"] += 1
                for p in ordered:
                    slot = by_id.get(id(p))
                    if slot is None:
                        continue
                    url = self._pick_url(slot)
                    if url is None:
                        # 队头阻塞修复（§139）：跳过这个请求，继续尝试后面的，
                        # 而不是 break 整个循环。只有整轮都派不出去时才退出。
                        self.stats["blocked"] += 1
                        self.stats["hol_block"] = self.stats.get("hol_block", 0) + 1
                        continue
                    self.inflight[url] = self.inflight.get(url, 0) + 1
                    self.inflight_work[url] = self.inflight_work.get(url, 0) + max(0, slot.max_tokens)
                    slot.url = url
                    slot.assigned_at = time.time()
                    self.queue.remove(slot)
                    self.stats["dispatched"] += 1
                    # 阶段A 打点：入队到派发的等待（判断 R1 准入延迟）
                    _w = max(0.0, (slot.assigned_at - slot.pending.enqueued_at)) * 1e6
                    self._perf["adm_us"] += _w
                    self._adm_samples.append(_w)
                    if os.environ.get("CERES_DEBUG_SIG") == "1" and self.stats["dispatched"] <= 20:
                        print(f"[dispatch] sig={slot.sig} maxtok={slot.max_tokens}", flush=True)
                    slot.event.set()

    # ---- 代理
    def forward(self, url: str, prompt: str, max_tokens: int,
                temperature: float = 0.0, stop=None) -> dict:
        payload = {"prompt": prompt, "max_tokens": max_tokens,
                   "temperature": temperature}
        if stop:
            payload["stop"] = stop
        body = json.dumps(payload).encode()
        if str(url).endswith(":8014"):
            self.stats["fwd_slow"] = self.stats.get("fwd_slow", 0) + 1
            if self.stats["fwd_slow"] <= 5:
                print(f"[FWD_DBG] slow forward #{self.stats['fwd_slow']} url={url}",
                      flush=True)
        req = urllib.request.Request(url.rstrip("/") + "/generate", data=body,
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=300) as r:
            return json.loads(r.read().decode())

    # DEAD_ENGINE_FIX (R31)：失败调用不得被当成"服务观测"。
    #
    # 根因：原来 release() 无条件写 svc_min/served_time，而转发失败（连接被拒）
    # 的 elapsed≈0，于是 elapsed/tokens ≈ 2 微秒/token 被记成"这台最快"。
    # 实测后果（A 组 FinA_full_r1）：8014 没起来 → 首包失败 → svc_min[8014]=2us
    # → 之后 100% 的请求都派给这台死引擎 → pred 全空、acc 0.5%。
    #
    # 现在 ok=False 时只归还 inflight 计数，不碰任何画像（svc_*/served_*/ServiceModel）。
    # ---- TIMESLOT_BASELINE：时间槽预留 ----
    def _est_svc(self, u: str, tok: float) -> float:
        """与成本模型同口径的服务时间估计（供 timeslot 用）。"""
        _v = self.service_model.est(u, tok)
        if _v is not None:
            return _v
        f = self.svc_fixed.get(u, 0.0)
        p = self.svc_pertok.get(u, 0.0)
        if f > 0 or p > 0:
            return f + tok * p
        # 完全未知：按已知最慢估（与 UNKNOWN_PESSIMISTIC 一致）
        worst = None
        for u2 in self.inflight:
            f2 = self.svc_fixed.get(u2, 0.0)
            p2 = self.svc_pertok.get(u2, 0.0)
            if f2 > 0 or p2 > 0:
                v2 = f2 + tok * p2
                if worst is None or v2 > worst:
                    worst = v2
        if worst is not None:
            return worst
        return tok / 900.0

    def _ts_gc(self, now_idx: int):
        for occ in self._ts_slots.values():
            for k in [kk for kk in occ if kk < now_idx - 2]:
                del occ[k]

    def _ts_pick(self, slot):
        """基线策略：跳过 busy → 时间槽预留 → 选预测 KV 增长最小。"""
        now = time.time()
        idx = int(now / self._ts_len)
        self._ts_gc(idx)
        best = None                              # (kv_proxy, url, n_slots)
        for u in self.inflight:
            # (2) 跳过引擎自己报 waiting 的
            if float(self.engine_waiting.get(u, 0.0)) > 0:
                continue
            pred = self._est_svc(u, max(0, slot.max_tokens))
            n = max(1, int(pred / self._ts_len + 0.999))
            cap = max(1, int(self.engine_cap.get(u, self.seq_cap)))
            occ = self._ts_slots.setdefault(u, {})
            if any(occ.get(k, 0) >= cap for k in range(idx, idx + n)):
                continue
            # (3) 预测峰值 KV 的代理。
            #
            # 基线用的是"加入本请求后该引擎的**预测峰值 KV**"，它随既有负载增长。
            # 最初的实现写成 `engine_kv + pred`：把"KV 占用比例(0~1)"和"预测秒数(~0.5)"
            # 相加，量纲不一致；且各引擎 KV 相同时判据恒等，tie 永远给第一台 ——
            # 实测 300 次全落在 8010（完全不平衡，比 rr 还差）。
            #
            # 正确做法：主键用"预测窗口内已被占用的槽数"（直接反映该引擎在这段时间
            # 有多挤），次键用 KV 占用比例，末键用预测时长 —— 这样既贴合基线的语义，
            # 又能在同负荷时自然摊平。
            _occ_cnt = sum(occ.get(k, 0) for k in range(idx, idx + n))
            _key = (_occ_cnt, float(self.engine_kv.get(u, 0.0)), pred, u)
            if best is None or _key < best[0]:
                best = (_key, u, n)
        if best is None:
            return None
        _, u, n = best
        occ = self._ts_slots.setdefault(u, {})
        for k in range(idx, idx + n):
            occ[k] = occ.get(k, 0) + 1
        self._ts_res.setdefault(u, []).append((idx, n))
        self.stats["ts_pick"] = self.stats.get("ts_pick", 0) + 1
        return u

    def release(self, url: str, tokens: int = 0, elapsed: float = 0.0,
                reserved: int = 0, ok: bool = True):
        with self.lock:
            self.inflight[url] = max(0, self.inflight.get(url, 0) - 1)
            self.inflight_work[url] = max(0, self.inflight_work.get(url, 0) - max(0, reserved))
            # TIMESLOT_RELEASE：先归还时间槽（成功/失败都还——槽位代表占用时长，不是结果）
            _lst = self._ts_res.get(url)
            if _lst:
                _st, _n = _lst.pop(0)
                _occ = self._ts_slots.setdefault(url, {})
                for _k in range(_st, _st + _n):
                    if _occ.get(_k, 0) > 0:
                        _occ[_k] -= 1
            if not ok:
                self.stats["failed"] = self.stats.get("failed", 0) + 1
                self.consec_fail[url] = self.consec_fail.get(url, 0) + 1
                return
            self.consec_fail[url] = 0
            self.stats["done"] += 1
            self.served_tokens[url] = self.served_tokens.get(url, 0) + max(0, tokens)
            self.served_time[url] = self.served_time.get(url, 0.0) + max(0.0, elapsed)
            if str(url).endswith(":8014") and elapsed > 0:
                self.stats["slow_release"] = self.stats.get("slow_release", 0) + 1
                if self.stats["slow_release"] <= 5:
                    print(f"[RELEASE_DBG] slow release #{self.stats['slow_release']} "
                          f"url={url} tokens={tokens} elapsed={elapsed:.3f} "
                          f"per_tok={elapsed/max(1,tokens)*1e6:.0f}us",
                          flush=True)
            if elapsed > 0:
                _prev = self.svc_ewma.get(url, 0.0)
                self.svc_ewma[url] = elapsed if _prev <= 0 else (0.7 * _prev + 0.3 * elapsed)
                if tokens > 0 and elapsed > 0:
                    _pt = elapsed / float(tokens)
                    _cur = self.svc_min.get(url, 0.0)
                    if _cur <= 0 or _pt < _cur:
                        self.svc_min[url] = _pt
                    # P1：喂给共享 ServiceModel（最小二乘 + 先验融合）
                    self.service_model.observe(url, float(tokens), float(elapsed))
                    # affine 参数：用两点法估计 fixed 与斜率（保留，作为旧口径兜底）
                    self.svc_obs[url].append((float(tokens), float(elapsed)))
                    if len(self.svc_obs[url]) > 40:
                        self.svc_obs[url] = self.svc_obs[url][-40:]
                    _obs = self.svc_obs[url]
                    if len(_obs) >= 2:
                        # 取 token 数最大与最小的两个点，解 a + b*t
                        _sorted = sorted(_obs, key=lambda x: x[0])
                        t_lo, e_lo = _sorted[0]
                        t_hi, e_hi = _sorted[-1]
                        if t_hi > t_lo * 1.5:              # 两点差异足够大才拟合
                            b = (e_hi - e_lo) / (t_hi - t_lo)
                            a = e_lo - b * t_lo
                            if b > 0 and a >= 0:
                                self.svc_pertok[url] = b
                                self.svc_fixed[url] = a

    def slow_and_fast(self):
        """按固有速度（svc_min）划分慢/快引擎。用于对冲决策。"""
        with self.lock:
            lat = {u: v for u, v in self.svc_min.items() if v > 0}
        if len(lat) < 2:
            return set(), []
        vals = sorted(lat.values())
        med = vals[len(vals) // 2]
        ratio = float(os.environ.get("CERES_PF_RATIO", "3.0"))
        slow = {u for u, v in lat.items() if v > ratio * med}
        fast = sorted([u for u in lat if u not in slow], key=lambda u: lat[u])
        return slow, fast

    def forward_hedged(self, url: str, prompt: str, max_tokens: int,
                       temperature: float = 0.0, stop=None,
                       hedge_after: float = 1.5):
        """对冲请求：先发到 url；若 hedge_after 秒未返回且 url 是慢机，
        同时发一份到最快的快机，取先返回的。

        依据（拆解文档 §157）：B 的 p99 = 8.569s 恰好等于慢机服务时间；
        只要被派到慢机的请求没有补救，p99 就永远钉在 8.5s。
        对冲是 Google "The Tail at Scale" 的标准技术，不是作弊。
        """
        import threading

        result = {}
        err = {}

        def _run(u, tag):
            t0 = time.time()
            try:
                result[tag] = self.forward(u, prompt, max_tokens, temperature, stop)
                result[tag + "_elapsed"] = time.time() - t0
                result[tag + "_url"] = u
            except Exception as e:                      # noqa: BLE001
                err[tag] = e

        slow, fast = self.slow_and_fast()
        use_hedge = bool(fast) and (url in slow)
        self.stats["hedge_calls"] = self.stats.get("hedge_calls", 0) + 1
        # 只要派到"可能是慢机"的引擎，就无条件打印一次诊断
        if str(url).endswith(":8014"):
            self.stats["slow_hits"] = self.stats.get("slow_hits", 0) + 1
            if self.stats["slow_hits"] <= 5:
                with self.lock:
                    _lat = dict(self.svc_min)
                print(f"[SLOWURL_DBG] hit#{self.stats['slow_hits']} url={url} "
                      f"svc_min={ {k.split(':')[-1]: round(v*1e6) for k, v in _lat.items()} } "
                      f"slow={sorted(u.split(':')[-1] for u in slow)} "
                      f"fast={len(fast)} use_hedge={use_hedge}", flush=True)
        if use_hedge:
            self.stats["hedge_eligible"] = self.stats.get("hedge_eligible", 0) + 1
            if self.stats["hedge_eligible"] <= 5:
                print(f"[HEDGE_DBG] ELIGIBLE url={url} slow={sorted(slow)} "
                      f"fast={len(fast)}", flush=True)
        elif self.stats["hedge_calls"] <= 3:
            print(f"[HEDGE_DBG] call#{self.stats['hedge_calls']} url={url} "
                  f"slow={len(slow)} fast={len(fast)} use_hedge=False", flush=True)

        if not use_hedge:
            # 快机：直接转发，不对冲
            out = self.forward(url, prompt, max_tokens, temperature, stop)
            return out, url

        t1 = threading.Thread(target=_run, args=(url, "p"), daemon=True)
        t1.start()
        t1.join(timeout=hedge_after)

        if t1.is_alive() and "p" not in result:
            # 慢机超时 -> 对冲
            self.stats["hedged"] = self.stats.get("hedged", 0) + 1
            if self.stats["hedged"] <= 5:
                print(f"[HEDGE_DBG] FIRED #{self.stats['hedged']} "
                      f"from {url} -> {fast[0]}", flush=True)
            t2 = threading.Thread(target=_run, args=(fast[0], "h"), daemon=True)
            t2.start()
            t2.join()
            t1.join()
            if "h" in result:
                return result["h"], result.get("h_url", fast[0])
            if "p" in result:
                return result["p"], result.get("p_url", url)
            raise err.get("h") or err.get("p") or RuntimeError("hedge failed")

        t1.join()
        if "p" in result:
            return result["p"], result.get("p_url", url)
        raise err.get("p") or RuntimeError("forward failed")

    def probe_engines(self, timeout: float = 30.0):
        """启动探测：向每台引擎发一个小请求，立刻建立性能画像。

        动机（拆解文档 §158）：DualMap 的成本函数依赖 svc_fixed/svc_pertok，
        但这些只能从真实请求的 release() 中学到。冷启动期它是"瞎的"——
        同一个配置实测 p90 在 1.42s 与 8.58s 之间跳，差别就是冷启动期
        慢机被选中了几次。

        "性能感知派发"的前提是先测。这里在启动时用 2 个不同长度的探测请求
        拟合 affine 参数（固定开销 + 每 token 耗时），之后第一个真实请求
        就能做出正确决策。
        """
        import threading

        def _one(u, tok):
            body = json.dumps({"prompt": "Say OK", "max_tokens": tok,
                               "temperature": 0.0}).encode()
            req = urllib.request.Request(u.rstrip("/") + "/generate", data=body,
                                         headers={"Content-Type": "application/json"})
            t0 = time.time()
            try:
                with urllib.request.urlopen(req, timeout=timeout) as r:
                    r.read()
                return tok, time.time() - t0
            except Exception as e:                       # noqa: BLE001
                print(f"[probe] {u} failed: {str(e)[:60]}", flush=True)
                return None

        print(f"[probe] probing {len(self.inflight)} engines (parallel) ...", flush=True)

        # PROBE_PARALLEL：并发探测所有引擎。
        # 串行时慢机（6s 固定开销 × 2 个请求）会拖慢启动 15s+，导致前端超时。
        def _one_engine(u):
            obs = []
            for tok in (4, 64):
                r = _one(u, tok)
                if r:
                    obs.append(r)
            return u, obs

        results = {}
        threads = []
        for u in list(self.inflight):
            t = threading.Thread(target=lambda uu=u: results.__setitem__(uu, _one_engine(uu)[1]),
                                 daemon=True)
            t.start()
            threads.append(t)
        for t in threads:
            t.join(timeout=timeout + 5)

        for u, obs in results.items():
            if len(obs) == 2:
                (t_lo, e_lo), (t_hi, e_hi) = obs
                b = (e_hi - e_lo) / max(1e-9, (t_hi - t_lo))
                a = e_lo - b * t_lo
                if b > 0 and a >= 0:
                    self.svc_fixed[u] = a
                    self.svc_pertok[u] = b
                    self.svc_ewma[u] = e_hi
                    self.svc_obs[u] = [(float(t_lo), e_lo), (float(t_hi), e_hi)]
                    # P1：探测值是共享 ServiceModel 的**先验**
                    self.service_model.set_prior(u, a, b)
                    print(f"[probe] {u}  fixed={a:.2f}s  per_tok={b*1000:.1f}ms  "
                          f"est(128)={a + 128*b:.2f}s", flush=True)
        slow = {u for u in self.svc_fixed
                if self.svc_fixed[u] > 0 and
                self.svc_fixed[u] > 2.0 * max(0.01, min(v for v in self.svc_fixed.values() if v > 0))}
        print(f"[probe] done. identified slow engines: "
              f"{sorted(x.split(':')[-1] for x in slow) or 'none'}", flush=True)

    def snapshot(self) -> dict:
        with self.lock:
            return {"queue_len": len(self.queue), "inflight": dict(self.inflight),
                    "dispatch": self.dispatch, "seq_cap": self.seq_cap,
                    **self.stats}


def make_handler(bal: Balancer, wait_timeout: float = 120.0):
    class Handler(BaseHTTPRequestHandler):
        protocol_version = "HTTP/1.1"

        def log_message(self, fmt, *args):
            pass

        def _send(self, code: int, payload: dict):
            body = json.dumps(payload).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self):
            if self.path.startswith("/stats"):
                self._send(200, bal.snapshot())
            elif self.path.startswith("/health"):
                self._send(200, {"status": "ok"})
            else:
                self._send(404, {"error": "not found"})

        def do_POST(self):
            if not self.path.startswith("/generate"):
                self._send(404, {"error": "not found"})
                return
            n = int(self.headers.get("Content-Length") or 0)
            req = json.loads(self.rfile.read(n) or b"{}")
            # 等启动探测完成（最多 30s），保证首个请求就有性能画像
            try:
                bal._probe_done.wait(timeout=30.0)
            except Exception:
                pass
            # 旧派发器保留兼容：不再解析结构签名，键/工作量/已服务步数取默认值
            sig = "s=2|b=1|m=0"
            bal._cur_k = ""
            bal._cur_w = 0
            bal._cur_a = 0
            bal._cur_s = 2
            max_tokens = int(req.get("max_tokens", 128))
            slot = bal.submit(req.get("prompt", ""), max_tokens, sig,
                          float(req.get("temperature") or 0.0),
                          req.get("stop") or [])
            slot.event.wait(timeout=wait_timeout)

            if slot.url is None:                     # 超时仍未获得容量 → 明确拒绝
                with bal.lock:
                    if slot in bal.queue:
                        bal.queue.remove(slot)
                    bal.stats["rejected"] += 1
                self._send(503, {"error": "no capacity", "queue_len": len(bal.queue)})
                return
            url = slot.url
            wait_ms = max(0.0, (slot.assigned_at - slot.enqueued_at) * 1000.0)
            t_start = time.time()
            _hedge_ms = float(os.environ.get("CERES_HEDGE_MS", "0"))
            if _hedge_ms > 0 and not getattr(self, "_hedge_logged", False):
                print(f"[HEDGE_DBG] enabled ms={_hedge_ms}", flush=True)
                self._hedge_logged = True
            _ok = False
            try:
                if _hedge_ms > 0:
                    out, url = bal.forward_hedged(url, slot.prompt, max_tokens,
                                                  slot.temperature, slot.stop,
                                                  hedge_after=_hedge_ms / 1000.0)
                else:
                    out = bal.forward(url, slot.prompt, max_tokens, slot.temperature, slot.stop)
                _ok = True
                gen_ms = (time.time() - t_start) * 1000.0
                self._send(200, {"text": out.get("text", []), "url": url,
                                 "latency": out.get("latency", 0.0),
                                 "finish_reason": out.get("finish_reason"),
                                 "completion_tokens": out.get("completion_tokens"),
                                 "wait_ms": round(wait_ms, 1),
                                 "gen_ms": round(gen_ms, 1)})
            except Exception as e:
                self._send(500, {"error": str(e), "url": url})
            finally:
                bal.release(url, max_tokens, time.time() - t_start,
                            reserved=max_tokens, ok=_ok)

    return Handler


def serve(port: int, engine_urls, aging: float = 0.0, seq_cap: int = 4,
          dispatch: str = "dualmaps", dispatch_key: str = "struct+rid",
          wait_timeout: float = 60.0):
    bal = Balancer(engine_urls, aging=aging, seq_cap=seq_cap, dispatch=dispatch,
                   dispatch_key=dispatch_key)
    srv = ThreadingHTTPServer(("127.0.0.1", port), make_handler(bal, wait_timeout))
    srv.balancer = bal
    threading.Thread(target=srv.serve_forever, daemon=True).start()

    # 启动探测：在 HTTP server 起来之后**后台**执行。
    # 关键：不能同步阻塞 serve()，否则前端在探测期间连接失败（实测 200 请求
    # 只有 71 个进入队列）。同时 do_POST 会等 _probe_done，保证第一个真实
    # 请求到达时性能画像已建立。
    if os.environ.get("CERES_PROBE_STARTUP", "1") == "1":
        bal._probe_done.clear()

        def _bg_probe():
            try:
                bal.probe_engines()
            except Exception as e:                        # noqa: BLE001
                print("[probe] failed:", str(e)[:100], flush=True)
            finally:
                bal._probe_done.set()

        threading.Thread(target=_bg_probe, daemon=True).start()

    return srv


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8080)
    ap.add_argument("--engines", default="http://127.0.0.1:8000")
    ap.add_argument("--aging", type=float, default=0.0)
    ap.add_argument("--seq-cap", type=int, default=4)
    ap.add_argument("--dispatch", default="least",
                    # TIMESLOT_BASELINE (R34)：加入 timeslot —— 复刻基线 Ceres-main 的
                    # 「跳过 busy + 0.1s 时间槽 KV 预留 + 选最小预测 KV」策略，用于公平对照。
                    #
                    # 顺带记录一个问题：`p2c` / `prefix` / `wrr` 三个分支在 _pick_url_inner
                    # 里都实现了，但从来不在 choices 里 —— 也就是说它们**从官方入口不可达**。
                    # 本次不一并放开（未经验证的策略暴露成可选项是另一种风险），
                    # 但应视为"实现与入口不一致"的遗留项。
                    choices=["dualmaps", "rr", "least", "timeslot"])
    ap.add_argument("--dispatch-key", default="struct+rid",
                    choices=["struct", "struct+rid"])
    a = ap.parse_args()
    urls = [u.strip() for u in a.engines.split(",") if u.strip()]
    serve(a.port, urls, a.aging, a.seq_cap, a.dispatch, a.dispatch_key)
    print(f"balancer on :{a.port} engines={urls} dispatch={a.dispatch}")
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
