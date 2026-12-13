# -*- coding: utf-8 -*-
"""v2 运行时：把 Kairos 的"调用链"与四篇的机制接起来。

分层（对应 Kairos 原文的四层）：

    submit(request)
        │
        ├── 调度层：Scheduler 按结构优先级 + 老化排序（我们的方案）
        │
        └── 编排层：WorkflowExecutor（工作流执行器）
                │  每个算子的 LLM 调用
                ▼
            派发层：Dispatcher（DualMap 双哈希两候选）
                │
                ▼
            引擎层：engine_fn(url, prompt, max_tokens) -> text

横切：
- LTS：算子输出经准入写入 SharedMemory，L2 采用"验证后提升"；
- 结构感知提前退出：每阶段结束用门控 + 规则调度器决定阶段动作（early_exit / verification / test / refinement）。
"""
from __future__ import annotations

import hashlib
import os
import time
from dataclasses import dataclass, field
from typing import Callable, Dict, List, Optional

from .dispatcher import Dispatcher
from .las import Action, GateConfig, RouteState, evaluate_gate, rule_route
from .lts import SharedMemory, team_step_key
from .scheduler import Pending, order
from .workflow import WorkflowExecutor, WorkflowState

EngineFn = Callable[[str, str, int], str]      # (url, prompt, max_tokens) -> text
Designer = Callable[[WorkflowState], Optional[Dict]]


@dataclass
class Gateway:
    """派发 + 负载记账：一次调用 = 选实例 + 调引擎 + 更新在途量。"""

    engine: EngineFn
    dispatcher: Dispatcher
    load: Dict[str, int] = field(default_factory=dict)
    calls: int = 0
    urls: List[str] = field(default_factory=list)
    last_url: str = ""

    def __post_init__(self):
        for u in self.dispatcher.urls:
            self.load.setdefault(u, 0)

    def call(self, signature: str, prompt: str, max_tokens: int, tokens: int = 0) -> str:
        url = self.dispatcher.choose(signature, self.load)
        self.last_url = url
        self.load[url] = self.load.get(url, 0) + max(1, tokens or max_tokens)
        try:
            self.calls += 1
            return self.engine(url, prompt, max_tokens)
        finally:
            self.load[url] = max(0, self.load.get(url, 0) - max(1, tokens or max_tokens))


@dataclass
class RuntimeResult:
    qid: str
    answer: str
    calls: int
    stages: int
    actions: List[str] = field(default_factory=list)
    url_hist: List[str] = field(default_factory=list)


class Runtime:
    """一条请求的完整生命周期。"""

    def __init__(self, gateway: Gateway, designer: Designer,
                 memory: Optional[SharedMemory] = None,
                 gate_cfg: Optional[GateConfig] = None,
                 max_stages: int = 4, budget: int = 8, team: int = 0):
        self.gateway = gateway
        self.designer = designer
        self.memory = memory or SharedMemory()
        self.gate_cfg = gate_cfg or GateConfig()
        self.max_stages = max_stages
        self.budget = budget
        self.team = team
        self._candidates: Dict[str, tuple] = {}     # L2 延迟验证

    # ---- 单条请求
    @staticmethod
    def _qkey(question: str) -> str:
        h = hashlib.sha1((question or "").strip().lower().encode()).hexdigest()[:16]
        return f"q:{h}"

    def handle(self, qid: str, question: str, task_type: str = "") -> RuntimeResult:
        # L2 读穿：这道题之前已被验证过两次 → 直接复用，不再调用模型
        cache_key = self._qkey(question)
        cached = self.memory.get(cache_key)
        if cached:
            return RuntimeResult(qid=qid, answer=cached, calls=0, stages=0,
                                 actions=["l2_hit"])

        state = WorkflowState(problem=question, budget=self.budget)
        actions: List[str] = []
        url_hist: List[str] = []

        def llm(prompt: str, max_tokens: int = 0) -> str:
            sig = self._signature(state)
            # 这里原来硬编码 256，且不接受算子自己的预算，导致：
            #   (1) 编排链路的每次调用都比直连贵 2 倍；
            #   (2) 外部想用 CERES_OP_MAX_TOKENS 对齐预算时完全无效。
            n = int(max_tokens) if max_tokens else 256
            cap = int(os.environ.get("CERES_OP_MAX_TOKENS", "0") or 0)
            if cap > 0:
                n = min(n, cap)
            text = self.gateway.call(sig, prompt, n)
            url_hist.append(getattr(self.gateway, "last_url", ""))
            return text

        ex = WorkflowExecutor(self.designer, llm, state)

        for _ in range(self.max_stages):
            stage = self.designer(state)
            if stage is None:
                break
            ex._execute_stage(stage)
            state.add_stage(stage.get("stage_description", ""),
                            stage.get("stage_id", f"s{len(state.stages)}"))
            self._persist(state)

            # 已有答案且没有冲突信号 → 直接结束（避免复核把对的改错）
            if state.final_answer:
                actions.append("early_exit")
                break

            # 结构感知提前退出：每阶段后用门控 + 规则调度器决定下一步
            route_state = RouteState(
                has_answer=bool(state.final_answer),
                test_passed=None,
                error="",
                attempts=len(state.stages),
                budget_left=max(0, state.budget - state.calls),
            )
            gate = evaluate_gate(self.gate_cfg, distilbert=self._gate_score(route_state))
            act = rule_route(route_state) if gate.passed else (
                Action.EARLY_EXIT if route_state.has_answer else Action.VERIFICATION)
            actions.append(act.value)
            if act == Action.EARLY_EXIT and state.final_answer:
                break

        self._promote_l2(state)
        return RuntimeResult(qid=qid, answer=state.final_answer, calls=state.calls,
                             stages=len(state.stages), actions=actions,
                             url_hist=url_hist)

    # ---- 内部
    def _signature(self, state: WorkflowState) -> str:
        s = max(1, self.budget - state.calls)
        return Dispatcher.signature(s=s, b=1, m=1 if state.final_answer else 0)

    @staticmethod
    def _gate_score(rs: RouteState) -> float:
        """没有 DistilBERT 时的近似：有答案/测试通过给高分，出错给低分。"""
        if rs.test_passed is False or rs.error:
            return 0.2
        if rs.has_answer:
            return 0.95
        return 0.5

    def _persist(self, state: WorkflowState) -> None:
        step = len(state.stages)
        for k, v in list(state.artifacts.items())[-3:]:
            key = team_step_key(self.team, step, k)
            if self.memory.get(key) is None:
                self.memory.put(key, v)

    def _promote_l2(self, state: WorkflowState) -> None:
        """L2 延迟验证：同一键两次得到相同值才提升为可用。"""
        if not state.final_answer:
            return
        key = self._qkey(state.problem)
        prev = self._candidates.get(key)
        if prev is None:
            self._candidates[key] = (state.final_answer, 1)
            return
        value, n = prev
        if value == state.final_answer:
            self.memory.put(key, value)          # 第二次一致 → 提升
            self._candidates.pop(key, None)
        else:
            self._candidates[key] = (state.final_answer, 1)


@dataclass
class Scheduler:
    """Kairos 的请求队列：结构优先级 + 老化。"""

    aging: float = 0.0
    queue: List[Pending] = field(default_factory=list)

    def submit(self, key: str, s: int, b: int, m: int) -> None:
        self.queue.append(Pending(key=key, s=s, b=b, m=m))

    def pop_all(self) -> List[Pending]:
        ordered = order(self.queue, aging=self.aging)
        self.queue = []
        return ordered
