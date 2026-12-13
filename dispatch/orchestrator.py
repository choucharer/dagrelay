# -*- coding: utf-8 -*-
"""编排服务：一次请求 = 一段动态工作流，每次算子调用都走 balancer。

调用链：

    frontend → orchestrator /solve
                 │  Runtime.handle（工作流执行器主循环 + 阶段动作）
                 │  每个算子 → BalancerGateway.call
                 ▼
              balancer /generate（调度：结构优先级+老化；派发：DualMap）
                 ▼
              引擎 /generate

这样五个模块全部在同一条链路上：
- 编排（动态工作流）：本文件；
- 记忆（LTS）：进程内 SharedMemory，跨请求复用 + 延迟验证；
- 提前退出控制器：每阶段门控 + 四动作；
- 调度/派发（Kairos + DualMap）：balancer。
"""
from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

_PKG = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
for _p in (_PKG, os.path.join(_PKG, "Kairos")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from framework.v2.las import GateConfig                    # noqa: E402
from framework.v2.lts import SharedMemory                   # noqa: E402
from framework.v2.runtime import Runtime                     # noqa: E402
from framework.v2.stage_designer import (rule_stage_designer,  # noqa: E402
                                         llm_stage_designer)


class BalancerGateway:
    """把"每次都算子调用"转发给 balancer；url 由 balancer 决定。"""

    def __init__(self, balancer_url: str, timeout: float = 300.0):
        self.balancer_url = balancer_url.rstrip("/")
        self.timeout = timeout
        self.calls = 0
        self.last_url = ""
        self.load = {}
        self.urls = []

    def call(self, signature: str, prompt: str, max_tokens: int, tokens: int = 0) -> str:
        body = json.dumps({"prompt": prompt, "max_tokens": max_tokens,
                           "signature": signature}).encode()
        req = urllib.request.Request(self.balancer_url + "/generate", data=body,
                                     headers={"Content-Type": "application/json"})
        with urllib.request.urlopen(req, timeout=self.timeout) as r:
            out = json.loads(r.read().decode())
        self.calls += 1
        self.last_url = out.get("url", "")
        return (out.get("text") or [""])[0]


class Orchestrator:
    def __init__(self, balancer_url: str, designer: str = "rule",
                 gate: GateConfig = None, max_stages: int = 4, budget: int = 8,
                 memory: SharedMemory = None):
        self.gateway = BalancerGateway(balancer_url)
        self.memory = memory or SharedMemory()
        self.gate = gate or GateConfig()
        self.max_stages = max_stages
        self.budget = budget
        self.designer_kind = designer
        self.stats = {"requests": 0, "calls": 0, "stages": 0, "l2_hits": 0}

    def _designer(self, task_type: str):
        if self.designer_kind == "llm":
            def llm(prompt: str) -> str:
                return self.gateway.call("s=1|b=1|m=0", prompt, 512)
            return llm_stage_designer(llm)
        return rule_stage_designer(task_type)

    DIRECT_TYPES = {"math", "mbpp"}

    def solve(self, qid: str, question: str, task_type: str = "") -> dict:
        # 按题型选路：长模板对 1.5B 的数学题是负收益，直连更好
        if task_type in self.DIRECT_TYPES:
            text = self.gateway.call("s=1|b=1|m=0", question, 256) or ""
            import re as _re
            m = _re.search(r"final answer\s*[:：]\s*(.+)", text, _re.I)
            if m and "<" not in m.group(1):
                ans = m.group(1).strip()
            else:
                nums = _re.findall(r"-?\d+(?:\.\d+)?", text)
                ans = nums[-1] if nums else text.strip()
            self.stats["requests"] += 1
            self.stats["calls"] += 1
            self.stats["stages"] += 1
            return {"qid": qid, "answer": ans, "raw": text, "calls": 1, "stages": 1,
                    "actions": ["direct"]}

        rt = Runtime(self.gateway, self._designer(task_type), memory=self.memory,
                     gate_cfg=self.gate, max_stages=self.max_stages,
                     budget=self.budget)
        res = rt.handle(qid, question, task_type)
        self.stats["requests"] += 1
        self.stats["calls"] += res.calls
        self.stats["stages"] += res.stages
        return {"qid": qid, "answer": res.answer, "calls": res.calls,
                "stages": res.stages, "actions": res.actions}


def make_handler(orch: Orchestrator):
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
                self._send(200, dict(orch.stats, memory_entries=len(orch.memory.keys())))
            elif self.path.startswith("/health"):
                self._send(200, {"status": "ok"})
            else:
                self._send(404, {"error": "not found"})

        def do_POST(self):
            if not self.path.startswith("/solve"):
                self._send(404, {"error": "not found"})
                return
            n = int(self.headers.get("Content-Length") or 0)
            req = json.loads(self.rfile.read(n) or b"{}")
            t0 = time.time()
            try:
                out = orch.solve(str(req.get("qid", "")), req.get("question", ""),
                                 req.get("task_type", ""))
                out["latency"] = time.time() - t0
                self._send(200, out)
            except Exception as e:
                self._send(500, {"error": str(e)})

    return Handler


def serve(port: int, balancer_url: str, designer: str = "rule", max_stages: int = 4,
          budget: int = 8):
    orch = Orchestrator(balancer_url, designer=designer, max_stages=max_stages,
                        budget=budget)
    srv = ThreadingHTTPServer(("127.0.0.1", port), make_handler(orch))
    srv.orchestrator = orch
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--port", type=int, default=8081)
    ap.add_argument("--balancer", default="http://127.0.0.1:8080")
    ap.add_argument("--designer", default="rule", choices=["rule", "llm"])
    ap.add_argument("--max-stages", type=int, default=4)
    ap.add_argument("--budget", type=int, default=8)
    a = ap.parse_args()
    serve(a.port, a.balancer, a.designer, a.max_stages, a.budget)
    print(f"orchestrator on :{a.port} balancer={a.balancer} designer={a.designer}")
    try:
        while True:
            time.sleep(3600)
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    main()
