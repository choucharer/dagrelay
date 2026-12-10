# -*- coding: utf-8 -*-
"""LAS 端到端 CPU 验证：真实 frontend(--mode wf) + 本地受控 HTTP 后端。

场景
  A) 两步串行：s1(solve, deps=[]) → s2(solve, deps=[s1]，指令不同)
     期望：LAS 不得整图提前交付 → 后端收到 2 次调用
  B) wf4par 结构：s1(plan) → s2a/s2b(solve，同 reuse_key，deps=[s1]) → s3(combine)
     期望：只跳过等价的 s2b → 后端收到 3 次调用（s1、s2a、s3）
  另跑 legacy 模式（CERES_LAS_MODE=legacy）作为对照：
     A 期望 1 次、B 期望 2 次（旧行为：整图提前退出）

运行：
    PYTHONPATH=.:Kairos/serving python tests/cpu/run_las_e2e.py
"""
import http.server
import json
import os
import socketserver
import subprocess
import sys
import tempfile
import threading

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
HITS = []


class Handler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(n).decode("utf-8", "replace")
        payload = json.loads(body or "{}")
        prompt = payload.get("prompt", "")
        HITS.append(prompt)
        # 给不同步骤不同的答案文本，便于 LAS gate 解析
        if "Step 2" in prompt or "Final" in prompt:
            text = "14"
        elif "again" in prompt:
            text = "7"
        else:
            text = "7"
        out = {"text": [text], "url": "http://127.0.0.1:%d/engine" % self.server.server_address[1],
               "completion_tokens": 8, "finish_reason": "stop",
               "inflight_max": 0, "wait_ms": 1.0, "gen_ms": 1.0}
        data = json.dumps(out).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *a):
        pass


def run_case(steps, env_extra, expect_hits, name):
    with tempfile.TemporaryDirectory() as td:
        ds = os.path.join(td, "ds.jsonl")
        row = {"qid": name, "tid": name, "question": "How many?", "answer": "14",
               "dataset": "gsm8k", "n_steps": len(steps), "shape": 1, "steps": steps}
        with open(ds, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(row) + "\n")
        out = os.path.join(td, "out.json")

        srv = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Handler)
        srv.daemon_threads = True
        port = srv.server_address[1]
        t = threading.Thread(target=srv.serve_forever, daemon=True)
        t.start()
        try:
            HITS.clear()
            env = dict(os.environ)
            env.update({
                "PYTHONPATH": ROOT + os.pathsep + os.path.join(ROOT, "Kairos", "serving"),
                "CERES_WF_CACHE": "0", "CERES_PLAN_CACHE": "0",
                "CERES_LAS_EXIT": "1", "CERES_LAS_THETA": "0",
                "CERES_REQ_TIMEOUT": "30", "MAX_TOKENS": "32",
            })
            env.update(env_extra)
            cmd = [sys.executable, os.path.join(ROOT, "Kairos", "serving", "frontend.py"),
                   "--dataset", ds, "--count", "1", "--rate", "50", "--mode", "wf",
                   "--balancer", "http://127.0.0.1:%d" % port,
                   "--max-tokens", "32", "--out", out]
            p = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=180)
            got = len(HITS)
            ok = got == expect_hits
            print(("  OK   " if ok else "  FAIL ") + "%s: backend calls=%d expect=%d" % (name, got, expect_hits))
            if not ok:
                print("    stdout tail:", (p.stdout or "")[-500:])
                print("    stderr tail:", (p.stderr or "")[-500:])
            return ok
        finally:
            srv.shutdown()


SERIAL = [
    {"sid": "s1", "kind": "solve", "deps": [], "suffix": "\n\nSolution:"},
    {"sid": "s2", "kind": "solve", "deps": ["s1"], "suffix": "\n\nStep 2 Final:"},
]
PAR = [
    {"sid": "s1", "kind": "plan", "deps": [], "suffix": "\n\nWrite a one-line plan.\nPlan:"},
    {"sid": "s2a", "kind": "solve", "deps": ["s1"], "reuse_key": "rk1", "suffix": "\n\nCompute it."},
    {"sid": "s2b", "kind": "solve", "deps": ["s1"], "reuse_key": "rk1", "suffix": "\n\nCompute it again."},
    {"sid": "s3", "kind": "solve", "deps": ["s2a", "s2b"], "suffix": "\n\nRefine final answer:"},
]

if __name__ == "__main__":
    ok = True
    ok &= run_case(SERIAL, {}, 2, "siblings/serial")
    ok &= run_case(PAR, {}, 3, "siblings/parallel")
    ok &= run_case(SERIAL, {"CERES_LAS_MODE": "legacy"}, 1, "legacy/serial")
    ok &= run_case(PAR, {"CERES_LAS_MODE": "legacy"}, 2, "legacy/parallel")
    print("E2E:", "PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)
