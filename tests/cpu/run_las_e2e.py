# -*- coding: utf-8 -*-
"""LAS + 计量端到端 CPU 验证：真实 frontend(--mode wf) + 本地受控 HTTP 后端。

断言两类事实：
1) 后端实际收到的请求数（行为是否正确）
2) out.json 的计量字段：steps_logical / model_attempt / cache_hit（计数是否正确）

场景
  A) 两步串行：期望 backend=2，steps_logical=2，model_attempt=2
  B) wf4par 结构：期望 backend=3（跳过 s2b 但 s3 仍执行），model_attempt=3
  legacy 对照：A backend=1、B backend=2（旧行为整图提前退出）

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
        payload = json.loads(self.rfile.read(n).decode("utf-8", "replace") or "{}")
        prompt = payload.get("prompt", "")
        HITS.append(prompt)
        out = {"text": ["14" if ("Step 2" in prompt or "Refine" in prompt) else "7"],
               "url": "http://127.0.0.1:%d/engine" % self.server.server_address[1],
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


def run_case(steps, env_extra, expect_hits, expect_fields, name):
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
        threading.Thread(target=srv.serve_forever, daemon=True).start()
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
            problems = []
            if got != expect_hits:
                problems.append("backend calls=%d expect=%d" % (got, expect_hits))
            try:
                rec = json.load(open(out, encoding="utf-8"))[0]
            except Exception as e:                       # noqa: BLE001
                problems.append("读取 out.json 失败: %s" % e)
                rec = {}
            for k, v in expect_fields.items():
                if rec.get(k) != v:
                    problems.append("%s=%r expect %r" % (k, rec.get(k), v))
            if problems:
                print("  FAIL %s: %s" % (name, "; ".join(problems)))
                print("    stdout tail:", (p.stdout or "")[-400:])
                return False
            print("  OK   %s: backend=%d %s" % (name, got, expect_fields))
            return True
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
    ok &= run_case(SERIAL, {}, 2,
                   {"steps_logical": 2, "model_attempt": 2, "cache_hit": 0},
                   "siblings/serial")
    ok &= run_case(PAR, {}, 3,
                   {"steps_logical": 4, "model_attempt": 3, "cache_hit": 0},
                   "siblings/parallel")
    ok &= run_case(SERIAL, {"CERES_LAS_MODE": "legacy"}, 1,
                   {"steps_logical": 2, "model_attempt": 1},
                   "legacy/serial")
    ok &= run_case(PAR, {"CERES_LAS_MODE": "legacy"}, 2,
                   {"steps_logical": 4, "model_attempt": 2},
                   "legacy/parallel")
    print("E2E:", "PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)
