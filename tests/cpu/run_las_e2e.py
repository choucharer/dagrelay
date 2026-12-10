# -*- coding: utf-8 -*-
"""CPU 端到端验证：LAS 语义 + 计量（三套计数 / request_id / 四时刻）。

场景：
  A) 两步串行：backend=2，steps_logical=2，model_attempt=2
  B) wf4par 结构：backend=3（跳过 s2b 仍执行 s3），model_attempt=3
  legacy 对照：A=1、B=2（旧行为整图提前退出）
  C) 排队场景：3 条请求、并发 1、后端每条睡 200ms → queue_ms>0、e2e_ms≥200、
     每条都有唯一 request_id，且后端调用数=3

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
import time

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
HITS = []


class Handler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        payload = json.loads(self.rfile.read(n).decode("utf-8", "replace") or "{}")
        prompt = payload.get("prompt", "")
        HITS.append(prompt)
        delay = getattr(self.server, "delay", 0.0)
        if delay:
            time.sleep(delay)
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


def _serve(delay=0.0):
    srv = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Handler)
    srv.daemon_threads = True
    srv.delay = delay
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


def run_case(steps, env_extra, expect_hits, expect_fields, name):
    with tempfile.TemporaryDirectory() as td:
        ds = os.path.join(td, "ds.jsonl")
        row = {"qid": name, "tid": name, "question": "How many?", "answer": "14",
               "dataset": "gsm8k", "n_steps": len(steps), "shape": 1, "steps": steps}
        with open(ds, "w", encoding="utf-8") as fh:
            fh.write(json.dumps(row) + "\n")
        out = os.path.join(td, "out.json")
        srv = _serve(0.0)
        port = srv.server_address[1]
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
            print("  OK   %s: backend=%d" % (name, got))
            return True
        finally:
            srv.shutdown()


def run_queue_case():
    """3 条请求、并发 1、后端 200ms：验证四时刻与排队时间被记录。"""
    steps = [{"sid": "s1", "kind": "solve", "deps": [], "suffix": "\n\nSolution:"}]
    with tempfile.TemporaryDirectory() as td:
        ds = os.path.join(td, "ds.jsonl")
        with open(ds, "w", encoding="utf-8") as fh:
            for i in range(4):
                row = {"qid": "q%d" % i, "tid": "q%d" % i, "question": "How many %d?" % i,
                       "answer": "7", "dataset": "gsm8k", "n_steps": 1, "shape": 1, "steps": steps}
                fh.write(json.dumps(row) + "\n")
        # 每条请求 3 个 step? 这里单步题只需 1 次调用；3 条请求 = 3 次
        out = os.path.join(td, "out.json")
        srv = _serve(0.5)
        port = srv.server_address[1]
        try:
            HITS.clear()
            env = dict(os.environ)
            env.update({
                "PYTHONPATH": ROOT + os.pathsep + os.path.join(ROOT, "Kairos", "serving"),
                "CERES_WF_CACHE": "0", "CERES_LAS_EXIT": "0",
                "CERES_REQ_TIMEOUT": "30", "MAX_TOKENS": "32",
            })
            cmd = [sys.executable, os.path.join(ROOT, "Kairos", "serving", "frontend.py"),
                   "--dataset", ds, "--count", "4", "--rate", "100", "--mode", "wf",
                   "--concurrency", "2",
                   "--balancer", "http://127.0.0.1:%d" % port,
                   "--max-tokens", "32", "--out", out]
            p = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=180)
            recs = json.load(open(out, encoding="utf-8"))
            problems = []
            if len(recs) != 4:
                problems.append("records=%d expect 4" % len(recs))
            if len(HITS) != 4:
                problems.append("backend calls=%d expect 4" % len(HITS))
            ids = {x.get("request_id") for x in recs}
            if None in ids or len(ids) != len(recs):
                problems.append("request_id 缺失或重复: %r" % ids)
            if any(x.get("e2e_ms") is None for x in recs):
                problems.append("e2e_ms 缺失")
            if not any((x.get("queue_ms") or 0) > 0 for x in recs):
                problems.append("queue_ms 全为 0（排队未被计入）")
            if any((x.get("e2e_ms") or 0) < 400 for x in recs):
                problems.append("e2e_ms 小于单次后端耗时 500ms")
            if problems:
                print("  FAIL queue/timings: %s" % "; ".join(problems))
                print("    stdout tail:", (p.stdout or "")[-600:])
                return False
            print("  OK   queue/timings: records=4 backend=4 "
                  "queue_ms%s e2e_ms%s" % ([x.get("queue_ms") for x in recs],
                                           [x.get("e2e_ms") for x in recs]))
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
    ok &= run_queue_case()
    print("E2E:", "PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)
