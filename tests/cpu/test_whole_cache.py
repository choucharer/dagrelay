# -*- coding: utf-8 -*-
"""CPU 测试：整题精确缓存（B 组基线）。

运行：PYTHONPATH=.:Kairos/serving python tests/cpu/test_whole_cache.py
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
        self.rfile.read(n)
        HITS.append(1)
        data = json.dumps({"text": ["7"], "completion_tokens": 4,
                           "finish_reason": "stop"}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *a):
        pass


def run_case(whole_cache, expect_calls, expect_hits, name):
    steps = [{"sid": "s1", "kind": "solve", "deps": [], "suffix": "\n\nSolution:"},
             {"sid": "s2", "kind": "solve", "deps": ["s1"], "suffix": "\n\nStep 2:"}]
    with tempfile.TemporaryDirectory() as td:
        ds = os.path.join(td, "ds.jsonl")
        with open(ds, "w", encoding="utf-8") as fh:
            for i in range(2):          # 两行完全相同 question
                fh.write(json.dumps({"qid": "q%d" % i, "tid": "q%d" % i,
                                     "question": "Identical question",
                                     "answer": "7", "dataset": "gsm8k",
                                     "n_steps": 2, "shape": 1, "steps": steps}) + "\n")
        out = os.path.join(td, "out.json")
        srv = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Handler)
        srv.daemon_threads = True
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            HITS.clear()
            env = dict(os.environ)
            env.update({
                "PYTHONPATH": ROOT + os.pathsep + os.path.join(ROOT, "Kairos", "serving"),
                "CERES_WF_CACHE": "0", "CERES_LAS_EXIT": "0",
                "CERES_WHOLE_CACHE": "1" if whole_cache else "0",
                "CERES_REQ_TIMEOUT": "30", "MAX_TOKENS": "32",
            })
            cmd = [sys.executable, os.path.join(ROOT, "Kairos", "serving", "frontend.py"),
                   "--dataset", ds, "--count", "2", "--rate", "50", "--mode", "wf",
                   "--concurrency", "1",
                   "--balancer", "http://127.0.0.1:%d" % srv.server_address[1],
                   "--max-tokens", "32", "--out", out]
            p = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=180)
            recs = json.load(open(out, encoding="utf-8"))
            problems = []
            if len(HITS) != expect_calls:
                problems.append("backend calls=%d expect=%d" % (len(HITS), expect_calls))
            wh = sum(int(x.get("whole_hit") or 0) for x in recs)
            if wh != expect_hits:
                problems.append("whole_hit=%d expect=%d" % (wh, expect_hits))
            if problems:
                print("  FAIL %s: %s" % (name, "; ".join(problems)))
                print((p.stdout or "")[-400:])
                return False
            print("  OK   %s: backend=%d whole_hit=%d" % (name, len(HITS), wh))
            return True
        finally:
            srv.shutdown()


if __name__ == "__main__":
    ok = True
    ok &= run_case(False, 4, 0, "cache-off")     # 2 题 × 2 步 = 4 次
    ok &= run_case(True, 2, 1, "whole-cache-on")  # 第 2 题直接命中 = 2 次
    print("WHOLE_CACHE:", "PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)
