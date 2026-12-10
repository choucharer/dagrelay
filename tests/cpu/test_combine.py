# -*- coding: utf-8 -*-
"""CPU 回归：combine 不能被"同答案捷径"跳过（knob 型加法聚合）。

运行：PYTHONPATH=.:Kairos/serving python tests/cpu/test_combine.py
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
        # s1/s2 都返回 236；combine 的 prompt 含 "Add the two numbers" → 472
        text = "472" if "Add the two numbers" in prompt else "236"
        data = json.dumps({"text": [text], "completion_tokens": 4,
                           "finish_reason": "stop"}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *a):
        pass


def main():
    steps = [
        {"sid": "s1", "kind": "solve", "deps": [], "suffix": "\n\nSolution:",
         "own_prompt": "Add 100 and 136. End with 'Final answer: <number>'.\nSolution:"},
        {"sid": "s2", "kind": "solve", "deps": [], "suffix": "\n\nSolution:",
         "own_prompt": "Add 100 and 136. End with 'Final answer: <number>'.\nSolution:"},
        {"sid": "s3", "kind": "combine", "deps": ["s1", "s2"],
         "suffix": "\n\nAdd the two numbers above. End with 'Final answer: <number>'.\nSolution:"},
    ]
    with tempfile.TemporaryDirectory() as td:
        ds = os.path.join(td, "ds.jsonl")
        row = {"qid": "k0", "tid": "k0", "question": "two sums then add",
               "answer": "The answer is 472.", "dataset": "gsm8k",
               "n_steps": 3, "shape": 1, "steps": steps}
        open(ds, "w", encoding="utf-8").write(json.dumps(row) + "\n")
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
                "CERES_REQ_TIMEOUT": "30", "MAX_TOKENS": "64",
            })
            cmd = [sys.executable, os.path.join(ROOT, "Kairos", "serving", "frontend.py"),
                   "--dataset", ds, "--count", "1", "--rate", "50", "--mode", "wf",
                   "--balancer", "http://127.0.0.1:%d" % srv.server_address[1],
                   "--max-tokens", "64", "--out", out]
            p = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=180)
            rec = json.load(open(out, encoding="utf-8"))[0]
            problems = []
            if rec.get("pred") != "472":
                problems.append("pred=%r expect '472'（combine 被跳过?）" % rec.get("pred"))
            if not rec.get("correct"):
                problems.append("correct=False（472 vs 'The answer is 472.' 应判对）")
            if len(HITS) != 3:
                problems.append("backend calls=%d expect 3（s1/s2/combine 都要调用）" % len(HITS))
            if problems:
                print("FAIL:", "; ".join(problems))
                print((p.stdout or "")[-500:])
                return 1
            print("PASS: combine 未被同答案捷径跳过，pred=472 correct=True backend=3")
            return 0
        finally:
            srv.shutdown()


if __name__ == "__main__":
    sys.exit(main())
