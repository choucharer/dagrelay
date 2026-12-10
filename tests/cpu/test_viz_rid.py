# -*- coding: utf-8 -*-
"""CPU 测试：可视化事件的唯一 request_id（并发同题也能正确配对）。

运行：PYTHONPATH=.:Kairos/serving python tests/cpu/test_viz_rid.py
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


class Handler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        self.rfile.read(n)
        data = json.dumps({"text": ["7"], "completion_tokens": 4,
                           "finish_reason": "stop"}).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *a):
        pass


def main():
    with tempfile.TemporaryDirectory() as td:
        ds = os.path.join(td, "ds.jsonl")
        # 两条完全相同的 qid/tid：模拟并发重复提交同一题
        steps = [{"sid": "s1", "kind": "solve", "deps": [], "suffix": "\n\nSolution:"}]
        with open(ds, "w", encoding="utf-8") as fh:
            for _ in range(3):
                fh.write(json.dumps({"qid": "same_topic", "tid": "same_topic",
                                     "question": "How many?", "answer": "7",
                                     "dataset": "gsm8k", "n_steps": 1,
                                     "shape": 1, "steps": steps}) + "\n")
        out = os.path.join(td, "out.json")
        viz = os.path.join(td, "viz.ndjson")
        srv = socketserver.ThreadingTCPServer(("127.0.0.1", 0), Handler)
        srv.daemon_threads = True
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        try:
            env = dict(os.environ)
            env.update({
                "PYTHONPATH": ROOT + os.pathsep + os.path.join(ROOT, "Kairos", "serving"),
                "CERES_WF_CACHE": "0", "CERES_LAS_EXIT": "0",
                "CERES_VIZ": "1", "CERES_VIZ_FILE": viz,
                "CERES_REQ_TIMEOUT": "30", "MAX_TOKENS": "32",
            })
            cmd = [sys.executable, os.path.join(ROOT, "Kairos", "serving", "frontend.py"),
                   "--dataset", ds, "--count", "3", "--rate", "50", "--mode", "wf",
                   "--concurrency", "3",
                   "--balancer", "http://127.0.0.1:%d" % srv.server_address[1],
                   "--max-tokens", "32", "--out", out]
            p = subprocess.run(cmd, env=env, capture_output=True, text=True, timeout=180)
            if not os.path.isfile(viz):
                print("FAIL: 没有产生可视化事件文件")
                print((p.stdout or "")[-400:])
                return 1
            rows = [json.loads(l) for l in open(viz, encoding="utf-8") if l.strip()]
            starts = [r for r in rows if r["kind"] == "req_start"]
            ends = [r for r in rows if r["kind"] == "req_end"]
            problems = []
            if len(starts) != 3 or len(ends) != 3:
                problems.append("req_start/req_end=%d/%d expect 3/3" % (len(starts), len(ends)))
            if any("rid" not in r for r in starts + ends):
                problems.append("事件缺 rid 字段")
            rids = [r.get("rid") for r in starts]
            if len(set(rids)) != 3:
                problems.append("同题并发的 rid 不唯一: %r" % rids)
            end_rids = [r.get("rid") for r in ends]
            if set(end_rids) != set(rids):
                problems.append("req_end 的 rid 与 req_start 对不上: %r vs %r" % (end_rids, rids))
            if problems:
                print("FAIL:", "; ".join(problems))
                return 1
            print("PASS: 3 条同题并发请求的 rid 唯一且首尾配对正确 %r" % rids)
            return 0
        finally:
            srv.shutdown()


if __name__ == "__main__":
    sys.exit(main())
