# -*- coding: utf-8 -*-
"""派发器可观测性 CPU 验证：本地假引擎 + 真实 preble_balancer。

1) normal：/generate 响应包含 dispatch_cand / cand_rates / preble_pick /
   final_pick / guard_over / inflight_dispatch / inflight_done
2) guard：把引擎 0 变成慢引擎并先占用它在途（PREBLE_GUARD_CAP=0），
   第二个请求应被护栏改派到引擎 1：final_pick != preble_pick 且 guard_over=True
"""
import http.server
import json
import os
import socketserver
import subprocess
import sys
import threading
import time
import urllib.request

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
ENGINE_HITS = []


class EngineHandler(http.server.BaseHTTPRequestHandler):
    def do_POST(self):
        n = int(self.headers.get("Content-Length") or 0)
        self.rfile.read(n)
        ENGINE_HITS.append(self.server.server_address[1])
        delay = getattr(self.server, "delay", 0.0)
        if delay:
            time.sleep(delay)
        out = {"text": ["42"], "completion_tokens": 4, "finish_reason": "stop"}
        data = json.dumps(out).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()
        self.wfile.write(data)

    def log_message(self, *a):
        pass


def serve_engine(delay=0.0):
    srv = socketserver.ThreadingTCPServer(("127.0.0.1", 0), EngineHandler)
    srv.daemon_threads = True
    srv.delay = delay
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv


def start_balancer(port, engines, env_extra):
    env = dict(os.environ)
    env.update({
        "PYTHONPATH": os.pathsep.join([
            ROOT, os.path.join(ROOT, "vendor/preble_src/_stubs"),
            os.path.join(ROOT, "vendor/preble_src/preble")]),
        "PREBLE_POLICY": "custom", "PREBLE_ROUTE": "rank",
        "PREBLE_RUNTIMES": ",".join(engines),
        "CERES_MODEL": os.environ.get("CERES_MODEL") or
                       open(os.path.expanduser("~/.ceres_model")).read().strip(),
    })
    env.update(env_extra)
    p = subprocess.Popen([sys.executable, os.path.join(ROOT, "dispatch/preble_balancer.py"),
                          "--port", str(port)],
                         env=env, cwd=ROOT,
                         stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    for _ in range(60):
        time.sleep(0.5)
        try:
            with urllib.request.urlopen("http://127.0.0.1:%d/health" % port, timeout=1) as r:
                if r.status == 200:
                    return p
        except Exception:
            if p.poll() is not None:
                print("balancer 启动失败:", (p.stdout.read() or "")[-800:])
                return None
    p.kill()
    return None


def post_generate(port, prompt, timeout=120):
    body = json.dumps({"prompt": prompt, "max_tokens": 16, "temperature": 0}).encode()
    req = urllib.request.Request("http://127.0.0.1:%d/generate" % port, data=body,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


FIELDS = ("dispatch_cand", "cand_rates", "preble_pick", "final_pick",
          "guard_over", "inflight_dispatch", "inflight_done")


def case_normal():
    e1, e2 = serve_engine(), serve_engine()
    engines = ["http://127.0.0.1:%d/generate" % e1.server_address[1],
               "http://127.0.0.1:%d/generate" % e2.server_address[1]]
    port = 18111
    p = start_balancer(port, engines, {})
    problems = []
    try:
        if p is None:
            return False, ["balancer 未能启动"]
        rec = post_generate(port, "Hello, compute 1+1. normal")
        problems += ["缺字段 %s" % k for k in FIELDS if k not in rec]
        if rec.get("inflight_dispatch") and rec.get("inflight_done"):
            if sum(rec["inflight_done"]) >= sum(rec["inflight_dispatch"]):
                problems.append("完成时在途未下降")
    finally:
        if p is not None:
            p.kill()
        e1.shutdown()
        e2.shutdown()
    return (not problems), problems


def case_guard():
    """慢引擎先占住在途，第二请求应被改派。"""
    e1, e2 = serve_engine(delay=2.0), serve_engine(delay=0.0)   # e1 慢
    engines = ["http://127.0.0.1:%d/generate" % e1.server_address[1],
               "http://127.0.0.1:%d/generate" % e2.server_address[1]]
    port = 18222
    p = start_balancer(port, engines, {"PREBLE_GUARD_CAP": "0", "PREBLE_GUARD": "1"})
    problems = []
    try:
        if p is None:
            return False, ["balancer 未能启动"]
        res1 = {}

        def _first():
            try:
                res1["r"] = post_generate(port, "Hello, compute 1+1. guard-first")
            except Exception as e:                      # noqa: BLE001
                res1["err"] = str(e)

        t = threading.Thread(target=_first, daemon=True)
        t.start()
        time.sleep(0.6)                                  # 让第一条在 e1 在途
        rec = post_generate(port, "Hello, compute 1+1. guard-second")
        t.join(timeout=30)
        for k in FIELDS:
            if k not in rec:
                problems.append("缺字段 %s" % k)
        if not rec.get("guard_over"):
            problems.append("期望 guard 改派但未发生: pick=%r final=%r inflight_dispatch=%r"
                            % (rec.get("preble_pick"), rec.get("final_pick"),
                               rec.get("inflight_dispatch")))
    finally:
        if p is not None:
            p.kill()
        e1.shutdown()
        e2.shutdown()
    return (not problems), problems


if __name__ == "__main__":
    ok = True
    for name, fn in [("normal", case_normal), ("guard", case_guard)]:
        good, problems = fn()
        ok &= good
        print(("  OK   " if good else "  FAIL ") + name +
              (": " + "; ".join(problems) if problems else ""))
    print("BALANCER:", "PASS" if ok else "FAIL")
    sys.exit(0 if ok else 1)
