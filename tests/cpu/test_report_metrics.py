# -*- coding: utf-8 -*-
"""CPU 测试：report_metrics.py 的缺测 / 多标签 / 计数器重置处理。

运行：python tests/cpu/test_report_metrics.py
"""
import os
import subprocess
import sys
import tempfile

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
SCRIPT = os.path.join(ROOT, "Kairos", "serving", "report_metrics.py")


def write(path, lines):
    with open(path, "w", encoding="utf-8") as fh:
        fh.write("\n".join(lines) + "\n")


def run(outdir):
    p = subprocess.run([sys.executable, SCRIPT, outdir], capture_output=True, text=True, timeout=60)
    return p.stdout


def test_multilabel():
    with tempfile.TemporaryDirectory() as td:
        write(os.path.join(td, "metrics_before_8210.txt"), [
            'vllm:prefix_cache_hits_total{model="a"} 10',
            'vllm:prefix_cache_hits_total{model="b"} 5',
            'vllm:prefix_cache_queries_total{model="a"} 20',
        ])
        write(os.path.join(td, "metrics_after_8210.txt"), [
            'vllm:prefix_cache_hits_total 20',
            'vllm:prefix_cache_hits_total{model="b"} 15',
            'vllm:prefix_cache_queries_total 40',
        ])
        out = run(td)
        # before hits 15 / queries 20；after hits 35 / queries 40 → delta 20 / 20 = 100%
        if "100.0%" not in out:
            return ["多标签累加错误:\n" + out]
    return []


def test_missing_snapshot():
    with tempfile.TemporaryDirectory() as td:
        write(os.path.join(td, "metrics_before_8210.txt"), ['vllm:prefix_cache_hits_total 1'])
        # 只有 8211 的 before，没有 after
        write(os.path.join(td, "metrics_before_8211.txt"), ['vllm:prefix_cache_hits_total 2'])
        out = run(td)
        bad = []
        if "缺测" not in out:
            bad.append("未报告缺测:\n" + out)
        return bad


def test_counter_reset():
    with tempfile.TemporaryDirectory() as td:
        write(os.path.join(td, "metrics_before_8210.txt"), [
            'vllm:prefix_cache_hits_total 100',
            'vllm:prefix_cache_queries_total 200',
        ])
        write(os.path.join(td, "metrics_after_8210.txt"), [
            'vllm:prefix_cache_hits_total 10',      # 计数器重置
            'vllm:prefix_cache_queries_total 20',
        ])
        out = run(td)
        bad = []
        if "重置" not in out:
            bad.append("未检测到计数器重置:\n" + out)
        return bad


if __name__ == "__main__":
    bad = test_multilabel() + test_missing_snapshot() + test_counter_reset()
    if bad:
        print("FAIL:", bad)
        sys.exit(1)
    print("PASS: report_metrics 多标签/缺测/重置 3 个用例全部通过")
