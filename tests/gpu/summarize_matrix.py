#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""汇总 A–E 矩阵结果：打印/落盘 markdown 表格，并计算相对增益。

用法：
    python tests/gpu/summarize_matrix.py <matrix.csv> [<dup.csv> ...]
输出：
    控制台表格 + 同目录 summary.md
"""
import collections
import csv
import os
import sys


def load(paths):
    rows = []
    for p in paths:
        if not os.path.isfile(p):
            print("[warn] 缺少", p)
            continue
        rows.extend(csv.DictReader(open(p, encoding="utf-8")))
    return rows


def fnum(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def main():
    paths = sys.argv[1:]
    rows = load(paths)
    if not rows:
        print("没有数据")
        return 1

    # 按 (load, rate) 列出各组
    by = collections.defaultdict(dict)
    for r in rows:
        key = (r["dataset"], r["rate"])
        by[key][r["group"]] = r

    out = []
    out.append("# A–E 矩阵汇总\n")
    for (ds, rate), gs in sorted(by.items()):
        out.append("\n## %s @ %s req/s\n" % (ds, rate))
        out.append("| 组 | mean(s) | p90(s) | p99(s) | acc | calls/req | cache_hits | attempts | whole_hits | attain |")
        out.append("|---|---|---|---|---|---|---|---|---|---|")
        for g in "ABCDE":
            r = gs.get(g)
            if not r:
                continue
            out.append("| %s | %s | %s | %s | %s%% | %s | %s | %s | %s | %s%% |" % (
                g, r.get("mean"), r.get("p90"), r.get("p99"), r.get("acc"),
                r.get("calls_per_req"), r.get("cache_hits"), r.get("attempts"),
                r.get("whole_hits"), r.get("attain")))

    # 相对增益（同 load/rate 下，C 对 A、C 对 B、E 对 D）
    out.append("\n## 关键对比（p90 与 calls/req）\n")
    out.append("| load@rate | C/A p90 | C/B p90 | E/D p90 | C/A calls | C/B calls |")
    out.append("|---|---|---|---|---|---|")
    for (ds, rate), gs in sorted(by.items()):
        def p(g, k="p90"):
            r = gs.get(g)
            return fnum(r.get(k)) if r else None

        def ratio(a, b):
            if a is None or b in (None, 0):
                return "-"
            return "%.1f%%" % (100.0 * (a - b) / b)

        out.append("| %s@%s | %s | %s | %s | %s | %s |" % (
            ds, rate, ratio(p("C"), p("A")), ratio(p("C"), p("B")),
            ratio(p("E"), p("D")),
            ratio(p("C", "calls_per_req"), p("A", "calls_per_req")),
            ratio(p("C", "calls_per_req"), p("B", "calls_per_req"))))

    # 组内平均（跨 load/rate）
    out.append("\n## 组内平均（跨负载/速率）\n")
    out.append("| 组 | mean(s) | p90(s) | p99(s) | attain | n |")
    out.append("|---|---|---|---|---|---|")
    for g in "ABCDE":
        sel = [r for r in rows if r["group"] == g]
        if not sel:
            continue
        def avg(k):
            vs = [fnum(r.get(k)) for r in sel if fnum(r.get(k)) is not None]
            return sum(vs) / len(vs) if vs else 0.0
        out.append("| %s | %.3f | %.3f | %.3f | %.1f%% | %d |" % (
            g, avg("mean"), avg("p90"), avg("p99"), avg("attain"), len(sel)))

    text = "\n".join(out) + "\n"
    print(text)
    base = os.path.dirname(os.path.abspath(paths[0]))
    with open(os.path.join(base, "summary.md"), "w", encoding="utf-8") as fh:
        fh.write(text)
    print("已写入", os.path.join(base, "summary.md"))
    return 0


if __name__ == "__main__":
    sys.exit(main())
