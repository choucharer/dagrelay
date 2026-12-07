# -*- coding: utf-8 -*-
"""experiments/report_metrics.py —— 从 vLLM Prometheus 快照算出文献级指标。

指标口径（对齐同类论文）：
  · TTFT : vllm:time_to_first_token_seconds 直方图 → p50/p90/p99
           （IETF LLM-serving 基准草案、CacheBlend 都用它）
  · TPOT : vllm:request_time_per_output_token_seconds 直方图 → p50/p90/p99
  · 前缀缓存命中率（cache hit rate，SGLang/RadixAttention 的 headline metric，
    因为与硬件/模型无关）：vllm:prefix_cache_hits_total / vllm:prefix_cache_queries_total

用法： python experiments/report_metrics.py <结果目录>
      （目录里需有 metrics_before_<port>.txt 与 metrics_after_<port>.txt）
"""
import glob
import os
import re
import sys

LINE = re.compile(r'^([A-Za-z_:][A-Za-z0-9_:]*)(?:\{(.*)\})?\s+([0-9.eE+-]+)\s*$')


def parse(path):
    """返回 (直方图 {metric: {le: count}}, 计数器 {metric: value})。"""
    hist, ctr = {}, {}
    if not os.path.isfile(path):
        return hist, ctr
    for ln in open(path, encoding="utf-8", errors="replace"):
        if ln.startswith("#"):
            continue
        m = LINE.match(ln.strip())
        if not m:
            continue
        name, labels, val = m.group(1), m.group(2) or "", float(m.group(3))
        if name.endswith("_bucket"):
            le = re.search(r'le="([^"]+)"', labels)
            if not le:
                continue
            try:
                lef = float(le.group(1))
            except ValueError:
                continue
            hist.setdefault(name[:-7], {})[lef] = val
        else:
            ctr[name] = val
    return hist, ctr


def merge_hist(pairs, metric):
    """把所有引擎 before/after 的差，按 le 累加成一个直方图。"""
    out = {}
    for before, after in pairs:
        hb = before[0].get(metric, {})
        ha = after[0].get(metric, {})
        for le, v in ha.items():
            d = v - hb.get(le, 0.0)
            if d:
                out[le] = out.get(le, 0.0) + d
    return out


def pct(buckets, p):
    total = max(buckets.values()) if buckets else 0
    if total <= 0:
        return None
    target = total * p
    for le in sorted(buckets):
        if buckets[le] >= target:
            return le
    return max(buckets)


def main():
    outdir = sys.argv[1] if len(sys.argv) > 1 else "."
    ports = sorted({re.search(r"metrics_(?:before|after)_(\d+)\.txt", os.path.basename(p)).group(1)
                    for p in glob.glob(os.path.join(outdir, "metrics_*_*.txt"))})
    pairs = []
    for port in ports:
        b = os.path.join(outdir, "metrics_before_%s.txt" % port)
        a = os.path.join(outdir, "metrics_after_%s.txt" % port)
        pairs.append((parse(b), parse(a)))
    if not pairs:
        print("[metrics] 没有找到 metrics_before/after 快照")
        return

    print("\n== TTFT / TPOT / 前缀命中（vLLM Prometheus 直方图，按引擎增量合并）==")
    print("  引擎数: %d" % len(pairs))

    ttft = merge_hist(pairs, "vllm:time_to_first_token_seconds")
    tpot = merge_hist(pairs, "vllm:request_time_per_output_token_seconds")
    n_ttft = max(ttft.values()) if ttft else 0
    n_tpot = max(tpot.values()) if tpot else 0

    def fmt(b, name, n):
        if not b or n <= 0:
            print("  %-5s 无样本" % name)
            return
        p50, p90, p99 = pct(b, .50), pct(b, .90), pct(b, .99)
        print("  %-5s p50=%.3fs  p90=%.3fs  p99=%.3fs   (n=%d)"
              % (name, p50, p90, p99, int(n)))

    fmt(ttft, "TTFT", n_ttft)
    fmt(tpot, "TPOT", n_tpot)

    # 前缀缓存命中率（token 级：命中 token / 查询 token）
    hits = sum(a[1].get("vllm:prefix_cache_hits_total", 0) - b[1].get("vllm:prefix_cache_hits_total", 0)
               for b, a in pairs)
    qrys = sum(a[1].get("vllm:prefix_cache_queries_total", 0) - b[1].get("vllm:prefix_cache_queries_total", 0)
               for b, a in pairs)
    if qrys > 0:
        print("  前缀缓存命中率 = %.1f%%   (命中 %.0f / 查询 %.0f tokens)" % (100.0 * hits / qrys, hits, qrys))
    else:
        print("  前缀缓存命中率 = 无样本")

    # 附带：省下的 prefill 量（NeurIPS'26 "Hit Rate Is Not Value" 的提醒：
    # 命中率不等于价值，一并给出"少算多少 token"）
    if qrys > 0:
        print("  省下的 prefill = %.0f tokens（若整段重算）" % hits)


if __name__ == "__main__":
    main()
