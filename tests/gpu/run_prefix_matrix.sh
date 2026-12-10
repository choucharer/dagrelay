#!/usr/bin/env bash
# ============================================================================
#  tests/gpu/run_prefix_matrix.sh —— 高前缀共享负载上的派发对照（D/E/C）
#
#  做法：给所有请求注入同一段长前缀（CERES_SHARED_PREAMBLE，~300+ token），
#  其余不变。此时前缀亲和会把请求吸到同一台引擎：
#    D：同栈 Preble，护栏关闭 → 单引擎排队，尾延迟恶化
#    E：同栈 Preble + 前缀提示 + 护栏 → 在途到 8 后被推开
#    C：Least 作为无亲和参照
#  用途：验证"派发增强在高度共享前缀负载下是否有效"（v5 主矩阵未覆盖的场景）。
#
#  用法：bash tests/gpu/run_prefix_matrix.sh [速率列表，默认 "8 16 32"]
# ============================================================================
set -u
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(dirname "$(dirname "$HERE")")"
# shellcheck disable=SC1091
source "$ROOT/env.sh"
cd "$ROOT" || exit 1
if [ ! -d "${CERES_MODEL:-}" ]; then
  for _f in "$HOME/.ceres_model" "$ROOT/.ceres_model"; do
    if [ -f "$_f" ]; then CERES_MODEL="$(tr -d '\r\n' < "$_f")"; break; fi
  done
fi
export CERES_MODEL

RATES="${*:-8 16 32}"
OUT="${OUT_ROOT:-$ROOT/e2e_matrix/prefix_$(date +%m%d_%H%M)}"
mkdir -p "$OUT"
CSV="$OUT/prefix.csv"
echo "group,dataset,rate,reqs,mean,p90,p99,acc,calls_per_req,cache_hits,attempts,attain,outdir" > "$CSV"

# 共享前缀：一段约 300 token 的确定性文本（内容不影响答案，只制造前缀重合）
PREAMBLE_FILE="$OUT/preamble.txt"
"$CERES_PY" - "$PREAMBLE_FILE" <<'PY'
import sys
lines = []
for i in range(40):
    lines.append("Shared context block %02d: the assistant should follow the same "
                 "formatting conventions and reasoning style across all requests." % i)
open(sys.argv[1], "w", encoding="utf-8").write("\n".join(lines) + "\n\n")
PY
echo "[prefix] 前缀字节数: $(wc -c < "$PREAMBLE_FILE")"

ENG="http://127.0.0.1:${CERES_ENG_BASE}/generate"
for i in $(seq 1 $((NENG - 1))); do ENG="$ENG,http://127.0.0.1:$((CERES_ENG_BASE + i))/generate"; done

gen_trace() {
  "$CERES_PY" - "$1" "$2" "$3" <<'PY'
import sys, datetime
path, n, rate = sys.argv[1], int(sys.argv[2]), float(sys.argv[3])
t0 = datetime.datetime(2026, 1, 1)
with open(path, "w") as fh:
    fh.write("TIMESTAMP\n")
    for i in range(n):
        fh.write((t0 + datetime.timedelta(seconds=i / rate)).strftime("%Y-%m-%d %H:%M:%S.%f") + "\n")
PY
}

group_conf() {
  case "$1" in
    C) echo "CERES_WF_CACHE=1 CERES_WHOLE_CACHE=0 GROUP_POLICY=least GROUP_FEED=0 GROUP_GUARD=0" ;;
    D) echo "CERES_WF_CACHE=1 CERES_WHOLE_CACHE=0 GROUP_POLICY=custom GROUP_FEED=0 GROUP_GUARD=0" ;;
    E) echo "CERES_WF_CACHE=1 CERES_WHOLE_CACHE=0 GROUP_POLICY=custom GROUP_FEED=1 GROUP_GUARD=1" ;;
    *)  return 1 ;;
  esac
}

start_balancer() {
  local pol="$1" feed="$2" guard="$3"
  pkill -9 -f 'dispatch/preble_balancer.py' 2>/dev/null
  sleep 1
  PYTHONPATH="$ROOT/vendor/preble_src/_stubs:$ROOT/vendor/preble_src/preble:$ROOT" \
  PREBLE_POLICY="$pol" PREBLE_ROUTE=rank PREBLE_FEED_HITS="$feed" \
  PREBLE_GUARD="$guard" PREBLE_RUNTIMES="$ENG" \
    nohup "$CERES_PY" dispatch/preble_balancer.py --port "$CERES_BAL_PORT" \
    > /tmp/prefix_balancer.log 2>&1 &
  local c=""
  for _ in $(seq 1 40); do
    sleep 2
    c=$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 "http://127.0.0.1:$CERES_BAL_PORT/health")
    [ "$c" = "200" ] && break
  done
  [ "$c" = "200" ]
}

run_one() {
  local g="$1" rate="$2"
  local reqs=200
  eval "$(group_conf "$g")" || { echo "未知组 $g"; return 1; }
  start_balancer "$GROUP_POLICY" "$GROUP_FEED" "$GROUP_GUARD" || { echo "  [$g] balancer 失败"; return 1; }
  local trace="/tmp/prefixtrace_${rate}.csv"
  gen_trace "$trace" "$reqs" "$rate"
  local tag="P${g}_${rate}"
  CERES_SHARED_PREAMBLE="$(cat "$PREAMBLE_FILE")" \
  CERES_WF_PLAN_MODE=static CERES_LAS_EXIT=0 CERES_PLAN_CACHE=0 \
  CERES_WF_CACHE="$CERES_WF_CACHE" CERES_WHOLE_CACHE="$CERES_WHOLE_CACHE" \
  BASE="$CERES_ENG_BASE" N="$NENG" SKIP_ENGINE_START=1 BAL_EXTERNAL=1 \
  BAL_PORT="$CERES_BAL_PORT" TAG="$tag" MODE=wf \
  DATASET="$ROOT/data/datasets/wf200.jsonl" TRACE="$trace" REQS="$reqs" \
  CONC=16 MAX_TOKENS=128 CERES_TRANSPORT=direct CERES_REQ_TIMEOUT=180 \
    timeout 900 bash Kairos/serving/run_trace.sh > "$OUT/${tag}.log" 2>&1
  local outdir
  outdir=$(ls -1dt "$ROOT/e2e/${tag}_"* 2>/dev/null | head -1)
  local metrics
  metrics=$("$CERES_PY" - "$outdir" <<'PY'
import os, re, sys
d = sys.argv[1]
def first(path, pat):
    try:
        for ln in open(path, encoding="utf-8", errors="replace"):
            m = re.search(pat, ln)
            if m: return m.group(1)
    except OSError: pass
    return ""
summ = os.path.join(d, "summary.txt"); fl = os.path.join(d, "frontend.log")
vals = [first(summ, r"^mean=([0-9.]+)s"), first(summ, r"\bp90=([0-9.]+)s"),
        first(summ, r"\bp99=([0-9.]+)s"), first(summ, r"acc=([0-9.]+)%"),
        first(fl, r"calls_per_req=([0-9.]+)"), first(fl, r"\[wf_cache\] hits=([0-9]+)"),
        first(fl, r"attempt=([0-9]+)"), first(summ, r"attain=\s*([0-9.]+)%")]
print(",".join(v or "" for v in vals))
PY
)
  echo "$g,wf200,$rate,$reqs,$metrics,$outdir" >> "$CSV"
  echo "  [$g] wf200+prefix @${rate}tps metrics=$metrics"
}

echo "== 高前缀共享 D/E/C 对照 -> $OUT"
for rate in $RATES; do
  for g in C D E; do run_one "$g" "$rate"; done
done
echo
echo "== 汇总 =="
cat "$CSV"
