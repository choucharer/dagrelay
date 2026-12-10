#!/usr/bin/env bash
# ============================================================================
#  tests/gpu/run_dup_matrix.sh —— 受控重复负载（dup_g05）上的 A–E 补充实验
#
#  dup_g05：24 条请求 / 12 种独立整题（整题重复率 50%），用于区分
#    A 无缓存  vs  B 整题缓存（整题重复直接命中）
#    B        vs  C 步骤缓存（步骤级命中 96 次题内重复）
#  速率：12 req/s，共 24 条。
#
#  用法：bash tests/gpu/run_dup_matrix.sh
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

RATE="${1:-12}"
REQS="${2:-24}"
OUT="${OUT_ROOT:-$ROOT/e2e_matrix/dup_$(date +%m%d_%H%M)}"
mkdir -p "$OUT"
CSV="$OUT/dup.csv"
echo "group,dataset,rate,reqs,mean,p90,p99,acc,calls_per_req,cache_hits,attempts,whole_hits,attain,outdir" > "$CSV"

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
    A) echo "CERES_WF_CACHE=0 CERES_WHOLE_CACHE=0 GROUP_POLICY=least GROUP_FEED=0 GROUP_GUARD=0" ;;
    B) echo "CERES_WF_CACHE=0 CERES_WHOLE_CACHE=1 GROUP_POLICY=least GROUP_FEED=0 GROUP_GUARD=0" ;;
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
    > /tmp/dup_balancer.log 2>&1 &
  local c=""
  for _ in $(seq 1 40); do
    sleep 2
    c=$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 "http://127.0.0.1:$CERES_BAL_PORT/health")
    [ "$c" = "200" ] && break
  done
  [ "$c" = "200" ]
}

run_one() {
  local g="$1"
  eval "$(group_conf "$g")" || { echo "未知组 $g"; return 1; }
  start_balancer "$GROUP_POLICY" "$GROUP_FEED" "$GROUP_GUARD" || { echo "  [$g] balancer 失败"; return 1; }
  local trace="/tmp/duptrace_${RATE}.csv"
  gen_trace "$trace" "$REQS" "$RATE"
  local tag="D${g}dup"
  CERES_WF_PLAN_MODE=static CERES_LAS_EXIT=0 CERES_PLAN_CACHE=0 \
  CERES_WF_CACHE="$CERES_WF_CACHE" CERES_WHOLE_CACHE="$CERES_WHOLE_CACHE" \
  BASE="$CERES_ENG_BASE" N="$NENG" SKIP_ENGINE_START=1 BAL_EXTERNAL=1 \
  BAL_PORT="$CERES_BAL_PORT" TAG="$tag" MODE=wf \
  DATASET="$ROOT/data/datasets/dup_g05.jsonl" TRACE="$trace" REQS="$REQS" \
  CONC=8 MAX_TOKENS=128 CERES_TRANSPORT=direct CERES_REQ_TIMEOUT=180 \
    timeout 900 bash Kairos/serving/run_trace.sh > "$OUT/${tag}.log" 2>&1
  local outdir
  outdir=$(ls -1dt "$ROOT/e2e/${tag}_"* 2>/dev/null | head -1)
  local metrics
  metrics=$("$CERES_PY" - "$outdir" <<'PY'
import json, os, re, sys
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
        first(fl, r"attempt=([0-9]+)")]
wh = 0
try:
    rows = json.load(open(os.path.join(d, "wf.json"), encoding="utf-8"))
    wh = sum(int(x.get("whole_hit") or 0) for x in rows)
except Exception: pass
attr = first(summ, r"attain=\s*([0-9.]+)%")
print(",".join(vals + [str(wh), attr or ""]))
PY
)
  echo "$g,dup_g05,$RATE,$REQS,$metrics,$outdir" >> "$CSV"
  echo "  [$g] dup_g05 @${RATE}tps metrics=$metrics"
}

echo "== dup_g05 补充实验 -> $OUT"
for g in A B C D E; do run_one "$g"; done
echo
echo "== 汇总 =="
cat "$CSV"
