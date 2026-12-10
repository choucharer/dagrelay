#!/usr/bin/env bash
# ============================================================================
#  tests/gpu/run_matrix.sh —— A–E 五组对照实验矩阵
#
#  组别（workplan §5）
#    A 无答案缓存            + Least          （共同起点）
#    B 整题精确缓存          + Least
#    C 步骤精确缓存          + Least
#    D 步骤精确缓存 + 同栈 Preble（关闭提示与护栏）
#    E 步骤精确缓存 + 同栈 Preble（开启前缀提示 + 护栏）
#  负载：knob60（120 条 3 步）、wf200（200 条 1/2/4 步）
#  速率：8 / 16 / 32 req/s
#
#  用法：
#    bash tests/gpu/run_matrix.sh --smoke     # 只跑 C 组 knob60@8 的前 24 条
#    bash tests/gpu/run_matrix.sh             # 完整矩阵（结果写入 e2e_matrix/）
# ============================================================================
set -u
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(dirname "$(dirname "$HERE")")"
# shellcheck disable=SC1091
source "$ROOT/env.sh"
cd "$ROOT" || exit 1
# env.sh 里的 CERES_MODEL 只是占位符；这里解析成本机真实模型目录
# （preble_balancer 的 tokenizer patch 需要它）
if [ ! -d "${CERES_MODEL:-}" ]; then
  for _f in "$HOME/.ceres_model" "$ROOT/.ceres_model"; do
    if [ -f "$_f" ]; then
      CERES_MODEL="$(tr -d '\r\n' < "$_f")"
      break
    fi
  done
fi
export CERES_MODEL
echo "[matrix] CERES_MODEL=$CERES_MODEL"

SMOKE=0
[ "${1:-}" = "--smoke" ] && SMOKE=1
OUT_ROOT="${OUT_ROOT:-$ROOT/e2e_matrix/$(date +%m%d_%H%M)}"
mkdir -p "$OUT_ROOT"
CSV="$OUT_ROOT/matrix.csv"
[ -f "$CSV" ] || echo "group,dataset,rate,reqs,mean,p90,p99,acc,calls_per_req,cache_hits,attempts,whole_hits,attain,outdir" > "$CSV"

ENG="http://127.0.0.1:${CERES_ENG_BASE}/generate"
for i in $(seq 1 $((NENG - 1))); do ENG="$ENG,http://127.0.0.1:$((CERES_ENG_BASE + i))/generate"; done

gen_trace() {  # gen_trace <file> <n> <rate>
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

group_conf() {  # group_conf <A..E>  -> 打印 KEY=VALUE（供 env 使用）
  case "$1" in
    A) echo "CERES_WF_CACHE=0 CERES_WHOLE_CACHE=0 GROUP_POLICY=least GROUP_FEED=0 GROUP_GUARD=0" ;;
    B) echo "CERES_WF_CACHE=0 CERES_WHOLE_CACHE=1 GROUP_POLICY=least GROUP_FEED=0 GROUP_GUARD=0" ;;
    C) echo "CERES_WF_CACHE=1 CERES_WHOLE_CACHE=0 GROUP_POLICY=least GROUP_FEED=0 GROUP_GUARD=0" ;;
    D) echo "CERES_WF_CACHE=1 CERES_WHOLE_CACHE=0 GROUP_POLICY=custom GROUP_FEED=0 GROUP_GUARD=0" ;;
    E) echo "CERES_WF_CACHE=1 CERES_WHOLE_CACHE=0 GROUP_POLICY=custom GROUP_FEED=1 GROUP_GUARD=1" ;;
    *)  return 1 ;;
  esac
}

start_balancer() {  # start_balancer <policy> <feed> <guard>
  local pol="$1" feed="$2" guard="$3"
  pkill -9 -f 'dispatch/preble_balancer.py' 2>/dev/null
  sleep 1
  PYTHONPATH="$ROOT/vendor/preble_src/_stubs:$ROOT/vendor/preble_src/preble:$ROOT" \
  PREBLE_POLICY="$pol" PREBLE_ROUTE=rank PREBLE_FEED_HITS="$feed" \
  PREBLE_GUARD="$guard" PREBLE_RUNTIMES="$ENG" \
    nohup "$CERES_PY" dispatch/preble_balancer.py --port "$CERES_BAL_PORT" \
    > /tmp/matrix_balancer.log 2>&1 &
  local c=""
  for _ in $(seq 1 40); do
    sleep 2
    c=$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 "http://127.0.0.1:$CERES_BAL_PORT/health")
    [ "$c" = "200" ] && break
  done
  [ "$c" = "200" ]
}

run_one() {  # run_one <group> <dataset> <rate> <reqs>
  local g="$1" ds="$2" rate="$3" reqs="$4"
  eval "$(group_conf "$g")" || { echo "未知组 $g"; return 1; }
  start_balancer "$GROUP_POLICY" "$GROUP_FEED" "$GROUP_GUARD" || { echo "  [$g] balancer 起不来"; return 1; }

  local trace="/tmp/mtrace_${ds}_${rate}.csv"
  gen_trace "$trace" "$reqs" "$rate"
  local tag="M${g}_${ds}_${rate//./p}"
  local before
  before=$(date +%s)

  CERES_WF_PLAN_MODE=static CERES_LAS_EXIT=0 CERES_PLAN_CACHE=0 \
  CERES_WF_CACHE="$CERES_WF_CACHE" CERES_WHOLE_CACHE="$CERES_WHOLE_CACHE" \
  BASE="$CERES_ENG_BASE" N="$NENG" SKIP_ENGINE_START=1 BAL_EXTERNAL=1 \
  BAL_PORT="$CERES_BAL_PORT" TAG="$tag" MODE=wf \
  DATASET="$ROOT/data/datasets/$ds.jsonl" TRACE="$trace" REQS="$reqs" \
  CONC=16 MAX_TOKENS=128 CERES_TRANSPORT=direct CERES_REQ_TIMEOUT=180 \
    timeout 900 bash Kairos/serving/run_trace.sh > "$OUT_ROOT/${tag}.log" 2>&1
  local rc=$?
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
            if m:
                return m.group(1)
    except OSError:
        pass
    return ""

summ = os.path.join(d, "summary.txt")
fl = os.path.join(d, "frontend.log")
mean = first(summ, r"^mean=([0-9.]+)s")
p90 = first(summ, r"\bp90=([0-9.]+)s")
p99 = first(summ, r"\bp99=([0-9.]+)s")
acc = first(summ, r"acc=([0-9.]+)%")
attr = first(summ, r"attain=\s*([0-9.]+)%")
calls = first(fl, r"calls_per_req=([0-9.]+)")
hits = first(fl, r"\[wf_cache\] hits=([0-9]+)")
att = first(fl, r"attempt=([0-9]+)")
wh = 0
try:
    rows = json.load(open(os.path.join(d, "wf.json"), encoding="utf-8"))
    wh = sum(int(x.get("whole_hit") or 0) for x in rows)
except Exception:
    pass
print(",".join([mean or "", p90 or "", p99 or "", acc or "", calls or "",
                hits or "", att or "", str(wh), attr or ""]))
PY
)
  echo "$g,$ds,$rate,$reqs,$metrics,$outdir" >> "$CSV"
  echo "  [$g] $ds @${rate}tps reqs=$reqs rc=$rc metrics=$metrics"
}

echo "== 矩阵输出目录: $OUT_ROOT"
if [ "$SMOKE" = "1" ]; then
  echo "== SMOKE: C 组 knob60 @8tps 前 24 条"
  run_one C knob60 8 24
  echo "== SMOKE 完成，CSV:"; cat "$CSV"
  exit 0
fi

for g in A B C D E; do
  echo "==== 组 $g ===="
  for rate in 8 16 32; do
    run_one "$g" knob60 "$rate" 120
    run_one "$g" wf200 "$rate" 200
  done
done

echo
echo "== 矩阵汇总（均值按组）=="
"$CERES_PY" - "$CSV" <<'PY'
import csv, sys, collections
rows = list(csv.DictReader(open(sys.argv[1], encoding="utf-8")))
agg = collections.defaultdict(list)
for r in rows:
    for k in ("mean", "p90", "p99"):
        try:
            agg[(r["group"], k)].append(float(r[k]))
        except (KeyError, ValueError):
            pass
print("组   mean(s)   p90(s)   p99(s)   n")
for g in "ABCDE":
    m = agg.get((g, "mean"), [])
    p9 = agg.get((g, "p90"), [])
    p99 = agg.get((g, "p99"), [])
    if not m:
        continue
    print("%s   %7.3f  %7.3f  %7.3f   %d" % (
        g, sum(m)/len(m),
        sum(p9)/len(p9) if p9 else 0,
        sum(p99)/len(p99) if p99 else 0, len(m)))
print("\nCSV:", sys.argv[1])
PY
