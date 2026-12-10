#!/usr/bin/env bash
# ============================================================================
#  tests/gpu/run_las_quality.sh —— LAS 质量配对实验
#
#  同一批题、同一模型与派发配置，只切换 LAS 行为：
#    legacy   ：旧的"整图提前交付"（会跳过必需后继）
#    siblings ：新语义（只跳过等价兄弟，必需后继照常执行）
#  另外跑一组 LAS 关闭作为参照。逐题配对统计：
#    right→wrong / wrong→right / 两组都错 / 两组都对
#
#  用法：bash tests/gpu/run_las_quality.sh [题数，默认 50]
#  结果：e2e_lasq/<时间戳>/ 下的 wf_*.json + summary.txt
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

NQS="${1:-50}"
OUT="${OUT_ROOT:-$ROOT/e2e_lasq/$(date +%m%d_%H%M)}"
mkdir -p "$OUT"

ENG="http://127.0.0.1:${CERES_ENG_BASE}/generate"
for i in $(seq 1 $((NENG - 1))); do ENG="$ENG,http://127.0.0.1:$((CERES_ENG_BASE + i))/generate"; done

# 取前 NQS 题
DS="$OUT/lasq_ds.jsonl"
head -n "$NQS" data/datasets/knob60.jsonl > "$DS"
"$CERES_PY" - "$OUT/lasq_trace.csv" "$NQS" <<'PY'
import sys, datetime
path, n = sys.argv[1], int(sys.argv[2])
t0 = datetime.datetime(2026, 1, 1)
with open(path, "w") as fh:
    fh.write("TIMESTAMP\n")
    for i in range(n):
        fh.write((t0 + datetime.timedelta(seconds=i / 4.0)).strftime("%Y-%m-%d %H:%M:%S.%f") + "\n")
PY

start_balancer() {
  pkill -9 -f 'dispatch/preble_balancer.py' 2>/dev/null
  sleep 1
  PYTHONPATH="$ROOT/vendor/preble_src/_stubs:$ROOT/vendor/preble_src/preble:$ROOT" \
  PREBLE_POLICY=least PREBLE_FEED_HITS=0 PREBLE_GUARD=0 PREBLE_RUNTIMES="$ENG" \
    nohup "$CERES_PY" dispatch/preble_balancer.py --port "$CERES_BAL_PORT" \
    > /tmp/lasq_balancer.log 2>&1 &
  local c=""
  for _ in $(seq 1 40); do
    sleep 2
    c=$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 "http://127.0.0.1:$CERES_BAL_PORT/health")
    [ "$c" = "200" ] && break
  done
  [ "$c" = "200" ]
}

run_cfg() {  # run_cfg <name> <LAS_MODE> <LAS_ON>
  local name="$1" mode="$2" on="$3"
  start_balancer || { echo "  [$name] balancer 起不来"; return 1; }
  local tag="LQ_${name}"
  CERES_WF_PLAN_MODE=static CERES_PLAN_CACHE=0 CERES_WF_CACHE=0 CERES_WHOLE_CACHE=0 \
  CERES_LAS_EXIT="$on" CERES_LAS_THETA=0 CERES_LAS_MODE="$mode" \
  BASE="$CERES_ENG_BASE" N="$NENG" SKIP_ENGINE_START=1 BAL_EXTERNAL=1 \
  BAL_PORT="$CERES_BAL_PORT" TAG="$tag" MODE=wf \
  DATASET="$DS" TRACE="$OUT/lasq_trace.csv" REQS="$NQS" \
  CONC=8 MAX_TOKENS=128 CERES_TRANSPORT=direct CERES_REQ_TIMEOUT=180 \
    timeout 1200 bash Kairos/serving/run_trace.sh > "$OUT/${name}.log" 2>&1
  local rc=$?
  local d
  d=$(ls -1dt "$ROOT/e2e/${tag}_"* 2>/dev/null | head -1)
  [ -n "$d" ] && cp "$d/wf.json" "$OUT/wf_${name}.json"
  echo "  [$name] rc=$rc out=$d"
  grep -E '\[las_exit\]|\[las_trig\]' "$OUT/${name}.log" | sed 's/^/    /'
  return 0
}

echo "== LAS 质量配对：$NQS 题，输出 $OUT"
run_cfg las_off siblings 0
run_cfg legacy  legacy   1
run_cfg siblings siblings 1

echo
echo "== 逐题配对（正确率与转移）=="
"$CERES_PY" - "$OUT" <<'PY'
import json, os, sys
d = sys.argv[1]
def load(name):
    p = os.path.join(d, "wf_%s.json" % name)
    if not os.path.isfile(p):
        return {}
    rows = json.load(open(p, encoding="utf-8"))
    return {str(x.get("qid")): x for x in rows}
sets = {n: load(n) for n in ("las_off", "legacy", "siblings")}
qids = sorted(set().union(*[set(v) for v in sets.values()]))
print("配置        数量  正确   正确率")
for n, rows in sets.items():
    ok = sum(1 for q in qids if (rows.get(q) or {}).get("correct"))
    print("%-10s  %4d  %4d  %5.1f%%" % (n, len(rows), ok, 100.0 * ok / max(1, len(rows))))
print()
print("配对转移（legacy → siblings）：")
tr = {"right→wrong": 0, "wrong→right": 0, "both right": 0, "both wrong": 0}
for q in qids:
    a = (sets["legacy"].get(q) or {}).get("correct")
    b = (sets["siblings"].get(q) or {}).get("correct")
    if a is None or b is None:
        continue
    if a and not b: tr["right→wrong"] += 1
    elif b and not a: tr["wrong→right"] += 1
    elif a and b: tr["both right"] += 1
    else: tr["both wrong"] += 1
for k, v in tr.items():
    print("  %-12s %d" % (k, v))
PY
