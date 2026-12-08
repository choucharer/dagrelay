#!/bin/bash
# ============================================================================
#  viz/demo_run.sh —— 可视化用的三段式操作
#
#   bash viz/demo_run.sh --engines-only   只启动引擎并等到全部可推理（不派发）
#   bash viz/demo_run.sh --demo-only      只跑一轮演示（要求引擎已就绪）
#   bash viz/demo_run.sh --demo-only --release   跑完演示后释放引擎
#   bash viz/demo_run.sh --stop           只停止引擎与派发器
#
#   不带参数 = 老行为（起引擎 → 等就绪 → 演示 → 不释放）
#   事件写到 /tmp/ceres_viz.ndjson，由本地 viz/server.py 轮询展示。
#   模型目录：CERES_MODEL，或 ~/.ceres_model / $ROOT/.ceres_model
# ============================================================================
set -u
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(dirname "$HERE")"
# shellcheck disable=SC1091
source "$ROOT/env.sh"
cd "$ROOT" || exit 1

MODE="full"
RELEASE=0
WITH_LAS=0
ARGS=()
for a in "$@"; do
  case "$a" in
    --engines-only) MODE="engines" ;;
    --demo-only)    MODE="demo" ;;
    --release|-r)   RELEASE=1 ;;
    --with-las)     WITH_LAS=1 ;;
    --stop)         MODE="stop" ;;
    *)              ARGS+=("$a") ;;
  esac
done

stop_all() {
  echo "[viz] 停止派发器与引擎..."
  pkill -9 -f 'preble_balancer\.py' 2>/dev/null
  pkill -9 -f 'VLLM::EngineCore' 2>/dev/null
  pkill -9 -f 'vllm_api_server\.py' 2>/dev/null
  sleep 3
  n=$(pgrep -f 'vllm_api_server\.py|VLLM::EngineCore' 2>/dev/null | wc -l)
  echo "[viz] 剩余进程: $n"
}

if [ "$MODE" = "stop" ]; then
  stop_all
  exit 0
fi

# ---- 模型目录 ----
if [ ! -d "${CERES_MODEL:-}" ]; then
  for f in "$HOME/.ceres_model" "$ROOT/.ceres_model"; do
    if [ -f "$f" ]; then CERES_MODEL="$(tr -d '\r\n' < "$f")"; break; fi
  done
fi
if [ ! -d "${CERES_MODEL:-}" ]; then
  echo "[viz] 缺少模型目录：请设置 CERES_MODEL，或写入 ~/.ceres_model"
  exit 1
fi
export CERES_MODEL

DS="${ARGS[0]:-$ROOT/data/datasets/dup_g05.jsonl}"
TR="${ARGS[1]:-$ROOT/data/traces/dup_g05_2tps.csv}"
REQS="${ARGS[2]:-24}"
VIZ_FILE="${CERES_VIZ_FILE:-/tmp/ceres_viz.ndjson}"
BAL_PORT="${CERES_BAL_PORT:-8280}"
ENG="http://127.0.0.1:${CERES_ENG_BASE}/generate"
for i in $(seq 1 $((NENG - 1))); do
  ENG="$ENG,http://127.0.0.1:$((CERES_ENG_BASE + i))/generate"
done

probe_engines() {
  local n=0 i p r
  for i in $(seq 0 $((NENG - 1))); do
    p=$((CERES_ENG_BASE + i))
    r=$(curl -s --max-time 15 -X POST "http://127.0.0.1:$p/generate" -H 'Content-Type: application/json' \
        -d '{"prompt":"2+2?","max_tokens":4,"temperature":0}' 2>/dev/null)
    echo "$r" | grep -qE '"completion_tokens": *[1-9]' && n=$((n + 1))
  done
  echo "$n"
}

cleanup_orphans() {
  local n
  n=$(pgrep -c -f 'VLLM::EngineCore' 2>/dev/null || echo 0)
  if [ "$n" != "0" ]; then
    echo "[viz] 发现 $n 个残留 VLLM::EngineCore（占着显存），先清理"
    pkill -9 -f 'VLLM::EngineCore' 2>/dev/null
    sleep 5
  fi
}

ensure_engines() {
  local ok
  cleanup_orphans
  ok=$(probe_engines)
  echo "[viz] 可推理引擎: $ok/$NENG"
  if [ "$ok" -lt "$NENG" ]; then
    echo "[viz] 启动引擎（冷启动 4 个约 3 分钟）..."
    bash "$ROOT/scripts/start_engines.sh" || exit 1
  fi
  local waited=0
  while [ "$ok" -lt "$NENG" ] && [ "$waited" -lt 600 ]; do
    sleep 5
    waited=$((waited + 5))
    ok=$(probe_engines)
    echo "[viz] 等待引擎就绪: $ok/$NENG（已等 ${waited}s）"
  done
  if [ "$ok" -lt "$NENG" ]; then
    echo "[viz] 引擎未全部就绪（$ok/$NENG），放弃"
    exit 1
  fi
  echo "[viz] 引擎全部就绪: $ok/$NENG"
}

if [ "$MODE" = "engines" ]; then
  ensure_engines
  echo "[viz] 引擎已就绪，可以做下一步（派发请求）"
  exit 0
fi

if [ "$MODE" = "demo" ]; then
  ok=$(probe_engines)
  if [ "$ok" -lt "$NENG" ]; then
    echo "[viz] 引擎未就绪（$ok/$NENG），请先点【启动引擎】"
    exit 2
  fi
  echo "[viz] 引擎就绪: $ok/$NENG"
else
  ensure_engines
fi

echo "[viz] 重启派发器..."
pkill -9 -f 'preble_balancer\.py' 2>/dev/null
sleep 2
PYTHONPATH="$ROOT/vendor/preble_src/_stubs:$ROOT/vendor/preble_src/preble:$ROOT" \
PREBLE_POLICY=custom PREBLE_ROUTE=rank PREBLE_FEED_HITS=1 PREBLE_RUNTIMES="$ENG" \
  nohup "$CERES_PY" dispatch/preble_balancer.py --port "$BAL_PORT" \
  > /tmp/viz_demo_balancer.log 2>&1 &
c=""
for i in $(seq 1 40); do
  sleep 2
  c=$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 "http://127.0.0.1:$BAL_PORT/health")
  [ "$c" = "200" ] && break
done
echo "[viz] 派发器: ${c:-?}"
[ "$c" != "200" ] && { tail -3 /tmp/viz_demo_balancer.log; exit 1; }

# ---- 生成混合演示负载：一半重复题（L1 命中），一半并行重复步（LAS 提前退出）----
MIX_DS="$ROOT/data/datasets/viz_mixed.jsonl"
MIX_TR="/tmp/viz_mixed_4tps.csv"
"$CERES_PY" - <<'PY'
import json, os, datetime
ROOT = os.environ["CERES_ROOT"]
dup = [json.loads(l) for l in open(os.path.join(ROOT, "data/datasets/dup_g05.jsonl"), encoding="utf-8") if l.strip()][:10]
las = [json.loads(l) for l in open(os.path.join(ROOT, "data/datasets/wf4par.jsonl"), encoding="utf-8") if l.strip()][:20]
rows = []
for i, r in enumerate(dup):
    rr = dict(r); rr["qid"] = "mix_seed_%d" % i; rows.append(rr)
for i, r in enumerate(dup):
    rr = dict(r); rr["qid"] = "mix_dup_%d" % i; rows.append(rr)
for i, r in enumerate(las):
    rr = dict(r); rr["qid"] = "mix_las_%d" % i; rows.append(rr)
with open(os.path.join(ROOT, "data/datasets/viz_mixed.jsonl"), "w", encoding="utf-8") as fh:
    for r in rows:
        fh.write(json.dumps(r, ensure_ascii=False) + "\n")
t0 = datetime.datetime(2026, 1, 1)
with open("/tmp/viz_mixed_4tps.csv", "w") as fh:
    fh.write("TIMESTAMP\n")
    for i in range(len(rows)):
        fh.write((t0 + datetime.timedelta(seconds=i * 0.25)).strftime("%Y-%m-%d %H:%M:%S.%f") + "\n")
print("[viz] 混合负载: %d 条（种子 %d + 重复 %d + 并行 %d）" % (len(rows), len(dup), len(dup), len(las)))
PY
CERES_LAS_EXIT=1

echo "[viz] 第一段：重复题（LAS 关 → 展示 L1 命中）"
head -$((REQS + 1)) "$ROOT/data/traces/dup_g05_2tps.csv" > /tmp/viz_trace_a.csv
rm -f "$VIZ_FILE"
CERES_VIZ=1 CERES_VIZ_FILE=/tmp/viz_seg_a.ndjson \
CERES_PLAN_CACHE=0 CERES_WF_CACHE=1 CERES_STEP_KEY=1 CERES_WF_SKEY=1 \
CERES_WF_PLAN_MODE=static CERES_LAS_EXIT=0 \
BASE="$CERES_ENG_BASE" N="$NENG" SKIP_ENGINE_START=1 BAL_EXTERNAL=1 \
BAL_PORT="$BAL_PORT" TAG=VizA MODE=wf \
DATASET="$ROOT/data/datasets/dup_g05.jsonl" TRACE=/tmp/viz_trace_a.csv \
REQS=24 CONC=8 MAX_TOKENS=128 \
CERES_TRANSPORT=direct CERES_REQ_TIMEOUT=180 \
  timeout 900 bash Kairos/serving/run_trace.sh > /tmp/viz_run_a.log 2>&1
echo "[viz] A 段完成，事件 $(wc -l < /tmp/viz_seg_a.ndjson 2>/dev/null || echo 0) 条"

echo "[viz] 第二段：并行重复步题（LAS 开 → 展示提前退出）"
head -$((REQS + 1)) "$ROOT/data/traces/wf4par_4tps.csv" > /tmp/viz_trace_b.csv
CERES_VIZ=1 CERES_VIZ_FILE=/tmp/viz_seg_b.ndjson \
CERES_PLAN_CACHE=0 CERES_WF_CACHE=1 CERES_STEP_KEY=1 CERES_WF_SKEY=1 \
CERES_WF_PLAN_MODE=static CERES_LAS_EXIT=1 \
BASE="$CERES_ENG_BASE" N="$NENG" SKIP_ENGINE_START=1 BAL_EXTERNAL=1 \
BAL_PORT="$BAL_PORT" TAG=VizB MODE=wf \
DATASET="$ROOT/data/datasets/wf4par.jsonl" TRACE=/tmp/viz_trace_b.csv \
REQS=24 CONC=8 MAX_TOKENS=128 \
CERES_TRANSPORT=direct CERES_REQ_TIMEOUT=180 \
  timeout 900 bash Kairos/serving/run_trace.sh > /tmp/viz_run_b.log 2>&1
echo "[viz] B 段完成，事件 $(wc -l < /tmp/viz_seg_b.ndjson 2>/dev/null || echo 0) 条"

echo "[viz] 第三段：普通请求（LAS 关 + 缓存关 → 不命中、不提前退出）"
head -$((REQS + 1)) "$ROOT/data/traces/dup_g05_2tps.csv" > /tmp/viz_trace_c.csv
CERES_VIZ=1 CERES_VIZ_FILE=/tmp/viz_seg_c.ndjson \
CERES_PLAN_CACHE=0 CERES_WF_CACHE=0 CERES_STEP_KEY=0 CERES_WF_SKEY=0 \
CERES_WF_PLAN_MODE=static CERES_LAS_EXIT=0 \
BASE="$CERES_ENG_BASE" N="$NENG" SKIP_ENGINE_START=1 BAL_EXTERNAL=1 \
BAL_PORT="$BAL_PORT" TAG=VizC MODE=wf \
DATASET="$ROOT/data/datasets/dup_g05.jsonl" TRACE=/tmp/viz_trace_c.csv \
REQS=24 CONC=8 MAX_TOKENS=128 \
CERES_TRANSPORT=direct CERES_REQ_TIMEOUT=180 \
  timeout 900 bash Kairos/serving/run_trace.sh > /tmp/viz_run_c.log 2>&1
echo "[viz] C 段完成，事件 $(wc -l < /tmp/viz_seg_c.ndjson 2>/dev/null || echo 0) 条"
# 三段事件拼接为主文件（各段独立文件，避免新进程把前一段覆盖）
rm -f "$VIZ_FILE"
touch "$VIZ_FILE"
for f in /tmp/viz_seg_a.ndjson /tmp/viz_seg_b.ndjson /tmp/viz_seg_c.ndjson; do
  [ -f "$f" ] && cat "$f" >> "$VIZ_FILE"
done
echo "[viz] 合并完成，总事件 $(wc -l < "$VIZ_FILE") 条"

# 默认不自动释放引擎（由用户在页面上点【释放】）
if [ "$RELEASE" = "1" ]; then
  echo "[viz] （--release 已显式指定）等待页面播放完成后释放引擎..."
  sleep 10
  stop_all
fi
