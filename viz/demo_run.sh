#!/bin/bash
# ============================================================================
#  viz/demo_run.sh —— 一键演示：确保引擎与派发器就绪，跑一轮可视化负载
#
#  用法： bash viz/demo_run.sh [--release|-r] [--stop] [数据集 轨迹 请求数]
#    --release  跑完自动停掉引擎与派发器，释放 GPU
#    --stop     只停引擎与派发器（不跑演示）
#
#  默认负载：dup_g05（有 L1 命中）+ 其 2tps 轨迹 + 24 请求
#  事件写到 /tmp/ceres_viz.ndjson，由本地 viz/server.py 轮询展示。
#  模型目录：优先环境变量 CERES_MODEL，其次 ~/.ceres_model 或 $ROOT/.ceres_model
# ============================================================================
set -u
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(dirname "$HERE")"
# shellcheck disable=SC1091
source "$ROOT/env.sh"
cd "$ROOT" || exit 1

RELEASE=0
STOP_ONLY=0
ARGS=()
for a in "$@"; do
  case "$a" in
    --release|-r) RELEASE=1 ;;
    --stop)       STOP_ONLY=1 ;;
    *)            ARGS+=("$a") ;;
  esac
done

stop_all() {
  echo "[viz] 停止派发器与引擎..."
  pkill -9 -f 'preble_balancer\.py' 2>/dev/null
  pkill -9 -f 'VLLM::EngineCore' 2>/dev/null
  pkill -9 -f 'vllm_api_server\.py' 2>/dev/null
  sleep 2
  n=$(pgrep -f 'vllm_api_server\.py|VLLM::EngineCore' 2>/dev/null | wc -l)
  echo "[viz] 剩余进程: $n"
}

if [ "$STOP_ONLY" = "1" ]; then
  stop_all
  exit 0
fi

# ---- 模型目录 ----
if [ ! -d "${CERES_MODEL:-}" ]; then
  for f in "$HOME/.ceres_model" "$ROOT/.ceres_model"; do
    if [ -f "$f" ]; then
      CERES_MODEL="$(tr -d '\r\n' < "$f")"
      break
    fi
  done
fi
if [ ! -d "${CERES_MODEL:-}" ]; then
  echo "[viz] 缺少模型目录：请设置 CERES_MODEL，或把路径写入 ~/.ceres_model"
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

echo "[viz] 检查引擎..."
ok=0
for i in $(seq 0 $((NENG - 1))); do
  p=$((CERES_ENG_BASE + i))
  r=$(curl -s --max-time 20 -X POST "http://127.0.0.1:$p/generate" -H 'Content-Type: application/json' \
      -d '{"prompt":"2+2?","max_tokens":4,"temperature":0}' 2>/dev/null)
  echo "$r" | grep -qE '"completion_tokens": *[1-9]' && ok=$((ok + 1))
done
echo "[viz] 可推理引擎: $ok/$NENG"
if [ "$ok" -lt "$NENG" ]; then
  echo "[viz] 启动引擎（冷启动 4 个约 3 分钟）..."
  bash "$ROOT/scripts/start_engines.sh" || exit 1
fi

# 等所有引擎真正可推理，避免"只起来一台就开始派发"
want=$NENG
waited=0
while [ "$ok" -lt "$want" ] && [ "$waited" -lt 600 ]; do
  sleep 5
  waited=$((waited + 5))
  ok=0
  for i in $(seq 0 $((NENG - 1))); do
    p=$((CERES_ENG_BASE + i))
    r=$(curl -s --max-time 15 -X POST "http://127.0.0.1:$p/generate" -H 'Content-Type: application/json' \
        -d '{"prompt":"2+2?","max_tokens":4,"temperature":0}' 2>/dev/null)
    echo "$r" | grep -qE '"completion_tokens": *[1-9]' && ok=$((ok + 1))
  done
  echo "[viz] 等待引擎就绪: $ok/$want（已等 ${waited}s）"
done
[ "$ok" -lt "$want" ] && { echo "[viz] 引擎未全部就绪（$ok/$want），放弃本次演示"; exit 1; }
echo "[viz] 引擎全部就绪: $ok/$want"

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
[ "$c" != "200" ] && { echo "[viz] 派发器未就绪"; tail -3 /tmp/viz_demo_balancer.log; exit 1; }

echo "[viz] 跑演示负载: $(basename "$DS") × $REQS"
rm -f "$VIZ_FILE"
CERES_VIZ=1 CERES_VIZ_FILE="$VIZ_FILE" \
CERES_PLAN_CACHE=0 CERES_WF_CACHE=1 CERES_STEP_KEY=1 CERES_WF_SKEY=1 \
CERES_WF_PLAN_MODE=static CERES_LAS_EXIT="${CERES_LAS_EXIT:-0}" \
BASE="$CERES_ENG_BASE" N="$NENG" SKIP_ENGINE_START=1 BAL_EXTERNAL=1 \
BAL_PORT="$BAL_PORT" TAG=Viz MODE=wf \
DATASET="$DS" TRACE="$TR" REQS="$REQS" CONC=8 MAX_TOKENS=128 \
CERES_TRANSPORT=direct CERES_REQ_TIMEOUT=180 \
  timeout 900 bash Kairos/serving/run_trace.sh > /tmp/viz_demo_run.log 2>&1

n=$(wc -l < "$VIZ_FILE" 2>/dev/null || echo 0)
echo "[viz] 完成，事件 $n 条 → $VIZ_FILE"

if [ "$RELEASE" = "1" ]; then
  stop_all
fi
