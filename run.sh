#!/usr/bin/env bash
# ============================================================================
#  DAGRelay / run.sh —— 唯一入口
#
#  ./run.sh check       环境自检（不占 GPU）
#  ./run.sh engines     起 N 个引擎（顺序启动，每个等 serving <port>）
#  ./run.sh stop        停引擎与派发器
#  ./run.sh smoke       端到端冒烟（10 请求，复用已在跑的引擎）
# ============================================================================
set -u
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "$HERE/env.sh"
cd "$CERES_ROOT" || exit 1

ok()  { printf '  \033[32m✅\033[0m %s\n' "$*"; }
bad() { printf '  \033[31m❌\033[0m %s\n' "$*"; }
info(){ printf '  %s\n' "$*"; }

cmd_check () {
  echo "==== 环境自检 ===="
  [ -x "$CERES_PY" ] && ok "python: $CERES_PY" || bad "python 不存在: $CERES_PY"
  "$CERES_PY" -c 'import sys; print("     版本", sys.version.split()[0])' 2>/dev/null
  "$CERES_PY" -c 'import fastapi, uvicorn, numpy; print("     fastapi/uvicorn/numpy OK")' 2>/dev/null \
    || bad "服务层依赖缺失（pip install -r requirements.txt）"
  [ -d "$CERES_MODEL" ] && ok "模型: $CERES_MODEL" || bad "模型路径不存在: $CERES_MODEL"
  command -v nvidia-smi >/dev/null && {
    ok "GPU:"; nvidia-smi --query-gpu=index,memory.used,memory.total --format=csv,noheader | sed 's/^/     /'
  } || bad "没有 nvidia-smi"
  local free=0
  for i in $(seq 0 $((NENG-1))); do
    local p=$((CERES_ENG_BASE+i))
    local c; c=$(curl -s -o /dev/null -w '%{http_code}' --max-time 1 "http://127.0.0.1:$p/health" 2>/dev/null)
    [ "$c" = "200" ] && free=$((free+1))
  done
  info "引擎 ${CERES_ENG_BASE}..$((CERES_ENG_BASE+NENG-1)) 端口已有服务: $free/$NENG"
  info "派发器端口: $CERES_BAL_PORT"
  if [ "$CERES_MODEL" != "/path/to/Llama-3-8B-Instruct" ] && [ -d "$CERES_MODEL" ]; then
    echo "  ⇒ 可以 ./run.sh engines"
  else
    echo "  ⇒ 请先在 env.sh 里把 CERES_MODEL 改成真实路径"
  fi
}

cmd_engines () { bash "$HERE/scripts/start_engines.sh"; }
cmd_stop ()    { bash "$HERE/scripts/stop.sh"; }

cmd_smoke () {
  echo "==== 端到端冒烟（10 请求，复用已在跑的引擎）===="
  local trace="$CERES_ROOT/data/traces/knob60_16tps.csv"
  local dataset="$CERES_ROOT/data/datasets/knob60.jsonl"
  if [ ! -r "$trace" ] || [ ! -r "$dataset" ]; then
    bad "冒烟需要可读的输入：$trace 和 $dataset"
    return 1
  fi
  local T status
  T="$(mktemp "${TMPDIR:-/tmp}/dagrelay-smoke.XXXXXXXX")" || return
  if ! head -11 "$trace" > "$T"; then
    rm -f -- "$T"
    return 1
  fi
  info "trace: $T（表头 + 10 行）"
  TRACE="$T" DATASET="$dataset" \
  MODE=wf REQS=10 CONC=8 MAX_TOKENS=64 \
  BASE="$CERES_ENG_BASE" N="$NENG" BAL_PORT="$CERES_BAL_PORT" \
  SKIP_ENGINE_START=1 BAL_EXTERNAL=0 TAG=smoke \
  CERES_TRANSPORT=direct CERES_PLAN_CACHE=0 CERES_WF_CACHE=1 \
    bash "$CERES_ROOT/Kairos/serving/run_trace.sh"
  status=$?
  rm -f -- "$T"
  [ "$status" -eq 0 ] || return "$status"
  echo "  结果目录: $(ls -dt "$CERES_ROOT"/e2e/smoke_* 2>/dev/null | head -1)"
}


PHASE="${1:-}"
case "$PHASE" in
  ""|help|-h|--help)
    sed -n '2,12p' "$0" | sed 's/^#  \{0,2\}//'
    ;;
  check)     cmd_check ;;
  engines)   cmd_engines ;;
  stop)      cmd_stop ;;
  smoke)     cmd_smoke ;;
esac
