#!/bin/bash
# ============================================================================
#  viz/demo_run.sh —— 可视化演示（单阶段混合负载，所有模块开关保持默认开启）
#
#   bash viz/demo_run.sh --engines-only   只启动引擎并等到全部可推理（不派发）
#   bash viz/demo_run.sh --demo-only      只跑一轮演示（要求引擎已就绪）
#   bash viz/demo_run.sh --stop           只停止引擎与派发器
#
#   混合负载（一次跑完，不切换任何模块开关）：
#     · 普通 topic（单步、唯一）        → 无命中、无提前退出，完整走引擎
#     · 重复 topic（同题出现两次）      → 第二次命中 L1 答案缓存
#     · 并行重复步 topic（wf4par）      → LAS 提前退出
#   数据集与 trace 在运行时生成到 /tmp，事件写 /tmp/ceres_viz.ndjson。
#   模型目录：CERES_MODEL，或 ~/.ceres_model / $ROOT/.ceres_model
# ============================================================================
set -u
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(dirname "$HERE")"
# shellcheck disable=SC1091
source "$ROOT/env.sh"
cd "$ROOT" || exit 1

MODE="demo"
RELEASE=0
ARGS=()
for a in "$@"; do
  case "$a" in
    --engines-only) MODE="engines" ;;
    --demo-only)    MODE="demo" ;;
    --release|-r)   RELEASE=1 ;;
    --stop)         MODE="stop" ;;
    *)              ARGS+=("$a") ;;
  esac
done


# ---- 归属校验：只杀"属于本仓库"的进程（共享账号安全）----
_is_owned() {
  _pid="$1"
  [ -d "/proc/$_pid" ] || return 1
  _cwd=$(readlink "/proc/$_pid/cwd" 2>/dev/null || echo "")
  case "$_cwd" in
    "$CERES_ROOT"|"$CERES_ROOT"/*) return 0 ;;
  esac
  # 祖先链检查（vLLM EngineCore 等子进程 cwd 可能不在仓库内）
  _p="$_pid"
  for _ in 1 2 3 4 5; do
    _pp=$(awk '{print $4}' "/proc/$_p/stat" 2>/dev/null || echo 0)
    [ "${_pp:-0}" -le 1 ] && break
    if tr '\0' ' ' < "/proc/$_pp/cmdline" 2>/dev/null \
        | grep -qE 'vllm_api_server\.py|start_engines\.sh|run_trace\.sh|demo_run\.sh|preble_balancer\.py'; then
      return 0
    fi
    _p="$_pp"
  done
  return 1
}

owned_kill() {
  _pat="$1"
  for _pid in $(pgrep -f "$_pat" 2>/dev/null); do
    [ "$_pid" = "$$" ] && continue
    [ "$_pid" = "$PPID" ] && continue
    if _is_owned "$_pid"; then
      _st=$(awk '{print $22}' "/proc/$_pid/stat" 2>/dev/null || echo "?")
      if [ "${STOP_DRY:-0}" = "1" ]; then
        echo "   [dry-run] would kill pid=$_pid pat=$_pat start=$_st"
      else
        kill -9 "$_pid" 2>/dev/null && echo "   killed pid=$_pid ($_pat start=$_st)"
      fi
    else
      echo "   [protect] pid=$_pid 不属于本包（pat=$_pat），跳过"
    fi
  done
}

stop_all() {
  echo "[viz] 停止派发器与引擎..."
  owned_kill 'preble_balancer\.py'
  owned_kill 'VLLM::EngineCore'
  owned_kill 'vllm_api_server\.py'
  # 按端口兜底：shim(82xx) 与 vLLM 子进程(92xx)
  local i p sp
  for i in $(seq 0 $((NENG - 1))); do
    p=$((CERES_ENG_BASE + i)); sp=$((9210 + i))
    owned_kill "vllm_api_server\.py --port $p"
    owned_kill "api_server --port $sp"
  done
  sleep 3
  echo "[viz] 剩余进程: $(pgrep -f 'vllm_api_server\.py|VLLM::EngineCore' 2>/dev/null | wc -l)"
}

# /health 200 但真实推理失败 => 子进程已死，杀掉对应 shim 与子进程让启动脚本重建
repair_dead_engines() {
  local i p sp r
  for i in $(seq 0 $((NENG - 1))); do
    p=$((CERES_ENG_BASE + i)); sp=$((9210 + i))
    r=$(curl -s --max-time 10 -X POST "http://127.0.0.1:$p/generate" -H 'Content-Type: application/json' \
        -d '{"prompt":"2+2?","max_tokens":4,"temperature":0}' 2>/dev/null)
    if ! echo "$r" | grep -qE '"completion_tokens": *[1-9]'; then
      h=$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 "http://127.0.0.1:$p/health")
      if [ "$h" = "200" ]; then
        echo "[viz] :$p 健康但不可推理（子进程已死），清理重建"
        pkill -9 -f "vllm_api_server\.py --port $p" 2>/dev/null
        pkill -9 -f "api_server --port $sp" 2>/dev/null
        owned_kill 'VLLM::EngineCore'
        sleep 2
      fi
    fi
  done
}

if [ "$MODE" = "stop" ]; then
  stop_all
  exit 0
fi

# ---- 模型目录 ----
if [ ! -d "${CERES_MODEL:-}" ]; then
  for f in "$HOME/.ceres_model" "$ROOT/.ceres_model"; do
    [ -f "$f" ] && CERES_MODEL="$(tr -d '\r\n' < "$f")" && break
  done
fi
if [ ! -d "${CERES_MODEL:-}" ]; then
  echo "[viz] 缺少模型目录：请设置 CERES_MODEL 或写入 ~/.ceres_model"
  exit 1
fi
export CERES_MODEL

VIZ_FILE="${CERES_VIZ_FILE:-/tmp/ceres_viz.ndjson}"
BAL_PORT="${CERES_BAL_PORT:-8280}"
ENG="http://127.0.0.1:${CERES_ENG_BASE}/generate"
for i in $(seq 1 $((NENG - 1))); do ENG="$ENG,http://127.0.0.1:$((CERES_ENG_BASE + i))/generate"; done

cleanup_orphans() {
  local n
  n=$(pgrep -c -f 'VLLM::EngineCore' 2>/dev/null || echo 0)
  if [ "$n" != "0" ]; then
    echo "[viz] 发现 $n 个残留 VLLM::EngineCore（占着显存），先清理"
    pkill -9 -f 'VLLM::EngineCore' 2>/dev/null
    sleep 5
  fi
}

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

ensure_engines() {
  local ok
  cleanup_orphans
  repair_dead_engines
  ok=$(probe_engines)
  echo "[viz] 可推理引擎: $ok/$NENG"
  if [ "$ok" -lt "$NENG" ]; then
    echo "[viz] 启动引擎（冷启动 4 个约 3 分钟）..."
    bash "$ROOT/scripts/start_engines.sh" || exit 1
  fi
  local waited=0 attempt=0
  while [ "$ok" -lt "$NENG" ] && [ "$waited" -lt 600 ]; do
    sleep 5
    waited=$((waited + 5))
    ok=$(probe_engines)
    echo "[viz] 等待引擎就绪: $ok/$NENG（已等 ${waited}s）"
    if [ "$ok" -lt "$NENG" ] && [ "$waited" -ge 120 ] && [ "$attempt" -eq 0 ]; then
      attempt=1
      echo "[viz] 仍有引擎未就绪，补启动一次..."
      bash "$ROOT/scripts/start_engines.sh" >/dev/null 2>&1 || true
    fi
  done
  [ "$ok" -lt "$NENG" ] && { echo "[viz] 引擎未全部就绪（$ok/$NENG），放弃"; exit 1; }
  echo "[viz] 引擎全部就绪: $ok/$NENG"
}

if [ "$MODE" = "engines" ]; then
  ensure_engines
  echo "[viz] 引擎已就绪，可以做下一步（派发请求）"
  exit 0
fi

ok=$(probe_engines)
if [ "$ok" -lt "$NENG" ]; then
  echo "[viz] 引擎未就绪（$ok/$NENG），请先点【启动引擎】"
  exit 2
fi
echo "[viz] 引擎就绪: $ok/$NENG"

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

# ---- 生成单阶段混合负载（全部模块保持默认开启）----
MIX_DS=/tmp/viz_mixed.jsonl
MIX_TR=/tmp/viz_mixed_trace.csv
"$CERES_PY" - <<'PY'
import json, os, datetime
ROOT = os.environ["CERES_ROOT"]

def load(p, n):
    rows = [json.loads(l) for l in open(os.path.join(ROOT, p), encoding="utf-8") if l.strip()]
    return rows[:n]

def chain(row, kinds, tag):
    """把一行改成链式依赖，并给每步唯一后缀（避免重复证据/缓存误命中）。"""
    steps = [dict(x) for x in (row.get("steps") or [])][:len(kinds)]
    out, prev = [], None
    for k, (st, kind) in enumerate(zip(steps, kinds)):
        st["kind"] = kind
        st["deps"] = [] if prev is None else [prev]
        st["suffix"] = "\n\nStep %d:" % (k + 1) if tag else st.get("suffix")
        st["reuse_key"] = None
        prev = st["sid"]
        out.append(st)
    rr = dict(row)
    rr["steps"] = out
    return rr

plain, hit_a, hit_b, par = [], [], [], []
for i, r in enumerate(load("data/datasets/colo_colo_sep.jsonl", 40)):
    rr = chain(r, ["plan", "plan", "plan", "combine"], True)
    rr["tid"] = "plain_%d" % i
    plain.append(rr)

for i, r in enumerate(load("data/datasets/colo_tip25_wf25.jsonl", 10)):
    base = chain(r, ["plan", "solve"], False)   # 两步：plan + solve，无并行兄弟
    a = dict(base); a["tid"] = "hit_a_%d" % i
    b = dict(base); b["tid"] = "hit_b_%d" % i
    hit_a.append(a); hit_b.append(b)

for i, r in enumerate(load("data/datasets/wf4par.jsonl", 40)):
    rr = dict(r); rr["tid"] = "par_%d" % i
    par.append(rr)

# 顺序：普通 → 命中第一份 → 并行 → 命中第二份（拉开时间，保证第二次能命中缓存）
rows = plain + hit_a + par + hit_b
with open("/tmp/viz_mixed.jsonl", "w", encoding="utf-8") as fh:
    for r in rows:
        fh.write(json.dumps(r, ensure_ascii=False) + "\n")
t0 = datetime.datetime(2026, 1, 1)
with open("/tmp/viz_mixed_trace.csv", "w") as fh:
    fh.write("TIMESTAMP\n")
    for i in range(len(rows)):
        fh.write((t0 + datetime.timedelta(seconds=i * 0.05)).strftime("%Y-%m-%d %H:%M:%S.%f") + "\n")
print("[viz] 混合负载: %d 条（链式全引擎 %d / 命中 %d / 提前退出 %d）"
      % (len(rows), len(plain), len(hit_a) * 2, len(par)))
PY

REQS=$("$CERES_PY" -c "print(sum(1 for _ in open('/tmp/viz_mixed.jsonl')))")
rm -f "$VIZ_FILE"
echo "[viz] 跑混合负载: $REQS 条（缓存/LAS 均按默认开启）"
CERES_VIZ=1 CERES_VIZ_FILE="$VIZ_FILE" \
CERES_PLAN_CACHE=0 CERES_WF_CACHE=1 CERES_STEP_KEY=1 CERES_WF_SKEY=1 \
CERES_WF_PLAN_MODE=static CERES_LAS_EXIT=1 \
BASE="$CERES_ENG_BASE" N="$NENG" SKIP_ENGINE_START=1 BAL_EXTERNAL=1 \
BAL_PORT="$BAL_PORT" TAG=Viz MODE=wf \
DATASET="$MIX_DS" TRACE="$MIX_TR" REQS="$REQS" CONC=40 MAX_TOKENS=128 \
CERES_TRANSPORT=direct CERES_REQ_TIMEOUT=180 \
  timeout 900 bash Kairos/serving/run_trace.sh > /tmp/viz_demo_run.log 2>&1

echo "[viz] 完成，事件 $(wc -l < "$VIZ_FILE" 2>/dev/null || echo 0) 条 → $VIZ_FILE"

if [ "$RELEASE" = "1" ]; then
  echo "[viz] （显式 --release）等待页面播放完成后释放引擎..."
  sleep 10
  stop_all
fi
