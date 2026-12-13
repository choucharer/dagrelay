#!/usr/bin/env bash
CERES_ROOT="${CERES_ROOT:-$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)}"
# 说明见文档
#   TRACE=${CERES_ROOT}/trace_8rps_60.csv \
#   DATASET=data/qa_60.jsonl MODE=orchestrator TAG=ours_orch \
#   GPUS=0,1,2,3 bash serving/run_trace.sh
#
# 说明见文档

TRACE="${TRACE:?闇瑕?TRACE=/path/to/trace.csv}"
DATASET="${DATASET:?闇瑕?DATASET=data/xxx.jsonl}"
MODE="${MODE:-direct}"
# 量化精度：fp8 能让解码快 40% 左右（200 题质量复核 127/200 vs 125/200）
export CERES_QUANT="${CERES_QUANT:-fp8}"
# ---- 冻结的共享配置（与基线 run_e2e.sh 完全一致）----
export CERES_SPEC="${CERES_SPEC:-ngram}"
export CERES_SPEC_TOKENS="${CERES_SPEC_TOKENS:-4}"
export MAX_MODEL_LEN="${MAX_MODEL_LEN:-8192}"
export MAX_SEQS="${MAX_SEQS:-8}"
export GPU_UTIL="${GPU_UTIL:-0.85}"
# ------------------------------------------------------
TAG="${TAG:-ours_$(date +%H%M)}"
GPUS="${GPUS:-0,1,2,3}"
N="${N:-$(echo "$GPUS" | awk -F, '{print NF}')}"

# ---- EXTERNAL_DISPATCH（R110）：允许用"外部已起好的派发器"跑 trace ----
#   动机：第 1 批要对照 Preble(custom) / Preble(round_robin) / 我们的 least，
#         三者是**不同的派发进程**，但 trace 驱动/引擎/统计完全相同。
#         原脚本把 balancer 端口与启动都写死在 8080，无法替换。
#   BAL_PORT       : 派发器端口（默认 8080）
#   BAL_EXTERNAL=1 : 不在本脚本内启动我们的 balancer，直接用 BAL_PORT 上已有的
#   SKIP_ENGINE_START=1 : 不启动引擎，复用已在跑的（配合 BASE 指向它们）
BAL_PORT="${BAL_PORT:-8080}"
BAL_EXTERNAL="${BAL_EXTERNAL:-0}"
SKIP_ENGINE_START="${SKIP_ENGINE_START:-0}"

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

# ==================== 四模块统一开关（2026-11-28 新增）====================
# 起因：审计发现 LTS 的四个开关（PLAN_CACHE / WF_CACHE / CACHE_KEY / SCHED_HIT）
# 在所有正式实验脚本里**全部未设置**，所以 A/B/D/E 的结果只反映了三个模块。
#
# 这里提供一键开关 CERES_FULL_STACK=1，显式打开四个模块的全部机制。
# 默认仍然是全部关闭，以保证"默认等价基线"（协议要求）。
#
# 各机制的作用与依据（详见拆解文档 §164）：
#   PLAN_CACHE=1    计划级复用：命中时 plan 步骤直接返回、不发 LLM
#                   实测命中率 51%，使 4 步请求的往返从 3 次降到 2.49 次
#   CACHE_KEY=struct 结构化缓存键：同题不同格式/空白也能命中
#   WF_CACHE=1      节点级复用：同一 step 的输入相同则复用输出
#   SCHED_HIT=1     命中优先：命中请求服务时间≈0，必须排在所有未命中之前
#                   （离线 14 个 LTS 运行：排序准确率 79% -> 98%）
#   PROBE_STARTUP=1 启动探测：建立每引擎的 fixed/per_tok 画像
#                   否则 affine 成本函数冷启动期退回旧口径（§162.5）
#   DM_AFFINE=1     DualMap affine 成本函数：实测决策错误率 52% -> 0%
if [ "${CERES_FULL_STACK:-0}" = "1" ]; then
  export CERES_PLAN_CACHE="${CERES_PLAN_CACHE:-1}"
  export CERES_CACHE_KEY="${CERES_CACHE_KEY:-struct}"
  export CERES_WF_CACHE="${CERES_WF_CACHE:-1}"
  export CERES_SCHED_HIT="${CERES_SCHED_HIT:-1}"
  export CERES_PROBE_STARTUP="${CERES_PROBE_STARTUP:-1}"
  export CERES_DM_AFFINE="${CERES_DM_AFFINE:-1}"
  # 2026-11-28 审计新增：以下两个 DualMap 机制**已实现但从未在实验里启用**（0/45）
  #   DM_WARMUP：冷启动保护。吞吐估计未稳定时按轮转派发，
  #              避免把请求集中打到慢机（异构集群上的真实风险）
  #   DM_CHEAP ：工作大小感知派发。短步骤(<=CHEAP_TOK)交给最慢的空闲引擎，
  #              长步骤交给最快的。依据 §162：慢机接 32tok 损失 6.34s，
  #              接 384tok 损失 10.50s，所以短请求给慢机绝对损失更小、
  #              且慢机槽位周转更快（6.72s vs 12.81s）。
  # WARMUP 设为 0：启动探测（PROBE_STARTUP）已经测出每台引擎的 fixed/per_tok，
  # affine 从第一个请求起就能正确决策，不需要冷启动期的经验保护。
  # 而修复前的轮转会主动打到慢机（WARMUP=8 -> 2 个慢请求），得不偿失。
  # 若探测不可用（引擎不支持 /generate 探测），可单独设 CERES_DM_WARMUP=8
  # 启用修复后的"最小 inflight"策略。
  export CERES_DM_WARMUP="${CERES_DM_WARMUP:-0}"
  export CERES_DM_CHEAP="${CERES_DM_CHEAP:-1}"
  # 2026-11-29 新增（186）：DualMap 预测式成本 + 系统级尾部惩罚 + 分位数判据
  #   · busy_until 用**实测**平均请求大小外推（不再是固定 128）
  #   · 尾部惩罚：服务时间超过最快引擎 TAIL_RATIO 倍的引擎被额外加权
  #     （因为把请求交给它会直接推高全局 p99，不只是拖慢这一个请求）
  #   · DM_CHEAP 的大小阈值改为**当前请求分布的分位数**（不再是固定 96 tok）
  export CERES_DM_PREDICT="${CERES_DM_PREDICT:-1}"
  export CERES_DM_TAIL_RATIO="${CERES_DM_TAIL_RATIO:-3.0}"
  export CERES_DM_CHEAP_Q="${CERES_DM_CHEAP_Q:-0.5}"
  export CERES_DM_CHEAP_TOK="${CERES_DM_CHEAP_TOK:-96}"
  # 2026-11-28 新增（§169）：结构感知提前退出引入"工作量"维度。
  # 现有 s=（剩余步数）只有 1/2/4/7 几档，在异构多应用负载里
  # 同步数但 token 差 10 倍的请求拿到相同优先级，排序退化为 FCFS。
  # 仿真（7 应用，token 16~384）：
  #   利用率 130%: 均值 -20.0%，p90 -53.8%
  #   利用率 160%: 均值 -16.5%，p90 -40.0%
  # 且与 oracle（按真实服务时间排序）结果完全一致。
  export CERES_PRIO_WORKLOAD="${CERES_PRIO_WORKLOAD:-0}"
  # 2026-11-29 新增（§184）：结构感知提前退出多维度加权优先级。
  # score = a*norm(w) + b*norm(s) + c*norm(b) - d*norm(waited)
  # 权重随负载自适应（balancer 每次派发前 set_load）：
  #   低负载 util<0.3 : 区分度 0 档 -> 近似 FCFS，避免抖动
  #   高负载 util>0.8 : [2,4,7] 按工作量拉开 -> 偏 SRPT
  # 老化与工作量协同：等 10 秒的请求从 4 升到 1（单维度老化无效，已修）
  export CERES_PRIO_MODE="${CERES_PRIO_MODE:-multi}"
  # PRIO_WORKLOAD 被 multi 模式取代（后者是前者的多维度升级）
  export CERES_SCHED_HIT="${CERES_SCHED_HIT:-1}"
  # 2026-11-29 撤回（§184）：SKIP_PLAN 属于"跳过机制"，违反设计意图。
  # plan 必须保留且真正生效（见 CERES_WF_PLAN_MODE=dynamic）。
  # SKIP_PLAN 降级为消融项，默认关闭；仅在显式研究"plan 是否该存在"时才开。
  export CERES_WF_SKIP_PLAN="${CERES_WF_SKIP_PLAN:-0}"
  # 工作流执行器的规划模式：basic(原始) / rich(带数字) / dynamic(决定结构)
  # FULL_STACK 默认用 dynamic —— 让 plan 输出真正驱动图结构
  export CERES_WF_PLAN_MODE="${CERES_WF_PLAN_MODE:-dynamic}"
  # plan 的输出必须注入下游（否则它白跑）
  export CERES_WF_PLAN_INJECT="${CERES_WF_PLAN_INJECT:-1}"
  echo "[full-stack] LTS: PLAN_CACHE=$CERES_PLAN_CACHE CACHE_KEY=$CERES_CACHE_KEY" \
       "WF_CACHE=$CERES_WF_CACHE SCHED_HIT=$CERES_SCHED_HIT" \
       "PRIO_WORKLOAD=$CERES_PRIO_WORKLOAD SKIP_PLAN=$CERES_WF_SKIP_PLAN"
  echo "[full-stack] DualMap: PROBE_STARTUP=$CERES_PROBE_STARTUP AFFINE=$CERES_DM_AFFINE" \
       "WARMUP=$CERES_DM_WARMUP CHEAP=$CERES_DM_CHEAP(<=${CERES_DM_CHEAP_TOK}tok)"
fi
# ==========================================================================


PY="${VENV_PY:-${CERES_PY:-$CERES_ROOT/venv/bin/python}}"
INC="${CERES_INC:-${CERES_ROOT}/runtime/pyinclude}"
TRITON_INC="${CERES_TRITON_INC:-${CERES_ROOT}/venv/lib/python3.12/site-packages/triton/backends/nvidia/include}"
export CPATH="$INC:$INC/python3.12:$INC/x86_64-linux-gnu/python3.12:$TRITON_INC"
export CERES_MODEL="${CERES_MODEL:-${CERES_MODEL:-<MODEL_DIR>"

# PORT_PARAM（R110）：引擎端口基址允许外部覆盖。
#   原因：2213 上 8010 被他人进程占用（我们无权杀），必须能换到 821x。
BASE=${BASE:-8010}
OUT="${OUT_ROOT:-${CERES_ROOT}/e2e}/${TAG}_$(date +%H%M)"
mkdir -p "$OUT"
REQS=$(($(wc -l < "$TRACE") - 1))

# 说明见文档
wait_quiet () {
  # WAIT_QUIET_REUSE (R44): 如果本轮要用的端口上已经有健康的引擎, 就直接复用,
  # 不要再去等 GPU 变空.
  #
  # 这个坑踩了三次(R31/R43/R44): 残留引擎占着 GPU 0/2/3 时, 这里会空转满
  # CERES_WAIT_QUIET(默认 5400s = 90 分钟), 日志 0 字节, 看起来像卡死.
  #
  # 根因是**用错信号判断状态**: 只看 GPU 内存/利用率, 不看端口上是否已有可用引擎.
  # 而 run_trace 后面的逻辑本来就会复用已存在的引擎 -- 这里的等待自相矛盾.
  local _reuse=1 _p _c
  for _p in $(echo "$ENGINES" | tr ',' ' '); do
    _c=$(curl -s -o /dev/null -w '%{http_code}' --max-time 2 "$_p/health" 2>/dev/null)
    [ "$_c" = "200" ] || { _reuse=0; break; }
  done
  if [ "$_reuse" = "1" ]; then
    echo "  [wait_quiet] 目标端口上已有健康引擎, 跳过 GPU 等待(复用)"
    return 0
  fi
  local limit=${CERES_WAIT_QUIET:-5400} waited=0 busy
  while [ $waited -lt $limit ]; do
    busy=$(nvidia-smi --id="$GPUS" --query-gpu=memory.used,utilization.gpu \
           --format=csv,noheader,nounits | awk -F, '$1>1500 || $2>10 {c++} END {print c+0}')
    if [ "$busy" = "0" ]; then
      sleep 20
      busy=$(nvidia-smi --id="$GPUS" --query-gpu=memory.used,utilization.gpu \
             --format=csv,noheader,nounits | awk -F, '$1>1500 || $2>10 {c++} END {print c+0}')
      [ "$busy" = "0" ] && return 0
    fi
    sleep 30; waited=$((waited+30))
  done
  return 1
}

# REUSE_ENGINES（R112）：SKIP_ENGINE_START=1 表示"复用已在跑的引擎"。
#   wait_quiet() 要求 GPU 显存空闲（>1500 MiB 即判忙），而复用场景下引擎正占着几十 GB，
#   必然不满足 ⇒ 会误判 GPU_BUSY 直接退出。因此复用模式下整段跳过。
if [ "${SKIP_ENGINE_START}" = "1" ]; then
  echo "[reuse] SKIP_ENGINE_START=1：跳过 wait_quiet（复用已在跑的引擎，GPU 本就不空闲）"
elif ! wait_quiet; then
  echo "GPU_BUSY" > "$OUT/summary.txt"; echo "[skip] GPU_BUSY $OUT"; exit 3
fi

# 等端口真正空出来：上一轮进程可能还没退干净，固定 sleep 不可靠
wait_ports_free () {
  local deadline=$(( $(date +%s) + ${CERES_WAIT_PORT:-180} ))
  while [ "$(date +%s)" -lt "$deadline" ]; do
    local busy=0
    for p in $(seq $BASE $((BASE+N-1))) "$BAL_PORT" "$((BAL_PORT+1))"; do
      ss -ltn 2>/dev/null | grep -q ":$p " && busy=1
    done
    [ "$busy" = "0" ] && return 0
    sleep 2
  done
  return 1
}

if [ "${SKIP_ENGINE_START}" = "1" ]; then
  # REUSE_ENGINES（R112）：复用模式下**绝不能**做"等端口空出来"——
  #   BASE..BASE+N-1 上正是我们要复用的引擎；原逻辑等不到空闲后会让上层去杀端口，
  #   实测导致四个引擎被打死（E30 冒烟：exit 后 8210-8213 全部 000）。
  #   同样也不能 pkill serving/*.py 之外的东西；这里仅清理与我们无关的旧编排进程。
  echo "[reuse] SKIP_ENGINE_START=1：跳过 wait_ports_free 与 remote_cleanup"
  pkill -9 -f "dispatch/orchestrator.py" 2>/dev/null
else
if [ "${SKIP_ENGINE_START}" != "1" ]; then
  [ -f ${CERES_ROOT}/experiments/remote_cleanup.sh ] && bash ${CERES_ROOT}/experiments/remote_cleanup.sh > /dev/null 2>&1
fi
  pkill -9 -f "runtime/engine.py" 2>/dev/null
  pkill -9 -f "dispatch/balancer.py" 2>/dev/null
  pkill -9 -f "dispatch/orchestrator.py" 2>/dev/null
  if ! wait_ports_free; then
    echo "PORT_BUSY" > "$OUT/summary.txt"; echo "[skip] PORT_BUSY $OUT"; exit 4
  fi
fi

echo "[1/4] starting $N engines (GPU=$GPUS trace=$TRACE reqs=$REQS mode=$MODE)"
GPU_ARR=(${GPUS//,/ })
# 说明见文档
IFS=, read -ra SEQ_ARR <<< "${MAX_SEQS:-8}"
# 逐引擎 KV 预算（异构显存实验用），例如 CERES_KV_LIST="3000000000,3000000000,1200000000,1200000000"
IFS=, read -ra KV_ARR <<< "${CERES_KV_LIST:-}"
# 逐引擎精度（吞吐异构实验用）：CERES_QUANT_LIST="fp8,fp8,float16,float16"
IFS=, read -ra QUANT_ARR <<< "${CERES_QUANT_LIST:-}"
PIDS=()
ENGINE_IDX=$( [ "${SKIP_ENGINE_START}" = "1" ] && echo "" || seq 0 $((N-1)) )
for i in $ENGINE_IDX; do
  g=${GPU_ARR[$i]}
  port=$((BASE+i))
  if [ "${#SEQ_ARR[@]}" -gt 1 ]; then
    seq_i=${SEQ_ARR[$((i % ${#SEQ_ARR[@]}))]}
  else
    seq_i=${SEQ_ARR[0]}
  fi
  kv_i=""
  if [ "${#KV_ARR[@]}" -gt 0 ]; then
    kv_i=${KV_ARR[$((i % ${#KV_ARR[@]}))]}
  fi
  # 把逐引擎并发容量也传给 balancer（异构时按容量分配，而不是平分）
  if [ -z "${SEQ_CAPS_ACCUM:-}" ]; then SEQ_CAPS_ACCUM="$seq_i"; else SEQ_CAPS_ACCUM="$SEQ_CAPS_ACCUM,$seq_i"; fi
  quant_i="${CERES_QUANT:-}"
  if [ "${#QUANT_ARR[@]}" -gt 0 ] && [ -n "${QUANT_ARR[0]}" ]; then
    quant_i=${QUANT_ARR[$((i % ${#QUANT_ARR[@]}))]}
  fi
  # "none" 表示这个引擎不做量化（fp16）；空字符串在 bash 数组里会被丢掉
  if [ "$quant_i" = "none" ]; then quant_i=""; fi
  if [ "${BACKEND:-vllm}" = "vllm" ]; then
    CERES_QUANT="$quant_i" CERES_KV_BYTES="${kv_i:-${CERES_KV_BYTES:-}}" CUDA_VISIBLE_DEVICES=$g nohup "$PY" "${ENGINE_SHIM:-${CERES_ROOT}/runtime/vllm_api_server.py}" \
        --port "$port" --model "$CERES_MODEL" --dtype float16 \
        --max_num_seqs "$seq_i" --enable-chunked-prefill "" \
        --max-model-len "${MAX_MODEL_LEN:-8192}" --tensor-parallel-size 1 \
        --gpu-memory-utilization "${GPU_UTIL:-0.85}" > "$OUT/engine_$port.log" 2>&1 &
  else
    CUDA_VISIBLE_DEVICES=$g nohup "$PY" runtime/engine.py --port "$port" \
        --backend "${BACKEND}" --max-num-seqs "${MAX_SEQS:-8}" > "$OUT/engine_$port.log" 2>&1 &
  fi
  PIDS+=($!)
done

READY=0
for i in $(seq 1 120); do
  ok=0
  for j in $(seq 0 $((N-1))); do
    code=$(curl -s -o /dev/null -w "%{http_code}" --max-time 2 "http://127.0.0.1:$((BASE+j))/health" || true)
    [ "$code" = "200" ] && ok=$((ok+1))
  done
  if [ "$ok" -ge "$N" ]; then READY=1; echo "      ready $ok/$N"; break; fi
  sleep 5
done

# 引擎没全部起来就中止：否则前端会拿到一屏 500 而 summary 显示 mean=0.000
if [ "$READY" != "1" ]; then
  echo "ENGINE_FAIL" > "$OUT/summary.txt"
  echo "[abort] engines not ready ($ok/$N) $OUT"
if [ "${SKIP_ENGINE_START}" != "1" ]; then
  [ -f ${CERES_ROOT}/experiments/remote_cleanup.sh ] && bash ${CERES_ROOT}/experiments/remote_cleanup.sh > /dev/null 2>&1
fi
  exit 5
fi

# 运行期 GPU 采样：共租户可能在预热之后才进来，只看预热前的显存不够
GPU_SAMPLER_PID=""
if [ "${CERES_GPU_SAMPLE:-1}" = "1" ]; then
  (
    echo "ts,gpu0,gpu1,gpu2,gpu3"
    while true; do
      ts=$(date +%s)
      vals=$(nvidia-smi --query-gpu=index,memory.used --format=csv,noheader,nounits \
             | awk -F, '{printf "%s\t", $2}' | tr -d ' ')
      echo "$ts,$vals"
      sleep 2
    done
  ) > "$OUT/gpu_trace.csv" 2>/dev/null &
  GPU_SAMPLER_PID=$!
fi

echo "[2/4] warmup"
for j in $(seq 0 $((N-1))); do
  curl -s -m 300 -X POST "http://127.0.0.1:$((BASE+j))/generate" \
    -H 'Content-Type: application/json' \
    -d '{"prompt":"hi","max_tokens":2,"temperature":0}' > "$OUT/warm_$((BASE+j)).json"
done
nvidia-smi --query-gpu=index,memory.used --format=csv,noheader | tee "$OUT/gpu_after_warmup.txt"

ENGINES=$(for j in $(seq 0 $((N-1))); do printf "http://127.0.0.1:%d," $((BASE+j)); done | sed 's/,$//')
# 额外引擎（远程/本机异构实验用，不由本脚本启动）：CERES_EXTRA_ENGINES="http://127.0.0.1:18010"
if [ -n "${CERES_EXTRA_ENGINES:-}" ]; then
  if [ -n "$ENGINES" ]; then
    ENGINES="$ENGINES,$CERES_EXTRA_ENGINES"
  else
    ENGINES="$CERES_EXTRA_ENGINES"
  fi
fi
echo "[3/4] balancer + orchestrator"
# 兜底：上一轮异常退出可能在派发器端口留下残留进程。
#
# SAFE_PORT_FREE（可移植包）：**只清理属于本包的进程**。
#   原实现硬编码 8080/8081 并无条件 kill —— 在多用户机器上会**误杀他人**。
#   现在：
#     · 只检查 $BAL_PORT 与 $BAL_PORT+1（不再碰 8080/8081）
#     · 用 /proc/PID/cwd 判断归属：在本包目录下才杀
#     · 别人的进程一律**报错退出**，让你改 env.sh 换端口，而不是替你杀
free_port_8080() {
  for p in "$BAL_PORT" "$((BAL_PORT+1))"; do
    local pid cwd
    pid=$(ss -ltnp 2>/dev/null | grep ":$p " | grep -o 'pid=[0-9]*' | head -1 | cut -d= -f2)
    [ -n "$pid" ] || continue
    cwd=$(readlink "/proc/$pid/cwd" 2>/dev/null || echo "")
    case "$cwd" in
      "$CERES_ROOT"*)
        echo "[warn] port $p held by OUR pid $pid ($cwd) -> killing"
        kill -9 "$pid" 2>/dev/null || true ;;
      *)
        echo "[fatal] 端口 $p 被【非本包】进程占用：pid=$pid cwd=${cwd:-<未知>}"
        echo "        出于安全考虑**不会杀它**。请在 env.sh 里改 CERES_BAL_PORT 后重试。"
        exit 7 ;;
    esac
  done
  sleep 1
}
if [ "${BAL_EXTERNAL}" != "1" ]; then
  free_port_8080
fi

# P0 闸门：清空哨兵（证明本次运行加载的是当前 balancer.py）
rm -f /tmp/sentinel_kairos.txt
if [ "${BAL_EXTERNAL}" = "1" ]; then
  echo "[balancer] 外部派发器模式：不启动我们的 balancer，使用 :${BAL_PORT}"
  BPID=""
else
CERES_SEQ_CAPS="${SEQ_CAPS_ACCUM:-}" nohup "$PY" ../dispatch/balancer.py --port "${BAL_PORT}" --engines "$ENGINES" --seq-cap "${SEQ_CAP:-4}" \
    --aging "${AGING:-0}" \
    --dispatch "${DISPATCH:-least}" > "$OUT/balancer.log" 2>&1 &
BPID=$!
fi
# Kafka 通路（与基线同构的消息传递）：CERES_TRANSPORT=kafka 时启调度进程
if [ "${CERES_TRANSPORT:-direct}" = "kafka" ]; then
  pkill -9 -f "transport/kafka/worker.py" 2>/dev/null
  nohup "$PY" "${CERES_ROOT}/transport/kafka/worker.py" --balancer http://127.0.0.1:${BAL_PORT} \
    --broker 127.0.0.1:9092 > "$OUT/kafka_worker.log" 2>&1 &
  echo "[kafka] dispatch worker started"
  sleep 3
fi
nohup "$PY" ../dispatch/orchestrator.py --port 8081 --balancer http://127.0.0.1:${BAL_PORT} \
    --designer "${DESIGNER:-rule}" --max-stages "${ORCH_STAGES:-4}" \
    --budget "${ORCH_BUDGET:-8}" > "$OUT/orchestrator.log" 2>&1 &
OPID=$!
sleep 3

echo "[4/4] 鍥炴斁 trace"
# 说明见文档
for j in $(seq 0 $((N-1))); do
  curl -s -m 10 "http://127.0.0.1:$((BASE+j))/metrics" > "$OUT/metrics_before_$((BASE+j)).txt"
done
T_RUN_START=$(date +%s.%N)
EXTRA=""
[ "$MODE" = "orchestrator" ] && EXTRA="--orchestrator http://127.0.0.1:8081"
# ---- co-location mode (Kairos experiment B) ----
# COLO_SPECS="qa=data/qa_60.jsonl:60:8;ma=data/ma150.jsonl:150:8"
if [ -n "${COLO_SPECS:-}" ]; then
  echo "[colo] multi-app co-location: $COLO_SPECS"
  _pids=""
  IFS=';' read -ra _apps <<< "$COLO_SPECS"
  for _app in "${_apps[@]}"; do
    _name="${_app%%=*}"
    _rest="${_app#*=}"
    _ds="${_rest%%:*}"
    _rest2="${_rest#*:}"
    _cnt="${_rest2%%:*}"
    _rest3="${_rest2#*:}"
    _rate="${_rest3%%:*}"
    # PER_APP_MAXTOK：COLO_SPECS 可写 name=dataset:count:rate:maxtok
    # 动机（拆解文档 §161）：7 步请求的每步只用 155ms（plan/combine 仅 64 token），
    # 所以"多步"并不等于"慢"。要让负载真正异构（耗时跨数量级），必须让不同
    # 应用生成不同长度的输出——这才是真实多应用系统的样子。
    if [ "$_rest3" = "$_rate" ]; then
      _mt_app="${MAX_TOKENS:-256}"
    else
      _mt_app="${_rest3#*:}"
      [ -z "$_mt_app" ] && _mt_app="${MAX_TOKENS:-256}"
    fi
    echo "[colo]   $_name <- $_ds (n=$_cnt, ${_rate}/s, max_tok=$_mt_app)"
    "$PY" serving/frontend.py --dataset "$_ds" --count "$_cnt" --rate "$_rate" \
        --mode "$MODE" --balancer http://127.0.0.1:${BAL_PORT} \
        --max-tokens "$_mt_app" --concurrency "${CONC:-64}" \
        --out "$OUT/colo_${_name}.json" > "$OUT/colo_${_name}.log" 2>&1 &
    _pids="$_pids $!"
  done
  wait $_pids
  echo "[colo] all apps finished"
  "$PY" - "$OUT" <<'PYEOF' | tee "$OUT/summary.txt"
import glob, json, os, sys
out = sys.argv[1]
rows = []
for p in sorted(glob.glob(os.path.join(out, "colo_*.json"))):
    try:
        d = json.load(open(p, encoding="utf-8"))
    except Exception:
        continue
    name = os.path.basename(p)[5:-5]
    durs = sorted(x["duration"] for x in d if x.get("duration") is not None)
    if not durs:
        continue
    n = len(durs)
    pct = lambda q: durs[min(n - 1, int(q * n))]
    rows.append((name, n, sum(durs) / n, pct(0.9), pct(0.99),
                 100.0 * sum(1 for x in d if x.get("correct")) / n))
allp = sum(r[1] for r in rows)
for name, n, mean, p90, p99, acc in rows:
    print(f"[{name}] n={n} mean={mean:.3f}s p90={p90:.3f}s p99={p99:.3f}s acc={acc:.1f}%")
if rows:
    wmean = sum(r[2] * r[1] for r in rows) / max(1, allp)
    print(f"[ALL ] n={allp} wmean={wmean:.3f}s apps={len(rows)}")
PYEOF
  exit 0
fi
# ---- end co-location ----

"$PY" serving/frontend.py --dataset "$DATASET" --count "$REQS" --trace "$TRACE" \
    --mode "$MODE" --balancer http://127.0.0.1:${BAL_PORT} $EXTRA \
    --max-tokens "${MAX_TOKENS:-256}" --concurrency "${CONC:-64}" \
    --out "$OUT/$MODE.json" > "$OUT/frontend.log" 2>&1

T_RUN_END=$(date +%s.%N)
for j in $(seq 0 $((N-1))); do
  curl -s -m 10 "http://127.0.0.1:$((BASE+j))/metrics" > "$OUT/metrics_after_$((BASE+j)).txt"
done
echo "$T_RUN_START $T_RUN_END" > "$OUT/run_seconds.txt"
# C：文献级指标（TTFT/TPOT/前缀命中）—— 从 before/after 快照算增量

"$PY" - "$OUT/$MODE.json" "$REQS" <<'PYEOF' | tee "$OUT/summary.txt"
import json, sys, os
p, reqs = sys.argv[1], sys.argv[2]
try:
    d = json.load(open(p))
except Exception as e:
    print("no records:", e); raise SystemExit
# FAIL_PROP（①）：把"成功"与"失败"分开。
# 失败的判据（任一）：
#   · ok is False
#   · 有 error 字段
#   · duration 为 None（新代码对失败记录写 None，不再写 0.0）
def _is_ok(x):
    if x.get("ok") is False:
        return False
    if x.get("error"):
        return False
    if x.get("duration") is None:
        return False
    return True

all_recs = list(d)
ok_recs = [x for x in all_recs if _is_ok(x)]
bad_recs = [x for x in all_recs if not _is_ok(x)]
n_bad = len(bad_recs)
n_to = sum(1 for x in bad_recs if "timeout" in str(x.get("error") or "").lower()
           or x.get("err_kind") == "timeout")

durs = sorted(float(x["duration"]) for x in ok_recs if x.get("duration") is not None)
n = len(durs)
def pct(q):
    return durs[min(n - 1, int(q * n))] if n else float("nan")
acc = 100.0 * sum(1 for x in all_recs if x.get("correct")) / max(1, len(all_recs))
acc_ok = (100.0 * sum(1 for x in ok_recs if x.get("correct")) / max(1, n))
print("records=%d expected=%s ok=%d failed=%d timeout=%d" % (
    len(all_recs), reqs, n, n_bad, n_to))
if n:
    print("mean=%.3fs p50=%.3fs p90=%.3fs p99=%.3fs max=%.3fs" % (
        sum(durs) / max(1, n), pct(0.5), pct(0.9), pct(0.99), durs[-1]))
else:
    print("mean=nan p50=nan p90=nan p99=nan max=nan   # 无一成功请求")
print("acc=%.1f%% (all=%d)  acc_ok=%.1f%% (ok=%d)" % (acc, len(all_recs), acc_ok, n))
if n_bad:
    _kinds = {}
    for _x in bad_recs:
        _k = str(_x.get("err_kind") or ("error" if _x.get("error") else "unknown"))
        _kinds[_k] = _kinds.get(_k, 0) + 1
    print("failed_kinds=%s" % json.dumps(_kinds, ensure_ascii=False))
    print("NOTE: %d 条失败已从延迟/SLO/goodput 中剔除（不按 0 秒计）" % n_bad)
# P0-1：latency per token（Kairos 的主指标）—— 端到端毫秒 / 该请求生成的 token 数
# 注意：全缓存命中是**成功**的，但 ctok=0，它本来就不该进 s/token（分母为 0）
_tok = [x for x in ok_recs if (x.get("ctok") or 0) > 0 and x.get("duration") is not None]
_spt = sorted(1000.0 * x["duration"] / x["ctok"] for x in _tok)
if _spt:
    _m = len(_spt)
    _q = lambda q: _spt[min(_m - 1, int(q * _m))]
    print("s/token: mean=%.4f p50=%.4f p90=%.4f p99=%.4f (n=%d)"
          % (sum(_spt) / _m, _q(.5), _q(.9), _q(.99), _m))
else:
    print("s/token: 无样本（ctok 缺失）")
# ---- G1：goodput / SLO attainment（DistServe OSDI'24 / AdaGen EuroSys'26 / Mooncake FAST'25 口径）
#   attain@Xs = 满足延迟 <= X 秒的请求占比（SLO 达成率）
#   goodput@Xs = 满足 SLO 的请求数 / 实测墙钟（req/s，即"有效请求容量"）
try:
    _rs = open(os.path.join(os.path.dirname(p), "run_seconds.txt")).read().split()
    _wall = max(1e-9, float(_rs[1]) - float(_rs[0]))
except Exception:
    _wall = max(durs) if durs else 1e-9
# SLO_SEMANTICS（补充验收）：分母 = **所有发出的请求**（含失败与超时）。
#   · 失败/超时**不达标**（落在分母、不进分子）——这是最严也最不容易被质疑的口径。
#   · 延迟分位数仍只用成功请求（失败没有有意义的 duration）。
#   · rate 用"达标请求数 / 墙钟"，即 Mooncake 的有效请求容量。
_n_all = len(all_recs)
for _slo in (1.0, 2.0, 3.0):
    _good = sum(1 for _x in durs if _x <= _slo)
    print("goodput@%.0fs: attain=%5.1f%% (%d/%d issued; ok=%d fail=%d)  rate=%.3f req/s"
          % (_slo, 100.0 * _good / max(1, _n_all), _good, _n_all, n, n_bad,
             _good / _wall))
print("slo_note: denominator=all_issued(%d)  failures=excluded_from_numerator" % _n_all)
PYEOF

# 记录 balancer 的派发统计（主选/退让/RR/偏离）
curl -s -m 5 "http://127.0.0.1:${BAL_PORT}/stats" > "$OUT/bal_stats.json" 2>/dev/null || true

echo "[cleanup]"
kill $BPID $OPID 2>/dev/null || true
for p in "${PIDS[@]}"; do kill -9 $p 2>/dev/null || true; done
sleep 1
# 说明见文档
if [ "${SKIP_ENGINE_START}" != "1" ]; then
[ -f ${CERES_ROOT}/experiments/remote_cleanup.sh ] && bash ${CERES_ROOT}/experiments/remote_cleanup.sh > "$OUT/cleanup.log" 2>&1 || true
else echo "[reuse] 跳过结尾 cleanup（保护 82xx 引擎）"; fi
[ -n "$GPU_SAMPLER_PID" ] && kill $GPU_SAMPLER_PID 2>/dev/null
# P0 闸门：校验哨兵 —— 证明 balancer.py 真被加载，且是当前版本
_SENT=/tmp/sentinel_kairos.txt
if [ -f "$_SENT" ]; then
  cp "$_SENT" "$OUT/sentinel_kairos.txt" 2>/dev/null || true
  _WANT=$(md5sum dispatch/balancer.py 2>/dev/null | cut -c1-12)
  _GOT=$(head -1 "$_SENT" | grep -oP 'sha=\K[0-9a-f]+' || echo "none")
  if [ -n "$_WANT" ] && [ "$_WANT" = "$_GOT" ]; then
    echo "[sentinel] OK balancer.py sha=$_GOT"
  else
    echo "[sentinel] MISMATCH want=$_WANT got=$_GOT"
  fi
else
  echo "[sentinel] MISSING（balancer.py 可能没被加载）"
fi

echo "[done] $OUT"

# C：文献级指标（TTFT / TPOT / 前缀缓存命中率）
# 放在脚本最末尾：此后再没有对 summary.txt 的覆写
"$PY" "$CERES_ROOT/Kairos/serving/report_metrics.py" "$OUT" >> "$OUT/summary.txt" 2>/dev/null || true
