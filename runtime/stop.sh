#!/usr/bin/env bash
# ============================================================================
#  scripts/stop.sh —— 只停**我们自己**的引擎与派发器
#  判归属：端口范围 + 命令行特征；不按用户名（多人共用同一账号）
# ============================================================================
set -u
STOP_DRY=${STOP_DRY:-0}
[ "${1:-}" = "--dry-run" ] && STOP_DRY=1
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
source "$HERE/../env.sh"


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

PORTS=""
for i in $(seq 0 $((NENG-1))); do PORTS="$PORTS $((CERES_ENG_BASE+i))"; done
PORTS="$PORTS $CERES_BAL_PORT"

echo "== 停派发器与前端 =="
owned_kill 'dispatch/preble_balancer.py'
owned_kill 'dispatch/balancer.py'
owned_kill 'serving/frontend.py' 

echo "== 停引擎（端口 $PORTS）=="
for p in $PORTS; do
  pids=$(ss -lptnH "sport = :$p" 2>/dev/null | grep -oE 'pid=[0-9]+' | cut -d= -f2 | sort -u)
  for pid in $pids; do
    [ -n "$pid" ] || continue
    cwd=$(readlink "/proc/$pid/cwd" 2>/dev/null)
    case "$cwd" in
      "$CERES_ROOT"*)
        if [ "${STOP_DRY:-0}" = "1" ]; then
          echo "   [dry-run] would kill pid=$pid cwd=$cwd"
        else
          kill -9 "$pid" 2>/dev/null && echo "   killed pid=$pid ($cwd)"
        fi;;
      *) echo "   [protect] pid=$pid cwd=$cwd 不属于本包，跳过";;
    esac
  done
done
echo "== 完成 =="
