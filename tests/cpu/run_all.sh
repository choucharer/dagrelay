#!/usr/bin/env bash
# 一键跑全部 CPU 回归测试（不依赖 GPU / 真实引擎）
# 用法：bash tests/cpu/run_all.sh
set -u
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
PY="${PY:-$ROOT/venv/bin/python}"
command -v "$PY" >/dev/null 2>&1 || PY=python3
fail=0

run() {
  name="$1"; shift
  echo "==== $name ===="
  if "$@" ; then
    echo "  PASS $name"
  else
    echo "  FAIL $name"; fail=$((fail+1))
  fi
}

export PYTHONPATH="$ROOT:$ROOT/Kairos/serving"
run "判分/图校验/缓存键/LAS 语义" "$PY" "$ROOT/tests/cpu/test_scoring_graph.py"
run "整题精确缓存（B 组基线）" "$PY" "$ROOT/tests/cpu/test_whole_cache.py"
run "combine 语义（不得被同答案捷径跳过）" "$PY" "$ROOT/tests/cpu/test_combine.py"
run "LAS + 计量 E2E（受控后端）" "$PY" "$ROOT/tests/cpu/run_las_e2e.py"
run "派发可观测（真实 balancer）" env PYTHONPATH="$ROOT:$ROOT/vendor/preble_src/_stubs:$ROOT/vendor/preble_src/preble" "$PY" "$ROOT/tests/cpu/test_balancer_obs.py"
run "report_metrics 缺测/标签/重置" "$PY" "$ROOT/tests/cpu/test_report_metrics.py"
run "可视化 request_id 配对" "$PY" "$ROOT/tests/cpu/test_viz_rid.py"
run "停止脚本归属校验" bash "$ROOT/tests/cpu/test_stop_ownership.sh"

if [ "$fail" -eq 0 ]; then
  echo "ALL CPU TESTS: PASS"
else
  echo "ALL CPU TESTS: $fail FAILED"
  exit 1
fi
