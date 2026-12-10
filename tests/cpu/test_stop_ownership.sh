#!/usr/bin/env bash
# CPU 测试：停止脚本的归属校验（--dry-run 不真杀）
#   1) 仓库内假 preble_balancer 进程（cwd 属于本仓库）→ 判为 owned
#   2) /tmp 同名假进程 → 判为 protect
#   3) 既有 shell 脚本全部通过 bash -n
set -u
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
export CERES_ROOT="$ROOT"
PY=python3
command -v "$PY" >/dev/null 2>&1 || PY=python

fail=0
echo "== shell 语法 =="
while IFS= read -r f; do
  if ! bash -n "$f" 2>/tmp/bn.err; then
    echo "  FAIL $f: $(head -1 /tmp/bn.err)"; fail=$((fail+1))
  fi
done < <(find "$ROOT" -maxdepth 2 -name '*.sh' -not -path '*/vendor/*')
[ "$fail" -eq 0 ] && echo "  OK 全部通过"

echo "== 归属校验（dry-run）=="
mkdir -p "$ROOT/tmp_fake/dispatch" /tmp/fake_out/dispatch
printf 'import time\ntime.sleep(60)\n' > "$ROOT/tmp_fake/dispatch/preble_balancer.py"
printf 'import time\ntime.sleep(60)\n' > /tmp/fake_out/dispatch/preble_balancer.py
( cd "$ROOT/tmp_fake" && exec "$PY" dispatch/preble_balancer.py ) & OWNED=$!
( cd /tmp/fake_out && exec "$PY" dispatch/preble_balancer.py ) & OTHER=$!
sleep 1
OUT=$(STOP_DRY=1 bash "$ROOT/scripts/stop.sh" 2>&1 || true)
if echo "$OUT" | grep -q "would kill pid=$OWNED"; then
  echo "  OK 本仓库进程判定为 owned (pid=$OWNED)"
else
  echo "  FAIL 未识别本仓库进程 pid=$OWNED"; fail=$((fail+1))
fi
if echo "$OUT" | grep -q "protect] pid=$OTHER"; then
  echo "  OK 外部进程被 protect (pid=$OTHER)"
else
  echo "  FAIL 未保护外部进程 pid=$OTHER"; fail=$((fail+1))
fi
kill -9 "$OWNED" "$OTHER" 2>/dev/null
rm -rf "$ROOT/tmp_fake" /tmp/fake_out
if [ "$fail" -eq 0 ]; then echo "STOP_TEST: PASS"; else echo "STOP_TEST: FAIL"; exit 1; fi
