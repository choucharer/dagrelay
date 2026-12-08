﻿# 可视化服务看门狗：保证 http://127.0.0.1:8899 随时可用
# 每 4 秒检查一次；不可用就（必要时杀进程）重新拉起 viz/server.py
$ErrorActionPreference = "SilentlyContinue"
$Root  = "D:\codex\2026-10-08\wo"
$Port  = 8899
$Script = Join-Path $Root "work\viz_server.py"
$LogFile = Join-Path $Root "work\_viz_watchdog.log"

function Write-WD([string]$msg) {
  $line = "{0} {1}" -f (Get-Date -Format "HH:mm:ss"), $msg
  Add-Content -Path $LogFile -Value $line -Encoding UTF8
}

function Test-Viz {
  try {
    $r = Invoke-WebRequest "http://127.0.0.1:$Port/api/status" -UseBasicParsing -TimeoutSec 3
    return ($r.StatusCode -eq 200)
  } catch { return $false }
}

Write-WD "watchdog 启动"

while ($true) {
  if (-not (Test-Viz)) {
    Write-WD "服务不可用，尝试拉起"
    # 端口被僵死进程占用时先清理
    $conns = Get-NetTCPConnection -LocalPort $Port -State Listen -ErrorAction SilentlyContinue
    foreach ($c in $conns) {
      if ($c.OwningProcess -and $c.OwningProcess -ne $PID) {
        Stop-Process -Id $c.OwningProcess -Force -ErrorAction SilentlyContinue
        Write-WD ("已清理占用端口的进程 pid=" + $c.OwningProcess)
      }
    }
    Start-Sleep -Seconds 1
    Start-Process -FilePath "python" -ArgumentList $Script -WorkingDirectory $Root -WindowStyle Hidden
    Start-Sleep -Seconds 6
    if (Test-Viz) { Write-WD "拉起成功" } else { Write-WD "拉起失败，下一轮重试" }
  }
  Start-Sleep -Seconds 4
}
