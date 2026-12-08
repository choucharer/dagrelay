# 一键启动：引擎 + 实时数据流视图
#
#   .\viz\start.ps1           启动视图（引擎已起时只开页面）
#   .\viz\start.ps1 -Demo     启动视图并立即跑一轮演示负载（页面马上有数据流动）
#   .\viz\start.ps1 -Loop     反复跑演示负载（Ctrl+C 停止）
#   .\viz\start.ps1 -Stop     停止本地视图服务（远端引擎不动）
#
#  连接参数从环境变量 CERES_VIZ_* 或同目录 .viz_env（JSON）读取，不写入仓库。
param(
  [switch]$Demo,
  [switch]$Loop,
  [switch]$Stop
)

$ErrorActionPreference = "Stop"
$VizDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$Root = Split-Path -Parent $VizDir
$Port = if ($env:CERES_VIZ_LOCAL_PORT) { [int]$env:CERES_VIZ_LOCAL_PORT } else { 8899 }

function Load-Cfg {
  $envFile = Join-Path $VizDir ".viz_env"
  if (-not (Test-Path $envFile)) { return }
  try {
    $cfg = Get-Content $envFile -Raw -Encoding UTF8 | ConvertFrom-Json
    if ($cfg.host)  { $env:CERES_VIZ_HOST = [string]$cfg.host }
    if ($cfg.port)  { $env:CERES_VIZ_PORT = [string]$cfg.port }
    if ($cfg.user)  { $env:CERES_VIZ_USER = [string]$cfg.user }
    if ($cfg.pw)    { $env:CERES_VIZ_PW   = [string]$cfg.pw }
    if ($cfg.cc)    { $env:CERES_CC        = [string]$cfg.cc }
    if ($cfg.remote_root) { $env:CERES_REMOTE_ROOT = [string]$cfg.remote_root }
  } catch { }
}

function Server-Up {
  try {
    $r = Invoke-WebRequest "http://127.0.0.1:$Port/" -UseBasicParsing -TimeoutSec 2
    return $r.StatusCode -eq 200
  } catch { return $false }
}

function Start-Server {
  if (Server-Up) { Write-Host "[viz] 视图服务已在运行 http://127.0.0.1:$Port"; return }
  Write-Host "[viz] 启动视图服务..."
  Start-Process -FilePath "python" -ArgumentList (Join-Path $VizDir "server.py") `
    -WorkingDirectory $Root -WindowStyle Hidden
  for ($i = 0; $i -lt 20; $i++) {
    Start-Sleep -Milliseconds 500
    if (Server-Up) { Write-Host "[viz] 就绪 http://127.0.0.1:$Port"; return }
  }
  Write-Warning "视图服务未就绪，请检查 python 与 .viz_env"
}

function Stop-Server {
  Get-CimInstance Win32_Process -Filter "Name='python.exe'" |
    Where-Object { $_.CommandLine -like "*server.py*" -and $_.CommandLine -like "*viz*" } |
    ForEach-Object {
      Stop-Process -Id $_.ProcessId -Force -ErrorAction SilentlyContinue
      Write-Host "[viz] 已停止本地视图服务 (pid $($_.ProcessId))"
    }
}

function Invoke-Remote([string]$cmd) {
  $cc = $env:CERES_CC
  if (-not $cc) { $cc = Join-Path $VizDir "cc.py" }
  if (-not (Test-Path $cc)) { throw "缺少 SSH 通道脚本：请设置 CERES_CC 或将 cc.py 放在 $VizDir" }
  $node = if ($env:CERES_VIZ_NODE) { $env:CERES_VIZ_NODE } else { "2213" }
  & python $cc $node $cmd
}

function Run-Demo {
  Write-Host "[viz] 在实验机上跑一轮演示负载..."
  $rr = if ($env:CERES_REMOTE_ROOT) { $env:CERES_REMOTE_ROOT } else { "~/ceres_portable" }
  Invoke-Remote "cd $rr && bash viz/demo_run.sh"
}

Load-Cfg

if ($Stop) { Stop-Server; exit 0 }

if (-not (Server-Up)) {
  if (-not $env:CERES_VIZ_HOST) {
    Write-Warning "缺少连接参数：请设置 CERES_VIZ_HOST / CERES_VIZ_USER / CERES_VIZ_PW，或在 $VizDir\.viz_env 写 JSON。"
  }
}
Start-Server

if ($Demo -or $Loop) { Run-Demo }

if ($Loop) {
  Write-Host "[viz] 循环模式：每轮结束后重跑（Ctrl+C 停止）"
  while ($true) {
    Start-Sleep -Seconds 3
    Run-Demo
  }
}

Start-Process "http://127.0.0.1:$Port"
Write-Host "[viz] 浏览器已打开；页面上的小点会随事件流动。"
