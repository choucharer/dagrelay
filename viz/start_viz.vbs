' DAGRelay 可视化服务：静默启动看门狗（放入「启动」文件夹即可开机自启）
CreateObject("WScript.Shell").Run "powershell -NoProfile -WindowStyle Hidden -ExecutionPolicy Bypass -File ""D:\codex\2026-10-08\wo\work\viz_watchdog.ps1""", 0, False
