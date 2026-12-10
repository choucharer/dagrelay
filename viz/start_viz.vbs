' DAGRelay 可视化服务：静默启动看门狗（放入「启动」文件夹即可开机自启）
' 用相对路径：脚本放哪，就在哪找 watchdog.ps1
Dim fso, dir
Set fso = CreateObject("Scripting.FileSystemObject")
dir = fso.GetParentFolderName(WScript.ScriptFullName)
CreateObject("WScript.Shell").Run "powershell -NoProfile -WindowStyle Hidden " & _
    "-ExecutionPolicy Bypass -File """ & dir & "\watchdog.ps1""", 0, False
