@echo off
chcp 65001 >nul
set "EXE=%LOCALAPPDATA%\DoubaoWork\Application\DoubaoWork.exe"
if not exist "%EXE%" (
  echo [ERROR] 未找到豆包工作可执行文件: "%EXE%"
  pause
  exit /b 1
)
echo 正在以 CDP 调试模式（9225）启动豆包工作...
start "" "%EXE%" --remote-debugging-port=9225 --remote-allow-origins=*
