@echo off
chcp 65001 >nul
setlocal EnableExtensions
title 启动 Antigravity（调试口 9224）
set "AGY=C:\Users\Administrator\AppData\Local\Programs\Antigravity\Antigravity.exe"

echo ============================================================
echo  启动 Antigravity 桌面端并开启 CDP 调试口 9224
echo ============================================================
echo.
echo 本脚本不会强杀、也不会自动重启任何正在运行的 Antigravity。
echo 用法：先由父亲手动关闭所有 Antigravity 窗口，再双击本脚本。
echo      带 /check 参数只做只读检查，不启动任何进程。
echo.

if not exist "%AGY%" (
  echo [错误] 未找到 Antigravity.exe：%AGY%
  goto done
)

netstat -ano | findstr ":9224" | findstr "LISTENING" >nul
if not errorlevel 1 (
  echo [跳过] 端口 9224 已被监听，反重力可能已在调试模式运行，无需重复启动。
  goto done
)

tasklist /FI "IMAGENAME eq Antigravity.exe" | findstr /I "Antigravity.exe" >nul
if not errorlevel 1 (
  echo [需要父亲手动操作] 检测到 Antigravity 正在运行（当前可能是随机调试口）。
  echo   本脚本不会强杀它。请先手动关闭所有 Antigravity 窗口，再重新运行本脚本。
  goto done
)

if /I "%~1"=="/check" (
  echo [check] 9224 空闲且无 Antigravity 进程，可安全启动。
  goto done
)

echo [启动] "%AGY%" --remote-debugging-port=9224
start "" "%AGY%" --remote-debugging-port=9224
echo [完成] 已发起启动。窗口出现后请回工作台重新探活 antigravity-cdp。

:done
echo.
if /I not "%~1"=="/check" pause
endlocal
