# -*- coding: utf-8 -*-
# 多 Agent 协作工作台 · 一键后台无窗口启动（8096 + 3001 + 3000）
$ErrorActionPreference = 'SilentlyContinue'

Write-Host '============================================================' -ForegroundColor Yellow
Write-Host '  多 Agent 协作工作台 · 一键无窗口启动（8096 + 3001 + 3000）' -ForegroundColor Yellow
Write-Host '============================================================' -ForegroundColor Yellow
Write-Host ''

$logDir  = 'D:\woek\系统数据区\多agent工作台\logs'
$wbDir   = '$(Split-Path -Parent $PSScriptRoot)'
$dojoDir = 'D:\woek\产物区\外部仓库\ag-ui\apps\dojo'
$nextBin = 'D:\woek\产物区\外部仓库\ag-ui\apps\dojo\node_modules\next\dist\bin\next'
$py      = 'C:\Users\Administrator\.workbuddy-ai\binaries\python\versions\3.13.12\python.exe'
$node    = 'C:\Users\Administrator\.workbuddy-ai\binaries\node\versions\22.23.4-6\node.exe'

New-Item -ItemType Directory -Force -Path $logDir | Out-Null

function Test-PortUp([int]$port) {
    return [bool](Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue)
}

function Start-HiddenProc([string]$cmdLine, [string]$cwd) {
    $st = New-CimInstance -ClassName Win32_ProcessStartup -Property @{ ShowWindow = [uint16]0 } -ClientOnly
    $r  = Invoke-CimMethod -ClassName Win32_Process -MethodName Create -Arguments @{
        CommandLine = $cmdLine
        CurrentDirectory = $cwd
        ProcessStartupInformation = $st
    }
    return $r.ReturnValue
}

if (-not (Test-PortUp 8096)) {
    Write-Host '[1/3] 后台拉起编排服务 8096...'
    $cmd8096 = ('cmd.exe /c ""{0}" "{1}\wb_server.py" >> "{2}\server.log" 2>> "{2}\server.err.log""' -f $py, $wbDir, $logDir)
    $rc = Start-HiddenProc $cmd8096 $wbDir
    Write-Host ("      spawn rc={0}" -f $rc)
} else {
    Write-Host '[1/3] 编排服务 8096 已在线，跳过' -ForegroundColor Green
}

if (-not (Test-PortUp 3001)) {
    Write-Host '[2/3] 后台拉起 Dojo 上游 3001...'
    $cmd3001 = ('cmd.exe /c ""{0}" "{1}" dev --webpack -H 127.0.0.1 -p 3001 >> "{2}\dojo3001.log" 2>> "{2}\dojo3001.err.log""' -f $node, $nextBin, $logDir)
    $rc = Start-HiddenProc $cmd3001 $dojoDir
    Write-Host ("      spawn rc={0}" -f $rc)
} else {
    Write-Host '[2/3] Dojo 上游 3001 已在线，跳过' -ForegroundColor Green
}

if (-not (Test-PortUp 3000)) {
    Write-Host '[3/3] 后台拉起 Dojo 网关 3000...'
    $cmd3000 = ('cmd.exe /c ""{0}" "{1}\dojo_gateway.py" >> "{2}\gateway3000.log" 2>> "{2}\gateway3000.err.log""' -f $py, $wbDir, $logDir)
    $rc = Start-HiddenProc $cmd3000 $wbDir
    Write-Host ("      spawn rc={0}" -f $rc)
} else {
    Write-Host '[3/3] Dojo 网关 3000 已在线，跳过' -ForegroundColor Green
}

$ok8096 = $false
$ok3000 = $false
for ($i = 0; $i -lt 15; $i++) {
    if (-not $ok8096) {
        try {
            $h = Invoke-RestMethod -Uri 'http://127.0.0.1:8096/health' -TimeoutSec 5
            if ($h.ok) { $ok8096 = $true }
        } catch {}
    }
    if (-not $ok3000) {
        try {
            $w = Invoke-WebRequest -Uri 'http://127.0.0.1:3000/workbench' -TimeoutSec 3 -UseBasicParsing
            if ($w.StatusCode -eq 200) { $ok3000 = $true }
        } catch {}
    }
    if ($ok8096 -and $ok3000) { break }
    Start-Sleep -Milliseconds 500
}

Write-Host ''
Write-Host ("状态汇总：8096={0}  3000={1}" -f ($(if($ok8096){'在线'}else{'未就绪'}), $(if($ok3000){'在线'}else{'未就绪'}))) -ForegroundColor Cyan

if ($env:WB_NO_BROWSER -ne '1') {
    if ($ok3000) {
        Start-Process 'http://127.0.0.1:3000/workbench'
    } elseif ($ok8096) {
        Start-Process 'http://127.0.0.1:8096/workbench'
    }
}
