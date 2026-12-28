# -*- coding: utf-8 -*-
"""wb_launchers.py —— 多agent协作工作台 · 各 Agent 桥模式统一启动器

确保所有受管 Agent 从工作台启动时，一律自动携带桥接调试参数：
  - agent-1            (Agent-1 · WorkBuddy):  WorkBuddyAI-app.exe --remote-debugging-port=9223
  - agent-2           (Agent-2 · QwenWork):   QwenWorkCN.exe      --remote-debugging-port=9222
  - agent-3            (Agent-3 · DSH):        DeepSeek Harness.exe（宿主内 cordis 插件监听 19391）
  - antigravity-cdp (最高指挥官):         Antigravity.exe     --remote-debugging-port=9224

安全策略：
  1. 启动前清除 ELECTRON_RUN_AS_NODE，防止 Electron 拒收 --remote-debugging-port。
  2. 独立进程组脱离启动（CREATE_NEW_PROCESS_GROUP | DETACHED_PROCESS），编排服务重启不连带杀死桌面端。
  3. 若目标进程已在普通模式运行但未开桥端口，默认返回 running_without_bridge（绝不静默强杀）；
     仅当调用方显式传 allow_restart=true 时才执行重启（antigravity-cdp 仍需显式确认）。
"""
from __future__ import annotations

import glob
import json
import os
import shlex
import subprocess
import time
import urllib.request
from typing import Any

DETACHED_FLAGS = (
    getattr(subprocess, "CREATE_NEW_PROCESS_GROUP", 0x00000200)
    | getattr(subprocess, "DETACHED_PROCESS", 0x00000008)
)


def _latest_version_exe(roots: list[str], exe_name: str) -> str:
    for root in roots:
        if not root or not os.path.isdir(root):
            continue
        direct = os.path.join(root, exe_name)
        if os.path.isfile(direct):
            return direct
        cands = []
        for entry in os.listdir(root):
            if entry.startswith("."):
                continue
            p = os.path.join(root, entry, exe_name)
            if os.path.isfile(p):
                cands.append((entry, p))
        if cands:
            cands.sort(key=lambda x: x[0], reverse=True)
            return cands[0][1]
    return ""


def _default_specs() -> dict[str, dict[str, Any]]:
    local_app = os.environ.get("LOCALAPPDATA") or os.path.join(os.path.expanduser("~"), "AppData", "Local")
    return {
        "agent-1": {
            "id": "agent-1",
            "name": "Agent-1 · WorkBuddy",
            "role": "executor",
            "exe": _latest_version_exe(
                [r"D:\cad\WorkBuddyAI\versions", os.path.join(local_app, "Programs", "WorkBuddy")],
                "WorkBuddyAI-app.exe",
            ),
            "args": ["--remote-debugging-port=9223"],
            "process_name": "WorkBuddyAI-app.exe",
            "bridge_url": "http://127.0.0.1:9223/json/version",
            "bridge_port": 9223,
            "bridge_mode": "CDP 9223",
        },
        "agent-2": {
            "id": "agent-2",
            "name": "Agent-2 · QwenWork",
            "role": "executor",
            "exe": _latest_version_exe(
                [r"D:\QwenWorkCN", os.path.join(local_app, "Programs", "QwenWorkCN")],
                "QwenWorkCN.exe",
            ),
            "args": ["--remote-debugging-port=9222"],
            "process_name": "QwenWorkCN.exe",
            "bridge_url": "http://127.0.0.1:9222/json/version",
            "bridge_port": 9222,
            "bridge_mode": "CDP 9222",
        },
        "agent-3": {
            "id": "agent-3",
            "name": "Agent-3 · DSH",
            "role": "executor",
            "exe": _latest_version_exe(
                [os.path.join(local_app, "Programs", "DeepSeek Harness"), r"D:\coze"],
                "DeepSeek Harness.exe",
            ),
            "args": [],
            "process_name": "DeepSeek Harness.exe",
            "bridge_url": "http://127.0.0.1:19391/health",
            "bridge_port": 19391,
            "bridge_mode": "woek-dispatch 19391",
        },
        "antigravity-cdp": {
            "id": "antigravity-cdp",
            "name": "最高指挥官 · Antigravity",
            "role": "coordinator",
            "exe": _latest_version_exe(
                [os.path.join(local_app, "Programs", "antigravity"), os.path.join(local_app, "Programs", "Antigravity")],
                "Antigravity.exe",
            ),
            "args": ["--remote-debugging-port=9224"],
            "process_name": "Antigravity.exe",
            "bridge_url": "http://127.0.0.1:9224/json/version",
            "bridge_port": 9224,
            "bridge_mode": "CDP 9224",
        },
        "doubao-work": {
            "id": "doubao-work",
            "name": "豆包工作 · DoubaoWork",
            "role": "executor",
            "exe": _latest_version_exe(
                [os.path.join(local_app, "DoubaoWork", "Application")],
                "DoubaoWork.exe",
            ),
            "args": ["--remote-debugging-port=9225", "--remote-allow-origins=*"],
            "process_name": "DoubaoWork.exe",
            "bridge_url": "http://127.0.0.1:9225/json/version",
            "bridge_port": 9225,
            "bridge_mode": "CDP 9225",
        },
    }


def _probe_http(url: str, timeout: float = 1.5) -> bool:
    try:
        req = urllib.request.Request(url, headers={"Accept": "application/json"})
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return 200 <= resp.status < 300
    except Exception:
        return False


def _all_pids_map() -> dict[str, list[int]]:
    """一次 tasklist 获取全部进程 PID 映射（小写进程名 -> [pid...]），避免 N 次串行拉起 tasklist。"""
    mp: dict[str, list[int]] = {}
    try:
        out = subprocess.check_output(
            ["tasklist", "/FO", "CSV", "/NH"],
            text=True,
            encoding="gbk",
            errors="replace",
            timeout=4,
            creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
        )
        for line in out.splitlines():
            line = line.strip()
            if not line or line.startswith("INFO:"):
                continue
            parts = [p.strip('"') for p in line.split('","')]
            if len(parts) >= 2:
                try:
                    mp.setdefault(parts[0].lower(), []).append(int(parts[1]))
                except ValueError:
                    pass
    except Exception:
        pass
    return mp


def _find_pids(process_name: str) -> list[int]:
    if not process_name:
        return []
    return list(_all_pids_map().get(process_name.lower(), []))


def _stop_process(process_name: str) -> None:
    if not process_name:
        return
    subprocess.run(
        ["taskkill", "/F", "/IM", process_name],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
        timeout=8,
        creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
    )


class LauncherManager:
    def __init__(self, data_dir: str):
        self.data_dir = data_dir
        self.path = os.path.join(data_dir, "launchers.json")
        self._status_cache: tuple[float, dict[str, Any]] | None = None
        self._ensure_file()

    def _ensure_file(self) -> None:
        os.makedirs(self.data_dir, exist_ok=True)
        if not os.path.isfile(self.path):
            self._save(_default_specs())

    def _load(self) -> dict[str, dict[str, Any]]:
        defaults = _default_specs()
        try:
            with open(self.path, "r", encoding="utf-8") as f:
                saved = json.load(f)
            if not isinstance(saved, dict):
                saved = {}
        except Exception:
            saved = {}
        merged: dict[str, dict[str, Any]] = {}
        for k, d in defaults.items():
            cur = dict(d)
            if isinstance(saved.get(k), dict):
                for fk, fv in saved[k].items():
                    if fk == "exe" and not fv and cur.get("exe"):
                        continue
                    cur[fk] = fv
            merged[k] = cur
        return merged

    def _save(self, data: dict[str, dict[str, Any]]) -> None:
        tmp = self.path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False, indent=2)
        os.replace(tmp, self.path)

    def list_status(self, fresh: bool = False) -> dict[str, Any]:
        now = time.monotonic()
        if not fresh and self._status_cache is not None and self._status_cache[0] > now:
            return self._status_cache[1]
        from concurrent.futures import ThreadPoolExecutor
        specs = self._load()
        with ThreadPoolExecutor(max_workers=max(2, len(specs) + 1)) as ex:
            pids_fut = ex.submit(_all_pids_map)
            probe_futs = {
                k: ex.submit(_probe_http, str(s.get("bridge_url") or ""), 0.35)
                for k, s in specs.items()
            }
            pids_map = pids_fut.result()
            ready_map = {k: bool(f.result()) for k, f in probe_futs.items()}
        out: dict[str, Any] = {}
        for k, s in specs.items():
            exe = str(s.get("exe") or "").strip()
            exists = bool(exe and os.path.isfile(exe))
            ready = ready_map.get(k, False)
            pids = list(pids_map.get(str(s.get("process_name") or "").lower(), []))
            out[k] = {
                "id": k,
                "name": s.get("name") or k,
                "role": s.get("role") or "executor",
                "exe": exe,
                "exe_exists": exists,
                "args": list(s.get("args") or []),
                "bridge_mode": s.get("bridge_mode") or "",
                "bridge_port": s.get("bridge_port"),
                "bridge_ready": ready,
                "process_running": len(pids) > 0,
                "pids": pids,
                "needs_bridge_restart": (len(pids) > 0 and not ready),
            }
        res = {"launchers": out, "config_path": self.path}
        self._status_cache = (time.monotonic() + 5.0, res)
        return res

    def update(self, agent_id: str, body: dict[str, Any]) -> dict[str, Any]:
        specs = self._load()
        if agent_id not in specs:
            return {"ok": False, "status": "unknown_agent", "error": f"未知 agent: {agent_id}"}
        if "exe" in body:
            specs[agent_id]["exe"] = str(body["exe"] or "").strip().strip('"')
        if "args" in body and isinstance(body["args"], list):
            specs[agent_id]["args"] = [str(a) for a in body["args"]]
        self._save(specs)
        self._status_cache = None
        return {"ok": True, "launcher": self.list_status(fresh=True)["launchers"][agent_id]}

    def launch(self, agent_id: str, allow_restart: bool = False, wait_s: float = 10.0) -> tuple[int, dict[str, Any]]:
        self._status_cache = None
        specs = self._load()
        if agent_id not in specs:
            return 404, {"ok": False, "status": "unknown_agent", "error": f"未知 agent: {agent_id}"}
        s = specs[agent_id]
        bridge_url = str(s.get("bridge_url") or "")
        bridge_mode = str(s.get("bridge_mode") or "")
        exe = str(s.get("exe") or "").strip()
        args = [str(a) for a in (s.get("args") or [])]
        proc_name = str(s.get("process_name") or "")

        # 1) 已在桥模式在线，直接幂等返回
        if bridge_url and _probe_http(bridge_url, timeout=1.2):
            return 200, {
                "ok": True,
                "id": agent_id,
                "status": "already_online",
                "bridge_ready": True,
                "bridge_mode": bridge_mode,
                "detail": f"{s['name']} 已在桥模式（{bridge_mode}）在线运行",
            }

        # 2) 检查 exe 是否存在
        if not exe or not os.path.isfile(exe):
            return 400, {
                "ok": False,
                "id": agent_id,
                "status": "exe_not_found",
                "exe": exe,
                "detail": f"未找到 {s['name']} 可执行文件（当前配置：{exe or '空'}）",
                "hint": "请填写该程序的实际 .exe 路径后重试，启动时将自动附带桥接参数 " + " ".join(args),
            }

        # 3) 检查是否已在普通模式运行（未开桥端口）
        pids = _find_pids(proc_name)
        if pids:
            if not allow_restart:
                return 409, {
                    "ok": False,
                    "id": agent_id,
                    "status": "running_without_bridge",
                    "pids": pids,
                    "bridge_mode": bridge_mode,
                    "detail": f"检测到 {s['name']} 已在普通模式运行（{len(pids)} 个进程，未开启 {bridge_mode}），为防打断当前会话未强杀",
                    "hint": "如需以桥模式重启，请确认后再次触发（或手动关闭窗口后再点启动）",
                }
            _stop_process(proc_name)
            for _ in range(16):
                time.sleep(0.25)
                if not _find_pids(proc_name):
                    break

        # 4) 清掉 ELECTRON_RUN_AS_NODE，以脱离进程组方式按桥模式启动
        env = os.environ.copy()
        env.pop("ELECTRON_RUN_AS_NODE", None)
        cmd = [exe] + args
        try:
            proc = subprocess.Popen(
                cmd,
                cwd=os.path.dirname(exe) or None,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                close_fds=True,
                creationflags=DETACHED_FLAGS,
            )
        except Exception as e:
            return 500, {
                "ok": False,
                "id": agent_id,
                "status": "spawn_failed",
                "error": str(e),
                "detail": f"启动 {s['name']} 失败：{e}",
            }

        # 5) 短轮询等待桥端口就绪
        deadline = time.time() + max(1.0, min(float(wait_s), 20.0))
        ready = False
        while time.time() < deadline:
            time.sleep(0.6)
            if bridge_url and _probe_http(bridge_url, timeout=1.0):
                ready = True
                break

        return 200, {
            "ok": True,
            "id": agent_id,
            "status": "started" if ready else "starting",
            "pid": proc.pid,
            "exe": exe,
            "args": args,
            "bridge_mode": bridge_mode,
            "bridge_ready": ready,
            "detail": (
                f"{s['name']} 已按桥模式（{bridge_mode}）启动并就绪"
                if ready
                else f"已发起 {s['name']} 桥模式启动（{bridge_mode}，PID {proc.pid}），窗口仍在初始化，稍后自动变绿"
            ),
        }

    def launch_custom_cdp(self, agent_def: dict[str, Any], wait_s: float = 10.0) -> tuple[int, dict[str, Any]]:
        """为未内置在 launchers.json 中、但配置了 config.launch_cmd 的自定义 CDP Agent 提供桥模式启动。"""
        self._status_cache = None
        aid = str(agent_def.get("id") or "")
        name = str(agent_def.get("name") or aid)
        cfg = agent_def.get("config") if isinstance(agent_def.get("config"), dict) else {}
        cdp_url = str(cfg.get("cdp") or cfg.get("cdp_url") or "").strip().rstrip("/")
        bridge_url = (cdp_url + "/json/version") if cdp_url else ""
        bridge_mode = cdp_url or "CDP"

        if bridge_url and _probe_http(bridge_url, timeout=1.2):
            return 200, {
                "ok": True,
                "id": aid,
                "status": "already_online",
                "bridge_ready": True,
                "bridge_mode": bridge_mode,
                "detail": f"{name} 已在桥模式（{bridge_mode}）在线运行",
            }

        raw_cmd = str(cfg.get("launch_cmd") or "").strip()
        if not raw_cmd:
            return 400, {
                "ok": False,
                "id": aid,
                "status": "no_launch_cmd",
                "detail": f"{name} 未配置启动命令（请在「配置 → 启动命令 launch_cmd」中填写可执行文件或启动脚本路径）",
            }

        try:
            tokens = [t.strip('"') for t in shlex.split(raw_cmd, posix=False) if t.strip()]
        except Exception as e:
            return 400, {"ok": False, "id": aid, "status": "invalid_launch_cmd", "detail": f"启动命令解析失败：{e}"}
        if not tokens:
            return 400, {"ok": False, "id": aid, "status": "no_launch_cmd", "detail": f"{name} 启动命令为空"}

        exe_tok, rest = tokens[0], tokens[1:]
        if not os.path.isabs(exe_tok):
            from workbench.config import REPO_ROOT
            cand = os.path.join(str(REPO_ROOT), exe_tok)
            if os.path.isfile(cand):
                exe_tok = cand
        if os.path.isabs(exe_tok) and not os.path.isfile(exe_tok):
            return 400, {
                "ok": False,
                "id": aid,
                "status": "exe_not_found",
                "exe": exe_tok,
                "detail": f"未找到 {name} 启动目标：{exe_tok}",
            }

        ext = os.path.splitext(exe_tok)[1].lower()
        if ext in (".cmd", ".bat"):
            cmd = ["cmd.exe", "/c", exe_tok] + rest
            flags = DETACHED_FLAGS | getattr(subprocess, "CREATE_NO_WINDOW", 0)
        else:
            cmd = [exe_tok] + rest
            flags = DETACHED_FLAGS

        env = os.environ.copy()
        env.pop("ELECTRON_RUN_AS_NODE", None)
        try:
            proc = subprocess.Popen(
                cmd,
                cwd=os.path.dirname(exe_tok) if os.path.isfile(exe_tok) else None,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                close_fds=True,
                creationflags=flags,
            )
        except Exception as e:
            return 500, {
                "ok": False,
                "id": aid,
                "status": "spawn_failed",
                "error": str(e),
                "detail": f"启动 {name} 失败：{e}",
            }

        deadline = time.time() + max(1.0, min(float(wait_s), 20.0))
        ready = False
        while time.time() < deadline:
            time.sleep(0.6)
            if bridge_url and _probe_http(bridge_url, timeout=1.0):
                ready = True
                break

        return 200, {
            "ok": True,
            "id": aid,
            "status": "started" if ready else "starting",
            "pid": proc.pid,
            "bridge_mode": bridge_mode,
            "bridge_ready": ready,
            "detail": (
                f"{name} 已按桥模式（{bridge_mode}）启动并就绪"
                if ready
                else f"已发起 {name} 桥模式启动（{bridge_mode}，PID {proc.pid}），窗口仍在初始化，稍后自动变绿"
            ),
        }
