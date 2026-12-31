# -*- coding: utf-8 -*-
"""workbench.adapters.cli —— Generic CLI subprocess adapter (stdin / arg / file)."""
from __future__ import annotations

import hashlib
import os
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time

from workbench.adapters.base import AgentAdapter, build_dispatch_text, now_iso, parse_receipt
from workbench.adapters.cdp import build_natural_dispatch_text
from workbench.config import DEFAULT_DATA_DIR, resolve_node_exe


def _decode_cli_bytes(raw: bytes | str | None) -> str:
    if raw is None:
        return ""
    if isinstance(raw, str):
        return raw
    try:
        return raw.decode("utf-8")
    except UnicodeDecodeError:
        try:
            return raw.decode("gbk")
        except Exception:
            return raw.decode("utf-8", errors="replace")

class GenericCliAdapter(AgentAdapter):
    """T-20261223-011：通用 CLI 执行者适配器（命令驱动）。

    配置：
      command            必填，可执行文件路径或命令名（绝对路径存在或 shutil.which 命中）
      args               字符串列表，支持 {prompt} / {brief_file} / {task_id} 占位符
      prompt_mode        'stdin' | 'arg' | 'file'（默认 'stdin'）
      cwd                可选工作目录（提供时必须为有效目录）
      env                可选键值字典（叠加在当前进程环境之上）
      timeout_s          默认 300
      version_args       默认 ['--version']
      offload_threshold  默认 2000（arg 模式正文超长时落盘 dispatch-briefs/<tid>-r<n>-cli.md + 短提示兜底）

    安全纪律：全部子进程调用一律列表参数 + CREATE_NO_WINDOW，严禁 shell=True。
    send 在后台守护线程异步执行 CLI，不阻塞调度器；poll 返回 running / done / error（含 stderr 尾部）。
    """

    def __init__(
        self,
        command: str | None = None,
        args: list | None = None,
        prompt_mode: str = "stdin",
        cwd: str | None = None,
        env: dict | None = None,
        timeout_s: float = 300.0,
        version_args: list | None = None,
        offload_threshold: int = 2000,
        id: str = "generic-cli",
        name: str = "通用 CLI 执行者",
        channel: str = "generic-cli",
        text_style: str = "structured",
        on_log=None,
    ):
        self.id = id
        self.name = name
        self.channel = channel
        self.command = str(command or "").strip()
        self.args = [str(a) for a in args] if isinstance(args, (list, tuple)) else []
        self.prompt_mode = str(prompt_mode or "stdin").strip().lower()
        self.cwd = str(cwd).strip() if cwd else None
        self.env = {str(k): str(v) for k, v in env.items()} if isinstance(env, dict) else {}
        try:
            self.timeout_s = float(timeout_s if timeout_s is not None else 300.0)
        except Exception:
            self.timeout_s = 300.0
        if self.timeout_s <= 0:
            self.timeout_s = 300.0
        self.version_args = ([str(a) for a in version_args]
                             if isinstance(version_args, (list, tuple)) and version_args else ["--version"])
        try:
            self.offload_threshold = int(offload_threshold if offload_threshold is not None else 2000)
        except Exception:
            self.offload_threshold = 2000
        self.text_style = text_style
        self.on_log = on_log
        self._calls: dict[str, dict] = {}
        self._procs: dict[str, object] = {}
        self._logs: dict[str, list] = {}
        self._calls_lock = threading.Lock()

    def _kill_process_tree(self, proc) -> None:
        if proc is None:
            return
        pid = getattr(proc, "pid", None)
        if os.name == "nt" and pid:
            try:
                subprocess.run(
                    ["taskkill", "/T", "/F", "/PID", str(pid)],
                    capture_output=True, timeout=5,
                    creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
                )
            except Exception:
                pass
        try:
            if getattr(proc, "poll", lambda: 0)() is None:
                proc.kill()
        except Exception:
            pass

    def get_logs(self, dispatch_id: str, limit: int = 150) -> list:
        with self._calls_lock:
            buf = list(self._logs.get(dispatch_id) or [])
        if limit and limit > 0:
            return buf[-int(limit):]
        return buf

    def abort(self, dispatch_id: str, reason: str = "aborted by user") -> dict:
        with self._calls_lock:
            proc = self._procs.get(dispatch_id)
            st = self._calls.get(dispatch_id)
            if st is not None:
                st["aborted"] = True
                st["abort_reason"] = reason
        if proc is not None:
            self._kill_process_tree(proc)
        with self._calls_lock:
            self._procs.pop(dispatch_id, None)
            if dispatch_id in self._calls:
                self._calls[dispatch_id]["state"] = "error"
                self._calls[dispatch_id]["error"] = reason
        return {"ok": True, "dispatch_id": dispatch_id, "killed": proc is not None, "reason": reason}

    # ---- helpers ----
    def resolve_command(self) -> str | None:
        """解析 command：绝对/带路径分隔符 → 必须存在文件；否则 shutil.which。"""
        cmd = self.command
        if not cmd:
            return None
        if os.path.isabs(cmd) or os.sep in cmd or "/" in cmd:
            return cmd if os.path.isfile(cmd) else None
        return shutil.which(cmd)

    def _env_full(self) -> dict:
        e = dict(os.environ)
        for k, v in self.env.items():
            e[k] = str(v)
        node_exe = resolve_node_exe()
        if node_exe and os.path.isfile(node_exe):
            node_dir = os.path.dirname(os.path.abspath(node_exe))
            path_key = next((k for k in e if k.upper() == "PATH"), "PATH")
            cur_path = e.get(path_key, "")
            parts = [p.strip().rstrip("\\/").lower() for p in cur_path.split(os.pathsep) if p.strip()]
            if node_dir.rstrip("\\/").lower() not in parts:
                e[path_key] = node_dir + (os.pathsep + cur_path if cur_path else "")
        return e

    def _brief_path(self, task: dict) -> str:
        brief_dir = os.path.join(
            os.environ.get("WOEK_WB_DATA") or DEFAULT_DATA_DIR, "dispatch-briefs")
        os.makedirs(brief_dir, exist_ok=True)
        tid = re.sub(r"[^A-Za-z0-9_-]", "_", str(task.get("id") or "task"))
        att = int(task.get("attempt_no") or 1)
        return os.path.join(brief_dir, "%s-r%d-cli.md" % (tid, att))

    def _write_brief(self, task: dict, text: str) -> str:
        path = self._brief_path(task)
        with open(path, "w", encoding="utf-8") as f:
            f.write(text + "\n")
        return path

    def _build_invocation(self, task: dict, text: str):
        """按 prompt_mode 组装 argv / stdin 正文 / 落盘任务书路径，返回 (argv, stdin_text, brief_file)。"""
        tid = str(task.get("id") or "")
        raw_args = [str(a) for a in self.args]
        argv = [a.replace("{task_id}", tid) for a in raw_args]
        mode = self.prompt_mode
        stdin_text = None
        brief_file = None
        need_file = (mode == "file") or any("{brief_file}" in a for a in raw_args)
        if need_file:
            brief_file = self._write_brief(task, text)
            argv = [a.replace("{brief_file}", brief_file) for a in argv]
        if mode == "stdin":
            stdin_text = text
            if any("{prompt}" in a for a in raw_args):
                if len(text) > self.offload_threshold:
                    if not brief_file:
                        brief_file = self._write_brief(task, text)
                    short = ("任务 %s 的完整说明已保存到 %s ，请先读取该文件再执行，完成后直接回复结果和关键验证输出。"
                             % (tid, brief_file))
                    argv = [a.replace("{prompt}", short) for a in argv]
                else:
                    argv = [a.replace("{prompt}", text) for a in argv]
        elif mode == "arg":
            over = len(text) > self.offload_threshold
            if over and not brief_file:
                brief_file = self._write_brief(task, text)
            short = ("任务 %s 的完整说明已保存到 %s ，请先读取该文件再执行，完成后直接回复结果和关键验证输出。"
                     % (tid, brief_file)) if over else text
            has_prompt_ph = any("{prompt}" in a for a in raw_args)
            if has_prompt_ph:
                argv = [a.replace("{prompt}", short) for a in argv]
            else:
                argv.append(short)
        elif mode == "file":
            if not any("{brief_file}" in a for a in raw_args):
                argv.append(brief_file)
        else:
            raise ValueError("unknown prompt_mode: %s" % mode)
        return argv, stdin_text, brief_file

    # ---- AgentAdapter ----
    def health(self) -> dict:
        t0 = time.time()
        rc = self.resolve_command()
        if not rc:
            return {"ok": False, "latency_ms": int((time.time() - t0) * 1000),
                    "detail": "command not found: %s" % (self.command or "(empty)"),
                    "resolved_command": None, "implemented": True}
        if self.cwd and not os.path.isdir(self.cwd):
            return {"ok": False, "latency_ms": int((time.time() - t0) * 1000),
                    "detail": "cwd not a directory: %s" % self.cwd,
                    "resolved_command": rc, "implemented": True}
        return {"ok": True, "latency_ms": int((time.time() - t0) * 1000),
                "detail": "ok (%s, prompt_mode=%s)" % (os.path.basename(rc) or rc, self.prompt_mode),
                "resolved_command": rc, "implemented": True}

    def probe_cli(self) -> dict:
        """只读运行 [resolved_command, *version_args]（timeout=8s，CREATE_NO_WINDOW）。"""
        t0 = time.time()
        rc = self.resolve_command()
        if not rc:
            return {"ok": False, "resolved_command": None, "returncode": None,
                    "version_output": "", "latency_ms": int((time.time() - t0) * 1000),
                    "error": "command not found: %s" % (self.command or "(empty)")}
        if self.cwd and not os.path.isdir(self.cwd):
            return {"ok": False, "resolved_command": rc, "returncode": None,
                    "version_output": "", "latency_ms": int((time.time() - t0) * 1000),
                    "error": "cwd not a directory: %s" % self.cwd}
        argv = [rc] + list(self.version_args)
        try:
            p = subprocess.run(
                argv, capture_output=True, text=False,
                timeout=8, cwd=self.cwd or None, env=self._env_full(),
                creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
            )
        except subprocess.TimeoutExpired:
            return {"ok": False, "resolved_command": rc, "returncode": None,
                    "version_output": "", "latency_ms": int((time.time() - t0) * 1000),
                    "error": "version probe timeout (8s)"}
        except Exception as e:
            return {"ok": False, "resolved_command": rc, "returncode": None,
                    "version_output": "", "latency_ms": int((time.time() - t0) * 1000),
                    "error": "spawn failed: %s" % e}
        out_s = _decode_cli_bytes(p.stdout)
        err_s = _decode_cli_bytes(p.stderr)
        out = (out_s + (("\n" + err_s) if err_s else "")).strip()
        return {"ok": p.returncode == 0, "resolved_command": rc, "returncode": p.returncode,
                "version_output": out[:2000], "latency_ms": int((time.time() - t0) * 1000)}

    def probe_busy(self) -> bool:
        with self._calls_lock:
            return any(str(c.get("state")) == "running" for c in self._calls.values())

    def cursor(self) -> str:
        with self._calls_lock:
            done = sum(1 for c in self._calls.values() if str(c.get("state")) == "done")
            running = sum(1 for c in self._calls.values() if str(c.get("state")) == "running")
        return "cli|%d|%d|%s" % (done, running, self.id)

    def send(self, task: dict, anchor: str) -> dict:
        dispatch_id = task.get("dispatch_id") or ""
        text = (build_dispatch_text(task, anchor) if self.text_style == "structured"
                else build_natural_dispatch_text(task, anchor))
        task_id = str(task.get("id") or "")
        with self._calls_lock:
            self._calls[dispatch_id] = {
                "state": "running", "sent_at": now_iso(), "result": None, "error": None,
                "brief_file": None, "returncode": None, "prompt_mode": self.prompt_mode,
                "pid": None, "last_output_at": now_iso(), "aborted": False,
            }
            self._logs[dispatch_id] = []

        def _append_log(stream_name: str, raw_line: str):
            line = raw_line.rstrip("\r\n")
            if len(line) > 1000:
                line = line[:999] + "…"
            entry = {"ts": now_iso(), "stream": stream_name, "text": line}
            with self._calls_lock:
                buf = self._logs.setdefault(dispatch_id, [])
                buf.append(entry)
                if len(buf) > 200:
                    del buf[:-200]
                if dispatch_id in self._calls:
                    self._calls[dispatch_id]["last_output_at"] = entry["ts"]
            cb = self.on_log
            if callable(cb):
                try:
                    cb(task_id, dispatch_id, stream_name, line, entry["ts"])
                except Exception:
                    pass

        def _worker():
            proc = None
            stdout_chunks = []
            stderr_chunks = []
            try:
                rc = self.resolve_command()
                if not rc:
                    raise RuntimeError("command not found: %s" % (self.command or "(empty)"))
                eff_cwd = str(task.get("project_cwd") or "").strip() or self.cwd or None
                if eff_cwd and not os.path.isdir(eff_cwd):
                    raise RuntimeError("cwd not a directory: %s" % eff_cwd)
                eff_env = self._env_full()
                proj_env = task.get("project_env")
                if isinstance(proj_env, dict) and proj_env:
                    eff_env = dict(eff_env)
                    for k, v in proj_env.items():
                        ks = str(k or "").strip()
                        if ks:
                            eff_env[ks] = str(v if v is not None else "")
                argv, stdin_text, brief_file = self._build_invocation(task, text)
                full_argv = [rc] + list(argv)
                proc = subprocess.Popen(
                    full_argv,
                    stdin=subprocess.PIPE if stdin_text is not None else subprocess.DEVNULL,
                    stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                    text=False, bufsize=0,
                    cwd=eff_cwd, env=eff_env,
                    creationflags=getattr(subprocess, "CREATE_NO_WINDOW", 0),
                )
                with self._calls_lock:
                    self._procs[dispatch_id] = proc
                    if dispatch_id in self._calls:
                        self._calls[dispatch_id]["pid"] = proc.pid
                        self._calls[dispatch_id]["brief_file"] = brief_file

                def _pump(pipe, chunks, sname):
                    try:
                        for raw_ln in iter(pipe.readline, b""):
                            ln = _decode_cli_bytes(raw_ln)
                            chunks.append(ln)
                            _append_log(sname, ln)
                    except Exception:
                        pass
                    finally:
                        try:
                            pipe.close()
                        except Exception:
                            pass

                t_out = threading.Thread(target=_pump, args=(proc.stdout, stdout_chunks, "stdout"), daemon=True)
                t_err = threading.Thread(target=_pump, args=(proc.stderr, stderr_chunks, "stderr"), daemon=True)
                t_out.start()
                t_err.start()

                if stdin_text is not None and proc.stdin is not None:
                    try:
                        proc.stdin.write(stdin_text.encode("utf-8"))
                        proc.stdin.flush()
                    except Exception:
                        pass
                    finally:
                        try:
                            proc.stdin.close()
                        except Exception:
                            pass

                try:
                    proc.wait(timeout=self.timeout_s)
                except subprocess.TimeoutExpired:
                    self._kill_process_tree(proc)
                    t_out.join(timeout=2)
                    t_err.join(timeout=2)
                    err = "".join(stderr_chunks)
                    tail = err.strip()[-800:]
                    msg = "cli timeout after %ss" % self.timeout_s
                    if tail:
                        msg += ": " + tail
                    with self._calls_lock:
                        self._calls[dispatch_id] = {
                            "state": "error", "sent_at": now_iso(), "result": None,
                            "returncode": None, "brief_file": brief_file,
                            "stderr_tail": tail, "error": msg[:1200],
                        }
                    return

                t_out.join(timeout=3)
                t_err.join(timeout=3)
                out = "".join(stdout_chunks)
                err = "".join(stderr_chunks)
                with self._calls_lock:
                    was_aborted = bool((self._calls.get(dispatch_id) or {}).get("aborted"))
                    abort_reason = (self._calls.get(dispatch_id) or {}).get("abort_reason") or "aborted by user"
                if was_aborted:
                    with self._calls_lock:
                        self._calls[dispatch_id] = {
                            "state": "error", "sent_at": now_iso(), "result": None,
                            "returncode": proc.returncode, "brief_file": brief_file,
                            "stderr_tail": err.strip()[-800:], "error": abort_reason,
                        }
                    return
                code = proc.returncode
                if code != 0:
                    tail = err.strip()[-800:] or out.strip()[-800:]
                    msg = "cli exited with code %s" % code
                    if tail:
                        msg += ": " + tail
                    with self._calls_lock:
                        self._calls[dispatch_id] = {
                            "state": "error", "sent_at": now_iso(), "result": None,
                            "returncode": code, "brief_file": brief_file,
                            "stderr_tail": tail, "error": msg[:1200],
                        }
                    return
                if not out.strip():
                    tail = err.strip()[-800:]
                    msg = "CLI exited 0 with empty stdout"
                    if tail:
                        msg += ": " + tail
                    with self._calls_lock:
                        self._calls[dispatch_id] = {
                            "state": "error", "sent_at": now_iso(), "result": None,
                            "returncode": code, "brief_file": brief_file,
                            "stderr_tail": tail, "error": msg[:1200],
                        }
                    return
                with self._calls_lock:
                    self._calls[dispatch_id] = {
                        "state": "done", "sent_at": now_iso(),
                        "result": {"stdout": out, "stderr": err},
                        "returncode": code, "brief_file": brief_file, "error": None,
                    }
            except Exception as e:
                with self._calls_lock:
                    self._calls[dispatch_id] = {
                        "state": "error", "sent_at": now_iso(), "result": None,
                        "returncode": None, "error": ("cli spawn failed: %s" % e)[:600],
                    }
            finally:
                with self._calls_lock:
                    self._procs.pop(dispatch_id, None)

        threading.Thread(target=_worker, daemon=True, name="cli-send-%s" % str(dispatch_id)[:12]).start()
        return {"dispatch_id": dispatch_id, "ok": True, "sent_at": now_iso(),
                "status": "dispatched", "async": True, "prompt_mode": self.prompt_mode}

    def poll(self, dispatch_id: str, cursor_before: str, anchor: str) -> dict:
        with self._calls_lock:
            state = dict(self._calls.get(dispatch_id) or {})
        st = state.get("state")
        if st == "done":
            result = state.get("result") or {}
            raw = str(result.get("stdout") or "")
            p = parse_receipt(raw)
            return {
                "state": "done", "summary": p["summary"], "raw_reply": raw,
                "evidence": p["evidence"], "receipt": p["receipt"],
                "receipt_found": p["receipt_found"], "finished_at": now_iso(),
                "matched_by": "cli_async_exec", "returncode": state.get("returncode"),
                "stderr_tail": (str(result.get("stderr") or "")).strip()[-400:],
            }
        if st == "error":
            return {"state": "error", "detail": state.get("error") or "cli error",
                    "returncode": state.get("returncode"),
                    "stderr_tail": state.get("stderr_tail") or ""}
        return {
            "state": "running", "detail": "cli process in flight",
            "pid": state.get("pid"), "last_output_at": state.get("last_output_at"),
            "log_tail": self.get_logs(dispatch_id, limit=20),
        }

    def close(self) -> None:
        with self._calls_lock:
            procs = list(self._procs.values())
            self._procs.clear()
        for p in procs:
            self._kill_process_tree(p)
