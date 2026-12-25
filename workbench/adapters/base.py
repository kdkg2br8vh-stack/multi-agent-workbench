# -*- coding: utf-8 -*-
"""workbench.adapters.base —— Base AgentAdapter interface, receipt parser, and prompt builders."""
from __future__ import annotations

import datetime as _dt
import json
import os
import re
import shutil
import time

from workbench.config import REPO_ROOT, resolve_node_exe

RECEIPT_START = "---WORKBENCH-RECEIPT---"
RECEIPT_END = "---END-RECEIPT---"

def now_iso() -> str:
    return _dt.datetime.now().astimezone().isoformat(timespec="milliseconds")


def parse_receipt(raw: str) -> dict:
    """解析 `---WORKBENCH-RECEIPT---` 尾块；缺块则降级全文。

    返回 {receipt_found, summary, evidence[], receipt, fallback}
    """
    raw = raw or ""
    blocks = re.findall(
        re.escape(RECEIPT_START) + r"\s*(.*?)\s*" + re.escape(RECEIPT_END), raw, re.S
    )
    if not blocks:
        return {
            "receipt_found": False,
            "summary": raw.strip()[:16000],
            "evidence": [],
            "receipt": None,
            "fallback": True,
        }
    body = blocks[-1]
    fields: dict = {}
    for line in body.splitlines():
        if ":" in line:
            k, v = line.split(":", 1)
        elif "：" in line:
            k, v = line.split("：", 1)
        else:
            continue
        k = k.strip().lower()
        if k:
            fields[k] = v.strip()
    artifacts = fields.get("artifacts") or fields.get("artifact") or ""
    evidence = [x.strip() for x in re.split(r"[,，;；\n]", artifacts) if x.strip()]
    summary = fields.get("verify") or fields.get("summary") or fields.get("status") or raw.strip()[:16000]
    return {
        "receipt_found": True,
        "summary": summary,
        "evidence": evidence,
        "receipt": fields,
        "fallback": False,
    }


def _format_upstream_context(task: dict) -> list:
    """T-20261222-009 / T-20261223-001：把 task['upstream_context'] 渲染为清晰区块行（无则返回空列表）。

    兼容两种形态：
      - v4 结构化接力信封：head_summary(前220) + tail_summary(尾220) + pinned_tokens(永不截断)
      - 旧版回执：只有 summary（≤400 字），用 summary 充当首段
    """
    ctx = task.get("upstream_context") or []
    if not isinstance(ctx, list):
        return []
    items = [c for c in ctx if isinstance(c, dict) and (c.get("task_id") or c.get("title"))]
    if not items:
        return []
    lines = ["", "【上游已完成依赖产物与结论】",
             "以下上游依赖任务已完成并通过验收，请直接复用其产物与结论，不要重复已完成的工作："]
    for i, c in enumerate(items, 1):
        tid = str(c.get("task_id") or "")
        title = str(c.get("title") or "")
        assignee = str(c.get("assignee") or "")
        head = re.sub(r"\s+", " ", str(c.get("head_summary") or "").strip())
        tail = re.sub(r"\s+", " ", str(c.get("tail_summary") or "").strip())
        legacy = re.sub(r"\s+", " ", str(c.get("summary") or "").strip())
        tokens = c.get("pinned_tokens") or []
        if isinstance(tokens, str):
            tokens = [tokens]
        tokens = [str(t).strip() for t in tokens if str(t).strip()] if isinstance(tokens, list) else []
        if not head:
            # 兼容旧版回执（无 head_summary）：用 summary 充当首段，超长时补尾段
            src = legacy or tail
            if len(src) <= 440:
                head, tail = src, ""
            else:
                head, tail = src[:220], src[-220:]
        if len(head) > 440:
            head = head[:440]
        if len(tail) > 440:
            tail = tail[-440:]
        lines.append("%d) [%s] %s（执行者：%s）" % (i, tid, title, assignee or "?"))
        if tail:
            lines.append("   结论摘要·首段（前220字）：%s" % head)
            lines.append("   结论摘要·末段（后220字）：%s" % tail)
        else:
            lines.append("   结论摘要：%s" % (head or "（无）"))
        if tokens:
            lines.append("   关键暗号/标识（pinned_tokens，必达，勿截断）：%s" % "、".join(tokens))
        ev = c.get("evidence") or []
        if isinstance(ev, str):
            ev = [ev]
        evs = [str(x).strip() for x in ev if str(x).strip()] if isinstance(ev, list) else []
        lines.append("   证据/产物路径：%s" % ("；".join(evs) if evs else "（无）"))
    lines.append("")
    return lines


def _format_contract_discipline(task: dict) -> list:
    """T-20261223-009：把 task['contract_discipline'] 渲染为 Spec-First 契约驱动开发规程区块（无则返回空列表）。"""
    disc = task.get("contract_discipline")
    if not isinstance(disc, dict):
        return []
    pid = str(disc.get("preset_id") or "").strip()
    pname = str(disc.get("preset_name") or "").strip()
    skill = str(disc.get("skill_prompt") or "").strip()
    ensures = disc.get("ensures_summary") or []
    if isinstance(ensures, str):
        ensures = [ensures]
    ensures = [str(x).strip() for x in ensures if str(x).strip()] if isinstance(ensures, list) else []
    if not (pid or pname or skill or ensures):
        return []
    lines = ["", "【契约驱动开发规程（Spec-First）】"]
    if pid or pname:
        label = pname or pid
        if pid and pname and pname != pid:
            label = "%s（%s）" % (pname, pid)
        lines.append("挂载契约：%s" % label)
    if skill:
        lines.extend(skill.splitlines())
    else:
        lines.append("先读清本轮机械核验清单再动手；严格分离「实现修改 / 契约断言核验 / 最小复现自测」；"
                     "严禁通过篡改或绕过断言凑通过；交卷前逐条确认零失败项。")
    if ensures:
        lines.append("本轮机械核验清单（ensures · 交卷后逐条自动核验，任一失败即打回重做）：")
        for i, s in enumerate(ensures, 1):
            lines.append("%d) %s" % (i, s))
    lines.append("")
    return lines


def _format_open_contract_goals(task: dict) -> list:
    """T-20261223-009：把 task['open_contract_goals'] 渲染为未闭合契约目标区块（无则返回空列表）。"""
    goals = task.get("open_contract_goals") or []
    if not isinstance(goals, list):
        return []
    items = [g for g in goals if isinstance(g, dict)]
    if not items:
        return []
    lines = [
        "",
        "【未闭合契约目标（Open Goals · 逐条修复后再交卷）】",
        "上一轮交卷后的机械核验仍有未通过项。请按「逐条读取未闭合失败项 → 局部定点修复 → 增量复跑验证 → 零剩余再交卷」循环收敛，严禁篡改或绕过断言：",
    ]
    for i, g in enumerate(items, 1):
        gtype = str(g.get("type") or "?")
        target = str(g.get("target") or "")
        reason = str(g.get("reason") or "")
        ano = g.get("attempt_no")
        meta = "（第 %s 轮未闭合）" % ano if ano else ""
        lines.append("%d) [%s] %s%s" % (i, gtype, target or "（无目标）", meta))
        if reason:
            lines.append("   失败原因：%s" % reason)
    lines.append("")
    return lines


def _format_project_memory(task: dict) -> list:
    """项目共享 LLM Wiki 轻量目录注入（<=600 字 index + .wb-memory/ 路径，执行者按需读取词条全文）。"""
    pm = task.get("project_memory")
    if not isinstance(pm, dict):
        return []
    mdir = str(pm.get("memory_dir") or "").strip()
    idx = str(pm.get("index_text") or "").strip()
    if not mdir or not idx:
        return []
    lines = [
        "",
        "【项目共享记忆目录（.wb-memory · 按需读取）】",
        "目录路径：%s（共 %s 条词条；如需某条详情请直接读取 %s/pages/<slug>.md）"
        % (mdir, pm.get("page_count", "?"), mdir),
    ]
    lines.extend(idx.splitlines())
    lines.append("")
    return lines


def build_dispatch_text(task: dict, anchor: str) -> str:
    """按设计稿 v2 §5.1 生成派活正文（带 `[工作台任务 T-xxx ...]` 前缀 + 结构化回执尾块模板）。"""
    lines = [
        "[工作台任务 %s | 第 %s 轮 | 锚 %s]" % (task.get("id", ""), task.get("attempt_no", 1), anchor),
        "任务：%s" % (task.get("title", "") or ""),
    ]
    pcwd = str(task.get("project_cwd") or "").strip()
    if pcwd:
        pname = str(task.get("project_name") or task.get("project_id") or "").strip()
        lines.append("工作区根目录：%s%s" % (pcwd, ("（项目：%s）" % pname) if pname else ""))
    brief = task.get("brief") or ""
    if brief:
        lines.append("说明：%s" % brief)
    lines += _format_upstream_context(task)
    lines += _format_project_memory(task)
    lines += _format_contract_discipline(task)
    lines += _format_open_contract_goals(task)
    lines.append("验收标准：")
    acc = task.get("acceptance") or []
    for i, a in enumerate(acc, 1):
        if isinstance(a, dict):
            lines.append("%d) %s" % (i, a.get("text", "")))
        else:
            lines.append("%d) %s" % (i, a))
    lines += [
        "完成后请在回复末尾附如下回执块（路径与验证输出贴在其中）：",
        RECEIPT_START,
        "task_id: %s" % task.get("id", ""),
        "status: done",
        "artifacts: <产物路径，逗号分隔>",
        "verify: <关键验证命令及结果摘要>",
        RECEIPT_END,
    ]
    return "\n".join(lines)


class AgentAdapter:
    id = ""
    name = ""
    channel = ""

    def health(self) -> dict:
        raise NotImplementedError

    def probe_busy(self) -> bool:
        raise NotImplementedError

    def cursor(self) -> str:
        raise NotImplementedError

    def send(self, task: dict, anchor: str) -> dict:
        raise NotImplementedError

    def poll(self, dispatch_id: str, cursor_before: str, anchor: str) -> dict:
        raise NotImplementedError


class UnimplementedAdapter(AgentAdapter):
    """阶段 B 占位：槽位存在但未接真实桥 ⇒ health 如实报红，调度器不会派发。"""

    def __init__(self, id: str, name: str, channel: str, note: str = "adapter not implemented in phase B (slot reserved)"):
        self.id = id
        self.name = name
        self.channel = channel
        self.note = note

    def health(self) -> dict:
        return {"ok": False, "latency_ms": 0, "detail": self.note, "implemented": False}

    def probe_busy(self) -> bool:
        raise RuntimeError(self.note)

    def cursor(self) -> str:
        raise RuntimeError(self.note)

    def send(self, task: dict, anchor: str) -> dict:
        return {"dispatch_id": task.get("dispatch_id"), "ok": False, "sent_at": now_iso(), "error": self.note}

    def poll(self, dispatch_id: str, cursor_before: str, anchor: str) -> dict:
        return {"state": "error", "detail": self.note}

def find_node():
    """按 环境变量 > PATH > WorkBuddy 内置目录 顺序找 node；找不到返回 None。"""
    p = os.environ.get("WB_MCP_NODE")
    if p and os.path.isfile(p):
        return p
    p = shutil.which("node")
    if p:
        return p
    base = os.path.join(os.path.expanduser("~"), ".workbuddy-ai", "binaries", "node", "versions")
    if os.path.isdir(base):
        for d in sorted(os.listdir(base), reverse=True):
            for name in ("node.exe", "node"):
                cand = os.path.join(base, d, name)
                if os.path.isfile(cand):
                    return cand
    return None
