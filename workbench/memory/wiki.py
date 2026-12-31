# -*- coding: utf-8 -*-
"""
Project-scoped LLM Wiki memory engine for the Multi-Agent Collaboration Workbench.

Storage layout under <project.root_dir>/.wb-memory/:
  - pages/<slug>.md     Markdown wiki page with YAML frontmatter
  - index.md            Auto-generated catalog (pinned redlines first)
  - log.md              Append-only evolution log
  - .wiki-cache.json    Atomic metadata + inverted token index cache

Zero third-party dependencies; thread-safe per root_dir with atomic writes.
"""

from __future__ import annotations

import datetime as _dt
import json
import os
import re
import threading
from pathlib import Path

MEMORY_DIR_NAME = ".wb-memory"
SLUG_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,63}$")
TOKEN_RE = re.compile(r"[a-z0-9_./-]{2,}|[\u4e00-\u9fff]{1,2}")

_LOCKS_GUARD = threading.Lock()
_ROOT_LOCKS: dict[str, threading.RLock] = {}
_MEM_CACHE: dict[str, dict] = {}


def _root_key(root_dir: str) -> str:
    return os.path.normcase(os.path.abspath(str(root_dir or "")))


def _pages_signature(pages_dir: Path) -> tuple:
    if not pages_dir.is_dir():
        return ()
    items = []
    try:
        with os.scandir(pages_dir) as it:
            for e in it:
                if e.name.endswith(".md") and e.is_file():
                    st = e.stat()
                    items.append((e.name, st.st_mtime_ns, st.st_size))
    except Exception:
        return ()
    items.sort()
    return tuple(items)


def _get_cached_snapshot_unlocked(root_dir: str, mem_dir: Path, gi_applied: bool, write_disk: bool = False) -> dict:
    key = _root_key(root_dir)
    pages_dir = mem_dir / "pages"
    sig = _pages_signature(pages_dir)
    cached = _MEM_CACHE.get(key)
    if cached and cached.get("sig") == sig and not write_disk:
        return cached
    pages = _read_all_pages_unlocked(mem_dir)
    lines = [
        "# Project Shared Memory Index",
        "",
        "目录路径：`%s`（共 %d 条词条；置顶红线优先）" % (str(mem_dir).replace("\\", "/"), len(pages)),
        "",
    ]
    if not pages:
        lines.append("（暂无词条）")
    else:
        for p in pages:
            pin = "[置顶] " if p["pinned"] else ""
            sm = p["summary"] or (p["content"].splitlines()[0][:80] if p["content"] else "")
            tags = (" #" + " #".join(p["tags"][:4])) if p["tags"] else ""
            lines.append("- %s`%s` — **%s**：%s%s" % (pin, p["slug"], p["title"], sm, tags))
    lines.append("")
    index_md = "\n".join(lines)

    inverted: dict[str, list[str]] = {}
    meta_list = []
    by_slug = {}
    for p in pages:
        by_slug[p["slug"]] = p
        meta_list.append({k: v for k, v in p.items() if k != "content"})
        blob = " ".join([p["slug"], p["title"], p["category"], p["summary"], " ".join(p["tags"]), p["content"][:2000]])
        for tok in _tokenize(blob):
            arr = inverted.setdefault(tok, [])
            if p["slug"] not in arr:
                arr.append(p["slug"])

    if write_disk or not (mem_dir / "index.md").exists() or not (mem_dir / ".wiki-cache.json").exists():
        _atomic_write(mem_dir / "index.md", index_md)
        cache_payload = {
            "version": 1,
            "updated_at": _now_iso(),
            "page_count": len(pages),
            "pages": meta_list,
            "inverted": inverted,
        }
        _atomic_write(mem_dir / ".wiki-cache.json", json.dumps(cache_payload, ensure_ascii=False, indent=2))

    snap = {
        "sig": sig,
        "pages": pages,
        "by_slug": by_slug,
        "meta_list": meta_list,
        "index_md": index_md,
        "inverted": inverted,
        "gi_applied": gi_applied,
        "mem_dir": str(mem_dir).replace("\\", "/"),
    }
    _MEM_CACHE[key] = snap
    return snap


def _now_iso() -> str:
    return _dt.datetime.now().astimezone().isoformat(timespec="seconds")


def _lock_for(root_dir: str) -> threading.RLock:
    key = os.path.normcase(os.path.abspath(str(root_dir or "")))
    with _LOCKS_GUARD:
        lk = _ROOT_LOCKS.get(key)
        if lk is None:
            lk = threading.RLock()
            _ROOT_LOCKS[key] = lk
        return lk


def _atomic_write(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + ".tmp")
    tmp.write_text(text, encoding="utf-8")
    os.replace(str(tmp), str(path))


def normalize_slug(raw: str) -> str:
    s = re.sub(r"[^a-z0-9_-]+", "-", str(raw or "").strip().lower()).strip("-_")
    if not s:
        return ""
    if not re.match(r"^[a-z0-9]", s):
        s = "p-" + s
    return s[:64]


def _validate_raw_slug(raw) -> str:
    """入口校验原始 slug：拒绝路径穿越/分隔字符，严禁被 normalize_slug 静默规整后命中真实页面。"""
    s = str(raw or "")
    if ".." in s or "/" in s or "\\" in s or "\x00" in s:
        raise ValueError("invalid slug: path traversal or separator characters are not allowed")
    return s


def ensure_gitignore(root_dir: str) -> bool:
    """If <root_dir>/.git exists, idempotently ensure .wb-memory/ is ignored in .gitignore."""
    root = Path(root_dir)
    if not root.is_dir():
        return False
    git_marker = root / ".git"
    if not git_marker.exists():
        return False
    gi = root / ".gitignore"
    existing = ""
    if gi.exists():
        try:
            existing = gi.read_text(encoding="utf-8", errors="replace")
        except Exception:
            existing = ""
    for line in existing.splitlines():
        st = line.strip()
        if st in (MEMORY_DIR_NAME, MEMORY_DIR_NAME + "/", "/" + MEMORY_DIR_NAME, "/" + MEMORY_DIR_NAME + "/"):
            return True
    prefix = ""
    if existing and not existing.endswith("\n"):
        prefix = "\n"
    addition = prefix + "\n# Multi-Agent Workbench shared memory\n" + MEMORY_DIR_NAME + "/\n"
    _atomic_write(gi, existing + addition)
    return True


def ensure_memory_dir(root_dir: str) -> tuple[Path, bool]:
    """Create <root_dir>/.wb-memory/ and pages/ if needed; auto-update .gitignore if git repo."""
    root = Path(root_dir)
    if not root.is_dir():
        raise ValueError("project root_dir does not exist: %s" % root_dir)
    mem_dir = root / MEMORY_DIR_NAME
    pages_dir = mem_dir / "pages"
    pages_dir.mkdir(parents=True, exist_ok=True)
    gi_applied = ensure_gitignore(root_dir)
    log_path = mem_dir / "log.md"
    if not log_path.exists():
        _atomic_write(log_path, "# Project Wiki Evolution Log\n\n")
    index_path = mem_dir / "index.md"
    if not index_path.exists():
        _atomic_write(index_path, "# Project Shared Memory Index\n\n（暂无词条）\n")
    return mem_dir, gi_applied


def _parse_frontmatter(raw: str) -> tuple[dict, str]:
    text = str(raw or "")
    if not text.startswith("---\n") and not text.startswith("---\r\n"):
        return {}, text
    lines = text.splitlines()
    end_idx = None
    for i in range(1, len(lines)):
        if lines[i].strip() == "---":
            end_idx = i
            break
    if end_idx is None:
        return {}, text
    meta: dict = {}
    for ln in lines[1:end_idx]:
        if ":" not in ln:
            continue
        k, v = ln.split(":", 1)
        k = k.strip()
        v = v.strip()
        if not k:
            continue
        if v.startswith("[") or v.startswith("{") or v.startswith('"'):
            try:
                meta[k] = json.loads(v)
                continue
            except Exception:
                pass
        if v.lower() in ("true", "false"):
            meta[k] = (v.lower() == "true")
        else:
            meta[k] = v
    body = "\n".join(lines[end_idx + 1:]).lstrip("\n")
    return meta, body


def _render_page_md(meta: dict, content: str) -> str:
    keys = ("slug", "title", "category", "summary", "tags", "links", "pinned", "source_tasks", "updated_at")
    lines = ["---"]
    for k in keys:
        v = meta.get(k)
        if isinstance(v, bool):
            lines.append("%s: %s" % (k, "true" if v else "false"))
        elif isinstance(v, (list, dict)):
            lines.append("%s: %s" % (k, json.dumps(v, ensure_ascii=False)))
        else:
            lines.append("%s: %s" % (k, json.dumps(str(v or ""), ensure_ascii=False)))
    lines.append("---")
    lines.append("")
    lines.append(str(content or "").strip())
    lines.append("")
    return "\n".join(lines)


def _norm_str_list(val) -> list[str]:
    if val is None:
        return []
    if isinstance(val, str):
        val = [x.strip() for x in re.split(r"[,，\s]+", val) if x.strip()]
    if not isinstance(val, list):
        return []
    out = []
    for x in val:
        s = str(x or "").strip()
        if s and s not in out:
            out.append(s)
    return out


def _tokenize(text: str) -> list[str]:
    s = str(text or "").lower()
    seen = set()
    out = []
    for m in TOKEN_RE.findall(s):
        if m not in seen:
            seen.add(m)
            out.append(m)
    return out


def _read_all_pages_unlocked(mem_dir: Path) -> list[dict]:
    pages_dir = mem_dir / "pages"
    if not pages_dir.is_dir():
        return []
    pages = []
    for p in sorted(pages_dir.glob("*.md")):
        try:
            raw = p.read_text(encoding="utf-8", errors="replace")
        except Exception:
            continue
        meta, body = _parse_frontmatter(raw)
        slug = normalize_slug(meta.get("slug") or p.stem)
        if not slug:
            continue
        pages.append({
            "slug": slug,
            "title": str(meta.get("title") or slug).strip() or slug,
            "category": str(meta.get("category") or "general").strip() or "general",
            "summary": str(meta.get("summary") or "").strip(),
            "tags": _norm_str_list(meta.get("tags")),
            "links": [normalize_slug(x) for x in _norm_str_list(meta.get("links")) if normalize_slug(x)],
            "pinned": bool(meta.get("pinned", False)),
            "source_tasks": _norm_str_list(meta.get("source_tasks")),
            "updated_at": str(meta.get("updated_at") or "").strip(),
            "content": body.strip(),
            "file_path": str(p),
        })
    pages.sort(key=lambda x: (0 if x["pinned"] else 1, x.get("updated_at") or "", x["slug"]), reverse=False)
    # Sort pinned first, then newest updated_at descending within each group
    pinned = sorted([x for x in pages if x["pinned"]], key=lambda x: (x.get("updated_at") or "", x["slug"]), reverse=True)
    normal = sorted([x for x in pages if not x["pinned"]], key=lambda x: (x.get("updated_at") or "", x["slug"]), reverse=True)
    return pinned + normal


def _rebuild_index_and_cache_unlocked(mem_dir: Path, root_dir: str = "") -> tuple[list[dict], str]:
    rd = root_dir or str(mem_dir.parent)
    snap = _get_cached_snapshot_unlocked(rd, mem_dir, gi_applied=False, write_disk=True)
    return snap["pages"], snap["index_md"]


def _append_log_unlocked(mem_dir: Path, action: str, slug: str, note: str = "") -> None:
    log_path = mem_dir / "log.md"
    if not log_path.exists():
        _atomic_write(log_path, "# Project Wiki Evolution Log\n\n")
    line = "- `[%s]` **%s** `%s`%s\n" % (_now_iso(), action, slug, (" — " + note.replace("\n", " ").strip()) if note else "")
    with open(log_path, "a", encoding="utf-8") as f:
        f.write(line)


def get_index(root_dir: str) -> dict:
    with _lock_for(root_dir):
        key = _root_key(root_dir)
        cached = _MEM_CACHE.get(key)
        mem_dir = Path(root_dir) / MEMORY_DIR_NAME
        if cached and (mem_dir / "pages").is_dir() and _pages_signature(mem_dir / "pages") == cached.get("sig"):
            return {
                "root_dir": str(root_dir).replace("\\", "/"),
                "memory_dir": cached["mem_dir"],
                "gitignore_applied": cached["gi_applied"],
                "page_count": len(cached["meta_list"]),
                "pages": cached["meta_list"],
                "index_md": cached["index_md"],
            }
        mem_dir, gi_applied = ensure_memory_dir(root_dir)
        snap = _get_cached_snapshot_unlocked(root_dir, mem_dir, gi_applied=gi_applied, write_disk=False)
        return {
            "root_dir": str(root_dir).replace("\\", "/"),
            "memory_dir": snap["mem_dir"],
            "gitignore_applied": snap["gi_applied"],
            "page_count": len(snap["meta_list"]),
            "pages": snap["meta_list"],
            "index_md": snap["index_md"],
        }


def get_page(root_dir: str, slug: str) -> dict | None:
    s = normalize_slug(_validate_raw_slug(slug))
    if not s:
        return None
    with _lock_for(root_dir):
        mem_dir, gi_applied = ensure_memory_dir(root_dir)
        snap = _get_cached_snapshot_unlocked(root_dir, mem_dir, gi_applied=gi_applied, write_disk=False)
        target = snap["by_slug"].get(s)
        if not target:
            return None
        backlinks = [p["slug"] for p in snap["pages"] if s in (p.get("links") or []) and p["slug"] != s]
        out = dict(target)
        out["backlinks"] = backlinks
        return out


def upsert_page(root_dir: str, body: dict, action_note: str = "") -> dict:
    if not isinstance(body, dict):
        raise ValueError("page body must be an object")
    raw_slug = _validate_raw_slug(body.get("slug") or body.get("title") or "")
    slug = normalize_slug(raw_slug)
    if not slug or not SLUG_RE.match(slug):
        raise ValueError("invalid slug (must match ^[a-z0-9][a-z0-9_-]{0,63}$)")
    title = str(body.get("title") or slug).strip() or slug
    category = str(body.get("category") or "general").strip() or "general"
    summary = str(body.get("summary") or "").strip()
    tags = _norm_str_list(body.get("tags"))
    links = [normalize_slug(x) for x in _norm_str_list(body.get("links")) if normalize_slug(x) and normalize_slug(x) != slug]
    pinned = bool(body.get("pinned", False))
    source_tasks = _norm_str_list(body.get("source_tasks"))
    content = str(body.get("content") or "").strip()
    append_mode = bool(body.get("append", False))

    with _lock_for(root_dir):
        mem_dir, _ = ensure_memory_dir(root_dir)
        pfile = mem_dir / "pages" / (slug + ".md")
        created = not pfile.exists()
        if not created:
            old_meta, old_body = _parse_frontmatter(pfile.read_text(encoding="utf-8", errors="replace"))
            if append_mode and old_body.strip():
                content = (old_body.strip() + "\n\n" + content).strip() if content else old_body.strip()
            if not source_tasks:
                source_tasks = _norm_str_list(old_meta.get("source_tasks"))
            else:
                merged = _norm_str_list(old_meta.get("source_tasks"))
                for t in source_tasks:
                    if t not in merged:
                        merged.append(t)
                source_tasks = merged
            if "pinned" not in body:
                pinned = bool(old_meta.get("pinned", False))
            if not summary and old_meta.get("summary"):
                summary = str(old_meta.get("summary"))
            if not tags and old_meta.get("tags"):
                tags = _norm_str_list(old_meta.get("tags"))
        meta = {
            "slug": slug,
            "title": title,
            "category": category,
            "summary": summary,
            "tags": tags,
            "links": links,
            "pinned": pinned,
            "source_tasks": source_tasks,
            "updated_at": _now_iso(),
        }
        _atomic_write(pfile, _render_page_md(meta, content))
        _append_log_unlocked(mem_dir, "create" if created else "update", slug, action_note or title)
        _rebuild_index_and_cache_unlocked(mem_dir)
        page = get_page(root_dir, slug)
        return {"ok": True, "created": created, "page": page}


def delete_page(root_dir: str, slug: str) -> dict:
    s = normalize_slug(_validate_raw_slug(slug))
    if not s:
        raise ValueError("invalid slug")
    with _lock_for(root_dir):
        mem_dir, _ = ensure_memory_dir(root_dir)
        pfile = mem_dir / "pages" / (s + ".md")
        if not pfile.exists():
            return {"ok": False, "deleted": False, "slug": s}
        old_meta, _ = _parse_frontmatter(pfile.read_text(encoding="utf-8", errors="replace"))
        if old_meta.get("pinned") is True:
            return {"ok": False, "deleted": False, "slug": s, "pinned": True,
                    "error": "pinned page cannot be deleted: %s" % s}
        pfile.unlink()
        _append_log_unlocked(mem_dir, "delete", s, "deleted page")
        _rebuild_index_and_cache_unlocked(mem_dir)
        return {"ok": True, "deleted": True, "slug": s}


def search_pages(root_dir: str, query: str, limit: int = 8) -> list[dict]:
    q = str(query or "").strip()
    with _lock_for(root_dir):
        mem_dir, gi_applied = ensure_memory_dir(root_dir)
        snap = _get_cached_snapshot_unlocked(root_dir, mem_dir, gi_applied=gi_applied, write_disk=False)
        pages = snap["pages"]
        if not q:
            return snap["meta_list"][:limit]
        q_low = q.lower()
        q_toks = _tokenize(q_low)
        inv = snap["inverted"]
        cand_slugs = set()
        for tok in q_toks:
            for s in inv.get(tok) or ():
                cand_slugs.add(s)
        cands = [snap["by_slug"][s] for s in cand_slugs if s in snap["by_slug"]] if cand_slugs else pages
        scored = []
        for p in cands:
            score = 0
            if q_low in p["slug"]:
                score += 10
            if q_low in p["title"].lower():
                score += 8
            if q_low in p["summary"].lower():
                score += 5
            if any(q_low in t.lower() for t in p["tags"]):
                score += 6
            if q_low in p["content"].lower():
                score += 3
            for tok in q_toks:
                if p["slug"] in (inv.get(tok) or ()):
                    score += 1
            if score > 0:
                if p["pinned"]:
                    score += 2
                item = {k: v for k, v in p.items() if k != "content"}
                item["score"] = score
                scored.append((score, item))
        scored.sort(key=lambda x: (-x[0], x[1].get("updated_at") or ""))
        return [x[1] for x in scored[:max(1, int(limit or 8))]]


def read_log(root_dir: str, limit: int = 50) -> list[str]:
    with _lock_for(root_dir):
        mem_dir, _ = ensure_memory_dir(root_dir)
        log_path = mem_dir / "log.md"
        if not log_path.exists():
            return []
        lines = [ln.strip() for ln in log_path.read_text(encoding="utf-8", errors="replace").splitlines() if ln.strip().startswith("- ")]
        lim = max(1, min(500, int(limit or 50)))
        return lines[-lim:][::-1]


def lint_wiki(root_dir: str) -> dict:
    with _lock_for(root_dir):
        mem_dir, gi_applied = ensure_memory_dir(root_dir)
        snap = _get_cached_snapshot_unlocked(root_dir, mem_dir, gi_applied=gi_applied, write_disk=False)
        pages = snap["pages"]
        slugs = {p["slug"] for p in pages}
        inbound: dict[str, int] = {s: 0 for s in slugs}
        broken_links = []
        missing_summary = []
        for p in pages:
            if not p["summary"]:
                missing_summary.append(p["slug"])
            for lk in p.get("links") or []:
                if lk not in slugs:
                    broken_links.append({"from": p["slug"], "to": lk})
                else:
                    inbound[lk] = inbound.get(lk, 0) + 1
        orphan_pages = []
        if len(pages) > 1:
            for p in pages:
                if not p["pinned"] and inbound.get(p["slug"], 0) == 0 and not (p.get("links") or []):
                    orphan_pages.append(p["slug"])
        healthy = (not broken_links) and (not missing_summary)
        return {
            "ok": True,
            "healthy": healthy,
            "page_count": len(pages),
            "broken_links": broken_links,
            "orphan_pages": orphan_pages,
            "missing_summary": missing_summary,
        }


def _derive_slug_for_task(task: dict) -> tuple[str, str, str]:
    """Deterministically derive (slug, title, category) from an accepted task's locks or date."""
    locks = task.get("locks") or []
    for lk in locks:
        base = os.path.basename(str(lk).rstrip("/"))
        stem = os.path.splitext(base)[0] if "." in base else base
        s = normalize_slug("mod-" + stem)
        if s and SLUG_RE.match(s):
            return s, "模块记忆 · %s" % base, "module"
    ym = _dt.datetime.now().strftime("%Y%m")
    return "verified-log-%s" % ym, "已验收变更记录 · %s" % ym, "changelog"


def record_accepted_task(root_dir: str, task: dict, attempt: dict | None = None) -> dict | None:
    """Zero-token deterministic capture of an accepted (done) task into <root_dir>/.wb-memory/."""
    if not root_dir or not os.path.isdir(root_dir):
        return None
    tid = str(task.get("id") or "").strip()
    if not tid or task.get("status") != "done":
        return None
    res = (attempt or {}).get("result") if isinstance(attempt, dict) else None
    summary_raw = str((res or {}).get("summary") or "").strip()
    summary_clean = re.sub(r"\s+", " ", summary_raw)[:320]
    evidence = (res or {}).get("evidence") or []
    if isinstance(evidence, str):
        evidence = [evidence]
    evidence = [str(x).strip() for x in evidence if str(x).strip()][:8]
    locks = [str(x).strip() for x in (task.get("locks") or []) if str(x).strip()][:8]
    slug, default_title, category = _derive_slug_for_task(task)

    with _lock_for(root_dir):
        mem_dir, _ = ensure_memory_dir(root_dir)
        existing = get_page(root_dir, slug)
        if existing and tid in (existing.get("source_tasks") or []):
            return {"ok": True, "skipped": True, "slug": slug, "reason": "already_recorded"}
        block_lines = [
            "### %s · %s" % (tid, str(task.get("title") or "").strip()),
            "- 记录时间：%s | 执行者：%s" % (_now_iso(), str(task.get("assignee") or "?")),
        ]
        if locks:
            block_lines.append("- 涉及路径：`%s`" % "`, `".join(locks))
        if evidence:
            block_lines.append("- 验证产物：`%s`" % "`, `".join(evidence))
        if summary_clean:
            block_lines.append("- 已验收摘要：%s" % summary_clean)
        block = "\n".join(block_lines)
        page_summary = (existing.get("summary") if existing else "") or (
            "记录 %s 相关的已验收任务变更与产物结论。" % (default_title.replace("模块记忆 · ", ""))
        )
        return upsert_page(
            root_dir,
            {
                "slug": slug,
                "title": (existing.get("title") if existing else default_title),
                "category": (existing.get("category") if existing else category),
                "summary": page_summary,
                "tags": (existing.get("tags") if existing else [category, "auto-verified"]),
                "links": (existing.get("links") if existing else []),
                "pinned": bool(existing.get("pinned", False)) if existing else False,
                "source_tasks": [tid],
                "content": block,
                "append": True,
            },
            action_note="auto-capture %s" % tid,
        )


def build_dispatch_index_snippet(root_dir: str, max_chars: int = 600) -> dict | None:
    """Build lightweight index.md catalog (<= max_chars, pinned first) + .wb-memory/ path for dispatch."""
    if not root_dir or not os.path.isdir(root_dir):
        return None
    mem_dir = Path(root_dir) / MEMORY_DIR_NAME
    if not (mem_dir / "pages").is_dir():
        return None
    with _lock_for(root_dir):
        snap = _get_cached_snapshot_unlocked(root_dir, mem_dir, gi_applied=False, write_disk=False)
        pages = snap["pages"]
        if not pages:
            return None
        lines = []
        used = 0
        cap = max(120, int(max_chars or 600))
        omitted = 0
        for p in pages:
            pin = "[置顶] " if p["pinned"] else ""
            sm = (p["summary"] or "")[:72]
            line = "- %s%s (%s)%s" % (pin, p["slug"], p["title"], (": " + sm) if sm else "")
            if used + len(line) + 1 > cap - 24:
                omitted += 1
                continue
            lines.append(line)
            used += len(line) + 1
        if omitted:
            lines.append("…（另有 %d 条见 index.md）" % omitted)
        return {
            "memory_dir": str(mem_dir).replace("\\", "/"),
            "page_count": len(pages),
            "index_text": "\n".join(lines)[:cap],
        }


def build_commander_memory_snippet(
    root_dir: str,
    max_pinned_chars: int = 1800,
    max_index_chars: int = 800,
) -> dict | None:
    """Build Commander-facing project memory context (pinned redline full text + lightweight catalog)."""
    if not root_dir or not os.path.isdir(root_dir):
        return None
    mem_dir = Path(root_dir) / MEMORY_DIR_NAME
    if not (mem_dir / "pages").is_dir():
        return None
    with _lock_for(root_dir):
        snap = _get_cached_snapshot_unlocked(root_dir, mem_dir, gi_applied=False, write_disk=False)
        pages = snap["pages"]
        if not pages:
            return None
        idx_lines = []
        idx_used = 0
        idx_cap = max(160, int(max_index_chars or 800))
        omitted = 0
        for p in pages:
            pin = "[置顶] " if p["pinned"] else ""
            sm = (p["summary"] or "")[:90]
            line = "- %s%s (%s)%s" % (pin, p["slug"], p["title"], (": " + sm) if sm else "")
            if idx_used + len(line) + 1 > idx_cap - 24:
                omitted += 1
                continue
            idx_lines.append(line)
            idx_used += len(line) + 1
        if omitted:
            idx_lines.append("…（另有 %d 条见 index.md）" % omitted)

        pinned_pages = []
        pin_used = 0
        pin_cap = max(200, int(max_pinned_chars or 1800))
        for p in pages:
            if not p.get("pinned"):
                continue
            body = str(p.get("content") or "").strip()
            if not body:
                continue
            remain = pin_cap - pin_used
            if remain <= 40:
                break
            if len(body) > remain:
                body = body[: max(20, remain - 16)].rstrip() + "\n…（已截断，全文见词条文件）"
            pinned_pages.append({
                "slug": p["slug"],
                "title": p["title"],
                "content": body,
            })
            pin_used += len(body)

        return {
            "memory_dir": str(mem_dir).replace("\\", "/"),
            "page_count": len(pages),
            "index_text": "\n".join(idx_lines)[:idx_cap],
            "pinned_pages": pinned_pages,
        }


def build_compile_prompt(root_dir: str) -> str:
    """Build a strict JSON prompt for the active Coordinator to deduplicate and refine Wiki pages."""
    with _lock_for(root_dir):
        mem_dir, _ = ensure_memory_dir(root_dir)
        pages = _read_all_pages_unlocked(mem_dir)
        payload = [
            {
                "slug": p["slug"], "title": p["title"], "category": p["category"],
                "summary": p["summary"], "tags": p["tags"], "links": p["links"],
                "pinned": p["pinned"], "source_tasks": p["source_tasks"],
                "content": p["content"][:1800],
            }
            for p in pages[:25]
        ]
        return (
            "你是项目共享 LLM Wiki（.wb-memory）的整理编译员。请对下方已有词条做去重、合并碎片、提炼项目红线与双向链接，只输出一个 JSON 对象，不要输出解释文字。\n"
            "字段：\n"
            "- pages: 数组，每项 {slug, title, category, summary, tags: [], links: [], pinned: bool, content: markdown}\n"
            "- delete_slugs: 可选字符串数组，已合并淘汰的旧 slug（不得删除 pinned=true 的词条）\n"
            "- notes: 简短整理说明（<=150字）\n\n"
            "当前词条：\n" + json.dumps(payload, ensure_ascii=False)
        )


def apply_compiled_updates(root_dir: str, compiled: dict) -> dict:
    """Apply validated Coordinator compile output atomically."""
    if not isinstance(compiled, dict):
        raise ValueError("compiled output must be an object")
    pages_in = compiled.get("pages")
    if not isinstance(pages_in, list):
        raise ValueError("compiled.pages must be a list")
    del_slugs = _norm_str_list(compiled.get("delete_slugs"))
    notes = str(compiled.get("notes") or "coordinator compile").strip()
    updated = []
    deleted = []
    with _lock_for(root_dir):
        mem_dir, _ = ensure_memory_dir(root_dir)
        existing_map = {p["slug"]: p for p in _read_all_pages_unlocked(mem_dir)}
        for item in pages_in:
            if not isinstance(item, dict):
                continue
            slug = normalize_slug(item.get("slug") or item.get("title") or "")
            if not slug or not SLUG_RE.match(slug):
                continue
            old = existing_map.get(slug) or {}
            res = upsert_page(
                root_dir,
                {
                    "slug": slug,
                    "title": str(item.get("title") or old.get("title") or slug).strip(),
                    "category": str(item.get("category") or old.get("category") or "general").strip(),
                    "summary": str(item.get("summary") or old.get("summary") or "").strip(),
                    "tags": _norm_str_list(item.get("tags") if "tags" in item else old.get("tags")),
                    "links": _norm_str_list(item.get("links") if "links" in item else old.get("links")),
                    "pinned": bool(item.get("pinned", old.get("pinned", False))),
                    "source_tasks": _norm_str_list(old.get("source_tasks")),
                    "content": str(item.get("content") or old.get("content") or "").strip(),
                    "append": False,
                },
                action_note="compile: " + notes[:80],
            )
            updated.append(res["page"]["slug"])
        for ds in del_slugs:
            s = normalize_slug(ds)
            if not s or s in updated:
                continue
            old = existing_map.get(s)
            if old and old.get("pinned"):
                continue
            dres = delete_page(root_dir, s)
            if dres.get("deleted"):
                deleted.append(s)
        _append_log_unlocked(mem_dir, "compile", "*", "%s (updated=%d, deleted=%d)" % (notes, len(updated), len(deleted)))
        idx = get_index(root_dir)
        return {"ok": True, "updated": updated, "deleted": deleted, "notes": notes, "index": idx}
