// workbuddy_cdp.mjs —— 多agent协作工作台 · Agent-1 (WorkBuddy)（WorkBuddy CDP 9223）只读探活/游标/轮询助手
//
// 用途（阶段 D · NiziAdapter 使用）：
//   probe   只读探活：主对话框编辑框/发送键/生成态 + 会话 root + 最大 data-index
//   state   只读取游标：root + maxIndex + 末条消息文本哈希
//   poll    按游标 + 锚标记找本轮回执：用户消息（含锚）之后的助手消息正文
//   select  派送前自动核对并点击切换目标会话（若已在目标会话则不点击）
//
// 纪律：
//   - probe/state/poll 严格只读 DOM；select 仅在需要切换会话时点击左侧目标会话卡片，绝不发消息/键入；
//   - 发送一律走 WorkBuddy 桥 wb_mcp_server.py -> wb_cdp_drive.mjs（钉版不改）；
//   - 目标定位时过滤 windowKind/windowAppId=office 预览页（以及其它非 main 独立窗口），精准命中主对话框。
//
// 用法：
//   node workbuddy_cdp.mjs probe|state|poll|select --cdp http://127.0.0.1:9223 [--cursor C] [--marker M] [--anchor A] [--title T] [--root R]
// 输出：stdout 单行 JSON {ok, ...}
import { createHash } from "node:crypto";

function parseArgs(argv) {
  const out = { cmd: "", cdp: "http://127.0.0.1:9223", cursor: "", marker: "", anchor: "", taskId: "", title: "", root: "", timeout: 5000 };
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--cdp") out.cdp = argv[++i] || out.cdp;
    else if (a === "--cursor") out.cursor = argv[++i] || "";
    else if (a === "--marker") out.marker = argv[++i] || "";
    else if (a === "--anchor") out.anchor = argv[++i] || "";
    else if (a === "--task-id") out.taskId = argv[++i] || "";
    else if (a === "--title") out.title = argv[++i] || "";
    else if (a === "--root") out.root = argv[++i] || "";
    else if (a === "--timeout") out.timeout = Math.max(500, parseInt(argv[++i] || "5000", 10) || 5000);
    else if (!a.startsWith("--") && !out.cmd) out.cmd = a;
  }
  return out;
}

function urlKind(t) {
  try {
    const u = new URL(t.url || "");
    return (u.searchParams.get("windowKind") || u.searchParams.get("windowAppId") || "").toLowerCase();
  } catch {
    return "";
  }
}

export function isOfficePreviewTarget(t) {
  if (String(t.windowKind || "").toLowerCase() === "office") return true;
  if (String(t.windowAppId || "").toLowerCase() === "office") return true;
  return urlKind(t) === "office";
}

export function isMainWorkbuddyTarget(t) {
  if (!t || t.type !== "page") return false;
  const url = String(t.url || "");
  if (url.toLowerCase().startsWith("data:")) return false;
  const hay = String(t.title || "") + " " + url;
  if (!/WorkBuddy|renderer\/index/i.test(hay)) return false;
  if (isOfficePreviewTarget(t)) return false;
  const wk = String(t.windowKind || "").toLowerCase();
  if (wk && wk !== "main") return false;
  const k = urlKind(t);
  if (k && k !== "main") return false;
  return true;
}

async function connect(cdp) {
  let targets;
  try {
    targets = await (await fetch(cdp + "/json/list", { signal: AbortSignal.timeout(5000) })).json();
  } catch (e) {
    throw new Error(`CDP unreachable ${cdp}: ${e.message}`);
  }
  const pages = (Array.isArray(targets) ? targets : []).filter((t) => t && t.type === "page");
  const main = pages.find(isMainWorkbuddyTarget);
  if (!main) {
    const office = pages.filter(isOfficePreviewTarget).length;
    throw new Error(`no main WorkBuddy page target (pages=${pages.length}, office_preview_filtered=${office})`);
  }
  const ws = new WebSocket(main.webSocketDebuggerUrl);
  const pending = new Map();
  let seq = 0;
  let closedErr = null;
  const rejectAllPending = (err) => {
    const e = err instanceof Error ? err : new Error(String(err || "cdp-ws-closed"));
    if (!closedErr) closedErr = e;
    for (const p of pending.values()) {
      try { p.reject(e); } catch { /* noop */ }
    }
    pending.clear();
  };
  ws.addEventListener("message", (ev) => {
    let m;
    try { m = JSON.parse(ev.data); } catch { return; }
    if (m.id && pending.has(m.id)) {
      const p = pending.get(m.id);
      pending.delete(m.id);
      m.error ? p.reject(new Error(JSON.stringify(m.error))) : p.resolve(m.result);
    }
  });
  // 持久绑定 close/error：连接建立后持续有效，断连立即 reject 全部在途请求，杜绝静默退出
  ws.addEventListener("close", (ev) => {
    const why = `code=${ev && ev.code != null ? ev.code : "?"}${ev && ev.reason ? " reason=" + ev.reason : ""}`;
    rejectAllPending(new Error(`cdp-ws-closed: ${why}`));
  });
  ws.addEventListener("error", (ev) => {
    const detail = (ev && (ev.message || (ev.error && ev.error.message))) || "websocket error";
    rejectAllPending(new Error(`cdp-ws-closed: ${detail}`));
  });
  await new Promise((res, rej) => {
    ws.addEventListener("open", res, { once: true });
    ws.addEventListener("error", () => rej(new Error("CDP WebSocket connect failed")), { once: true });
  });
  const send = (method, params = {}) => {
    if (closedErr) return Promise.reject(closedErr);
    if (ws.readyState !== 1) return Promise.reject(new Error(`cdp-ws-closed: readyState=${ws.readyState}`));
    return new Promise((res, rej) => {
      const id = ++seq;
      pending.set(id, { resolve: res, reject: rej });
      try {
        ws.send(JSON.stringify({ id, method, params }));
      } catch (e) {
        pending.delete(id);
        rej(e instanceof Error ? e : new Error(String(e)));
      }
    });
  };
  const evalJs = async (expr) => {
    const r = await send("Runtime.evaluate", { expression: expr, returnByValue: true, awaitPromise: true });
    if (r.exceptionDetails) throw new Error("page eval error: " + String(r.exceptionDetails.exception?.description || "").slice(0, 200));
    return r.result?.value;
  };
  const close = () => { try { ws.close(); } catch { /* noop */ } };
  return { send, evalJs, close, main };
}

const PROBE_JS = `(() => {
  const vis = (e) => !!(e.offsetWidth || e.offsetHeight);
  const H = window.innerHeight;
  const eds = [...document.querySelectorAll('[contenteditable="true"], textarea, [role="textbox"]')]
    .filter(vis).map((e) => {
      const r = e.getBoundingClientRect(), cls = (e.className || "").toString();
      return { el: e, x: r.x + r.width / 2, y: r.y + r.height / 2,
               w: Math.round(r.width), h: Math.round(r.height),
               area: Math.round(r.width * r.height), cls, bottom: r.y > H * 0.45 };
    });
  const ed = eds.filter((c) => /_editable_|composer/i.test(c.cls) && c.bottom).sort((a, b) => a.area - b.area)[0]
          || eds.filter((c) => c.bottom).sort((a, b) => a.area - b.area)[0]
          || eds.sort((a, b) => a.area - b.area)[0] || null;
  const btnEl = [...document.querySelectorAll('button, [role="button"]')]
    .find((b) => b.classList && b.classList.contains('cr-send-button')) || null;
  let btn = null;
  if (btnEl) {
    const r = btnEl.getBoundingClientRect();
    const al = btnEl.getAttribute("aria-label") || btnEl.getAttribute("title") || "";
    btn = { x: r.x + r.width / 2, y: r.y + r.height / 2, w: Math.round(r.width), h: Math.round(r.height),
            disabled: btnEl.disabled === true, aria: al,
            isStop: /停止/.test(al) || /--sending|--stop/.test((btnEl.className || "").toString()) };
  }
  const edText = ed ? (ed.el.innerText || "") : "";
  const isPlaceholder = edText.indexOf("今天帮你做些什么") >= 0;
  const realLen = (isPlaceholder ? edText.split("今天帮你做些什么")[0] : edText)
                    .replace(/[\\uFEFF\\u200B]/g, "").trim().length;
  const stopBtn = [...document.querySelectorAll('button,[role="button"]')].some((x) => {
    const r = x.getBoundingClientRect();
    return r.width > 0 && r.height > 0 && /^停止$/.test((x.getAttribute("aria-label") || "").trim());
  });
  const processing = [...document.querySelectorAll('.cr-agent__processing-status')].some((e) => vis(e));
  const sending = btn ? btn.isStop === true : false;
  const docEl = document.querySelector('.cr-document');
  const root = docEl ? (docEl.getAttribute('data-root-id') || '') : '';
  const items = [...document.querySelectorAll('.cr-document__virtual-item')];
  let maxIndex = -1;
  for (const it of items) {
    const n = parseInt(it.getAttribute('data-index') || '-1', 10);
    if (!isNaN(n) && n > maxIndex) maxIndex = n;
  }
  return {
    root, maxIndex, count: items.length,
    busy: !!(sending || stopBtn || processing),
    generating: { btnSending: sending, stopBtn, processing },
    editor: ed ? { realLen, len: edText.length, placeholderOnly: isPlaceholder && realLen === 0 } : null,
    sendBtn: btn,
    focus: document.hasFocus()
  };
})()`;

const ITEMS_JS = `(() => {
  const docEl = document.querySelector('.cr-document');
  const root = docEl ? (docEl.getAttribute('data-root-id') || '') : '';
  const items = [...document.querySelectorAll('.cr-document__virtual-item')].map((it) => {
    const idx = parseInt(it.getAttribute('data-index') || '-1', 10);
    const selfEl = it.querySelector('.cr-self-message');
    if (selfEl) {
      return { idx, role: 'user', text: (selfEl.innerText || '').trim() };
    }
    const body = it.querySelector('.cr-agent__body-row') || it.querySelector('.cr-agent__body')
              || it.querySelector('.cr-agent') || it;
    return { idx, role: 'agent', text: (body.innerText || '').trim() };
  }).filter((x) => !isNaN(x.idx) && x.idx >= 0).sort((a, b) => a.idx - b.idx);
  return { root, items };
})()`;

function parseCursor(cursor) {
  // wbdom|<root>|<maxIndex>|<lastHash>
  const s = String(cursor || "");
  const m = /^wbdom\|([^|]*)\|(-?\d+)\|(.*)$/.exec(s);
  if (!m) return { root: null, idx: -1, hash: "" };
  return { root: m[1], idx: parseInt(m[2], 10), hash: m[3] };
}

const CURRENT_DIALOG_JS = `(() => {
  const titleEl = document.querySelector('.workbuddy-topbar-title');
  const title = titleEl ? (titleEl.textContent || '').trim() : '';
  const docEl = document.querySelector('.cr-document');
  const root = docEl ? (docEl.getAttribute('data-root-id') || '') : '';
  const vis = (e) => !!(e.offsetWidth || e.offsetHeight);
  const hasEditor = [...document.querySelectorAll('[contenteditable="true"], textarea, [role="textbox"]')].some(vis);
  const processing = [...document.querySelectorAll('.cr-agent__processing-status')].some(vis);
  const btnEl = [...document.querySelectorAll('button, [role="button"]')].find((b) => b.classList && b.classList.contains('cr-send-button'));
  const al = btnEl ? (btnEl.getAttribute('aria-label') || btnEl.getAttribute('title') || '') : '';
  const btnStop = btnEl ? (/停止/.test(al) || /--sending|--stop/.test((btnEl.className || '').toString())) : false;
  const stopBtn = [...document.querySelectorAll('button,[role="button"]')].some((x) => {
    const r = x.getBoundingClientRect();
    return r.width > 0 && r.height > 0 && /^停止$/.test((x.getAttribute('aria-label') || '').trim());
  });
  return { title, root, hasEditor, busy: !!(processing || btnStop || stopBtn) };
})()`;

function sleep(ms) {
  return new Promise((r) => setTimeout(r, ms));
}

function isDialogMatched(cur, wantTitle, wantRoot) {
  if (!cur) return false;
  if (wantRoot && cur.root && cur.root === wantRoot) return true;
  if (wantTitle && cur.title && cur.title === wantTitle) return true;
  return false;
}

function makeFindSidebarItemJs(wantTitle) {
  return `(() => {
    const want = ${JSON.stringify(String(wantTitle || "").trim())};
    const cards = [...document.querySelectorAll('.conversation-item .cb-agent-card')];
    const items = cards.length ? cards : [...document.querySelectorAll('.conversation-item')];
    const list = [];
    for (const el of items) {
      const tEl = el.querySelector('span[class*="_titleStatic_"], span[class*="_title_"]');
      const title = (tEl ? tEl.textContent : el.textContent || '').trim();
      const r = el.getBoundingClientRect();
      list.push({ el, title, r });
    }
    let hit = list.find((x) => x.title === want) || list.find((x) => want && x.title.includes(want));
    if (!hit) {
      return { found: false, visibleTitles: list.slice(0, 20).map((x) => x.title) };
    }
    if (hit.r.width <= 0 || hit.r.height <= 0 || hit.r.top < 0 || hit.r.bottom > window.innerHeight) {
      hit.el.scrollIntoView({ block: 'center', behavior: 'instant' });
    }
    const r2 = hit.el.getBoundingClientRect();
    return {
      found: r2.width > 0 && r2.height > 0,
      title: hit.title,
      x: Math.round(r2.x + r2.width / 2),
      y: Math.round(r2.y + r2.height / 2),
      w: Math.round(r2.width),
      h: Math.round(r2.height),
      visibleTitles: list.slice(0, 20).map((x) => x.title)
    };
  })()`;
}

async function main() {
  const args = parseArgs(process.argv.slice(2));
  if (!args.cmd) {
    process.stdout.write(JSON.stringify({ ok: false, error: "usage: probe|state|poll|select" }) + "\n");
    return;
  }
  let c;
  try {
    c = await connect(args.cdp);
  } catch (e) {
    process.stdout.write(JSON.stringify({ ok: false, error: e.message }) + "\n");
    process.exitCode = 2;
    return;
  }
  try {
    const target = { id: c.main.id, title: c.main.title };
    if (args.cmd === "probe") {
      const st = await c.evalJs(PROBE_JS);
      process.stdout.write(JSON.stringify({ ok: true, target, ...st }) + "\n");
      return;
    }
    if (args.cmd === "select") {
      const wantTitle = String(args.title || "").trim();
      const wantRoot = String(args.root || "").trim();
      if (!wantTitle && !wantRoot) {
        process.stdout.write(JSON.stringify({ ok: false, error: "select requires --title or --root", target }) + "\n");
        return;
      }
      const cur = await c.evalJs(CURRENT_DIALOG_JS);
      if (isDialogMatched(cur, wantTitle, wantRoot) && cur.hasEditor) {
        process.stdout.write(JSON.stringify({
          ok: true, status: "already_selected",
          title: cur.title, root: cur.root, busy: !!cur.busy, target
        }) + "\n");
        return;
      }
      if (!wantTitle) {
        process.stdout.write(JSON.stringify({
          ok: false, status: "not_found",
          error: "current root mismatch and no --title provided to click sidebar item",
          currentTitle: cur?.title || "", currentRoot: cur?.root || "", target
        }) + "\n");
        return;
      }
      const match = await c.evalJs(makeFindSidebarItemJs(wantTitle));
      if (!match || !match.found) {
        process.stdout.write(JSON.stringify({
          ok: false, status: "not_found",
          error: `sidebar conversation not found: ${wantTitle}`,
          wantTitle, wantRoot,
          currentTitle: cur?.title || "", currentRoot: cur?.root || "",
          visibleTitles: match?.visibleTitles || [], target
        }) + "\n");
        return;
      }
      await sleep(80);
      await c.send("Input.dispatchMouseEvent", { type: "mouseMoved", x: match.x, y: match.y, button: "none", clickCount: 0 });
      await c.send("Input.dispatchMouseEvent", { type: "mousePressed", x: match.x, y: match.y, button: "left", clickCount: 1 });
      await c.send("Input.dispatchMouseEvent", { type: "mouseReleased", x: match.x, y: match.y, button: "left", clickCount: 1 });
      const deadline = Date.now() + args.timeout;
      let after = cur;
      while (Date.now() < deadline) {
        await sleep(150);
        after = await c.evalJs(CURRENT_DIALOG_JS);
        if (isDialogMatched(after, wantTitle, wantRoot) && after.hasEditor) {
          await sleep(150);
          after = await c.evalJs(CURRENT_DIALOG_JS);
          process.stdout.write(JSON.stringify({
            ok: true, status: "selected",
            title: after.title, root: after.root, busy: !!after.busy,
            clicked: { x: match.x, y: match.y, title: match.title }, target
          }) + "\n");
          return;
        }
      }
      process.stdout.write(JSON.stringify({
        ok: false, status: "switch_timeout",
        error: `clicked sidebar item "${match.title}" but dialog did not switch within ${args.timeout}ms`,
        wantTitle, wantRoot,
        currentTitle: after?.title || "", currentRoot: after?.root || "", target
      }) + "\n");
      return;
    }
    const it = await c.evalJs(ITEMS_JS);
    const items = it.items || [];
    const last = items.length ? items[items.length - 1] : null;
    const lastHash = last ? createHash("sha1").update(String(last.idx) + "|" + last.role + "|" + last.text).digest("hex").slice(0, 12) : "";
    const maxIndex = items.length ? items[items.length - 1].idx : -1;
    if (args.cmd === "state") {
      process.stdout.write(JSON.stringify({ ok: true, target, root: it.root || "", maxIndex, count: items.length, lastHash }) + "\n");
      return;
    }
    if (args.cmd === "poll") {
      const cur = parseCursor(args.cursor);
      const root = it.root || "";
      if (cur.root !== null && cur.root && root && cur.root !== root) {
        process.stdout.write(JSON.stringify({ ok: true, state: "error", detail: "session_changed (root " + cur.root + " -> " + root + ")", target }) + "\n");
        return;
      }
      const tidMatch = /\b(T-\d{8}-\d+)\b/.exec(String(args.marker || "") + " " + String(args.taskId || ""));
      const taskTok = (args.taskId && String(args.taskId).trim()) || (tidMatch ? tidMatch[1] : "");
      const markers = [args.marker, args.anchor, taskTok].filter((x, i, a) => x && String(x).trim() && a.indexOf(x) === i);
      const extractReply = (itemList, isBusyNow) => {
        // Tier 1: 用户派活气泡仍在 DOM 中（idx > cur.idx 且含 marker/anchor/taskId）
        const uItem = itemList.find((x) => x.idx > cur.idx && x.role === "user" && markers.some((mk) => x.text.includes(mk)));
        if (uItem) {
          const nextUser = itemList.find((x) => x.idx > uItem.idx && x.role === "user");
          const upperIdx = nextUser ? nextUser.idx : Infinity;
          const agents = itemList.filter((x) => x.idx > uItem.idx && x.idx < upperIdx && x.role === "agent" && x.text);
          if (!agents.length) {
            return { found: false, detail: "no_agent_reply_yet", userIdx: uItem.idx, agentIdx: -1, text: "", matchedBy: null };
          }
          const merged = agents.map((a) => a.text).join("\n\n").trim();
          const mb = args.marker && uItem.text.includes(args.marker) ? "dispatch_marker" : (args.anchor && uItem.text.includes(args.anchor) ? "anchor" : "task_id");
          return { found: true, userIdx: uItem.idx, agentIdx: agents[agents.length - 1].idx, text: merged, matchedBy: mb };
        }
        // Tier 2: 用户气泡已被虚拟列表卸载，但助手回复正文包含 marker/anchor/taskId
        const fallbackAgent = [...itemList].reverse().find((x) => x.idx > cur.idx && x.role === "agent" && markers.some((mk) => x.text.includes(mk)));
        if (fallbackAgent) {
          const prevUser = [...itemList].reverse().find((x) => x.idx < fallbackAgent.idx && x.role === "user");
          const nextUser = itemList.find((x) => x.idx > fallbackAgent.idx && x.role === "user");
          const lo = Math.max(cur.idx, prevUser ? prevUser.idx : -1);
          const hi = nextUser ? nextUser.idx : Infinity;
          const turnAgents = itemList.filter((x) => x.idx > lo && x.idx < hi && x.role === "agent" && x.text);
          const merged = (turnAgents.length ? turnAgents : [fallbackAgent]).map((a) => a.text).join("\n\n").trim();
          return { found: true, userIdx: prevUser ? prevUser.idx : -1, agentIdx: (turnAgents.length ? turnAgents[turnAgents.length - 1].idx : fallbackAgent.idx), text: merged, matchedBy: "agent_marker_fallback" };
        }
        // Tier 3: 虚拟滚动已彻底卸载用户气泡且回复未重复锚/任务号，只要 idx > cur.idx、内容哈希变化且页面已空闲，兜底采集尾部连续助手气泡防死锁
        if (!isBusyNow) {
          const afterCur = itemList.filter((x) => x.idx > cur.idx && x.text);
          const lastItem = afterCur.length ? afterCur[afterCur.length - 1] : null;
          if (lastItem && lastItem.role === "agent") {
            const curLastHash = createHash("sha1").update(String(lastItem.idx) + "|" + lastItem.role + "|" + lastItem.text).digest("hex").slice(0, 12);
            if (!cur.hash || curLastHash !== cur.hash) {
              const lastUser = [...afterCur].reverse().find((x) => x.role === "user");
              const lo = Math.max(cur.idx, lastUser ? lastUser.idx : -1);
              const tailAgents = afterCur.filter((x) => x.idx > lo && x.role === "agent" && x.text);
              if (tailAgents.length) {
                return {
                  found: true,
                  userIdx: lastUser ? lastUser.idx : -1,
                  agentIdx: tailAgents[tailAgents.length - 1].idx,
                  text: tailAgents.map((a) => a.text).join("\n\n").trim(),
                  matchedBy: "virtual_scroll_index_fallback"
                };
              }
            }
          }
        }
        return { found: false, detail: "marker_not_found", userIdx: -1, agentIdx: -1, text: "", matchedBy: null };
      };

      const probe = await c.evalJs(PROBE_JS);
      const busy = !!(probe && probe.busy);
      const first = extractReply(items, busy);
      if (!first.found) {
        process.stdout.write(JSON.stringify({ ok: true, state: "running", detail: busy ? "generating" : first.detail, root, user_idx: first.userIdx, maxIndex, target }) + "\n");
        return;
      }
      if (busy) {
        process.stdout.write(JSON.stringify({ ok: true, state: "running", detail: "generating", root,
          user_idx: first.userIdx, agent_idx: first.agentIdx, raw_reply: first.text, target }) + "\n");
        return;
      }
      // 双拍稳定性防抖（间隔 600ms）：防止工具调用间隙短暂 busy=false 提前截断回复
      await sleep(600);
      const probe2 = await c.evalJs(PROBE_JS);
      const it2 = await c.evalJs(ITEMS_JS);
      const second = extractReply((it2 && it2.items) || [], !!(probe2 && probe2.busy));
      if ((probe2 && probe2.busy) || !second.found || second.text !== first.text) {
        process.stdout.write(JSON.stringify({ ok: true, state: "running", detail: (probe2 && probe2.busy) ? "generating" : "stabilizing", root,
          user_idx: second.userIdx >= 0 ? second.userIdx : first.userIdx,
          agent_idx: second.agentIdx >= 0 ? second.agentIdx : first.agentIdx,
          raw_reply: second.text || first.text, target }) + "\n");
        return;
      }
      process.stdout.write(JSON.stringify({ ok: true, state: "done", root,
        user_idx: second.userIdx, agent_idx: second.agentIdx, raw_reply: second.text,
        matched_by: second.matchedBy, finished_at: new Date().toISOString(), target }) + "\n");
      return;
    }
    process.stdout.write(JSON.stringify({ ok: false, error: "unknown cmd: " + args.cmd }) + "\n");
    process.exitCode = 2;
  } catch (e) {
    process.stdout.write(JSON.stringify({ ok: false, error: e.message }) + "\n");
    process.exitCode = 2;
  } finally {
    c.close();
  }
}

main().catch((e) => {
  process.stdout.write(JSON.stringify({ ok: false, error: e && e.message ? e.message : String(e) }) + "\n");
  process.exitCode = 2;
});
