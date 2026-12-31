// wb_generic_cdp.mjs —— 多agent协作工作台 · 通用 CDP 驱动引擎（Profile 配置驱动 + 元素探测）
//
// 目标：一套驱动适配任意带 CDP 调试口的 AI 客户端；页面结构差异全部由 --profile JSON 描述，
//       不改钉版 wb_cdp_drive.mjs，也不为每个客户端单独写一份驱动。
//
// 子命令：
//   probe             只读探活：主页面 + 输入框/发送键/停止键/生成态 + 会话标题 + 消息计数
//   state             只读取游标：msg 计数 + 末条回复指纹，输出 cursor 串
//   send  <文件>        trusted 键入正文并点发送键（busy 一律拒发，不点停止、不打断）
//   poll --cursor C    轮询游标之后本轮新回复（stable_polls 连续稳定才判 done）
//   inspect           只读扫描目标页面可见输入框/按钮/消息容器，输出候选选择器草案
//
// Profile JSON（--profile <文件或内联JSON>）：
//   {
//     "target_include": ["WorkBuddy", "renderer/index"],   // 页面 title/url 命中任一（子串，大小写不敏感）
//     "target_exclude": ["windowKind=office", "data:"],    // 命中任一即排除
//     "editor":      ["[contenteditable=true]", "textarea"],// 多候选，按顺序取第一个可见命中
//     "send_btn":    ["button[aria-label*=Send]", "#send"],
//     "stop_btn":    ["button[aria-label*=Stop]", "[data-testid=chat-composer-stop]"],
//     "busy":        [".processing-status", "[data-testid=generating]"],
//     "user_msg":    ["[data-testid=user-message]"],
//     "agent_msg":   ["[data-testid=agent-response]"],
//     "session_title": [".topbar-title"],
//     "sidebar_item": [".conversation-item"],
//     "quirks": {
//       "newline_mode": "collapse",     // collapse(压成 | ) | shift_enter(逐字+Shift+Enter)
//       "input_mode": "type",           // type(逐字 trusted keyDown) | insertText(整段 Input.insertText)
//       "offload_threshold": 1200,      // 正文超过阈值时由适配器层落盘，这里仅回显提示
//       "stable_polls": 2,              // poll 连续 N 次相同文本才判 done
//       "target_title": ""              // 可选：限定会话标题（含该子串）
//     }
//   }
//
// 纪律：
//   - probe/state/poll/inspect 严格只读 DOM；send 只用 trusted CDP 鼠标/键盘事件；
//   - 生成中（stop 可见或 busy 命中）一律拒发；
//   - 连不上只报错，绝不强杀/重启客户端；
//   - stdout 单行 JSON {ok, ...}，退出码 0 ok/done/sent · 2 error · 4 timeout · 6 busy。
import { readFileSync, existsSync } from "node:fs";
import { createHash } from "node:crypto";

const DEFAULT_CDP = "http://127.0.0.1:9223";
const argv = process.argv.slice(2);
const args = {
  cmd: "", cdp: process.env.WB_GENERIC_CDP || DEFAULT_CDP, profile: "",
  cursor: "", marker: "", anchor: "", wait: 0, pos: [],
};
{
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--cdp") args.cdp = argv[++i] || args.cdp;
    else if (a === "--profile") args.profile = argv[++i] || "";
    else if (a === "--cursor") args.cursor = argv[++i] || "";
    else if (a === "--marker") args.marker = argv[++i] || "";
    else if (a === "--anchor") args.anchor = argv[++i] || "";
    else if (a === "--wait") args.wait = parseInt(argv[++i] || "0", 10) || 0;
    else if (a.startsWith("--")) { /* ignore unknown */ }
    else if (!args.cmd) args.cmd = a;
    else args.pos.push(a);
  }
}
args.cdp = String(args.cdp).replace(/\/+$/, "");

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const emit = (obj, code = 0) => { process.stdout.write(JSON.stringify(obj) + "\n"); process.exitCode = code; };
const hashOf = (s) => createHash("sha256").update(String(s || ""), "utf8").digest("hex").slice(0, 12);
const vis = "e => !!(e && (e.offsetWidth || e.offsetHeight || e.getClientRects().length))";

function loadProfile(raw) {
  if (!raw) return {};
  let txt = raw;
  if (!raw.trim().startsWith("{")) {
    if (!existsSync(raw)) throw new Error(`profile file not found: ${raw}`);
    txt = readFileSync(raw, "utf8");
  }
  const p = JSON.parse(txt);
  if (!p || typeof p !== "object" || Array.isArray(p)) throw new Error("profile must be a JSON object");
  return p;
}
const arr = (v) => (Array.isArray(v) ? v.filter((x) => typeof x === "string" && x.trim()) : []);
const quirks = (p) => Object.assign(
  { newline_mode: "collapse", input_mode: "type", offload_threshold: 1200, stable_polls: 2, target_title: "" },
  (p && p.quirks) || {}
);

function targetMatch(t, profile) {
  if (!t || t.type !== "page") return false;
  const url = String(t.url || "");
  const title = String(t.title || "");
  if (/^data:/i.test(url)) return false;
  const inc = arr(profile.target_include);
  const exc = arr(profile.target_exclude);
  for (const x of exc) {
    if (/windowKind=office|windowAppId=office/i.test(x)) {
      try {
        const u = new URL(url);
        if ((u.searchParams.get("windowKind") || "").toLowerCase() === "office") return false;
        if ((u.searchParams.get("windowAppId") || "").toLowerCase() === "office") return false;
      } catch { /* noop */ }
    }
    if (x && (title + " " + url).toLowerCase().includes(x.toLowerCase())) return false;
  }
  if (!inc.length) return true;
  return inc.some((x) => (title + " " + url).toLowerCase().includes(x.toLowerCase()));
}

async function connect(cdp, profile) {
  let targets;
  try {
    targets = await (await fetch(cdp + "/json/list", { signal: AbortSignal.timeout(5000) })).json();
  } catch (e) {
    throw new Error(`CDP unreachable ${cdp}: ${e.message}`);
  }
  const pages = (Array.isArray(targets) ? targets : []).filter((t) => t && t.type === "page").map((t) => ({ ...t, _match: targetMatch(t, profile) }));
  const wantTitle = String(quirks(profile).target_title || "").trim().toLowerCase();
  let main = pages.find((t) => t._match && (!wantTitle || String(t.title || "").toLowerCase().includes(wantTitle)));
  if (!main) {
    throw new Error(`no matching page target (pages=${pages.length}, titles=${pages.map((p) => String(p.title || "")).slice(0, 8).join(" | ")})`);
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
    let m; try { m = JSON.parse(ev.data); } catch { return; }
    if (m.id && pending.has(m.id)) {
      const p = pending.get(m.id); pending.delete(m.id);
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
      const id = ++seq; pending.set(id, { resolve: res, reject: rej });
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
  return { send, evalJs, close: () => { try { ws.close(); } catch { /* noop */ } }, main };
}

// 注入 profile 到页面，提供 pick(candidates) 多候选回退：返回第一个可见命中的 DOM 元素
function installHelpers(c) {
  return c.evalJs(`(() => {
    if (window.__wbGenericReady) return true;
    const visFn = ${vis};
    window.__wbPick = (sels) => {
      const list = Array.isArray(sels) ? sels : [];
      for (const s of list) {
        try {
          const els = [...document.querySelectorAll(s)].filter(visFn);
          if (els.length) return { el: els[0], count: els.length, sel: s };
        } catch {}
      }
      return null;
    };
    window.__wbPickAll = (sels) => {
      const list = Array.isArray(sels) ? sels : [];
      for (const s of list) {
        try {
          const els = [...document.querySelectorAll(s)].filter(visFn);
          if (els.length) return { els, count: els.length, sel: s };
        } catch {}
      }
      return { els: [], count: 0, sel: "" };
    };
    window.__wbGenericReady = true;
    return true;
  })()`);
}

function profileJs(profile) {
  return JSON.stringify({
    editor: arr(profile.editor), send_btn: arr(profile.send_btn), stop_btn: arr(profile.stop_btn),
    busy: arr(profile.busy), user_msg: arr(profile.user_msg), agent_msg: arr(profile.agent_msg),
    session_title: arr(profile.session_title), sidebar_item: arr(profile.sidebar_item),
  });
}

const PROBE_JS = (profile) => `(() => {
  const P = ${profileJs(profile)};
  const visFn = ${vis};
  const ed = window.__wbPick(P.editor);
  const send = window.__wbPick(P.send_btn);
  const stop = window.__wbPick(P.stop_btn);
  const busyEls = P.busy.map(s => { try { return [...document.querySelectorAll(s)].filter(visFn).length; } catch { return 0; } });
  const busy = !!stop || busyEls.some(n => n > 0);
  const titleEl = window.__wbPick(P.session_title);
  const center = (e) => { const r = e.getBoundingClientRect(); return { x: Math.round(r.x + r.width/2), y: Math.round(r.y + r.height/2), w: Math.round(r.width), h: Math.round(r.height) }; };
  const edText = ed ? (ed.el.innerText || ed.el.value || "") : "";
  return {
    ok: true,
    editor: ed ? { ...center(ed.el), sel: ed.sel, textLen: edText.length } : null,
    sendBtn: send ? { ...center(send.el), sel: send.sel, disabled: send.el.disabled === true } : null,
    stopBtn: stop ? { sel: stop.sel } : null,
    busy, busyHits: busyEls.reduce((a,b)=>a+b,0),
    sessionTitle: titleEl ? (titleEl.el.innerText || titleEl.el.textContent || "").trim() : "",
    userMsgs: window.__wbPickAll(P.user_msg).count,
    agentMsgs: window.__wbPickAll(P.agent_msg).count,
    matched: { editor: !!ed, sendBtn: !!send, stopBtn: !!stop, agentMsg: window.__wbPickAll(P.agent_msg).count > 0 },
    focus: document.hasFocus(),
    at: new Date().toISOString()
  };
})()`;

const STATE_JS = (profile) => `(() => {
  const P = ${profileJs(profile)};
  const users = window.__wbPickAll(P.user_msg).els;
  const rawAgents = window.__wbPickAll(P.agent_msg).els;
  // 去重嵌套节点，避免父子同时命中造成正文重复
  const agents = rawAgents.filter((el, idx) => !rawAgents.some((other, j) => j !== idx && other.contains(el)));
  const lastUser = users.length ? users[users.length - 1] : null;
  let turnAgents = agents;
  if (lastUser && agents.length > 1) {
    const afterUser = agents.filter((el) => !!(lastUser.compareDocumentPosition(el) & Node.DOCUMENT_POSITION_FOLLOWING));
    if (afterUser.length) turnAgents = afterUser;
  }
  const mergedParts = turnAgents.map((el) => (el.innerText || "").replace(/\\r/g, "").trim()).filter(Boolean);
  const rawFull = mergedParts.length ? mergedParts.join("\\n\\n") : (agents.length ? (agents[agents.length-1].innerText || "").replace(/\\r/g, "").trim() : "");
  const norm = rawFull.replace(/\\s+/g, " ").trim();
  return { userCount: users.length, agentCount: agents.length, lastLen: rawFull.length,
           head: norm.slice(0, 40), tail: norm.slice(-40), full: rawFull.slice(0, 120000) };
})()`;

function cursorOf(st) {
  // 仅对最后一条回复正文做内容哈希，避免虚拟滚动列表卸载旧消息时 DOM 计数下降导致游标误判停滞或误触发
  const h = hashOf(`${st.lastLen}|${st.head}|${st.tail}`);
  return `gen|${st.userCount}|${st.agentCount}|${h}`;
}
function legacyCursorHash(st) {
  return hashOf(`${st.userCount}|${st.agentCount}|${st.lastLen}|${st.head}|${st.tail}`);
}
function parseCursor(c) {
  const m = /^gen\|(\d+)\|(\d+)\|([0-9a-f]*)$/.exec(String(c || "").trim());
  return m ? { user: +m[1], agent: +m[2], hash: m[3] } : { user: 0, agent: 0, hash: "" };
}

// inspect：只读扫描可见输入框/按钮/消息容器，输出候选选择器草案
const INSPECT_JS = `(() => {
  const visFn = ${vis};
  const uniq = (a) => [...new Set(a)];
  const cssOf = (e) => {
    const parts = [];
    if (e.id) parts.push('#' + e.id);
    const cls = (e.className || '').toString().split(/\\s+/).filter(Boolean).filter(c => !/^_|^css-|^sc-/.test(c));
    if (cls.length) parts.push('.' + cls.slice(0, 2).join('.'));
    const tid = e.getAttribute && e.getAttribute('data-testid');
    if (tid) parts.push('[data-testid="' + tid + '"]');
    const al = e.getAttribute && e.getAttribute('aria-label');
    if (al) parts.push('[aria-label*="' + al.slice(0, 24) + '"]');
    return parts.join('') || e.tagName.toLowerCase();
  };
  const desc = (e) => ({
    tag: e.tagName.toLowerCase(), css: cssOf(e),
    aria: (e.getAttribute && (e.getAttribute('aria-label') || e.getAttribute('title'))) || '',
    text: (e.innerText || e.value || '').trim().slice(0, 40),
  });
  const editors = [...document.querySelectorAll('[contenteditable="true"], textarea, input[type=text], [role="textbox"]')].filter(visFn).map(desc);
  const buttons = [...document.querySelectorAll('button, [role="button"], input[type=button], input[type=submit]')].filter(visFn).map(desc);
  const containers = [...document.querySelectorAll('[class*=message], [class*=msg], [class*=response], [class*=chat], [data-testid]')]
    .filter(visFn).filter(e => (e.innerText || '').trim().length > 0)
    .sort((a,b) => (b.innerText||'').length - (a.innerText||'').length).slice(0, 20).map(desc);
  const draft = {
    editor: uniq(editors.map(d => d.css)),
    send_btn: uniq(buttons.filter(d => /send|发送|submit/i.test(d.css + ' ' + d.aria)).map(d => d.css)),
    stop_btn: uniq(buttons.filter(d => /stop|停止|generat/i.test(d.css + ' ' + d.aria)).map(d => d.css)),
    busy: uniq(containers.filter(d => /process|generat|thinking|loading/i.test(d.css)).map(d => d.css)),
    user_msg: uniq(containers.filter(d => /user|self|human|prompt/i.test(d.css)).map(d => d.css)),
    agent_msg: uniq(containers.filter(d => /agent|assistant|response|reply/i.test(d.css)).map(d => d.css)),
    session_title: uniq([...document.querySelectorAll('[class*=title], header')].filter(visFn).slice(0, 6).map(cssOf)),
    sidebar_item: uniq([...document.querySelectorAll('[class*=conversation], [class*=session], [class*=sidebar] [class*=item]')].filter(visFn).slice(0, 6).map(cssOf)),
  };
  return { ok: true, title: document.title, url: location.href,
           counts: { editors: editors.length, buttons: buttons.length, containers: containers.length },
           editors: editors.slice(0, 20), buttons: buttons.slice(0, 40), containers: containers.slice(0, 20), draft,
           at: new Date().toISOString() };
})()`;

async function focusAndClear(c, ed) {
  await c.send("Page.bringToFront", {}).catch(() => {});
  await c.send("Emulation.setFocusEmulationEnabled", { enabled: true }).catch(() => {});
  await c.send("Input.dispatchMouseEvent", { type: "mouseMoved", x: ed.x, y: ed.y });
  await c.send("Input.dispatchMouseEvent", { type: "mousePressed", x: ed.x, y: ed.y, button: "left", clickCount: 1 });
  await c.send("Input.dispatchMouseEvent", { type: "mouseReleased", x: ed.x, y: ed.y, button: "left", clickCount: 1 });
  await sleep(120);
  const st = await c.evalJs(PROBE_JS({}));
  if (st.editor && st.editor.textLen > 0) {
    await c.send("Input.dispatchKeyEvent", { type: "rawKeyDown", modifiers: 2, key: "a", code: "KeyA", windowsVirtualKeyCode: 65, nativeVirtualKeyCode: 65 });
    await c.send("Input.dispatchKeyEvent", { type: "keyUp", modifiers: 2, key: "a", code: "KeyA", windowsVirtualKeyCode: 65, nativeVirtualKeyCode: 65 });
    await c.send("Input.dispatchKeyEvent", { type: "rawKeyDown", key: "Delete", code: "Delete", windowsVirtualKeyCode: 46, nativeVirtualKeyCode: 46 });
    await c.send("Input.dispatchKeyEvent", { type: "keyUp", key: "Delete", code: "Delete", windowsVirtualKeyCode: 46, nativeVirtualKeyCode: 46 });
    await sleep(150);
  }
}

async function typeText(c, text, quirk) {
  const nl = String(quirk.newline_mode || "collapse");
  const mode = String(quirk.input_mode || "type");
  const oneLine = String(text || "").replace(/\r?\n+/g, nl === "shift_enter" ? "\n" : " | ").replace(/\s{2,}/g, " ").trim();
  if (mode === "insertText") {
    await c.send("Input.insertText", { text: oneLine });
    await sleep(300);
    return oneLine.length;
  }
  for (const ch of oneLine) {
    if (ch === "\n") {
      await c.send("Input.dispatchKeyEvent", { type: "keyDown", modifiers: 8, key: "Enter", code: "Enter", windowsVirtualKeyCode: 13, nativeVirtualKeyCode: 13 });
      await c.send("Input.dispatchKeyEvent", { type: "keyUp", modifiers: 8, key: "Enter", code: "Enter", windowsVirtualKeyCode: 13, nativeVirtualKeyCode: 13 });
    } else {
      await c.send("Input.dispatchKeyEvent", { type: "keyDown", text: ch, unmodifiedText: ch, key: ch });
      await c.send("Input.dispatchKeyEvent", { type: "keyUp", key: ch });
    }
  }
  await sleep(300);
  return oneLine.length;
}

async function main() {
  const profile = loadProfile(args.profile);
  const q = quirks(profile);
  const c = await connect(args.cdp, profile);
  try {
    await installHelpers(c);
    if (args.cmd === "probe") {
      const st = await c.evalJs(PROBE_JS(profile));
      emit({ ...st, cursor: st.editor || st.agentMsgs ? cursorOf({ userCount: st.userMsgs, agentCount: st.agentMsgs, lastLen: 0, head: "", tail: "" }) : "gen|0|0|0", profile: { target: c.main.title, quirks: q } });
      return;
    }
    if (args.cmd === "state") {
      const st = await c.evalJs(STATE_JS(profile));
      const p0 = await c.evalJs(PROBE_JS(profile));
      st.ok = true; st.cursor = cursorOf(st); st.busy = !!p0.busy;
      emit(st);
      return;
    }
    if (args.cmd === "inspect") {
      emit(await c.evalJs(INSPECT_JS));
      return;
    }
    if (args.cmd === "send") {
      const file = args.pos[0] || "";
      let text = file;
      if (file && existsSync(file)) text = readFileSync(file, "utf8");
      const t = String(text || "").trim();
      if (!t) { emit({ ok: false, status: "error", reason: "empty-text" }, 2); return; }
      const st0 = await c.evalJs(PROBE_JS(profile));
      if (!st0.editor) { emit({ ok: false, status: "error", reason: "editor-not-found" }, 2); return; }
      const stPre = await c.evalJs(STATE_JS(profile));
      const cursorBefore = cursorOf(stPre);
      if (st0.busy) { emit({ ok: false, status: "busy", reason: "target-generating", cursor_before: cursorBefore }, 6); return; }
      await focusAndClear(c, st0.editor);
      const expect = await typeText(c, t, q);
      const st1 = await c.evalJs(PROBE_JS(profile));
      const got = st1.editor ? st1.editor.textLen : 0;
      if (got < Math.max(1, Math.floor(expect * 0.25))) { emit({ ok: false, status: "muted", reason: "input-not-accepting", got, expect, cursor_before: cursorBefore }, 2); return; }
      const sb = await c.evalJs(`(() => { const r = window.__wbPick(${JSON.stringify(arr(profile.send_btn))}); if(!r) return null; const b=r.el.getBoundingClientRect(); return {x:Math.round(b.x+b.width/2),y:Math.round(b.y+b.height/2),disabled:r.el.disabled===true}; })()`);
      if (sb && !sb.disabled) {
        await c.send("Input.dispatchMouseEvent", { type: "mouseMoved", x: sb.x, y: sb.y });
        await c.send("Input.dispatchMouseEvent", { type: "mousePressed", x: sb.x, y: sb.y, button: "left", clickCount: 1 });
        await c.send("Input.dispatchMouseEvent", { type: "mouseReleased", x: sb.x, y: sb.y, button: "left", clickCount: 1 });
      } else {
        await c.send("Input.dispatchKeyEvent", { type: "keyDown", key: "Enter", code: "Enter", windowsVirtualKeyCode: 13, nativeVirtualKeyCode: 13 });
        await c.send("Input.dispatchKeyEvent", { type: "keyUp", key: "Enter", code: "Enter", windowsVirtualKeyCode: 13, nativeVirtualKeyCode: 13 });
      }
      emit({ ok: true, status: "sent", cursor_before: cursorBefore, expect, got, via: sb ? "click" : "enter", at: new Date().toISOString() });
      return;
    }
    if (args.cmd === "poll") {
      const before = parseCursor(args.cursor);
      const stable = Math.max(2, parseInt(q.stable_polls, 10) || 3);
      const waitMs = args.wait > 0 ? args.wait : 15000;
      const deadline = Date.now() + waitMs;
      let lastFull = "", stableCount = 0, lastState = null;
      while (Date.now() < deadline) {
        const st = await c.evalJs(STATE_JS(profile));
        const p0 = await c.evalJs(PROBE_JS(profile));
        const grew = st.agentCount > before.agent || st.userCount > before.user;
        const curHash = hashOf(`${st.lastLen}|${st.head}|${st.tail}`);
        const curLegacy = legacyCursorHash(st);
        const hashChanged = Boolean(before.hash && before.hash !== "0" && curHash !== before.hash && curLegacy !== before.hash);
        const advanced = grew || (hashChanged && st.agentCount > 0 && st.lastLen > 0);
        lastState = { userCount: st.userCount, agentCount: st.agentCount, busy: !!p0.busy, hashChanged };
        if (advanced && !p0.busy && st.full) {
          if (st.full === lastFull) stableCount++; else { stableCount = 1; lastFull = st.full; }
          const needStable = st.full.length < 140 ? Math.max(stable + 2, 5) : stable;
          if (stableCount >= needStable) {
            emit({ ok: true, state: "done", raw_reply: st.full, cursor: cursorOf(st), matched_by: grew ? "cursor_growth" : "content_hash_change", finished_at: new Date().toISOString() });
            return;
          }
        } else { stableCount = 0; lastFull = ""; }
        await sleep(500);
      }
      emit({ ok: true, state: "running", detail: "cursor not advanced or still generating", last: lastState }, 4);
      return;
    }
    emit({ ok: false, error: `unknown command: ${args.cmd || "(none)"}` }, 2);
  } finally {
    c.close();
  }
}

main().catch((e) => emit({ ok: false, error: String(e && e.message || e) }, 2));
