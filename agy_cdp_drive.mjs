// agy_cdp_drive.mjs —— 反重力桌面端（Antigravity）CDP 驱动（阶段 E，默认 127.0.0.1:9224）
//
// 仿照 WorkBuddy 桥 wb_cdp_drive.mjs 的思路，但只面向 Antigravity 2.x 桌面端真实 DOM：
//   - 主页面：[data-testid="agent-input-box"] / [aria-label="Message input"] 所在页面
//   - 输入框：[contenteditable="true"][aria-label="Message input"]（Lexical 编辑器）
//   - 发送键：[data-testid="chat-composer-send-wrapper"] button 或 [data-testid="send-button"]（aria "Send message"）
//   - 停止键：[data-testid="chat-composer-stop"]（aria "Stop" / "Stopping…"）
//   - 用户消息：[data-testid="user-message"] > [data-testid="user-message-content"]
//   - 助手回复：[data-testid="agent-response"] > [data-testid="planner-response-text"]
//
// 命令：
//   node agy_cdp_drive.mjs probe  [--json] [--cdp URL]
//   node agy_cdp_drive.mjs cursor [--json] [--cdp URL]
//   node agy_cdp_drive.mjs send  <文件> [--json] [--cdp URL]
//   node agy_cdp_drive.mjs poll  --cursor <C> [--wait <ms>] [--json] [--cdp URL]
//   node agy_cdp_drive.mjs list
//
// 纪律：
//   - 生成中（stop 按钮在 / send-button-loading / pending）一律拒发，绝不点停止、不打断；
//   - 键入只用逐字 trusted Input.dispatchKeyEvent（keyDown text + keyUp），绝不用 execCommand；
//   - 清空草稿只用 Ctrl+A → Delete（绝不在空编辑器按 Backspace）；
//   - 发送前记录 DOM 游标（user/agent 计数 + 末条回复指纹），poll 只认游标之后新出现的回复；
//   - 默认 CDP 端口 9224（与 WorkBuddy 9223 / QwenWork 9222 错开）；连不上只报错，绝不强杀/重启客户端。
//
// 退出码：0 ok/done/sent · 2 error · 4 not-yet/timeout · 5 muted · 6 busy · 8 interrupted
import { readFileSync } from "node:fs";
import { createHash } from "node:crypto";

const DEFAULT_CDP = "http://127.0.0.1:9224";
const TYPE_MS = Number(process.env.AGY_TYPE_MS || 12);

const args = { cmd: "", cdp: process.env.AGY_CDP || DEFAULT_CDP, cursor: "", wait: 0, json: false, pos: [] };
{
  const argv = process.argv.slice(2);
  for (let i = 0; i < argv.length; i++) {
    const a = argv[i];
    if (a === "--json") args.json = true;
    else if (a === "--cdp") args.cdp = argv[++i] || args.cdp;
    else if (a === "--cursor") args.cursor = argv[++i] || "";
    else if (a === "--wait") args.wait = parseInt(argv[++i] || "0", 10) || 0;
    else if (a.startsWith("--")) { /* ignore unknown flags */ }
    else if (!args.cmd) args.cmd = a;
    else args.pos.push(a);
  }
}
args.cdp = String(args.cdp).replace(/\/+$/, "");

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
const emit = (obj, code = 0) => {
  process.stdout.write(JSON.stringify(obj) + "\n");
  process.exitCode = code;
};
const hashOf = (s) => createHash("sha256").update(String(s), "utf8").digest("hex").slice(0, 12);

function isMainAntigravityPage(t) {
  if (!t || t.type !== "page") return false;
  const url = String(t.url || "");
  if (url.toLowerCase().startsWith("data:")) return false;
  if (/^http:\/\/127\.0\.0\.1:\d+\/c\//.test(url)) return true;
  return /Antigravity/i.test(String(t.title || "")) && /^https?:|^file:/i.test(url);
}

async function connect(cdp) {
  let targets;
  try {
    const r = await fetch(cdp + "/json/list", { signal: AbortSignal.timeout(5000) });
    targets = await r.json();
  } catch (e) {
    throw new Error(`CDP unreachable ${cdp} (Antigravity 是否带 --remote-debugging-port=9224 启动？): ${e.message}`);
  }
  const pages = (Array.isArray(targets) ? targets : []).filter((t) => t && t.type === "page");
  const matchKey = String(process.env.AGY_TARGET_MATCH || "").trim().toLowerCase();
  let main = null;
  if (matchKey) {
    main = pages.find((t) => isMainAntigravityPage(t) && (
      String(t.title || "").toLowerCase().includes(matchKey) ||
      String(t.url || "").toLowerCase().includes(matchKey)
    ));
    if (!main) {
      throw new Error(`未找到匹配专属会话 "${process.env.AGY_TARGET_MATCH}" 的 Antigravity 窗口（为防打扰日常对话已拒绝回退；现有页面: ${pages.map((p) => p.title).join(" | ")}）`);
    }
  } else {
    main = pages.find(isMainAntigravityPage);
  }
  if (!main) throw new Error(`no Antigravity main page target (pages=${pages.length})`);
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

const STATE_JS = `(() => {
  const vis = (e) => { if (!e) return false; const r = e.getBoundingClientRect(); return r.width > 0 && r.height > 0; };
  const box = document.querySelector('[data-testid="agent-input-box"]') || document.querySelector('.surface-composer');
  const edEl = (box && box.querySelector('[contenteditable="true"][aria-label="Message input"]'))
            || document.querySelector('[contenteditable="true"][aria-label="Message input"]')
            || (box && box.querySelector('[contenteditable="true"]')) || null;
  let input = null;
  if (edEl) {
    const r = edEl.getBoundingClientRect();
    const t = (edEl.innerText || "");
    input = { x: r.x + r.width / 2, y: r.y + r.height / 2, w: Math.round(r.width), h: Math.round(r.height),
              textLen: t.length, textHead: t.slice(0, 80) };
  }
  const sendEl = (box && box.querySelector('[data-testid="chat-composer-send-wrapper"] button'))
              || (box && box.querySelector('[data-testid="send-button"]'))
              || document.querySelector('[data-testid="send-button"]');
  const stopEl = (box && box.querySelector('[data-testid="input-cancel-button"]'))
              || document.querySelector('[data-testid="input-cancel-button"]')
              || (box && box.querySelector('[data-testid="chat-composer-stop"]'))
              || (box && box.querySelector('[data-testid="chat-composer-stop-and-send"]'))
              || [...document.querySelectorAll('button,[role="button"]')].find((b) => vis(b) && /^(Stop|Stopping…|Cancel(\s*\([^)]*\))?|停止|停止生成|取消)$/i.test((b.getAttribute("aria-label") || "").trim()));
  const pendingEl = (box && box.querySelector('[data-testid="send-button-loading"], [data-testid="send-button-pending"]')) || null;
  const info = (el) => {
    if (!el) return null;
    const r = el.getBoundingClientRect();
    return { x: r.x + r.width / 2, y: r.y + r.height / 2, w: Math.round(r.width), h: Math.round(r.height),
             disabled: el.disabled === true || el.getAttribute("aria-disabled") === "true",
             aria: el.getAttribute("aria-label") || "", testid: el.getAttribute("data-testid") || "" };
  };
  const sendBtn = info(sendEl);
  const stopBtn = info(stopEl);
  const userEls = [...document.querySelectorAll('[data-testid="user-message"]')];
  const agentEls = [...document.querySelectorAll('[data-testid="agent-response"]')];
  const lastUserEl = userEls[userEls.length - 1] || null;
  const turnAgentEls = (lastUserEl && agentEls.length)
    ? agentEls.filter((el) => !!(lastUserEl.compareDocumentPosition(el) & Node.DOCUMENT_POSITION_FOLLOWING))
    : [];
  const activeAgentEls = turnAgentEls.length ? turnAgentEls : (agentEls.length ? [agentEls[agentEls.length - 1]] : []);
  const lastAgentEl = activeAgentEls[activeAgentEls.length - 1] || null;
  const lastAgentWorking = activeAgentEls.some((el) => !!(
    el.querySelector('[data-testid="status-loading-spinner"], [aria-busy="true"], [data-status="running"], .animate-spin')
    || /^\\s*Agent\\s+working\\b/i.test(el.innerText || "")
  ));
  const busy = !!(stopEl && vis(stopEl)) || !!pendingEl || lastAgentWorking;
  let lastText = "";
  if (activeAgentEls.length) {
    const pts = activeAgentEls.flatMap((el) => [...el.querySelectorAll('[data-testid="planner-response-text"]')]);
    lastText = (pts.length ? pts.map((p) => p.innerText || "").join("\\n\\n") : (lastAgentEl ? (lastAgentEl.innerText || "") : "")).trim();
  }
  const lastUserText = lastUserEl ? (((lastUserEl.querySelector('[data-testid="user-message-content"]') || lastUserEl).innerText) || "").trim() : "";
  const convEl = document.querySelector('[aria-label^="Conversation:"]');
  return {
    title: document.title, url: location.href.slice(0, 160),
    conversation: convEl ? (convEl.getAttribute("aria-label") || "") : "",
    hasComposer: !!box, input, sendBtn, stopBtn, pending: !!pendingEl, busy,
    counts: { user: userEls.length, agent: agentEls.length },
    lastAgent: { len: lastText.length, head: lastText.slice(0, 200), tail: lastText.slice(-200), hash: 0 },
    lastUser: lastUserText.slice(0, 100),
    lastUserSig: lastUserText.length + "|" + lastUserText.slice(0, 80) + "|" + lastUserText.slice(-80)
  };
})()`;

const READ_LAST_JS = `(() => {
  const vis = (e) => { if (!e) return false; const r = e.getBoundingClientRect(); return r.width > 0 && r.height > 0; };
  const userEls = [...document.querySelectorAll('[data-testid="user-message"]')];
  const agentEls = [...document.querySelectorAll('[data-testid="agent-response"]')];
  const lastUserEl = userEls[userEls.length - 1] || null;
  const turnAgentEls = (lastUserEl && agentEls.length)
    ? agentEls.filter((el) => !!(lastUserEl.compareDocumentPosition(el) & Node.DOCUMENT_POSITION_FOLLOWING))
    : [];
  const activeAgentEls = turnAgentEls.length ? turnAgentEls : (agentEls.length ? [agentEls[agentEls.length - 1]] : []);
  const lastAgentEl = activeAgentEls[activeAgentEls.length - 1] || null;
  if (!lastAgentEl) return { agentCount: agentEls.length, userCount: userEls.length, hasFinalText: false, reply: "", lastPart: "" };
  const pts = activeAgentEls.flatMap((el) => [...el.querySelectorAll('[data-testid="planner-response-text"]')]);
  const hasTurnCards = activeAgentEls.some((el) => !!el.querySelector('[data-testid="turn-cards-container"]'));
  const rawText = (lastAgentEl.innerText || "").trim();
  const isAgentWorking = activeAgentEls.some((el) => /^\\s*Agent\\s+working\\b/i.test((el.innerText || "").trim()));
  const stillRunningText = /^(正在执行|思考中|处理中|运行中|Working|Thinking|Running|Loading)(\\s|\\n|$)/i.test(rawText);
  const cancelBtn = document.querySelector('[data-testid="input-cancel-button"]');
  const sysRowsAfterUser = lastUserEl
    ? [...document.querySelectorAll('[data-testid="system-message-row"], [data-testid="cascade-system-message-toolbar"]')]
        .filter((el) => !!(lastUserEl.compareDocumentPosition(el) & Node.DOCUMENT_POSITION_FOLLOWING))
    : [];
  const hasActiveBgSpinner = !!(
    (cancelBtn && vis(cancelBtn))
    || activeAgentEls.some((el) => !!el.querySelector('[data-testid="status-loading-spinner"], [aria-busy="true"], [data-status="running"], .animate-spin'))
    || sysRowsAfterUser.some((el) => !!el.querySelector('[data-testid="status-loading-spinner"], [aria-busy="true"], [data-status="running"], .animate-spin'))
    || document.querySelector('[data-testid="background-task-running"], [data-testid="running-tasks-indicator"]')
  );
  // 检查本轮 step-plan 是否仍有未完成步骤（例如后台任务运行中暂停在 1/4 steps 或存在 In progress / Not started）
  let incompleteSteps = false;
  let stepSummary = "";
  const stepItems = activeAgentEls.flatMap((el) => [...el.querySelectorAll('[data-testid="step-plan-item"]')]);
  if (stepItems.length > 0) {
    for (const si of stepItems) {
      const stTxt = (si.innerText || "").trim();
      if (/\\b(In progress|Not started)\\b/i.test(stTxt) || /(进行中|待开始)/.test(stTxt)) {
        incompleteSteps = true;
        stepSummary = stTxt.slice(0, 60);
        break;
      }
    }
  }
  const stepChips = activeAgentEls.flatMap((el) => [...el.querySelectorAll('[data-testid="step-plan-chip"]')]);
  for (const sc of stepChips) {
    const scTxt = (sc.innerText || sc.getAttribute("aria-label") || "").trim();
    const m = /(\\d+)\\s*\\/\\s*(\\d+)\\s*steps?/i.exec(scTxt);
    if (m) {
      const doneN = parseInt(m[1], 10);
      const totN = parseInt(m[2], 10);
      if (totN > 0 && doneN < totN) {
        incompleteSteps = true;
        stepSummary = m[0];
      }
    }
  }
  const ptTexts = pts.map((p) => (p.innerText || "").trim()).filter(Boolean);
  const ptsText = ptTexts.join("\\n\\n").trim();
  let cleanBody = "";
  if (!ptsText && hasTurnCards && !stillRunningText && !isAgentWorking) {
    const clone = lastAgentEl.cloneNode(true);
    clone.querySelectorAll('[data-testid="worked-for-collapsible"], [data-testid="tool-group-collapsible"], [data-testid="agy-completion-time"], [data-testid="files-changed"], [data-testid="step-plan"], [data-testid="step-plan-chip"], .sr-only, button').forEach((n) => n.remove());
    cleanBody = (clone.innerText || "")
      .replace(/^\\s*(Agent\\s+said|Agent\\s+working|助手回复)\\s*\\n?/i, "")
      .replace(/^\\s*用时\\s*[^\\n]+\\n?/, "")
      .replace(/\\n?\\d+\\s+files?\\s+changed\\s*[+\\-\\d\\s]*$/i, "")
      .trim();
  }
  const reply = (ptsText || cleanBody).trim();
  const lastPart = ptTexts.length ? ptTexts[ptTexts.length - 1] : (reply.split(/\\n+/).filter((x) => x.trim()).slice(-1)[0] || "");
  const hasFinalText = (pts.length > 0 || hasTurnCards) && !isAgentWorking && !stillRunningText && !hasActiveBgSpinner && reply.length > 0;
  return {
    agentCount: agentEls.length,
    userCount: userEls.length,
    hasFinalText,
    isAgentWorking,
    hasActiveBgSpinner,
    incompleteSteps,
    stepSummary,
    reply,
    lastPart,
    rawHead: rawText.slice(0, 60)
  };
})()`;

async function stateOf(c) {
  const st = await c.evalJs(STATE_JS);
  if (st && st.lastAgent) {
    st.lastAgent.hash = hashOf(st.lastAgent.len + "|" + st.lastAgent.head + "|" + st.lastAgent.tail);
  }
  if (st) st.cursor = cursorOf(st);
  return st;
}

function cursorOf(st) {
  const c = (st && st.counts) || { user: 0, agent: 0 };
  const h = (st && st.lastAgent && st.lastAgent.hash) || "0";
  return `agy|${c.user}|${c.agent}|${h}`;
}

function parseCursor(cursor) {
  const m = /^agy\|(\d+)\|(\d+)\|([0-9a-f]*)$/.exec(String(cursor || "").trim());
  if (!m) return { user: 0, agent: 0, hash: "" };
  return { user: parseInt(m[1], 10), agent: parseInt(m[2], 10), hash: m[3] };
}

async function focusInput(c, st) {
  if (!st || !st.input) throw new Error("找不到 Antigravity 输入框（Message input）");
  await c.send("Page.bringToFront", {}).catch(() => {});
  await c.send("Emulation.setFocusEmulationEnabled", { enabled: true }).catch(() => {});
  await c.send("Input.dispatchMouseEvent", { type: "mouseMoved", x: st.input.x, y: st.input.y });
  await c.send("Input.dispatchMouseEvent", { type: "mousePressed", x: st.input.x, y: st.input.y, button: "left", clickCount: 1 });
  await c.send("Input.dispatchMouseEvent", { type: "mouseReleased", x: st.input.x, y: st.input.y, button: "left", clickCount: 1 });
  await sleep(150);
}

async function clearDraft(c) {
  const st = await stateOf(c);
  if (!st.input) return -1;
  if ((st.input.textLen || 0) === 0) return 0; // 本来就空：一个键都不按
  await focusInput(c, st);
  await c.send("Input.dispatchKeyEvent", { type: "rawKeyDown", modifiers: 2, key: "a", code: "KeyA", windowsVirtualKeyCode: 65, nativeVirtualKeyCode: 65 });
  await c.send("Input.dispatchKeyEvent", { type: "keyUp", modifiers: 2, key: "a", code: "KeyA", windowsVirtualKeyCode: 65, nativeVirtualKeyCode: 65 });
  await sleep(100);
  await c.send("Input.dispatchKeyEvent", { type: "rawKeyDown", key: "Delete", code: "Delete", windowsVirtualKeyCode: 46, nativeVirtualKeyCode: 46 });
  await c.send("Input.dispatchKeyEvent", { type: "keyUp", key: "Delete", code: "Delete", windowsVirtualKeyCode: 46, nativeVirtualKeyCode: 46 });
  await sleep(200);
  const after = await stateOf(c);
  return after.input ? after.input.textLen : -1;
}

async function typeChars(c, text) {
  // 彻底压成单行，键入阶段绝不按任何 Enter 键，杜绝拆成多条排队消息
  const single = String(text || "").replace(/\r?\n+/g, " | ").replace(/\s{2,}/g, " ").trim();
  // 优先走 CDP Input.insertText 一次性极速注入（毫秒级完成，杜绝长文本逐字键入超时与 emoji 截断）
  try {
    await c.send("Input.insertText", { text: single });
    await sleep(250);
    const stIns = await stateOf(c);
    if (stIns && stIns.input && stIns.input.textLen >= Math.max(1, Math.floor(single.length * 0.85))) {
      return stIns;
    }
  } catch { /* fallback to key events */ }
  await clearDraft(c).catch(() => {});
  await focusInput(c, await stateOf(c));
  for (const ch of single) {
    await c.send("Input.dispatchKeyEvent", { type: "keyDown", text: ch, unmodifiedText: ch, key: ch });
    await c.send("Input.dispatchKeyEvent", { type: "keyUp", key: ch });
    if (TYPE_MS > 0) await sleep(TYPE_MS);
  }
  await sleep(400);
  return stateOf(c);
}

async function clickAt(c, pt) {
  await c.send("Input.dispatchMouseEvent", { type: "mouseMoved", x: pt.x, y: pt.y });
  await c.send("Input.dispatchMouseEvent", { type: "mousePressed", x: pt.x, y: pt.y, button: "left", clickCount: 1 });
  await c.send("Input.dispatchMouseEvent", { type: "mouseReleased", x: pt.x, y: pt.y, button: "left", clickCount: 1 });
}

async function doSend(c, text) {
  const t = String(text || "").replace(/\r?\n+/g, " | ").replace(/\s{2,}/g, " ").trim();
  if (!t) return { ok: false, status: "error", reason: "empty-text" };
  const st0 = await stateOf(c);
  if (!st0.input) return { ok: false, status: "error", reason: "input-not-found", state: st0 };
  if (st0.busy) {
    return { ok: false, status: "busy", reason: "antigravity-generating",
             hint: "Antigravity 正在生成中，已拒发（不点停止、不打断）；等空闲后再发",
             cursor_before: st0.cursor, counts_before: st0.counts, at: new Date().toISOString() };
  }
  const cursorBefore = st0.cursor;
  const countsBefore = st0.counts;
  await clearDraft(c).catch(() => {});
  await focusInput(c, await stateOf(c));
  const st1 = await typeChars(c, t);
  const got = st1 && st1.input ? st1.input.textLen : 0;
  const expect = t.length;
  if (got < Math.max(1, Math.floor(expect * 0.25))) {
    return { ok: false, status: "muted", reason: "input-not-accepting", got, expect, cursor_before: cursorBefore };
  }
  if (expect - got > Math.max(3, Math.floor(expect * 0.05))) {
    return { ok: false, status: "interrupted", reason: "typing-interrupted", got, expect, cursor_before: cursorBefore };
  }
  // 发送：优先点发送键（trusted 鼠标事件），找不到则按 Enter
  let via = "enter";
  if (st1.sendBtn && !st1.sendBtn.disabled) {
    await clickAt(c, st1.sendBtn);
    via = "click:" + (st1.sendBtn.testid || st1.sendBtn.aria || "send");
  } else {
    await c.send("Input.dispatchKeyEvent", { type: "keyDown", key: "Enter", code: "Enter", windowsVirtualKeyCode: 13, nativeVirtualKeyCode: 13 });
    await c.send("Input.dispatchKeyEvent", { type: "keyUp", key: "Enter", code: "Enter", windowsVirtualKeyCode: 13, nativeVirtualKeyCode: 13 });
  }
  let st2 = null;
  let sent = false;
  let enterFallbackTried = false;
  const headProbe = t.slice(0, Math.min(16, t.length));
  const prevUserSig = st0.lastUserSig || "";
  const prevAgentHash = (st0.lastAgent && st0.lastAgent.hash) || "";
  for (let i = 0; i < 40; i++) {
    await sleep(300);
    st2 = await stateOf(c);
    if (!st2) continue;
    const countGrew = st2.counts && st2.counts.user > countsBefore.user;
    const lastUserSigChanged = !!(st2.lastUserSig && st2.lastUserSig !== prevUserSig);
    const lastUserChanged = st2.lastUser && st2.lastUser !== (st0.lastUser || "") && (!headProbe || st2.lastUser.includes(headProbe));
    const inputCleared = got > 0 && st2.input && st2.input.textLen === 0;
    const clearedAndBusy = st2.busy && inputCleared;
    const clearedAndVisible = inputCleared && st2.lastUser && st2.lastUser.includes(headProbe);
    const agentChanged = !!(st2.lastAgent && st2.lastAgent.hash && prevAgentHash && st2.lastAgent.hash !== prevAgentHash);
    const agentCountGrew = !!(st2.counts && countsBefore && st2.counts.agent > countsBefore.agent);
    if (countGrew || lastUserSigChanged || lastUserChanged || clearedAndBusy || clearedAndVisible || (i >= 1 && inputCleared) || agentChanged || agentCountGrew) { sent = true; break; }
    // 后台窗口首次点击发送键可能仅激活焦点，第 3 拍输入框仍非空时自动补一次 Enter 兜底
    if (i === 2 && !enterFallbackTried && st2.input && st2.input.textLen > 0 && !st2.busy) {
      enterFallbackTried = true;
      await focusInput(c, st2).catch(() => {});
      await c.send("Input.dispatchKeyEvent", { type: "keyDown", key: "Enter", code: "Enter", windowsVirtualKeyCode: 13, nativeVirtualKeyCode: 13 });
      await c.send("Input.dispatchKeyEvent", { type: "keyUp", key: "Enter", code: "Enter", windowsVirtualKeyCode: 13, nativeVirtualKeyCode: 13 });
      via += "+enter-fallback";
    }
  }
  if (!sent) {
    return { ok: false, status: "not-yet", reason: "send-not-observed", via, got, expect,
             cursor_before: cursorBefore, state: st2 ? { busy: st2.busy, counts: st2.counts, input: st2.input } : null };
  }
  return { ok: true, status: "sent", via, got, expect,
           cursor_before: cursorBefore, cursor_after: st2.cursor,
           counts_before: countsBefore, counts_after: st2.counts,
           busy_after: !!st2.busy, at: new Date().toISOString() };
}

const INTERIM_PROGRESS_RE = /(完成后(立即)?(回报|通知|输出|给出|告知)|马上(回报|给你|出结果|确认|通知)|完成后.{0,24}(回报|通知|重载|验证|复核|给出|输出|同步|汇总|告知|确认)|正在[^。！？\n]{0,48}(检查|排查|扫描|探测|查询|读取|比对|核对|分析|定位|采集|收集|整理|启动|重启|等待|生成|重生成|升级|备份|修复|修改|更新|写入|提交|推送|同步|执行|运行|测试|拉取|编译|验证|复跑|刷新|重载|导出|构建|处理|安装|下载|校验|切换|打开|汇总|统计|尝试)|正在后台|等待.{0,24}(完成|通知|结束|返回|结果|确认|导出|探活|唤醒)|后台任务.{0,18}(运行|执行)|请稍等|稍候|^(I'm |I am )?(checking|scanning|inspecting|running|waiting|syncing|pushing|building|verifying|exporting|testing|loading|fetching|reloading)\b)/i;

function isInterimProgressText(reply, lastPart) {
  const full = String(reply || "").trim();
  const tail = String(lastPart || "").trim() || (full.split(/\n+/).filter((x) => x.trim()).slice(-1)[0] || "");
  if (!full || !tail) return false;
  // 明显已完结的结构化回复（JSON 草案 / 验收回执 / 含代码块或清晰多条总结且末段非进行态）一律放行
  if (/---END-RECEIPT---|验收回执完成|OVERALL_PASS/.test(full)) return false;
  if (/^\s*\{[\s\S]*\}\s*$/.test(full) || /```(?:json)?[\s\S]*```/.test(full)) return false;
  // 只要末段（最近一个 planner-response-text）是短进度提示（< 320 字），即使前面拼接了多条历史过渡句总长超过 240，也判定为过渡态
  if (tail.length < 320 && INTERIM_PROGRESS_RE.test(tail)) {
    // 若末段本身就是完结总结句（如“已完成，全部通过”且不含“正在/等待/完成后”），不误拦
    return true;
  }
  if (full.length < 320 && INTERIM_PROGRESS_RE.test(full)) {
    return true;
  }
  return false;
}

async function pollOnce(c, cursor) {
  const cur = parseCursor(cursor);
  const st = await stateOf(c);
  const rd = await c.evalJs(READ_LAST_JS);
  const userCount = (rd && rd.userCount) || (st.counts && st.counts.user) || 0;
  const agentCount = (rd && rd.agentCount) || (st.counts && st.counts.agent) || 0;
  const lastHash = (st && st.lastAgent && st.lastAgent.hash) || "";
  const hasNewAgent = (agentCount > cur.agent) || (!!lastHash && !!cur.hash && lastHash !== cur.hash);
  if (!hasNewAgent) {
    return { ok: true, status: "running", detail: "waiting new reply", counts: { user: userCount, agent: agentCount }, busy: st.busy };
  }
  const reply = (rd && rd.reply) || "";
  const lastPart = (rd && rd.lastPart) || "";
  const hasFinalText = !!(rd && rd.hasFinalText);
  const incompleteSteps = !!(rd && rd.incompleteSteps);
  const isTransient = /^(正在执行|思考中|处理中|运行中|Working|Thinking|Running|Loading)[.。…]*$/i.test(reply);
  // 若指挥官先输出了一句“正在检查/后台执行/推送/复跑…完成后回报”的短过渡提示，说明后续还有真正最终回复，继续等待不提前截断
  const isInterimProgress = isInterimProgressText(reply, lastPart);
  if (st.busy || !hasFinalText || !reply || isTransient) {
    return {
      ok: true,
      status: "running",
      detail: st.busy ? "generating" : (!hasFinalText ? "waiting final response" : "transient"),
      counts: { user: userCount, agent: agentCount },
      busy: !!st.busy,
      reply_head: (reply || (rd && rd.rawHead) || "").slice(0, 80)
    };
  }
  if (incompleteSteps || isInterimProgress) {
    return {
      ok: true,
      status: "interim",
      reply,
      detail: incompleteSteps ? ("waiting incomplete steps: " + (rd.stepSummary || "in_progress")) : "waiting background task completion",
      counts: { user: userCount, agent: agentCount },
      busy: false,
      cursor_after: st.cursor,
      reply_head: (lastPart || reply).slice(0, 80)
    };
  }
  return { ok: true, status: "done", reply, counts: { user: userCount, agent: agentCount }, busy: false,
           cursor_after: st.cursor, at: new Date().toISOString() };
}

async function main() {
  const cmd = args.cmd || "help";
  if (cmd === "help" || cmd === "-h" || cmd === "--help") {
    emit({ ok: true, status: "help", usage: "probe | cursor | send <file> | poll --cursor C [--wait ms] | list  [--cdp URL] [--json]" });
    return;
  }
  let c;
  try {
    c = await connect(args.cdp);
  } catch (e) {
    emit({ ok: false, status: "error", reason: "cdp-connect-failed", detail: e.message, cdp: args.cdp }, 2);
    return;
  }
  try {
    const target = { id: c.main.id, title: c.main.title, url: (c.main.url || "").slice(0, 160) };
    if (cmd === "list") {
      emit({ ok: true, status: "ok", target });
      return;
    }
    if (cmd === "probe") {
      const st = await stateOf(c);
      emit({ ok: true, status: "ok", target, state: st }, 0);
      return;
    }
    if (cmd === "cursor") {
      const st = await stateOf(c);
      emit({ ok: true, status: "ok", target, cursor: st.cursor, counts: st.counts, busy: st.busy }, 0);
      return;
    }
    if (cmd === "send") {
      const file = args.pos[0];
      if (!file) { emit({ ok: false, status: "error", reason: "usage: send <file>" }, 2); return; }
      const text = readFileSync(file, "utf8").replace(/\r/g, "").trim();
      const r = await doSend(c, text);
      const code = r.status === "sent" ? 0 : r.status === "busy" ? 6 : r.status === "muted" ? 5
                 : r.status === "interrupted" ? 8 : r.status === "not-yet" ? 4 : 2;
      emit(r, code);
      return;
    }
    if (cmd === "poll") {
      const deadline = Date.now() + Math.max(0, args.wait || 0);
      const interimGraceMs = Math.min(240000, Math.max(90000, Math.floor((args.wait || 0) * 0.75)));
      let r;
      let stableText = null;
      let stableHits = 0;
      let interimText = null;
      let interimSince = 0;
      do {
        r = await pollOnce(c, args.cursor);
        if (!args.wait) break;
        if (r.status === "done") {
          interimText = null;
          interimSince = 0;
          if (r.reply === stableText) {
            stableHits += 1;
          } else {
            stableText = r.reply;
            stableHits = 1;
          }
          const needHits = (stableText && stableText.length < 140) ? 8 : 5;
          if (stableHits >= needHits) break;
        } else if (r.status === "interim") {
          stableText = null;
          stableHits = 0;
          if (r.reply !== interimText) {
            interimText = r.reply;
            interimSince = Date.now();
          } else if (interimSince && (Date.now() - interimSince) >= interimGraceMs) {
            // 若过渡态或未完步骤在宽限窗（默认 180s）内彻底无任何新变化，降级为最终结果避免误超时
            r = { ...r, status: "done", at: new Date().toISOString() };
            break;
          }
        } else {
          stableText = null;
          stableHits = 0;
          interimText = null;
          interimSince = 0;
        }
        if (Date.now() >= deadline) break;
        await sleep(600);
      } while (true);
      if (r.status === "interim" && r.reply) {
        r = { ...r, status: "done", at: new Date().toISOString() };
      }
      if (r.status === "running" && args.wait && Date.now() >= deadline) {
        r = { ...r, status: "timeout", detail: r.detail || "wait-timeout" };
        emit(r, 4);
        return;
      }
      emit(r, r.status === "done" ? 0 : r.status === "timeout" ? 4 : 0);
      return;
    }
    emit({ ok: false, status: "error", reason: "unknown-cmd: " + cmd }, 2);
  } catch (e) {
    emit({ ok: false, status: "error", reason: "exception", detail: e.message }, 2);
  } finally {
    c.close();
  }
}

main().catch((e) => {
  process.stdout.write(JSON.stringify({ ok: false, status: "error", reason: "fatal", detail: e && e.message ? e.message : String(e) }) + "\n");
  process.exitCode = 2;
});
