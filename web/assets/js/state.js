// ===== 主题初始化（默认：曜石鎏金 dark；可切：宣纸黛青 light） =====
function applyTheme(theme){
  document.documentElement.setAttribute('data-theme', theme);
  localStorage.setItem('wb_theme_epic', theme);
  const btn = document.getElementById('themeBtn');
  if(btn){
    btn.textContent = theme === 'light' ? '✦' : '📜';
    btn.title = theme === 'light' ? '当前：宣纸黛青（点击切换 曜石鎏金）' : '当前：曜石鎏金（点击切换 宣纸黛青）';
  }
}
applyTheme(localStorage.getItem('wb_theme_epic') || 'dark');

// ===== 统一配色与元数据 =====
const API_BASE = (new URLSearchParams(location.search).get('api')) || (location.port === '8096' ? location.origin : 'http://127.0.0.1:8096');
const AGENT_ORDER_DEFAULT = ['agent-1','agent-2','agent-3'];
const AGENT_META = {
   'agent-1': { id:'agent-1', name:'Agent-1', full:'Agent-1 · WorkBuddy', color:'blue',   mono:'A1' },
   'agent-2': { id:'agent-2', name:'Agent-2', full:'Agent-2 · QwenWork',  color:'amber',  mono:'A2' },
   'agent-3': { id:'agent-3', name:'Agent-3', full:'Agent-3 · DSH',       color:'purple', mono:'A3' },
  '':    { id:'',      name:'待分配', full:'待分配',          color:'gray',   mono:'?' }
};
// ===== 动态 Agent 注册表（T-20261222-008：泳道/下拉全部从 board.agents + /api/agents 动态渲染） =====
const AGENT_PALETTE = ['blue','amber','purple','green','red'];
const AGENT_MODE_LABEL = { builtin:'内置桥', cdp:'CDP', mcp:'MCP', cli:'CLI' };
function agentOrder(){
  const b = state.board;
  let ids = [];
  if(Array.isArray(state.agents) && state.agents.length) ids = state.agents.map(a => a.id);
  else if(b && b.agents) ids = Object.keys(b.agents);
  else ids = AGENT_ORDER_DEFAULT.slice();
  if(b && b.agents) for(const k of Object.keys(b.agents)) if(ids.indexOf(k) < 0) ids.push(k);
  return ids;
}
function agentDef(aid){
  if(!aid) return null;
  const list = Array.isArray(state.agents) ? state.agents : [];
  const d = list.find(a => a.id === aid) || null;
  const b = state.board && state.board.agents ? state.board.agents[aid] : null;
  if(d || b) return Object.assign({}, b || {}, d || {});
  return null;
}
function agentMeta(aid){
  if(!aid) return AGENT_META[''];
  const d = agentDef(aid) || { id: aid, name: aid };
  if(AGENT_META[aid] && aid !== ''){
    const m = Object.assign({}, AGENT_META[aid]);
    if(d.name && d.name !== AGENT_META[aid].full){
      m.full = d.name;
      m.name = d.name.length > 10 ? d.name.slice(0, 10) : d.name;
    }
    return m;
  }
  const idx = Math.max(0, agentOrder().indexOf(aid));
  const color = AGENT_PALETTE[idx % AGENT_PALETTE.length];
  const nm = String(d.name || aid);
  return { id: aid, name: nm.length > 10 ? nm.slice(0, 10) : nm, full: nm, color, mono: nm.slice(0, 1).toUpperCase() };
}
function modeBadgeHtml(mode){
  const m = String(mode || 'builtin').toLowerCase();
  const cls = m === 'cdp' ? 'mb-cdp' : m === 'mcp' ? 'mb-mcp' : m === 'cli' ? 'mb-cli' : 'mb-builtin';
  const label = m === 'cdp' ? 'CDP' : m === 'mcp' ? 'MCP' : m === 'cli' ? 'CLI' : '内置桥';
  return `<span class="mode-badge ${cls}">${label}</span>`;
}
function agentModeOf(aid){
  const d = agentDef(aid) || {};
  return String(d.mode || '').toLowerCase();
}
function agentCaps(aid){
  const b = state.board;
  const ag = (b && b.agents && b.agents[aid]) || {};
  const def = agentDef(aid) || {};
  const caps = Array.isArray(ag.capabilities) ? ag.capabilities : (Array.isArray(def.capabilities) ? def.capabilities : []);
  return caps.map(c => String(c).replace(/^@/, '')).filter(Boolean);
}
function reviewDecisionLabel(d){
  if(d === 'accept') return '通过';
  if(d === 'max_auto_retries') return '达上限·待人工';
  if(d === 'manual_required') return '待人工确认（评审异常）';
  if(d === 'reject') return '打回';
  return d || '未知';
}
function reviewDecisionCls(rv){
  if(!rv || !rv.auto) return '';
  if(rv.decision === 'accept') return 'auto-pass';
  if(rv.decision === 'max_auto_retries' || rv.decision === 'manual_required') return 'auto-hold';
  return 'auto-fail';
}
const STATUS = {
  blocked:      ['阻塞中', 'amber'],
  queued:       ['排队中', 'gray'],
  dispatching:  ['派发中', 'blue'],
  running:      ['进行中', 'blue'],
  needs_review: ['待验收', 'amber'],
  accepted:     ['已验收', 'green'],
  rejected:     ['已打回', 'amber'],
  done:         ['已完成', 'green'],
  failed:       ['失败',   'red'],
  cancelled:    ['已取消', 'gray'],
  skipped:      ['已跳过', 'gray']
};
const SSE_KINDS = ['agent.launched','coordinator.switched','dispatch.dispatching','dispatch.failed','dispatch.reply','dispatch.sent',
  'plan.clarifying','plan.confirmed','plan.invalid','plan.proposed','plan.rejected','plan.plain_reply','chat.reply',
  'receipt.manual','recovery.reconciled',
  'review.done','review.mode.changed','review.auto.started','review.auto.rule','review.auto.accepted','review.auto.rejected','review.auto.deferred','review.auto.contract',
  'task.blocked','task.cancelled','task.created','task.done','task.failed','task.requeued','task.retry','task.lock_waiting',
  'task.unblocked','task.updated','plan.summarized','summary.pushed','settings.summary_push.updated',
  'scheduler.state.changed','task.routed','task.recovered','task.skipped','task.log','task.aborted',
  'task.contract_blocked','contract.created','contract.updated','contract.deleted',
  'project.created','project.updated','project.deleted','memory.updated','memory.compiled',
  'remediate.settings.changed','remediate.triggered','remediate.plan.created','remediate.plan.draft','remediate.draft_created',
  'remediate.auto_dispatched','remediate.budget_exhausted','remediate.downgraded','remediate.failed','remediate.busy_backoff',
  'remediate.skipped','remediate.deduped'];

const state = {
  projects: [],
  activeProject: (() => { try{ return localStorage.getItem('wb_active_project_v1') || 'default'; }catch(e){ return 'default'; } })(),
  projectModal: { editing: null },
  memory: { projectId: null, pages: [], selectedSlug: null, selectedPage: null, log: [], lint: null, search: '', editMode: false, compiling: false, memoryDir: '' },
  storageStatus: null,
  analyticsOverview: null,
  attachments: [],
  filter: 'all',
  search: '',
  selectedTaskId: null,
  expandedLanes: {},
  expandedPlans: {},
  board: null,
  health: null,
  agents: [],
  agentModal: { editing: null, mode: 'cdp', mcpTools: [] },
  cliPresets: [],
  reviewMode: { mode: 'manual', max_auto_retries: 2 },
  remediateSettings: { mode: 'draft', max_remediate_rounds: 2 },
  remediateBusy: {},
  maxConcurrent: 4,
  taskLogs: {},
  summaryPush: { mode: 'off' },
  schedulerPaused: false,
  launchers: {},
  launching: {},
  chat: [],
  sendMode: 'chat',
  planUi: {},
  accChecked: {},
  reviewNotes: {},
  manualDraft: {},
  sseOpen: false,
  sseLast: null,
  loadError: null,
  activeView: 'dag',
  dagScope: 'active',
  lockWindow: 'today',
  expandedSummaries: {},
  msgForceBottom: false,
  showLockArcs: true,
  pan: { x: 0, y: 0, scale: 1 },
  dagPositions: {},
  dagFitted: false,
  dagDragging: false,
  pulsingEdges: new Set(),
  taskPanelOpen: false,
  preflight: { planId: null, loading: false, data: null, error: null, sig: '', timer: null },
  contracts: [],
  contractRuns: {},
  contractModal: { editing: null },
  liveHints: {},
  liveReview: {},
  lockWaitSince: {}
};

const $ = s => document.querySelector(s);
function esc(s){ return String(s==null?'':s).replace(/&/g,'&amp;').replace(/</g,'&lt;').replace(/>/g,'&gt;').replace(/"/g,'&quot;').replace(/'/g,'&#39;'); }
function toast(msg, type){
  const t=$('#toast'); t.textContent=msg;
  const kind = type || (/失败|错误|无法|不可用|未通过|拦截|未启用/.test(msg) ? 'err' : (/已|成功|完成|通过/.test(msg) ? 'ok' : ''));
  t.className = 'toast on' + (kind ? ' ' + kind : '');
  clearTimeout(t._h); t._h=setTimeout(()=>t.classList.remove('on'), kind === 'err' ? 4800 : 3200);
}

// ===== 本地对话持久化（刷新不丢） =====
const CHAT_KEY = 'wb_chat_v1';
const HIDDEN_PLANS_KEY = 'wb_hidden_plans_v1';
const HIDDEN_SUMMARIES_KEY = 'wb_hidden_summaries_v1';
const hiddenPlans = new Set();
const hiddenSummaries = new Set();
function chatKeyFor(pid){ return CHAT_KEY + ':' + (pid || 'default'); }
function activeProjectForCreate(){ return (state.activeProject && state.activeProject !== 'all') ? state.activeProject : 'default'; }
function saveChat(){ try{ localStorage.setItem(chatKeyFor(state.activeProject), JSON.stringify(state.chat.slice(-200))); }catch(e){} }
function loadChatFor(pid){
  try{
    let raw = localStorage.getItem(chatKeyFor(pid));
    if(!raw && (pid === 'default' || pid === 'all')) raw = localStorage.getItem(CHAT_KEY);
    const saved = JSON.parse(raw || '[]');
    state.chat = Array.isArray(saved) ? saved : [];
  }catch(e){ state.chat = []; }
}
loadChatFor(state.activeProject);
function saveHiddenPlans(){ try{ localStorage.setItem(HIDDEN_PLANS_KEY, JSON.stringify(Array.from(hiddenPlans))); }catch(e){} }
try{ const saved = JSON.parse(localStorage.getItem(HIDDEN_PLANS_KEY) || '[]'); if(Array.isArray(saved)) saved.forEach(id => hiddenPlans.add(String(id))); }catch(e){}
function saveHiddenSummaries(){ try{ localStorage.setItem(HIDDEN_SUMMARIES_KEY, JSON.stringify(Array.from(hiddenSummaries))); }catch(e){} }
try{ const saved = JSON.parse(localStorage.getItem(HIDDEN_SUMMARIES_KEY) || '[]'); if(Array.isArray(saved)) saved.forEach(id => hiddenSummaries.add(String(id))); }catch(e){}
function pushUser(text, time, attachments){
  const rec = { role:'user', text, time: time || nowHM(), ts: Date.now() };
  if(Array.isArray(attachments) && attachments.length) rec.attachments = attachments.slice();
  state.chat.push(rec);
  saveChat();
}
function setPending(on){
  state.pending = on ? Date.now() : null;
  renderMsgs();
  const box = $('#msgs'); box.scrollTop = box.scrollHeight;
  if(!on) autoGrow();
}

// ===== 实时动态流光状态标签：renderLiveStatus(kind, opts) + 1s 原地计时（不整页重绘） =====
const LIVE_META = {
  commander:      { label: '推演中', tone: 'lv-mint' },
  commander_plan: { label: 'Working · 正在生成方案', tone: 'lv-mint' },
  dispatching:    { label: '派发中', tone: 'lv-blue' },
  running:        { label: '执行中', tone: 'lv-blue' },
  waiting_lock:   { label: '等锁排队中', tone: 'lv-amber' },
  auto_review:    { label: '自动验收中', tone: 'lv-mint' }
};
const LIVE_ALIAS = {
  pending: 'commander', thinking: 'commander',
  working: 'commander_plan', plan: 'commander_plan', plan_generating: 'commander_plan',
  reviewing: 'auto_review', review_auto: 'auto_review',
  waiting: 'waiting_lock', lock_waiting: 'waiting_lock'
};
function parseLiveMs(v){
  if(v == null || v === '') return 0;
  if(typeof v === 'number') return v > 0 && v < 1e11 ? v * 1000 : v;
  const n = Number(v);
  if(!isNaN(n) && String(v).trim() !== '') return n > 0 && n < 1e11 ? n * 1000 : n;
  const p = Date.parse(v);
  return isNaN(p) ? 0 : p;
}
function fmtLiveText(label, sinceMs){
  const base = parseLiveMs(sinceMs) || Date.now();
  const sec = Math.max(0, Math.floor((Date.now() - base) / 1000));
  return String(label) + ' · ' + sec + 's';
}
function isTaskAutoReviewing(t){
  if(!t) return false;
  if(t.auto_reviewing === true || t.status === 'reviewing') return true;
  if(t.status !== 'needs_review') return false;
  const atts = t.attempts || [];
  const last = atts.length ? atts[atts.length - 1] : null;
  if((last && last.review) || t.review) return false;
  const rt = state.liveReview && state.liveReview[t.id];
  if(rt && (Date.now() - rt) < 180000) return true;
  const mode = (state.reviewMode && state.reviewMode.mode) || 'manual';
  return mode !== 'manual' && !!(last && last.result);
}
function taskLiveKind(t){
  if(!t) return null;
  const st = String(t.status || '');
  const hint = state.liveHints && state.liveHints[t.id];
  if(hint && (Date.now() - hint.at) < 15000){
    if(hint.kind === 'waiting_lock' || LIVE_META[hint.kind]) return hint.kind;
    if(hint.stop) return null;
  }
  if(st === 'waiting_lock' || (t.lock_waiting && ['queued','blocked','rejected'].indexOf(st) >= 0)) return 'waiting_lock';
  if(st === 'dispatching') return 'dispatching';
  if(st === 'running') return 'running';
  if(isTaskAutoReviewing(t)) return 'auto_review';
  return null;
}
function taskLiveSince(t, kind){
  if(!t) return Date.now();
  const atts = t.attempts || [];
  const last = atts.length ? atts[atts.length - 1] : null;
  const hint = state.liveHints && state.liveHints[t.id];
  if(hint && hint.kind === kind && hint.since) return hint.since;
  if(kind === 'waiting_lock'){
    return (state.lockWaitSince && state.lockWaitSince[t.id]) || Date.parse(t.updated_at || t.created_at) || Date.now();
  }
  if(kind === 'auto_review'){
    return (state.liveReview && state.liveReview[t.id])
      || Date.parse((last && last.result && last.result.received_at) || t.updated_at || '') || Date.now();
  }
  if(kind === 'dispatching' || kind === 'running'){
    return Date.parse((last && last.sent_at) || t.updated_at || t.created_at || '') || Date.now();
  }
  return Date.now();
}
function renderLiveStatus(kind, opts){
  opts = opts || {};
  if(kind && typeof kind === 'object'){ opts = Object.assign({ task: kind }, opts); kind = taskLiveKind(opts.task) || opts.task.status; }
  if(opts.task && (kind == null || kind === 'task' || kind === 'auto')){
    const tk = taskLiveKind(opts.task);
    if(tk) kind = tk;
    else kind = opts.task.status;
  }
  const raw = String(kind || '');
  const k = LIVE_ALIAS[raw] || raw;
  const forAttr = opts.forId ? ' data-live-badge-for="' + esc(opts.forId) + '"' : '';
  const meta = LIVE_META[k];
  if(meta && !(opts.task && k === 'auto_review' && !isTaskAutoReviewing(opts.task))){
    const label = opts.label || meta.label;
    const sinceMs = parseLiveMs(opts.since) || Date.now();
    const tone = opts.tone || meta.tone;
    const idAttr = opts.id ? ' id="' + esc(opts.id) + '"' : '';
    const span = '<span' + idAttr + ' class="live-shimmer ' + tone + '" data-live-since="' + Math.round(sinceMs) + '" data-live-label="' + esc(label) + '" data-live-kind="' + esc(k) + '">' + esc(fmtLiveText(label, sinceMs)) + '</span>';
    if(opts.pill === false) return span;
    return '<span class="live-pill ' + tone + '"' + forAttr + ' data-live-kind="' + esc(k) + '"><i class="live-dot" aria-hidden="true"></i>' + span + '</span>';
  }
  if(k === 'idle') return '<span class="pill green"' + forAttr + ' data-live-static="idle">空闲待命</span>';
  if(k === 'offline') return '<span class="pill red"' + forAttr + ' data-live-static="offline">离线</span>';
  const st = STATUS[raw] || [opts.label || raw || '未知', 'gray'];
  const label = opts.label || st[0];
  const color = opts.color || st[1] || 'gray';
  return '<span class="pill ' + color + '"' + forAttr + ' data-live-static="' + esc(raw) + '">' + esc(label) + '</span>';
}
function taskRemediatePlanId(t){
  if(!t) return '';
  const atts = t.attempts || [];
  for(let i = atts.length - 1; i >= 0; i--){
    const rv = atts[i] && atts[i].review;
    if(rv && (rv.remediate_plan_id || rv.decision === 'remediate_triggered')){
      return String(rv.remediate_plan_id || '已触发');
    }
  }
  const r = String(t.reason || '');
  const m = r.match(/^remediate_triggered:\s*(\S+)/i);
  return m ? m[1] : '';
}
function taskStatusBadgeHtml(t, opts){
  if(!t) return renderLiveStatus('idle', opts);
  const lk = taskLiveKind(t);
  const o = Object.assign({ forId: t.id }, opts || {});
  if(lk) return renderLiveStatus(lk, Object.assign(o, { since: taskLiveSince(t, lk) }));
  if(t.status === 'rejected' && taskRemediatePlanId(t)){
    return renderLiveStatus(t.status, Object.assign(o, { label: '已转补救', color: 'amber' }));
  }
  const st = STATUS[t.status] || [t.status, 'gray'];
  return renderLiveStatus(t.status, Object.assign(o, { label: st[0], color: st[1] }));
}
function tickLiveStatus(){
  const now = Date.now();
  document.querySelectorAll('[data-live-since]').forEach(el => {
    const since = parseLiveMs(el.getAttribute('data-live-since'));
    if(!since) return;
    const label = el.getAttribute('data-live-label') || '执行中';
    const sec = Math.max(0, Math.floor((now - since) / 1000));
    const next = label + ' · ' + sec + 's';
    if(el.textContent !== next) el.textContent = next;
  });
}
function handleLiveSseHint(evType, taskId, pl){
  if(!taskId) return;
  const now = Date.now();
  state.liveHints = state.liveHints || {};
  state.liveReview = state.liveReview || {};
  state.lockWaitSince = state.lockWaitSince || {};
  let optimistic = null;
  if(evType === 'dispatch.dispatching'){
    state.liveHints[taskId] = { kind: 'dispatching', since: now, at: now };
    optimistic = 'dispatching';
  }else if(evType === 'dispatch.sent'){
    state.liveHints[taskId] = { kind: 'running', since: now, at: now };
    optimistic = 'running';
  }else if(evType === 'task.lock_waiting'){
    state.lockWaitSince[taskId] = now;
    state.liveHints[taskId] = { kind: 'waiting_lock', since: now, at: now };
    if(state.board && Array.isArray(state.board.tasks)){
      const bt = state.board.tasks.find(x => x.id === taskId);
      if(bt) bt.lock_waiting = true;
    }
  }else if(evType === 'review.auto.started'){
    const mode = pl.mode || (state.reviewMode && state.reviewMode.mode) || 'manual';
    if(mode !== 'manual'){
      state.liveReview[taskId] = now;
      state.liveHints[taskId] = { kind: 'auto_review', since: now, at: now };
    }else{
      delete state.liveReview[taskId];
      state.liveHints[taskId] = { kind: 'needs_review', stop: true, at: now };
    }
  }else if(evType === 'task.done' || evType === 'task.failed' || evType === 'task.cancelled' || evType === 'task.skipped' || evType === 'dispatch.failed'){
    const map = { 'task.done': 'done', 'task.failed': 'failed', 'task.cancelled': 'cancelled', 'task.skipped': 'skipped', 'dispatch.failed': 'failed' };
    const st = map[evType];
    delete state.liveReview[taskId]; delete state.lockWaitSince[taskId];
    state.liveHints[taskId] = { kind: st, stop: true, at: now };
    optimistic = st;
  }else if(evType === 'review.done' || evType === 'review.auto.accepted' || evType === 'review.auto.rejected' || evType === 'review.auto.deferred' || evType === 'task.requeued' || evType === 'task.retry'){
    delete state.liveReview[taskId];
    if(evType !== 'task.requeued' && evType !== 'task.retry') state.liveHints[taskId] = { kind: 'review_settled', stop: true, at: now };
    else { delete state.liveHints[taskId]; optimistic = 'queued'; }
  }else if(evType === 'dispatch.reply'){
    delete state.liveReview[taskId];
  }
  if(optimistic && state.board && Array.isArray(state.board.tasks)){
    const bt = state.board.tasks.find(x => x.id === taskId);
    if(bt) bt.status = optimistic;
  }
  // 原地替换该任务在任务卡/抽屉/编队里的状态徽标，不动其它 DOM 节点
  const sel = '[data-live-badge-for="' + String(taskId).replace(/"/g, '') + '"]';
  document.querySelectorAll(sel).forEach(node => {
    const bt = getTask(taskId);
    if(bt) node.outerHTML = taskStatusBadgeHtml(bt);
  });
  if(typeof renderDag === 'function' && state.activeView === 'dag' && !state.dagDragging){
    const curK = taskLiveKind(getTask(taskId));
    const hasSvgLive = document.querySelector('[data-svg-live-tid="' + String(taskId).replace(/"/g, '') + '"]');
    if((curK && !hasSvgLive) || (!curK && hasSvgLive)) renderDag();
  }
  if(state.activeView === 'fleet' && typeof renderLanes === 'function') renderLanes();
}
window.renderLiveStatus = renderLiveStatus;
window.tickLiveStatus = tickLiveStatus;
window.taskLiveKind = taskLiveKind;
window.taskStatusBadgeHtml = taskStatusBadgeHtml;
window.taskLiveSince = taskLiveSince;
window.handleLiveSseHint = handleLiveSseHint;
setInterval(tickLiveStatus, 1000);

// ===== 轻量 Markdown 渲染（先转义再排版，安全） =====
function mdRender(src){
  const blocks = [];
  let s = String(src == null ? '' : src).replace(/```[\w-]*\n?([\s\S]*?)```/g, (m, code) => {
    blocks.push(code.replace(/\n$/, ''));
    return '\n\u0000' + (blocks.length - 1) + '\u0000\n';
  });
  s = esc(s);
  const inline = t => t
    .replace(/`([^`\n]+)`/g, '<code>$1</code>')
    .replace(/\*\*([^*\n]+)\*\*/g, '<b>$1</b>');
  let out = '', list = null, para = [], bq = [];
  const flushP = () => { if(para.length){ out += '<p>' + inline(para.join('<br>')) + '</p>'; para = []; } };
  const flushL = () => { if(list){ out += '</' + list + '>'; list = null; } };
  const flushB = () => { if(bq.length){ out += '<blockquote><p>' + inline(bq.join('<br>')) + '</p></blockquote>'; bq = []; } };
  const flushAll = () => { flushP(); flushL(); flushB(); };
  const lines = s.split('\n');
  const parseCells = (row) => row.trim().replace(/^\|/, '').replace(/\|$/, '').split('|').map(c => c.trim());
  const isSepRow = (row) => /^\s*\|?(\s*:?-{2,}:?\s*\|)+\s*:?-{2,}:?\s*\|?\s*$/.test(row);
  for(let idx = 0; idx < lines.length; idx++){
    const ln = lines[idx];
    let m;
    if((m = ln.match(/^\u0000(\d+)\u0000$/))){ flushAll(); out += '<pre><code>' + esc(blocks[+m[1]]) + '</code></pre>'; continue; }
    if((m = ln.match(/^\s{0,3}(#{1,4})\s+(.+)$/))){ flushAll(); const lv = m[1].length <= 2 ? 2 : (m[1].length === 3 ? 3 : 4); out += '<h' + lv + '>' + inline(m[2]) + '</h' + lv + '>'; continue; }
    // 引用块（> 开头连续行合并为一个 blockquote）
    if((m = ln.match(/^\s{0,3}&gt;\s?(.*)$/))){ flushP(); flushL(); bq.push(m[1]); continue; }
    // GFM 表格解析
    if(ln.includes('|') && idx + 1 < lines.length && isSepRow(lines[idx + 1])){
      flushAll();
      const ths = parseCells(ln);
      let tbl = '<div class="md-tbl-wrap"><table><thead><tr>' + ths.map(h => '<th>' + inline(h) + '</th>').join('') + '</tr></thead><tbody>';
      idx += 2;
      while(idx < lines.length && lines[idx].trim() && lines[idx].includes('|')){
        const tds = parseCells(lines[idx]);
        tbl += '<tr>' + ths.map((_, ci) => '<td>' + inline(tds[ci] || '') + '</td>').join('') + '</tr>';
        idx++;
      }
      idx--;
      tbl += '</tbody></table></div>';
      out += tbl;
      continue;
    }
    if((m = ln.match(/^\s*[-*•]\s+(.+)$/))){ flushP(); flushB(); if(list !== 'ul'){ flushL(); out += '<ul>'; list = 'ul'; } out += '<li>' + inline(m[1]) + '</li>'; continue; }
    if((m = ln.match(/^\s*\d+(?:[.)]\s+|、\s*)(.+)$/))){ flushP(); flushB(); if(list !== 'ol'){ flushL(); out += '<ol>'; list = 'ol'; } out += '<li>' + inline(m[1]) + '</li>'; continue; }
    if(!ln.trim()){ flushAll(); continue; }
    flushL(); flushB(); para.push(ln);
  }
  flushAll();
  return out;
}
function fmtTime(iso){
  if(!iso) return '';
  const d = new Date(iso);
  if(isNaN(d.getTime())) return String(iso).slice(0,16);
  const p = n => String(n).padStart(2,'0');
  return `${p(d.getHours())}:${p(d.getMinutes())}`;
}
function fmtDateTime(iso){
  if(!iso) return '';
  const d = new Date(iso);
  if(isNaN(d.getTime())) return String(iso);
  const p = n => String(n).padStart(2,'0');
  return `${d.getFullYear()}-${p(d.getMonth()+1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}:${p(d.getSeconds())}`;
}
function accText(a){ return typeof a === 'string' ? a : (a && a.text) ? a.text : JSON.stringify(a); }
function accAuto(a){
  if(a && typeof a === 'object' && a.check){
    return '自动: ' + (a.check.type || 'check');
  }
  return '人工核对';
}
// 自动核验结果：按验收标准索引取最近轮次 review.checks 里对应条目
function autoCheckFor(att, idx, accList){
  const rv = att && att.review;
  if(!rv) return null;
  const list = [].concat(
    Array.isArray(rv.checks) ? rv.checks : [],
    Array.isArray(rv.coordinator_checks) ? rv.coordinator_checks : [],
    Array.isArray(rv.rule_checks) ? rv.rule_checks : []
  );
  if(!list.length) return null;
  const task = getTask(state.selectedTaskId) || {};
  const acc = accList || task.acceptance || [];
  const target = accText(acc[idx]);
  for(const c of list){
    if(!c) continue;
    if(c.index === idx) return c;
    if(c.item != null && String(c.item) === target) return c;
  }
  return list[idx] || null;
}
function autoVerifierLabel(review){
  if(!review || !review.auto) return '';
  if(review.by) return review.by;                       // auto:rule / auto:coordinator
  if(review.coordinator_id) return 'coordinator:' + review.coordinator_id;
  return 'auto-verifier';
}
function autoCheckMark(c){
  if(!c) return '<span class="auto-mark wait">待核验</span>';
  const tip = c.detail || c.reason || '';
  return c.ok
    ? `<span class="auto-mark pass" title="${esc(tip)}">✓ 自动通过</span>`
    : `<span class="auto-mark fail" title="${esc(tip)}">✗ 自动失败</span>`;
}
function reviewChecksHtml(review){
  const list = [].concat(
    (review && review.checks) || [],
    (review && review.coordinator_checks) || [],
    (review && review.rule_checks) || []
  );
  if(!list.length) return '';
  return `<div class="rv-checks">` + list.map(c =>
    `<div><span class="${c.ok ? 'ck-ok' : 'ck-no'}">${c.ok ? '✓' : '✗'}</span> ${esc(accText(c.item || c.type || ''))}${(c.detail || c.reason) ? ' · ' + esc(c.detail || c.reason) : ''}</div>`
  ).join('') + `</div>`;
}

async function api(path, opts){
  opts = opts || {};
  const init = { method: opts.method || 'GET', headers: Object.assign({'Accept':'application/json'}, opts.headers||{}) };
  if(opts.body !== undefined){
    init.headers['Content-Type'] = 'application/json';
    init.body = JSON.stringify(opts.body);
  }
  let res;
  try { res = await fetch(API_BASE + path, init); }
  catch(e){ const err = new Error('无法连接编排服务 ' + API_BASE); err.status = 0; err.data = null; throw err; }
  let data = null;
  const txt = await res.text();
  try { data = txt ? JSON.parse(txt) : null; } catch(e){ data = { raw: txt }; }
  if(!res.ok){
    const msg = data && (data.error || data.detail) ? (data.error || data.detail) : ('HTTP ' + res.status);
    const err = new Error(msg); err.status = res.status; err.data = data; throw err;
  }
  return data;
}

// ===== 数据刷新 =====
let refreshTimer = null;
function scheduleRefresh(delay){
  clearTimeout(refreshTimer);
  refreshTimer = setTimeout(() => { refresh(); }, delay == null ? 120 : delay);
}
async function refresh(opts){
  const fresh = !!(opts && opts.fresh);
  const qs = [];
  if(fresh) qs.push('fresh=1');
  if(state.activeProject && state.activeProject !== 'all') qs.push('project_id=' + encodeURIComponent(state.activeProject));
  const q = qs.length ? ('?' + qs.join('&')) : '';
  const lq = fresh ? '?fresh=1' : '';
  try{
    // 合并 6 路请求为 2 路：/api/board 已携带 review_mode / summary_push / agents_list / service_ok / projects
    const needPresets = fresh || !(state.cliPresets && state.cliPresets.length);
    const [board, lres, cres, presetsRes] = await Promise.all([
      api('/api/board' + q),
      api('/api/launchers' + lq).catch(() => ({ launchers: {} })),
      api('/api/contracts').catch(() => ({ contracts: [] })),
      needPresets ? api('/api/agents/cli-presets' + lq).catch(() => ({ presets: [] })) : Promise.resolve(null)
    ]);
    state.board = board;
    // 清理已被权威 board 覆盖或超期的 SSE 临时活跃提示
    const _nowMs = Date.now();
    Object.keys(state.liveHints || {}).forEach(tid => {
      const h = state.liveHints[tid];
      if(!h || (_nowMs - h.at) > 15000){ delete state.liveHints[tid]; return; }
      const bt = (board.tasks || []).find(t => t.id === tid);
      if(!bt) return;
      if(h.kind === 'done' || h.kind === 'failed' || h.kind === 'cancelled' || h.kind === 'skipped'){
        if(bt.status === h.kind) delete state.liveHints[tid];
      }else if(bt.status === h.kind || (h.kind === 'auto_review' && bt.status !== 'needs_review')) delete state.liveHints[tid];
    });
    Object.keys(state.liveReview || {}).forEach(tid => {
      const bt = (board.tasks || []).find(t => t.id === tid);
      if(!bt || bt.status !== 'needs_review') delete state.liveReview[tid];
    });
    Object.keys(state.lockWaitSince || {}).forEach(tid => {
      const bt = (board.tasks || []).find(t => t.id === tid);
      if(!bt || !bt.lock_waiting) delete state.lockWaitSince[tid];
    });
    if(board && Array.isArray(board.projects)) state.projects = board.projects;
    if(state.activeProject !== 'all' && state.projects.length && !state.projects.some(p => p.id === state.activeProject)){
      state.activeProject = 'default';
      try{ localStorage.setItem('wb_active_project_v1', 'default'); }catch(e){}
    }
    state.contracts = (cres && Array.isArray(cres.contracts)) ? cres.contracts : [];
    if(presetsRes && Array.isArray(presetsRes.presets) && presetsRes.presets.length){
      state.cliPresets = presetsRes.presets;
      renderCliPresetOptions();
    }
    state.health = { ok: board && board.service_ok !== false };
    if(board && Array.isArray(board.agents_list)) state.agents = board.agents_list;
    else if(board && board.agents_list && Array.isArray(board.agents_list.agents)) state.agents = board.agents_list.agents;
    state.launchers = (lres && lres.launchers) || {};
    if(board && board.review_mode && board.review_mode.mode) state.reviewMode = board.review_mode;
    if(board && board.summary_push && board.summary_push.mode) state.summaryPush = board.summary_push;
    if(board && board.remediate_settings && board.remediate_settings.mode) state.remediateSettings = board.remediate_settings;
    state.schedulerPaused = !!(board && board.scheduler_paused);
    if(board && board.max_concurrent_running != null) state.maxConcurrent = Number(board.max_concurrent_running);
    renderMaxConcurrent();
    state.loadError = null;
    if(state.activeView === 'commander') state.msgForceBottom = true;
    renderAll();
  }catch(e){
    state.loadError = e.message;
    renderTop();
    if(!state.board){
      $('#taskList').innerHTML = `<div class="msg sys">无法连接编排服务：${esc(e.message)}</div>`;
    }
  }
}
function getTask(id){ return state.board ? state.board.tasks.find(t => t.id === id) : null; }
function getPlan(id){ return state.board ? state.board.plans.find(p => p.id === id) : null; }

function renderAll(){
  renderTop();
  renderAgentSelect();
  renderContractSelects();
  const ae = document.activeElement;
  const typing = (el) => !!(ae && ae.closest && ae.closest(el) && (ae.tagName === 'INPUT' || ae.tagName === 'TEXTAREA'));
  const v = state.activeView || 'dag';
  if(v === 'dag'){
    renderDag();
    renderDockRoute();
    if(state.taskPanelOpen) renderTasks();
  }else if(v === 'commander'){
    if(!typing('#msgs')) renderMsgs();
    renderPreflight();
  }else if(v === 'fleet'){
    renderLanes();
  }else if(v === 'locks'){
    renderLocksView();
  }else if(v === 'policies'){
    renderContracts();
    renderTemplates();
    renderMaxConcurrent();
    if(typeof renderStorageStack === 'function') renderStorageStack();
  }
  if(state.selectedTaskId && !typing('#drawer')) renderDrawer();
}

window.pickLocalDir = async (inputId, title, fromInputClick) => {
  const el = document.getElementById(inputId);
  if(!el) return;
  if(fromInputClick){
    const until = Number(el.dataset.manualEditUntil || 0);
    if(until && Date.now() < until) return;
  }
  if(state._pickingDir){
    toast('目录选择窗口已打开，请先在系统弹窗中完成或取消', 'err');
    return;
  }
  state._pickingDir = true;
  const btn = document.getElementById(inputId + 'PickBtn');
  const origTxt = btn ? btn.textContent : '';
  if(btn){ btn.disabled = true; btn.textContent = '选择中…'; }
  try{
    const res = await api('/api/fs/pick-dir', {
      method: 'POST',
      body: { initial_dir: (el.value || '').trim(), title: title || '选择工作目录' }
    });
    if(res && res.path){
      el.value = res.path;
      delete el.dataset.manualEditUntil;
      el.dispatchEvent(new Event('input', { bubbles: true }));
      el.dispatchEvent(new Event('change', { bubbles: true }));
      toast('已选择目录：' + res.path, 'ok');
    } else if(fromInputClick){
      // 取消选择后允许直接手动输入/粘贴，失焦时恢复点击唤起
      el.dataset.manualEditUntil = String(Date.now() + 15000);
      if(!el._pickBlurBound){
        el._pickBlurBound = true;
        el.addEventListener('blur', () => { delete el.dataset.manualEditUntil; });
      }
      el.focus();
    }
  }catch(e){
    toast('打开本地目录选择器失败：' + e.message, 'err');
  }finally{
    state._pickingDir = false;
    if(btn){ btn.disabled = false; btn.textContent = origTxt || '📁 选择'; }
  }
};


