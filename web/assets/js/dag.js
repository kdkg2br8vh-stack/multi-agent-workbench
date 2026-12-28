// ===== v4 控制塔：五视图 / 神经突触 DAG / Pre-Flight / 锁审计 / 模板 / 命令面板 =====
const DAG_NODE_W = 236;
const DAG_NODE_H = 106;
const DAG_GAP_X = 170;
const DAG_GAP_Y = 78;
const DAG_PAD = 60;
const DAG_STATUS = {
  done:         { label: '已验收', color: 'var(--green)', cls: 'st-done' },
  accepted:     { label: '已验收', color: 'var(--green)', cls: 'st-done' },
  skipped:      { label: '已跳过', color: 'var(--muted)', cls: 'st-done' },
  running:      { label: '执行中', color: 'var(--blue)', cls: 'st-running' },
  dispatching:  { label: '派发中', color: 'var(--blue)', cls: 'st-running' },
  needs_review: { label: '待验收', color: 'var(--gold)', cls: 'st-waiting_lock' },
  waiting_lock: { label: '等路径锁', color: 'var(--amber)', cls: 'st-waiting_lock' },
  queued:       { label: '排队中', color: 'var(--amber)', cls: 'st-waiting_lock' },
  blocked:      { label: '等待依赖', color: 'var(--muted)', cls: 'st-blocked' },
  failed:       { label: '待干预', color: 'var(--red)', cls: 'st-failed' },
  cancelled:    { label: '已取消', color: 'var(--muted)', cls: 'st-blocked' },
  rejected:     { label: '已打回', color: 'var(--amber)', cls: 'st-waiting_lock' }
};
const DAG_SATISFIED = s => s === 'done' || s === 'accepted' || s === 'skipped';

const DAG_POS_KEY = 'wb_dag_pos_v4_v11';
try{
  const savedPos = JSON.parse(localStorage.getItem(DAG_POS_KEY) || '{}');
  if(savedPos && typeof savedPos === 'object' && !Array.isArray(savedPos)) state.dagPositions = savedPos;
}catch(e){}
function saveDagPositions(){
  try{ localStorage.setItem(DAG_POS_KEY, JSON.stringify(state.dagPositions || {})); }catch(e){}
}

function switchView(view){
  const valid = ['dag','commander','fleet','locks','policies','memory'];
  if(valid.indexOf(view) < 0) view = 'dag';
  state.activeView = view;
  document.querySelectorAll('.nav-btn').forEach(b => b.classList.toggle('active', b.dataset.view === view));
  document.querySelectorAll('.view').forEach(v => v.classList.toggle('active', v.id === 'view-' + view));
  if(view === 'dag'){
    renderDag();
    renderDockRoute();
    if(state.taskPanelOpen) renderTasks();
    if(!state.dagFitted && dagVisibleTasks().length){ state.dagFitted = true; setTimeout(() => resetDagView(), 0); }
    else applyDagTransform();
  }
  if(view === 'commander'){ state.msgForceBottom = true; renderMsgs(); renderPreflight(); }
  if(view === 'fleet') renderLanes();
  if(view === 'locks') renderLocksView();
  if(view === 'policies'){ renderContracts(); renderTemplates(); renderMaxConcurrent(); if(typeof renderStorageStack === 'function') renderStorageStack(); }
  if(view === 'memory') loadProjectMemory();
  try{ localStorage.setItem('wb_view_v4', view); }catch(e){}
}
window.switchView = switchView;

window.toggleTaskPanel = (force) => {
  const el = $('#taskPanel'); if(!el) return;
  const next = typeof force === 'boolean' ? force : !el.classList.contains('open');
  el.classList.toggle('open', next);
  state.taskPanelOpen = next;
  if(next) renderTasks();
  const btn = $('#toggleTaskPanelBtn');
  if(btn) btn.classList.toggle('primary', next);
};

// ---------- 神经突触 DAG：分层布局 / 渲染 / 拖拽 / 缩放 ----------
function _expandWithRemediateLineage(selected, pool){
  const plans = (state.board && state.board.plans) || [];
  const planById = new Map(plans.map(p => [p.id, p]));
  const poolById = new Map(pool.map(t => [t.id, t]));
  const seen = new Set(selected.map(t => t.id));
  const out = selected.slice();
  const add = (t) => { if(t && !seen.has(t.id)){ seen.add(t.id); out.push(t); return true; } return false; };
  // 反向与正向扩展同一补救链及其直接上游依赖，确保 V11 双轨菱形汇合链完整不截断
  let changed = true, guard = 0;
  while(changed && guard++ < 8){
    changed = false;
    out.slice().forEach(t => {
      const p = t.plan_id ? planById.get(t.plan_id) : null;
      if(p && p.source === 'auto_remediate'){
        if(p.source_task_id && add(poolById.get(p.source_task_id))) changed = true;
        if(p.root_task_id && add(poolById.get(p.root_task_id))) changed = true;
      }
      const rpid = (typeof taskRemediatePlanId === 'function') ? taskRemediatePlanId(t) : '';
      if(rpid){
        pool.forEach(x => { if(x.plan_id === rpid && add(x)) changed = true; });
      }
      plans.forEach(pl => {
        if(pl.source === 'auto_remediate' && (pl.source_task_id === t.id || pl.root_task_id === t.id)){
          pool.forEach(x => { if(x.plan_id === pl.id && add(x)) changed = true; });
        }
      });
    });
  }
  // 补齐链上根节点的上游依赖（例如 T-20261226-003 -> T-002 -> T-001）
  changed = true; guard = 0;
  while(changed && guard++ < 6){
    changed = false;
    out.slice().forEach(t => {
      (t.deps || []).forEach(d => { if(add(poolById.get(d))) changed = true; });
    });
  }
  return out;
}
function dagVisibleTasks(){
  const all = (state.board && state.board.tasks) || [];
  const scope = state.dagScope || 'active';
  if(scope === 'all') return all.slice();
  // 非全量视图默认过滤零执行已取消的测试废单，保持画布清爽
  const clean = all.filter(t => !(t.status === 'cancelled' && !(t.attempts && t.attempts.length)));
  if(scope === 'today'){
    const now = new Date();
    const dayStart = new Date(now.getFullYear(), now.getMonth(), now.getDate()).getTime();
    const dayEnd = dayStart + 86400000;
    const picked = clean.filter(t => {
      const c = Date.parse(t.created_at) || 0;
      const u = Date.parse(t.updated_at) || c;
      return (c >= dayStart && c < dayEnd) || (u >= dayStart && u < dayEnd);
    });
    return _expandWithRemediateLineage(picked, clean);
  }
  if(scope.indexOf('plan:') === 0){
    const pid = scope.slice(5);
    return _expandWithRemediateLineage(all.filter(t => t.plan_id === pid), all);
  }
  // active：活跃任务 + 最近 6 条（按创建时间倒序取最新）
  const ACTIVE = new Set(['running','dispatching','needs_review','waiting_lock','queued','blocked','failed','rejected']);
  const active = clean.filter(t => ACTIVE.has(t.status));
  const recent = clean.slice().sort((a, b) => String(b.created_at || '').localeCompare(String(a.created_at || ''))).slice(0, 6);
  const seen = new Set(); const out = [];
  active.concat(recent).forEach(t => { if(!seen.has(t.id)){ seen.add(t.id); out.push(t); } });
  return _expandWithRemediateLineage(out, clean);
}
function dagScopeLabel(){
  const sc = state.dagScope || 'active';
  if(sc === 'active') return '活跃 + 最近 6 条';
  if(sc === 'today') return '今日任务';
  if(sc === 'all') return '全部历史';
  if(sc.indexOf('plan:') === 0) return '方案 ' + sc.slice(5);
  return sc;
}
function renderDagScopeOptions(){
  const sel = $('#dagScope'); if(!sel) return;
  const plans = ((state.board && state.board.plans) || []).slice()
    .sort((a, b) => String(b.created_at).localeCompare(String(a.created_at)));
  let sc = state.dagScope || 'active';
  if(sc.indexOf('plan:') === 0 && !plans.some(p => p.id === sc.slice(5))) sc = 'active';
  state.dagScope = sc;
  const html = `<option value="active" ${sc === 'active' ? 'selected' : ''}>活跃 + 最近 6 条</option>`
    + `<option value="today" ${sc === 'today' ? 'selected' : ''}>今日任务</option>`
    + plans.map(p => `<option value="plan:${esc(p.id)}" ${sc === 'plan:' + p.id ? 'selected' : ''}>方案 ${esc(p.id)}（${(p.items || []).length} 项 · ${p.state === 'proposed' ? '待确认' : p.state === 'approved' ? '已确认' : '已驳回'}）</option>`).join('')
    + `<option value="all" ${sc === 'all' ? 'selected' : ''}>全部历史（${((state.board && state.board.tasks) || []).length} 条）</option>`;
  if(sel.dataset.sig !== html){ sel.innerHTML = html; sel.dataset.sig = html; }
  sel.value = sc;
}
window.setDagScope = (val) => {
  state.dagScope = val || 'active';
  state.dagPositions = {};
  saveDagPositions();
  state.dagFitted = false;
  renderDag();
  resetDagView();
  toast('作战图范围已切换：' + dagScopeLabel());
};

// ---------- V11 双轨菱形汇合门：自动识别同一根任务下的补救血缘链 ----------
const DAG_REM_STACK_GAP_Y = 30;
function buildRemediateGroups(tasks){
  const byId = new Map(tasks.map(t => [t.id, t]));
  const plans = (state.board && state.board.plans) || [];
  const planById = new Map(plans.map(p => [p.id, p]));
  const tasksByPlan = new Map();
  tasks.forEach(t => {
    if(!t.plan_id) return;
    if(!tasksByPlan.has(t.plan_id)) tasksByPlan.set(t.plan_id, []);
    tasksByPlan.get(t.plan_id).push(t);
  });

  // sourceTaskId -> [childEntryIds], childEntryId -> sourceTaskId
  const remChildren = new Map();
  const remParent = new Map();
  const linkRem = (srcId, childId) => {
    if(!srcId || !childId || srcId === childId) return;
    if(!byId.has(srcId) || !byId.has(childId)) return;
    if(!remChildren.has(srcId)) remChildren.set(srcId, []);
    if(remChildren.get(srcId).indexOf(childId) < 0) remChildren.get(srcId).push(childId);
    if(!remParent.has(childId)) remParent.set(childId, srcId);
  };

  plans.forEach(p => {
    if(!p || p.source !== 'auto_remediate' || !p.source_task_id) return;
    const pTasks = tasksByPlan.get(p.id) || [];
    if(!pTasks.length) return;
    const pIds = new Set(pTasks.map(x => x.id));
    const entries = pTasks.filter(x => !(x.deps || []).some(d => pIds.has(d)));
    (entries.length ? entries : [pTasks[0]]).forEach(et => linkRem(p.source_task_id, et.id));
  });
  tasks.forEach(t => {
    const rpid = (typeof taskRemediatePlanId === 'function') ? taskRemediatePlanId(t) : '';
    if(!rpid) return;
    const pTasks = tasksByPlan.get(rpid) || [];
    if(!pTasks.length) return;
    const pIds = new Set(pTasks.map(x => x.id));
    const entries = pTasks.filter(x => !(x.deps || []).some(d => pIds.has(d)));
    (entries.length ? entries : [pTasks[0]]).forEach(et => linkRem(t.id, et.id));
  });

  const groups = [];
  const supersededSet = new Set();
  const finalSet = new Set();
  const groupByTask = new Map();
  const suppressedDepEdges = new Set();

  const roots = tasks.map(t => t.id).filter(id => (remChildren.get(id) || []).length > 0 && !remParent.has(id));
  roots.forEach(rootId => {
    const superseded = [];
    const finalEntryIds = [];
    const visited = new Set();
    const walk = (id) => {
      if(visited.has(id)) return;
      visited.add(id);
      const kids = remChildren.get(id) || [];
      if(kids.length){
        superseded.push(id);
        kids.forEach(k => walk(k));
      }else{
        finalEntryIds.push(id);
      }
    };
    walk(rootId);
    if(!superseded.length || !finalEntryIds.length) return;

    // 收集终态补救方案内的串联子任务（例如 t1 修代码 -> t2 复测）
    const finalAllIds = finalEntryIds.slice();
    const finalAllSet = new Set(finalAllIds);
    const finalPlanIds = new Set(finalEntryIds.map(id => (byId.get(id) || {}).plan_id).filter(Boolean));
    let grew = true;
    while(grew){
      grew = false;
      tasks.forEach(t => {
        if(finalAllSet.has(t.id)) return;
        if(t.plan_id && finalPlanIds.has(t.plan_id) && (t.deps || []).some(d => finalAllSet.has(d))){
          finalAllSet.add(t.id);
          finalAllIds.push(t.id);
          grew = true;
        }
      });
    }

    const upstreamDeps = ((byId.get(rootId) || {}).deps || []).filter(d => byId.has(d) && d !== rootId && !visited.has(d));
    upstreamDeps.forEach(u => suppressedDepEdges.add(`${u}->${rootId}`));

    const closed = finalAllIds.every(id => DAG_SATISFIED((byId.get(id) || {}).status));
    const active = finalAllIds.some(id => ['running','dispatching','needs_review','queued'].includes((byId.get(id) || {}).status));
    const g = {
      id: 'remgrp-' + rootId,
      rootId,
      upstreamDeps,
      superseded,
      finalEntryIds,
      finalAllIds,
      closed,
      active
    };
    groups.push(g);
    superseded.forEach(id => { supersededSet.add(id); groupByTask.set(id, g); });
    finalAllIds.forEach(id => { finalSet.add(id); groupByTask.set(id, g); });
  });

  return { groups, supersededSet, finalSet, groupByTask, suppressedDepEdges };
}

function computeDagLayout(tasks){
  const byId = new Map(tasks.map(t => [t.id, t]));
  const rem = buildRemediateGroups(tasks);

  // 合成布局用逻辑依赖：保留正常 deps，并把 V11 补救组编入同一水平链路（upstream -> superseded[] -> finalEntryIds[]）
  const layoutPreds = new Map(tasks.map(t => [t.id, []]));
  const layoutSuccs = new Map(tasks.map(t => [t.id, []]));
  const addEdge = (u, v) => {
    if(!u || !v || u === v || !byId.has(u) || !byId.has(v)) return;
    if(layoutPreds.get(v).indexOf(u) < 0) layoutPreds.get(v).push(u);
    if(layoutSuccs.get(u).indexOf(v) < 0) layoutSuccs.get(u).push(v);
  };
  tasks.forEach(t => (t.deps || []).forEach(d => {
    if(!rem.suppressedDepEdges.has(`${d}->${t.id}`)) addEdge(d, t.id);
  }));
  rem.groups.forEach(g => {
    g.upstreamDeps.forEach(u => g.superseded.forEach(sid => addEdge(u, sid)));
    g.superseded.forEach(sid => g.finalEntryIds.forEach(fid => addEdge(sid, fid)));
  });

  const depsOf = t => layoutPreds.get(t.id) || [];
  // 按连通分量（依赖链 + 补救链）分组
  const compOf = new Map();
  const comps = [];
  tasks.forEach(t => {
    if(compOf.has(t.id)) return;
    const stack = [t.id]; const comp = [];
    compOf.set(t.id, comps.length);
    while(stack.length){
      const id = stack.pop(); comp.push(id);
      const cur = byId.get(id);
      const nbrs = (cur ? depsOf(cur) : []).concat(layoutSuccs.get(id) || []);
      nbrs.forEach(n => { if(!compOf.has(n)){ compOf.set(n, comps.length); stack.push(n); } });
    }
    comps.push(comp);
  });
  const rootKey = comp => {
    const roots = comp.filter(id => depsOf(byId.get(id)).length === 0).sort();
    return roots[0] || comp.slice().sort()[0] || '';
  };
  comps.sort((a, b) => rootKey(a).localeCompare(rootKey(b)));
  const pos = {};
  let yCursor = DAG_PAD;
  const layersAll = [];
  comps.forEach(comp => {
    const compSet = new Set(comp);
    const depth = new Map();
    const indeg = new Map();
    comp.forEach(id => indeg.set(id, depsOf(byId.get(id)).filter(d => compSet.has(d)).length));
    const q = comp.filter(id => indeg.get(id) === 0).sort();
    q.forEach(id => depth.set(id, 0));
    while(q.length){
      const id = q.shift();
      const d = depth.get(id) || 0;
      (layoutSuccs.get(id) || []).forEach(nid => {
        if(!compSet.has(nid)) return;
        depth.set(nid, Math.max(depth.get(nid) || 0, d + 1));
        indeg.set(nid, indeg.get(nid) - 1);
        if(indeg.get(nid) === 0) q.push(nid);
      });
    }
    comp.forEach(id => { if(!depth.has(id)) depth.set(id, 0); });
    // 拓扑根排序：同一根出发的上下游优先对齐到同一行
    const roots = comp.filter(id => depsOf(byId.get(id)).length === 0).sort();
    const rootRank = new Map();
    let rk = 0;
    const markRoot = (start, rank) => {
      const st = [start];
      while(st.length){
        const id = st.pop();
        if(rootRank.has(id)) continue;
        rootRank.set(id, rank);
        (layoutSuccs.get(id) || []).forEach(n => { if(compSet.has(n) && !rootRank.has(n)) st.push(n); });
      }
    };
    roots.forEach(r => { markRoot(r, rk++); });
    comp.forEach(id => { if(!rootRank.has(id)) rootRank.set(id, rk++); });
    const cols = [];
    comp.forEach(id => {
      const d = depth.get(id) || 0;
      (cols[d] = cols[d] || []).push(id);
    });
    // 同一列内若属 V11 补救双轨，按补救轮次顺序 R1 -> R2 竖排
    cols.forEach(col => col.sort((a, b) => {
      const ga = rem.groupByTask.get(a), gb = rem.groupByTask.get(b);
      if(ga && ga === gb){
        const ia = ga.superseded.indexOf(a), ib = ga.superseded.indexOf(b);
        if(ia >= 0 && ib >= 0) return ia - ib;
      }
      return (rootRank.get(a) - rootRank.get(b)) || a.localeCompare(b);
    }));
    const hasRemInComp = comp.some(id => rem.groupByTask.has(id));
    const colGapY = hasRemInComp ? DAG_REM_STACK_GAP_Y : DAG_GAP_Y;
    const colHeights = cols.map(c => c && c.length ? (c.length * DAG_NODE_H + (c.length - 1) * colGapY) : DAG_NODE_H);
    const compH = Math.max(DAG_NODE_H, ...colHeights);
    cols.forEach((col, colIdx) => {
      if(!col || !col.length) return;
      const ch = colHeights[colIdx];
      // 若本分量含 V11 双轨汇合，单节点列垂直居中对齐到双轨中轴，呈现标准 V11 对称结构
      const yOffset = hasRemInComp ? Math.round((compH - ch) / 2) : 0;
      col.forEach((id, rowIdx) => {
        pos[id] = {
          x: DAG_PAD + colIdx * (DAG_NODE_W + DAG_GAP_X),
          y: yCursor + yOffset + rowIdx * (DAG_NODE_H + colGapY)
        };
      });
    });
    yCursor += compH + DAG_GAP_Y;
    layersAll.push(cols.map(c => c || []));
  });
  return { pos, layers: layersAll, rows: comps.length };
}
function ensureDagPositions(tasks, force){
  const ids = new Set(tasks.map(t => t.id));
  Object.keys(state.dagPositions).forEach(id => { if(!ids.has(id)) delete state.dagPositions[id]; });
  const needRelayout = force || tasks.some(t => {
    const p = state.dagPositions[t.id];
    return !(p && typeof p.x === 'number' && typeof p.y === 'number');
  });
  if(needRelayout){
    state.dagPositions = {};
    const auto = computeDagLayout(tasks).pos;
    tasks.forEach(t => {
      const a = auto[t.id] || { x: DAG_PAD, y: DAG_PAD };
      state.dagPositions[t.id] = { x: a.x, y: a.y };
    });
    saveDagPositions();
  }
}

function renderDagKpis(tasks){
  const el = $('#dagKpis'); if(!el) return;
  const counts = { running: 0, wait: 0, review: 0, failed: 0, done: 0 };
  let lockWait = 0;
  tasks.forEach(t => {
    if(t.status === 'running' || t.status === 'dispatching') counts.running++;
    else if(t.status === 'failed') counts.failed++;
    else if(t.status === 'needs_review') counts.review++;
    else if(t.status === 'done' || t.status === 'accepted' || t.status === 'skipped') counts.done++;
    else if(t.status === 'queued' || t.status === 'blocked' || t.status === 'rejected') counts.wait++;
    if(t.lock_waiting) lockWait++;
  });
  el.innerHTML = [
    { l: '执行中', v: counts.running, c: 'var(--blue)' },
    { l: '等锁/阻塞', v: counts.wait, c: 'var(--amber)' },
    { l: '待验收', v: counts.review, c: 'var(--gold)' },
    { l: '异常待干预', v: counts.failed, c: 'var(--red)' },
    { l: '已验收完结', v: counts.done, c: 'var(--green)' }
  ].map(k => `<div class="dag-kpi"><span>${k.l}</span><b style="color:${k.c}">${k.v}</b></div>`).join('');
  const badge = $('#lockBadgeCount');
  if(badge){ badge.textContent = String(lockWait); badge.style.display = lockWait > 0 ? 'grid' : 'none'; }
}

function renderDagEdgesOnly(){
  const tasks = dagVisibleTasks();
  const pos = state.dagPositions || {};
  const byId = new Map(tasks.map(t => [t.id, t]));
  const rem = buildRemediateGroups(tasks);
  const edges = [];

  // 1) V11 双轨补救历史背景框（置底）
  rem.groups.forEach(g => {
    const sPosList = g.superseded.map(id => pos[id]).filter(Boolean);
    if(!sPosList.length) return;
    const minX = Math.min(...sPosList.map(p => p.x));
    const maxX = Math.max(...sPosList.map(p => p.x + DAG_NODE_W));
    const minY = Math.min(...sPosList.map(p => p.y));
    const maxY = Math.max(...sPosList.map(p => p.y + DAG_NODE_H));
    edges.push(`<rect class="rem-v11-zone" x="${minX - 14}" y="${minY - 12}" width="${(maxX - minX) + 28}" height="${(maxY - minY) + 24}" rx="12"/>`);
  });

  // 2) 正常 deps 依赖边（已由 V11 双轨接管的源边除外）
  tasks.forEach(t => {
    const dst = pos[t.id]; if(!dst) return;
    (t.deps || []).forEach(depId => {
      if(rem.suppressedDepEdges.has(`${depId}->${t.id}`)) return;
      const src = pos[depId]; const depTask = byId.get(depId);
      if(!src || !depTask) return;
      const x1 = src.x + DAG_NODE_W, y1 = src.y + DAG_NODE_H / 2;
      const x2 = dst.x, y2 = dst.y + DAG_NODE_H / 2;
      const dx = Math.max(70, Math.abs(x2 - x1) * 0.48);
      const d = `M ${x1} ${y1} C ${x1 + dx} ${y1}, ${x2 - dx} ${y2}, ${x2} ${y2}`;
      let cls = 'blocked';
      if(DAG_SATISFIED(depTask.status)){
        if(DAG_SATISFIED(t.status)) cls = 'done';
        else if(['running','dispatching','queued','needs_review'].includes(t.status)) cls = 'active';
      }
      const key = `${depId}->${t.id}`;
      edges.push(`<path class="synapse-edge ${cls}" d="${d}"/>`);
      if(state.pulsingEdges.has(key)){
        edges.push(`<circle class="pulse-gold" r="4.2"><animateMotion dur="1.0s" repeatCount="2" fill="freeze" path="${d}"/></circle>`);
      } else if(cls === 'active' && !state.schedulerPaused){
        edges.push(`<circle class="pulse-cyan" r="3.1"><animateMotion dur="2.4s" repeatCount="indefinite" path="${d}"/></circle>`);
      }
    });
  });

  // 3) V11 双轨分叉边 + 菱形「合/待合」汇合门 + 收口输出边
  rem.groups.forEach(g => {
    const sItems = g.superseded.map((id, idx) => ({ id, idx, p: pos[id] })).filter(x => x.p);
    const fItems = g.finalEntryIds.map(id => ({ id, p: pos[id] })).filter(x => x.p);
    if(!sItems.length || !fItems.length) return;
    const maxRight = Math.max(...sItems.map(x => x.p.x + DAG_NODE_W));
    const minLeftFinal = Math.min(...fItems.map(x => x.p.x));
    const minY = Math.min(...sItems.map(x => x.p.y));
    const maxY = Math.max(...sItems.map(x => x.p.y + DAG_NODE_H));
    const gateX = Math.round(Math.max(maxRight + 44, (maxRight + minLeftFinal) / 2));
    const gateY = Math.round((minY + maxY) / 2);

    // 上游 -> 双轨分叉弧 + R1/R2 轮次标签
    g.upstreamDeps.forEach(uid => {
      const up = pos[uid]; if(!up) return;
      const ux = up.x + DAG_NODE_W, uy = up.y + DAG_NODE_H / 2;
      sItems.forEach(({ id, idx, p }) => {
        const sx = p.x, sy = p.y + DAG_NODE_H / 2;
        const cdx = Math.max(38, Math.abs(sx - ux) * 0.45);
        const fd = `M ${ux} ${uy} C ${ux + cdx} ${uy}, ${sx - cdx} ${sy}, ${sx} ${sy}`;
        edges.push(`<path class="synapse-edge rem-fork" d="${fd}"/>`);
        const lx = Math.round(ux + (sx - ux) * 0.52);
        const ly = Math.round(uy + (sy - uy) * 0.72) + (idx === 0 ? -10 : 14);
        edges.push(`<g class="rem-v11-tag"><rect x="${lx - 15}" y="${ly - 10}" width="30" height="16" rx="8"/><text x="${lx}" y="${ly + 1.5}" text-anchor="middle">R${idx + 1}</text></g>`);
      });
    });

    // 双轨各节点 -> 菱形汇合门左顶点
    sItems.forEach(({ p }) => {
      const x1 = p.x + DAG_NODE_W, y1 = p.y + DAG_NODE_H / 2;
      const x2 = gateX - 21, y2 = gateY;
      const cdx = Math.max(26, Math.abs(x2 - x1) * 0.5);
      const md = `M ${x1} ${y1} C ${x1 + cdx} ${y1}, ${x2 - cdx} ${y2}, ${x2} ${y2}`;
      edges.push(`<path class="synapse-edge rem-merge" d="${md}"/>`);
    });

    // 菱形汇合门右顶点 -> 最终收口任务
    const outCls = g.closed ? 'rem-out-done' : (g.active ? 'rem-out-active' : 'rem-merge');
    fItems.forEach(({ p }) => {
      const x1 = gateX + 21, y1 = gateY;
      const x2 = p.x, y2 = p.y + DAG_NODE_H / 2;
      const cdx = Math.max(24, Math.abs(x2 - x1) * 0.48);
      const od = `M ${x1} ${y1} C ${x1 + cdx} ${y1}, ${x2 - cdx} ${y2}, ${x2} ${y2}`;
      edges.push(`<path class="synapse-edge ${outCls}" d="${od}"/>`);
    });

    // 菱形汇合门图形（合 / 待合）
    const gateCls = g.closed ? 'is-done' : 'is-pending';
    const gateTxt = g.closed ? '合' : '待合';
    const tip = `自愈汇合闸（${g.closed ? '已闭环' : '待收口'}）：` + g.superseded.map((id, i) => `R${i + 1}:${id}`).join(' + ') + ' → ' + g.finalEntryIds.join(', ');
    const pulsePoly = g.closed ? '' : `<polygon class="rem-v11-gate-ring" points="${gateX},${gateY - 27} ${gateX + 27},${gateY} ${gateX},${gateY + 27} ${gateX - 27},${gateY}"/>`;
    edges.push(`<g class="rem-v11-gate ${gateCls}"><title>${esc(tip)}</title>${pulsePoly}<polygon class="rem-v11-gate-poly" points="${gateX},${gateY - 21} ${gateX + 21},${gateY} ${gateX},${gateY + 21} ${gateX - 21},${gateY}"/><text class="rem-v11-gate-tx" x="${gateX}" y="${gateY + 4}" text-anchor="middle">${gateTxt}</text></g>`);
  });

  const edgesEl = $('#dagEdges'); if(edgesEl) edgesEl.innerHTML = edges.join('');

  const arcs = [];
  if(state.showLockArcs){
    tasks.forEach(t => {
      if(!t.lock_waiting) return;
      const waiter = pos[t.id]; if(!waiter) return;
      const hs = (t.lock_holders || []).filter(h => h && h.task_id);
      const seen = new Set();
      hs.forEach(h => {
        const holder = pos[h.task_id]; if(!holder) return;
        const key = h.task_id + '->' + t.id; if(seen.has(key)) return; seen.add(key);
        const x1 = holder.x + DAG_NODE_W / 2, y1 = holder.y + DAG_NODE_H;
        const x2 = waiter.x + DAG_NODE_W / 2, y2 = waiter.y;
        const cx = (x1 + x2) / 2 - 75, cy = (y1 + y2) / 2;
        arcs.push(`<path class="synapse-edge lock" d="M ${x1} ${y1} Q ${cx} ${cy} ${x2} ${y2}"/>`);
        const base = String(h.path || '').split(/[\\/]/).pop() || 'lock';
        arcs.push(`<text class="lock-label" x="${cx + 12}" y="${cy}">LOCK: ${esc(base)}</text>`);
      });
    });
  }
  const arcsEl = $('#dagLockArcs'); if(arcsEl) arcsEl.innerHTML = arcs.join('');
}

function bindDagNodeDrag(el){
  el.addEventListener('pointerdown', (e) => {
    if(e.button !== 0) return;
    e.stopPropagation();
    const id = el.getAttribute('data-id');
    const tasks = (state.board && state.board.tasks) || [];
    const task = tasks.find(x => x.id === id);
    if(!task) return;
    const startX = e.clientX, startY = e.clientY;
    const pos0 = state.dagPositions[id] || { x: 0, y: 0 };
    const origX = pos0.x, origY = pos0.y;
    let didDrag = false;
    state.dagDragging = true;
    el.classList.add('dragging');
    try{ el.setPointerCapture(e.pointerId); }catch(_){}
    const onMove = (ev) => {
      const dx = ev.clientX - startX, dy = ev.clientY - startY;
      if(!didDrag && (Math.abs(dx) > 4 || Math.abs(dy) > 4)) didDrag = true;
      if(!didDrag) return;
      const p = state.dagPositions[id] = state.dagPositions[id] || {};
      const sc = state.pan.scale || 1;
      p.x = Math.round(origX + dx / sc);
      p.y = Math.round(origY + dy / sc);
      el.setAttribute('transform', `translate(${p.x},${p.y})`);
      renderDagEdgesOnly();
    };
    const onUp = (ev) => {
      state.dagDragging = false;
      el.classList.remove('dragging');
      try{ el.releasePointerCapture(ev.pointerId); }catch(_){}
      el.removeEventListener('pointermove', onMove);
      el.removeEventListener('pointerup', onUp);
      el.removeEventListener('pointercancel', onUp);
      if(didDrag){ saveDagPositions(); }
      else { openDrawer(id); }
    };
    el.addEventListener('pointermove', onMove);
    el.addEventListener('pointerup', onUp);
    el.addEventListener('pointercancel', onUp);
  });
}

function ensureDagLiveDefs(svg){
  if(!svg || svg.querySelector('#wbLiveSvgDefs')) return;
  const ns = 'http://www.w3.org/2000/svg';
  const defs = document.createElementNS(ns, 'defs');
  defs.setAttribute('id', 'wbLiveSvgDefs');
  const grad = (id, baseVar, midVar, hiVar) =>
    `<linearGradient id="${id}" gradientUnits="objectBoundingBox" x1="-1.1" y1="0" x2="-0.1" y2="0">` +
      `<stop offset="0" stop-color="var(${baseVar})"/><stop offset="0.36" stop-color="var(${baseVar})"/>` +
      `<stop offset="0.46" stop-color="var(${midVar})"/><stop offset="0.5" stop-color="var(${hiVar})"/>` +
      `<stop offset="0.54" stop-color="var(${midVar})"/><stop offset="0.64" stop-color="var(${baseVar})"/>` +
      `<stop offset="1" stop-color="var(${baseVar})"/>` +
      `<animate attributeName="x1" values="-1.1;1.1" dur="2.2s" repeatCount="indefinite"/>` +
      `<animate attributeName="x2" values="-0.1;2.1" dur="2.2s" repeatCount="indefinite"/>` +
    `</linearGradient>`;
  defs.innerHTML = grad('wbLiveGradMint', '--live-mint-base', '--live-mint-mid', '--live-mint-hi')
    + grad('wbLiveGradBlue', '--live-blue-base', '--live-blue-mid', '--live-blue-hi')
    + grad('wbLiveGradAmber', '--live-amber-base', '--live-amber-mid', '--live-amber-hi');
  svg.insertBefore(defs, svg.firstChild);
}
function renderDag(){
  const nodesEl = $('#dagNodes'); if(!nodesEl) return;
  ensureDagLiveDefs(nodesEl.ownerSVGElement);
  renderDagScopeOptions();
  const tasks = dagVisibleTasks();
  if(state.dagDragging) return;
  ensureDagPositions(tasks, false);
  renderDagEdgesOnly();
  renderDagKpis(tasks);
  if(!tasks.length){
    nodesEl.innerHTML = `<text x="24" y="40" fill="var(--muted)" font-size="13">当前范围（${esc(dagScopeLabel())}）下没有任务，可切换范围筛选或点击「重排」。</text>`;
    applyDagTransform();
    return;
  }
  const remInfo = buildRemediateGroups(tasks);
  const plansList = (state.board && state.board.plans) || [];
  const planStateById = new Map(plansList.map(p => [p.id, p.state]));
  const clipTitle = (s, maxUnits) => {
    let u = 0, out = '';
    for(const ch of String(s || '')){
      const w = ch.charCodeAt(0) > 127 ? 2 : 1;
      if(u + w > maxUnits) return out + '…';
      out += ch; u += w;
    }
    return out;
  };
  const html = tasks.map(t => {
    const p = state.dagPositions[t.id] || { x: DAG_PAD, y: DAG_PAD };
    const meta = agentMeta(t.assignee);
    const st = DAG_STATUS[t.status] || DAG_STATUS.blocked;
    const remPid = (t.status === 'rejected' && typeof taskRemediatePlanId === 'function') ? taskRemediatePlanId(t) : '';
    const remPState = remPid ? (planStateById.get(remPid) || '') : '';
    const stLabel = remPid ? '已转补救' : st.label;
    const isRemSup = remInfo.supersededSet.has(t.id);
    const isRemFin = remInfo.finalSet.has(t.id);
    const selected = state.selectedTaskId === t.id ? ' selected' : '';
    const title = String(t.title || '');
    const shortTitle = clipTitle(title, 28);
    const blocked = !!t.contract_blocked;
    const lockTxt = t.lock_waiting ? '等锁' : '锁';
    const lockW = t.lock_waiting ? 40 : 30;
    const lockX = blocked ? (DAG_NODE_W - 92 - lockW) : (DAG_NODE_W - 12 - lockW);
    const lockTag = (t.locks || []).length ? `<g class="node-lock-chip"><rect class="node-lock-bg" x="${lockX}" y="9" width="${lockW}" height="16" rx="3"/><text class="node-lock" x="${lockX + lockW / 2}" y="20.5" text-anchor="middle">${lockTxt}</text></g>` : '';
    const blockedTag = blocked
      ? `<g class="node-contract-blocked"><title>${esc((t.contract_block_reasons || []).slice(0, 3).join('; ') || 'requires 门禁未通过')}</title><rect class="node-blocked-bg" x="${DAG_NODE_W - 84}" y="8" width="72" height="17" rx="3"/><text class="node-blocked-tx" x="${DAG_NODE_W - 48}" y="20" text-anchor="middle">⛔契约拦截</text></g>`
      : '';
    const lockNames = (t.locks || []).map(l => String(l).split(/[\\/]/).filter(Boolean).pop() || String(l));
    const lockLine = blocked
      ? ('⛔ 契约拦截' + ((t.contract_block_reasons || []).length ? ' · ' + String(t.contract_block_reasons[0]).slice(0, 22) : ''))
      : remPid
      ? (remPState === 'approved' ? ('已派补救: ' + remPid) : remPState === 'rejected' ? ('补救已驳回: ' + remPid) : ('补救草案: ' + remPid + '（待确认）'))
      : (lockNames.length ? ('锁: ' + lockNames.slice(0, 2).join(', ') + (lockNames.length > 2 ? '…' : '')) : '无路径锁');
    const liveKind = taskLiveKind(t);
    const subLine = liveKind
      ? (() => {
          const lm = (typeof LIVE_META !== 'undefined' && LIVE_META[liveKind]) ? LIVE_META[liveKind] : { label: stLabel, tone: 'lv-mint' };
          const since = taskLiveSince(t, liveKind);
          return `<text class="node-sub" x="14" y="73">${esc(meta.name)} · <tspan class="live-shimmer-svg ${lm.tone}" data-live-since="${Math.round(since)}" data-live-label="${esc(lm.label)}" data-svg-live-tid="${esc(t.id)}">${esc(fmtLiveText(lm.label, since))}</tspan></text>`;
        })()
      : `<text class="node-sub" x="14" y="73">${esc(meta.name)} · ${esc(stLabel)} · R${t.current_attempt || 0}</text>`;
    return `<g class="node-card${selected}${blocked ? ' contract-blocked' : ''}${isRemSup ? ' is-rem-superseded' : ''}${isRemFin ? ' is-rem-final' : ''}" data-id="${esc(t.id)}" transform="translate(${p.x},${p.y})">
      <rect class="node-rect ${st.cls}" width="${DAG_NODE_W}" height="${DAG_NODE_H}"/>
      <rect class="node-accent" x="1" y="20" width="3" height="66" rx="1.5" style="fill:${st.color}" opacity=".86"/>
      <circle cx="18" cy="20" r="4"${liveKind ? ' class="live-node-pulse"' : ''} style="fill:${st.color}"/>
      <text class="node-id" x="29" y="24">${esc(t.id)}</text>
      ${lockTag}
      ${blockedTag}
      <text class="node-title" x="14" y="52">${esc(shortTitle)}</text>
      ${subLine}
      <text class="node-sub" x="14" y="92"${blocked ? ' style="fill:var(--red);font-weight:700"' : ''}>${esc(lockLine)}</text>
    </g>`;
  }).join('');
  nodesEl.innerHTML = html;
  nodesEl.querySelectorAll('.node-card').forEach(el => bindDagNodeDrag(el));
  applyDagTransform();
  if(!state.dagFitted && $('#view-dag') && $('#view-dag').classList.contains('active')){
    state.dagFitted = true;
    setTimeout(() => { resetDagView(); }, 0);
  }
}

function applyDagTransform(){
  const vp = $('#dagViewport'); if(!vp) return;
  const { x, y, scale } = state.pan;
  vp.setAttribute('transform', `translate(${x.toFixed(1)}, ${y.toFixed(1)}) scale(${scale.toFixed(3)})`);
  const zv = $('#zoomVal'); if(zv) zv.textContent = Math.round(scale * 100) + '%';
  const wrap = $('#dagCanvasWrap');
  if(wrap){
    const grid = Math.max(12, 28 * scale);
    wrap.style.backgroundSize = `100% 100%, 100% 100%, ${grid.toFixed(1)}px ${grid.toFixed(1)}px`;
    wrap.style.backgroundPosition = `0 0, 0 0, ${x.toFixed(1)}px ${y.toFixed(1)}px`;
  }
}

function resetDagView(){
  const wrap = $('#dagCanvasWrap');
  const tasks = dagVisibleTasks();
  const pos = state.dagPositions || {};
  if(!wrap || !tasks.length){
    state.pan = { x: 0, y: 0, scale: 1 };
    applyDagTransform();
    return;
  }
  const w = wrap.clientWidth || 0, h = wrap.clientHeight || 0;
  if(w < 40 || h < 40){
    if(state.activeView === 'dag' && !resetDagView._t){
      resetDagView._t = setTimeout(() => { resetDagView._t = null; resetDagView(); }, 80);
    }
    return;
  }
  resetDagView._t = null;
  let minX = Infinity, minY = Infinity, maxX = -Infinity, maxY = -Infinity;
  tasks.forEach(t => {
    const p = pos[t.id]; if(!p) return;
    minX = Math.min(minX, p.x); minY = Math.min(minY, p.y);
    maxX = Math.max(maxX, p.x + DAG_NODE_W); maxY = Math.max(maxY, p.y + DAG_NODE_H);
  });
  if(!isFinite(minX)){ state.pan = { x: 0, y: 0, scale: 1 }; applyDagTransform(); return; }
  const pad = 32;
  const contentW = Math.max(1, maxX - minX), contentH = Math.max(1, maxY - minY);
  let fit = Math.min((w - pad * 2) / contentW, (h - pad * 2) / contentH, 1);
  fit = Math.max(0.2, Math.min(1.8, fit));
  state.pan.scale = fit;
  state.pan.x = (w - contentW * fit) / 2 - minX * fit;
  state.pan.y = (h - contentH * fit) / 2 - minY * fit;
  // 兜底：所有可见节点完整落在画布内，顶部至少留 16px
  const topPx = minY * fit + state.pan.y;
  if(topPx < 16) state.pan.y += (16 - topPx);
  const leftPx = minX * fit + state.pan.x;
  if(leftPx < 16) state.pan.x += (16 - leftPx);
  const rightPx = maxX * fit + state.pan.x;
  if(rightPx > w - 8) state.pan.x -= (rightPx - (w - 8));
  const bottomPx = maxY * fit + state.pan.y;
  if(bottomPx > h - 8) state.pan.y -= (bottomPx - (h - 8));
  applyDagTransform();
}

function zoomDagBy(delta){
  const wrap = $('#dagCanvasWrap'); if(!wrap) return;
  const cx = (wrap.clientWidth || 1200) / 2, cy = (wrap.clientHeight || 560) / 2;
  const prev = state.pan.scale || 1;
  const next = Math.max(0.2, Math.min(1.8, prev + delta));
  state.pan.x = cx - (cx - state.pan.x) * (next / prev);
  state.pan.y = cy - (cy - state.pan.y) * (next / prev);
  state.pan.scale = next;
  applyDagTransform();
}

function relayoutDag(){
  const tasks = dagVisibleTasks();
  ensureDagPositions(tasks, true);
  renderDag();
  resetDagView();
  toast('当前范围任务卡片已按依赖链重排');
}
window.relayoutDag = relayoutDag;

function initDagPanZoom(){
  const wrap = $('#dagCanvasWrap'); if(!wrap) return;
  let dragging = false, startX = 0, startY = 0, origX = 0, origY = 0;
  wrap.addEventListener('pointerdown', (e) => {
    if(e.button !== 0 && e.button !== 1) return;
    if(e.target.closest('.node-card') && e.button === 0) return;
    if(e.target.closest('.task-panel')) return;
    dragging = true;
    startX = e.clientX; startY = e.clientY;
    origX = state.pan.x; origY = state.pan.y;
    wrap.classList.add('panning');
    try{ wrap.setPointerCapture(e.pointerId); }catch(_){}
  });
  wrap.addEventListener('pointermove', (e) => {
    if(!dragging) return;
    state.pan.x = origX + (e.clientX - startX);
    state.pan.y = origY + (e.clientY - startY);
    applyDagTransform();
  });
  const endDrag = (e) => {
    if(!dragging) return;
    dragging = false;
    wrap.classList.remove('panning');
    try{ wrap.releasePointerCapture(e.pointerId); }catch(_){}
  };
  wrap.addEventListener('pointerup', endDrag);
  wrap.addEventListener('pointercancel', endDrag);
  wrap.addEventListener('dblclick', (e) => {
    if(e.target.closest('.node-card') || e.target.closest('.task-panel')) return;
    resetDagView();
    toast('作战图视角已复位居中');
  });
  wrap.addEventListener('wheel', (e) => {
    if(e.target.closest('.task-panel')) return;
    e.preventDefault();
    const rect = wrap.getBoundingClientRect();
    const mx = e.clientX - rect.left, my = e.clientY - rect.top;
    const prev = state.pan.scale || 1;
    const factor = e.deltaY < 0 ? 1.1 : 0.9;
    const next = Math.max(0.2, Math.min(1.8, prev * factor));
    state.pan.x = mx - (mx - state.pan.x) * (next / prev);
    state.pan.y = my - (my - state.pan.y) * (next / prev);
    state.pan.scale = next;
    applyDagTransform();
  }, { passive: false });

  const zi = $('#zoomInBtn'), zo = $('#zoomOutBtn'), zr = $('#zoomResetBtn'), rl = $('#relayoutBtn');
  if(zi) zi.onclick = () => zoomDagBy(0.15);
  if(zo) zo.onclick = () => zoomDagBy(-0.15);
  if(zr) zr.onclick = () => { resetDagView(); toast('作战图视角已复位居中'); };
  if(rl) rl.onclick = relayoutDag;
  const arcBtn = $('#toggleLockArcsBtn');
  if(arcBtn) arcBtn.onclick = () => {
    state.showLockArcs = !state.showLockArcs;
    arcBtn.textContent = state.showLockArcs ? '隐藏锁冲突弧' : '显示锁冲突弧';
    renderDagEdgesOnly();
  };
  const tpBtn = $('#toggleTaskPanelBtn');
  if(tpBtn) tpBtn.onclick = () => window.toggleTaskPanel();
  window.addEventListener('resize', () => { if(state.activeView === 'dag') applyDagTransform(); });
}

function triggerSynapsePulse(keys){
  keys = (keys || []).filter(Boolean);
  if(!keys.length) return;
  keys.forEach(k => state.pulsingEdges.add(k));
  renderDagEdgesOnly();
  clearTimeout(triggerSynapsePulse._t);
  triggerSynapsePulse._t = setTimeout(() => {
    keys.forEach(k => state.pulsingEdges.delete(k));
    renderDagEdgesOnly();
  }, 2400);
}
function triggerUnlockPulse(taskId){
  if(!taskId) return;
  const tasks = (state.board && state.board.tasks) || [];
  const keys = [];
  tasks.forEach(t => { if((t.deps || []).includes(taskId)) keys.push(`${taskId}->${t.id}`); });
  const tt = tasks.find(t => t.id === taskId);
  if(tt) (tt.deps || []).forEach(d => keys.push(`${d}->${taskId}`));
  triggerSynapsePulse(keys);
}

// ---------- 底部快发舱 ----------
