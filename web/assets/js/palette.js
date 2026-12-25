function renderTemplates(){
  const el = $('#templateList'); if(!el) return;
  el.innerHTML = V4_TEMPLATES.map(t => {
    const c = t.contract ? contractById(t.contract) : null;
    const linkHtml = t.contract
      ? `<div class="ctr-muted" style="margin-top:5px">联动契约模板：<span class="pill ${c ? 'blue' : 'red'}" title="${esc(t.contract)}">${esc(c ? (c.name || c.id) : t.contract + '（未找到）')}</span> <code class="ctr-id">${esc(t.contract)}</code></div>`
      : '';
    return `<div class="tpl-card">
      <div class="tpl-hd"><b>${esc(t.title)}</b><button class="btn small primary" onclick="applyTemplate('${esc(t.id)}')">一键套用</button></div>
      <div class="tpl-desc">${esc(t.desc)}</div>
      ${linkHtml}
    </div>`;
  }).join('');
}
window.applyTemplate = (id) => {
  const t = V4_TEMPLATES.find(x => x.id === id); if(!t) return;
  if(t.mode === 'plan'){
    switchView('commander');
    applySendMode('plan');
    const el = $('#goalInput'); el.value = t.goal; autoGrow(); el.focus();
    toast('已填入「生成方案」目标，发送后将生成草案并自动进入 Pre-Flight 预检', 'ok');
  } else {
    $('#fTitle').value = t.title || '';
    $('#fBrief').value = t.brief || '';
    $('#fAcc').value = (t.acc || []).join('\n');
    $('#fLocks').value = (t.locks || []).join('\n');
    if($('#fContract')){
      const has = t.contract && contractById(t.contract);
      $('#fContract').value = has ? t.contract : '';
    }
    $('#modalBg').classList.add('on');
  }
};

// ---------- Ctrl+K 命令面板（命令 + SQLite FTS5 全文实时检索） ----------
let cmdActiveList = [];
let _ftsSearchTimer = null;
let _ftsSearchSeq = 0;
function cmdCommands(){
  const list = [
    { name: '切换视图 · 作战总览（神经突触 DAG）', run: () => switchView('dag') },
    { name: '切换视图 · 指挥官控制台与 Pre-Flight', run: () => switchView('commander') },
    { name: '切换视图 · 异构编队', run: () => switchView('fleet') },
    { name: '切换视图 · 路径锁矩阵与泳道时间线', run: () => switchView('locks') },
    { name: '切换视图 · 策略、契约与存储分析栈（SQLite/FTS5/LTX/DuckDB）', run: () => switchView('policies') },
    { name: '切换视图 · 项目记忆库（.wb-memory）', run: () => switchView('memory') },
    { name: '切换全局急停开关（暂停/恢复派发）', run: () => toggleSchedulerPause() },
    { name: '新建任务卡', run: () => $('#modalBg').classList.add('on') },
    { name: '接入新 Agent（CDP/MCP/CLI 多模）', run: () => window.openAgentModal() },
    { name: '重排 DAG 卡片并复位视角', run: () => { switchView('dag'); relayoutDag(); } },
    { name: '探活全部 Agent 桥', run: () => probeBridges() },
    { name: '切换主题（曜石青铜 / 羊皮卷轴）', run: () => $('#themeBtn').click() },
    { name: '刷新任务板与探活状态', run: () => refresh() }
  ];
  ((state.board && state.board.tasks) || []).forEach(t => {
    list.push({ name: `检视任务 ${t.id} · ${t.title || ''}`, run: () => { switchView('dag'); openDrawer(t.id); } });
  });
  return list;
}
function _cmdEscRe(s){ return String(s).replace(/[.*+?^${}()|[\]\\]/g, '\\$&'); }
function _cmdHl(text, q){
  const raw = String(text == null ? '' : text);
  const terms = String(q || '').trim().split(/\s+/).filter(Boolean)
    .sort((a, b) => b.length - a.length).slice(0, 8);
  if(!raw || !terms.length) return esc(raw);
  let re;
  try{ re = new RegExp('(' + terms.map(_cmdEscRe).join('|') + ')', 'gi'); }catch(e){ return esc(raw); }
  let out = '', last = 0, m, guard = 0;
  while((m = re.exec(raw)) && guard++ < 200){
    if(!m[0].length){ re.lastIndex++; continue; }
    if(m.index > last) out += esc(raw.slice(last, m.index));
    out += '<mark class="cmd-hit">' + esc(m[0]) + '</mark>';
    last = m.index + m[0].length;
  }
  out += esc(raw.slice(last));
  return out;
}
function _renderCmdItems(list){
  cmdActiveList = list;
  const el = $('#cmdList'); if(!el) return;
  el.innerHTML = list.length
    ? list.map((c, i) => `<div class="cmd-item${i === 0 ? ' active' : ''}" data-i="${i}">
        <div class="cmd-item-main">
          <span>${c.badge ? `<span class="pill ${esc(c.badgeCls || 'gray')}" style="margin-right:6px">${esc(c.badge)}</span>` : ''}${c.nameHtml || esc(c.name)}</span>
          ${c.sub ? `<div class="cmd-hit-sub">${c.subHtml || esc(c.sub)}</div>` : ''}
        </div>
        <span class="kbd">Enter</span>
      </div>`).join('')
    : '<div class="cmd-item"><span>无匹配命令或 FTS5 文档</span></div>';
  el.querySelectorAll('.cmd-item').forEach(item => {
    item.onclick = () => {
      const c = cmdActiveList[Number(item.dataset.i)];
      closeCmdPalette();
      if(c) c.run();
    };
  });
}
function _ftsHitToCmd(h, q){
  const tMap = { task:['任务','blue'], plan:['草案','amber'], summary:['总结','green'], memory:['记忆','purple'] };
  const [badge, badgeCls] = tMap[h.entity_type] || [h.entity_type, 'gray'];
  const title = h.title || h.entity_id;
  return {
    name: title,
    nameHtml: _cmdHl(title, q),
    sub: h.snippet || '',
    subHtml: h.snippet ? _cmdHl(h.snippet, q) : '',
    badge: 'FTS5 · ' + badge,
    badgeCls,
    run: () => {
      if(h.entity_type === 'task'){ switchView('dag'); openDrawer(h.entity_id); }
      else if(h.entity_type === 'memory'){ switchView('memory'); if(typeof selectMemoryPage === 'function') setTimeout(() => selectMemoryPage(h.entity_id), 150); }
      else { switchView('commander'); }
    }
  };
}
function renderCmdList(filter){
  const q = String(filter || '').trim();
  const ql = q.toLowerCase();
  const all = cmdCommands();
  const base = all.filter(c => !ql || c.name.toLowerCase().includes(ql)).slice(0, q ? 12 : 40);
  _renderCmdItems(base);
  if(_ftsSearchTimer){ clearTimeout(_ftsSearchTimer); _ftsSearchTimer = null; }
  if(!q) return;
  const seq = ++_ftsSearchSeq;
  _ftsSearchTimer = setTimeout(async () => {
    try{
      const pid = state.activeProject || 'all';
      const res = await api(`/api/search?q=${encodeURIComponent(q)}&project_id=${encodeURIComponent(pid)}&limit=18`);
      if(seq !== _ftsSearchSeq) return;
      const hits = (res && Array.isArray(res.hits)) ? res.hits.map(h => _ftsHitToCmd(h, q)) : [];
      if(hits.length){
        const merged = base.slice(0, 8).concat(hits);
        _renderCmdItems(merged);
      }
    }catch(e){}
  }, 150);
}
function openCmdPalette(){
  const m = $('#cmdModal'); if(!m) return;
  m.classList.add('open');
  const inp = $('#cmdInput'); if(inp){ inp.value = ''; renderCmdList(''); setTimeout(() => inp.focus(), 0); }
}
function closeCmdPalette(){
  const m = $('#cmdModal'); if(m) m.classList.remove('open');
}
window.openCmdPalette = openCmdPalette;
window.closeCmdPalette = closeCmdPalette;
window.runCmdPalette = () => {
  if(cmdActiveList.length){ const c = cmdActiveList[0]; closeCmdPalette(); c.run(); }
};

// ---------- 失败/阻塞节点自愈（真实 POST /api/tasks/{id}/recover） ----------
window.recoverTaskAction = async (tid, action) => {
  const t = getTask(tid); if(!t) return;
  const body = { action };
  if(action === 'retry_with_note'){
    const note = window.prompt('附备注重试：请填写恢复说明（必填，将追加到任务说明中）', '');
    if(note == null) return;
    if(!note.trim()){ toast('恢复备注不能为空'); return; }
    body.note = note.trim();
  } else if(action === 'reassign'){
    const caps = new Set();
    agentOrder().forEach(id => {
      const d = agentDef(id) || {};
      (d.capabilities || []).forEach(c => caps.add('@' + c));
    });
    const cands = agentOrder().concat(Array.from(caps)).filter(x => x && x !== t.assignee);
    const assignee = window.prompt('改派到哪个执行者？当前：' + (t.assignee || '（待分配）') + '\n可选：' + cands.join(', '), cands[0] || '');
    if(assignee == null) return;
    if(!assignee.trim()){ toast('执行者不能为空'); return; }
    body.assignee = assignee.trim();
    const note = window.prompt('改派备注（可选）', '');
    if(note == null) return;
    if(note.trim()) body.note = note.trim();
  } else if(action === 'skip_unblock'){
    if(!window.confirm(`确定跳过 ${tid} 并解锁其下游任务吗？该操作将把状态置为 skipped 并写入审计事件。`)) return;
    const note = window.prompt('跳过原因（可选）', '');
    if(note == null) return;
    if(note.trim()) body.note = note.trim();
  } else {
    return;
  }
  try{
    const res = await api('/api/tasks/' + encodeURIComponent(tid) + '/recover', { method:'POST', body });
    const ns = res && res.task ? res.task.status : '';
    const ub = (res && res.unblocked && res.unblocked.length) ? `，已解锁下游：${res.unblocked.join(', ')}` : '';
    toast(`${tid} 自愈完成（${action}）→ ${(STATUS[ns] || [ns])[0]}${ub}`, 'ok');
    await refresh();
    if(state.selectedTaskId === tid) renderDrawer();
  }catch(e){
    toast('自愈失败：' + e.message, 'err');
  }
};

