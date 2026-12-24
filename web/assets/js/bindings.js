// ===== 事件绑定 =====
$('#themeBtn').onclick = () => {
  const cur = document.documentElement.getAttribute('data-theme') || 'dark';
  applyTheme(cur === 'light' ? 'dark' : 'light');
};
$('#refreshBtn').onclick = () => { refresh(); toast('已刷新任务板与探活状态'); };
$('#clearChatBtn').onclick = () => {
  state.chat = [];
  saveChat();
  ((state.board && state.board.plans) || []).forEach(p => { if(p && p.id != null) hiddenPlans.add(String(p.id)); });
  saveHiddenPlans();
  ((state.board && state.board.summaries) || []).forEach(s => { if(s && s.id != null) hiddenSummaries.add(String(s.id)); });
  saveHiddenSummaries();
  renderMsgs();
  toast('已清空本地对话、方案草案与结项战报卡（后端记录未删除）');
};
$('#kpiStrip').addEventListener('click', e => {
  const chip = e.target.closest('.kpi-chip'); if(!chip) return;
  window.toggleTaskPanel(true);
  const targetF = chip.dataset.jump;
  const tab = document.querySelector(`#tabs .tab[data-f="${targetF}"]`);
  if(tab) tab.click();
});
$('#taskSearch').addEventListener('input', e => {
  state.search = e.target.value.trim();
  renderTasks();
});
$('#closeDrawer').onclick = () => closeDrawer();
$('#drawerMask').onclick = () => closeDrawer();

$('#tabs').addEventListener('click', e => {
  const tab = e.target.closest('.tab'); if(!tab) return;
  document.querySelectorAll('#tabs .tab').forEach(x => x.classList.toggle('on', x === tab));
  state.filter = tab.dataset.f;
  renderTasks();
});
$('#taskList').addEventListener('click', e => {
  const el = e.target.closest('.task'); if(!el) return;
  openDrawer(el.dataset.id);
});
$('#coordSel').addEventListener('change', async e => {
  const id = e.target.value;
  try{
    await api('/api/coordinators/active', { method:'PUT', body:{ id }});
    toast('最高指挥官已切换为：' + id);
    await refresh();
  }catch(err){
    toast('切换失败：' + err.message);
    await refresh();
  }
});

function applySendMode(mode){
  state.sendMode = mode;
  document.querySelectorAll('#modeSwitch .m').forEach(el => el.classList.toggle('on', el.dataset.mode === mode));
  $('#sendBtn').textContent = mode === 'chat' ? '发送对话' : '生成方案';
  $('#goalInput').placeholder = mode === 'chat'
    ? '直接和最高指挥官对话（不走确认闸、不建卡入队）…'
    : '向最高指挥官下达目标，例如：汇总本周三个执行者的产出并生成周报…';
  $('#composerHint').textContent = mode === 'chat'
    ? '普通对话只回文本，绝不建卡入队；切到「生成方案」才出草案，且须操作员在确认闸勾选后才会派发。'
    : '生成方案 ≠ 派发；部分勾选时若取消前置任务，系统会自动拦截悬空依赖。';
}
$('#modeSwitch').addEventListener('click', e => {
  const m = e.target.closest('.m');
  if(m) applySendMode(m.dataset.mode);
});

$('#sendBtn').addEventListener('click', async () => {
  const v = $('#goalInput').value.trim();
  if(!v){ toast('先输入一句话'); return; }
  const b = state.board;
  if(!b){ toast('编排服务尚未连接'); return; }
  const active = b.active_coordinator;
  const ac = b.coordinator;
  const time = nowHM();
  const mode = state.sendMode;

  if(mode === 'chat'){
    if(active === 'manual'){
      toast('手动模式不支持普通对话，请切换到外部指挥官（如 antigravity-cdp）');
      return;
    }
    if(!ac || !ac.enabled){ toast('当前外部指挥官未启用（enabled=false），请先在协调者配置中启用'); return; }
    if(!ac.health || !ac.health.ok){ toast('当前外部指挥官探活失败：' + ((ac.health && ac.health.detail) || '不可用')); return; }
    pushUser(v, time);
    renderMsgs();
    const box = $('#msgs'); box.scrollTop = box.scrollHeight;
    $('#sendBtn').disabled = true; setPending(true);
    try{
      const res = await api('/api/chat', { method:'POST', body:{ message: v }});
      $('#goalInput').value = '';
      pushBot(res.reply, res.coordinator_name || active);
      toast(`对话已回复（${(res.reply || '').length} 字，未建卡入队）`);
    }catch(e){ toast('对话失败：' + e.message); }
    finally{ $('#sendBtn').disabled = false; setPending(false); }
    return;
  }

  if(active === 'manual'){
    pushUser(v, time);
    renderMsgs();
    const box = $('#msgs'); box.scrollTop = box.scrollHeight;
    const title = v.length > 40 ? v.slice(0, 40) + '…' : v;
    $('#sendBtn').disabled = true; setPending(true);
    try{
      const res = await api('/api/plans/request', { method:'POST', body:{
        goal: v,
        project_id: activeProjectForCreate(),
        summary: `手动草案：已把目标「${v.slice(0, 30)}${v.length > 30 ? '…' : ''}」拆为 1 条待确认任务，请操作员勾选、改派后确认派发。`,
        tasks: [{
          temp_id: 't1', title,
          brief: `按操作员目标执行：${v}\n完成后请贴回结构化回执与证据路径。`,
          acceptance: ['产物文件落盘且非空', '回执包含验证命令输出'],
          assignee: '', deps: [], priority: 0
        }]
      }});
      $('#goalInput').value = '';
      toast(`已由手动模式生成草案 ${res.id}，请勾选/改派后确认派发`);
      await refresh();
    }catch(e){ toast('生成草案失败：' + e.message); }
    finally{ $('#sendBtn').disabled = false; setPending(false); }
    return;
  }
  if(!ac || !ac.enabled){ toast('当前外部指挥官未启用（enabled=false），请先在协调者配置中启用'); return; }
  if(!ac.health || !ac.health.ok){ toast('当前外部指挥官探活失败：' + ((ac.health && ac.health.detail) || '不可用')); return; }
  pushUser(v, time);
  renderMsgs();
  $('#sendBtn').disabled = true; setPending(true);
  try{
    const res = await api('/api/plans/request', { method:'POST', body:{ goal: v, project_id: activeProjectForCreate() }});
    $('#goalInput').value = '';
    if(res && res.state === 'plain_reply'){
      pushBot(res.reply, res.coordinator_name || active);
      toast('回复不是合法草案，已按普通回复展示，未建卡入队');
    }else{
      toast(`已由 ${ac.name} 返回方案 ${res.id}（状态：${res.state}）`);
    }
    await refresh();
  }catch(e){ toast('生成方案失败：' + e.message); }
  finally{ $('#sendBtn').disabled = false; setPending(false); }
});

$('#newTaskBtn').onclick = () => $('#modalBg').classList.add('on');
$('#addAgentBtn').onclick = () => window.openAgentModal();
$('#agentModalBg').onclick = e => { if(e.target.id === 'agentModalBg') window.closeAgentModal(); };
$('#cancelTask').onclick = () => $('#modalBg').classList.remove('on');
$('#modalBg').onclick = e => { if(e.target.id === 'modalBg') $('#modalBg').classList.remove('on'); };
$('#saveTask').onclick = async () => {
  const title = $('#fTitle').value.trim(); if(!title){ toast('标题不能为空'); return; }
  const acc = $('#fAcc').value.split('\n').map(x => x.trim()).filter(Boolean);
  if(!acc.length){ toast('验收标准至少一条'); return; }
  const deps = $('#fDeps').value.split(/[,，\s]+/).map(x => x.trim()).filter(Boolean);
  const locks = $('#fLocks').value.split(/[,，\n\r]+/).map(x => x.trim()).filter(Boolean);
  try{
    const preset = ($('#fContract') || {}).value || '';
    const payload = { title, brief: $('#fBrief').value.trim(), acceptance: acc, deps, locks, assignee: $('#fAgent').value, project_id: activeProjectForCreate() };
    if(preset) payload.contracts = { preset_id: preset };
    const t = await api('/api/tasks', { method:'POST', body: payload });
    toast(`已创建任务 ${t.id}（${(STATUS[t.status] || [t.status])[0]}）${preset ? ' · 已挂载契约 ' + preset : ''}`);
    $('#modalBg').classList.remove('on');
    $('#fTitle').value = ''; $('#fBrief').value = ''; $('#fAcc').value = ''; $('#fDeps').value = ''; $('#fLocks').value = '';
    if($('#fContract')) $('#fContract').value = '';
    await refresh();
  }catch(e){ toast('创建失败：' + e.message); }
};
function autoGrow(){
  const el = $('#goalInput');
  el.style.height = 'auto';
  el.style.height = Math.min(el.scrollHeight, 110) + 'px';
}
$('#goalInput').addEventListener('input', autoGrow);
$('#goalInput').addEventListener('keydown', e => {
  if((e.ctrlKey || e.metaKey) && e.key === 'Enter'){ e.preventDefault(); $('#sendBtn').click(); }
});
document.addEventListener('keydown', e => {
  if((e.ctrlKey || e.metaKey) && e.key.toLowerCase() === 'k'){ e.preventDefault(); openCmdPalette(); return; }
  if(e.key === 'Escape'){
    if($('#cmdModal').classList.contains('open')){ closeCmdPalette(); return; }
    if($('#agentModalBg').classList.contains('on')){ window.closeAgentModal(); return; }
    if($('#contractModalBg').classList.contains('on')){ window.closeContractModal(); return; }
    if($('#modalBg').classList.contains('on')){ $('#modalBg').classList.remove('on'); return; }
    if($('#drawer').classList.contains('on')){ closeDrawer(); return; }
  }
});
setInterval(() => {
  const el = document.getElementById('thinkSec');
  if(el && state.pending) el.textContent = '推演中 · ' + Math.floor((Date.now() - state.pending) / 1000) + 's';
}, 1000);
window.copyMsg = (i) => {
  const m = state.chat[i]; if(!m) return;
  (navigator.clipboard ? navigator.clipboard.writeText(m.text) : Promise.reject())
    .then(() => toast('已复制到剪贴板', 'ok'))
    .catch(() => toast('复制失败：浏览器未授权剪贴板', 'err'));
};
window.quoteMsg = (i) => {
  const m = state.chat[i]; if(!m) return;
  applySendMode('chat');
  $('#goalInput').value = String(m.text).split('\n').slice(0, 4).map(x => '> ' + x).join('\n') + '\n\n';
  autoGrow(); $('#goalInput').focus();
};

