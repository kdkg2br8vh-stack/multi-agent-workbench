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

function fmtUploadSize(n){
  const v = Number(n || 0);
  if(v < 1024) return v + ' B';
  if(v < 1048576) return (v / 1024).toFixed(1) + ' KB';
  return (v / 1048576).toFixed(2) + ' MB';
}
function safeUploadHref(url){
  const u = String(url || '');
  return u.startsWith('/api/uploads/') ? (API_BASE + u) : '#';
}
function renderAttachTray(){
  const tray = $('#attachTray'); if(!tray) return;
  const list = Array.isArray(state.attachments) ? state.attachments : [];
  if(!list.length){ tray.style.display = 'none'; tray.innerHTML = ''; return; }
  tray.style.display = 'flex';
  tray.innerHTML = list.map((a, i) => {
    const href = safeUploadHref(a.url);
    const thumb = (a.is_image && href !== '#')
      ? `<img class="attach-thumb" src="${esc(href)}" alt="${esc(a.name)}">`
      : `<span class="attach-ico">📄</span>`;
    return `<div class="attach-chip" title="${esc(a.path || a.name)}">
      ${thumb}
      <span class="attach-name">${esc(a.name)}</span>
      <span class="attach-size">${esc(fmtUploadSize(a.size))}</span>
      <button type="button" class="attach-del" onclick="removeComposerAttachment(${i})" title="移除附件">×</button>
    </div>`;
  }).join('');
}
window.removeComposerAttachment = async (idx) => {
  const list = state.attachments || [];
  const item = list[idx];
  if(!item) return;
  list.splice(idx, 1);
  renderAttachTray();
  if(item.id){
    try{ await api('/api/uploads/' + encodeURIComponent(item.id), { method:'DELETE' }); }catch(e){}
  }
};
async function uploadSingleFile(file){
  if(!file) return null;
  if(file.size > 20 * 1024 * 1024){
    toast(`文件 ${file.name || '附件'} 超过 20 MB 上限`, 'err');
    return null;
  }
  const fname = file.name || ('paste-' + Date.now() + ((file.type || '').includes('png') ? '.png' : '.bin'));
  const resp = await fetch(API_BASE + '/api/uploads', {
    method: 'POST',
    headers: {
      'Content-Type': file.type || 'application/octet-stream',
      'X-File-Name': encodeURIComponent(fname),
    },
    body: file,
  });
  const txt = await resp.text();
  let data = {};
  try{ data = JSON.parse(txt || '{}'); }catch(e){ data = { error: txt }; }
  if(!resp.ok) throw new Error(data.error || ('HTTP ' + resp.status));
  return data;
}
window.uploadComposerFiles = async (fileList) => {
  const files = Array.from(fileList || []).filter(Boolean);
  if(!files.length) return;
  const btn = $('#attachBtn');
  if(btn){ btn.disabled = true; btn.textContent = '上传中…'; }
  let okCnt = 0;
  try{
    for(const f of files){
      try{
        const meta = await uploadSingleFile(f);
        if(meta){
          state.attachments.push(meta);
          okCnt++;
          renderAttachTray();
        }
      }catch(e){
        toast(`上传 ${f.name || '附件'} 失败：${e.message}`, 'err');
      }
    }
    if(okCnt) toast(`已添加 ${okCnt} 个附件，发送时将自动附带本地路径`, 'ok');
  }finally{
    if(btn){ btn.disabled = false; btn.textContent = '📎 附件'; }
    const inp = $('#attachFileInput'); if(inp) inp.value = '';
  }
};
if($('#attachBtn') && $('#attachFileInput')){
  $('#attachBtn').onclick = () => $('#attachFileInput').click();
  $('#attachFileInput').addEventListener('change', e => {
    if(e.target && e.target.files && e.target.files.length) window.uploadComposerFiles(e.target.files);
  });
}
if($('#goalInput')){
  $('#goalInput').addEventListener('paste', e => {
    const dt = e.clipboardData;
    if(!dt || !dt.items) return;
    const files = [];
    for(const it of Array.from(dt.items)){
      if(it.kind === 'file'){
        const f = it.getAsFile();
        if(f) files.push(f);
      }
    }
    if(files.length){
      e.preventDefault();
      window.uploadComposerFiles(files);
    }
  });
}
if($('#composerDock')){
  const dock = $('#composerDock');
  let dragDepth = 0;
  const hasFiles = e => !!(e.dataTransfer && Array.from(e.dataTransfer.types || []).includes('Files'));
  dock.addEventListener('dragenter', e => { if(!hasFiles(e)) return; e.preventDefault(); dragDepth++; dock.classList.add('drag-over'); });
  dock.addEventListener('dragover', e => { if(!hasFiles(e)) return; e.preventDefault(); });
  dock.addEventListener('dragleave', e => { if(!hasFiles(e)) return; e.preventDefault(); dragDepth = Math.max(0, dragDepth - 1); if(!dragDepth) dock.classList.remove('drag-over'); });
  dock.addEventListener('drop', e => {
    if(!hasFiles(e)) return;
    e.preventDefault(); dragDepth = 0; dock.classList.remove('drag-over');
    if(e.dataTransfer && e.dataTransfer.files && e.dataTransfer.files.length){
      window.uploadComposerFiles(e.dataTransfer.files);
    }
  });
}

$('#sendBtn').addEventListener('click', async () => {
  const vRaw = $('#goalInput').value.trim();
  const atts = (state.attachments || []).slice();
  if(!vRaw && !atts.length){ toast('先输入一句话或添加附件'); return; }
  const b = state.board;
  if(!b){ toast('编排服务尚未连接'); return; }
  const active = b.active_coordinator;
  const ac = b.coordinator;
  const time = nowHM();
  const mode = state.sendMode;
  const v = vRaw || (mode === 'chat' ? '请查看我上传的附件并处理' : '请结合我上传的附件制定执行方案');

  if(mode === 'chat'){
    if(active === 'manual'){
      toast('手动模式不支持普通对话，请切换到外部指挥官（如 antigravity-cdp）');
      return;
    }
    if(!ac || !ac.enabled){ toast('当前外部指挥官未启用（enabled=false），请先在协调者配置中启用'); return; }
    if(!ac.health || !ac.health.ok){ toast('当前外部指挥官探活失败：' + ((ac.health && ac.health.detail) || '不可用')); return; }
    pushUser(v, time, atts);
    state.attachments = []; renderAttachTray();
    renderMsgs();
    const box = $('#msgs'); box.scrollTop = box.scrollHeight;
    $('#sendBtn').disabled = true; setPending(true);
    try{
      const res = await api('/api/chat', { method:'POST', body:{ message: v, attachments: atts }});
      $('#goalInput').value = '';
      pushBot(res.reply, res.coordinator_name || active);
      toast(`对话已回复（${(res.reply || '').length} 字，未建卡入队）`);
    }catch(e){
      if(atts.length && !state.attachments.length){ state.attachments = atts; renderAttachTray(); }
      toast('对话失败：' + e.message);
    }
    finally{ $('#sendBtn').disabled = false; setPending(false); }
    return;
  }

  if(active === 'manual'){
    pushUser(v, time, atts);
    state.attachments = []; renderAttachTray();
    renderMsgs();
    const box = $('#msgs'); box.scrollTop = box.scrollHeight;
    const title = v.length > 40 ? v.slice(0, 40) + '…' : v;
    const attLines = atts.length ? ('\n附件路径：\n' + atts.map(a => '- ' + (a.path || a.name)).join('\n')) : '';
    $('#sendBtn').disabled = true; setPending(true);
    try{
      const res = await api('/api/plans/request', { method:'POST', body:{
        goal: v,
        attachments: atts,
        project_id: activeProjectForCreate(),
        summary: `手动草案：已把目标「${v.slice(0, 30)}${v.length > 30 ? '…' : ''}」拆为 1 条待确认任务，请操作员勾选、改派后确认派发。`,
        tasks: [{
          temp_id: 't1', title,
          brief: `按操作员目标执行：${v}${attLines}\n完成后请贴回结构化回执与证据路径。`,
          acceptance: ['产物文件落盘且非空', '回执包含验证命令输出'],
          assignee: '', deps: [], priority: 0
        }]
      }});
      $('#goalInput').value = '';
      toast(`已由手动模式生成草案 ${res.id}，请勾选/改派后确认派发`);
      await refresh();
    }catch(e){
      if(atts.length && !state.attachments.length){ state.attachments = atts; renderAttachTray(); }
      toast('生成草案失败：' + e.message);
    }
    finally{ $('#sendBtn').disabled = false; setPending(false); }
    return;
  }
  if(!ac || !ac.enabled){ toast('当前外部指挥官未启用（enabled=false），请先在协调者配置中启用'); return; }
  if(!ac.health || !ac.health.ok){ toast('当前外部指挥官探活失败：' + ((ac.health && ac.health.detail) || '不可用')); return; }
  pushUser(v, time, atts);
  state.attachments = []; renderAttachTray();
  renderMsgs();
  $('#sendBtn').disabled = true; setPending(true);
  try{
    const res = await api('/api/plans/request', { method:'POST', body:{ goal: v, attachments: atts, project_id: activeProjectForCreate() }});
    $('#goalInput').value = '';
    if(res && res.state === 'plain_reply'){
      pushBot(res.reply, res.coordinator_name || active);
      toast('回复不是合法草案，已按普通回复展示，未建卡入队');
    }else{
      toast(`已由 ${ac.name} 返回方案 ${res.id}（状态：${res.state}）`);
    }
    await refresh();
  }catch(e){
    if(atts.length && !state.attachments.length){ state.attachments = atts; renderAttachTray(); }
    toast('生成方案失败：' + e.message);
  }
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

