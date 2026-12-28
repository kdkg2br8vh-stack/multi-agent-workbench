// ===== 顶栏 =====
function renderTop(){
  const h = state.health;
  const online = !!(h && h.ok);
  const tag = $('#svcTag');
  tag.className = 'svc-tag' + (online ? '' : ' off');
  tag.innerHTML = `<span class="dot ${online?'busy':'off'}"></span>${online?'在线':'离线'} · SSE ${state.sseOpen?'实时':'重连'}`;

  const b = state.board;
  renderSchedulerBtn();
  renderProjectSelector();
  const sel = $('#coordSel');
  const badge = $('#coordHealth');
  if(!b){
    badge.className = 'coord-badge err';
    badge.innerHTML = '<span class="dot off"></span>未加载';
    return;
  }
  const tasks = b.tasks || [];
  $('#kRunning').textContent = tasks.filter(t => t.status === 'running' || t.status === 'dispatching').length;
  $('#kReview').textContent  = tasks.filter(t => t.status === 'needs_review').length;
  $('#kFailed').textContent  = tasks.filter(t => t.status === 'failed').length;
  $('#kDone').textContent    = tasks.filter(t => t.status === 'done' || t.status === 'accepted').length;

  const coords = b.coordinators || [];
  const active = b.active_coordinator;
  sel.innerHTML = coords.map(c => `<option value="${esc(c.id)}" ${c.id===active?'selected':''}>${esc(c.name)}${c.enabled?'':'（未启用）'}</option>`).join('');
  const ac = b.coordinator;
  if(!ac){ badge.className='coord-badge err'; badge.innerHTML='<span class="dot off"></span>未加载'; return; }
  const ok = !!(ac.health && ac.health.ok);
  const isManual = ac.kind === 'manual';
  badge.className = 'coord-badge ' + (isManual ? '' : ok ? 'ok' : 'err');
  const txt = isManual ? '手动模式' : (ok ? '可用 · 就绪' : '不可用 · 探活失败');
  badge.innerHTML = `<span class="dot ${isManual?'idle':ok?'busy':'off'}"></span>${esc(txt)}`;
  badge.title = ac.name + (ac.health && ac.health.detail ? ' · ' + ac.health.detail : '');
  const clb = $('#coordLaunchBtn');
  if(clb){
    const showCoordLaunch = (active === 'antigravity-cdp' && !ok);
    clb.classList.toggle('on', showCoordLaunch);
    clb.disabled = !!state.launching['antigravity-cdp'];
    clb.textContent = state.launching['antigravity-cdp'] ? '启动中…' : '⚡ 9224桥启';
  }
  renderReviewMode();
  renderSummaryPush();
  renderPolicyBadge();
  renderRemediatePolicy();
}

// ===== T-20261222-010：顶栏急停开关（暂停/恢复派发） =====
function renderSchedulerBtn(){
  const btn = $('#schedPauseBtn');
  if(!btn) return;
  const paused = !!state.schedulerPaused;
  btn.classList.toggle('paused', paused);
  btn.textContent = paused ? '▶ 已暂停·恢复' : '⏸ 暂停派发';
  btn.title = paused
    ? '当前已暂停派发：queued 任务不派发，在途任务仍照常轮询与验收 — 点击恢复派发'
    : '急停：暂停 queued 任务派发（在途任务仍照常轮询与验收）';
  btn.disabled = !!state.schedulerBusy;
}
window.toggleSchedulerPause = async () => {
  if(state.schedulerBusy) return;
  const next = !state.schedulerPaused;
  state.schedulerBusy = true;
  renderSchedulerBtn();
  try{
    const res = await api('/api/settings/scheduler', { method:'PUT', body:{ paused: next } });
    const nowPaused = !!(res && (res.paused != null ? res.paused : res.scheduler_paused));
    state.schedulerPaused = nowPaused;
    toast(nowPaused
      ? '⏸ 已暂停派发：queued 任务不再派发（在途任务仍照常轮询与验收）'
      : '▶ 已恢复派发：queued 任务将立即派发', nowPaused ? 'err' : 'ok');
    await refresh();
  }catch(e){
    toast('切换派发开关失败：' + e.message, 'err');
  }finally{
    state.schedulerBusy = false;
    renderSchedulerBtn();
  }
};

function renderPolicyBadge(){
  const btn = $('#policyBtn');
  if(!btn) return;
  const rmMap = { manual:'人工', rule:'规则', coordinator:'自动' };
  const spMap = { off:'推关', coordinator:'推指', nizi:'推逆', both:'推双' };
  const remMap = { off:'关闭', draft:'出草案', auto:'自动修' };
  const rm = (state.reviewMode && state.reviewMode.mode) || 'manual';
  const sp = (state.summaryPush && state.summaryPush.mode) || 'off';
  const remS = state.remediateSettings || { mode:'draft', max_remediate_rounds:2 };
  const rem = remS.mode || 'draft';
  const rounds = remS.max_remediate_rounds == null ? 2 : remS.max_remediate_rounds;
  btn.title = `验收模式：${rmMap[rm] || rm} · 结项外推：${spMap[sp] || sp} · 自动补救：${remMap[rem] || rem}（最多自愈 ${rounds} 轮）（点击调整）`;
  btn.setAttribute('aria-label', btn.title);
}
window.togglePolicyPop = (force) => {
  const pop = $('#policyPop');
  if(!pop) return;
  const next = typeof force === 'boolean' ? force : !pop.classList.contains('on');
  pop.classList.toggle('on', next);
  const btn = $('#policyBtn');
  if(btn) btn.setAttribute('aria-expanded', next ? 'true' : 'false');
};
document.addEventListener('click', (e) => {
  const pop = $('#policyPop');
  if(pop && pop.classList.contains('on') && !e.target.closest('.policy-wrap')){
    pop.classList.remove('on');
    const btn = $('#policyBtn');
    if(btn) btn.setAttribute('aria-expanded', 'false');
  }
});
document.addEventListener('keydown', (e) => {
  if(e.key === 'Escape'){
    const pop = $('#policyPop');
    if(pop && pop.classList.contains('on')){
      pop.classList.remove('on');
      const btn = $('#policyBtn');
      if(btn) btn.setAttribute('aria-expanded', 'false');
    }
  }
});

// ===== T-20261226-002：顶栏策略气泡 · 自动补救三档开关（关闭 off / 出草案 draft / 自动修 auto） =====
const REMEDIATE_MODE_LABEL = { off:'关闭', draft:'出草案', auto:'自动修' };
const REMEDIATE_MODE_DESC = {
  off: '关闭：失败任务仍按原有验收 / 重试流程处理',
  draft: '出草案：失败后生成修复方案，待你确认派发',
  auto: '自动修：通过预检自动确认并派发补救任务'
};
function renderRemediatePolicy(){
  const rs = state.remediateSettings || { mode:'draft', max_remediate_rounds:2 };
  const mode = REMEDIATE_MODE_LABEL[rs.mode] ? rs.mode : 'draft';
  document.querySelectorAll('#remTabs .rm-tab').forEach(el => {
    const on = el.dataset.mode === mode;
    el.classList.toggle('on', on);
    el.setAttribute('aria-pressed', on ? 'true' : 'false');
  });
  const hint = $('#remRoundsHint');
  if(hint) hint.textContent = '最多自愈 ' + (rs.max_remediate_rounds == null ? 2 : rs.max_remediate_rounds) + ' 轮';
  const desc = $('#remPolicyDesc');
  if(desc) desc.textContent = REMEDIATE_MODE_DESC[mode] || REMEDIATE_MODE_DESC.draft;
  const popSp = $('#popSpNow');
  if(popSp){
    const sp = (state.summaryPush && state.summaryPush.mode) || 'off';
    const spNames = { off:'关闭', coordinator:'指挥官', 'agent-1':'Agent-1', both:'双端' };
    popSp.textContent = spNames[sp] || sp;
  }
  renderPolicyBadge();
}
async function setRemediateMode(mode){
  if(!REMEDIATE_MODE_LABEL[mode]){ toast('未知补救模式：' + mode, 'err'); return; }
  const box = $('#remTabs');
  if(box) box.querySelectorAll('button').forEach(b => b.disabled = true);
  const cur = state.remediateSettings || { mode:'draft', max_remediate_rounds:2 };
  const rounds = cur.max_remediate_rounds == null ? 2 : Number(cur.max_remediate_rounds);
  try{
    const res = await api('/api/settings/remediate', { method:'PUT', body:{ mode, max_remediate_rounds: rounds } });
    state.remediateSettings = res && res.mode ? res : { mode, max_remediate_rounds: rounds };
    renderRemediatePolicy();
    toast('自动补救已切换为「' + (REMEDIATE_MODE_LABEL[mode] || mode) + '」并持久化（最多自愈 ' + state.remediateSettings.max_remediate_rounds + ' 轮）', 'ok');
    await refresh();
  }catch(e){
    toast('切换自动补救失败：' + e.message, 'err');
    await refresh();
  }finally{
    if(box) box.querySelectorAll('button').forEach(b => b.disabled = false);
    renderRemediatePolicy();
  }
}
window.renderRemediatePolicy = renderRemediatePolicy;
window.setRemediateMode = setRemediateMode;

function renderSummaryPush(){
  const sp = state.summaryPush || { mode:'off' };
  document.querySelectorAll('#spTabs .rm-tab, #popSpTabs .rm-tab').forEach(el => {
    el.classList.toggle('on', el.dataset.mode === sp.mode);
  });
  const popSp = $('#popSpNow');
  if(popSp){
    const spNames = { off:'关闭', coordinator:'指挥官', 'agent-1':'Agent-1', both:'双端' };
    popSp.textContent = spNames[sp.mode] || sp.mode || '关闭';
  }
  const btn = $('#spTestBtn');
  if(btn){
    btn.disabled = (sp.mode === 'off');
    btn.title = btn.disabled
      ? '结项推送当前为「关闭」，请先选择「指挥官 / Agent-1 / 双端」后再测试推送'
      : '立刻推送最新战报（无战报时发一条测试播报）';
  }
}
async function setSummaryPush(mode){
  if(!['off','coordinator','agent-1','both'].includes(mode)){ toast('未知推送模式：' + mode); return; }
  const box = $('#spTabs');
  if(box) box.querySelectorAll('button').forEach(b => b.disabled = true);
  try{
    const res = await api('/api/settings/summary-push', { method:'PUT', body:{ mode } });
    state.summaryPush = res;
    renderSummaryPush();
    const names = { off:'关闭', coordinator:'最高指挥官(9224)', nizi:'Agent-1(9223)', both:'指挥官+Agent-1双端' };
    toast('结项自动推送已切换为「' + (names[mode] || mode) + '」', 'ok');
  }catch(e){
    toast('切换结项推送失败：' + e.message, 'err');
  }finally{
    if(box) box.querySelectorAll('button').forEach(b => b.disabled = false);
  }
}
async function testSummaryPush(){
  const btn = $('#spTestBtn');
  if(btn){ btn.disabled = true; btn.textContent = '推送中…'; }
  try{
    const res = await api('/api/settings/summary-push/test', { method:'POST', body:{} });
    if(res && res.ok) toast('✦ 结项战报推送成功', 'ok');
    else toast('推送部分失败：' + JSON.stringify((res && res.results) || res), 'err');
  }catch(e){
    toast('测试推送失败：' + e.message, 'err');
  }finally{
    if(btn){ btn.textContent = '测试推送'; renderSummaryPush(); }
  }
}

function renderReviewMode(){
  const rm = state.reviewMode || { mode:'manual', max_auto_retries:2 };
  document.querySelectorAll('#rmTabs .rm-tab, #popRmTabs .rm-tab').forEach(el => {
    el.classList.toggle('on', el.dataset.mode === rm.mode);
  });
  const retry = $('#rmRetry');
  if(retry) retry.textContent = '重试上限 ' + (rm.max_auto_retries == null ? 2 : rm.max_auto_retries);
  const popRetry = $('#popRmRetry');
  if(popRetry) popRetry.textContent = '重试上限 ' + (rm.max_auto_retries == null ? 2 : rm.max_auto_retries);
}
async function setReviewMode(mode){
  if(!['manual','rule','coordinator'].includes(mode)){ toast('未知验收模式：' + mode); return; }
  const box = $('#rmTabs');
  if(box) box.querySelectorAll('button').forEach(b => b.disabled = true);
  try{
    const res = await api('/api/settings/review-mode', { method:'PUT', body:{ mode } });
    state.reviewMode = res;
    renderReviewMode();
    const names = { manual:'人工验收', rule:'规则自动', coordinator:'指挥官全自动' };
    toast('验收模式已切换为「' + (names[mode] || mode) + '」并持久化');
    await refresh();
  }catch(e){
    toast('切换验收模式失败：' + e.message);
    await refresh();
  }finally{
    if(box) box.querySelectorAll('button').forEach(b => b.disabled = false);
  }
}

