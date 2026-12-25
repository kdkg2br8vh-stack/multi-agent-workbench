function renderDockRoute(){
  const sel = $('#dockRoute'); if(!sel) return;
  const cur = sel.value;
  const caps = new Set();
  agentOrder().forEach(id => {
    const d = agentDef(id) || {};
    (d.capabilities || []).forEach(c => caps.add(String(c)));
  });
  const agents = agentOrder();
  let html = '<option value="">待分配（不指定执行者）</option>';
  if(caps.size){
    html += '<optgroup label="能力池自动路由">' + Array.from(caps).sort().map(c => `<option value="@${esc(c)}">@${esc(c)} 能力池</option>`).join('') + '</optgroup>';
  }
  html += '<optgroup label="指定执行者">' + agents.map(id => {
    const d = agentDef(id) || {};
    const modeLbl = d.mode ? (AGENT_MODE_LABEL[d.mode] || d.mode) : '';
    const caps = agentCaps(id);
    const suffix = (modeLbl ? '（' + modeLbl + '）' : '') + (caps.length ? ' · ' + caps.map(c => '@' + c).join(' ') : '');
    return `<option value="${esc(id)}">${esc(agentMeta(id).full + suffix)}</option>`;
  }).join('') + '</optgroup>';
  if(sel.dataset.sig !== html){ sel.innerHTML = html; sel.dataset.sig = html; }
  if(cur && (cur === '' || Array.from(sel.options).some(o => o.value === cur))) sel.value = cur;
}
window.renderDockRoute = renderDockRoute;

function renderDockContract(){
  const sel = $('#dockContract'); if(!sel) return;
  const cur = sel.value;
  const html = contractSelectHtml(cur);
  if(sel.dataset.sig !== html){ sel.innerHTML = html; sel.dataset.sig = html; }
  if(cur && Array.from(sel.options).some(o => o.value === cur)) sel.value = cur;
  const mode = ($('#dockMode') || {}).value || 'plan';
  sel.style.display = (mode === 'single') ? '' : 'none';
}
window.renderDockContract = renderDockContract;

async function quickDockSend(){
  const inp = $('#dockInput'); if(!inp) return;
  const val = inp.value.trim();
  if(!val){ toast('请先输入目标描述'); return; }
  const mode = ($('#dockMode') || {}).value || 'plan';
  const route = ($('#dockRoute') || {}).value || '';
  if(mode === 'chat' || mode === 'plan'){
    inp.value = '';
    switchView('commander');
    applySendMode(mode === 'plan' ? 'plan' : 'chat');
    const g = $('#goalInput'); g.value = val; autoGrow(); g.focus();
    $('#sendBtn').click();
    return;
  }
  const btn = $('#dockSendBtn');
  if(btn) btn.disabled = true;
  try{
    const title = val.length > 40 ? val.slice(0, 40) + '…' : val;
    const preset = ($('#dockContract') || {}).value || '';
    const payload = {
      title, brief: val,
      acceptance: ['产物文件落盘且非空', '回执包含验证命令输出'],
      assignee: route, deps: [], locks: [],
      project_id: activeProjectForCreate()
    };
    if(preset) payload.contracts = { preset_id: preset };
    const t = await api('/api/tasks', { method:'POST', body: payload });
    inp.value = '';
    toast(`已直建单任务 ${t.id}（${(STATUS[t.status] || [t.status])[0]}）`, 'ok');
    await refresh();
  }catch(e){
    toast('直建任务失败：' + e.message, 'err');
  }finally{
    if(btn) btn.disabled = false;
  }
}
window.quickDockSend = quickDockSend;

// ---------- Pre-Flight 预检器 ----------
function renderPreflight(){
  const el = $('#preflightBody'); if(!el) return;
  const allPlans = ((state.board && state.board.plans) || []).slice();
  const proposed = allPlans.filter(p => p.state === 'proposed')
    .sort((a, b) => String(b.created_at).localeCompare(String(a.created_at)));
  const histPlans = allPlans.filter(p => p.state !== 'proposed')
    .sort((a, b) => String(b.created_at).localeCompare(String(a.created_at)));
  let pid = state.preflight.planId;
  let p = pid ? getPlan(pid) : null;
  if(!p) pid = proposed.length ? proposed[0].id : null;
  p = pid ? getPlan(pid) : null;
  state.preflight.planId = pid;
  const badge = $('#pfBadge');
  if(!pid || !p){
    const histHtml = histPlans.slice(0, 8).map(x => {
      const st = x.state === 'approved' ? '已确认' : x.state === 'rejected' ? '已驳回' : String(x.state || '');
      const n = (x.items || []).length;
      const goal = String(x.goal || (x.items && x.items[0] && x.items[0].title) || '').slice(0, 30);
      return `<button class="pf-guide-item" onclick="loadPlanPreflight('${esc(x.id)}')">
        <span><b style="font-family:var(--font-mono);color:var(--gold-hi)">${esc(x.id)}</b> · ${esc(goal)}</span>
        <span class="pill ${x.state === 'approved' ? 'green' : 'red'}">${esc(st)} · ${n} 项</span>
      </button>`;
    }).join('');
    el.innerHTML = `<div class="pf-guide">
      <h4>方案 Pre-Flight 预检器</h4>
      <p>当前没有待确认的方案草案。可在左侧切换「生成方案」下达新目标，或点击下方任意历史方案加载只读拓扑预演。</p>
      <div class="pf-guide-list">${histHtml || '<div class="ui-empty"><b>暂无历史方案记录</b><p>可在左侧将发送模式切换为「生成方案」，输入目标后生成首个待确认草案。</p></div>'}</div>
    </div>`;
    if(badge) badge.textContent = '待草案 · 可预演历史';
    state.preflight.sig = '';
    state.preflight.data = null;
    state.preflight.error = null;
    return;
  }
  const isHist = p.state !== 'proposed';
  const u = planUi(p);
  const picked = (p.items || []).filter(it => isChecked(u, it));
  const selected = picked.map(it => it.temp_id);
  const overrides = {};
  picked.forEach(it => {
    const eff = effItem(u, it);
    overrides[it.temp_id] = { title: eff.title, brief: eff.brief, assignee: eff.assignee, deps: eff.deps, priority: eff.priority, locks: eff.locks || [] };
  });
  const sig = JSON.stringify({ pid, selected, overrides, state: p.state, updated: p.updated_at });
  if(state.preflight.sig !== sig && !state.preflight.loading){
    state.preflight.sig = sig;
    clearTimeout(state.preflight.timer);
    state.preflight.timer = setTimeout(() => runPreflight(pid, selected, overrides), 180);
  }
  const data = (state.preflight.data && state.preflight.data.plan_id === pid) ? state.preflight.data : null;
  const proposedOpts = proposed.map(x => `<option value="${esc(x.id)}" ${x.id === pid ? 'selected' : ''}>${esc(x.id)} · ${esc(String(x.goal || '').slice(0, 32))}（待确认）</option>`).join('');
  const histOpts = histPlans.map(x => `<option value="${esc(x.id)}" ${x.id === pid ? 'selected' : ''}>${esc(x.id)} · ${x.state === 'approved' ? '已确认' : x.state === 'rejected' ? '已驳回' : x.state}（只读预演）</option>`).join('');
  const planOpts = (proposedOpts ? `<optgroup label="待确认草案">${proposedOpts}</optgroup>` : '')
    + (histOpts ? `<optgroup label="历史方案（只读预演）">${histOpts}</optgroup>` : '');
  let body = '';
  if(state.preflight.loading && !data){
    body = '<div class="ui-empty is-loading"><span class="ui-spin"></span><span>正在分析依赖分层与路径锁串行化拓扑…</span></div>';
  } else if(state.preflight.error && !data){
    body = `<div class="ui-empty is-error"><b>预检请求失败</b><p>原因：${esc(state.preflight.error)}。请确认草案包含可解析的任务项且 8096 服务在线后重试。</p><div class="ui-empty-acts"><button class="btn small" onclick="runPreflightNow()">重新预检</button></div></div>`;
  } else if(!data){
    body = '<div class="ui-empty is-loading"><span class="ui-spin"></span><span>正在等待预检接口返回结果…</span></div>';
  } else {
    const layers = data.parallel_layers || [];
    const maxPar = layers.reduce((m, l) => Math.max(m, (l || []).length), 0);
    const offline = data.offline_assignees || [];
    const locks = data.lock_serializations || [];
    const warnings = data.warnings || [];
    const layersHtml = layers.length
      ? layers.map((l, i) => `<span class="pf-layer">第${i + 1}层：${esc((l || []).join(' ∥ '))}</span>`).join('<span class="pf-arrow">→</span>')
      : '<span class="fc-muted">（无任务）</span>';
    const warnHtml = warnings.length
      ? `<div class="pf-item ${offline.length ? 'warn' : ''}">
          <div class="pf-item-hd"><span>预检提示（${warnings.length}）</span><span class="pill ${offline.length ? 'amber' : 'green'}">${offline.length ? '存在离线/未注册指派' : '仅提示'}</span></div>
          ${warnings.map(w => `<div>• ${esc(w)}</div>`).join('')}
        </div>` : '<div class="pf-item ok"><div class="pf-item-hd"><span>预检通过</span><span class="pill green">无风险</span></div>未发现离线指派、依赖环或路径锁串行化风险。</div>';
    const lockHtml = locks.length
      ? `<div class="pf-item warn"><div class="pf-item-hd"><span>路径锁互斥预演（${locks.length} 处串行）</span><span class="pill amber">将串行</span></div>
          ${locks.map(x => `<div>• <code>${esc((x.tasks || []).join(' × '))}</code>${(x.locks || []).map(pr => ` <code>${esc(pr[0])}</code> ↔ <code>${esc(pr[1])}</code>`).join('；')}</div>`).join('')}
        </div>`
      : '<div class="pf-item ok"><div class="pf-item-hd"><span>路径锁互斥预演</span><span class="pill green">无死锁/无串行</span></div>未发现任务间路径锁冲突，可完全并行。</div>';
    body = `
      ${isHist ? `<div class="pf-hist-note">历史方案只读预演（${p.state === 'approved' ? '已确认入队' : p.state === 'rejected' ? '已驳回' : esc(p.state)}），不会重新派发或修改任务。</div>` : ''}
      <div class="pf-metrics">
        <div class="pf-metric"><div class="lbl">关键路径深度</div><div class="val" style="color:var(--blue)">${data.critical_path_len || 0} 层</div></div>
        <div class="pf-metric"><div class="lbl">最大并行度</div><div class="val" style="color:var(--green)">${maxPar} 路</div></div>
        <div class="pf-metric"><div class="lbl">路径锁串行段</div><div class="val" style="color:var(--amber)">${locks.length} 处</div></div>
        <div class="pf-metric"><div class="lbl">离线/未注册</div><div class="val" style="color:${offline.length ? 'var(--red)' : 'var(--green)'}">${offline.length} 个</div></div>
      </div>
      <div class="pf-item"><div class="pf-item-hd"><span>并行分层（拓扑）</span><span class="pill blue">${data.task_count || 0} 条已勾选</span></div>
        <div class="pf-layers">${layersHtml}</div>
      </div>
      ${warnHtml}
      ${lockHtml}
      ${offline.length ? `<div class="pf-item bad"><div class="pf-item-hd"><span>离线指派</span><span class="pill red">${offline.length}</span></div>
        <div>${offline.map(a => `<span class="pill red" style="margin-right:4px">${esc(a)}</span>`).join('')}</div>
        <div class="pf-acts" style="border:0;padding:6px 0 0;margin:0;justify-content:flex-start"><button class="btn small" onclick="fixPreflightOffline()">一键修正离线指派（改为待分配）</button></div>
      </div>` : ''}
      <div class="pf-acts">
        <button class="btn small" onclick="runPreflightNow()">重新预检</button>
        ${isHist ? '' : `<button class="btn small ghost" onclick="rejectPlan('${esc(pid)}')">驳回</button>
        <button class="btn small primary" ${p.state !== 'proposed' ? 'disabled' : ''} onclick="confirmPlanFromPreflight('${esc(pid)}')">确认无误 · 入队派发</button>`}
      </div>`;
  }
  el.innerHTML = `<select class="pf-select" id="pfPlanSel" onchange="selectPreflightPlan(this.value)">${planOpts}</select>${body}`;
  if(badge) badge.textContent = state.preflight.loading ? '预检中…' : (data ? ((isHist ? '历史预演 · ' : '') + (data.warnings && data.warnings.length ? `发现 ${data.warnings.length} 项提示` : '预检通过')) : (isHist ? '历史方案 · 等待预检' : '等待预检'));
}
async function runPreflight(pid, selected, overrides){
  if(!pid) return;
  state.preflight.loading = true;
  state.preflight.error = null;
  try{
    const res = await api('/api/plans/' + encodeURIComponent(pid) + '/preflight', { method:'POST', body:{ selected, overrides } });
    state.preflight.data = res;
    state.preflight.loading = false;
    if(state.preflight.planId === pid){ renderPreflight(); }
  }catch(e){
    state.preflight.error = e.message;
    state.preflight.loading = false;
    if(state.preflight.planId === pid){ renderPreflight(); }
  }
}
window.loadPlanPreflight = (pid) => {
  if(!pid) return;
  state.preflight.planId = pid;
  state.preflight.sig = '';
  state.preflight.data = null;
  state.preflight.error = null;
  state.preflight.loading = false;
  renderPreflight();
};
window.selectPreflightPlan = (pid) => { window.loadPlanPreflight(pid); };
window.runPreflightNow = () => {
  state.preflight.sig = '';
  state.preflight.loading = false;
  renderPreflight();
};
window.fixPreflightOffline = () => {
  const pid = state.preflight.planId; if(!pid) return;
  const p = getPlan(pid); if(!p) return;
  const data = state.preflight.data;
  const offline = (data && data.offline_assignees) || [];
  if(!offline.length) return;
  const u = planUi(p);
  let n = 0;
  (p.items || []).forEach(it => {
    const eff = effItem(u, it);
    if(offline.includes(eff.assignee)){
      u.ov[it.temp_id] = u.ov[it.temp_id] || {};
      u.ov[it.temp_id].assignee = '';
      n++;
    }
  });
  state.preflight.sig = '';
  state.preflight.data = null;
  renderMsgs();
  renderPreflight();
  toast(`已把 ${n} 条离线指派改为待分配，正在重新预检`, 'ok');
};
window.confirmPlanFromPreflight = async (pid) => {
  const p = getPlan(pid); if(!p) return;
  if(p.state !== 'proposed'){ toast('历史方案只读预演，不可再次派发'); return; }
  const u = planUi(p);
  const picked = (p.items || []).filter(it => isChecked(u, it));
  if(!picked.length){ toast('至少勾选一条任务'); return; }
  await confirmPlan(pid);
  state.preflight.planId = null;
  state.preflight.sig = '';
  state.preflight.data = null;
  state.preflight.error = null;
  renderPreflight();
};

// ---------- 路径锁矩阵与泳道时间线 ----------
window.setLockWindow = (win) => {
  state.lockWindow = win || 'today';
  renderLocksView();
};
