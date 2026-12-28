// ===== 右栏：Agent 泳道 =====
function renderAgentSelect(){
  const sel = $('#fAgent');
  if(!sel) return;
  const cur = sel.value;
  const ids = agentOrder();
  const opts = ids.map(id => {
    const m = agentMeta(id);
    const d = agentDef(id) || {};
    const mode = d.mode ? (AGENT_MODE_LABEL[d.mode] || d.mode) : '';
    const caps = agentCaps(id);
    const capsTxt = caps.length ? ' · ' + caps.map(c => '@' + c).join(' ') : '';
    return `<option value="${esc(id)}">${esc(m.full)}${mode ? '（' + esc(mode) + '）' : ''}${esc(capsTxt)}</option>`;
  }).join('') + '<option value="">待分配</option>';
  if(sel.dataset.sig !== opts){ sel.innerHTML = opts; sel.dataset.sig = opts; }
  sel.value = (cur === '' || ids.indexOf(cur) >= 0) ? cur : '';
}
function laneStats(aid){
  const ts = ((state.board && state.board.tasks) || []).filter(t => t.assignee === aid);
  const done = ts.filter(t => t.status === 'done' || t.status === 'accepted').length;
  const bad = ts.filter(t => t.status === 'failed').length;
  return `<div class="lane-stats"><div><b>${ts.length}</b>累计</div><div><b style="color:var(--green)">${done}</b>完结</div><div><b style="color:${bad ? 'var(--red)' : 'var(--text)'}">${bad}</b>异常</div></div>`;
}
function lastReplyFor(aid){
  const b = state.board; if(!b) return '';
  let best = '';
  for(const t of (b.tasks || [])){
    if(t.assignee !== aid) continue;
    for(const att of (t.attempts || [])){
      const r = att.result;
      if(r && r.received_at && String(r.received_at) > best) best = String(r.received_at);
    }
  }
  return best ? fmtTime(best) : '—';
}
function healthDetailZh(detail, online){
  const raw = String(detail || '');
  if(!raw) return online ? '' : '桥接服务未响应';
  const d = raw.toLowerCase();
  if(d.includes('adapter not implemented')) return '尚未接入该通道适配器（占位保留）';
  if(d.includes('timed out') || d.includes('timeout')) return '桥接服务连接超时（未启动或端口未监听）';
  if(d.includes('bridge unreachable')) return '桥接服务不可达（未启动或端口未监听）';
  if(d.includes('connection refused') || d.includes('actively refused') || d.includes('winerror 10061') || raw.includes('积极拒绝')) return '桥接服务未启动（端口未监听）';
  if(d.includes('cdp unreachable')) return 'CDP 调试端口未开启（未启动或未带调试参数）';
  if(d.includes('target_dialog_busy')) return '目标窗口正忙，暂不可派发';
  if(/[\u4e00-\u9fff]/.test(raw)) return raw;
  return online ? '运行正常' : '桥接服务不可用';
}
function renderLanes(){
  const el = $('#lanes'); if(!el) return;
  const b = state.board;
  if(!b){
    el.innerHTML = '<div class="msg sys">加载中…</div>';
    const cp = $('#capPoolTable'); if(cp) cp.innerHTML = '<div class="pf-empty">加载中…</div>';
    return;
  }
  const ids = agentOrder();
  const fc = $('#fleetCount'); if(fc) fc.textContent = String(ids.length);
  el.innerHTML = ids.map(aid => {
    const ag = (b.agents && b.agents[aid]) || {};
    const def = agentDef(aid) || {};
    const meta = agentMeta(aid);
    const caps = Array.isArray(ag.capabilities) ? ag.capabilities : (Array.isArray(def.capabilities) ? def.capabilities : []);
    const online = !!ag.online;
    const cur = ag.current_task ? (b.tasks || []).find(t => t.id === ag.current_task) : null;
    const q = ag.queue || [];
    const curTask = cur || (b.tasks || []).find(t => t.assignee === aid && (t.status === 'running' || t.status === 'dispatching')) || null;
    const busy = !!(curTask || ag.busy);
    const detail = (ag.health && ag.health.detail) || '';
    const rtt = (ag.health && ag.health.latency_ms != null) ? (ag.health.latency_ms + 'ms') : '—';
    const channel = ag.channel || def.channel || '';
    const mode = ag.mode || def.mode || 'builtin';
    const isBuiltin = !!ag.builtin || !!def.builtin;
    const canLaunch = isBuiltin || !!(state.launchers && state.launchers[aid]) || !!(def.config && String(def.config.launch_cmd || '').trim());
    const cnt = ag.counts || {};
    const total = (cnt.total != null) ? cnt.total : ((b.tasks || []).filter(t => t.assignee === aid).length);
    const done = (cnt.done != null) ? cnt.done : ((b.tasks || []).filter(t => t.assignee === aid && (t.status === 'done' || t.status === 'accepted')).length);
    const sub = `<span class="fc-chan">${esc(channel || '未配置通道')}</span>` + (online ? `<span class="fc-rtt">RTT ${esc(rtt)}</span>` : '');
    return `<div class="fleet-card ${online ? '' : 'offline'}">
      <div class="fc-top">
        <div class="fc-avatar av-${esc(meta.color)}">${esc(meta.mono)}</div>
        <div class="fc-title">
          <div class="fc-name">${esc(meta.full)} ${modeBadgeHtml(mode)}</div>
          <div class="fc-sub">${sub}</div>
        </div>
        ${!online ? renderLiveStatus('offline')
          : (busy || curTask) ? renderLiveStatus('running', { label: (curTask && curTask.id) ? ('Working · 执行 ' + curTask.id) : 'Working · 忙碌中', since: curTask ? taskLiveSince(curTask, taskLiveKind(curTask) || 'running') : Date.now(), tone: 'lv-mint' })
          : renderLiveStatus('idle')}
      </div>
      <div class="fc-caps">${caps.length ? caps.map(c => `<span class="cap-chip">@${esc(c)}</span>`).join('') : '<span class="fc-muted">未声明能力标签（可在配置中补充）</span>'}</div>
      <div class="fc-status"${detail ? ` title="原始探活信息：${esc(detail)}"` : ''}>${!online ? '⚠ 离线：' + esc(healthDetailZh(detail, false)) : cur ? `当前执行：<b>${esc(cur.id)}</b> ${esc(cur.title)}` : `等待派发指令${q.length ? '（队列中 ' + q.length + ' 条待处理）' : ''}`}</div>
      <div class="fc-stats">
        <div><b>${Number(total)}</b>累计</div>
        <div><b>${Number(done)}</b>完结</div>
        <div><b>${q.length}</b>排队</div>
      </div>
      <div class="fc-acts">
        ${!online && canLaunch ? `<button class="btn small primary" ${state.launching[aid] ? 'disabled' : ''} onclick="launchAgent('${esc(aid)}')">${state.launching[aid] ? '启动中…' : '⚡ 桥模式启动'}</button>` : ''}
        <button class="btn small" onclick="probeBridges()">探活</button>
        <button class="btn small" onclick="openAgentModal('${esc(aid)}')">配置</button>
        ${isBuiltin ? '' : `<button class="btn small danger" onclick="deleteAgent('${esc(aid)}')">删除</button>`}
      </div>
    </div>`;
  }).join('');
  renderCapPool();
}
function renderCapPool(){
  const box = $('#capPoolTable'); if(!box) return;
  const b = state.board; if(!b) return;
  const summary = $('#capPoolSummary');
  const pool = new Map();
  agentOrder().forEach(aid => {
    const ag = (b.agents && b.agents[aid]) || {};
    const def = agentDef(aid) || {};
    const caps = Array.isArray(ag.capabilities) ? ag.capabilities : (Array.isArray(def.capabilities) ? def.capabilities : []);
    caps.forEach(c => {
      const key = String(c).replace(/^@/, '');
      if(!pool.has(key)) pool.set(key, []);
      pool.get(key).push({ aid, ag });
    });
  });
  const caps = Array.from(pool.keys()).sort();
  if(summary) summary.textContent = caps.length ? `${caps.length} 个能力池` : '0 个已声明 · 示例预览';
  if(!caps.length){
    const sample = ['code', 'review', 'ops'];
    const rows = sample.map(cap => `<tr>
      <td><span class="cap-chip">@${cap}</span></td>
      <td><span class="fc-muted">暂无 Agent 声明该能力标签</span></td>
      <td><span class="pill gray">未命中（待配置）</span></td>
      <td><span class="fc-muted">在「配置」中为 Agent 添加 @${cap} 后，按 在线 &gt; 空闲 &gt; 无锁冲突 &gt; 低 RTT 自动命中</span></td>
    </tr>`).join('');
    box.innerHTML = `<table class="data-table"><thead><tr><th>能力池</th><th>候选 Agent（状态）</th><th>当前路由命中</th><th>命中依据</th></tr></thead><tbody>${rows}</tbody></table>
      <div class="fc-muted" style="margin-top:8px">当前所有 Agent 的 capabilities 均为空，上表为常见能力池占位预览；配置标签后此处显示真实候选与命中结果。</div>`;
    return;
  }
  const rows = caps.map(cap => {
    const list = pool.get(cap).map(x => {
      const ag = x.ag;
      const def = agentDef(x.aid) || {};
      const online = !!ag.online;
      const busy = !!(ag.current_task || ag.busy);
      const rtt = (ag.health && ag.health.latency_ms != null) ? Number(ag.health.latency_ms) : null;
      const mode = String(ag.mode || def.mode || 'builtin').toLowerCase();
      return { aid: x.aid, ag, online, busy, rtt, mode };
    });
    const onlineList = list.filter(x => x.online);
    const idle = onlineList.filter(x => !x.busy);
    const cands = (idle.length ? idle : onlineList).slice().sort((a, b2) => (a.rtt == null ? 1e9 : a.rtt) - (b2.rtt == null ? 1e9 : b2.rtt));
    const hit = cands[0] || null;
    const candHtml = list.map(x => {
      const meta = agentMeta(x.aid);
      const stateTxt = !x.online ? '离线' : x.busy ? '忙碌' : '空闲';
      const pill = !x.online ? 'red' : x.busy ? 'blue' : 'green';
      return `<span class="pill ${pill}" style="margin-right:4px" title="${esc((x.ag.health && x.ag.health.detail) || '')}">${esc(meta.name)} · ${stateTxt}${x.online && x.rtt != null ? ' · ' + x.rtt + 'ms' : ''}</span>${modeBadgeHtml(x.mode)} `;
    }).join('');
    return `<tr>
      <td><span class="cap-chip">@${esc(cap)}</span></td>
      <td>${candHtml}</td>
      <td>${hit ? `<span class="pill green">${esc(agentMeta(hit.aid).full)}</span> ${modeBadgeHtml(hit.mode)}` : '<span class="pill red">无在线候选（将等待上线）</span>'}</td>
      <td>${list.length} 个候选 · 在线 ${onlineList.length} · 空闲 ${idle.length}</td>
    </tr>`;
  }).join('');
  box.innerHTML = `<table class="data-table"><thead><tr><th>能力池</th><th>候选 Agent（状态）</th><th>当前路由命中</th><th>命中依据</th></tr></thead><tbody>${rows}</tbody></table>`;
}
window.renderCapPool = renderCapPool;
window.probeBridges = async () => {
  try{
    const h = await api('/health');
    state.health = h;
    const parts = agentOrder().map(aid => {
      const x = (h.bridges || {})[aid] || {};
      return `${agentMeta(aid).name}:${x.ok ? '在线' : '离线'}`;
    });
    toast('探活完成 — ' + parts.join(' · '));
    await refresh();
  }catch(e){ toast('探活失败：' + e.message); }
};
window.toggleLaneQueue = (aid) => {
  state.expandedLanes[aid] = (state.expandedLanes[aid] === false);
  renderLanes();
};
window.configLauncherPath = async (aid) => {
  const cur = (state.launchers[aid] && state.launchers[aid].exe) || '';
  const name = (state.launchers[aid] && state.launchers[aid].name) || agentMeta(aid).full || aid;
  const val = window.prompt(`配置 ${name} 的可执行文件 (.exe) 完整路径：\n（从工作台启动时将自动附带桥接调试参数）`, cur);
  if(val === null) return;
  try{
    await api('/api/launchers/' + encodeURIComponent(aid), { method:'PUT', body:{ exe: val.trim() }});
    toast(`已保存 ${name} 启动路径`, 'ok');
    await refresh();
  }catch(e){ toast('保存路径失败：' + e.message, 'err'); }
};
window.launchAgent = async (aid, allowRestart) => {
  state.launching[aid] = true;
  renderTop(); renderLanes();
  try{
    const res = await api('/api/agents/' + encodeURIComponent(aid) + '/launch', {
      method:'POST', body:{ allow_restart: !!allowRestart, wait_s: 12 }
    });
    toast(res.detail || `${aid} 已按桥模式启动`, 'ok');
    await refresh();
  }catch(e){
    const d = e.data || {};
    if(e.status === 409 && d.status === 'running_without_bridge'){
      const warn = aid === 'antigravity-cdp'
        ? `${d.detail}\n\n⚠ 注意：强制重启 Antigravity 会中断当前桌面端对话。确定要立即关闭并以桥模式（9224）重启吗？`
        : `${d.detail}\n\n是否关闭现有普通进程，并立即以桥模式（${d.bridge_mode || ''}）重新启动？`;
      if(window.confirm(warn)){
        state.launching[aid] = false;
        return window.launchAgent(aid, true);
      }
      toast('已取消重启，未影响现有进程');
    } else if(e.status === 400 && d.status === 'exe_not_found'){
      toast(d.detail || '未找到可执行文件', 'err');
      const cur = d.exe || '';
      const val = window.prompt(`${d.detail}\n\n请粘贴该程序的 .exe 完整路径，保存后将自动按桥模式启动：`, cur);
      if(val && val.trim()){
        await api('/api/launchers/' + encodeURIComponent(aid), { method:'PUT', body:{ exe: val.trim() }});
        state.launching[aid] = false;
        return window.launchAgent(aid, false);
      }
    } else {
      toast('桥模式启动失败：' + (d.detail || e.message), 'err');
    }
  }finally{
    state.launching[aid] = false;
    renderTop(); renderLanes();
  }
};
window.launchAllOffline = async () => {
  const targets = agentOrder().filter(aid => {
    const ag = state.board && state.board.agents && state.board.agents[aid];
    const def = agentDef(aid) || {};
    const lc = state.launchers[aid];
    const hasLc = !!(lc && lc.exe_exists);
    const hasCmd = !!(def.config && String(def.config.launch_cmd || '').trim());
    return ag && !ag.online && (hasLc || hasCmd);
  });
  if(!targets.length){
    toast('当前没有可一键启动的离线单元（已在线或尚未配置 .exe 路径）');
    return;
  }
  toast('正在以桥模式启动：' + targets.map(id => agentMeta(id).name || id).join('、'));
  for(const aid of targets){
    await window.launchAgent(aid, false);
  }
};

// ===== 接入 / 编辑 Agent 弹窗（CDP / MCP 双模，T-20261222-008） =====
window.openAgentModal = (aid) => {
  const isEdit = !!aid;
  const def = isEdit ? (agentDef(aid) || { id: aid, name: aid }) : {};
  const cfg = (def.config && typeof def.config === 'object') ? def.config : {};
  state.agentModal = { editing: isEdit ? aid : null, mode: 'cdp', mcpTools: [], cliProbe: null };
  $('#agentModalTitle').textContent = isEdit ? ('编辑 Agent · ' + (def.name || aid)) : '接入 Agent';
  $('#agId').value = isEdit ? aid : '';
  $('#agId').disabled = isEdit;
  $('#agName').value = isEdit ? (def.name || aid) : '';
  if($('#agCaps')) $('#agCaps').value = isEdit ? agentCaps(aid).join(', ') : '';
  $('#agentBuiltinTab').style.display = (isEdit && def.builtin) ? '' : 'none';
  // CDP 回填
  $('#agCdpUrl').value = cfg.cdp || cfg.cdp_url || 'http://127.0.0.1:9223';
  const prof = cfg.profile;
  const profObj = (prof && typeof prof === 'object') ? prof : {};
  $('#agCdpProfile').value = (prof && typeof prof === 'object') ? JSON.stringify(prof, null, 2) : (typeof prof === 'string' ? prof : '');
  const inc = profObj.target_include || [];
  $('#agCdpInclude').value = Array.isArray(inc) ? inc.join(', ') : String(inc || '');
  $('#agCdpTargetTitle').value = (profObj.quirks && profObj.quirks.target_title) || '';
  $('#agCdpLaunchCmd').value = cfg.launch_cmd || '';
  // MCP 回填
  const tr = cfg.transport || ((cfg.url && !cfg.command) ? 'http' : 'stdio');
  $('#agMcpTransport').value = (tr === 'http') ? 'http' : 'stdio';
  $('#agMcpCommand').value = cfg.command || '';
  $('#agMcpArgs').value = Array.isArray(cfg.args) ? cfg.args.join('\n') : (cfg.args || '');
  $('#agMcpUrl').value = cfg.url || '';
  $('#agMcpHeaders').value = (cfg.headers && typeof cfg.headers === 'object') ? JSON.stringify(cfg.headers, null, 2) : (cfg.headers || '');
  $('#agMcpTool').value = cfg.tool_name || '';
  $('#agMcpPromptArg').value = cfg.prompt_arg || 'prompt';
  $('#agMcpTools').innerHTML = '';
  $('#agProbeCdpMsg').textContent = '';
  $('#agProbeMcpMsg').textContent = '';
  // CLI 回填（T-20261223-012）
  $('#agCliCommand').value = cfg.command || '';
  $('#agCliArgs').value = Array.isArray(cfg.args) ? cfg.args.join('\n') : (typeof cfg.args === 'string' ? cfg.args : '');
  const pm = String(cfg.prompt_mode || 'stdin').toLowerCase();
  $('#agCliPromptMode').value = (pm === 'arg' || pm === 'file') ? pm : 'stdin';
  $('#agCliCwd').value = cfg.cwd || '';
  $('#agCliTimeout').value = (cfg.timeout_s != null ? cfg.timeout_s : 300);
  const va = cfg.version_args;
  $('#agCliVersionArgs').value = Array.isArray(va) ? va.join(' ') : (va ? String(va) : '--version');
  $('#agCliEnv').value = (cfg.env && typeof cfg.env === 'object') ? JSON.stringify(cfg.env, null, 2) : '';
  $('#agProbeCliMsg').textContent = '';
  $('#agCliProbeResult').innerHTML = '';
  $('#agCliPresetHint').textContent = '';
  $('#agSaveBtn').textContent = isEdit ? '保存修改' : '接入该 Agent';
  syncMcpTransport();
  const mode0 = isEdit ? (def.mode || 'cdp') : 'cdp';
  setAgentMode(mode0 === 'builtin' ? 'builtin' : (mode0 === 'mcp' ? 'mcp' : (mode0 === 'cli' ? 'cli' : 'cdp')));
  $('#agentModalBg').classList.add('on');
};
window.closeAgentModal = () => { $('#agentModalBg').classList.remove('on'); };
window.setAgentMode = (mode) => {
  state.agentModal.mode = mode;
  document.querySelectorAll('#agentModeTabs .tab').forEach(el => el.classList.toggle('on', el.dataset.amode === mode));
  $('#agCdpBox').style.display = (mode === 'cdp') ? '' : 'none';
  $('#agMcpBox').style.display = (mode === 'mcp') ? '' : 'none';
  $('#agCliBox').style.display = (mode === 'cli') ? '' : 'none';
  $('#agBuiltinBox').style.display = (mode === 'builtin') ? '' : 'none';
  if(mode === 'cli' && !(state.cliPresets || []).length) window.loadCliPresets(false);
};
window.syncMcpTransport = () => {
  const t = $('#agMcpTransport').value;
  $('#agMcpStdioBox').style.display = (t === 'stdio') ? '' : 'none';
  $('#agMcpHttpBox').style.display = (t === 'http') ? '' : 'none';
};
function collectCdpConfig(){
  const cdp = $('#agCdpUrl').value.trim();
  const rawProf = $('#agCdpProfile').value.trim();
  let prof;
  if(!rawProf){ prof = {}; }
  else if(rawProf.charAt(0) === '{'){
    try{ prof = JSON.parse(rawProf); }catch(e){ throw new Error('Profile 不是合法 JSON：' + e.message); }
    if(!prof || typeof prof !== 'object' || Array.isArray(prof)) throw new Error('Profile 必须是 JSON 对象');
  } else {
    prof = rawProf; // 视作 profile 文件路径
  }
  if(prof && typeof prof === 'object'){
    const inc = $('#agCdpInclude').value.split(/[,，\n]+/).map(s => s.trim()).filter(Boolean);
    if(inc.length) prof.target_include = inc;
    const tt = $('#agCdpTargetTitle').value.trim();
    const q = Object.assign({}, prof.quirks || {});
    if(tt) q.target_title = tt; else delete q.target_title;
    if(Object.keys(q).length) prof.quirks = q; else delete prof.quirks;
  }
  const cfg = { cdp: cdp || 'http://127.0.0.1:9223' };
  if(prof && (typeof prof === 'string' || Object.keys(prof).length)) cfg.profile = prof;
  const lc = $('#agCdpLaunchCmd').value.trim();
  if(lc) cfg.launch_cmd = lc;
  return cfg;
}
function collectMcpConfig(){
  const transport = ($('#agMcpTransport').value === 'http') ? 'http' : 'stdio';
  const cfg = { transport };
  if(transport === 'stdio'){
    const command = $('#agMcpCommand').value.trim();
    if(!command) throw new Error('MCP stdio 模式需要填写命令（command）');
    cfg.command = command;
    const argsRaw = $('#agMcpArgs').value.trim();
    if(argsRaw) cfg.args = argsRaw.split(/\r?\n/).map(s => s.trim()).filter(Boolean);
  } else {
    const url = $('#agMcpUrl').value.trim();
    if(!url) throw new Error('MCP http 模式需要填写 URL');
    cfg.url = url;
    const hRaw = $('#agMcpHeaders').value.trim();
    if(hRaw){
      let h;
      try{ h = JSON.parse(hRaw); }catch(e){ throw new Error('Headers 不是合法 JSON：' + e.message); }
      if(h && typeof h === 'object' && !Array.isArray(h) && Object.keys(h).length) cfg.headers = h;
    }
  }
  const tool = $('#agMcpTool').value.trim();
  if(tool) cfg.tool_name = tool;
  const pa = $('#agMcpPromptArg').value.trim();
  if(pa && pa !== 'prompt') cfg.prompt_arg = pa;
  return cfg;
}
// CLI 预设来自后端 GET /api/agents/cli-presets（T-20261224-007），已检出优先排序
const CLI_PRESETS_FALLBACK = {
  custom: { label:'自定义 CLI', command:'', args:[], prompt_mode:'stdin', version_args:['--version'], timeout_s:300, hint:'自行填写 command / args / prompt_mode' }
};
function cliPresetById(id){
  return (state.cliPresets || []).find(p => p.id === id) || CLI_PRESETS_FALLBACK[id] || CLI_PRESETS_FALLBACK.custom;
}
function renderCliPresetOptions(){
  const sel = $('#agCliPreset'); if(!sel) return;
  const list = Array.isArray(state.cliPresets) ? state.cliPresets : [];
  const sorted = list.slice().sort((a, b) => {
    if(!!b.installed !== !!a.installed) return b.installed ? 1 : -1;
    return String(a.id).localeCompare(String(b.id));
  });
  const cur = sel.value;
  const hasCustom = sorted.some(p => p.id === 'custom');
  sel.innerHTML = sorted.map(p => {
    const tag = p.installed ? '[已检出]' : '[未检出]';
    return `<option value="${esc(p.id)}">${tag} ${esc(p.name || p.id)}</option>`;
  }).join('') + (hasCustom ? '' : '<option value="custom">[未检出] 自定义 CLI</option>');
  if(sorted.some(p => p.id === cur)) sel.value = cur;
  else sel.value = (sorted.find(p => p.installed) || {}).id || 'custom';
}
window.loadCliPresets = async (manual) => {
  try{
    const res = await api('/api/agents/cli-presets' + (manual ? '?fresh=1' : ''));
    const list = (res && Array.isArray(res.presets)) ? res.presets : [];
    if(!list.length) throw new Error('后端未返回任何预设');
    state.cliPresets = list;
    renderCliPresetOptions();
    if(manual) toast('CLI 预设已刷新：共 ' + list.length + ' 项，已检出 ' + list.filter(p => p.installed).length + ' 项', 'ok');
  }catch(e){
    if(manual) toast('CLI 预设探测失败：' + e.message, 'err');
  }
};
window.applyCliPreset = (name) => {
  const key = name || ($('#agCliPreset') || {}).value || 'custom';
  const fromApi = (state.cliPresets || []).find(p => p.id === key);
  const p = fromApi || CLI_PRESETS_FALLBACK[key] || CLI_PRESETS_FALLBACK.custom;
  if($('#agCliPreset')) $('#agCliPreset').value = fromApi ? key : 'custom';
  const args = Array.isArray(p.args) ? p.args : [];
  const va = Array.isArray(p.version_args) ? p.version_args : [];
  $('#agCliCommand').value = p.command || '';
  $('#agCliArgs').value = args.join('\n');
  const pm = String(p.prompt_mode || 'stdin').toLowerCase();
  $('#agCliPromptMode').value = (pm === 'arg' || pm === 'file') ? pm : 'stdin';
  $('#agCliVersionArgs').value = va.join(' ');
  $('#agCliPresetHint').textContent = (p.name || key) + (p.installed ? ' [已检出] ' : ' [未检出] ') + (p.hint || '');
  toast((p.installed ? '已填入本机真实 CLI 预设：' : '已填入兜底命令（未检出，请按需修改）：') + (p.name || key), p.installed ? 'ok' : '');
};
function collectCliConfig(){
  const command = $('#agCliCommand').value.trim();
  if(!command) throw new Error('CLI 模式需要填写可执行命令（command）');
  const cfg = { command };
  const args = $('#agCliArgs').value.split(/\r?\n/).map(s => s.trim()).filter(Boolean);
  if(args.length) cfg.args = args;
  const pm = $('#agCliPromptMode').value;
  cfg.prompt_mode = (pm === 'arg' || pm === 'file') ? pm : 'stdin';
  const cwd = $('#agCliCwd').value.trim();
  if(cwd) cfg.cwd = cwd;
  const toRaw = $('#agCliTimeout').value.trim();
  if(toRaw){
    const to = Number(toRaw);
    if(!isFinite(to) || to <= 0) throw new Error('timeout_s 必须是正数');
    cfg.timeout_s = to;
  }
  const vaRaw = $('#agCliVersionArgs').value.trim();
  if(vaRaw){
    let va;
    if(vaRaw.charAt(0) === '['){
      try{ va = JSON.parse(vaRaw); }catch(e){ throw new Error('version_args JSON 解析失败：' + e.message); }
      if(!Array.isArray(va) || va.some(x => typeof x !== 'string')) throw new Error('version_args 必须是字符串数组');
    } else {
      va = vaRaw.split(/\s+/).filter(Boolean);
    }
    if(va.length) cfg.version_args = va;
  }
  const envRaw = $('#agCliEnv').value.trim();
  if(envRaw){
    let env;
    try{ env = JSON.parse(envRaw); }catch(e){ throw new Error('环境变量 env 不是合法 JSON：' + e.message); }
    if(!env || typeof env !== 'object' || Array.isArray(env)) throw new Error('环境变量 env 必须是 JSON 对象');
    if(Object.keys(env).length) cfg.env = env;
  }
  return cfg;
}
window.probeAgentCli = async () => {
  const btn = $('#agProbeCliBtn'); const msg = $('#agProbeCliMsg'); const box = $('#agCliProbeResult');
  let cfg;
  try{ cfg = collectCliConfig(); }catch(e){ toast(e.message, 'err'); return; }
  btn.disabled = true; msg.textContent = '探测中…'; box.innerHTML = '';
  try{
    const res = await api('/api/agents/probe', { method:'POST', body:{ mode:'cli', config: cfg } });
    state.agentModal.cliProbe = res || null;
    const rc = (res && res.returncode != null) ? res.returncode : '-';
    if(!res || !res.ok){
      const err = (res && (res.error || res.detail)) || '探测失败';
      msg.textContent = `探测失败：${err}${res && res.resolved_command ? ' · 命令 ' + res.resolved_command : ''}`;
      box.innerHTML = `<div class="cli-probe-kv"><b>解析路径：</b>${esc((res && res.resolved_command) || '（未解析到）')}<br><b>退出码：</b>${esc(String(rc))}<br><b>错误：</b>${esc(err)}${res && res.version_output ? `<pre class="cli-probe-out">${esc(res.version_output)}</pre>` : ''}</div>`;
      toast('CLI 探测失败：' + err, 'err');
      return;
    }
    msg.textContent = `探测成功：${res.resolved_command || ''} · 退出码 ${rc}`;
    box.innerHTML = `<div class="cli-probe-kv"><b>解析路径：</b>${esc(res.resolved_command || '')}<br><b>退出码：</b>${esc(String(rc))}${res.latency_ms != null ? ' · ' + esc(String(res.latency_ms)) + 'ms' : ''}<br><b>版本输出：</b><pre class="cli-probe-out">${esc(res.version_output || '（无输出）')}</pre></div>`;
    toast('CLI 探测成功：退出码 ' + rc, 'ok');
  }catch(e){
    msg.textContent = '探测失败：' + e.message;
    box.innerHTML = `<div class="cli-probe-kv">错误：${esc(e.message)}</div>`;
    toast('CLI 探测失败：' + e.message, 'err');
  } finally { btn.disabled = false; }
};
window.probeAgentCdp = async () => {
  const btn = $('#agProbeCdpBtn'); const msg = $('#agProbeCdpMsg');
  let cfg;
  try{ cfg = collectCdpConfig(); }catch(e){ toast(e.message, 'err'); return; }
  btn.disabled = true; msg.textContent = '探测中…';
  try{
    const res = await api('/api/agents/probe', { method:'POST', body:{ mode:'cdp', config: cfg } });
    if(!res || !res.ok) throw new Error((res && (res.error || (res.inspect && res.inspect.error))) || '探测失败');
    const draft = res.draft || {};
    let prof = {};
    const rawProf = $('#agCdpProfile').value.trim();
    if(rawProf && rawProf.charAt(0) === '{'){ try{ prof = JSON.parse(rawProf) || {}; }catch(e){ prof = {}; } }
    if(!prof || typeof prof !== 'object' || Array.isArray(prof)) prof = {};
    Object.keys(draft).forEach(k => {
      if(Array.isArray(draft[k]) && draft[k].length) prof[k] = draft[k];
    });
    $('#agCdpProfile').value = JSON.stringify(prof, null, 2);
    const cnt = res.counts || {};
    const n = v => (v != null ? v : '-');
    msg.textContent = `已探测：${res.title || '未命名页面'} · 编辑器 ${n(cnt.editors)} / 按钮 ${n(cnt.buttons)} / 容器 ${n(cnt.containers)}`;
    toast('已回填候选选择器到 Profile', 'ok');
  }catch(e){ msg.textContent = '探测失败：' + e.message; toast('CDP 探测失败：' + e.message, 'err'); }
  finally{ btn.disabled = false; }
};
window.probeAgentMcp = async () => {
  const btn = $('#agProbeMcpBtn'); const msg = $('#agProbeMcpMsg'); const box = $('#agMcpTools');
  let cfg;
  try{ cfg = collectMcpConfig(); }catch(e){ toast(e.message, 'err'); return; }
  btn.disabled = true; msg.textContent = '探测中…'; box.innerHTML = '';
  try{
    const res = await api('/api/agents/probe', { method:'POST', body:{ mode:'mcp', config: cfg } });
    if(!res || !res.ok) throw new Error((res && res.error) || '探测失败');
    const tools = res.tools || [];
    state.agentModal.mcpTools = tools;
    msg.textContent = `发现 ${tools.length} 个工具 · 传输 ${res.transport || cfg.transport}`;
    if(!tools.length){ box.innerHTML = '<div class="ag-tip">该 MCP 服务没有暴露任何工具</div>'; return; }
    const curTool = $('#agMcpTool').value.trim();
    box.innerHTML = tools.map((t, i) => {
      const fields = (t.input_fields || []).map(f =>
        `<span class="pt-field ${f.required ? 'req' : ''}" title="${esc(f.description || '')}">${esc(f.name)}${f.type ? ':' + esc(f.type) : ''}</span>`).join('');
      return `<div class="probe-tool ${t.name === curTool ? 'on' : ''}" onclick="pickMcpTool(${i})">
        <div class="pt-name">${esc(t.name || '')}</div>
        ${t.description ? `<div class="pt-desc">${esc(t.description)}</div>` : ''}
        ${fields ? `<div class="pt-fields">${fields}</div>` : ''}
      </div>`;
    }).join('');
    toast(`已发现 ${tools.length} 个 MCP 工具，点击即可选用`, 'ok');
  }catch(e){ msg.textContent = '探测失败：' + e.message; toast('MCP 探测失败：' + e.message, 'err'); }
  finally{ btn.disabled = false; }
};
window.pickMcpTool = (i) => {
  const tools = (state.agentModal && state.agentModal.mcpTools) || [];
  const t = tools[i]; if(!t) return;
  $('#agMcpTool').value = t.name || '';
  const fields = t.input_fields || [];
  const pref = fields.find(f => /prompt|message|text|input|query/i.test(f.name)) || fields[0];
  if(pref){ $('#agMcpPromptArg').value = pref.name; }
  document.querySelectorAll('#agMcpTools .probe-tool').forEach((el, j) => el.classList.toggle('on', j === i));
  toast(`已选用工具 ${t.name}${pref ? ' · 入参 ' + pref.name : ''}`, 'ok');
};
window.toggleAgCapChip = (tag) => {
  const inp = $('#agCaps'); if(!inp) return;
  const t = String(tag || '').trim().toLowerCase().replace(/^@/, '');
  if(!t) return;
  const list = inp.value.split(/[,，\s]+/).map(x => x.trim().toLowerCase().replace(/^@/, '')).filter(Boolean);
  const idx = list.indexOf(t);
  if(idx >= 0) list.splice(idx, 1);
  else list.push(t);
  inp.value = list.join(', ');
};
window.saveAgent = async () => {
  const st = state.agentModal || {};
  const mode = st.mode || 'cdp';
  const id = $('#agId').value.trim();
  const name = $('#agName').value.trim();
  const capsRaw = ($('#agCaps') ? $('#agCaps').value : '').trim();
  const capabilities = [];
  if(capsRaw){
    for(const part of capsRaw.split(/[,，\s]+/)){
      const c = part.trim().toLowerCase().replace(/^@/, '');
      if(!c) continue;
      if(!/^[a-z0-9][a-z0-9_-]{0,31}$/.test(c)){
        toast(`能力标签格式不符：${part}（需小写字母/数字/_-）`, 'err');
        return;
      }
      if(capabilities.indexOf(c) < 0) capabilities.push(c);
    }
  }
  if(!st.editing && !/^[a-z0-9][a-z0-9_-]{1,23}$/.test(id)){
    toast('Agent ID 格式不符：需 2–24 位小写字母/数字/_/-，且首字符为字母或数字', 'err');
    return;
  }
  if(!name){ toast('请填写显示名称', 'err'); return; }
  let config = null;
  if(mode === 'cdp'){ try{ config = collectCdpConfig(); }catch(e){ toast(e.message, 'err'); return; } }
  else if(mode === 'mcp'){ try{ config = collectMcpConfig(); }catch(e){ toast(e.message, 'err'); return; } }
  else if(mode === 'cli'){ try{ config = collectCliConfig(); }catch(e){ toast(e.message, 'err'); return; } }
  if(config && JSON.stringify(config).indexOf('"***"') >= 0){
    toast('配置中含脱敏占位 "***"，请重新填写该敏感字段的真实值后再保存', 'err');
    return;
  }
  const body = { name, capabilities };
  if(mode !== 'builtin'){ body.mode = mode; body.config = config; }
  try{
    if(st.editing){
      await api('/api/agents/' + encodeURIComponent(st.editing), { method:'PUT', body });
      toast(`已保存 Agent ${st.editing} 的修改`, 'ok');
    } else {
      body.id = id;
      await api('/api/agents', { method:'POST', body });
      toast(`已接入新 Agent ${id}（${AGENT_MODE_LABEL[mode] || mode}）`, 'ok');
    }
    closeAgentModal();
    await refresh();
  }catch(e){ toast('保存失败：' + e.message, 'err'); }
};
window.deleteAgent = async (aid) => {
  const m = agentMeta(aid);
  if(!window.confirm(`确定删除自定义 Agent「${m.full}」（${aid}）吗？\n删除后其泳道与派发选项将立即消失，不可恢复。`)) return;
  try{
    await api('/api/agents/' + encodeURIComponent(aid), { method: 'DELETE' });
    toast(`已删除 Agent ${aid}`, 'ok');
    await refresh();
  }catch(e){ toast('删除失败：' + e.message, 'err'); }
};

