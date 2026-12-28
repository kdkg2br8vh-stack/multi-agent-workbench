// ===== 中栏：对话与方案确认卡 =====
function planUi(p){
  let u = state.planUi[p.id];
  if(!u){
    u = { checked:{}, ov:{}, editing:false, reply:'' };
    (p.items || []).forEach(it => { u.checked[it.temp_id] = true; });
    state.planUi[p.id] = u;
  }
  return u;
}
function isChecked(u, it){ return u.checked[it.temp_id] !== false; }
function effItem(u, it){
  const ov = u.ov[it.temp_id] || {};
  return Object.assign({
    temp_id: it.temp_id, title: it.title, brief: it.brief || '',
    acceptance: it.acceptance || [], assignee: it.assignee || '',
    deps: (it.deps || []).slice(), priority: it.priority || 0,
    locks: (it.locks || []).slice()
  }, ov);
}
function nowHM(){
  const d = new Date(), p = n => String(n).padStart(2, '0');
  return `${p(d.getHours())}:${p(d.getMinutes())}`;
}
function pushBot(text, who){
  if(!text) return;
  text = String(text);
  const norm = s => String(s).replace(/(…|\.\.\.)\s*$/, '');
  const last = state.chat[state.chat.length - 1];
  if(last && last.role === 'assistant'){
    if(last.text === text) return;
    const a = norm(last.text), b = norm(text);
    if(b.startsWith(a) || a.startsWith(b)){
      // SSE 摘要与完整回复是同一条：保留更长的那份，不重复显示
      if(text.length > last.text.length){ last.text = text; saveChat(); renderMsgs(); }
      return;
    }
  }
  state.chat.push({ role:'assistant', text, who:who || '最高指挥官', time:nowHM(), ts: Date.now() });
  saveChat();
  renderMsgs();
  const box = $('#msgs'); box.scrollTop = box.scrollHeight;
}
window.useQuickPrompt = (mode, text) => {
  applySendMode(mode);
  $('#goalInput').value = text;
  $('#goalInput').focus();
};
function renderMsgs(){
  const box = $('#msgs');
  const prevTop = box.scrollTop;
  const forceBottom = !!state.msgForceBottom;
  state.msgForceBottom = false;
  const stickBottom = (box.scrollHeight - box.scrollTop - box.clientHeight) < 48;
  const plans = ((state.board && state.board.plans) || []).filter(p => !hiddenPlans.has(String(p.id)))
    .sort((a, b) => String(a.created_at).localeCompare(String(b.created_at)));
  const summaries = ((state.board && state.board.summaries) || []).filter(s => !hiddenSummaries.has(String(s.id)))
    .sort((a, b) => String(a.created_at).localeCompare(String(b.created_at)));

  let html = '';
  if(!state.chat.length && !plans.length && !summaries.length){
    html += `
      <div class="welcome-hero">
        <div class="welcome-emblem">
          <svg width="24" height="24" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.75" stroke-linecap="round" stroke-linejoin="round">
            <circle cx="12" cy="12" r="5.2"/>
            <circle cx="12" cy="12" r="1.8" fill="currentColor"/>
            <path d="M12 2v3M12 19v3M2 12h3M19 12h3M4.9 4.9l2.1 2.1M17 17l2.1 2.1M19.1 4.9 17 7M7 17l-2.1 2.1"/>
          </svg>
        </div>
        <div class="welcome-kicker">IMPERIAL COGITATOR // COMMAND SANCTUM</div>
        <h4>战术指挥圣殿</h4>
        <div class="welcome-divider"></div>
        <p>在下方切换「普通对话」与最高指挥官实时推演，或切到「生成方案」拟定任务令状。<br>所有草案均须亲启确认闸方可入队派发，任务板为唯一真相源。</p>
        <div class="quick-chips">
          <button class="quick-chip" onclick="useQuickPrompt('chat','先帮我看下当前三个执行泳道的状态，适合怎么分工？')">💬 推演当前分工</button>
          <button class="quick-chip" onclick="useQuickPrompt('plan','梳理本周任务产出并生成一份汇总报告')">📋 拟定周报令状</button>
          <button class="quick-chip" onclick="$('#newTaskBtn').click()">＋ 亲建任务卡</button>
        </div>
      </div>`;
  }
  // 对话、方案草案与结项总结按时间顺序交错显示
  const items = state.chat.map((m, i) => ({ kind:'chat', ts: m.ts || 0, i, m }))
    .concat(plans.map(p => ({ kind:'plan', ts: Date.parse(p.created_at) || 0, p })))
    .concat(summaries.map(s => ({ kind:'summary', ts: Date.parse(s.created_at) || 0, s })));
  items.sort((a, b) => a.ts - b.ts);
  for(const it of items){
    if(it.kind === 'plan'){ html += renderPlanCard(it.p); continue; }
    if(it.kind === 'summary'){ html += renderSummaryCard(it.s); continue; }
    const m = it.m;
    if(m.role === 'user'){
      const atts = Array.isArray(m.attachments) ? m.attachments : [];
      const attHtml = atts.length ? `<div class="msg-atts">${atts.map(a => {
        const u = String(a && a.url || '');
        const safe = u.startsWith('/api/uploads/');
        const href = safe ? (API_BASE + u) : '#';
        if(a && a.is_image && safe){
          return `<a class="msg-att-img" href="${esc(href)}" target="_blank" rel="noopener noreferrer" title="${esc(a.path || a.name)}"><img src="${esc(href)}" alt="${esc(a.name)}"><span>${esc(a.name)}</span></a>`;
        }
        return `<a class="msg-att-file" href="${esc(href)}" target="_blank" rel="noopener noreferrer" title="${esc(a.path || a.name)}">📄 ${esc(a.name)}</a>`;
      }).join('')}</div>` : '';
      html += `<div class="msg user"><div class="who">操作员 · ${esc(m.time)}</div>${esc(m.text)}${attHtml}</div>`;
    } else if(m.role === 'assistant'){
      html += `<div class="msg bot"><div class="who">${esc(m.who || '最高指挥官')} · ${esc(m.time)}</div><div class="md">${mdRender(m.text)}</div><div class="msg-tools"><button onclick="copyMsg(${it.i})">复制</button><button onclick="quoteMsg(${it.i})">引用续问</button></div></div>`;
    } else {
      html += `<div class="msg sys">${esc(m.text)}</div>`;
    }
  }
  if(state.pending){
    const who = coordLabel((state.board || {}).active_coordinator) || '最高指挥官';
    const cmdKind = (state.sendMode === 'plan' || state.planPending) ? 'commander_plan' : 'commander';
    html += `<div class="msg bot"><div class="who">${esc(who)}</div><span class="thinking"><span class="bars"><i></i><i></i><i></i></span>${renderLiveStatus(cmdKind, { since: state.pending, pill: false, id: 'thinkSec' })}</span></div>`;
  }
  box.innerHTML = html;
  box.scrollTop = (forceBottom || stickBottom) ? box.scrollHeight : prevTop;
  renderPreflight();
}
function renderPlanCard(p){
  const b = state.board;
  const u = planUi(p);
  const items = p.items || [];
  const checkedTids = new Set(items.filter(it => isChecked(u, it)).map(it => it.temp_id));
  let hasDepErr = false;

  const itemsHtml = items.map((it, j) => {
    const eff = effItem(u, it);
    const checked = isChecked(u, it);
    const missingDeps = (eff.deps || []).filter(d => !checkedTids.has(d));
    const depErr = checked && missingDeps.length > 0;
    if(depErr) hasDepErr = true;
    const meta = agentMeta(eff.assignee);
    const ag = b && b.agents ? b.agents[eff.assignee] : null;
    const agOff = eff.assignee && ag && !ag.online;
    const editable = p.state === 'proposed';
    const opts = agentOrder().concat(['']).map(id => {
      const m = agentMeta(id);
      const online = id && b && b.agents && b.agents[id] ? b.agents[id].online : null;
      const suffix = id ? (online === false ? ' (桥离线)' : '') : '';
      return `<option value="${esc(id)}" ${id === eff.assignee ? 'selected' : ''}>→ ${esc(m.name)}${suffix}</option>`;
    }).join('');
    return `
      <div class="pt ${checked ? '' : 'unchecked'} ${depErr ? 'dep-err' : ''}">
        <div class="r1">
          <input type="checkbox" ${checked ? 'checked' : ''} ${editable ? '' : 'disabled'} onchange="togglePlanItem('${esc(p.id)}',${j},this.checked)">
          <span class="tt">${esc(eff.title)}</span>
          <select class="agent-sel" ${editable ? '' : 'disabled'} onchange="changePlanAgent('${esc(p.id)}',${j},this.value)">
            ${opts}
          </select>
        </div>
        ${u.editing && editable ? `
          <div class="edit-box">
            <input value="${esc(eff.title)}" oninput="editPlanField('${esc(p.id)}',${j},'title',this.value)" placeholder="任务标题">
            <textarea rows="2" oninput="editPlanField('${esc(p.id)}',${j},'brief',this.value)" placeholder="任务说明">${esc(eff.brief)}</textarea>
          </div>
        ` : `
          <div class="br">${esc(eff.brief)}${(eff.deps || []).length ? ` <b>[依赖 ${esc(eff.deps.join(','))}]</b>` : ''}</div>
          <ul class="ac">${(eff.acceptance || []).map(a => `<li>${esc(accText(a))}</li>`).join('')}</ul>
        `}
        ${(eff.locks || []).length ? `<div class="lock-line">🔒 写入路径锁：${esc((eff.locks || []).join(', '))}</div>` : ''}
        ${agOff && checked && editable ? `<div class="warn-line">⚠ ${esc(meta.full)}（${esc(ag.channel || '')}）当前离线：入队后将等待桥上线，或直接在此改派。</div>` : ''}
        ${depErr && editable ? `
          <div class="warn-line">
            <span>⛔ 依赖悬空：前置 ${esc(missingDeps.join(','))} 未勾选，无法单独派发。</span>
            <button class="btn small" onclick="clearPlanItemDep('${esc(p.id)}',${j})">显式解除依赖</button>
          </div>` : ''}
      </div>`;
  }).join('');

  const stateText = p.state === 'proposed' ? '待操作员确认'
    : p.state === 'approved' ? '已确认 · 已入队'
    : p.state === 'clarifying' ? '待澄清'
    : p.state === 'invalid' ? '校验失败'
    : '已驳回';
  const stateColor = p.state === 'approved' ? 'green'
    : (p.state === 'rejected' || p.state === 'invalid') ? 'red'
    : p.state === 'clarifying' ? 'amber' : 'blue';
  const cls = p.state === 'approved' ? 'plan done'
    : (p.state === 'rejected' || p.state === 'invalid') ? 'plan rejected'
    : 'plan';
  const pickedCount = items.filter(it => isChecked(u, it)).length;
  const planSumObj = p.state === 'approved' ? findPlanSummary(p.id) : null;

  let body = '';
  if(p.state === 'clarifying'){
    const qs = p.questions || [];
    body = `
      <div class="clarify">
        <b>指挥官澄清确认：</b>
        ${qs.map(q => `<div style="margin-top:4px">• ${esc(q)}</div>`).join('')}
        <div class="q-ops">
          <textarea rows="2" placeholder="回答澄清问题（外部指挥官将携 thread_id 续接；手动模式下据此生成草案任务）" oninput="setClarifyReply('${esc(p.id)}',this.value)">${esc(u.reply || '')}</textarea>
          <button class="btn small primary" onclick="submitClarify('${esc(p.id)}')">回复并生成草案</button>
          <button class="btn small ghost" onclick="rejectPlan('${esc(p.id)}')">驳回草案</button>
        </div>
      </div>`;
  } else if(p.state === 'invalid'){
    const errs = p.errors || [];
    body = `
      <ul class="errs">${errs.map(e => `<li>${esc(e)}</li>`).join('')}</ul>
      <div class="ops">
        <span class="tip">草案校验未通过，未建任何任务卡</span>
        <button class="btn small ghost" onclick="rejectPlan('${esc(p.id)}')">驳回草案</button>
      </div>`;
  } else if(p.state === 'proposed'){
    body = `
      ${itemsHtml}
      <div class="ops">
        <span class="tip">已勾选 ${pickedCount}/${items.length} 条${hasDepErr ? ' · 存在依赖悬空' : ''}</span>
        <button class="btn small ghost" onclick="rejectPlan('${esc(p.id)}')">驳回草案</button>
        <button class="btn small" onclick="toggleEditPlan('${esc(p.id)}')">${u.editing ? '完成草案修改' : '修改草案项'}</button>
        <button class="btn small primary" ${(!pickedCount || hasDepErr) ? 'disabled' : ''} onclick="confirmPlan('${esc(p.id)}')">确认派发 (${pickedCount})</button>
      </div>`;
  } else {
    body = itemsHtml + `<div class="ops"><span class="by">${esc(planFootNote(p))}</span></div>`;
    if(p.state === 'approved') body += renderPlanSummaryBar(p);
  }

  const isRem = p.source === 'auto_remediate';
  const remRound = Number(p.remediate_round || 0) || 1;
  const remSrcTid = String(p.source_task_id || '');
  const remBanner = isRem ? `
      <div class="rem-plan-banner">
        <button type="button" class="rem-plan-badge" onclick="event.stopPropagation();openSourceTaskDrawer('${esc(remSrcTid)}')" title="点击打开来源任务 ${esc(remSrcTid || '')} 的检视抽屉">⛨ 自动补救草案 · 第 ${remRound} 轮 · 源自 ${esc(remSrcTid || '未知任务')}</button>
        <div class="rem-plan-cause"><b>根因</b>${esc(p.root_cause || '（未记录根因）')}</div>
      </div>` : '';
  const canCollapse = (p.state === 'approved' || p.state === 'rejected');
  const collapsed = canCollapse && !state.expandedPlans[p.id];
  const cardCls = cls + (isRem ? ' auto-remediate' : '') + (collapsed ? ' collapsed' : '');
  const toggleAttr = canCollapse ? `onclick="togglePlanExpand('${esc(p.id)}')"` : '';
  return `
    <div class="${cardCls}" id="plan-card-${esc(p.id)}">
      ${remBanner}
      <div class="plan-top hd ${canCollapse ? 'collapsible' : ''}" ${toggleAttr}>
        <div style="display:flex;align-items:center;gap:8px;min-width:0">
          <b>方案草案 ${esc(p.id)}</b>
          <span class="pill ${stateColor}">${stateText}</span>
          ${canCollapse ? `<span class="by">${items.length} 项任务</span>` : ''}
        </div>
        <div style="display:flex;align-items:center;gap:6px">
          <span class="by">指挥官：${esc(coordLabel(p.coordinator_id))}</span>
          <button class="btn small ghost" onclick="event.stopPropagation();loadPlanPreflight('${esc(p.id)}')" title="在右侧 Pre-Flight 预检器加载此方案的拓扑预演">预演预检</button>
          ${p.state === 'approved' ? `<button class="btn small ghost plan-sum-top-btn" onclick="event.stopPropagation();onPlanSummaryTopAction('${esc(p.id)}', this)" title="${planSumObj ? '定位并展开同草案结项总结' : '为该已确认草案生成同草案结项总结'}">${planSumObj ? '✅ 同草案总结' : '📋 生成同草案总结'}</button>` : ''}
          ${canCollapse ? `<span class="plan-toggle">${collapsed ? '展开 ▾' : '收起 ▴'}</span>` : ''}
        </div>
      </div>
      <div class="plan-body">
        ${p.summary ? `<div class="sum">${esc(p.summary)}</div>` : ''}
        ${body}
      </div>
    </div>`;
}
// ===== T-20261226-002：自动补救草案定位 / 来源任务抽屉跳转 =====
window.locateRemediatePlan = async (pid) => {
  if(!pid) return;
  let p = getPlan(pid);
  if(!p){
    try{ await refresh({ fresh:true }); }catch(e){}
    p = getPlan(pid);
  }
  if(!p){ toast('未找到补救草案 ' + pid + '（可能已不在当前项目看板）', 'err'); return; }
  const drawerEl = document.querySelector('#drawer');
  if(drawerEl && drawerEl.classList.contains('on') && typeof closeDrawer === 'function') closeDrawer(true);
  hiddenPlans.delete(String(pid));
  saveHiddenPlans();
  state.expandedPlans[pid] = true;
  if(typeof switchView === 'function') switchView('commander');
  else renderMsgs();
  renderMsgs();
  const el = document.getElementById('plan-card-' + pid);
  if(el){
    try{ el.scrollIntoView({ behavior:'smooth', block:'center' }); }catch(e){ el.scrollIntoView(); }
    el.classList.remove('rem-flash');
    void el.offsetWidth;
    el.classList.add('rem-flash');
    setTimeout(() => el.classList.remove('rem-flash'), 2000);
  }
};
window.openSourceTaskDrawer = async (tid) => {
  const id = String(tid || '').trim();
  if(!id){ toast('该补救草案未记录来源任务', 'err'); return; }
  let t = getTask(id);
  if(!t){
    try{ await refresh({ fresh:true }); }catch(e){}
    t = getTask(id);
  }
  if(!t){ toast('来源任务 ' + id + ' 不在当前项目看板中', 'err'); return; }
  if(typeof window.openDrawer === 'function') window.openDrawer(id);
  else toast('任务检视抽屉尚未就绪，请稍后重试', 'err');
};

window.togglePlanExpand = (pid) => {
  state.expandedPlans[pid] = !state.expandedPlans[pid];
  state.preflight.planId = pid;
  state.preflight.sig = '';
  state.preflight.data = null;
  state.preflight.error = null;
  state.preflight.loading = false;
  renderMsgs();
};
function cleanSummaryMd(src){
  return String(src == null ? '' : src)
    .replace(/(?:添加到对话|放大|下载)/g, '')
    .replace(/[ \t]+\n/g, '\n')
    .replace(/\n{3,}/g, '\n\n')
    .trim();
}
function findPlanSummary(pid){
  const list = (state.board && state.board.summaries) || [];
  return list.find(s => s && s.scope_kind === 'plan' && String(s.scope_id) === String(pid)) || null;
}
function planTaskTermStats(p){
  const tasks = (state.board && state.board.tasks) || [];
  const byId = {};
  tasks.forEach(t => { if(t && t.id != null) byId[String(t.id)] = t; });
  const tm = p.task_map || {};
  const ids = Object.keys(tm).map(k => tm[k]).filter(Boolean);
  let term = 0;
  ids.forEach(id => {
    const t = byId[String(id)];
    if(t && (t.status === 'done' || t.status === 'skipped' || t.status === 'cancelled')) term++;
  });
  const total = ids.length || (p.items || []).length;
  return { term: ids.length ? term : 0, total: total, allTerminal: ids.length > 0 && term === ids.length };
}
function planGoalBrief(pid, markdown){
  const plan = typeof getPlan === 'function' ? getPlan(pid) : null;
  let goal = (plan && (plan.goal || plan.summary)) || '';
  if(!goal && markdown){
    const m = String(markdown).match(/^-\s*(?:草案原始 goal|方案目标)\s*[：:]\s*(.+)$/m);
    if(m) goal = m[1].trim();
  }
  return String(goal || '').replace(/\s+/g, ' ').trim();
}
function renderPlanSummaryBar(p){
  const pid = String(p.id || '');
  const sum = findPlanSummary(pid);
  if(sum){
    const when = fmtDateTime(sum.updated_at || sum.created_at);
    return `<div class="plan-sum-bar is-ready" id="plan-sum-bar-${esc(pid)}" onclick="locatePlanSummary('${esc(pid)}')" title="点击定位并展开同草案结项总结">
      <span class="psb-label">✅ 已生成同草案总结</span>
      <span class="psb-meta">${esc(String(sum.scope_id || pid))} · ${esc(when)}</span>
      <span class="psb-spacer"></span>
      <button class="btn small ghost" onclick="event.stopPropagation();locatePlanSummary('${esc(pid)}')">定位 / 展开</button>
      <button class="btn small ghost" onclick="event.stopPropagation();refreshPlanSummary('${esc(pid)}', this)">↻ 刷新总结</button>
    </div>`;
  }
  const st = planTaskTermStats(p);
  const hint = st.allTerminal
    ? '任务已全部终态（' + st.term + '/' + st.total + '），可生成结项总结'
    : '尚未生成同草案总结（已终态 ' + st.term + '/' + st.total + '，也可预生成）';
  return `<div class="plan-sum-bar is-pending" id="plan-sum-bar-${esc(pid)}">
    <span class="psb-label">同草案总结</span>
    <span class="psb-meta">${esc(hint)}</span>
    <span class="psb-spacer"></span>
    <button class="btn small primary" onclick="event.stopPropagation();generatePlanSummary('${esc(pid)}', this)">📋 生成同草案总结</button>
  </div>`;
}
function renderSummaryCard(s){
  const tasks = s.tasks || [];
  const sid = String(s.id || '');
  const expanded = !!state.expandedSummaries[sid];
  const isPlan = s.scope_kind === 'plan';
  const pid = String(s.scope_id || '');
  const goalText = isPlan ? planGoalBrief(pid, s.markdown) : '';
  const when = fmtDateTime(s.created_at);
  const taskList = tasks.map(t => {
    const tid = String(t.task_id || '');
    const open = getTask(tid) ? `onclick="event.stopPropagation();openDrawer('${esc(tid)}')"` : '';
    return `<span class="st ${open ? 'clickable' : ''}" ${open} title="${open ? '打开任务详情' : '任务不在当前看板'}">`
      + `<span class="sid">${esc(tid)}</span><span class="stt">${esc(t.title || '')}</span></span>`;
  }).join('');
  const md = mdRender(cleanSummaryMd(s.markdown || ''));
  const badge = isPlan
    ? `<span class="pill blue sum-kind-badge">同草案结项总结</span><span class="sum-scope-ref">草案 ${esc(pid)}</span>`
    : `<span class="pill green sum-kind-badge">批次总结</span><span class="sum-scope-ref">批次 ${esc(pid.slice(0, 24))}</span>`;
  const refreshBtn = isPlan
    ? `<button class="btn small ghost sum-refresh-btn" onclick="event.stopPropagation();refreshPlanSummary('${esc(pid)}', this)" title="强制重新聚合该草案任务结果并刷新总结">↻ 刷新总结</button>`
    : '';
  return `
    <div class="summary-card ${isPlan ? 'is-plan-summary' : 'is-batch-summary'} ${expanded ? 'expanded' : 'collapsed'}" id="sum-card-${esc(sid)}">
      <div class="summary-top collapsible" onclick="toggleSummaryExpand('${esc(sid)}')" title="${expanded ? '点击折叠战报' : '点击展开战报详情'}">
        <div class="summary-head-box">
          <div class="summary-head-line">
            <b>✦ 结项总结</b>
            ${badge}
            <span class="summary-line">${tasks.length} 项任务 · ${esc(when)}</span>
          </div>
          ${isPlan ? `<div class="sum-plan-goal" title="${esc(goalText)}">草案目标：${esc(goalText || '—')}</div>` : ''}
        </div>
        <div class="summary-top-right">
          ${refreshBtn}
          <span class="plan-toggle">${expanded ? '收起 ▴' : '展开 ▾'}</span>
        </div>
      </div>
      ${expanded ? `<div class="summary-body">
        <div class="md">${md}</div>
        <div class="summary-list">${taskList || '<span class="by">（无任务明细）</span>'}</div>
        <div class="summary-ops">
          <button class="btn small ghost" onclick="copySummary('${esc(sid)}')">复制战报</button>
          <button class="btn small ghost" onclick="pushSummaryNow('${esc(sid)}')">推送战报</button>
          ${isPlan ? `<button class="btn small ghost" onclick="refreshPlanSummary('${esc(pid)}', this)">↻ 刷新总结</button>` : ''}
          <span class="by">${esc(s.title || '')} · ${tasks.length} 项任务</span>
        </div>
      </div>` : ''}
    </div>`;
}
function flashSummaryCard(sid){
  const el = document.getElementById('sum-card-' + sid);
  if(!el) return;
  el.scrollIntoView({ behavior:'smooth', block:'center' });
  el.classList.remove('sum-flash');
  void el.offsetWidth;
  el.classList.add('sum-flash');
  setTimeout(() => el.classList.remove('sum-flash'), 2000);
}
window.locatePlanSummary = async (pid) => {
  let sum = findPlanSummary(pid);
  if(!sum){
    try{ await refresh({ fresh:true }); }catch(e){}
    sum = findPlanSummary(pid);
  }
  if(!sum){
    try{
      const res = await api('/api/summaries');
      const list = (res && res.summaries) || [];
      sum = list.find(s => s && s.scope_kind === 'plan' && String(s.scope_id) === String(pid)) || null;
      if(sum && state.board && !(state.board.summaries || []).some(x => String(x.id) === String(sum.id))){
        state.board.summaries = (state.board.summaries || []).concat([sum]);
      }
    }catch(e){}
  }
  if(!sum){ toast('该草案尚未生成同草案总结', 'err'); return; }
  hiddenSummaries.delete(String(sum.id));
  saveHiddenSummaries();
  state.expandedSummaries[String(sum.id)] = true;
  renderMsgs();
  flashSummaryCard(String(sum.id));
};
window.generatePlanSummary = async (pid, btn) => {
  if(btn && btn.disabled) return;
  if(btn){ btn.disabled = true; btn.dataset.prevText = btn.textContent; btn.textContent = '生成中…'; }
  try{
    const res = await api(`/api/plans/${encodeURIComponent(pid)}/summarize`, { method:'POST', body:{} });
    await refresh({ fresh:true });
    const sum = findPlanSummary(pid);
    if(sum){
      hiddenSummaries.delete(String(sum.id));
      saveHiddenSummaries();
      state.expandedSummaries[String(sum.id)] = true;
    }
    renderMsgs();
    toast(res && res.created === false ? '该草案已有总结，已为你定位展示' : '✅ 已生成同草案结项总结', 'ok');
    if(sum) flashSummaryCard(String(sum.id));
  }catch(e){
    if(btn && btn.isConnected){ btn.disabled = false; btn.textContent = btn.dataset.prevText || '📋 生成同草案总结'; }
    toast('生成同草案总结失败：' + e.message, 'err');
  }
};
window.refreshPlanSummary = async (pid, btn) => {
  if(btn && btn.disabled) return;
  if(btn){ btn.disabled = true; btn.dataset.prevText = btn.textContent; btn.textContent = '刷新中…'; }
  try{
    await api(`/api/plans/${encodeURIComponent(pid)}/summarize`, { method:'POST', body:{ force:true } });
    await refresh({ fresh:true });
    const sum = findPlanSummary(pid);
    if(sum){
      hiddenSummaries.delete(String(sum.id));
      saveHiddenSummaries();
      state.expandedSummaries[String(sum.id)] = true;
    }
    renderMsgs();
    toast('↻ 同草案结项总结已刷新完成', 'ok');
    if(sum) flashSummaryCard(String(sum.id));
  }catch(e){
    if(btn && btn.isConnected){ btn.disabled = false; btn.textContent = btn.dataset.prevText || '↻ 刷新总结'; }
    toast('刷新同草案总结失败：' + e.message, 'err');
  }
};
window.onPlanSummaryTopAction = (pid, btn) => {
  if(findPlanSummary(pid)) return window.locatePlanSummary(pid);
  return window.generatePlanSummary(pid, btn);
};
window.toggleSummaryExpand = (sid) => {
  state.expandedSummaries[sid] = !state.expandedSummaries[sid];
  renderMsgs();
};
window.pushSummaryNow = async (sid) => {
  try{
    const res = await api(`/api/summaries/${encodeURIComponent(sid)}/push`, { method:'POST', body:{} });
    if(res && res.ok) toast('✦ 结项战报已推送完成', 'ok');
    else toast('推送失败：' + JSON.stringify((res && res.results) || res), 'err');
  }catch(e){
    toast('推送失败：' + e.message, 'err');
  }
};
window.copySummary = (sid) => {
  const list = (state.board && state.board.summaries) || [];
  const s = list.find(x => String(x.id) === String(sid));
  if(!s){ toast('未找到该结项总结'); return; }
  const text = cleanSummaryMd(s.markdown || '');
  if(navigator.clipboard && navigator.clipboard.writeText){
    navigator.clipboard.writeText(text)
      .then(() => toast('结项战报已复制到剪贴板', 'ok'))
      .catch(() => toast('复制失败：浏览器未授权剪贴板', 'err'));
  } else {
    toast('当前浏览器不支持剪贴板 API', 'err');
  }
};
function coordLabel(id){
  const b = state.board;
  const c = b && (b.coordinators || []).find(x => x.id === id);
  return c ? c.name : id;
}
function planFootNote(p){
  if(p.state === 'approved'){
    const tm = p.task_map || {};
    const parts = Object.keys(tm).map(k => `${k}→${tm[k]}`);
    return '操作员确认派发，已建卡入队：' + (parts.length ? parts.join('，') : '—');
  }
  if(p.state === 'rejected') return '操作员已驳回 · 未入队' + (p.reason ? ' · ' + p.reason : '');
  return '';
}

window.togglePlanItem = (pid, j, val) => {
  const p = getPlan(pid); if(!p) return;
  const u = planUi(p); const it = (p.items || [])[j]; if(!it) return;
  u.checked[it.temp_id] = !!val;
  renderMsgs();
};
window.changePlanAgent = (pid, j, val) => {
  const p = getPlan(pid); if(!p) return;
  const u = planUi(p); const it = (p.items || [])[j]; if(!it) return;
  u.ov[it.temp_id] = u.ov[it.temp_id] || {};
  u.ov[it.temp_id].assignee = val;
  renderMsgs();
  toast(`已行内改派为 ${agentMeta(val).full}`);
};
window.editPlanField = (pid, j, field, val) => {
  const p = getPlan(pid); if(!p) return;
  const u = planUi(p); const it = (p.items || [])[j]; if(!it) return;
  u.ov[it.temp_id] = u.ov[it.temp_id] || {};
  u.ov[it.temp_id][field] = val;
};
window.toggleEditPlan = (pid) => {
  const p = getPlan(pid); if(!p) return;
  const u = planUi(p); u.editing = !u.editing; renderMsgs();
};
window.clearPlanItemDep = (pid, j) => {
  const p = getPlan(pid); if(!p) return;
  const u = planUi(p); const it = (p.items || [])[j]; if(!it) return;
  const eff = effItem(u, it);
  const checkedTids = new Set((p.items || []).filter(x => isChecked(u, x)).map(x => x.temp_id));
  u.ov[it.temp_id] = u.ov[it.temp_id] || {};
  u.ov[it.temp_id].deps = (eff.deps || []).filter(d => checkedTids.has(d));
  renderMsgs();
  toast('已解除该草案项的悬空前置依赖');
};
window.setClarifyReply = (pid, val) => {
  const p = getPlan(pid); if(!p) return;
  planUi(p).reply = val;
};
window.submitClarify = async (pid) => {
  const p = getPlan(pid); if(!p) return;
  const u = planUi(p);
  const reply = (u.reply || '').trim();
  if(!reply){ toast('请先填写澄清回答'); return; }
  try{
    if(p.coordinator_id === 'manual'){
      const title = reply.length > 40 ? reply.slice(0, 40) + '…' : reply;
      await api('/api/plans/' + encodeURIComponent(pid) + '/clarify', { method:'POST', body:{
        summary: `手动草案：已根据操作员回复生成 1 条待确认任务`,
        tasks: [{
          temp_id: 't1', title,
          brief: `按操作员澄清回复执行：${reply}\n完成后请贴回结构化回执与证据路径。`,
          acceptance: ['产物文件落盘且非空', '回执包含验证命令输出'],
          assignee: '', deps: [], priority: 0
        }]
      }});
    } else {
      await api('/api/plans/' + encodeURIComponent(pid) + '/clarify', { method:'POST', body:{ answers: reply }});
    }
    delete state.planUi[pid];
    toast(`草案 ${pid} 已生成，请勾选/改派后确认派发`);
    await refresh();
  }catch(e){ toast('提交澄清失败：' + e.message); }
};
window.rejectPlan = async (pid) => {
  try{
    await api('/api/plans/' + encodeURIComponent(pid) + '/reject', { method:'POST', body:{ reason: '操作员驳回' }});
    delete state.planUi[pid];
    toast('方案已驳回，未派发任何任务');
    await refresh();
  }catch(e){ toast('驳回失败：' + e.message); }
};
window.confirmPlan = async (pid) => {
  const p = getPlan(pid); if(!p) return;
  const u = planUi(p);
  const items = p.items || [];
  const picked = items.filter(it => isChecked(u, it));
  if(!picked.length){ toast('至少勾选一条任务'); return; }
  const selected = picked.map(it => it.temp_id);
  const overrides = {};
  const detach = [];
  for(const it of picked){
    const eff = effItem(u, it);
    overrides[it.temp_id] = {
      title: eff.title, brief: eff.brief, assignee: eff.assignee,
      deps: eff.deps, priority: eff.priority, locks: eff.locks || []
    };
    for(const d of (it.deps || [])){
      if(!(eff.deps || []).includes(d)) detach.push(`${it.temp_id}:${d}`);
    }
  }
  try{
    const res = await api('/api/plans/' + encodeURIComponent(pid) + '/confirm', { method:'POST', body:{
      selected, overrides, detach_deps: detach
    }});
    delete state.planUi[pid];
    const created = (res.tasks || []).map(t => `${t.id}→${agentMeta(t.assignee).name}(${(STATUS[t.status] || [t.status])[0]})`);
    toast(`已确认并创建 ${created.length} 条任务：` + created.join('，'));
    await refresh();
  }catch(e){
    if(e.status === 409 && e.data && Array.isArray(e.data.violations)){
      const v = e.data.violations.map(x => `${x.task} 依赖 ${x.missing_dep} 未勾选`).join('；');
      toast('依赖闭包校验未通过：' + v);
    } else {
      toast('确认失败：' + e.message);
    }
  }
};

