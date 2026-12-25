// ===== 左栏：任务板 =====
function matchFilter(t, f){
  if(f === 'all') return true;
  if(f === 'running') return t.status === 'running' || t.status === 'dispatching';
  if(f === 'pending') return t.status === 'queued' || t.status === 'blocked';
  if(f === 'done') return t.status === 'done' || t.status === 'accepted';
  return t.status === f;
}
function matchSearch(t, q){
  if(!q) return true;
  const s = q.toLowerCase();
  const ag = agentMeta(t.assignee).full.toLowerCase();
  return String(t.id).toLowerCase().includes(s) || String(t.title || '').toLowerCase().includes(s) || ag.includes(s);
}
function lockBadge(t){
  if(!t || !t.lock_waiting) return '';
  const hs = (t.lock_holders || []).filter(h => h && h.task_id);
  const who = hs.length ? hs.map(h => h.task_id).join(' / ') : '未知';
  const paths = hs.map(h => h.path).filter(Boolean).join(', ');
  return `<span class="lock-badge"${paths ? ` title="${esc(paths)}"` : ''}>🔒 等锁（被 ${esc(who)} 占用）</span>`;
}
function contractBlockBadge(t){
  if(!t || !t.contract_blocked) return '';
  const rs = (t.contract_block_reasons || []).slice(0, 3).join('; ');
  return `<span class="pill red contract-block-badge" title="${esc(rs || 'requires 门禁未通过')}">⛔ 契约拦截</span>`;
}
function contractById(id){ return (state.contracts || []).find(c => c.id === id) || null; }
function contractAssertionSummary(a){
  if(!a || typeof a !== 'object') return String(a || '');
  const t = a.type || '';
  if(t === 'file_exists') return 'path=' + (a.path || '');
  if(t === 'file_sha256_fixed') return 'path=' + (a.path || '') + ' · sha256=' + String(a.sha256 || '').slice(0, 12) + '…';
  if(t === 'http_assert') return (a.url || '') + ' → HTTP ' + (a.expect_status != null ? a.expect_status : 200) + (a.json_eq ? ' · json_eq=' + JSON.stringify(a.json_eq) : '');
  if(t === 'py_compile') return 'files=' + (a.files || []).join(', ');
  if(t === 'html_inline_js_check') return 'path=' + (a.path || '');
  if(t === 'receipt_regex') return 'pattern=' + (a.pattern || '');
  return JSON.stringify(a);
}
function contractAssertionRow(a, res){
  const mark = res ? (res.ok ? '<span class="ck-ok">[PASS]</span>' : '<span class="ck-no">[FAIL]</span>') : '<span class="ck-wait">[待核验]</span>';
  const detail = res && (res.detail || res.reason) ? ' · ' + esc(res.detail || res.reason) : '';
  const src = (res && res.assertion && typeof res.assertion === 'object') ? res.assertion : (a || {});
  const type = (res && res.type) || (src && src.type) || '';
  const param = contractAssertionSummary(src);
  return `<div class="ctr-row${res ? (res.ok ? ' is-pass' : ' is-fail') : ''}">${mark} <code class="ctr-type">${esc(type)}</code> <span class="ctr-param">${esc(param)}</span>${detail}</div>`;
}
function taskContractView(t){
  const spec = (t && t.contracts && typeof t.contracts === 'object') ? t.contracts : {};
  const presetId = spec.preset_id ? String(spec.preset_id) : '';
  const preset = presetId ? contractById(presetId) : null;
  const requires = [].concat(preset ? (preset.requires || []) : [], Array.isArray(spec.requires) ? spec.requires : []);
  const ensures = [].concat(preset ? (preset.ensures || []) : [], Array.isArray(spec.ensures) ? spec.ensures : []);
  return { spec, presetId, preset, requires, ensures };
}
function contractSelectHtml(cur){
  const opts = ['<option value="">不挂载契约</option>'].concat((state.contracts || []).map(c =>
    `<option value="${esc(c.id)}" ${c.id === cur ? 'selected' : ''}>${esc(c.name || c.id)}（${esc(c.id)}）</option>`));
  return opts.join('');
}
const CONTRACT_DEFAULT_SKILL_HINT = '【Spec-First 契约驱动开发规程】先读清本轮机械核验清单（requires/ensures 每条断言与期望值）再动手；严格分离三段工作：①实现修改（只改目标文件，不动断言/核验配置）②契约断言核验（逐条核对 ensures 期望）③最小复现自测（独立跑真实命令/接口并保留原始输出）；严禁通过篡改、绕过、弱化断言或伪造输出凑通过；交卷前逐条确认零失败项，并在回执 verify 写明核验命令与结果。';
function contractSkillSummary(sp){
  const s = String(sp || '').replace(/\s+/g, ' ').trim();
  if(!s) return '';
  return s.length > 120 ? s.slice(0, 120) + '…' : s;
}
function contractSkillBlockHtml(sp, opts){
  opts = opts || {};
  const raw = String(sp || '').trim();
  const eff = raw || CONTRACT_DEFAULT_SKILL_HINT;
  const isDefault = !raw;
  const idAttr = opts.id ? ` id="${esc(opts.id)}"` : '';
  const title = opts.title || 'Spec-First 行为规程';
  const pill = isDefault ? '<span class="pill gray">默认规程</span>' : '<span class="pill custom">模板规程</span>';
  const note = isDefault ? ' <span class="ctr-muted">（模板未配置 skill_prompt，派发时回退默认规程）</span>' : ` <span class="ctr-muted">${eff.length} 字</span>`;
  return `<div class="ctr-grp ctr-skill"${idAttr}>
    <div class="ctr-grp-t">${esc(title)} ${pill}${note}</div>
    <div class="ctr-skill-sum">${esc(contractSkillSummary(eff))}</div>
    <details class="ctr-skill-details"><summary>展开完整规程</summary><pre class="ctr-skill-full">${esc(eff)}</pre></details>
  </div>`;
}
function taskOpenGoalsView(t){
  const atts = (t && t.attempts) || [];
  let latest = null;
  const failedRounds = [];
  atts.forEach(a => {
    const rv = a && a.review;
    const cks = rv && Array.isArray(rv.contract_checks) ? rv.contract_checks : [];
    if(!cks.length) return;
    const failed = cks.filter(c => c && c.ok === false);
    latest = { attempt_no: a.attempt_no, checks: cks, failed, review: rv };
    if(failed.length) failedRounds.push({ attempt_no: a.attempt_no, failed, review: rv });
  });
  const latestFailed = latest ? latest.failed : [];
  const serverCount = (t && typeof t.open_contract_goals_count === 'number') ? t.open_contract_goals_count : null;
  const count = serverCount != null ? serverCount : latestFailed.length;
  return { count, latest, latestFailed, failedRounds, lastFailedRound: failedRounds.length ? failedRounds[failedRounds.length - 1] : null };
}
function renderTasks(){
  const b = state.board;
  const listEl = $('#taskList');
  if(!b){ return; }
  const tasks = b.tasks || [];
  const failCnt = tasks.filter(t => t.status === 'failed').length;
  const fb = $('#failBadge');
  fb.textContent = failCnt; fb.style.display = failCnt ? 'inline-block' : 'none';

  const list = tasks.filter(t => matchFilter(t, state.filter) && matchSearch(t, state.search));
  $('#taskCount').textContent = `${list.length} / ${tasks.length} 条`;

  const cardOf = (t) => {
    const meta = agentMeta(t.assignee);
    const st = STATUS[t.status] || [t.status, 'gray'];
    const depBad = !!t.dep_warning;
    const statusCls = t.status === 'failed' ? 'is-failed'
      : t.status === 'blocked' ? 'is-blocked'
      : (t.status === 'running' || t.status === 'dispatching') ? 'is-running'
      : t.status === 'needs_review' ? 'is-review'
      : (t.status === 'done' || t.status === 'accepted') ? 'is-done' : '';
    const cls = ['task', t.id === state.selectedTaskId ? 'selected' : '', statusCls, t.contract_blocked ? 'contract-blocked' : ''].join(' ');
    const deps = t.deps || [];
    return `
      <div class="${cls}" data-id="${esc(t.id)}">
        <div class="t1">
          <span class="id">${esc(t.id)}${t.current_attempt > 0 ? ` · R${t.current_attempt}` : ''}</span>
          ${taskStatusBadgeHtml(t)}
        </div>
        <div class="title">${esc(t.title)}</div>
        <div class="meta">
          <span class="pill ${meta.color}">${meta.name}</span>
          ${(() => { const tm = agentModeOf(t.assignee); return (tm && tm !== 'builtin') ? modeBadgeHtml(tm) : ''; })()}
          ${agentCaps(t.assignee).map(c => `<span class="cap-chip">@${esc(c)}</span>`).join('')}
          ${deps.length ? `<span class="${depBad ? 'dep-warn' : ''}">依赖 ${esc(deps.join(', '))}${depBad ? '（上游异常）' : ''}</span>` : ''}
          ${contractBlockBadge(t)}
          ${lockBadge(t)}
        </div>
      </div>`;
  };
  if(!list.length){ listEl.innerHTML = '<div class="ui-empty" style="margin-top:14px"><b>当前筛选条件下暂无任务</b><p>可切换上方分组标签或清空搜索关键词查看其它任务；也可点击右上角「+ 新建任务」创建并派发新任务。</p></div>'; return; }
  // 按「需要你处理 → 执行中 → 排队 → 归档」分组，最紧急的永远在最上面
  const GROUPS = [
    ['待你决断', t => t.status === 'needs_review' || t.status === 'failed' || (t.status === 'blocked' && t.dep_warning), true],
    ['执行中', t => t.status === 'running' || t.status === 'dispatching'],
    ['排队 / 阻塞', t => t.status === 'queued' || t.status === 'blocked' || t.status === 'rejected'],
    ['已归档', t => true]
  ];
  const used = new Set(); let html = '';
  for(const [name, fn, urgent] of GROUPS){
    const g = list.filter(t => !used.has(t.id) && fn(t));
    if(!g.length) continue;
    g.forEach(t => used.add(t.id));
    html += `<div class="group-hd ${urgent ? 'urgent' : ''}"><b>${g.length}</b> ${name}</div>` + g.map(cardOf).join('');
  }
  listEl.innerHTML = html;
}

