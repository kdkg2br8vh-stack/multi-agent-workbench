function renderContractSelects(){
  const f = $('#fContract');
  if(f){
    const cur = f.value;
    const html = contractSelectHtml(cur);
    if(f.dataset.sig !== html){ f.innerHTML = html; f.dataset.sig = html; }
    if(cur && Array.from(f.options).some(o => o.value === cur)) f.value = cur;
  }
  renderDockContract();
}
function contractRunHtml(cid){
  const r = state.contractRuns[cid];
  if(!r) return '';
  if(r.loading) return `<div class="ctr-run"><div class="ctr-run-hd">试跑中…</div></div>`;
  if(r.error) return `<div class="ctr-run"><div class="ctr-run-hd"><span class="ck-no">[FAIL]</span> 试跑失败：${esc(r.error)}</div></div>`;
  const rows = (r.results || []).map(x =>
    `<div class="ctr-row">${x.ok ? '<span class="ck-ok">[PASS]</span>' : '<span class="ck-no">[FAIL]</span>'} <span class="pill gray">${esc(x.phase || '')}</span> <code class="ctr-type">${esc(x.type || '')}</code> <span class="ctr-param">${esc(contractAssertionSummary(x.assertion || {}))}</span>${x.detail ? ' · ' + esc(x.detail) : ''}</div>`
  ).join('');
  const sampleTag = r._used_sample ? ' <span class="pill blue">含试跑样本文本</span>' : '';
  return `<div class="ctr-run ${r.ok ? 'is-ok' : 'is-fail'}">
    <div class="ctr-run-hd"><span class="pill ${r.ok ? 'green' : 'red'}">${r.ok ? '试跑全部通过' : '试跑未通过'}</span>${sampleTag} <span class="ctr-muted">PASS ${r.passed || 0} / FAIL ${r.failed || 0} / 共 ${r.total || 0} 条</span></div>
    ${rows || '<div class="ctr-muted">（无可执行断言）</div>'}
  </div>`;
}
function contractAssertionList(list){
  if(!list || !list.length) return '<div class="ctr-muted">（无）</div>';
  return list.map(a => contractAssertionRow(a, null)).join('');
}
function renderContracts(){
  const el = $('#contractList'); if(!el) return;
  const list = state.contracts || [];
  const cnt = $('#contractCount');
  if(cnt) cnt.textContent = `${list.length} 套（内置 ${list.filter(c => c.builtin).length} · 自定义 ${list.filter(c => !c.builtin).length}）`;
  if(!list.length){ el.innerHTML = '<div class="ui-empty"><b>未加载到契约模板</b><p>请确认 8096 后端服务在线（若接口暂不可达可点击下方按钮重新拉取），或直接创建一套自定义契约模板。</p><div class="ui-empty-acts"><button class="btn small" onclick="refresh()">重新加载契约</button><button class="btn small primary" onclick="openContractModal()">创建契约模板</button></div></div>'; return; }
  el.innerHTML = list.map(c => `
    <div class="ctr-card ${c.builtin ? 'is-builtin' : 'is-custom'}" data-contract-id="${esc(c.id)}">
      <div class="ctr-hd">
        <span class="ctr-head-main"><b>${esc(c.name || c.id)}</b> <code class="ctr-id">${esc(c.id)}</code> <span class="pill ${c.builtin ? 'builtin' : 'custom'}">${c.builtin ? '内置·可编辑' : '自定义'}</span></span>
        <span class="ctr-acts">
          <button class="btn small primary" onclick="runContractTest('${esc(c.id)}')">▶ 一键试跑</button>
          <button class="btn small" onclick="openContractModal('${esc(c.id)}')">编辑契约</button>
          ${c.builtin ? '' : `<button class="btn small danger" onclick="deleteContract('${esc(c.id)}')">删除契约</button>`}
        </span>
      </div>
      <div class="ctr-desc">${esc(c.description || '（无说明）')}</div>
      ${contractSkillBlockHtml(c.skill_prompt || '', { id: 'ctrSkill_' + c.id, title: 'Spec-First 行为规程（skill_prompt）' })}
      <div class="ctr-grp ctr-req"><div class="ctr-grp-t">Requires · 派发前门禁 <span class="pill amber">${(c.requires || []).length} 条</span></div>${contractAssertionList(c.requires || [])}</div>
      <div class="ctr-grp ctr-ens"><div class="ctr-grp-t">Ensures · 交卷后硬核验 <span class="pill green">${(c.ensures || []).length} 条</span></div>${contractAssertionList(c.ensures || [])}</div>
      ${contractRunHtml(c.id)}
    </div>`).join('');
}
window.renderContracts = renderContracts;
window.runContractTest = async (cid) => {
  state.contractRuns[cid] = { loading: true };
  renderContracts();
  try{
    const tpl = contractById(cid);
    const needSample = tpl && (tpl.ensures || []).some(a => a && a.type === 'receipt_regex');
    const payload = { preset_id: cid, project_id: activeProjectForCreate() };
    if(needSample) payload.summary = '已完成（策略库试跑样本回执 · 验收通过 PASS）';
    const res = await api('/api/contracts/test', { method:'POST', body: payload });
    if(res && needSample) res._used_sample = true;
    state.contractRuns[cid] = res || { ok: false, error: 'empty response' };
    toast(res && res.ok ? `契约 ${cid} 试跑通过（${res.passed}/${res.total}）` : `契约 ${cid} 试跑未通过（FAIL ${res ? res.failed : '?'}）`, res && res.ok ? 'ok' : 'err');
  }catch(e){
    state.contractRuns[cid] = { ok: false, error: e.message };
    toast('契约试跑失败：' + e.message, 'err');
  }
  renderContracts();
};
function renderMaxConcurrent(){
  const mc = Number(state.maxConcurrent != null ? state.maxConcurrent : 4);
  const lb = $('#mcLabel');
  if(lb) lb.textContent = mc === 0 ? '不限并发' : ('上限 ' + mc);
  document.querySelectorAll('#mcTabs .rm-tab').forEach(b => b.classList.toggle('on', Number(b.dataset.mc) === mc));
}
window.setMaxConcurrent = async (n) => {
  try{
    const res = await api('/api/settings/scheduler', { method:'PUT', body:{ max_concurrent_running: Number(n) } });
    state.maxConcurrent = Number(res.max_concurrent_running != null ? res.max_concurrent_running : n);
    renderMaxConcurrent();
    toast(state.maxConcurrent === 0 ? '全局并发上限已设为不限' : `全局最大并发数已设为 ${state.maxConcurrent}`, 'ok');
  }catch(e){ toast('设置并发上限失败：' + e.message, 'err'); }
};
window.openContractModal = (id) => {
  const editing = id || null;
  const c = editing ? contractById(editing) : null;
  state.contractModal = { editing };
  $('#contractModalTitle').textContent = editing ? ('编辑契约模板 · ' + editing) : '新建契约模板';
  $('#cId').value = editing || ('custom_' + Math.random().toString(36).slice(2, 8));
  $('#cId').disabled = !!editing;
  $('#cName').value = c ? (c.name || '') : '';
  $('#cDesc').value = c ? (c.description || '') : '';
  if($('#cSkillPrompt')) $('#cSkillPrompt').value = c ? (c.skill_prompt || '') : '';
  $('#cRequires').value = c ? JSON.stringify(c.requires || [], null, 2) : '[]';
  $('#cEnsures').value = c ? JSON.stringify(c.ensures || [], null, 2) : '[]';
  const sb = $('#cSaveBtn'); if(sb) sb.textContent = editing ? '保存契约修改' : '创建契约模板';
  $('#contractModalBg').classList.add('on');
};
window.closeContractModal = () => { $('#contractModalBg').classList.remove('on'); };
window.saveContract = async () => {
  const editing = state.contractModal.editing;
  const cid = ($('#cId').value || '').trim().toLowerCase();
  const name = ($('#cName').value || '').trim();
  if(!editing && !cid){ toast('契约 ID 不能为空'); return; }
  if(!name){ toast('契约名称不能为空'); return; }
  let requires = [], ensures = [];
  try{ requires = JSON.parse(($('#cRequires').value || '').trim() || '[]'); }catch(e){ toast('Requires JSON 解析失败：' + e.message, 'err'); return; }
  try{ ensures = JSON.parse(($('#cEnsures').value || '').trim() || '[]'); }catch(e){ toast('Ensures JSON 解析失败：' + e.message, 'err'); return; }
  if(!Array.isArray(requires) || !Array.isArray(ensures)){ toast('Requires / Ensures 必须是 JSON 数组', 'err'); return; }
  const payload = { name, description: ($('#cDesc').value || '').trim(), skill_prompt: ($('#cSkillPrompt') ? $('#cSkillPrompt').value : '') || '', requires, ensures };
  try{
    if(editing){
      await api('/api/contracts/' + encodeURIComponent(editing), { method:'PUT', body: payload });
      toast(`契约模板 ${editing} 修改已保存`, 'ok');
    }else{
      payload.id = cid;
      await api('/api/contracts', { method:'POST', body: payload });
      toast(`契约模板 ${cid} 已创建`, 'ok');
    }
    closeContractModal();
    await refresh();
  }catch(e){ toast('保存契约失败：' + e.message, 'err'); }
};
window.deleteContract = async (cid) => {
  if(!window.confirm(`确定删除自定义契约模板 ${cid} 吗？已挂载该模板的未完成任务将失去该模板的 requires 门禁与 ensures 核验，建议先取消或改挂其他契约。`)) return;
  try{
    await api('/api/contracts/' + encodeURIComponent(cid), { method:'DELETE' });
    delete state.contractRuns[cid];
    toast(`契约模板 ${cid} 已删除`, 'ok');
    await refresh();
  }catch(e){ toast('删除契约失败：' + e.message, 'err'); }
};

// ---------- 策略模板库 ----------
const V4_TEMPLATES = [
  {
    id: 'parallel-fe', mode: 'plan',
    title: '1. 前后端双路并行改造 + 静默重载',
    desc: '后端（@code 锁 wb_core.py）∥ 前端（@code 锁 workbench.html）→ 自测（@review）→ 无窗口静默重载 8096。',
    goal: '前后端双路并行改造并静默重载：后端任务锁 wb_core.py，前端任务锁 workbench.html，两路完成后由 @review 交叉验收并做无窗口静默重载 8096 冒烟。',
    contract: 'backend_py_safe'
  },
  {
    id: 'cross-audit', mode: 'plan',
    title: '2. 多 Agent 交叉代码审计与漏洞收敛',
    desc: '双只读 Agent 并行扫描安全/性能缺陷 → 指挥官聚合去重 → 生成可执行修复单。',
    goal: '对工作台后端与前端做多 Agent 交叉只读审计：两路并行分别扫描安全与性能缺陷，再由 @review 聚合去重并生成可执行修复任务清单。',
    contract: 'readonly_probe'
  },
  {
    id: 'readonly-patrol', mode: 'plan',
    title: '3. 全链路只读健康巡检与接力暗号测试',
    desc: '只读探测核心接口 + 埋入 HANDOFF-CANARY 验证上下游零截断接力。',
    goal: '执行全链路只读健康巡检：只读探测 8096 核心接口，并埋入 HANDOFF-CANARY 暗号验证上下游结构化接力零截断。',
    contract: 'readonly_probe'
  },
  {
    id: 'single-report', mode: 'task',
    title: '4. 单任务：导出任务台账汇总报告',
    desc: '直接预填新建任务弹窗（含验收标准与产物路径锁），确认后入队。',
    brief: '读取工作台任务数据，导出一份任务台账汇总报告到 /path/to/workspace/产物区/报告/，包含任务状态、执行者、轮次与验收结论。',
    acc: ['产物文件落盘且非空', '回执包含验证命令输出'],
    locks: ['/path/to/workspace/产物区/报告/'],
    contract: 'readonly_probe'
  }
];
