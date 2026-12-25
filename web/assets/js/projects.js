function renderProjectSelector(){
  const sel = $('#projectSel'); if(!sel) return;
  const list = Array.isArray(state.projects) ? state.projects : [];
  let html = `<option value="all" ${state.activeProject === 'all' ? 'selected' : ''}>全部项目</option>`;
  html += list.map(p => {
    const tag = p.paused ? ' [已暂停]' : '';
    return `<option value="${esc(p.id)}" ${state.activeProject === p.id ? 'selected' : ''}>${esc(p.name || p.id)}${tag}</option>`;
  }).join('');
  if(sel.dataset.sig !== html){ sel.innerHTML = html; sel.dataset.sig = html; }
  sel.value = state.activeProject || 'default';
}
window.switchProject = async (pid) => {
  const next = String(pid || 'default').trim() || 'default';
  state.activeProject = next;
  try{ localStorage.setItem('wb_active_project_v1', next); }catch(e){}
  loadChatFor(next);
  state.dagFitted = false;
  state.selectedTaskId = null;
  const dr = $('#drawer'); if(dr) dr.classList.remove('open');
  toast(next === 'all' ? '已切换至：全部项目视图' : ('已切换项目：' + ((state.projects.find(p => p.id === next) || {}).name || next)), 'ok');
  await refresh();
  if(state.activeView === 'memory') loadProjectMemory();
};
function renderProjectModalList(){
  const box = $('#projList'); if(!box) return;
  const list = Array.isArray(state.projects) ? state.projects : [];
  if(!list.length){ box.innerHTML = '<div class="empty">暂无项目</div>'; return; }
  box.innerHTML = list.map(p => {
    const cnt = Number(p.tasks_total || 0);
    const paused = !!p.paused;
    return `<div class="proj-item">
      <div class="proj-item-meta">
        <div class="proj-item-title">
          <span>${esc(p.name || p.id)}</span>
          <span class="pill gray">${esc(p.id)}</span>
          <span class="pill ${paused ? 'amber' : 'green'}">${paused ? '已暂停派发' : '正常派发'}</span>
          <span class="pill gray">${cnt} 任务</span>
          ${p.default_contract_preset ? `<span class="pill blue">契约 ${esc(p.default_contract_preset)}</span>` : ''}
        </div>
        <div class="proj-item-path" title="${esc(p.root_dir || '')}">${esc(p.root_dir || '（未设根目录）')}</div>
      </div>
      <div class="proj-item-ops">
        <button class="btn small" onclick="toggleProjectPause('${esc(p.id)}', ${paused ? 'false' : 'true'})">${paused ? '▶ 恢复' : '⏸ 暂停'}</button>
        <button class="btn small" onclick="editProject('${esc(p.id)}')">编辑</button>
        ${p.builtin ? '' : `<button class="btn small danger" onclick="deleteProject('${esc(p.id)}')">删除</button>`}
      </div>
    </div>`;
  }).join('');
}
function renderProjectContractSelect(selected){
  const sel = $('#pjDefaultContract'); if(!sel) return;
  let html = '<option value="">无（自动按路径推断）</option>';
  (state.contracts || []).forEach(c => {
    html += `<option value="${esc(c.id)}" ${selected === c.id ? 'selected' : ''}>${esc(c.name || c.id)} (${esc(c.id)})</option>`;
  });
  sel.innerHTML = html;
  sel.value = selected || '';
}
window.resetProjectForm = () => {
  state.projectModal.editing = null;
  $('#projFormHeading').textContent = '新建项目工作区';
  $('#pjId').value = ''; $('#pjId').disabled = false;
  $('#pjName').value = '';
  $('#pjRootDir').value = '';
  $('#pjDesc').value = '';
  $('#pjEnv').value = '';
  const psb = $('#pjSaveBtn'); if(psb) psb.textContent = '创建项目';
  renderProjectContractSelect('');
};
window.editProject = (pid) => {
  const p = (state.projects || []).find(x => x.id === pid);
  if(!p) return;
  state.projectModal.editing = pid;
  $('#projFormHeading').textContent = '编辑项目：' + (p.name || pid);
  $('#pjId').value = p.id; $('#pjId').disabled = true;
  $('#pjName').value = p.name || '';
  $('#pjRootDir').value = p.root_dir || '';
  $('#pjDesc').value = p.description || '';
  $('#pjEnv').value = (p.env && Object.keys(p.env).length) ? JSON.stringify(p.env) : '';
  const psb = $('#pjSaveBtn'); if(psb) psb.textContent = '保存项目修改';
  renderProjectContractSelect(p.default_contract_preset || '');
};
window.openProjectModal = () => {
  renderProjectModalList();
  window.resetProjectForm();
  $('#projectModalBg').classList.add('on');
};
window.closeProjectModal = () => { $('#projectModalBg').classList.remove('on'); };
window.saveProject = async () => {
  const editing = state.projectModal.editing;
  const id = ($('#pjId').value || '').trim().toLowerCase();
  const name = ($('#pjName').value || '').trim();
  const root_dir = ($('#pjRootDir').value || '').trim();
  const description = ($('#pjDesc').value || '').trim();
  const default_contract_preset = ($('#pjDefaultContract').value || '').trim();
  const envRaw = ($('#pjEnv').value || '').trim();
  let env = {};
  if(envRaw){
    try{ env = JSON.parse(envRaw); if(!env || typeof env !== 'object' || Array.isArray(env)) throw new Error('must be object'); }
    catch(e){ toast('环境变量 env 必须是合法 JSON 对象', 'err'); return; }
  }
  if(!editing && !id){ toast('项目 ID 不能为空', 'err'); return; }
  if(!root_dir){ toast('工作区根目录 root_dir 不能为空', 'err'); return; }
  try{
    if(editing){
      await api('/api/projects/' + encodeURIComponent(editing), { method:'PUT', body:{ name: name || editing, root_dir, description, default_contract_preset, env } });
      toast('项目 ' + editing + ' 的修改已保存', 'ok');
    }else{
      await api('/api/projects', { method:'POST', body:{ id, name: name || id, root_dir, description, default_contract_preset, env } });
      toast('已创建项目 ' + id, 'ok');
    }
    await refresh();
    renderProjectModalList();
    window.resetProjectForm();
  }catch(e){ toast('保存项目失败：' + e.message, 'err'); }
};
window.toggleProjectPause = async (pid, paused) => {
  try{
    await api('/api/projects/' + encodeURIComponent(pid), { method:'PUT', body:{ paused: !!paused } });
    toast((paused ? '⏸ 已暂停项目 ' : '▶ 已恢复项目 ') + pid, paused ? 'err' : 'ok');
    await refresh();
    renderProjectModalList();
  }catch(e){ toast('切换项目暂停失败：' + e.message, 'err'); }
};
window.deleteProject = async (pid) => {
  if(!confirm(`确认删除项目 ${pid}？（历史已完成任务不会被删除）`)) return;
  try{
    await api('/api/projects/' + encodeURIComponent(pid), { method:'DELETE' });
    toast('已删除项目 ' + pid, 'ok');
    if(state.activeProject === pid){
      state.activeProject = 'default';
      try{ localStorage.setItem('wb_active_project_v1', 'default'); }catch(e){}
    }
    await refresh();
    renderProjectModalList();
  }catch(e){ toast('删除项目失败：' + e.message, 'err'); }
};

// ---------- 第 6 视图：项目共享 LLM Wiki 记忆库 (.wb-memory/) ----------
