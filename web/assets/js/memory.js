function memoryTargetProjectId(){
  return activeProjectForCreate();
}
async function loadProjectMemory(){
  const pid = memoryTargetProjectId();
  state.memory.projectId = pid;
  const badge = $('#memProjBadge');
  if(badge){
    const po = (state.projects || []).find(p => p.id === pid);
    badge.textContent = (po ? po.name : pid) + ' (' + pid + ')';
  }
  const _listEl = $('#memPageList');
  if(_listEl && !(state.memory.pages || []).length && !state.memory.editMode){
    _listEl.innerHTML = '<div class="ui-empty is-loading"><span class="ui-spin"></span><span>正在加载项目记忆库词条…</span></div>';
  }
  try{
    const [idx, logRes] = await Promise.all([
      api('/api/projects/' + encodeURIComponent(pid) + '/memory'),
      api('/api/projects/' + encodeURIComponent(pid) + '/memory/log?limit=40').catch(() => ({ entries: [] }))
    ]);
    state.memory.pages = Array.isArray(idx.pages) ? idx.pages : [];
    state.memory.memoryDir = idx.memory_dir || '.wb-memory/';
    state.memory.log = Array.isArray(logRes.entries) ? logRes.entries : [];
    const dp = $('#memDirPath');
    if(dp){ dp.textContent = state.memory.memoryDir + (idx.gitignore_applied ? ' · .gitignore 已保护' : ''); dp.title = state.memory.memoryDir; }
    renderMemoryList();
    renderMemoryLog();
    if(state.memory.selectedSlug && state.memory.pages.some(p => p.slug === state.memory.selectedSlug)){
      await selectMemoryPage(state.memory.selectedSlug, true);
    }else if(state.memory.pages.length && !state.memory.editMode){
      await selectMemoryPage(state.memory.pages[0].slug, true);
    }else if(!state.memory.pages.length && !state.memory.editMode){
      state.memory.selectedSlug = null;
      state.memory.selectedPage = null;
      renderMemoryDetail();
    }
  }catch(e){
    toast('加载项目记忆库失败：' + e.message, 'err');
  }
}
window.loadProjectMemory = loadProjectMemory;

function renderMemoryList(overridePages){
  const listEl = $('#memPageList'); if(!listEl) return;
  const pages = Array.isArray(overridePages) ? overridePages : (state.memory.pages || []);
  const cnt = $('#memPageCount'); if(cnt) cnt.textContent = String(pages.length);
  if(!pages.length){
    listEl.innerHTML = '<div class="empty">当前项目尚无 Wiki 词条（任务验收通过后将自动沉淀，或点击「＋ 新建词条」）。</div>';
    return;
  }
  listEl.innerHTML = pages.map(p => {
    const active = state.memory.selectedSlug === p.slug ? ' active' : '';
    const tags = (p.tags || []).slice(0, 4).map(t => `<span class="pill gray">#${esc(t)}</span>`).join('');
    return `<div class="mem-item${active}" onclick="selectMemoryPage('${esc(p.slug)}')">
      <div class="mem-item-hd">
        ${p.pinned ? '<span class="pill amber">置顶红线</span>' : ''}
        <span>${esc(p.title || p.slug)}</span>
      </div>
      <div class="mem-item-sum">${esc(p.summary || '（无摘要）')}</div>
      <div class="mem-item-meta">
        <span>${esc(p.slug)}</span>
        <span>${esc(p.category || 'general')}</span>
        ${tags}
      </div>
    </div>`;
  }).join('');
}
function renderMemoryLog(){
  const el = $('#memLogList'); if(!el) return;
  const entries = state.memory.log || [];
  if(!entries.length){ el.innerHTML = '<div class="empty" style="padding:8px">暂无演进日志</div>'; return; }
  el.innerHTML = entries.map(ln => `<div class="mem-log-item">${esc(ln.replace(/^- /, ''))}</div>`).join('');
}
function renderMemoryDetail(){
  const prev = $('#memPreviewBox'), form = $('#memEditorForm');
  const saveBtn = $('#memSaveBtn'), delBtn = $('#memDeleteBtn'), togBtn = $('#memToggleEditBtn'), hd = $('#memDetailHeading');
  if(!prev || !form) return;
  const editing = !!state.memory.editMode;
  const p = state.memory.selectedPage;
  prev.style.display = editing ? 'none' : 'block';
  form.style.display = editing ? 'block' : 'none';
  if(saveBtn) saveBtn.style.display = editing ? '' : 'none';
  if(delBtn) delBtn.style.display = p ? '' : 'none';
  if(togBtn) togBtn.textContent = editing ? '返回预览' : '编辑词条';
  if(!editing){
    if(!p){
      if(hd) hd.textContent = '词条详情与编辑';
      prev.innerHTML = '<div class="empty">点击左侧词条查看，或点击「＋ 新建词条」创建项目红线/知识页。</div>';
      return;
    }
    if(hd) hd.textContent = (p.pinned ? '[置顶] ' : '') + (p.title || p.slug);
    const metaHtml = `<div class="mem-meta">
      <span class="pill gray">${esc(p.slug)}</span>
      <span class="pill blue">${esc(p.category || 'general')}</span>
      ${p.pinned ? '<span class="pill amber">置顶红线</span>' : ''}
      ${(p.tags || []).map(t => `<span class="pill gray">#${esc(t)}</span>`).join('')}
      ${(p.links || []).length ? `<span class="pill gray">出链: ${esc(p.links.join(', '))}</span>` : ''}
      ${(p.backlinks || []).length ? `<span class="pill green">入链: ${esc(p.backlinks.join(', '))}</span>` : ''}
      ${(p.source_tasks || []).length ? `<span class="pill gray">来源: ${esc(p.source_tasks.join(', '))}</span>` : ''}
    </div>`;
    prev.innerHTML = metaHtml + (p.summary ? `<div class="mem-summary"><b>摘要</b>${esc(p.summary)}</div>` : '') + `<div class="md mem-md">${mdRender(p.content || '（空正文）')}</div>`;
  }else{
    if(hd) hd.textContent = p ? ('编辑词条 · ' + p.slug) : '新建词条';
  }
}
window.selectMemoryPage = async (slug, silent) => {
  const pid = memoryTargetProjectId();
  try{
    const res = await api('/api/projects/' + encodeURIComponent(pid) + '/memory/pages/' + encodeURIComponent(slug));
    state.memory.selectedSlug = slug;
    state.memory.selectedPage = res.page;
    state.memory.editMode = false;
    renderMemoryList();
    renderMemoryDetail();
  }catch(e){
    if(!silent) toast('读取词条失败：' + e.message, 'err');
  }
};
window.newMemoryPage = () => {
  state.memory.selectedSlug = null;
  state.memory.selectedPage = null;
  state.memory.editMode = true;
  $('#mSlug').value = ''; $('#mSlug').disabled = false;
  $('#mTitle').value = '';
  $('#mCategory').value = 'redline';
  $('#mTags').value = '';
  $('#mSummary').value = '';
  $('#mLinks').value = '';
  $('#mPinned').checked = false;
  $('#mContent').value = '';
  renderMemoryDetail();
};
window.toggleMemoryEdit = () => {
  if(!state.memory.editMode){
    const p = state.memory.selectedPage;
    if(!p){ window.newMemoryPage(); return; }
    state.memory.editMode = true;
    $('#mSlug').value = p.slug || ''; $('#mSlug').disabled = true;
    $('#mTitle').value = p.title || '';
    $('#mCategory').value = p.category || 'general';
    $('#mTags').value = (p.tags || []).join(', ');
    $('#mSummary').value = p.summary || '';
    $('#mLinks').value = (p.links || []).join(', ');
    $('#mPinned').checked = !!p.pinned;
    $('#mContent').value = p.content || '';
  }else{
    state.memory.editMode = false;
  }
  renderMemoryDetail();
};
window.saveMemoryPage = async () => {
  const pid = memoryTargetProjectId();
  const slug = ($('#mSlug').value || '').trim().toLowerCase();
  const title = ($('#mTitle').value || '').trim();
  if(!slug && !title){ toast('Slug 或标题至少填一项', 'err'); return; }
  const body = {
    slug: slug || title,
    title: title || slug,
    category: ($('#mCategory').value || 'general').trim() || 'general',
    summary: ($('#mSummary').value || '').trim(),
    tags: ($('#mTags').value || '').split(/[,，\s]+/).map(x => x.trim()).filter(Boolean),
    links: ($('#mLinks').value || '').split(/[,，\s]+/).map(x => x.trim()).filter(Boolean),
    pinned: !!$('#mPinned').checked,
    content: ($('#mContent').value || '').trim(),
    append: false
  };
  try{
    const res = await api('/api/projects/' + encodeURIComponent(pid) + '/memory/pages', { method:'POST', body });
    state.memory.selectedSlug = res.page.slug;
    state.memory.selectedPage = res.page;
    state.memory.editMode = false;
    toast('已保存词条 ' + res.page.slug, 'ok');
    await loadProjectMemory();
  }catch(e){ toast('保存词条失败：' + e.message, 'err'); }
};
window.deleteMemoryPage = async () => {
  const p = state.memory.selectedPage;
  if(!p) return;
  if(!confirm(`确认删除词条 ${p.slug}？`)) return;
  const pid = memoryTargetProjectId();
  try{
    await api('/api/projects/' + encodeURIComponent(pid) + '/memory/pages/' + encodeURIComponent(p.slug), { method:'DELETE' });
    toast('已删除词条 ' + p.slug, 'ok');
    state.memory.selectedSlug = null;
    state.memory.selectedPage = null;
    state.memory.editMode = false;
    await loadProjectMemory();
  }catch(e){ toast('删除词条失败：' + e.message, 'err'); }
};
window.runMemoryLint = async () => {
  const pid = memoryTargetProjectId();
  const box = $('#memLintBox');
  try{
    const res = await api('/api/projects/' + encodeURIComponent(pid) + '/memory/lint');
    if(box){
      box.style.display = 'block';
      box.className = 'mem-lint-box ' + (res.healthy ? 'ok' : 'warn');
      box.innerHTML = res.healthy
        ? `✅ Wiki 健康（共 ${res.page_count} 条词条，0 断链，0 缺失摘要${(res.orphan_pages || []).length ? '，孤立词条：' + esc(res.orphan_pages.join(', ')) : ''}）`
        : `⚠ 检出问题：断链 ${(res.broken_links || []).length} 处${(res.broken_links || []).length ? ' (' + esc(res.broken_links.map(x => x.from + '→' + x.to).join(', ')) + ')' : ''}；缺失摘要 ${(res.missing_summary || []).length} 处；孤立词条 ${(res.orphan_pages || []).length} 处`;
    }
    toast(res.healthy ? 'Wiki Lint 健康通过' : 'Wiki Lint 发现待修复项', res.healthy ? 'ok' : 'err');
  }catch(e){ toast('Lint 失败：' + e.message, 'err'); }
};
window.compileProjectMemory = async () => {
  const pid = memoryTargetProjectId();
  const btn = $('#memCompileBtn');
  if(btn){ btn.disabled = true; btn.textContent = '整理中…'; }
  try{
    const res = await api('/api/projects/' + encodeURIComponent(pid) + '/memory/compile', { method:'POST', body:{} });
    toast(`✨ 指挥官已整理 Wiki：更新 ${(res.updated || []).length} 条，归并删除 ${(res.deleted || []).length} 条`, 'ok');
    await loadProjectMemory();
  }catch(e){
    toast('指挥官整理失败：' + e.message, 'err');
  }finally{
    if(btn){ btn.disabled = false; btn.textContent = '✨ 指挥官整理 Wiki'; }
  }
};
let memSearchTimer = null;
window.searchProjectMemory = (val) => {
  clearTimeout(memSearchTimer);
  const q = String(val || '').trim();
  if(!q){ renderMemoryList(); return; }
  memSearchTimer = setTimeout(async () => {
    try{
      const pid = memoryTargetProjectId();
      const res = await api('/api/projects/' + encodeURIComponent(pid) + '/memory/search?q=' + encodeURIComponent(q));
      renderMemoryList(res.results || []);
    }catch(e){}
  }, 150);
};
