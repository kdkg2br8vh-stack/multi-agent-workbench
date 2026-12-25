// ===== SSE =====
let es = null;
function connectSSE(){
  if(es){ try{ es.close(); }catch(e){} }
  try{ es = new EventSource(API_BASE + '/api/events'); }
  catch(e){ return; }
  es.onopen = () => { state.sseOpen = true; renderTop(); };
  es.onerror = () => { state.sseOpen = false; renderTop(); };
  const onEv = (ev) => {
    state.sseLast = ev.type || 'message';
    try{
      const d = JSON.parse(ev.data || '{}');
      const pl = d.payload || {};
      const liveTid = d.task_id || pl.task_id || pl.id || '';
      if(liveTid && typeof handleLiveSseHint === 'function') handleLiveSseHint(ev.type, liveTid, pl);
      if(ev.type === 'plan.plain_reply' && pl.reply) pushBot(pl.reply, '最高指挥官');
      if(ev.type === 'plan.summarized') toast(`✦ 新结项战报已生成：${pl.title || pl.scope_id || ''}`, 'ok');
      if(ev.type === 'summary.pushed') toast(pl.ok ? `✦ 结项战报已自动推送（${pl.mode || ''}）` : `结项推送失败（${pl.mode || ''}）`, pl.ok ? 'ok' : 'err');
      if(ev.type === 'task.log'){
        const ltid = d.task_id || pl.task_id || '';
        if(ltid){
          const buf = state.taskLogs[ltid] || (state.taskLogs[ltid] = []);
          buf.push({ ts: pl.ts || '', stream: pl.stream || 'stdout', text: pl.line || '' });
          if(buf.length > 200) buf.splice(0, buf.length - 200);
          if(state.selectedTaskId === ltid){
            const pre = $('#drawerLogPre');
            if(pre){
              const row = document.createElement('div');
              if(pl.stream === 'stderr') row.className = 'lg-err';
              row.innerHTML = `<span class="lg-ts">${esc(String(pl.ts || '').slice(11, 19))}</span>${esc(pl.line || '')}`;
              pre.appendChild(row);
              pre.scrollTop = pre.scrollHeight;
            }
          }
        }
        return;
      }
      if(ev.type === 'scheduler.state.changed'){
        if(pl.paused != null || pl.to != null){
          const p = !!(pl.paused != null ? pl.paused : pl.to);
          state.schedulerPaused = p;
          renderSchedulerBtn();
          toast(p ? '⏸ 调度已暂停：queued 任务不再派发（在途任务照常轮询与验收）' : '▶ 调度已恢复：queued 任务将自动派发', p ? 'err' : 'ok');
        }
        if(pl.max_concurrent_running != null){
          state.maxConcurrent = Number(pl.max_concurrent_running);
          renderMaxConcurrent();
        }
      }
      if(ev.type === 'task.routed'){
        const cap = pl.capability ? ('@' + pl.capability + ' 能力池') : '能力池';
        toast(`能力池路由：${d.task_id || pl.task_id || ''} 经 ${cap} → ${pl.resolved_assignee || pl.assignee || ''}`);
      }
      if(ev.type === 'task.recovered'){
        const act = pl.action || '';
        const rtid = d.task_id || pl.task_id || '';
        toast(`节点自愈：${rtid} ${act} ${pl.from_status || ''} → ${pl.to_status || ''}`, 'ok');
        if(act === 'skip_unblock' || pl.to_status === 'queued') triggerUnlockPulse(rtid);
      }
      if(ev.type === 'task.unblocked'){
        triggerUnlockPulse(d.task_id || pl.task_id || pl.id);
      }
      if(ev.type === 'task.contract_blocked'){
        const btid = d.task_id || pl.task_id || '';
        const rs = (pl.reasons || []).slice(0, 2).join('; ');
        toast(`⛔ 契约拦截：${btid} 未通过 requires 门禁${rs ? ' · ' + rs : ''}`, 'err');
      }
      if((ev.type === 'memory.updated' || ev.type === 'memory.compiled') && state.activeView === 'memory'){
        loadProjectMemory();
      }
    }catch(e){}
    scheduleRefresh(120);
  };
  SSE_KINDS.forEach(k => es.addEventListener(k, onEv));
  es.onmessage = onEv;
}
setInterval(() => { if(!state.sseOpen) refresh(); }, 5000);

$('#dockSendBtn').onclick = () => quickDockSend();
$('#dockInput').addEventListener('keydown', e => { if(e.key === 'Enter'){ e.preventDefault(); quickDockSend(); } });
$('#dockMode').addEventListener('change', renderDockContract);
$('#contractModalBg').addEventListener('click', e => { if(e.target.id === 'contractModalBg') window.closeContractModal(); });
$('#projectModalBg').addEventListener('click', e => { if(e.target.id === 'projectModalBg') window.closeProjectModal(); });

// ---------- 多项目与工作区隔离 ----------
