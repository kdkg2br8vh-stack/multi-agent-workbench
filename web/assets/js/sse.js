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
      // ===== T-20261226-002：自动补救 SSE 实时联动（toast + 看板/草案流刷新由末尾 scheduleRefresh 触发） =====
      if(ev.type === 'remediate.plan.draft' || ev.type === 'remediate.draft_created'){
        const rpid = pl.remediate_plan_id || pl.plan_id || d.plan_id || '';
        toast(`⛨ 自动补救草案已生成：${rpid} · 第 ${pl.remediate_round || pl.round || 1} 轮（待确认派发）`, 'ok');
      }
      if(ev.type === 'remediate.auto_dispatched'){
        const rpid = pl.remediate_plan_id || pl.plan_id || d.plan_id || '';
        const nt = Array.isArray(pl.tasks) ? pl.tasks.length : 0;
        toast(`⛨ 自动补救已自动派发：${rpid} · ${nt} 项修复任务（第 ${pl.remediate_round || pl.round || 1} 轮）`, 'ok');
      }
      if(ev.type === 'remediate.triggered'){
        const rtid = d.task_id || pl.task_id || '';
        const rpid = pl.remediate_plan_id || pl.plan_id || d.plan_id || '';
        toast(`⛨ 已触发自动补救：${rtid} → ${rpid}（第 ${pl.remediate_round || 1} 轮）`);
      }
      if(ev.type === 'remediate.budget_exhausted'){
        const rtid = pl.root_task_id || d.task_id || pl.task_id || '';
        toast(`⛨ 自动补救预算耗尽：根任务 ${rtid} 已用 ${pl.used_rounds == null ? '?' : pl.used_rounds}/${pl.max_remediate_rounds == null ? '?' : pl.max_remediate_rounds} 轮，转人工介入`, 'err');
      }
      if(ev.type === 'remediate.downgraded'){
        const rsMap = { scheduler_paused:'调度已暂停', questions:'方案待澄清', preflight_blocked:'预检阻断', confirm_failed:'确认失败' };
        toast(`⛨ 自动补救 auto 档已降级为草案：${rsMap[pl.reason] || pl.reason || '条件不满足'}`, 'err');
      }
      if(ev.type === 'remediate.failed'){
        toast(`⛨ 自动补救生成失败：${pl.reason || '未知原因'}，已转人工介入`, 'err');
      }
      if(ev.type === 'remediate.busy_backoff' && Number(pl.retry || 1) === 1){
        toast('⛨ 指挥官繁忙，自动补救方案 5s 后自动重试', 'err');
      }
      if(ev.type === 'remediate.settings.changed' && pl.to && pl.to.mode){
        state.remediateSettings = pl.to;
        if(typeof renderRemediatePolicy === 'function') renderRemediatePolicy();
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
