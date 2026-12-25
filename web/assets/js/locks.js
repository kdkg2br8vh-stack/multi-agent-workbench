function renderLocksView(){
  const matrixEl = $('#lockMatrix'); const ganttEl = $('#ganttContainer');
  if(!matrixEl || !ganttEl) return;
  const tasks = (state.board && state.board.tasks) || [];
  const activeStatuses = new Set(['running','dispatching']);
  const holders = tasks.filter(t => activeStatuses.has(t.status) && (t.locks || []).length);
  const waiters = tasks.filter(t => t.lock_waiting);
  const rows = [];
  holders.forEach(h => (h.locks || []).forEach(p => {
    if(rows.some(r => r.holder.id === h.id && r.path === p)) return;
    const ws = [];
    waiters.forEach(w => {
      const hh = (w.lock_holders || []).some(x => x && x.task_id === h.id && (!x.path || x.path === p));
      if(hh || (w.locks || []).includes(p)) ws.push(w);
    });
    rows.push({ path: p, holder: h, waiters: ws });
  }));
  waiters.forEach(w => {
    (w.lock_holders || []).forEach(hh => {
      if(!hh || !hh.task_id) return;
      if(rows.some(r => r.holder.id === hh.task_id && (!hh.path || r.path === hh.path))) return;
      const ht = getTask(hh.task_id);
      rows.push({ path: hh.path || (w.locks || []).join(', '), holder: ht || { id: hh.task_id, assignee: '', status: '?' }, waiters: [w] });
    });
  });
  const ms = $('#lockMatrixSummary');
  const histLocksAll = tasks.filter(t => (t.locks || []).length);
  if(ms) ms.textContent = `活跃持有 ${holders.length} · 等锁 ${waiters.length}`;
  if(!rows.length){
    const histLocks = histLocksAll.slice()
      .sort((a, b) => String(b.updated_at || b.created_at || '').localeCompare(String(a.updated_at || a.created_at || '')))
      .slice(0, 12);
    if(ms) ms.textContent = `活跃持有 0 · 等锁 0 · 历史声明 ${histLocksAll.length}`;
    if(!histLocks.length){
      matrixEl.innerHTML = '<div class="ui-empty pf-empty"><b>当前无活跃路径锁占用或等锁冲突</b><p>历史任务也未声明过路径锁；新建或派发带写入路径锁（locks）的任务后，此处会展示规范化锁定路径、持有任务与等锁队列。</p></div>';
    } else {
      matrixEl.innerHTML = `<div class="lock-hist-note">当前无活跃路径锁占用或等锁冲突，以下为最近声明过路径锁的历史任务记录：</div>
      <table class="data-table"><thead><tr><th>任务</th><th>标题</th><th>执行者</th><th>状态</th><th>声明路径锁</th><th>最近更新</th></tr></thead><tbody>${
        histLocks.map(t => {
          const m = agentMeta(t.assignee);
          const s = STATUS[t.status] || [t.status, 'gray'];
          const locks = (t.locks || []).map(p => `<code>${esc(p)}</code>`).join('<br>');
          return `<tr>
            <td><span class="pill ${s[1]}" style="cursor:pointer" onclick="openDrawer('${esc(t.id)}')">${esc(t.id)}</span></td>
            <td>${esc(t.title || '')}</td>
            <td>${esc(m.full)}</td>
            <td>${esc(s[0])}</td>
            <td>${locks}</td>
            <td>${esc(fmtDateTime(t.updated_at || t.created_at))}</td>
          </tr>`;
        }).join('')
      }</tbody></table>`;
    }
  } else {
    matrixEl.innerHTML = `<table class="data-table"><thead><tr><th>规范化锁定路径</th><th>持有任务</th><th>执行者</th><th>等锁队列</th><th>冲突类型</th></tr></thead><tbody>${
      rows.map(r => {
        const h = r.holder;
        const hm = agentMeta(h.assignee);
        const hs = STATUS[h.status] || [h.status, 'gray'];
        const ws = r.waiters.length
          ? r.waiters.map(w => `<span class="pill amber" title="${esc((w.locks || []).join(', '))}">${esc(w.id)}（等待释放）</span>`).join(' ')
          : '<span class="pill gray">无</span>';
        const conflict = r.waiters.some(w => (w.locks || []).includes(r.path)) ? '完全路径相等' : (r.waiters.length ? '路径包含/重叠' : '独占持有中');
        return `<tr>
          <td><code>${esc(r.path)}</code></td>
          <td><span class="pill ${hs[1]}">${esc(h.id)}</span></td>
          <td>${esc(hm.full)}</td>
          <td>${ws}</td>
          <td>${esc(conflict)}</td>
        </tr>`;
      }).join('')
    }</tbody></table>`;
  }

  // 泳道时间线：真实执行段 + 等候虚线段 + 自适应紧凑时间窗 + 空泳道可见 + Now 标尺
  const WIN_LABEL = { '2h': '最近 2 小时', today: '今日', latest: '最近批次' };
  let win = state.lockWindow || 'today';
  if(!WIN_LABEL[win]) win = 'today';
  state.lockWindow = win;
  document.querySelectorAll('#ganttWinTabs .gantt-win-btn').forEach(b => b.classList.toggle('on', b.dataset.win === win));
  const now = Date.now();
  // 过滤掉从未派发即取消的空测试单，避免污染时间线
  const validTasks = tasks.filter(t => !(t.status === 'cancelled' && !(t.attempts && t.attempts.length)));
  const getTaskSpan = (t) => {
    const created = Date.parse(t.created_at) || 0;
    const updated = Date.parse(t.updated_at) || created || now;
    const atts = Array.isArray(t.attempts) ? t.attempts : [];
    let execStart = 0, execEnd = 0;
    if(atts.length){
      const first = atts[0] || {};
      const last = atts[atts.length - 1] || {};
      execStart = Date.parse(first.sent_at || first.started_at || first.dispatched_at || first.created_at || '') || created;
      if(t.status === 'running' || t.status === 'dispatching'){
        execEnd = now;
      } else {
        execEnd = Date.parse((last.result && (last.result.finished_at || last.result.received_at)) || last.finished_at || last.ended_at || '') || updated;
      }
    } else {
      execStart = created;
      execEnd = (t.status === 'running' || t.status === 'dispatching') ? now : updated;
    }
    if(!execStart) execStart = updated || now;
    if(!execEnd || execEnd < execStart) execEnd = execStart + 1000;
    const waitStart = (created && created < execStart - 15000) ? created : execStart;
    return { waitStart, execStart, execEnd };
  };

  let w0 = -Infinity, w1 = Infinity, winTasks = validTasks;
  if(win === '2h'){
    const cut = now - 2 * 3600 * 1000;
    winTasks = validTasks.filter(t => {
      const sp = getTaskSpan(t);
      return sp.execEnd >= cut;
    });
  } else if(win === 'today'){
    const d = new Date(now);
    const dayStart = new Date(d.getFullYear(), d.getMonth(), d.getDate()).getTime();
    winTasks = validTasks.filter(t => {
      const sp = getTaskSpan(t);
      return sp.execEnd >= dayStart && sp.execStart < dayStart + 86400000;
    });
  } else if(win === 'latest'){
    const sorted = validTasks.slice().sort((a, b) => String(b.created_at || '').localeCompare(String(a.created_at || '')));
    const newest = sorted[0];
    if(newest){
      if(newest.plan_id){
        winTasks = validTasks.filter(t => t.plan_id === newest.plan_id);
      } else {
        const d = new Date(Date.parse(newest.created_at) || now);
        const ds = new Date(d.getFullYear(), d.getMonth(), d.getDate()).getTime();
        winTasks = validTasks.filter(t => {
          const sp = getTaskSpan(t);
          return sp.execStart >= ds && sp.execStart < ds + 86400000;
        });
      }
    }
  }
  const gs = $('#ganttSummary');
  if(!winTasks.length){
    ganttEl.innerHTML = `<div class="ui-empty"><b>「${WIN_LABEL[win]}」时间窗口内暂无执行记录</b><p>当前窗口内没有已派发任务的起止跨度，可切换「最近 2h」「今日」或「最近批次」查看其它时间段的执行轨迹。</p></div>`;
    if(gs) gs.textContent = `任务 0 条 · ${WIN_LABEL[win]}`;
    return;
  }
  // 全部窗口均自适应贴合真实执行时间跨度（前后留 4% 余量，彻底消除 24h 死空白）
  let minTs = Infinity, maxTs = -Infinity;
  winTasks.forEach(t => {
    const sp = getTaskSpan(t);
    if(sp.execStart < minTs) minTs = sp.execStart;
    if(sp.execEnd > maxTs) maxTs = sp.execEnd;
  });
  if(!isFinite(minTs)){ minTs = now - 600000; maxTs = now; }
  const rawSpan = Math.max(300000, maxTs - minTs);
  const pad = Math.max(30000, rawSpan * 0.04);
  w0 = minTs - pad;
  w1 = Math.max(maxTs + pad, (win === '2h' || win === 'today') ? Math.min(now + pad, maxTs + rawSpan * 0.15) : maxTs + pad);
  const span = Math.max(1000, w1 - w0);
  if(gs) gs.textContent = `执行 ${winTasks.length} 条 · ${WIN_LABEL[win]} · ${fmtDateTime(new Date(w0).toISOString())} → ${fmtDateTime(new Date(w1).toISOString())}`;
  const fmtDur = (ms) => {
    const sec = Math.max(1, Math.round(ms / 1000));
    if(sec < 60) return `${sec}s`;
    const m = Math.floor(sec / 60), s = sec % 60;
    return m < 60 ? `${m}m${s ? s + 's' : ''}` : `${Math.floor(m / 60)}h${m % 60}m`;
  };
  const clsOf = (st) => {
    if(st === 'done' || st === 'accepted' || st === 'skipped') return 'g-done';
    if(st === 'running' || st === 'dispatching') return 'g-running';
    if(st === 'failed') return 'g-failed';
    if(st === 'needs_review' || st === 'queued' || st === 'blocked' || st === 'rejected') return 'g-wait';
    return 'g-gray';
  };
  const rowsByAgent = new Map();
  agentOrder().forEach(id => rowsByAgent.set(id, []));
  winTasks.forEach(t => {
    const aid = t.assignee || '';
    if(!rowsByAgent.has(aid)) rowsByAgent.set(aid, []);
    rowsByAgent.get(aid).push(t);
  });
  const nowPct = (now >= w0 && now <= w1) ? (((now - w0) / span) * 100) : -1;
  const nowLine = nowPct >= 0 ? `<div class="gantt-now" style="left:${nowPct.toFixed(2)}%" title="当前时间"></div>` : '';
  const LANE_H = 26;
  const ganttHtml = Array.from(rowsByAgent.entries()).map(([aid, list]) => {
    const meta = aid ? agentMeta(aid) : { full: '待分配' };
    if(!list.length){
      if(!aid) return '';
      return `<div class="gantt-row"><div class="gantt-name" title="${esc(meta.full)}">${esc(meta.full)}</div><div class="gantt-track" style="height:28px">${nowLine}<div class="gantt-idle">本窗无执行任务（空闲）</div></div></div>`;
    }
    const items = list.map(t => {
      const sp = getTaskSpan(t);
      const cs = Math.max(w0, sp.execStart), ce = Math.min(w1, sp.execEnd);
      const ws = Math.max(w0, sp.waitStart);
      return { t, ws, s: cs, e: Math.max(ce, cs + 1000), rawDur: sp.execEnd - sp.execStart, waitDur: Math.max(0, sp.execStart - sp.waitStart) };
    }).sort((a, b) => a.s - b.s || String(a.t.id).localeCompare(String(b.t.id)));
    const lanes = [];
    items.forEach(it => {
      let lane = lanes.findIndex(lastEnd => it.s >= lastEnd + span * 0.002);
      const effE = Math.max(it.e, it.s + span * 0.018);
      if(lane < 0){ lane = lanes.length; lanes.push(effE); }
      else lanes[lane] = Math.max(lanes[lane], effE);
      it.lane = lane;
    });
    const laneCount = Math.max(1, lanes.length);
    const trackH = laneCount * LANE_H + 8;
    const bars = items.map(it => {
      const t = it.t;
      const left = Math.max(0, Math.min(100, ((it.s - w0) / span) * 100));
      const right = Math.max(0, Math.min(100, ((it.e - w0) / span) * 100));
      const width = Math.max(1.8, right - left);
      const st = STATUS[t.status] || [t.status, 'gray'];
      const shortId = t.id.replace(/^T-\d{8}-/, '#');
      const durText = fmtDur(it.rawDur);
      const label = width >= 9 ? `${shortId} ${durText} · ${(t.title || '').slice(0, 12)}` : `${shortId} ${durText}`;
      const waitInfo = it.waitDur > 15000 ? ` · 等待 ${fmtDur(it.waitDur)}` : '';
      const title = `${t.id} ${t.title || ''} · ${st[0]} · 执行 ${durText}${waitInfo} · ${fmtDateTime(new Date(it.s).toISOString())} → ${fmtDateTime(new Date(it.e).toISOString())}`;
      let waitSeg = '';
      if(it.waitDur > 15000 && it.ws < it.s){
        const wl = Math.max(0, ((it.ws - w0) / span) * 100);
        const ww = Math.max(0.4, left - wl);
        waitSeg = `<div class="gantt-wait-seg" style="left:${wl.toFixed(2)}%;width:${ww.toFixed(2)}%;top:${it.lane * LANE_H + 11}px"></div>`;
      }
      return `${waitSeg}<div class="gantt-bar ${clsOf(t.status)}" style="left:${left.toFixed(2)}%;width:${Math.min(100 - left, width).toFixed(2)}%;top:${it.lane * LANE_H + 4}px" title="${esc(title)}" onclick="openDrawer('${esc(t.id)}')">${esc(label)}</div>`;
    }).join('');
    return `<div class="gantt-row"><div class="gantt-name" title="${esc(meta.full)}">${esc(meta.full)}</div><div class="gantt-track" style="height:${trackH}px">${nowLine}${bars}</div></div>`;
  }).join('');
  const TICKS = 5;
  let ticksHtml = '';
  for(let i = 0; i < TICKS; i++){
    const frac = i / (TICKS - 1);
    const ts = w0 + span * frac;
    const d = new Date(ts);
    const p = n => String(n).padStart(2, '0');
    const label = (win === 'all' || (w1 - w0) > 20 * 3600 * 1000)
      ? `${p(d.getMonth() + 1)}-${p(d.getDate())} ${p(d.getHours())}:${p(d.getMinutes())}`
      : `${p(d.getHours())}:${p(d.getMinutes())}`;
    const cls = i === 0 ? ' first' : (i === TICKS - 1 ? ' last' : '');
    ticksHtml += `<span class="gantt-tick${cls}" style="left:${(frac * 100).toFixed(2)}%">${esc(label)}</span>`;
  }
  ganttEl.innerHTML = ganttHtml + `<div class="gantt-axis-row"><div></div><div class="gantt-axis-track">${ticksHtml}</div></div>`;
}

// ---------- 策略库：契约验收模板管理（T-20261223-005） ----------
