// ===== 任务详情 & 验收抽屉 =====
function accKey(t){ return t.id + ':' + (t.current_attempt || 1); }
function closeDrawer(silent){
  state.selectedTaskId = null;
  $('#drawerMask').classList.remove('on');
  $('#drawer').classList.remove('on');
  if(!silent){ renderTasks(); renderDag(); }
}
function renderDrawer(){
  const tid = state.selectedTaskId;
  const t = tid ? getTask(tid) : null;
  if(!t){ closeDrawer(true); return; }

  const ms = document.getElementById('mSummary');
  if(ms) state.manualDraft[tid] = Object.assign(state.manualDraft[tid] || {}, { summary: ms.value });
  const me = document.getElementById('mEvidence');
  if(me) state.manualDraft[tid] = Object.assign(state.manualDraft[tid] || {}, { evidence: me.value });
  const rn = document.getElementById('reviewNotes');
  if(rn) state.reviewNotes[tid] = rn.value;

  const meta = agentMeta(t.assignee);
  const st = STATUS[t.status] || [t.status, 'gray'];
  const atts = t.attempts || [];
  const lastAtt = atts.length ? atts[atts.length - 1] : null;
  const res = lastAtt && lastAtt.result ? lastAtt.result : null;

  // T-20261226-002：自动补救状态（review 已含 remediate_plan_id 或 decision=remediate_triggered → 展示已触发状态条）
  const remReview = (() => {
    for(let i = atts.length - 1; i >= 0; i--){
      const rv = atts[i] && atts[i].review;
      if(rv && (rv.remediate_plan_id || rv.decision === 'remediate_triggered' || rv.decision === 'remediate_pending')) return rv;
    }
    return null;
  })();
  const remPlanId = String((remReview && remReview.remediate_plan_id) || t.remediate_plan_id || '');
  const remPending = !!(remReview && remReview.decision === 'remediate_pending' && !remPlanId);
  const remTriggered = !!remPlanId;
  const remBusy = !!(state.remediateBusy && state.remediateBusy[tid]);
  const canRemediate = ['failed','needs_review','rejected'].includes(t.status);

  $('#dMetaTop').innerHTML = `
    <span style="font-family:'Cascadia Mono',Consolas,monospace;font-size:12px;color:var(--muted);font-weight:600">${esc(t.id)}</span>
    ${taskStatusBadgeHtml(t)}
    <span class="pill ${meta.color}">${esc(meta.full)}</span>
    <span class="pill gray">轮次 R${t.current_attempt || 0}</span>
  `;
  $('#dTitle').textContent = t.title;

  const accMap = state.accChecked[accKey(t)] || {};
  const accList = t.acceptance || [];
  const taskDone = ['done','accepted','skipped'].includes(t.status);
  const accEff = accList.map((a, i) => {
    const ac = autoCheckFor(lastAtt, i, accList);
    if(accMap[i] !== undefined) return !!accMap[i];
    if(ac) return !!ac.ok;
    return taskDone;
  });
  const accPassed = accEff.filter(Boolean).length;
  const accHtml = accList.map((a, i) => {
    const ac = autoCheckFor(lastAtt, i, accList);
    const checked = accEff[i];
    const mark = ac ? autoCheckMark(ac) : (taskDone ? `<span class="auto-mark pass" title="任务已完成验收">✓ 已验收</span>` : autoCheckMark(null));
    return `
    <label class="acc-item ${checked ? 'checked' : ''}">
      <input type="checkbox" ${checked ? 'checked' : ''} onchange="toggleAcc('${esc(t.id)}',${i},this.checked)">
      <span style="flex:1">${esc(accText(a))}</span>
      ${mark}
      <span class="pill gray">${esc(accAuto(a))}</span>
    </label>`;
  }).join('');

  const depsHtml = (t.deps || []).length ? `
    <div class="sec">
      <div class="sec-t">
        <span>前置依赖</span>
        ${(t.status === 'blocked') ? `<button class="btn small danger" onclick="unblockTask('${esc(t.id)}')">解除异常依赖</button>` : ''}
      </div>
      <div class="box">${(t.deps || []).map(d => {
        const dt = getTask(d);
        const ds = dt ? (STATUS[dt.status] || [dt.status, 'gray']) : ['未知', 'gray'];
        return `<div style="display:flex;justify-content:space-between;gap:8px;margin:3px 0"><span>${esc(d)} ${dt ? esc(dt.title) : ''}</span><span class="pill ${ds[1]}">${ds[0]}</span></div>`;
      }).join('')}</div>
    </div>` : '';

  // v4：上游结构化接力信封（head/tail + pinned_tokens + evidence）
  const upDone = (t.deps || []).map(d => {
    const dt = getTask(d);
    if(!dt || !['done','accepted','skipped'].includes(dt.status)) return null;
    const dats = dt.attempts || [];
    let r = null;
    for(let i = dats.length - 1; i >= 0; i--){
      const a = dats[i];
      if(a && a.result && (a.result.summary || (a.result.evidence || []).length)){ r = a.result; break; }
    }
    if(!r) return null;
    const full = String(r.summary || '').replace(/\s+/g, ' ').trim();
    let head = r.head_summary, tail = r.tail_summary, pins = r.pinned_tokens;
    if(head == null){
      head = full.slice(0, 220);
      tail = full.length > 440 ? full.slice(-220) : '';
    }
    if(!Array.isArray(pins)){
      const seen = new Set(); pins = [];
      const re = /[A-Z][A-Z0-9_-]{4,}/g; let m;
      while((m = re.exec(full))){ if(!seen.has(m[0])){ seen.add(m[0]); pins.push(m[0]); } }
    }
    const ev = Array.isArray(r.evidence) ? r.evidence : (r.evidence ? [r.evidence] : []);
    return { id: dt.id, title: dt.title || '', assignee: dt.assignee || '', head: String(head || ''), tail: String(tail || ''), pins, evidence: ev };
  }).filter(Boolean);

  const upstreamHtml = upDone.length ? `
    <div class="sec">
      <div class="sec-t"><span>上游结构化接力信封（零截断）</span><span>${upDone.length} 项已完成依赖</span></div>
      ${upDone.map((u) => {
        const um = agentMeta(u.assignee);
        return `<div class="env-block">
          <div class="env-hd"><span class="up-id">${esc(u.id)}</span><span class="pill ${um.color}">${esc(um.full)}</span><span class="up-title">${esc(u.title)}</span></div>
          <div class="env-row"><span class="env-k">HEAD</span><div class="env-v">${esc(u.head || '（空）')}</div></div>
          ${u.tail ? `<div class="env-row"><span class="env-k">TAIL</span><div class="env-v">${esc(u.tail)}</div></div>` : ''}
          <div class="env-row"><span class="env-k">PINNED</span><div class="env-v env-pins">${u.pins.length ? u.pins.map(p => `<span class="cap-chip">${esc(p)}</span>`).join('') : '<span class="fc-muted">（无）</span>'}</div></div>
          <div class="env-row"><span class="env-k">EVIDENCE</span><div class="env-v">${u.evidence.length ? u.evidence.map(e => `<div class="ev-item" style="margin:2px 0">${esc(typeof e === 'string' ? e : JSON.stringify(e))}</div>`).join('') : '<span class="fc-muted">（无）</span>'}</div></div>
        </div>`;
      }).join('')}
    </div>` : '';

  const locks = t.locks || [];
  const lockHolders = t.lock_holders || [];
  const locksHtml = `
    <div class="sec">
      <div class="sec-t"><span>写入路径锁</span><span>${t.lock_waiting ? '<span class="lock-badge">🔒 等锁中</span>' : '无冲突'}</span></div>
      <div class="box">
        ${locks.length ? locks.map(p => `<div style="margin:3px 0">🔒 <span style="font-family:'Cascadia Mono',Consolas,monospace">${esc(p)}</span></div>`).join('') : '<span style="color:var(--muted)">未声明路径锁（不参与互斥）</span>'}
        ${t.lock_waiting ? `<div style="margin-top:8px;color:var(--amber);font-weight:600">当前冲突占用：${lockHolders.length ? lockHolders.map(h => `<div>${esc(h.task_id)} → <span style="font-family:'Cascadia Mono',Consolas,monospace">${esc(h.path)}</span></div>`).join('') : '未知'}</div>` : ''}
      </div>
    </div>`;

  // v4.2：确定性契约核验（Requires / Ensures）
  const ctrView = taskContractView(t);
  const ctrReview = lastAtt && lastAtt.review ? lastAtt.review : null;
  const ctrChecks = ctrReview && Array.isArray(ctrReview.contract_checks) ? ctrReview.contract_checks : [];
  const ctrReqChecks = ctrChecks.filter(c => c && c.phase === 'requires');
  const ctrEnsChecks = ctrChecks.filter(c => c && c.phase !== 'requires');
  const ctrHas = !!(ctrView.presetId || ctrView.requires.length || ctrView.ensures.length || ctrChecks.length || t.contract_blocked);
  // v4.3：未闭合契约目标（Open Goals）收敛状态（T-20261223-010）
  const ctrOg = taskOpenGoalsView(t);
  let ctrOgHtml = '';
  if(ctrOg.count > 0){
    const rn = ctrOg.lastFailedRound ? `第 R${ctrOg.lastFailedRound.attempt_no} 轮` : '上一轮';
    const ogRows = ctrOg.latestFailed.map(c => contractAssertionRow(c.assertion || {}, c)).join('');
    ctrOgHtml = `<div class="ctr-goal-banner" id="drawerOpenGoals">⚠ 未闭合目标（Open Goals）：<b>${ctrOg.count}</b> 项 · 来自${rn}契约核验未通过 <span class="pill red">待收敛</span>
      <div class="ctr-muted" style="margin-top:3px">执行者需按「逐条读取未闭合失败项 → 局部定点修复 → 增量复跑验证 → 零剩余再交卷」循环收敛；下一轮派发正文会自动携带这些目标。</div>
      ${ogRows}
    </div>`;
  } else if(ctrOg.failedRounds.length){
    ctrOgHtml = `<div class="ctr-goal-banner ok" id="drawerOpenGoals">✓ 未闭合目标（Open Goals）：<b>0</b> 项 <span class="pill green">已收敛</span><span class="ctr-muted"> · 历史 ${ctrOg.failedRounds.length} 轮曾有失败，最近核验已全部通过</span></div>`;
  }
  let ctrInner = '';
  if(t.contract_blocked){
    const rs = Array.isArray(t.contract_block_reasons) ? t.contract_block_reasons : [];
    ctrInner += `<div class="ctr-block-banner">⛔ 契约拦截：requires 派发前门禁未通过，任务被拦截在派发前。${rs.length ? `<ul>${rs.map(r => `<li>${esc(r)}</li>`).join('')}</ul>` : ''}</div>`;
  }
  if(!ctrHas){
    ctrInner += '<div class="ctr-muted">未挂载契约模板（不参与派发前门禁与交卷后硬核验）。</div>';
  } else {
    ctrInner += ctrOgHtml;
    if(ctrView.presetId){
      const pn = ctrView.preset ? (ctrView.preset.name || ctrView.presetId) : ctrView.presetId + '（模板不存在或已删除）';
      ctrInner += `<div style="font-size:11.5px;margin-bottom:6px">挂载模板：<b>${esc(pn)}</b> <code class="ctr-id">${esc(ctrView.presetId)}</code></div>`;
    }
    ctrInner += contractSkillBlockHtml(ctrView.preset ? (ctrView.preset.skill_prompt || '') : '', { id: 'drawerSkillPrompt', title: '本任务生效的 Spec-First 行为规程' });
    if(ctrView.requires.length || ctrReqChecks.length){
      const rows = ctrView.requires.length
        ? ctrView.requires.map((a, i) => {
            let r = ctrReqChecks[i];
            if(!r && t.contract_blocked && Array.isArray(t.contract_block_reasons)){
              const hit = t.contract_block_reasons.find(x => String(x).indexOf('requires[' + i + ']') === 0);
              if(hit) r = { ok: false, type: (a && a.type) || '', detail: String(hit).replace(/^requires\[\d+\]\s*/, '') };
            }
            return contractAssertionRow(a, r);
          })
        : ctrReqChecks.map(c => contractAssertionRow(c.assertion || {}, c));
      ctrInner += `<div class="ctr-grp ctr-req"><div class="ctr-grp-t">Requires · 派发前门禁 <span class="pill amber">${ctrView.requires.length || ctrReqChecks.length} 条</span></div>${rows.join('')}</div>`;
    }
    if(ctrView.ensures.length || ctrEnsChecks.length){
      const okBadge = ctrReview && typeof ctrReview.contract_ok === 'boolean'
        ? ` <span class="pill ${ctrReview.contract_ok ? 'green' : 'red'}">${ctrReview.contract_ok ? '契约核验全部通过' : '契约核验未通过'}</span>` : '';
      const rows = ctrView.ensures.length
        ? ctrView.ensures.map((a, i) => contractAssertionRow(a, ctrEnsChecks[i]))
        : ctrEnsChecks.map(c => contractAssertionRow(c.assertion || {}, c));
      ctrInner += `<div class="ctr-grp ctr-ens"><div class="ctr-grp-t">Ensures · 交卷后硬核验${okBadge} <span class="pill green">${ctrView.ensures.length || ctrEnsChecks.length} 条</span></div>${rows.join('')}</div>`;
      if(ctrReview && Array.isArray(ctrReview.contract_failed_reasons) && ctrReview.contract_failed_reasons.length){
        ctrInner += `<div style="margin-top:5px;font-size:11px;color:var(--red)">失败原因：${ctrReview.contract_failed_reasons.map(esc).join('；')}</div>`;
      }
    } else if(!ctrView.requires.length && ctrChecks.length){
      ctrInner += ctrChecks.map(c => contractAssertionRow(c.assertion || {}, c)).join('');
    }
    if(!ctrView.requires.length && !ctrView.ensures.length && !ctrChecks.length && !t.contract_blocked){
      ctrInner += '<div class="ctr-muted">模板未定义 requires / ensures 断言。</div>';
    }
  }
  const contractHtml = `
    <div class="sec" id="drawerContractSec">
      <div class="sec-t"><span>确定性契约核验（Requires / Ensures）</span><span>${ctrView.presetId ? '模板 ' + esc(ctrView.presetId) : (ctrHas ? '任务级契约' : '未挂载')}${ctrOg.count > 0 ? ' · 未闭合 ' + ctrOg.count : (ctrOg.failedRounds.length ? ' · 已收敛' : '')}</span></div>
      <div class="box" style="white-space:normal">${ctrInner}</div>
    </div>`;

  // v4：节点自愈（真实 POST /api/tasks/{id}/recover）
  const canRecover = ['failed','blocked','queued'].includes(t.status);
  const recoverHtml = canRecover ? `
    <div class="sec">
      <div class="sec-t"><span>节点自愈（recover）</span><span class="pill ${t.status === 'failed' ? 'red' : 'amber'}">${esc((STATUS[t.status] || [t.status])[0])}</span></div>
      <div class="box" style="white-space:normal">
        ${t.reason ? `<div style="color:var(--red);margin-bottom:8px">失败原因：${esc(t.reason)}</div>` : ''}
        <div class="rec-acts">
          ${t.status === 'failed' ? `<button class="btn small primary" onclick="recoverTaskAction('${esc(t.id)}','retry_with_note')">附备注重试</button>` : ''}
          <button class="btn small" onclick="recoverTaskAction('${esc(t.id)}','reassign')">改派执行者</button>
          <button class="btn small danger" onclick="recoverTaskAction('${esc(t.id)}','skip_unblock')">跳过并解锁下游</button>
        </div>
      </div>
    </div>` : '';

  let resultHtml;
  if(lastAtt && res){
    const evs = res.evidence || [];
    resultHtml = `
      <div class="box">
        <div style="margin-bottom:8px"><b>回执摘要（${res.source === 'manual' ? '人工补录' : '桥自动回执'}${res.by ? ' · ' + esc(res.by) : ''}）：</b>${esc(res.summary || '')}</div>
        ${evs.length ? evs.map(e => `<div class="ev-item">${esc(e)}</div>`).join('') : '<div style="color:var(--muted)">暂无结构化证据（自述不算证据）</div>'}
        ${res.raw_reply && res.raw_reply !== res.summary ? `<details class="raw"><summary>查看原始回复全文</summary><pre>${esc(res.raw_reply)}</pre></details>` : ''}
        ${lastAtt.review ? `<div style="margin-top:8px;color:var(--muted);font-size:12px">验收：<b class="${reviewDecisionCls(lastAtt.review)}">${esc(reviewDecisionLabel(lastAtt.review.decision))}</b> · 评审者 <b>${esc(autoVerifierLabel(lastAtt.review) || lastAtt.review.by || '人工')}</b> · ${esc(fmtDateTime(lastAtt.review.at))}${lastAtt.review.notes ? '<br>理由：' + esc(lastAtt.review.notes) : ''}</div>${reviewChecksHtml(lastAtt.review)}` : ''}
      </div>`;
  } else if(lastAtt){
    resultHtml = `<div class="box" style="color:var(--muted)">第 R${lastAtt.attempt_no} 轮已派发（${esc(lastAtt.state || '')}），等待游标后回执…${lastAtt.sent_at ? ' 发送于 ' + esc(fmtDateTime(lastAtt.sent_at)) : ''}</div>`;
  } else {
    resultHtml = `<div class="ui-empty" style="text-align:left"><b>尚未派发，暂无回执记录</b><p>任务进入派发队列并由执行者接收后，回执摘要与结构化证据会自动展示在此处；也可在下方手动补录回执。</p></div>`;
  }

  const histHtml = atts.length ? `
    <div class="sec">
      <div class="sec-t"><span>轮次历史</span><span>只认最新轮次 R${t.current_attempt || 0}</span></div>
      ${atts.slice().reverse().map(a => {
        const rv = a.review;
        const rvCls = reviewDecisionCls(rv);
        const hcks = rv && Array.isArray(rv.contract_checks) ? rv.contract_checks : [];
        const hFailed = hcks.filter(c => c && c.ok === false);
        return `
        <div class="hist-item">
          <b>R${a.attempt_no}</b> · ${esc(a.state || '')} · ${esc(a.dispatch_id || '')}
          ${a.result && a.result.summary ? ' · ' + esc(String(a.result.summary).slice(0, 120)) : ''}
          ${rv ? `<span class="rv ${rvCls}"> · 验收 ${esc(reviewDecisionLabel(rv.decision))} · 评审者 ${esc(autoVerifierLabel(rv) || rv.by || '人工')}${rv.notes ? '（' + esc(rv.notes) + '）' : ''}</span>${reviewChecksHtml(rv)}` : ''}
          ${hcks.length ? `<div class="hist-goals">${hFailed.length
            ? `<span class="pill red">未闭合目标（Open Goals） ${hFailed.length} 项</span> <span class="ctr-muted">· 第 R${a.attempt_no} 轮契约核验未通过 · 待收敛</span>` + hFailed.map(c => contractAssertionRow(c.assertion || {}, c)).join('')
            : `<span class="pill green">未闭合目标（Open Goals） 0 项 · 已收敛</span> <span class="ctr-muted">· 第 R${a.attempt_no} 轮契约核验全部通过</span>`}</div>` : ''}
        </div>`;
      }).join('')}
    </div>` : '';

  const manualAllowed = ['running','dispatching','failed','queued'].includes(t.status);
  const draft = state.manualDraft[tid] || {};
  const manualHtml = manualAllowed ? `
    <div class="manual-box">
      <div style="font-size:12px;font-weight:700;margin-bottom:7px;color:var(--blue)">兜底：人工补录回执并转入「待验收」</div>
      <textarea id="mSummary" rows="2" placeholder="粘贴执行者窗口中的回执摘要…">${esc(draft.summary || '')}</textarea>
      <textarea id="mEvidence" rows="2" placeholder="证据路径或命令输出（每行一条，例如：产物区/报告/out.md）">${esc(draft.evidence || '')}</textarea>
      <button class="btn small primary" onclick="submitManualReceipt('${esc(t.id)}')">提交补录回执</button>
    </div>` : '';

  const reviewHtml = t.status === 'needs_review' ? `
    <input class="review-notes" id="reviewNotes" placeholder="验收备注（可选）" value="${esc(state.reviewNotes[tid] || '')}">` : '';

  // T-20261226-002：自动补救区块（已触发 → 状态条 + 一键跳转草案；未触发且 failed/needs_review/rejected → 生成修复方案按钮）
  const remRound = Number((remReview && remReview.remediate_round) || 0) || 1;
  const remRootCause = String((remReview && remReview.root_cause) || '').trim();
  const remDraftReason = remReview && remReview.remediate_draft_reason ? String(remReview.remediate_draft_reason) : '';
  const remModeText = remDraftReason === 'mode_draft' ? '草案待确认'
    : remDraftReason === 'scheduler_paused' ? '调度暂停 · 已降级草案'
    : remDraftReason === 'preflight_blocked' ? '预检阻断 · 已降级草案'
    : remDraftReason === 'confirm_failed' ? '确认失败 · 已降级草案'
    : (remReview && remReview.auto_dispatched) ? '已自动派发修复任务'
    : (remReview && remReview.remediate_plan_state === 'clarifying') ? '待澄清'
    : (remReview && remReview.remediate_plan_state === 'approved') ? '已确认'
    : '草案待确认';
  const remHtml = remTriggered ? `
    <div class="sec" id="drawerRemediateSec">
      <div class="sec-t"><span>自动补救</span><span class="pill amber">已触发补救</span></div>
      <div class="rem-status-bar" id="remStatusBar">
        <span class="rem-status-badge">⛨ 已触发自动补救 · 第 ${remRound} 轮</span>
        <span class="rem-status-meta">${esc(remPlanId)} · ${esc(remModeText)}</span>
        <button type="button" class="btn small rem-jump-btn" id="remJumpBtn" onclick="locateRemediatePlan('${esc(remPlanId)}')">查看补救草案</button>
        ${remRootCause ? `<div class="rem-status-cause"><b>根因</b>${esc(remRootCause)}</div>` : ''}
      </div>
    </div>` : (canRemediate ? `
    <div class="sec" id="drawerRemediateSec">
      <div class="sec-t"><span>自动补救</span><span class="pill ${remPending ? 'amber' : 'gray'}">${remPending ? '排队重试中' : '可触发'}</span></div>
      <div class="box rem-box">
        <div class="rem-hint">${remPending ? '指挥官繁忙，补救方案生成已进入 5s 退避重试队列，稍后会自动完成。' : '将打包原任务书、失败回执 / 报错、契约与规则检查明细、评审 notes 与上游改动路径，生成自动补救修复方案。'}</div>
        <button type="button" class="btn small rem-trigger-btn" id="drawerRemediateBtn" onclick="triggerTaskRemediate('${esc(t.id)}')" ${(remBusy || remPending) ? 'disabled' : ''} aria-busy="${remBusy ? 'true' : 'false'}">${remBusy ? '生成中…' : (remPending ? '方案生成排队中…' : '生成修复方案')}</button>
      </div>
    </div>` : '');

  $('#drawerBody').innerHTML = `
    <div class="sec">
      <div class="sec-t"><span>任务说明</span><span>${esc(t.created_by || '')}${t.plan_id ? ' · 方案 ' + esc(t.plan_id) : ''}</span></div>
      <div class="box">${esc(t.brief || '（无补充说明）')}</div>
    </div>
    ${depsHtml}
    ${recoverHtml}
    ${remHtml}
    ${upstreamHtml}
    ${locksHtml}
    ${contractHtml}
    <div class="sec">
      <div class="sec-t"><span>验收标准（逐条核对）</span><span>${accPassed}/${accList.length} 已通过</span></div>
      ${accHtml}
      ${reviewHtml}
    </div>
    <div class="sec">
      <div class="sec-t">
        <span>本轮回执与证据（只认最新轮次 R${t.current_attempt || 0}）</span>
        ${lastAtt ? `<span style="font-family:'Cascadia Mono',Consolas,monospace;font-weight:400">${esc(lastAtt.anchor || '')} · ${esc(lastAtt.cursor_before || '')}</span>` : ''}
      </div>
      ${resultHtml}
      ${t.reason ? `<div style="margin-top:7px;font-size:12px;color:var(--red);font-weight:500">失败原因：${esc(t.reason)}</div>` : ''}
      ${manualHtml}
    </div>
    ${histHtml}
  `;

  const isRunningTask = (t.status === 'running' || t.status === 'dispatching');
  const cachedLogs = state.taskLogs[t.id] || [];
  if(isRunningTask || cachedLogs.length){
    const logLinesHtml = cachedLogs.length
      ? cachedLogs.map(x => `<div class="${x.stream === 'stderr' ? 'lg-err' : ''}"><span class="lg-ts">${esc(String(x.ts || '').slice(11, 19))}</span>${esc(x.text || '')}</div>`).join('')
      : '<div style="color:var(--muted-2)">（暂无终端输出，CLI 进程实时写入 stdout/stderr 时将自动流式展示）</div>';
    const logSec = document.createElement('div');
    logSec.className = 'sec';
    logSec.innerHTML = `<div class="sec-t"><span>实时终端流（CLI stdout / stderr）</span><button class="btn small ghost" onclick="loadTaskLogs('${esc(t.id)}')">刷新日志</button></div><div class="cli-log-box" id="drawerLogPre">${logLinesHtml}</div>`;
    $('#drawerBody').appendChild(logSec);
  }

  let foot = '';
  if(t.status === 'needs_review'){
    foot = `
      <button class="btn danger" onclick="reviewTask('${esc(t.id)}','reject')">打回重派 (R${(t.current_attempt || 1) + 1})</button>
      <button class="btn success" onclick="reviewTask('${esc(t.id)}','accept')">验收通过 → 完成</button>`;
  } else if(isRunningTask){
    foot = `
      <button class="btn danger" onclick="abortTask('${esc(t.id)}')">中止并强杀进程树</button>
      <button class="btn" onclick="closeDrawer()">关闭</button>`;
  } else if(t.status === 'failed'){
    foot = `
      <button class="btn ghost" onclick="cancelTask('${esc(t.id)}')">取消任务</button>
      <button class="btn primary" onclick="retryTask('${esc(t.id)}')">重新入队 (R${(t.current_attempt || 0) + 1})</button>`;
  } else if(t.status === 'queued' || t.status === 'blocked'){
    foot = `<button class="btn danger" onclick="cancelTask('${esc(t.id)}')">取消任务</button>`;
  } else {
    foot = `<button class="btn" onclick="closeDrawer()">关闭</button>`;
  }
  $('#drawerFoot').innerHTML = foot;

  $('#drawerMask').classList.add('on');
  $('#drawer').classList.add('on');
}
window.loadTaskLogs = async (tid) => {
  try{
    const res = await api('/api/tasks/' + encodeURIComponent(tid) + '/logs?limit=150');
    state.taskLogs[tid] = (res && Array.isArray(res.logs)) ? res.logs : [];
    if(state.selectedTaskId === tid) renderDrawer();
  }catch(e){}
};
window.abortTask = async (tid) => {
  if(!confirm(`确认中止任务 ${tid} 并强杀其 CLI 进程树？`)) return;
  try{
    await api('/api/tasks/' + encodeURIComponent(tid) + '/abort', { method:'POST', body:{ reason:'用户从抽屉手动中止' } });
    toast(`已中止 ${tid} 并释放路径锁`, 'err');
    await refresh();
  }catch(e){ toast('中止失败：' + e.message, 'err'); }
};
window.openDrawer = (tid) => {
  const t = getTask(tid); if(!t) return;
  state.selectedTaskId = tid;
  renderTasks();
  renderDag();
  renderDrawer();
  loadTaskLogs(tid);
};
window.toggleAcc = (tid, idx, val) => {
  const t = getTask(tid); if(!t) return;
  const key = accKey(t);
  state.accChecked[key] = state.accChecked[key] || {};
  state.accChecked[key][idx] = !!val;
  renderDrawer();
};
window.unblockTask = async (tid) => {
  try{
    const t = await api('/api/tasks/' + encodeURIComponent(tid) + '/unblock', { method:'POST', body:{} });
    toast(`已解除 ${tid} 的异常依赖，当前状态：${(STATUS[t.status] || [t.status])[0]}`);
    await refresh();
  }catch(e){ toast('解除依赖失败：' + e.message); }
};
window.submitManualReceipt = async (tid) => {
  const sum = ((document.getElementById('mSummary') || {}).value || '').trim();
  const evRaw = ((document.getElementById('mEvidence') || {}).value || '').trim();
  const evidence = evRaw.split('\n').map(x => x.trim()).filter(Boolean);
  if(!sum || !evidence.length){ toast('请填写回执摘要与至少一条证据'); return; }
  try{
    await api('/api/tasks/' + encodeURIComponent(tid) + '/manual-receipt', { method:'POST', body:{ summary: sum, evidence }});
    delete state.manualDraft[tid];
    toast(`已人工补录 ${tid} 回执，状态转为「待验收」`);
    await refresh();
  }catch(e){ toast('补录失败：' + e.message); }
};
window.reviewTask = async (tid, decision) => {
  const t = getTask(tid); if(!t) return;
  const key = accKey(t);
  const accMap = state.accChecked[key] || {};
  const atts = t.attempts || [];
  const lastAtt = atts.length ? atts[atts.length - 1] : null;
  const taskDone = ['done','accepted','skipped'].includes(t.status);
  const checks = {};
  (t.acceptance || []).forEach((a, i) => {
    if(accMap[i] !== undefined){ checks[i] = !!accMap[i]; return; }
    const ac = autoCheckFor(lastAtt, i, t.acceptance || []);
    checks[i] = ac ? !!ac.ok : taskDone;
  });
  const notes = ((document.getElementById('reviewNotes') || {}).value || state.reviewNotes[tid] || '').trim();
  try{
    await api('/api/review/' + encodeURIComponent(tid), { method:'POST', body:{ decision, notes, checks }});
    delete state.accChecked[key];
    delete state.reviewNotes[tid];
    if(decision === 'accept') toast(`${tid} 验收通过！已解锁依赖它的下游任务`);
    else toast(`${tid} 已打回重派（第 ${(t.current_attempt || 1) + 1} 轮），旧证据不带入新轮次`);
    closeDrawer();
    await refresh();
  }catch(e){ toast('验收失败：' + e.message); }
};
window.retryTask = async (tid) => {
  try{
    const nt = await api('/api/tasks/' + encodeURIComponent(tid), { method:'PATCH', body:{ action:'retry' }});
    toast(`${tid} 已重新入队（第 ${nt.current_attempt} 轮）`);
    await refresh();
  }catch(e){ toast('重试失败：' + e.message); }
};
window.cancelTask = async (tid) => {
  try{
    await api('/api/tasks/' + encodeURIComponent(tid), { method:'PATCH', body:{ action:'cancel' }});
    toast(`${tid} 已取消`);
    closeDrawer();
    await refresh();
  }catch(e){ toast('取消失败：' + e.message); }
};

// ===== T-20261226-002：抽屉「生成修复方案」一键触发（POST /api/tasks/{id}/remediate，防连击 + 成功后定位草案） =====
window.triggerTaskRemediate = async (tid) => {
  state.remediateBusy = state.remediateBusy || {};
  if(state.remediateBusy[tid]) return;
  state.remediateBusy[tid] = true;
  if(state.selectedTaskId === tid) renderDrawer();
  try{
    const res = await api('/api/tasks/' + encodeURIComponent(tid) + '/remediate', { method:'POST', body:{} });
    const pid = res && res.plan_id ? String(res.plan_id) : '';
    if(pid && res.deduped) toast(`该轮次已触发过补救，已定位到草案 ${pid}`, 'ok');
    else if(pid && res.triggered){
      const extra = res.auto_dispatched ? '，已自动派发修复任务' : '（草案待确认）';
      toast(`⛨ 已生成补救草案 ${pid} · 第 ${res.round || 1} 轮${extra}`, 'ok');
    } else if(res && res.pending) toast('指挥官繁忙，补救方案已进入 5s 退避重试队列', 'ok');
    else if(res && res.reason === 'budget_exhausted') toast('自动补救预算已耗尽，已转人工介入', 'err');
    else toast('已提交自动补救触发请求');
    await refresh();
    if(pid){
      closeDrawer(true);
      if(typeof window.locateRemediatePlan === 'function') await window.locateRemediatePlan(pid);
    }
  }catch(e){
    toast('生成修复方案失败：' + e.message, 'err');
  }finally{
    delete state.remediateBusy[tid];
    if(state.selectedTaskId === tid) renderDrawer();
  }
};

