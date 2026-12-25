// ===== 现代存储与分析栈（SQLite + FTS5 + LTX/Litestream + S3 + DuckDB） =====
(function(){
  let _loadingStorage = false;
  let _loadedAt = 0;

  function fmtBytes(n){
    const v = Number(n || 0);
    if(v < 1024) return v + ' B';
    if(v < 1048576) return (v / 1024).toFixed(1) + ' KB';
    return (v / 1048576).toFixed(2) + ' MB';
  }

  function renderBadges(st){
    const box = $('#stStackBadges'); if(!box) return;
    if(!st){ box.innerHTML = '<div class="ui-empty is-loading" style="grid-column:1/-1"><span class="ui-spin"></span><span>正在加载存储栈状态中…</span></div>'; return; }
    const sq = st.sqlite || {};
    const fts = st.fts5 || {};
    const ltx = st.ltx || {};
    const ls = ltx.litestream || {};
    const s3 = ltx.s3 || {};
    const an = st.analytics || {};
    const pq = an.parquet || {};
    const badges = [
      { k:'SQLite OLTP', v:`v${sq.version || '?'} · ${(sq.journal_mode || 'wal').toUpperCase()}`, sub:`主库 ${fmtBytes(sq.db_size_bytes)} · WAL ${fmtBytes(sq.wal_size_bytes)}`, cls:'green' },
      { k:'FTS5 全文检索', v:fts.available ? `${fts.total_docs || 0} 文档` : '不可用', sub:fts.by_type ? Object.entries(fts.by_type).map(([k,v]) => `${k}:${v}`).join(' · ') : 'BM25 + CJK 2-gram', cls:fts.available ? 'blue' : 'red' },
      { k:'LTX / Litestream', v:`TXID #${ltx.last_txid || 0} · ${ltx.frames_count || 0} 帧`, sub:ls.installed ? `Litestream ${ls.version || ''} (${ls.running ? '运行中 PID ' + ls.pid : '待命'})` : '内置 LTX1 引擎', cls:(ls.running || (ltx.frames_count || 0) > 0) ? 'green' : 'amber' },
      { k:'S3 对象存储', v:s3.enabled ? (s3.configured ? `已接入 · ${s3.bucket}` : '配置不全') : '本地归档模式', sub:s3.enabled ? `${s3.provider || 's3'} · 已同步 ${ltx.s3_synced_frames || 0} 帧` : '可随时填 R2/OSS/COS/MinIO 密钥上云', cls:s3.enabled && s3.configured ? 'green' : 'gray' },
      { k:'DuckDB OLAP', v:an.available ? `v${an.version || '?'}` : '未安装', sub:`Parquet 归档 ${pq.files_count || 0} 个 (${fmtBytes(pq.total_bytes)})`, cls:an.available ? 'purple' : 'red' }
    ];
    box.innerHTML = badges.map(b => `
      <div class="st-badge st-${esc(b.cls)}">
        <div class="st-b-hd"><span>${esc(b.k)}</span><span class="pill ${b.cls}">${esc(b.v)}</span></div>
        <div class="st-b-sub">${esc(b.sub)}</div>
      </div>`).join('');

    const lsBtn = $('#stLitestreamBtn');
    if(lsBtn){
      lsBtn.textContent = ls.running ? '⏹ 停止 Litestream' : '▶ 启动 Litestream';
      lsBtn.disabled = !ls.installed;
      lsBtn.title = ls.installed ? `二进制：${ls.exe}` : '未检测到 litestream 二进制';
    }
    const syncBtn = $('#stSyncS3Btn');
    if(syncBtn) syncBtn.disabled = !(s3.enabled && s3.configured);
  }

  function renderS3Form(st){
    const cfg = (st && st.config) || {};
    const s3 = cfg.s3 || {};
    const setVal = (id, v) => { const el = $(id); if(el && document.activeElement !== el) el.value = v == null ? '' : String(v); };
    const en = $('#stS3Enabled'); if(en) en.checked = !!s3.enabled;
    const fp = $('#stS3PathStyle'); if(fp) fp.checked = s3.force_path_style !== false;
    setVal('#stS3Provider', s3.provider || 's3');
    setVal('#stS3Endpoint', s3.endpoint_url || '');
    setVal('#stS3Bucket', s3.bucket || '');
    setVal('#stS3Region', s3.region || 'auto');
    setVal('#stS3Prefix', s3.prefix || 'multi-agent-workbench');
    setVal('#stS3Ak', s3.access_key_id || '');
    const sk = $('#stS3Sk');
    if(sk && document.activeElement !== sk){
      sk.value = s3.has_secret ? '***' : '';
      sk.placeholder = s3.has_secret ? '已保存密钥（留空或保持 *** 不修改）' : 'Secret Access Key';
    }
  }

  function renderAnalytics(ov){
    const box = $('#stAnalyticsBox'); if(!box) return;
    if(!ov || !ov.available){
      box.innerHTML = `<div class="ctr-muted">${esc((ov && ov.error) || 'DuckDB OLAP 加载中…')}</div>`;
      return;
    }
    const t = ov.totals || {};
    const kpis = [
      ['任务总数', t.tasks_total || 0],
      ['完成率', (t.completion_rate || 0) + '%'],
      ['一次通过率', (t.first_pass_rate || 0) + '%'],
      ['平均耗时', t.avg_duration_s != null ? t.avg_duration_s + 's' : '—'],
      ['P95 耗时', t.p95_duration_s != null ? t.p95_duration_s + 's' : '—'],
      ['锁等待审计', t.lock_wait_events || 0]
    ];
    const agRows = (ov.by_agent || []).map(a => `<tr>
      <td><code>${esc(a.assignee)}</code></td>
      <td>${a.tasks}</td>
      <td>${a.done}</td>
      <td>${a.avg_attempts}</td>
      <td>${a.avg_duration_s != null ? a.avg_duration_s + 's' : '—'}</td>
    </tr>`).join('');
    box.innerHTML = `
      <div class="st-kpis">${kpis.map(([k,v]) => `<div class="st-kpi"><div class="lbl">${esc(k)}</div><div class="val">${esc(v)}</div></div>`).join('')}</div>
      <div class="ctr-muted" style="margin:6px 0">DuckDB v${esc(ov.version || '')} 实时列式聚合 · 耗时 ${esc(ov.elapsed_ms || 0)} ms</div>
      ${agRows ? `<div class="md-tbl-wrap"><table class="data-table"><thead><tr><th>执行者</th><th>任务数</th><th>已完成</th><th>平均轮次</th><th>平均耗时</th></tr></thead><tbody>${agRows}</tbody></table></div>` : ''}`;
  }

  window.renderStorageStack = () => {
    renderBadges(state.storageStatus);
    renderAnalytics(state.analyticsOverview);
    if(!_loadedAt || (Date.now() - _loadedAt > 15000)) window.loadStorageStack(false);
  };

  window.loadStorageStack = async (manual) => {
    if(_loadingStorage) return;
    _loadingStorage = true;
    try{
      const pid = state.activeProject || 'all';
      const [st, ov] = await Promise.all([
        api('/api/storage/status'),
        api('/api/analytics/overview?project_id=' + encodeURIComponent(pid)).catch(() => null)
      ]);
      state.storageStatus = st;
      state.analyticsOverview = ov;
      _loadedAt = Date.now();
      renderBadges(st);
      renderS3Form(st);
      renderAnalytics(ov);
      if(manual) toast('存储栈与 DuckDB 分析数据已刷新', 'ok');
    }catch(e){
      if(manual) toast('加载存储栈状态失败：' + e.message, 'err');
      const box = $('#stStackBadges');
      if(box && !state.storageStatus){
        box.innerHTML = `<div class="ui-empty is-error" style="grid-column:1/-1"><b>存储栈状态加载失败</b><p>原因：${esc(e.message || '网络请求异常')}。请确认 8096 后端在线后点击下方按钮重试（仅发起只读状态查询）。</p><div class="ui-empty-acts"><button class="btn small" onclick="loadStorageStack(true)">重新加载状态</button></div></div>`;
      }
    }finally{
      _loadingStorage = false;
    }
  };

  window.toggleS3ConfigBox = () => {
    const el = $('#stS3Box'); if(!el) return;
    el.style.display = (el.style.display === 'none' || !el.style.display) ? 'block' : 'none';
    if(el.style.display === 'block' && state.storageStatus) renderS3Form(state.storageStatus);
  };

  window.applyS3Preset = (kind) => {
    const map = {
      r2:    { provider:'r2',    endpoint:'https://<account_id>.r2.cloudflarestorage.com', region:'auto', pathStyle:true },
      oss:   { provider:'oss',   endpoint:'https://oss-cn-hangzhou.aliyuncs.com', region:'oss-cn-hangzhou', pathStyle:false },
      cos:   { provider:'cos',   endpoint:'https://cos.ap-guangzhou.myqcloud.com', region:'ap-guangzhou', pathStyle:false },
      minio: { provider:'minio', endpoint:'http://127.0.0.1:9000', region:'us-east-1', pathStyle:true },
      aws:   { provider:'s3',    endpoint:'https://s3.us-east-1.amazonaws.com', region:'us-east-1', pathStyle:true }
    };
    const p = map[kind]; if(!p) return;
    $('#stS3Provider').value = p.provider;
    $('#stS3Endpoint').value = p.endpoint;
    $('#stS3Region').value = p.region;
    $('#stS3PathStyle').checked = p.pathStyle;
    $('#stS3Enabled').checked = true;
    toast('已填入 ' + kind.toUpperCase() + ' 模板，请补全 Bucket 与密钥后测试连接', 'ok');
  };

  function collectS3Payload(){
    return {
      enabled: !!($('#stS3Enabled') && $('#stS3Enabled').checked),
      provider: ($('#stS3Provider').value || 's3').trim(),
      endpoint_url: ($('#stS3Endpoint').value || '').trim(),
      bucket: ($('#stS3Bucket').value || '').trim(),
      region: ($('#stS3Region').value || 'auto').trim(),
      prefix: ($('#stS3Prefix').value || 'multi-agent-workbench').trim(),
      access_key_id: ($('#stS3Ak').value || '').trim(),
      secret_access_key: ($('#stS3Sk').value || '').trim(),
      force_path_style: !!($('#stS3PathStyle') && $('#stS3PathStyle').checked)
    };
  }

  window.saveStorageS3Config = async () => {
    try{
      const res = await api('/api/storage/config', { method:'PUT', body:{ s3: collectS3Payload() } });
      state.storageStatus = res.status || state.storageStatus;
      renderBadges(state.storageStatus);
      renderS3Form(state.storageStatus);
      toast('S3 与 litestream.yml 配置已保存', 'ok');
    }catch(e){ toast('保存 S3 配置失败：' + e.message, 'err'); }
  };

  window.testStorageS3Config = async () => {
    const out = $('#stS3TestMsg');
    if(out) out.textContent = '连接测试中…';
    try{
      const res = await api('/api/storage/s3/test', { method:'POST', body:{ s3: collectS3Payload() } });
      if(out) out.textContent = res.ok ? `✅ 连接成功 (HTTP ${res.status})` : `❌ 失败：${res.error || 'unknown'}`;
      toast(res.ok ? 'S3 桶连接测试成功' : ('S3 测试失败：' + (res.error || '')), res.ok ? 'ok' : 'err');
    }catch(e){
      if(out) out.textContent = '❌ ' + e.message;
      toast('S3 测试失败：' + e.message, 'err');
    }
  };

  window.captureLtxSnapshot = async (forceFull) => {
    try{
      const res = await api('/api/storage/ltx/snapshot', { method:'POST', body:{ force_full: !!forceFull, sync_s3: true } });
      if(res.skipped) toast(`无新增页变更（当前 TXID #${res.txid}）`);
      else {
        const f = res.frame || {};
        toast(`已生成 LTX ${f.kind === 'full' ? '全量' : '增量'}帧 TXID #${f.txid}（${f.changed_pages} 页 · ${fmtBytes(f.size_bytes)}）`, 'ok');
      }
      await window.loadStorageStack(false);
    }catch(e){ toast('采集 LTX 帧失败：' + e.message, 'err'); }
  };

  window.verifyLtxPitr = async () => {
    try{
      const res = await api('/api/storage/ltx/verify-pitr', { method:'POST', body:{} });
      toast(`PITR 回放校验通过：重放 ${res.replayed_frames} 帧至 TXID #${res.target_txid} · integrity=${res.integrity} · ${res.tasks_count} 任务`, 'ok');
    }catch(e){ toast('PITR 校验失败：' + e.message, 'err'); }
  };

  window.syncLtxToS3 = async () => {
    try{
      const res = await api('/api/storage/ltx/sync-s3', { method:'POST', body:{} });
      toast(res.ok ? `S3 同步完成：新上传 ${res.synced} 个 LTX 帧` : ('S3 同步异常：' + (res.error || (res.errors || []).join('; '))), res.ok ? 'ok' : 'err');
      await window.loadStorageStack(false);
    }catch(e){ toast('S3 同步失败：' + e.message, 'err'); }
  };

  window.toggleLitestreamDaemon = async () => {
    const running = !!(state.storageStatus && state.storageStatus.ltx && state.storageStatus.ltx.litestream && state.storageStatus.ltx.litestream.running);
    try{
      const res = await api('/api/storage/litestream', { method:'POST', body:{ enabled: !running } });
      const ls = res.litestream || {};
      toast(ls.running ? `Litestream 后台 WAL→LTX 同步已启动（PID ${ls.pid}）` : 'Litestream 已停止', 'ok');
      await window.loadStorageStack(false);
    }catch(e){ toast('切换 Litestream 失败：' + e.message, 'err'); }
  };

  window.rebuildFtsIndex = async () => {
    try{
      const res = await api('/api/storage/fts/rebuild', { method:'POST', body:{} });
      toast(`FTS5 全文索引重建完成：共 ${res.indexed || 0} 条文档`, 'ok');
      await window.loadStorageStack(false);
    }catch(e){ toast('重建 FTS5 索引失败：' + e.message, 'err'); }
  };

  window.exportParquetArchive = async () => {
    try{
      const res = await api('/api/analytics/parquet', { method:'POST', body:{ sync_s3: true } });
      toast(`DuckDB Parquet 归档完成：${res.partition}（${(res.files || []).length} 表 · ${fmtBytes(res.total_bytes)}${res.s3_synced_count ? ' · S3 已同步 ' + res.s3_synced_count : ''}）`, 'ok');
      await window.loadStorageStack(false);
    }catch(e){ toast('导出 Parquet 失败：' + e.message, 'err'); }
  };

  window.fillDuckSqlPreset = (kind) => {
    const presets = {
      agents: 'SELECT assignee, COUNT(*) AS tasks, SUM(CASE WHEN status IN (\'done\',\'accepted\') THEN 1 ELSE 0 END) AS done, ROUND(AVG(current_attempt), 2) AS avg_rounds FROM tasks GROUP BY assignee ORDER BY tasks DESC',
      daily: 'SELECT created_day, COUNT(*) AS created, SUM(CASE WHEN status IN (\'done\',\'accepted\') THEN 1 ELSE 0 END) AS done FROM tasks WHERE created_day <> \'\' GROUP BY created_day ORDER BY created_day DESC LIMIT 14',
      contracts: 'SELECT COALESCE(NULLIF(contract_preset, \'\'), \'none\') AS preset, COUNT(*) AS tasks FROM tasks GROUP BY preset ORDER BY tasks DESC'
    };
    const inp = $('#duckSqlInput');
    if(inp && presets[kind]){ inp.value = presets[kind]; window.runDuckSqlQuery(); }
  };

  window.runDuckSqlQuery = async () => {
    const inp = $('#duckSqlInput');
    const out = $('#duckSqlResult');
    if(!inp || !out) return;
    const sql = (inp.value || '').trim();
    if(!sql){ toast('请输入只读 SQL（可用表：tasks / attempts / plans / summaries / events）'); return; }
    out.innerHTML = '<div class="ui-empty is-loading"><span class="ui-spin"></span><span>正在 DuckDB 列式引擎中执行只读查询…</span></div>';
    try{
      const res = await api('/api/analytics/query', { method:'POST', body:{ sql, project_id: state.activeProject || 'all', max_rows: 100 } });
      const cols = res.columns || [];
      const rows = res.rows || [];
      if(!cols.length){ out.innerHTML = '<div class="ui-empty"><b>查询已完成（无返回列）</b><p>当前语句未产生结果列，请使用 SELECT 查询 tasks / attempts / plans 等表。</p></div>'; return; }
      const th = cols.map(c => `<th>${esc(c)}</th>`).join('');
      const tb = rows.map(r => `<tr>${r.map(v => `<td>${esc(v == null ? '' : String(v))}</td>`).join('')}</tr>`).join('');
      out.innerHTML = `<div class="ctr-muted" style="margin-bottom:4px">返回 ${res.row_count} 行${res.truncated ? '（已截断）' : ''} · DuckDB ${esc(res.version || '')} · ${res.elapsed_ms} ms</div>
        <div class="md-tbl-wrap"><table class="data-table"><thead><tr>${th}</tr></thead><tbody>${tb || `<tr><td colspan="${cols.length}" class="ctr-muted">无匹配行</td></tr>`}</tbody></table></div>`;
    }catch(e){
      out.innerHTML = `<div class="ui-empty is-error"><b>只读查询未通过</b><p>原因：${esc(e.message)}。分析引擎仅允许 SELECT / WITH 等只读语句，请检查 SQL 语法或表名后重试。</p></div>`;
    }
  };

  // 初始只读预载：先给出明确加载反馈并立即拉取存储状态，冷切入策略页也能直接看到完整面板
  if($('#stStackBadges') && !state.storageStatus){
    renderBadges(null);
    window.loadStorageStack(false);
  }
})();
