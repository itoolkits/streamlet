package main

const indexHTML = `<!doctype html>
<html lang="zh-CN">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>{{.Title}}</title>
  <style>
    :root {
      color-scheme: light;
      --bg: #eef2f6;
      --surface: #ffffff;
      --surface-2: #f8fafc;
      --ink: #1d2733;
      --muted: #667386;
      --subtle: #8b97a8;
      --line: #d7dee8;
      --line-strong: #c2ccd9;
      --accent: #0f6b7a;
      --accent-strong: #0a5561;
      --accent-soft: #e3f4f6;
      --danger: #b42318;
      --danger-soft: #fff1f0;
      --ok: #137a3a;
      --ok-soft: #eaf8ef;
      --warn: #9a5b00;
      --warn-soft: #fff6df;
      --shadow: 0 18px 48px rgba(24, 39, 56, .10);
      --mono: "SFMono-Regular", "Cascadia Code", "Consolas", monospace;
      --sans: "Avenir Next", "PingFang SC", "Hiragino Sans GB", "Microsoft YaHei", sans-serif;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: var(--sans);
      background:
        linear-gradient(180deg, rgba(232, 239, 247, .95), rgba(246, 248, 251, .92) 280px),
        repeating-linear-gradient(90deg, rgba(15, 107, 122, .05) 0 1px, transparent 1px 80px);
      color: var(--ink);
    }
    button, input, textarea, select { font: inherit; }
    button { min-height: 34px; }
    .shell { min-height: 100vh; display: grid; grid-template-rows: auto 1fr; }
    header {
      padding: 18px 28px 16px;
      background: #14212e;
      color: #f7fbff;
      border-bottom: 1px solid rgba(255, 255, 255, .10);
    }
    .topbar { display: flex; justify-content: space-between; align-items: center; gap: 18px; max-width: 1480px; margin: 0 auto; }
    .brand { display: flex; align-items: center; gap: 12px; min-width: 260px; }
    .mark { width: 34px; height: 34px; border-radius: 8px; display: grid; place-items: center; background: #d7f0f4; color: #12333b; font-weight: 800; letter-spacing: 0; }
    h1 { margin: 0; font-size: 18px; line-height: 24px; letter-spacing: 0; }
    .subtitle { margin-top: 2px; color: #b8c7d8; font-size: 12px; }
    .header-actions { display: flex; align-items: center; gap: 10px; flex-wrap: wrap; justify-content: flex-end; }
    main { max-width: 1480px; width: 100%; margin: 0 auto; padding: 20px 28px 34px; display: grid; gap: 16px; }
    .summary { display: grid; grid-template-columns: repeat(4, minmax(150px, 1fr)); gap: 12px; }
    .stat { background: rgba(255,255,255,.86); border: 1px solid var(--line); border-radius: 8px; padding: 12px 14px; box-shadow: 0 8px 24px rgba(21, 38, 55, .05); }
    .stat .label { color: var(--muted); font-size: 12px; }
    .stat .value { margin-top: 4px; font-size: 24px; line-height: 30px; font-weight: 750; letter-spacing: 0; }
    .layout { display: grid; grid-template-columns: minmax(360px, 430px) minmax(0, 1fr); gap: 16px; align-items: start; }
    .stack { display: grid; gap: 16px; }
    section { background: var(--surface); border: 1px solid var(--line); border-radius: 8px; box-shadow: var(--shadow); overflow: hidden; }
    .bar { min-height: 50px; padding: 12px 14px; border-bottom: 1px solid var(--line); display: flex; align-items: center; justify-content: space-between; gap: 12px; background: linear-gradient(180deg, #fff, #f9fbfd); }
    h2 { font-size: 15px; line-height: 20px; margin: 0; letter-spacing: 0; }
    .hint { color: var(--muted); font-size: 12px; margin-top: 2px; }
    .content { padding: 14px; }
    form { display: grid; gap: 11px; }
    label { display: grid; gap: 5px; color: #435166; font-size: 12px; font-weight: 620; }
    input, textarea, select {
      width: 100%; border: 1px solid var(--line); border-radius: 6px; padding: 8px 9px; background: #fff; color: var(--ink); outline: none;
      transition: border-color .16s ease, box-shadow .16s ease, background .16s ease;
    }
    textarea { min-height: 68px; resize: vertical; font-family: var(--sans); }
    input:focus, textarea:focus, select:focus { border-color: var(--accent); box-shadow: 0 0 0 3px rgba(15, 107, 122, .14); }
    .row { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 10px; }
    .row.three { grid-template-columns: repeat(3, minmax(0, 1fr)); }
    .form-actions { display: flex; align-items: center; justify-content: space-between; gap: 10px; padding-top: 2px; }
    .checkline { display: inline-flex; align-items: center; gap: 7px; color: var(--ink); font-size: 13px; font-weight: 520; }
    .checkline input { width: 15px; height: 15px; }
    .muted { opacity: .58; }
    button {
      border: 1px solid var(--line-strong); background: #fff; color: var(--ink); border-radius: 6px; padding: 7px 10px; cursor: pointer;
      font-size: 13px; line-height: 16px; white-space: nowrap; transition: transform .12s ease, border-color .12s ease, background .12s ease, color .12s ease;
    }
    button:hover { border-color: var(--accent); transform: translateY(-1px); }
    button.primary { background: var(--accent); color: #fff; border-color: var(--accent); }
    button.primary:hover { background: var(--accent-strong); }
    button.ghost { background: transparent; color: #d7e6ef; border-color: rgba(255,255,255,.24); }
    button.danger { color: var(--danger); background: var(--danger-soft); border-color: #f2beb8; }
    button.compact { min-height: 30px; padding: 5px 8px; }
    .actions { display: flex; flex-wrap: wrap; gap: 6px; }
    .status { min-height: 20px; color: var(--muted); font-size: 12px; padding-top: 4px; }
    .status.error { color: var(--danger); }
    .status.ok { color: var(--ok); }
    .table-wrap { overflow: auto; }
    .detail-panel { margin-top: 12px; border: 1px solid var(--line); border-radius: 8px; background: #fbfdff; padding: 12px; }
    .detail-empty { color: var(--muted); font-size: 13px; }
    .detail-head { display: flex; align-items: flex-start; justify-content: space-between; gap: 12px; margin-bottom: 10px; }
    .detail-head h3 { margin: 0 0 3px; font-size: 15px; }
    .detail-stats { display: flex; flex-wrap: wrap; gap: 8px; margin-bottom: 10px; }
    .detail-stats span, .edge-chip { display: inline-flex; align-items: center; border: 1px solid var(--line); border-radius: 999px; padding: 3px 8px; background: #fff; color: var(--muted); font-size: 12px; }
    .edge-list { display: flex; flex-wrap: wrap; gap: 6px; margin-top: 10px; }
    table { width: 100%; border-collapse: collapse; font-size: 13px; min-width: 720px; }
    th, td { text-align: left; padding: 9px 10px; border-bottom: 1px solid var(--line); vertical-align: top; }
    th { color: #425166; font-weight: 720; background: #f7f9fc; position: sticky; top: 0; z-index: 1; }
    tbody tr { transition: background .12s ease; }
    tbody tr:hover { background: #f7fbfc; }
    tr:last-child td { border-bottom: 0; }
    .cell-main { font-weight: 680; color: var(--ink); }
    .cell-sub { color: var(--muted); font-size: 12px; margin-top: 2px; word-break: break-word; }
    .pill { display: inline-flex; align-items: center; border-radius: 999px; padding: 2px 8px; font-size: 12px; border: 1px solid var(--line); color: var(--muted); background: #fff; }
    .pill.ok { color: var(--ok); border-color: #b8e6c8; background: var(--ok-soft); }
    .pill.warn { color: var(--warn); border-color: #f2d7a0; background: var(--warn-soft); }
    .pill.err { color: var(--danger); border-color: #f5c2bd; background: var(--danger-soft); }
    .empty { padding: 24px 12px; color: var(--muted); text-align: center; border: 1px dashed var(--line-strong); border-radius: 8px; background: var(--surface-2); }
    pre { margin: 0; background: #0f1b28; color: #d8e5ef; border-radius: 8px; padding: 14px; overflow: auto; max-height: 460px; font: 12px/1.55 var(--mono); }
    .snapshot-tools { display: flex; align-items: center; gap: 8px; color: var(--muted); font-size: 12px; }
    @media (max-width: 1100px) { .layout { grid-template-columns: 1fr; } .summary { grid-template-columns: repeat(2, minmax(0, 1fr)); } }
    @media (max-width: 720px) { header { padding: 16px; } main { padding: 14px; } .topbar, .header-actions { align-items: flex-start; flex-direction: column; } .summary, .row, .row.three { grid-template-columns: 1fr; } table { min-width: 640px; } }
  </style>
</head>
<body>
<div class="shell">
  <header>
    <div class="topbar">
      <div class="brand">
        <div class="mark">S</div>
        <div>
          <h1>Streamlet Metrics Console</h1>
          <div class="subtitle">Kafka 输入、规则窗口聚合、Doris 输出和运行态观测</div>
        </div>
      </div>
      <div class="header-actions">
        <button class="ghost" id="btn-refresh-all">刷新全部</button>
      </div>
    </div>
  </header>
  <main>
    <div class="summary">
      <div class="stat"><div class="label">集群总数</div><div class="value" id="stat-clusters">0</div></div>
      <div class="stat"><div class="label">启用规则</div><div class="value" id="stat-rules">0</div></div>
      <div class="stat"><div class="label">运行集群</div><div class="value" id="stat-running">0</div></div>
      <div class="stat"><div class="label">节点错误</div><div class="value" id="stat-errors">0</div></div>
    </div>

    <div class="layout">
      <div class="stack">
        <section>
          <div class="bar"><div><h2>集群配置</h2><div class="hint">定义 Kafka 消费入口和 Doris 写入目标</div></div></div>
          <div class="content">
            <form id="cluster-form">
              <input name="id" type="hidden">
              <div class="row"><label>名称<input name="name" required placeholder="生产集群"></label><label>服务名<input name="service" value="metrics"></label></div>
              <label>Kafka brokers<textarea name="kafkaBrokers" placeholder="127.0.0.1:9092"></textarea></label>
              <div class="row"><label>Kafka topics<textarea name="kafkaTopics" placeholder="metric-test-1"></textarea></label><label>Consumer group<input name="kafkaConsumerGroup" placeholder="streamlet-metrics"></label></div>
              <div class="row"><label>Doris FE URL<input name="dorisFEURL" placeholder="http://127.0.0.1:8030"></label><label>Doris database<input name="dorisDatabase" placeholder="ods"></label></div>
              <div class="row"><label>Doris table<input name="dorisTable" placeholder="metric_result"></label><label>Doris columns<input name="dorisColumns" placeholder="可选"></label></div>
              <div class="row"><label>Doris user<input name="dorisUser"></label><label>Doris password<input name="dorisPassword" type="password" placeholder="留空表示保持不变"></label></div>
              <div class="row"><label>批量条数<input name="dorisBatchSize" type="number" min="0" placeholder="默认 500"></label><label>空闲刷写间隔<input name="dorisFlushInterval" placeholder="默认 1s"></label><label>失败重试次数<input name="dorisMaxRetries" type="number" min="0" placeholder="默认 0"></label></div>
              <div class="form-actions"><label class="checkline"><input name="enabled" type="checkbox" checked> 启用集群</label><div class="actions"><button type="button" id="btn-reset-cluster">清空</button><button type="button" class="primary" id="btn-save-cluster">保存集群</button></div></div>
            </form>
            <div class="status" id="cluster-status"></div>
          </div>
        </section>

        <section>
          <div class="bar"><div><h2>规则配置</h2><div class="hint">一条规则可以处理多个 metric，并按 tag 维度分组</div></div></div>
          <div class="content">
            <form id="rule-form">
              <input name="id" type="hidden">
              <div class="row"><label>集群<select name="clusterID"></select></label><label>名称<input name="name" required placeholder="带宽聚合"></label></div>
              <div class="row"><label>Topic<input name="topic" placeholder="metric-test-1"></label><label>Svc<input name="service" placeholder="ip-metric"></label></div>
              <label>Metrics<textarea name="metrics" placeholder="inbps&#10;outbps"></textarea></label>
              <div class="row three"><label>Tag keys<textarea name="tagKeys" placeholder="tag1&#10;tag2"></textarea></label><label>写入模式<select name="writeMode"><option value="aggregate">窗口聚合</option><option value="direct">直接写 Doris</option></select></label><label>聚合<select name="aggregation"><option>sum</option><option>count</option><option>avg</option><option>min</option><option>max</option></select></label></div>
              <div class="row three" id="rule-window-fields"><label>窗口<select name="windowType"><option>tumbling</option><option>sliding</option></select></label><label>大小<input name="windowSize" value="1m"></label><label>滑动<input name="windowSlide" placeholder="30s"></label></div>
              <div class="row"><label>延迟<input name="delay" placeholder="5s"></label><label class="checkline"><input name="enabled" type="checkbox" checked> 启用规则</label></div>
              <div class="form-actions"><span class="hint">保存规则后，运行中的集群会自动重启生效</span><div class="actions"><button type="button" id="btn-reset-rule">清空</button><button type="button" class="primary" id="btn-save-rule">保存规则</button></div></div>
            </form>
            <div class="status" id="rule-status"></div>
          </div>
        </section>
      </div>

      <div class="stack">
        <section>
          <div class="bar"><div><h2>集群列表</h2><div class="hint">启动、停止和编辑集群运行单元</div></div><button id="btn-refresh-clusters">刷新</button></div>
          <div class="content"><div class="table-wrap"><table><thead><tr><th>集群</th><th>Kafka</th><th>Doris</th><th>状态</th><th>操作</th></tr></thead><tbody id="clusters"></tbody></table></div></div>
        </section>

        <section>
          <div class="bar"><div><h2>规则列表</h2><div class="hint">查看每条规则的匹配条件和窗口配置</div></div><button id="btn-refresh-rules">刷新</button></div>
          <div class="content"><div class="table-wrap"><table><thead><tr><th>规则</th><th>匹配</th><th>窗口</th><th>状态</th><th>操作</th></tr></thead><tbody id="rules"></tbody></table></div></div>
        </section>

        <section>
          <div class="bar"><div><h2>运行态</h2><div class="hint">来自 Streamlet Runtime Snapshot 的节点统计</div></div><button id="btn-refresh-runtime">刷新</button></div>
          <div class="content"><div class="table-wrap"><table><thead><tr><th>集群</th><th>运行</th><th>节点</th><th>In</th><th>Out</th><th>Errors</th><th>操作</th></tr></thead><tbody id="runtime"></tbody></table></div><div class="detail-panel" id="runtime-detail"><div class="detail-empty">选择一个运行中的集群查看节点详情</div></div></div>
        </section>
      </div>
    </div>

    <section>
      <div class="bar"><div><h2>算子快照</h2><div class="hint">选择运行态中的集群查看完整 JSON</div></div><div class="snapshot-tools" id="snapshot-title">未选择</div></div>
      <div class="content"><pre id="snapshot">{}</pre></div>
    </section>
  </main>
</div>
<script>
const $ = id => document.getElementById(id);
let clusters = [];
let rules = [];
let runtimeRows = [];
function lines(v) { return String(v || '').split(/[\n,]/).map(s => s.trim()).filter(Boolean); }
function textLines(v) { return (v || []).join('\n'); }
// number keeps an empty tuning field out of the payload as 0, which the API reads
// as "use the connector default".
function number(v) { const n = parseInt(String(v || '').trim(), 10); return Number.isFinite(n) && n > 0 ? n : 0; }
// The token lives in sessionStorage only: it dies with the tab and never lands in
// a URL or a cookie, so no cross-site request can silently carry it.
function authToken() { return sessionStorage.getItem('streamlet-token') || ''; }
async function api(path, options = {}) {
  const headers = {'content-type':'application/json', ...(options.headers || {})};
  const token = authToken();
  if (token) headers['authorization'] = 'Bearer ' + token;
  const res = await fetch(path, {...options, headers});
  if (res.status === 401) {
    sessionStorage.removeItem('streamlet-token');
    const entered = window.prompt('需要访问令牌 (token)');
    if (entered && entered.trim()) {
      sessionStorage.setItem('streamlet-token', entered.trim());
      return api(path, options);
    }
    throw new Error('未授权：缺少访问令牌');
  }
  const body = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(body.error || res.statusText);
  return body;
}
async function loadAll() { await Promise.all([loadClusters(), loadRules(), loadRuntime()]); updateSummary(); }
function setStatus(id, message, kind) { const el = $(id); el.textContent = message || ''; el.className = 'status ' + (kind || ''); }
function updateSummary() {
  $('stat-clusters').textContent = clusters.length;
  $('stat-rules').textContent = rules.filter(r => r.enabled).length;
  $('stat-running').textContent = runtimeRows.filter(r => r.running).length;
  $('stat-errors').textContent = runtimeRows.reduce((n, r) => n + (r.errors || 0), 0);
}
async function loadClusters() {
  clusters = await api('/api/clusters');
  $('clusters').innerHTML = clusters.length ? clusters.map(c => '<tr><td><div class="cell-main">'+esc(c.name)+'</div><div class="cell-sub">'+esc(c.id)+'</div></td><td><div>'+esc((c.kafkaTopics||[]).join(', '))+'</div><div class="cell-sub">'+esc((c.kafkaBrokers||[]).join(', '))+'</div></td><td><div>'+esc((c.dorisDatabase||'')+'.'+(c.dorisTable||''))+'</div><div class="cell-sub">'+esc(c.dorisFEURL||'')+'</div></td><td>'+pill(c.enabled,'启用','停用')+'</td><td class="actions">'+btn('cluster-edit', c.id, '编辑')+btn('cluster-start', c.id, '启动')+btn('cluster-stop', c.id, '停止')+btn('cluster-delete', c.id, '删除', 'danger')+'</td></tr>').join('') : '<tr><td colspan="5"><div class="empty">还没有集群，先在左侧保存一个集群配置</div></td></tr>';
  $('rule-form').clusterID.innerHTML = clusters.map(c => '<option value="'+esc(c.id)+'">'+esc(c.name)+'</option>').join('');
  updateSummary();
}
async function loadRules() {
  rules = await api('/api/rules');
  $('rules').innerHTML = rules.length ? rules.map(r => '<tr><td><div class="cell-main">'+esc(r.name)+'</div><div class="cell-sub">'+esc(r.id)+'</div></td><td><div>'+esc([r.topic,r.service].filter(Boolean).join(' / ') || '全部')+'</div><div class="cell-sub">'+esc((r.metrics||[r.metric]).filter(Boolean).join(', '))+'</div></td><td><div>'+esc((r.writeMode || 'aggregate') === 'direct' ? '直接写 Doris' : ((r.windowType || 'tumbling')+' '+(r.windowSize || '1m')))+'</div><div class="cell-sub">'+esc((r.writeMode || 'aggregate') === 'direct' ? ('按 '+((r.tagKeys||[]).join(', ') || '全部 tag')+' 映射宽表') : ((r.aggregation || 'sum')+' by '+((r.tagKeys||[]).join(', ') || 'default')))+'</div></td><td>'+pill(r.enabled,'启用','停用')+'</td><td class="actions">'+btn('rule-edit', r.id, '编辑')+btn('rule-delete', r.id, '删除', 'danger')+'</td></tr>').join('') : '<tr><td colspan="5"><div class="empty">还没有规则，先在左侧保存一条指标处理规则</div></td></tr>';
  updateSummary();
}
async function loadRuntime() {
  runtimeRows = await api('/api/runtime');
  $('runtime').innerHTML = runtimeRows.length ? runtimeRows.map(r => '<tr><td><div class="cell-main">'+esc(r.name)+'</div><div class="cell-sub">'+esc(r.clusterID)+'</div></td><td>'+pill(r.running,'运行中','已停止')+'</td><td>'+esc(r.nodes)+'</td><td>'+esc(r.in)+'</td><td>'+esc(r.out)+'</td><td>'+errorPill(r.errors)+'</td><td class="actions">'+btn('runtime-detail', r.clusterID, '详情')+btn('runtime-snapshot', r.clusterID, '快照')+'</td></tr>').join('') : '<tr><td colspan="7"><div class="empty">暂无运行态数据，启动集群后这里会显示节点统计</div></td></tr>';
  updateSummary();
}
async function runtimeDetail(id) {
  const detail = await api('/api/clusters/'+encodeURIComponent(id)+'/runtime/detail');
  const totals = detail.totals || {};
  const nodes = detail.nodes || [];
  const edges = detail.edges || [];
  const nodeRows = nodes.length ? nodes.map(n => '<tr><td><div class="cell-main">'+esc(n.name)+'</div><div class="cell-sub">'+esc(n.kind)+' / '+esc(n.state||'unknown')+'</div></td><td>'+esc(n.parallelism)+'</td><td>'+esc(n.queueDepth)+'/'+esc(n.queueSize)+'</td><td>'+esc(n.in)+'</td><td>'+esc(n.out)+'</td><td>'+errorPill(n.errors)+'</td><td>'+esc(n.lastError||'-')+'</td></tr>').join('') : '<tr><td colspan="7"><div class="empty">当前集群还没有运行节点</div></td></tr>';
  const edgeRows = edges.length ? edges.map(e => '<span class="edge-chip">'+esc(e.from)+' -> '+esc(e.to)+' · '+esc(e.mode)+(e.hashKey?' · '+esc(e.hashKey):'')+'</span>').join('') : '<span class="muted">暂无连线</span>';
  $('runtime-detail').innerHTML = '<div class="detail-head"><div><h3>'+esc(detail.name||detail.clusterID)+'</h3><div class="hint">'+esc(detail.jobName||'未启动')+'</div></div><div>'+pill(detail.running,'运行中','已停止')+'</div></div><div class="detail-stats"><span>节点 '+esc(totals.nodes||0)+'</span><span>积压 '+esc(totals.queueDepth||0)+'</span><span>In '+esc(totals.in||0)+'</span><span>Out '+esc(totals.out||0)+'</span><span>Errors '+esc(totals.errors||0)+'</span></div><div class="table-wrap"><table><thead><tr><th>节点</th><th>并行度</th><th>队列</th><th>In</th><th>Out</th><th>Errors</th><th>最后错误</th></tr></thead><tbody>'+nodeRows+'</tbody></table></div><div class="edge-list">'+edgeRows+'</div>';
}
async function saveCluster() {
  const f = $('cluster-form');
  const body = {id:f.id.value, name:f.name.value, service:f.service.value, kafkaBrokers:lines(f.kafkaBrokers.value), kafkaTopics:lines(f.kafkaTopics.value), kafkaConsumerGroup:f.kafkaConsumerGroup.value, dorisFEURL:f.dorisFEURL.value, dorisDatabase:f.dorisDatabase.value, dorisTable:f.dorisTable.value, dorisUser:f.dorisUser.value, dorisFormat:'json', dorisColumns:f.dorisColumns.value, dorisBatchSize:number(f.dorisBatchSize.value), dorisFlushInterval:f.dorisFlushInterval.value.trim(), dorisMaxRetries:number(f.dorisMaxRetries.value), enabled:f.enabled.checked};
  // The API never returns the stored password, so only send it when the user
  // actually typed one; an omitted field means "keep the current password".
  if (f.dorisPassword.value) body.dorisPassword = f.dorisPassword.value;
  try { const saved = await api('/api/clusters'+(body.id?'/'+encodeURIComponent(body.id):''), {method:body.id?'PUT':'POST', body:JSON.stringify(body)}); resetClusterForm(); reportSaved('cluster-status','集群已保存', saved); await loadAll(); } catch(e) { setStatus('cluster-status', e.message, 'error'); }
}
function editCluster(id) { const c = clusters.find(x => x.id === id); if (!c) return; const f = $('cluster-form'); f.id.value=c.id; f.name.value=c.name||''; f.service.value=c.service||''; f.kafkaBrokers.value=textLines(c.kafkaBrokers); f.kafkaTopics.value=textLines(c.kafkaTopics); f.kafkaConsumerGroup.value=c.kafkaConsumerGroup||''; f.dorisFEURL.value=c.dorisFEURL||''; f.dorisDatabase.value=c.dorisDatabase||''; f.dorisTable.value=c.dorisTable||''; f.dorisUser.value=c.dorisUser||''; f.dorisPassword.value=''; f.dorisPassword.placeholder = c.dorisPasswordSet ? '已设置，留空保持不变' : '未设置'; f.dorisColumns.value=c.dorisColumns||''; f.dorisBatchSize.value=c.dorisBatchSize||''; f.dorisFlushInterval.value=c.dorisFlushInterval||''; f.dorisMaxRetries.value=c.dorisMaxRetries||''; f.enabled.checked=!!c.enabled; setStatus('cluster-status','正在编辑 '+c.name,''); window.scrollTo({top: 0, behavior: 'smooth'}); }
function resetClusterForm() { const f = $('cluster-form'); f.reset(); f.id.value=''; f.service.value='metrics'; f.enabled.checked=true; setStatus('cluster-status','',''); }
async function deleteCluster(id) { await api('/api/clusters/'+encodeURIComponent(id), {method:'DELETE'}); await loadAll(); }
async function clusterAction(id, action) { await api('/api/clusters/'+encodeURIComponent(id)+'/'+action, {method:'POST'}); await loadRuntime(); }
async function saveRule() {
  const f = $('rule-form');
  const body = {id:f.id.value, clusterID:f.clusterID.value, name:f.name.value, topic:f.topic.value, service:f.service.value, metrics:lines(f.metrics.value), tagKeys:lines(f.tagKeys.value), writeMode:f.writeMode.value, aggregation:f.aggregation.value, windowType:f.windowType.value, windowSize:f.windowSize.value, windowSlide:f.windowSlide.value, delay:f.delay.value, enabled:f.enabled.checked};
  try { const saved = await api('/api/rules'+(body.id?'/'+encodeURIComponent(body.id):''), {method:body.id?'PUT':'POST', body:JSON.stringify(body)}); resetRuleForm(); reportSaved('rule-status','规则已保存', saved); await loadAll(); } catch(e) { setStatus('rule-status', e.message, 'error'); }
}
// reportSaved distinguishes "stored and applied" from "stored but the running
// pipeline still uses the old config": the API reports the second as restartError,
// and hiding it would leave the operator believing the change took effect.
function reportSaved(target, message, saved) {
  const restartError = saved && saved.restartError;
  if (restartError) { setStatus(target, message + '，但运行中的集群未重启：' + restartError, 'error'); return; }
  setStatus(target, message, 'ok');
}
function editRule(id) { const r = rules.find(x => x.id === id); if (!r) return; const f = $('rule-form'); f.id.value=r.id; f.clusterID.value=r.clusterID; f.name.value=r.name||''; f.topic.value=r.topic||''; f.service.value=r.service||''; f.metrics.value=textLines(r.metrics || (r.metric ? [r.metric] : [])); f.tagKeys.value=textLines(r.tagKeys); f.writeMode.value=r.writeMode||'aggregate'; f.aggregation.value=r.aggregation||'sum'; f.windowType.value=r.windowType||'tumbling'; f.windowSize.value=r.windowSize||'1m'; f.windowSlide.value=r.windowSlide||''; f.delay.value=r.delay||''; f.enabled.checked=!!r.enabled; toggleRuleMode(); setStatus('rule-status','正在编辑 '+r.name,''); window.scrollTo({top: 0, behavior: 'smooth'}); }
function resetRuleForm() { const f = $('rule-form'); f.reset(); f.id.value=''; f.writeMode.value='aggregate'; f.windowSize.value='1m'; f.enabled.checked=true; toggleRuleMode(); setStatus('rule-status','',''); }
function toggleRuleMode() { const f = $('rule-form'); const direct = f.writeMode.value === 'direct'; const group = $('rule-window-fields'); if (group) group.classList.toggle('muted', direct); [f.aggregation, f.windowType, f.windowSize, f.windowSlide, f.delay].forEach(el => { if (el) el.disabled = direct; }); }
async function deleteRule(id) { const res = await api('/api/rules/'+encodeURIComponent(id), {method:'DELETE'}); reportSaved('rule-status','规则已删除', res); await loadAll(); }
async function snapshot(id) { try { const data = await api('/api/clusters/'+encodeURIComponent(id)+'/runtime'); $('snapshot').textContent = JSON.stringify(data, null, 2); $('snapshot-title').textContent = id; } catch(e) { $('snapshot').textContent = e.message; $('snapshot-title').textContent = '加载失败'; } }
function pill(ok, yes, no) { return '<span class="pill '+(ok?'ok':'warn')+'">'+(ok?yes:no)+'</span>'; }
function errorPill(value) { return '<span class="pill '+(value ? 'err' : 'ok')+'">'+esc(value)+'</span>'; }
function esc(v) { return String(v ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c])); }
// btn renders a row action as data attributes only. Nothing user-controlled ever
// reaches an event-handler attribute, so a crafted id cannot become script.
function btn(action, id, label, extra) { return '<button class="compact'+(extra?' '+extra:'')+'" data-action="'+esc(action)+'" data-id="'+esc(id)+'">'+esc(label)+'</button>'; }
const rowActions = {
  'cluster-edit': id => editCluster(id),
  'cluster-start': id => clusterAction(id, 'start'),
  'cluster-stop': id => clusterAction(id, 'stop'),
  'cluster-delete': id => deleteCluster(id),
  'rule-edit': id => editRule(id),
  'rule-delete': id => deleteRule(id),
  'runtime-detail': id => runtimeDetail(id),
  'runtime-snapshot': id => snapshot(id),
};
// One delegated listener replaces every inline onclick: the action name is
// looked up in a fixed table, so only these eight operations are reachable.
document.addEventListener('click', event => {
  const target = event.target.closest('button[data-action]');
  if (!target) return;
  const handler = rowActions[target.dataset.action];
  if (!handler) return;
  event.preventDefault();
  Promise.resolve(handler(target.dataset.id)).catch(e => setStatus('cluster-status', e.message, 'error'));
});
$('btn-refresh-all').addEventListener('click', () => loadAll());
$('btn-refresh-clusters').addEventListener('click', () => loadClusters());
$('btn-refresh-rules').addEventListener('click', () => loadRules());
$('btn-refresh-runtime').addEventListener('click', () => loadRuntime());
$('btn-reset-cluster').addEventListener('click', resetClusterForm);
$('btn-save-cluster').addEventListener('click', saveCluster);
$('btn-reset-rule').addEventListener('click', resetRuleForm);
$('btn-save-rule').addEventListener('click', saveRule);
$('rule-form').writeMode.addEventListener('change', toggleRuleMode);
loadAll();
toggleRuleMode();
setInterval(loadRuntime, 5000);
</script>
</body>
</html>`
