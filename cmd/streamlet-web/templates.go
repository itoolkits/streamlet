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
      --panel: #ffffff;
      --panel-2: #f7f9fc;
      --ink: #17212f;
      --muted: #667085;
      --line: #d8e0ea;
      --line-strong: #b8c4d3;
      --accent: #0b6b78;
      --accent-strong: #074f59;
      --accent-soft: #e5f4f6;
      --danger: #b42318;
      --danger-soft: #fff1f0;
      --ok: #137a3a;
      --ok-soft: #eaf8ef;
      --warn: #9a5b00;
      --warn-soft: #fff6df;
      --shadow: 0 20px 60px rgba(20, 33, 49, 0.14);
      --radius: 8px;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      min-height: 100vh;
      background: linear-gradient(180deg, #f4f7fa 0%, var(--bg) 100%);
      color: var(--ink);
      font-family: "Avenir Next", "PingFang SC", "Hiragino Sans GB", "Microsoft YaHei", sans-serif;
      letter-spacing: 0;
    }
    button, input, textarea, select { font: inherit; letter-spacing: 0; }
    button { cursor: pointer; }
    .app-shell { min-height: 100vh; display: grid; grid-template-columns: 244px minmax(0, 1fr); }
    .sidebar {
      background: #17212f;
      color: #edf3f8;
      padding: 20px 16px;
      display: flex;
      flex-direction: column;
      gap: 20px;
      border-right: 1px solid rgba(255,255,255,0.08);
    }
    .brand { display: grid; gap: 4px; padding: 4px 4px 12px; border-bottom: 1px solid rgba(255,255,255,0.12); }
    .brand-title { font-size: 18px; font-weight: 800; }
    .brand-sub { color: #9fb0c3; font-size: 12px; }
    .nav { display: grid; gap: 6px; }
    .nav button {
      width: 100%;
      min-height: 40px;
      border: 1px solid transparent;
      border-radius: 7px;
      color: #dce6ef;
      background: transparent;
      text-align: left;
      padding: 9px 10px;
      display: flex;
      align-items: center;
      justify-content: space-between;
    }
    .nav button:hover { background: rgba(255,255,255,0.07); }
    .nav button.active { background: #edf8fa; color: #0c3740; border-color: #b9e4ea; }
    .nav-count { color: inherit; opacity: .72; font-size: 12px; }
    .side-note { margin-top: auto; color: #9fb0c3; font-size: 12px; line-height: 1.5; }
    main { min-width: 0; padding: 20px; display: grid; gap: 16px; align-content: start; }
    .topbar {
      min-height: 64px;
      background: rgba(255,255,255,0.86);
      border: 1px solid var(--line);
      border-radius: var(--radius);
      padding: 12px 14px;
      display: flex;
      gap: 12px;
      align-items: center;
      justify-content: space-between;
      box-shadow: 0 8px 24px rgba(20,33,49,0.06);
    }
    .title-block { min-width: 0; }
    h1, h2, h3 { margin: 0; }
    h1 { font-size: 20px; line-height: 1.2; }
    h2 { font-size: 17px; }
    h3 { font-size: 15px; }
    .hint { color: var(--muted); font-size: 12px; margin-top: 4px; }
    .toolbar { display: flex; gap: 8px; align-items: center; flex-wrap: wrap; }
    .btn {
      min-height: 34px;
      border: 1px solid var(--line-strong);
      border-radius: 7px;
      background: #fff;
      color: var(--ink);
      padding: 7px 10px;
      font-weight: 650;
      white-space: nowrap;
    }
    .btn:hover { border-color: var(--accent); color: var(--accent-strong); }
    .btn:disabled { cursor: not-allowed; opacity: .55; }
    .btn.primary { background: var(--accent); border-color: var(--accent); color: #fff; }
    .btn.primary:hover { background: var(--accent-strong); color: #fff; }
    .btn.danger { color: var(--danger); border-color: #efc0bc; background: var(--danger-soft); }
    .btn.ghost { background: var(--panel-2); }
    .btn.compact { min-height: 30px; padding: 5px 8px; font-size: 12px; }
    .metrics-grid { display: grid; grid-template-columns: repeat(4, minmax(0, 1fr)); gap: 12px; }
    .metric {
      background: var(--panel);
      border: 1px solid var(--line);
      border-radius: var(--radius);
      padding: 14px;
      min-height: 84px;
      display: grid;
      align-content: space-between;
    }
    .metric-label { color: var(--muted); font-size: 12px; }
    .metric-value { font-size: 28px; line-height: 1; font-weight: 850; }
    .workspace {
      background: var(--panel);
      border: 1px solid var(--line);
      border-radius: var(--radius);
      min-width: 0;
      overflow: hidden;
      box-shadow: 0 10px 32px rgba(20,33,49,0.07);
    }
    .workspace-head {
      padding: 14px;
      border-bottom: 1px solid var(--line);
      display: flex;
      align-items: center;
      justify-content: space-between;
      gap: 12px;
      background: #fbfcfe;
    }
    .filters {
      padding: 12px 14px;
      border-bottom: 1px solid var(--line);
      display: grid;
      grid-template-columns: minmax(220px, 1fr) repeat(2, minmax(150px, 210px));
      gap: 10px;
      background: var(--panel-2);
    }
    .field { display: grid; gap: 6px; }
    .field span { font-size: 12px; font-weight: 700; color: var(--muted); }
    input, textarea, select {
      width: 100%;
      border: 1px solid var(--line-strong);
      border-radius: 7px;
      background: #fff;
      color: var(--ink);
      padding: 8px 9px;
      min-height: 36px;
    }
    textarea { min-height: 76px; resize: vertical; line-height: 1.45; }
    input:focus, textarea:focus, select:focus { outline: 2px solid rgba(11,107,120,0.18); border-color: var(--accent); }
    .table-wrap { overflow-x: auto; }
    table { width: 100%; border-collapse: collapse; min-width: 920px; }
    th, td { padding: 11px 12px; border-bottom: 1px solid var(--line); text-align: left; vertical-align: top; }
    th { color: var(--muted); font-size: 12px; font-weight: 800; background: #fbfcfe; position: sticky; top: 0; z-index: 1; }
    td { font-size: 13px; }
    tr:hover td { background: #fbfdff; }
    .cell-main { font-weight: 760; color: var(--ink); }
    .cell-sub { color: var(--muted); font-size: 12px; margin-top: 3px; word-break: break-word; }
    .mono { font-family: ui-monospace, SFMono-Regular, Menlo, Consolas, monospace; }
    .actions { display: flex; gap: 6px; flex-wrap: wrap; }
    .pill { display: inline-flex; align-items: center; min-height: 24px; border-radius: 999px; padding: 3px 8px; font-size: 12px; font-weight: 780; }
    .pill.ok { color: var(--ok); background: var(--ok-soft); }
    .pill.warn { color: var(--warn); background: var(--warn-soft); }
    .pill.danger { color: var(--danger); background: var(--danger-soft); }
    .pill.neutral { color: #475467; background: #eef2f6; }
    .empty { padding: 34px 14px; text-align: center; color: var(--muted); }
    .page { display: none; }
    .page.active { display: block; }
    .overview { display: grid; grid-template-columns: minmax(0, 1.2fr) minmax(280px, .8fr); gap: 12px; }
    .panel { background: var(--panel); border: 1px solid var(--line); border-radius: var(--radius); overflow: hidden; }
    .panel-head { padding: 13px 14px; border-bottom: 1px solid var(--line); background: #fbfcfe; }
    .panel-body { padding: 14px; }
    .activity { display: grid; gap: 10px; }
    .activity-row { display: flex; align-items: center; justify-content: space-between; gap: 12px; padding: 10px; border: 1px solid var(--line); border-radius: 7px; }
    .drawer-backdrop { position: fixed; inset: 0; display: none; background: rgba(15, 23, 42, .28); z-index: 20; }
    .drawer-backdrop.open { display: block; }
    .drawer {
      position: fixed;
      inset: 0 0 0 auto;
      width: min(680px, 100vw);
      background: var(--panel);
      box-shadow: var(--shadow);
      transform: translateX(100%);
      transition: transform .18s ease;
      z-index: 21;
      display: grid;
      grid-template-rows: auto minmax(0, 1fr) auto;
    }
    .drawer.open { transform: translateX(0); }
    .drawer.cluster-mode { --drawer-accent: #0b6b78; --drawer-soft: #e5f4f6; }
    .drawer.rule-mode { --drawer-accent: #6f5a00; --drawer-soft: #fff7d8; }
    .drawer-head, .drawer-foot { padding: 14px 16px; border-bottom: 1px solid var(--line); display: flex; justify-content: space-between; align-items: center; gap: 12px; }
    .drawer-head { border-top: 5px solid var(--drawer-accent, var(--accent)); background: linear-gradient(180deg, var(--drawer-soft, #fbfcfe), #fff); }
    .drawer-kicker { color: var(--drawer-accent, var(--accent)); font-size: 12px; font-weight: 850; margin-bottom: 5px; }
    .drawer-foot { border-top: 1px solid var(--line); border-bottom: 0; justify-content: flex-end; }
    .drawer-body { overflow: auto; padding: 16px; display: grid; gap: 14px; align-content: start; }
    .form-grid { display: grid; grid-template-columns: repeat(2, minmax(0, 1fr)); gap: 12px; }
    .form-section-title { grid-column: span 2; color: var(--drawer-accent, var(--accent)); font-size: 12px; font-weight: 850; padding-top: 6px; border-top: 1px solid var(--line); }
    .form-note { grid-column: span 2; border: 1px solid var(--line); border-left: 4px solid var(--drawer-accent, var(--accent)); border-radius: 7px; background: var(--drawer-soft, var(--panel-2)); padding: 10px 12px; color: var(--muted); font-size: 12px; line-height: 1.5; }
    .span-2 { grid-column: span 2; }
    .checkline { display: flex; gap: 8px; align-items: center; font-weight: 760; color: var(--ink); }
    .checkline input { width: auto; min-height: auto; }
    .modal {
      position: fixed;
      inset: 7vh 50%;
      transform: translateX(-50%);
      width: min(920px, calc(100vw - 28px));
      max-height: 86vh;
      overflow: hidden;
      display: none;
      background: var(--panel);
      border: 1px solid var(--line);
      border-radius: var(--radius);
      box-shadow: var(--shadow);
      z-index: 30;
    }
    .modal.open { display: grid; grid-template-rows: auto minmax(0, 1fr); }
    .modal-head { padding: 13px 14px; border-bottom: 1px solid var(--line); display: flex; justify-content: space-between; align-items: center; }
    .modal-body { overflow: auto; padding: 14px; }
    pre { margin: 0; white-space: pre-wrap; word-break: break-word; font-size: 12px; line-height: 1.45; }
    .toast { position: fixed; right: 18px; bottom: 18px; max-width: min(440px, calc(100vw - 36px)); display: none; padding: 12px 14px; border-radius: 7px; color: #fff; background: #17212f; box-shadow: var(--shadow); z-index: 40; }
    .toast.show { display: block; }
    .toast.error { background: var(--danger); }
    @media (max-width: 980px) {
      .app-shell { grid-template-columns: 1fr; }
      .sidebar { position: sticky; top: 0; z-index: 10; padding: 12px; }
      .brand { display: none; }
      .nav { grid-template-columns: repeat(4, minmax(0, 1fr)); }
      .nav button { justify-content: center; text-align: center; }
      .nav-count, .side-note { display: none; }
      main { padding: 12px; }
      .metrics-grid { grid-template-columns: repeat(2, minmax(0, 1fr)); }
      .overview { grid-template-columns: 1fr; }
      .filters { grid-template-columns: 1fr; }
      .form-grid { grid-template-columns: 1fr; }
      .span-2 { grid-column: span 1; }
    }
    @media (max-width: 560px) {
      .topbar, .workspace-head { align-items: stretch; flex-direction: column; }
      .toolbar { width: 100%; }
      .toolbar .btn { flex: 1; }
      .metrics-grid { grid-template-columns: 1fr; }
      .nav { grid-template-columns: repeat(2, minmax(0, 1fr)); }
    }
  </style>
</head>
<body>
  <div class="app-shell">
    <aside class="sidebar">
      <div class="brand">
        <div class="brand-title">Streamlet Web</div>
        <div class="brand-sub">Metrics operations console</div>
      </div>
      <nav class="nav" aria-label="主菜单">
        <button class="active" data-page="overview">总览 <span class="nav-count" id="nav-overview-count">实时</span></button>
        <button data-page="clusters">集群管理 <span class="nav-count" id="nav-cluster-count">0</span></button>
        <button data-page="rules">规则管理 <span class="nav-count" id="nav-rule-count">0</span></button>
        <button data-page="runtime">运行态 <span class="nav-count" id="nav-runtime-count">0</span></button>
      </nav>
      <div class="side-note">页面只保存临时 token 到 sessionStorage。生产写操作仍由后端 bearer token 和 Origin 策略保护。</div>
    </aside>

    <main>
      <header class="topbar">
        <div class="title-block">
          <h1 id="page-title">总览</h1>
          <div class="hint" id="page-hint">查看集群、规则和运行态的关键摘要</div>
        </div>
        <div class="toolbar">
          <button class="btn ghost" id="btn-refresh-all">刷新</button>
          <button class="btn" id="btn-token">设置 token</button>
          <button class="btn primary" id="btn-primary-action">新增集群</button>
        </div>
      </header>

      <section class="metrics-grid" aria-label="关键指标">
        <div class="metric"><div class="metric-label">集群总数</div><div class="metric-value" id="stat-clusters">0</div></div>
        <div class="metric"><div class="metric-label">启用规则</div><div class="metric-value" id="stat-rules">0</div></div>
        <div class="metric"><div class="metric-label">运行集群</div><div class="metric-value" id="stat-running">0</div></div>
        <div class="metric"><div class="metric-label">节点错误</div><div class="metric-value" id="stat-errors">0</div></div>
      </section>

      <section class="page active" id="page-overview">
        <div class="overview">
          <div class="panel">
            <div class="panel-head"><h2>运行摘要</h2><div class="hint">最近一次刷新得到的 runtime snapshot</div></div>
            <div class="panel-body"><div class="activity" id="overview-runtime"></div></div>
          </div>
          <div class="panel">
            <div class="panel-head"><h2>快捷入口</h2><div class="hint">常用管理动作</div></div>
            <div class="panel-body activity">
              <button class="btn primary" data-open="clusters">进入集群管理</button>
              <button class="btn primary" data-open="rules">进入规则管理</button>
              <button class="btn" data-open="runtime">查看运行态</button>
              <button class="btn" id="btn-refresh-summary">刷新全部数据</button>
            </div>
          </div>
        </div>
      </section>

      <section class="page" id="page-clusters">
        <div class="workspace">
          <div class="workspace-head"><div><h2>集群管理</h2><div class="hint">管理数据处理服务进程集群、运行控制和处理范围</div></div><button class="btn primary" id="btn-add-cluster-table">新增集群</button></div>
          <div class="filters">
            <label class="field"><span>查询</span><input id="cluster-query" placeholder="名称、ID、topic、Doris 表"></label>
            <label class="field"><span>启用状态</span><select id="cluster-enabled"><option value="all">全部</option><option value="enabled">启用</option><option value="disabled">停用</option></select></label>
            <label class="field"><span>运行状态</span><select id="cluster-running"><option value="all">全部</option><option value="running">运行中</option><option value="stopped">未运行</option><option value="error">异常</option></select></label>
          </div>
          <div class="table-wrap"><table><thead><tr><th>集群</th><th>Kafka</th><th>Doris</th><th>状态</th><th>更新时间</th><th>操作</th></tr></thead><tbody id="clusters-table"></tbody></table></div>
        </div>
      </section>

      <section class="page" id="page-rules">
        <div class="workspace">
          <div class="workspace-head"><div><h2>规则管理</h2><div class="hint">维护指标匹配、聚合窗口和写入模式</div></div><button class="btn primary" id="btn-add-rule-table">新增规则</button></div>
          <div class="filters">
            <label class="field"><span>查询</span><input id="rule-query" placeholder="名称、ID、service、metric"></label>
            <label class="field"><span>所属集群</span><select id="rule-cluster-filter"><option value="all">全部集群</option></select></label>
            <label class="field"><span>规则状态</span><select id="rule-enabled"><option value="all">全部</option><option value="enabled">启用</option><option value="disabled">停用</option></select></label>
          </div>
          <div class="table-wrap"><table><thead><tr><th>规则</th><th>集群</th><th>匹配</th><th>写入</th><th>状态</th><th>更新时间</th><th>操作</th></tr></thead><tbody id="rules-table"></tbody></table></div>
        </div>
      </section>

      <section class="page" id="page-runtime">
        <div class="workspace">
          <div class="workspace-head"><div><h2>运行态</h2><div class="hint">来自 Streamlet Runtime Snapshot 的节点统计</div></div><button class="btn" id="btn-refresh-runtime">刷新运行态</button></div>
          <div class="filters">
            <label class="field"><span>查询</span><input id="runtime-query" placeholder="集群、Job、错误信息"></label>
            <label class="field"><span>运行状态</span><select id="runtime-status"><option value="all">全部</option><option value="running">运行中</option><option value="stopped">未运行</option><option value="error">异常</option></select></label>
            <label class="field"><span>排序</span><select id="runtime-sort"><option value="errors">错误数优先</option><option value="name">名称</option><option value="traffic">流量</option></select></label>
          </div>
          <div class="table-wrap"><table><thead><tr><th>Runtime</th><th>状态</th><th>节点</th><th>输入</th><th>输出</th><th>错误</th><th>操作</th></tr></thead><tbody id="runtime-table"></tbody></table></div>
        </div>
      </section>
    </main>
  </div>

  <div class="drawer-backdrop" id="drawer-backdrop"></div>
  <aside class="drawer" id="drawer" aria-label="编辑面板">
    <div class="drawer-head"><div><div class="drawer-kicker" id="drawer-kicker">配置</div><h2 id="drawer-title">编辑</h2><div class="hint" id="drawer-hint">保存后会刷新列表</div></div><button class="btn ghost" id="btn-close-drawer">关闭</button></div>
    <form id="cluster-form" class="drawer-body" data-form="cluster">
      <input name="id" type="hidden">
      <div class="form-grid">
        <div class="form-note">集群表示当前数据处理服务的一组进程实例。同一集群内的多个进程协同消费 topic 中的 service 数据，并按 key 分组和聚合；规则必须挂载到已有集群上。</div>
        <div class="form-section-title">基础信息</div>
        <label class="field"><span>集群/进程组名称</span><input name="name" required placeholder="生产集群"></label>
        <label class="field"><span>处理服务标识</span><input name="service" value="metrics" placeholder="metrics"></label>
        <div class="form-section-title">消费范围</div>
        <label class="field span-2"><span>Kafka brokers</span><textarea name="kafkaBrokers" placeholder="127.0.0.1:9092"></textarea></label>
        <label class="field"><span>Kafka topics</span><textarea name="kafkaTopics" placeholder="metric-test-1"></textarea></label>
        <label class="field"><span>Consumer group</span><input name="kafkaConsumerGroup" placeholder="streamlet-metrics"></label>
        <label class="field"><span>Kafka client ID</span><input name="kafkaClientID" placeholder="streamlet-web"></label>
        <div class="form-section-title">结果写入</div>
        <label class="field"><span>Doris FE URL</span><input name="dorisFEURL" placeholder="http://127.0.0.1:8030"></label>
        <label class="field"><span>Doris database</span><input name="dorisDatabase" placeholder="ods"></label>
        <label class="field"><span>Doris table</span><input name="dorisTable" placeholder="metrics"></label>
        <label class="field"><span>Doris user</span><input name="dorisUser" placeholder="root"></label>
        <label class="field"><span>Doris password</span><input name="dorisPassword" type="password" placeholder="编辑时留空表示保留原密码"></label>
        <label class="field"><span>Doris format</span><input name="dorisFormat" placeholder="json"></label>
        <label class="field span-2"><span>Doris columns</span><textarea name="dorisColumns" placeholder="tag1,tag2,time,metric1"></textarea></label>
        <label class="field"><span>Doris batch size</span><input name="dorisBatchSize" type="number" min="0" placeholder="0"></label>
        <label class="field"><span>Doris flush interval</span><input name="dorisFlushInterval" placeholder="5s"></label>
        <label class="field"><span>Doris max retries</span><input name="dorisMaxRetries" type="number" min="0" placeholder="0"></label>
        <label class="checkline span-2"><input name="enabled" type="checkbox" checked> 启用集群</label>
      </div>
    </form>
    <form id="rule-form" class="drawer-body" data-form="rule" hidden>
      <input name="id" type="hidden">
      <div class="form-grid">
        <div class="form-note">规则依托在集群上，用来处理指定 topic 中某个 service 的指标数据，并定义匹配、分组、聚合或直写策略。没有集群时不能创建规则。</div>
        <div class="form-section-title">规则归属</div>
        <label class="field"><span>名称</span><input name="name" required placeholder="sum bandwidth"></label>
        <label class="field"><span>所属集群</span><select name="clusterID" required></select></label>
        <div class="form-section-title">匹配条件</div>
        <label class="field"><span>Topic</span><input name="topic" placeholder="metric-test-1"></label>
        <label class="field"><span>Service</span><input name="service" placeholder="ip-metric"></label>
        <label class="field"><span>单指标</span><input name="metric" placeholder="inbps"></label>
        <label class="field"><span>多指标</span><textarea name="metrics" placeholder="inbps,outbps"></textarea></label>
        <label class="field"><span>标签分组</span><textarea name="tagKeys" placeholder="host,interface"></textarea></label>
        <div class="form-section-title">写入策略</div>
        <label class="field"><span>写入模式</span><select name="writeMode"><option value="aggregate">aggregate</option><option value="direct">direct</option></select></label>
        <label class="field"><span>聚合函数</span><select name="aggregation"><option value="sum">sum</option><option value="avg">avg</option><option value="max">max</option><option value="min">min</option><option value="count">count</option></select></label>
        <label class="field"><span>窗口类型</span><select name="windowType"><option value="tumbling">tumbling</option><option value="sliding">sliding</option></select></label>
        <label class="field"><span>窗口大小</span><input name="windowSize" placeholder="1m"></label>
        <label class="field"><span>滑动步长</span><input name="windowSlide" placeholder="30s"></label>
        <label class="field"><span>延迟</span><input name="delay" placeholder="10s"></label>
        <label class="checkline span-2"><input name="enabled" type="checkbox" checked> 启用规则</label>
      </div>
    </form>
    <div class="drawer-foot"><button class="btn ghost" id="btn-reset-form">重置</button><button class="btn primary" id="btn-save-form">保存</button></div>
  </aside>

  <div class="drawer-backdrop" id="modal-backdrop"></div>
  <section class="modal" id="modal">
    <div class="modal-head"><h2 id="modal-title">详情</h2><button class="btn ghost" id="btn-close-modal">关闭</button></div>
    <div class="modal-body" id="modal-body"></div>
  </section>
  <div class="toast" id="toast"></div>

<script>
const $ = id => document.getElementById(id);
const pages = {
  overview: {title:'总览', hint:'查看集群、规则和运行态的关键摘要'},
  clusters: {title:'集群管理', hint:'查询、新增、编辑、删除和控制集群运行'},
  rules: {title:'规则管理', hint:'维护规则匹配、写入模式和窗口配置'},
  runtime: {title:'运行态', hint:'查看 runtime summary、详情和快照'}
};
let currentPage = 'overview';
let clusters = [];
let rules = [];
let runtimeRows = [];
let activeForm = 'cluster';

function esc(v) { return String(v ?? '').replace(/[&<>"']/g, ch => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[ch])); }
function lines(v) { return String(v || '').split(/[\n,]/).map(s => s.trim()).filter(Boolean); }
function textLines(v) { return (v || []).join('\n'); }
function number(v) { const n = parseInt(String(v || '').trim(), 10); return Number.isFinite(n) && n > 0 ? n : 0; }
function fmtDate(v) { if (!v) return '-'; const d = new Date(v); return Number.isNaN(d.getTime()) ? '-' : d.toLocaleString(); }
function low(v) { return String(v || '').toLowerCase(); }
function clusterName(id) { const c = clusters.find(item => item.id === id); return c ? c.name : id; }
function runtimeForCluster(id) { return runtimeRows.find(row => row.clusterID === id); }
function statusPill(kind, text) { return '<span class="pill ' + kind + '">' + esc(text) + '</span>'; }
function boolPill(v, yes, no) { return v ? statusPill('ok', yes) : statusPill('neutral', no); }
function actionButton(action, id, text, variant) { return '<button class="btn compact ' + (variant || '') + '" data-action="' + action + '" data-id="' + esc(id) + '">' + esc(text) + '</button>'; }
function authToken() { return sessionStorage.getItem('streamlet-token') || ''; }
function toast(message, isError) {
  const el = $('toast');
  el.textContent = message;
  el.className = 'toast show' + (isError ? ' error' : '');
  window.clearTimeout(el._timer);
  el._timer = window.setTimeout(() => { el.className = 'toast'; }, 3200);
}

async function api(path, options = {}) {
  const headers = {'content-type':'application/json', ...(options.headers || {})};
  const token = authToken();
  if (token) headers.authorization = 'Bearer ' + token;
  const res = await fetch(path, {...options, headers});
  if (res.status === 401) {
    sessionStorage.removeItem('streamlet-token');
    const entered = window.prompt('需要访问令牌 token');
    if (entered && entered.trim()) {
      sessionStorage.setItem('streamlet-token', entered.trim());
      return api(path, options);
    }
  }
  const text = await res.text();
  const data = text ? JSON.parse(text) : null;
  if (!res.ok) throw new Error((data && data.error) || res.statusText);
  return data;
}

async function loadAll() {
  const [loadedClusters, loadedRules, loadedRuntime] = await Promise.all([
    api('/api/clusters'), api('/api/rules'), api('/api/runtime')
  ]);
  clusters = loadedClusters || [];
  rules = loadedRules || [];
  runtimeRows = loadedRuntime || [];
  renderAll();
}

function renderAll() {
  renderStats();
  renderSelects();
  renderOverview();
  renderClusters();
  renderRules();
  renderRuntime();
}
function renderStats() {
  $('stat-clusters').textContent = clusters.length;
  $('stat-rules').textContent = rules.filter(r => r.enabled).length;
  $('stat-running').textContent = runtimeRows.filter(r => r.running).length;
  $('stat-errors').textContent = runtimeRows.reduce((sum, r) => sum + Number(r.errors || 0), 0);
  $('nav-cluster-count').textContent = clusters.length;
  $('nav-rule-count').textContent = rules.length;
  $('nav-runtime-count').textContent = runtimeRows.length;
  syncPrimaryAction();
  syncRuleCreateState();
}
function renderSelects() {
  const options = clusters.map(c => '<option value="' + esc(c.id) + '">' + esc(c.name || c.id) + '</option>').join('');
  $('rule-cluster-filter').innerHTML = '<option value="all">全部集群</option>' + options;
  document.querySelector('#rule-form select[name="clusterID"]').innerHTML = options || '<option value="">请先新增集群</option>';
}
function renderOverview() {
  const rows = runtimeRows.slice().sort((a,b) => Number(b.errors || 0) - Number(a.errors || 0)).slice(0, 6);
  $('overview-runtime').innerHTML = rows.length ? rows.map(r => {
    const state = r.error ? statusPill('danger','异常') : (r.running ? statusPill('ok','运行中') : statusPill('neutral','未运行'));
    return '<div class="activity-row"><div><div class="cell-main">' + esc(r.name || r.clusterID) + '</div><div class="cell-sub">节点 ' + esc(r.nodes || 0) + ' · 输入 ' + esc(r.in || 0) + ' · 输出 ' + esc(r.out || 0) + '</div></div>' + state + '</div>';
  }).join('') : '<div class="empty">暂无运行态数据</div>';
}
function filteredClusters() {
  const q = low($('cluster-query').value);
  const enabled = $('cluster-enabled').value;
  const running = $('cluster-running').value;
  return clusters.filter(c => {
    const rt = runtimeForCluster(c.id);
    const hay = low([c.name,c.id,c.service,(c.kafkaTopics||[]).join(','),(c.kafkaBrokers||[]).join(','),c.dorisDatabase,c.dorisTable,c.dorisFEURL].join(' '));
    if (q && !hay.includes(q)) return false;
    if (enabled === 'enabled' && !c.enabled) return false;
    if (enabled === 'disabled' && c.enabled) return false;
    if (running === 'running' && !(rt && rt.running)) return false;
    if (running === 'stopped' && (rt && rt.running)) return false;
    if (running === 'error' && !(rt && rt.error)) return false;
    return true;
  });
}
function renderClusters() {
  const rows = filteredClusters();
  $('clusters-table').innerHTML = rows.length ? rows.map(c => {
    const rt = runtimeForCluster(c.id);
    const runState = rt && rt.error ? statusPill('danger','异常') : (rt && rt.running ? statusPill('ok','运行中') : statusPill('neutral','未运行'));
    return '<tr><td><div class="cell-main">' + esc(c.name) + '</div><div class="cell-sub mono">' + esc(c.id) + '</div></td>' +
      '<td><div>' + esc((c.kafkaTopics || []).join(', ')) + '</div><div class="cell-sub">' + esc((c.kafkaBrokers || []).join(', ')) + '</div></td>' +
      '<td><div>' + esc((c.dorisDatabase || '') + '.' + (c.dorisTable || '')) + '</div><div class="cell-sub">' + esc(c.dorisFEURL || '') + '</div></td>' +
      '<td>' + boolPill(c.enabled, '启用', '停用') + ' ' + runState + '</td><td>' + esc(fmtDate(c.updatedAt)) + '</td>' +
      '<td class="actions">' + actionButton('cluster-edit', c.id, '编辑') + actionButton('cluster-start', c.id, '启动') + actionButton('cluster-stop', c.id, '停止') + actionButton('cluster-restart', c.id, '重启') + actionButton('runtime-detail', c.id, '详情') + actionButton('cluster-delete', c.id, '删除', 'danger') + '</td></tr>';
  }).join('') : '<tr><td colspan="6"><div class="empty">没有匹配的集群，调整查询条件或新增集群</div></td></tr>';
}
function filteredRules() {
  const q = low($('rule-query').value);
  const clusterID = $('rule-cluster-filter').value;
  const enabled = $('rule-enabled').value;
  return rules.filter(r => {
    const hay = low([r.name,r.id,r.service,r.metric,(r.metrics||[]).join(','),(r.tagKeys||[]).join(','),r.writeMode,r.aggregation].join(' '));
    if (q && !hay.includes(q)) return false;
    if (clusterID !== 'all' && r.clusterID !== clusterID) return false;
    if (enabled === 'enabled' && !r.enabled) return false;
    if (enabled === 'disabled' && r.enabled) return false;
    return true;
  });
}
function renderRules() {
  const rows = filteredRules();
  $('rules-table').innerHTML = rows.length ? rows.map(r => {
    const metrics = r.metric || (r.metrics || []).join(', ') || '-';
    const windowText = (r.writeMode || 'aggregate') === 'direct' ? 'direct' : [r.aggregation, r.windowType, r.windowSize, r.windowSlide].filter(Boolean).join(' / ');
    return '<tr><td><div class="cell-main">' + esc(r.name) + '</div><div class="cell-sub mono">' + esc(r.id) + '</div></td>' +
      '<td><div>' + esc(clusterName(r.clusterID)) + '</div><div class="cell-sub mono">' + esc(r.clusterID) + '</div></td>' +
      '<td><div>' + esc(r.service || '-') + '</div><div class="cell-sub">' + esc(metrics) + '</div></td>' +
      '<td><div>' + esc(r.writeMode || 'aggregate') + '</div><div class="cell-sub">' + esc(windowText) + '</div></td>' +
      '<td>' + boolPill(r.enabled, '启用', '停用') + '</td><td>' + esc(fmtDate(r.updatedAt)) + '</td>' +
      '<td class="actions">' + actionButton('rule-edit', r.id, '编辑') + actionButton('rule-delete', r.id, '删除', 'danger') + '</td></tr>';
  }).join('') : '<tr><td colspan="7"><div class="empty">没有匹配的规则，调整查询条件或新增规则</div></td></tr>';
}
function filteredRuntime() {
  const q = low($('runtime-query').value);
  const status = $('runtime-status').value;
  const sort = $('runtime-sort').value;
  const rows = runtimeRows.filter(r => {
    const hay = low([r.name,r.clusterID,r.error].join(' '));
    if (q && !hay.includes(q)) return false;
    if (status === 'running' && !r.running) return false;
    if (status === 'stopped' && r.running) return false;
    if (status === 'error' && !r.error) return false;
    return true;
  });
  return rows.sort((a,b) => sort === 'name' ? String(a.name).localeCompare(String(b.name)) : (sort === 'traffic' ? (Number(b.in || 0) + Number(b.out || 0)) - (Number(a.in || 0) + Number(a.out || 0)) : Number(b.errors || 0) - Number(a.errors || 0)));
}
function renderRuntime() {
  const rows = filteredRuntime();
  $('runtime-table').innerHTML = rows.length ? rows.map(r => {
    const state = r.error ? statusPill('danger','异常') : (r.running ? statusPill('ok','运行中') : statusPill('neutral','未运行'));
    return '<tr><td><div class="cell-main">' + esc(r.name || r.clusterID) + '</div><div class="cell-sub mono">' + esc(r.clusterID) + '</div><div class="cell-sub">' + esc(r.error || '') + '</div></td>' +
      '<td>' + state + '</td><td>' + esc(r.nodes || 0) + '</td><td>' + esc(r.in || 0) + '</td><td>' + esc(r.out || 0) + '</td><td>' + esc(r.errors || 0) + '</td>' +
      '<td class="actions">' + actionButton('runtime-detail', r.clusterID, '详情') + actionButton('runtime-snapshot', r.clusterID, '快照') + '</td></tr>';
  }).join('') : '<tr><td colspan="7"><div class="empty">暂无运行态数据</div></td></tr>';
}
function setPage(page) {
  currentPage = page;
  document.querySelectorAll('.page').forEach(el => el.classList.toggle('active', el.id === 'page-' + page));
  document.querySelectorAll('.nav button').forEach(el => el.classList.toggle('active', el.dataset.page === page));
  $('page-title').textContent = pages[page].title;
  $('page-hint').textContent = pages[page].hint;
  syncPrimaryAction();
}
function syncPrimaryAction() {
  const btn = $('btn-primary-action');
  const labels = {overview:'新增集群', clusters:'新增集群', rules:'新增规则', runtime:'刷新运行态'};
  btn.textContent = labels[currentPage] || '新增集群';
  btn.disabled = currentPage === 'rules' && clusters.length === 0;
  btn.title = btn.disabled ? '请先在集群管理中新建集群' : '';
}
function syncRuleCreateState() {
  const disabled = clusters.length === 0;
  $('btn-add-rule-table').disabled = disabled;
  $('btn-add-rule-table').title = disabled ? '请先在集群管理中新建集群' : '';
}
function setFormVisible(kind, mode) {
  activeForm = kind;
  $('cluster-form').hidden = kind !== 'cluster';
  $('rule-form').hidden = kind !== 'rule';
  const editing = mode === 'edit';
  $('drawer').classList.toggle('cluster-mode', kind === 'cluster');
  $('drawer').classList.toggle('rule-mode', kind === 'rule');
  $('drawer-kicker').textContent = kind === 'cluster' ? '进程集群 · Cluster' : '处理规则 · Rule';
  $('drawer-title').textContent = kind === 'cluster' ? (editing ? '编辑集群配置' : '新建集群配置') : (editing ? '编辑处理规则' : '新建处理规则');
  $('drawer-hint').textContent = kind === 'cluster' ? '定义数据处理服务的进程集群及其消费和写入参数' : '规则必须归属到一个已有集群，并处理 topic 中的 service 数据';
}
function openDrawer(kind, mode) { setFormVisible(kind, mode); $('drawer-backdrop').classList.add('open'); $('drawer').classList.add('open'); }
function closeDrawer() { $('drawer-backdrop').classList.remove('open'); $('drawer').classList.remove('open'); }
function field(form, name) { return form.elements[name]; }
function resetClusterForm(cluster) {
  const f = $('cluster-form'); f.reset();
  field(f, 'id').value = cluster?.id || '';
  field(f, 'name').value = cluster?.name || '';
  field(f, 'service').value = cluster?.service || 'metrics';
  field(f, 'kafkaBrokers').value = textLines(cluster?.kafkaBrokers);
  field(f, 'kafkaTopics').value = textLines(cluster?.kafkaTopics);
  field(f, 'kafkaConsumerGroup').value = cluster?.kafkaConsumerGroup || '';
  field(f, 'kafkaClientID').value = cluster?.kafkaClientID || '';
  field(f, 'dorisFEURL').value = cluster?.dorisFEURL || '';
  field(f, 'dorisDatabase').value = cluster?.dorisDatabase || '';
  field(f, 'dorisTable').value = cluster?.dorisTable || '';
  field(f, 'dorisUser').value = cluster?.dorisUser || '';
  field(f, 'dorisPassword').value = '';
  field(f, 'dorisFormat').value = cluster?.dorisFormat || '';
  field(f, 'dorisColumns').value = cluster?.dorisColumns || '';
  field(f, 'dorisBatchSize').value = cluster?.dorisBatchSize || '';
  field(f, 'dorisFlushInterval').value = cluster?.dorisFlushInterval || '';
  field(f, 'dorisMaxRetries').value = cluster?.dorisMaxRetries || '';
  field(f, 'enabled').checked = cluster ? !!cluster.enabled : true;
}
function resetRuleForm(rule) {
  const f = $('rule-form'); f.reset();
  field(f, 'id').value = rule?.id || '';
  field(f, 'clusterID').value = rule?.clusterID || (clusters[0]?.id || '');
  field(f, 'name').value = rule?.name || '';
  field(f, 'topic').value = rule?.topic || '';
  field(f, 'service').value = rule?.service || '';
  field(f, 'metric').value = rule?.metric || '';
  field(f, 'metrics').value = textLines(rule?.metrics);
  field(f, 'tagKeys').value = textLines(rule?.tagKeys);
  field(f, 'writeMode').value = rule?.writeMode || 'aggregate';
  field(f, 'aggregation').value = rule?.aggregation || 'sum';
  field(f, 'windowType').value = rule?.windowType || 'tumbling';
  field(f, 'windowSize').value = rule?.windowSize || '1m';
  field(f, 'windowSlide').value = rule?.windowSlide || '';
  field(f, 'delay').value = rule?.delay || '';
  field(f, 'enabled').checked = rule ? !!rule.enabled : true;
}
function newCluster() { resetClusterForm(); openDrawer('cluster', 'new'); }
function newRule() {
  if (clusters.length === 0) { toast('请先在集群管理中新建集群，再创建规则', true); setPage('clusters'); return; }
  resetRuleForm(); openDrawer('rule', 'new');
}
function editCluster(id) { const c = clusters.find(item => item.id === id); if (c) { resetClusterForm(c); openDrawer('cluster', 'edit'); } }
function editRule(id) { const r = rules.find(item => item.id === id); if (r) { resetRuleForm(r); openDrawer('rule', 'edit'); } }
async function saveCluster() {
  const f = $('cluster-form');
  const payload = {
    id: field(f, 'id').value || undefined,
    name: field(f, 'name').value,
    service: field(f, 'service').value,
    kafkaBrokers: lines(field(f, 'kafkaBrokers').value),
    kafkaTopics: lines(field(f, 'kafkaTopics').value),
    kafkaConsumerGroup: field(f, 'kafkaConsumerGroup').value,
    kafkaClientID: field(f, 'kafkaClientID').value,
    dorisFEURL: field(f, 'dorisFEURL').value,
    dorisDatabase: field(f, 'dorisDatabase').value,
    dorisTable: field(f, 'dorisTable').value,
    dorisUser: field(f, 'dorisUser').value,
    dorisPassword: field(f, 'dorisPassword').value,
    dorisFormat: field(f, 'dorisFormat').value,
    dorisColumns: field(f, 'dorisColumns').value,
    dorisBatchSize: number(field(f, 'dorisBatchSize').value),
    dorisFlushInterval: field(f, 'dorisFlushInterval').value,
    dorisMaxRetries: number(field(f, 'dorisMaxRetries').value),
    enabled: field(f, 'enabled').checked
  };
  const path = payload.id ? '/api/clusters/' + encodeURIComponent(payload.id) : '/api/clusters';
  const method = payload.id ? 'PUT' : 'POST';
  const data = await api(path, {method, body: JSON.stringify(payload)});
  if (data && data.restartError) toast('配置已保存，但运行中集群未重启：' + data.restartError, true); else toast('集群已保存');
  closeDrawer(); await loadAll(); setPage('clusters');
}
async function saveRule() {
  const f = $('rule-form');
  const payload = {
    id: field(f, 'id').value || undefined,
    clusterID: field(f, 'clusterID').value,
    name: field(f, 'name').value,
    topic: field(f, 'topic').value,
    service: field(f, 'service').value,
    metric: field(f, 'metric').value,
    metrics: lines(field(f, 'metrics').value),
    tagKeys: lines(field(f, 'tagKeys').value),
    writeMode: field(f, 'writeMode').value,
    aggregation: field(f, 'aggregation').value,
    windowType: field(f, 'windowType').value,
    windowSize: field(f, 'windowSize').value,
    windowSlide: field(f, 'windowSlide').value,
    delay: field(f, 'delay').value,
    enabled: field(f, 'enabled').checked
  };
  const path = payload.id ? '/api/rules/' + encodeURIComponent(payload.id) : '/api/rules';
  const method = payload.id ? 'PUT' : 'POST';
  const data = await api(path, {method, body: JSON.stringify(payload)});
  if (data && data.restartError) toast('规则已保存，但运行中集群未重启：' + data.restartError, true); else toast('规则已保存');
  closeDrawer(); await loadAll(); setPage('rules');
}
async function deleteCluster(id) { if (!confirm('删除集群会停止相关运行态并移除配置，确认删除？')) return; await api('/api/clusters/' + encodeURIComponent(id), {method:'DELETE'}); toast('集群已删除'); await loadAll(); }
async function deleteRule(id) { if (!confirm('确认删除这条规则？')) return; await api('/api/rules/' + encodeURIComponent(id), {method:'DELETE'}); toast('规则已删除'); await loadAll(); }
async function clusterAction(id, action) { await api('/api/clusters/' + encodeURIComponent(id) + '/' + action, {method:'POST'}); toast('集群操作已提交：' + action); await loadAll(); }
async function showRuntimeDetail(id, snapshotOnly) {
  const detail = await api('/api/clusters/' + encodeURIComponent(id) + '/runtime/detail');
  $('modal-title').textContent = snapshotOnly ? 'Runtime Snapshot' : 'Runtime 详情';
  if (snapshotOnly) {
    $('modal-body').innerHTML = '<pre>' + esc(JSON.stringify(detail.snapshot, null, 2)) + '</pre>';
  } else {
    const nodes = (detail.nodes || []).map(n => '<tr><td>' + esc(n.name) + '</td><td>' + esc(n.kind) + '</td><td>' + esc(n.state) + '</td><td>' + esc(n.in) + '</td><td>' + esc(n.out) + '</td><td>' + esc(n.errors) + '</td><td>' + esc(n.queueDepth) + '</td></tr>').join('');
    $('modal-body').innerHTML = '<div class="metrics-grid"><div class="metric"><div class="metric-label">Nodes</div><div class="metric-value">' + esc(detail.totals?.nodes || 0) + '</div></div><div class="metric"><div class="metric-label">In</div><div class="metric-value">' + esc(detail.totals?.in || 0) + '</div></div><div class="metric"><div class="metric-label">Out</div><div class="metric-value">' + esc(detail.totals?.out || 0) + '</div></div><div class="metric"><div class="metric-label">Errors</div><div class="metric-value">' + esc(detail.totals?.errors || 0) + '</div></div></div><div class="table-wrap" style="margin-top:14px"><table><thead><tr><th>节点</th><th>类型</th><th>状态</th><th>输入</th><th>输出</th><th>错误</th><th>队列</th></tr></thead><tbody>' + (nodes || '<tr><td colspan="7"><div class="empty">没有节点详情</div></td></tr>') + '</tbody></table></div>';
  }
  $('modal-backdrop').classList.add('open'); $('modal').classList.add('open');
}
function closeModal() { $('modal-backdrop').classList.remove('open'); $('modal').classList.remove('open'); }
async function handleAction(action, id) {
  if (action === 'cluster-edit') editCluster(id);
  if (action === 'cluster-delete') await deleteCluster(id);
  if (action === 'cluster-start') await clusterAction(id, 'start');
  if (action === 'cluster-stop') await clusterAction(id, 'stop');
  if (action === 'cluster-restart') await clusterAction(id, 'restart');
  if (action === 'rule-edit') editRule(id);
  if (action === 'rule-delete') await deleteRule(id);
  if (action === 'runtime-detail') await showRuntimeDetail(id, false);
  if (action === 'runtime-snapshot') await showRuntimeDetail(id, true);
}

document.addEventListener('click', async e => {
  const nav = e.target.closest('[data-page]');
  if (nav) setPage(nav.dataset.page);
  const opener = e.target.closest('[data-open]');
  if (opener) setPage(opener.dataset.open);
  const action = e.target.closest('[data-action]');
  if (action) { try { await handleAction(action.dataset.action, action.dataset.id); } catch (err) { toast(err.message, true); } }
});
['cluster-query','cluster-enabled','cluster-running','rule-query','rule-cluster-filter','rule-enabled','runtime-query','runtime-status','runtime-sort'].forEach(id => $(id).addEventListener('input', renderAll));
$('btn-refresh-all').onclick = $('btn-refresh-summary').onclick = () => loadAll().then(() => toast('数据已刷新')).catch(err => toast(err.message, true));
function refreshRuntimeOnly() { return api('/api/runtime').then(data => { runtimeRows = data || []; renderAll(); toast('运行态已刷新'); }); }
function runPrimaryAction() {
  if (currentPage === 'rules') { newRule(); return; }
  if (currentPage === 'runtime') { refreshRuntimeOnly().catch(err => toast(err.message, true)); return; }
  newCluster();
}
$('btn-refresh-runtime').onclick = () => refreshRuntimeOnly().catch(err => toast(err.message, true));
$('btn-primary-action').onclick = runPrimaryAction;
$('btn-add-cluster-table').onclick = newCluster;
$('btn-add-rule-table').onclick = newRule;
$('btn-token').onclick = () => { const entered = window.prompt('输入 bearer token', authToken()); if (entered !== null) { if (entered.trim()) sessionStorage.setItem('streamlet-token', entered.trim()); else sessionStorage.removeItem('streamlet-token'); toast('token 已更新'); } };
$('btn-close-drawer').onclick = closeDrawer;
$('drawer-backdrop').onclick = closeDrawer;
$('btn-close-modal').onclick = closeModal;
$('modal-backdrop').onclick = closeModal;
$('btn-reset-form').onclick = () => activeForm === 'cluster' ? resetClusterForm() : resetRuleForm();
$('btn-save-form').onclick = () => { const fn = activeForm === 'cluster' ? saveCluster : saveRule; fn().catch(err => toast(err.message, true)); };
[$('cluster-form'), $('rule-form')].forEach(form => form.addEventListener('submit', e => { e.preventDefault(); const fn = activeForm === 'cluster' ? saveCluster : saveRule; fn().catch(err => toast(err.message, true)); }));
loadAll().catch(err => toast(err.message, true));
</script>
</body>
</html>`
