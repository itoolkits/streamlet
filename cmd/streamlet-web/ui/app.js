(function () {
  'use strict';

  const TOKEN_KEY = 'streamlet-token';
  const AUTO_KEY = 'streamlet-auto-refresh';
  const POLL_MS = 5000;
  const HISTORY_MS = 10 * 60 * 1000;
  const MAX_ALERTS = 3;

  const state = {
    view: 'clusters',
    clusters: [],
    rules: [],
    runtime: [],
    detail: null,
    selected: null,
    tab: 'runtime',
    clusterQuery: '',
    clusterChip: 'all',
    ruleQuery: '',
    ruleCluster: 'all',
    ruleMode: 'all',
    ruleStatus: 'all',
    pending: {},
    open: {},
    log: [],
    alerts: [],
    series: {},
    loading: false,
    refreshAgain: false,
    lastUpdated: 0,
    connected: true,
    needsToken: false,
    loadError: '',
    topoSig: '',
    sparkHover: null,
    showList: false,
    sparkIndex: null,
    // bulk selection, by kind; the tables it was made from, by scope
    picked: { rules: [], clusters: [] },
    tables: {},
    // the result of a manual connection test, for clusters that are not running
    probe: {},
    audit: [],
    auditError: '',
  };

  const $ = (id) => document.getElementById(id);
  const el = {
    alerts: $('alerts'),
    conn: $('conn'),
    updated: $('updated'),
    autoRefresh: $('auto-refresh'),
    countClusters: $('count-clusters'),
    countRules: $('count-rules'),
    clustersView: $('clusters-view'),
    rulesView: $('rules-view'),
    clusterSearch: $('cluster-search'),
    clusterChips: $('cluster-chips'),
    clusterBulk: $('cluster-bulk'),
    clusterList: $('cluster-list'),
    detailHead: $('detail-head'),
    detailEmpty: $('detail-empty'),
    detailBody: $('detail-body'),
    stations: $('stations'),
    sparkLegend: $('spark-legend'),
    spark: $('spark'),
    sparkTableBody: $('spark-table-body'),
    figures: $('figures'),
    tabs: $('tabs'),
    tabPanel: $('tab-panel'),
    ruleSearch: $('rule-search'),
    ruleCluster: $('rule-cluster'),
    ruleMode: $('rule-mode'),
    ruleStatus: $('rule-status'),
    rulesBulk: $('rules-bulk'),
    rulesGroups: $('rules-groups'),
    dlgForm: $('dlg-form'),
    dlgConfirm: $('dlg-confirm'),
    dlgToken: $('dlg-token'),
    dlgLog: $('dlg-log'),
    auditBody: $('audit-body'),
    logBody: $('log-body'),
    toasts: $('toasts'),
    tip: $('tip'),
  };

  // ---- small helpers ----

  function esc(value) {
    return String(value == null ? '' : value)
      .replace(/&/g, '&amp;')
      .replace(/</g, '&lt;')
      .replace(/>/g, '&gt;')
      .replace(/"/g, '&quot;')
      .replace(/'/g, '&#39;');
  }

  function num(value) {
    return Number(value || 0).toLocaleString('en-US');
  }

  function rate(value) {
    const n = Number(value || 0);
    return n >= 100 ? n.toFixed(0) : n >= 10 ? n.toFixed(1) : n.toFixed(2);
  }

  function fmtTime(ms) {
    return new Date(ms).toLocaleTimeString('zh-CN', { hour12: false });
  }

  function fmtDate(value) {
    if (!value) return '—';
    const d = new Date(value);
    return isNaN(d.getTime()) ? '—' : d.toLocaleString('zh-CN', { hour12: false });
  }

  // Lists are typed as one line: commas, Chinese commas and spaces all separate.
  function splitList(text) {
    return String(text || '')
      .split(/[\s,，]+/)
      .map((part) => part.trim())
      .filter(Boolean);
  }

  const DURATION = /^(\d+(\.\d+)?(ns|us|µs|ms|s|m|h))+$/;
  const DURATION_UNITS = { ns: 1e-6, us: 1e-3, 'µs': 1e-3, ms: 1, s: 1000, m: 60000, h: 3600000 };

  // Mirrors Go's time.ParseDuration closely enough to catch typos before a round trip.
  function durationMs(text) {
    const value = String(text || '').trim();
    if (value === '0') return 0;
    if (!DURATION.test(value)) return null;
    let total = 0;
    const parts = /(\d+(?:\.\d+)?)(ns|us|µs|ms|s|m|h)/g;
    let match = parts.exec(value);
    while (match) {
      total += parseFloat(match[1]) * DURATION_UNITS[match[2]];
      match = parts.exec(value);
    }
    return total;
  }

  function isHTTPURL(text) {
    try {
      const url = new URL(String(text || '').trim());
      return url.protocol === 'http:' || url.protocol === 'https:';
    } catch (err) {
      return false;
    }
  }

  function cssEscape(value) {
    return window.CSS && CSS.escape ? CSS.escape(value) : String(value).replace(/"/g, '\\"');
  }

  // Replaces a region's markup only when it differs, and puts back what a plain
  // innerHTML swap would drop: keyboard focus, scroll offsets and open sections.
  function setHTML(node, html) {
    if (node.__html === html) return false;
    const active = document.activeElement;
    const focusKey = active && node.contains(active) ? active.getAttribute('data-focus-key') : null;
    const scrolls = {};
    node.querySelectorAll('[data-scroll]').forEach((child) => {
      scrolls[child.getAttribute('data-scroll')] = [child.scrollLeft, child.scrollTop];
    });
    node.innerHTML = html;
    node.__html = html;
    node.querySelectorAll('[data-scroll]').forEach((child) => {
      const saved = scrolls[child.getAttribute('data-scroll')];
      if (saved) {
        child.scrollLeft = saved[0];
        child.scrollTop = saved[1];
      }
    });
    if (focusKey) {
      const next = node.querySelector('[data-focus-key="' + cssEscape(focusKey) + '"]');
      if (next) next.focus({ preventScroll: true });
    }
    return true;
  }

  function isPending(key) {
    return state.pending[key] === true;
  }

  // ---- wording: the API answers in English, the console speaks Chinese ----

  // Only the messages an operator acts on are translated; anything else is shown
  // as the server wrote it, because a half-translated sentence is worse than a
  // readable original.
  const ZH = [
    [/^could not reach an external service: connection refused$/, '连不上外部服务：连接被拒绝'],
    [/^could not reach an external service: timed out$/, '连不上外部服务：连接超时'],
    [/^could not reach an external service: host could not be resolved$/, '连不上外部服务：主机名无法解析'],
    [/^could not reach an external service: network unreachable$/, '连不上外部服务：网络不可达'],
    [/^could not reach an external service: connection reset by peer$/, '连不上外部服务：连接被对方重置'],
    [/^could not reach an external service: could not connect$/, '连不上外部服务：无法建立连接'],
    [/^could not reach an external service: connection failed$/, '连不上外部服务：连接失败'],
    [/^could not reach an external service: kafka error: /, '连不上 Kafka：'],
    [/^invalid request: cluster "[^"]*" has no enabled rules$/, '没有启用的规则，至少启用一条才能启动'],
    [/^invalid request: /, ''],
    [/^internal error$/, '服务内部错误'],
    [/^operation timed out$/, '操作超时'],
    [/^unauthorized$/, '令牌不正确或已失效'],
    [/^cross-site request rejected$/, '跨站请求被拒绝'],
    [/^request body too large$/, '请求内容过大'],
    [/^cluster is still stopping: /, '集群仍在停止：'],
    [/^runtime not found$/, '集群没有在运行'],
    [/^kafka: /, 'Kafka：'],
    [/^doris: /, 'Doris：'],
    [/^no kafka brokers configured$/, '没有配置 Kafka broker'],
    [/^doris fe url, database and table are required$/, '缺少 Doris FE 地址、库或表'],
    [/^topic check failed: /, 'topic 检查失败：'],
    [/^broker reachable$/, 'broker 可达'],
    [/^(\d+) topics reachable$/, '$1 个 topic 可达'],
    [/^table (.+) reachable$/, '表 $1 可达'],
    [/^not checked$/, '未检测'],
    [/^doris rejected the credentials \(status (\d+)\)$/, 'Doris 拒绝了这份账号密码（HTTP $1）'],
    [/^doris returned status (\d+): /, 'Doris 返回 HTTP $1：'],
    [/^doris reported status (\d+): /, 'Doris 报错 $1：'],
    [/^doris returned a non-JSON body/, 'Doris 返回的不是 JSON'],
    [/^kafka error: /, 'Kafka 错误：'],
    [/^timed out after (\d+)s$/, '探测超时（$1 秒）'],
    [/connect: connection refused/, '连接被拒绝'],
    [/connection reset by peer/, '连接被对方重置'],
    [/network is unreachable|no route to host/, '网络不可达'],
    [/no such host/, '主机名无法解析'],
    [/i\/o timeout|context deadline exceeded/, '连接超时'],
    [/^(\d+) of (\d+) succeeded; (\d+) clusters failed to restart$/, '$1/$2 成功，$3 个集群重启失败'],
    [/^(\d+) of (\d+) succeeded$/, '$1/$2 成功'],
  ];

  function zh(text) {
    const value = String(text == null ? '' : text);
    const rule = ZH.find((candidate) => candidate[0].test(value));
    return rule ? value.replace(rule[0], rule[1]) : value;
  }

  // ---- API ----

  function ApiError(status, message) {
    const err = new Error(message);
    err.name = 'ApiError';
    err.status = status;
    return err;
  }

  function currentToken() {
    try {
      return sessionStorage.getItem(TOKEN_KEY) || '';
    } catch (err) {
      return '';
    }
  }

  function saveToken(value) {
    try {
      if (value) sessionStorage.setItem(TOKEN_KEY, value);
      else sessionStorage.removeItem(TOKEN_KEY);
    } catch (err) {
      // A browser that refuses sessionStorage simply asks again next time.
    }
  }

  async function request(path, options) {
    const opts = options || {};
    const headers = { Accept: 'application/json' };
    const token = currentToken();
    if (token) headers.Authorization = 'Bearer ' + token;
    if (opts.body !== undefined) headers['Content-Type'] = 'application/json';
    let response;
    try {
      response = await fetch(path, {
        method: opts.method || 'GET',
        headers: headers,
        body: opts.body !== undefined ? JSON.stringify(opts.body) : undefined,
        cache: 'no-store',
      });
    } catch (err) {
      throw ApiError(0, '无法连接服务');
    }
    const text = await response.text();
    let data = null;
    if (text) {
      try {
        data = JSON.parse(text);
      } catch (err) {
        data = null;
      }
    }
    if (!response.ok) {
      // Errors are JSON on the API routes and plain text from the mux's 404.
      let message = '';
      if (data && typeof data.error === 'string') message = zh(data.error);
      else if (text && text.trim()) message = text.trim().slice(0, 200);
      else message = '请求失败（HTTP ' + response.status + '）';
      throw ApiError(response.status, message);
    }
    return data;
  }

  let tokenPrompt = null;

  function promptToken() {
    if (!tokenPrompt) {
      tokenPrompt = askToken().then((ok) => {
        tokenPrompt = null;
        return ok;
      });
    }
    return tokenPrompt;
  }

  // A 401 opens the token dialog once, however many requests hit it at the same
  // time, and replays the request if a token was entered.
  async function api(path, options) {
    try {
      return await request(path, options);
    } catch (err) {
      if (err.status !== 401 || (options && options.retried)) throw err;
      const ok = await promptToken();
      if (!ok) {
        err.needsToken = true;
        throw err;
      }
      return request(path, Object.assign({}, options, { retried: true }));
    }
  }

  // ---- dialogs ----

  function askToken() {
    return new Promise((resolve) => {
      const dlg = el.dlgToken;
      const input = $('token-input');
      input.value = currentToken();
      const onClose = () => {
        dlg.removeEventListener('close', onClose);
        const value = dlg.returnValue === 'ok' ? input.value.trim() : '';
        if (dlg.returnValue === 'ok') saveToken(value);
        if (dlg.returnValue === 'clear') saveToken('');
        resolve(Boolean(value));
      };
      dlg.addEventListener('close', onClose);
      dlg.returnValue = 'cancel';
      dlg.showModal();
      input.focus();
    });
  }

  function confirmDialog(options) {
    return new Promise((resolve) => {
      const dlg = el.dlgConfirm;
      const ok = $('dlg-confirm-ok');
      const field = $('dlg-confirm-field');
      const input = $('dlg-confirm-input');
      $('dlg-confirm-title').textContent = options.title;
      $('dlg-confirm-body').textContent = options.body;
      ok.textContent = options.okLabel || '确定';
      ok.className = 'btn ' + (options.danger ? 'danger' : 'primary');
      // The most destructive confirmations ask for the name to be typed: a
      // misclick cannot delete a cluster that has rules and a running pipeline.
      const required = options.requireText || '';
      field.hidden = !required;
      input.value = '';
      ok.disabled = Boolean(required);
      input.oninput = () => {
        ok.disabled = input.value.trim() !== required;
      };
      input.onkeydown = (event) => {
        if (event.key !== 'Enter' || ok.disabled) return;
        event.preventDefault();
        dlg.close('ok');
      };
      const onClose = () => {
        dlg.removeEventListener('close', onClose);
        input.oninput = null;
        input.onkeydown = null;
        resolve(dlg.returnValue === 'ok');
      };
      dlg.addEventListener('close', onClose);
      dlg.returnValue = 'cancel';
      dlg.showModal();
      // A destructive confirmation starts on "cancel" so Enter never deletes.
      if (required) input.focus();
      else (options.danger ? dlg.querySelector('[value="cancel"]') : ok).focus();
    });
  }

  function anyDialogOpen() {
    return Boolean(document.querySelector('dialog[open]'));
  }

  // ---- feedback: success is a short toast, problems stay until dismissed ----

  let alertSeq = 0;

  function renderAlerts() {
    const keep = new Set(state.alerts.map((alert) => String(alert.id)));
    Array.from(el.alerts.children).forEach((child) => {
      if (!keep.has(child.getAttribute('data-alert'))) child.remove();
    });
    const have = new Set(Array.from(el.alerts.children).map((child) => child.getAttribute('data-alert')));
    state.alerts.forEach((alert) => {
      if (have.has(String(alert.id))) return;
      const node = document.createElement('div');
      node.className = 'banner banner-' + alert.kind;
      node.setAttribute('data-alert', String(alert.id));
      node.setAttribute('role', 'alert');
      const text = document.createElement('div');
      const title = document.createElement('div');
      title.className = 'banner-title';
      title.textContent = alert.kind === 'warn' ? '注意' : '操作失败';
      const body = document.createElement('div');
      body.className = 'banner-msg';
      body.textContent = alert.text;
      text.appendChild(title);
      text.appendChild(body);
      const close = document.createElement('button');
      close.type = 'button';
      close.className = 'btn quiet compact';
      close.setAttribute('data-action', 'dismiss-alert');
      close.setAttribute('data-id', String(alert.id));
      close.textContent = '关闭';
      node.appendChild(text);
      node.appendChild(close);
      el.alerts.appendChild(node);
    });
  }

  function pushAlert(kind, text) {
    alertSeq += 1;
    state.alerts.push({ id: alertSeq, kind: kind, text: text });
    while (state.alerts.length > MAX_ALERTS) state.alerts.shift();
    renderAlerts();
  }

  function renderLog() {
    if (!state.log.length) {
      setHTML(el.logBody, '<div class="empty"><p>还没有操作记录。</p></div>');
      return;
    }
    const rows = state.log.map((entry) => {
      const mark = entry.level === 'error' ? '失败' : entry.level === 'warn' ? '注意' : '完成';
      return (
        '<div class="log-row">' +
        '<span class="log-time">' + esc(fmtTime(entry.t)) + '</span>' +
        '<span class="tag">' + mark + '</span>' +
        '<span class="log-text">' + esc(entry.text) + '</span>' +
        '</div>'
      );
    });
    setHTML(el.logBody, rows.join(''));
  }

  function logOp(text, level) {
    state.log.unshift({ t: Date.now(), text: text, level: level || 'ok' });
    if (state.log.length > 200) state.log.pop();
    renderLog();
  }

  // ---- audit: what the server was asked to change, whoever asked and from where ----

  const AUDIT_LABEL = {
    'cluster.create': '新建集群',
    'cluster.update': '修改集群',
    'cluster.delete': '删除集群',
    'cluster.start': '启动集群',
    'cluster.stop': '停止集群',
    'cluster.restart': '重启集群',
    'cluster.test': '测试连接',
    'cluster.bulk': '批量操作集群',
    'rule.create': '新建规则',
    'rule.update': '修改规则',
    'rule.delete': '删除规则',
    'rule.bulk': '批量操作规则',
  };

  function auditTarget(entry) {
    if (!entry.target) return '';
    // A bulk request lists its ids; the names would not fit a table cell, and
    // the count is what tells an operator how big the change was.
    if (entry.action === 'cluster.bulk' || entry.action === 'rule.bulk') {
      const count = entry.target.split(',').length;
      return count + (entry.action === 'cluster.bulk' ? ' 个集群' : ' 条规则');
    }
    const cluster = clusterByID(entry.target);
    if (cluster) return cluster.name;
    const rule = state.rules.find((item) => item.id === entry.target);
    return rule ? rule.name : entry.target;
  }

  function renderAudit() {
    if (state.auditError) {
      setHTML(el.auditBody, '<div class="empty"><p>' + esc(state.auditError) + '</p></div>');
      return;
    }
    if (!state.audit.length) {
      setHTML(el.auditBody, '<div class="empty"><p>还没有变更记录。</p></div>');
      return;
    }
    const rows = state.audit.map((entry) => {
      // A bulk request answers 200 when some of its objects changed, so the
      // status alone would call a half-applied batch a success.
      const counts = /^(\d+) of (\d+) succeeded/.exec(entry.detail || '');
      const partial = entry.ok && counts &&
        (Number(counts[1]) < Number(counts[2]) || /failed to restart/.test(entry.detail));
      const result = !entry.ok
        ? '<span class="tag tag-fail">失败 ' + esc(entry.status) + '</span>'
        : partial
          ? '<span class="tag tag-warn">部分成功</span>'
          : '<span class="tag tag-ok">成功</span>';
      const detail = entry.detail
        ? '<div class="audit-detail">' + esc(zh(entry.detail)) + '</div>'
        : '';
      return (
        '<tr><td class="num" data-label="时间">' + esc(fmtDate(entry.time)) + '</td>' +
        '<td data-label="操作">' + esc(AUDIT_LABEL[entry.action] || entry.action) + '</td>' +
        '<td data-label="对象">' + esc(auditTarget(entry) || '—') + '</td>' +
        '<td data-label="结果">' + result + detail + '</td>' +
        '<td class="mono" data-label="来源">' + esc(entry.remoteAddr || '—') + '</td></tr>'
      );
    }).join('');
    setHTML(
      el.auditBody,
      '<div class="table-wrap"><table><thead><tr><th class="num">时间</th><th>操作</th><th>对象</th><th>结果</th><th>来源</th>' +
      '</tr></thead><tbody>' + rows + '</tbody></table></div>'
    );
  }

  let auditLoading = false;

  async function loadAudit() {
    if (auditLoading) return;
    auditLoading = true;
    setHTML(el.auditBody, '<div class="empty"><p>正在加载…</p></div>');
    try {
      const data = await api('/api/audit?limit=200');
      state.audit = data && Array.isArray(data.entries) ? data.entries : [];
      state.auditError = '';
    } catch (err) {
      state.audit = [];
      state.auditError = err.needsToken ? '需要访问令牌。' : err.message || '加载失败';
    } finally {
      auditLoading = false;
      renderAudit();
    }
  }

  function openLog() {
    renderLog();
    if (el.dlgLog.open) return;
    el.dlgLog.showModal();
    loadAudit();
  }

  function toast(text) {
    const node = document.createElement('div');
    node.className = 'toast';
    node.textContent = text;
    el.toasts.appendChild(node);
    setTimeout(() => node.remove(), 3200);
  }

  function notify(text) {
    toast(text);
    logOp(text, 'ok');
  }

  function fail(text) {
    pushAlert('error', text);
    logOp(text, 'error');
  }

  function warn(text) {
    pushAlert('warn', text);
    logOp(text, 'warn');
  }

  // ---- model helpers ----

  const STATUS_LABEL = { error: '异常', running: '运行中', disabled: '已停用', stopped: '未运行' };
  const STATUS_RANK = { error: 0, running: 1, stopped: 2, disabled: 3 };
  const NODE_STATE_LABEL = { running: '运行中', failed: '失败', stopped: '已停止', pending: '等待' };
  const KIND_LABEL = { source: '数据源', processor: '处理', sink: '写入' };

  function summaryOf(id) {
    return state.runtime.find((item) => item.clusterID === id) || null;
  }

  function clusterByID(id) {
    return state.clusters.find((item) => item.id === id) || null;
  }

  function rulesOf(id) {
    return state.rules.filter((rule) => rule.clusterID === id);
  }

  function enabledRules(id) {
    return rulesOf(id).filter((rule) => rule.enabled).length;
  }

  function isRunning(id) {
    const summary = summaryOf(id);
    return Boolean(summary && summary.running);
  }

  function clusterStatus(cluster) {
    const summary = summaryOf(cluster.id);
    if (summary && summary.error) return 'error';
    if (summary && summary.running) {
      // "Running" only means the pipeline process is alive. A cluster that cannot
      // reach Kafka or Doris is the failure an operator has to see first.
      return failingEndpoints(healthOf(cluster.id)).length ? 'error' : 'running';
    }
    return cluster.enabled ? 'stopped' : 'disabled';
  }

  const ENDPOINT_LABEL = { kafka: 'Kafka', doris: 'Doris' };

  // A zero time means "never checked". The API serialises it as year 1, which is
  // a truthy string, so it has to be read as a date to be recognised.
  function probedAt(value) {
    const t = value ? new Date(value).getTime() : 0;
    return t > 0 ? t : 0;
  }

  // While a cluster runs the server probes Kafka and Doris on its own; a stopped
  // cluster only has the result of a connection test someone asked for.
  function healthOf(id) {
    const detail = state.detail && state.detail.clusterID === id ? state.detail : null;
    const summary = summaryOf(id);
    if (detail && detail.health) return detail.health;
    if (summary && summary.health) return summary.health;
    const probe = state.probe[id];
    return probe ? probe.health : null;
  }

  function failingEndpoints(health) {
    if (!health) return [];
    return ['kafka', 'doris']
      .filter((key) => health[key] && probedAt(health[key].checkedAt) && !health[key].ok)
      .map((key) => ({ key: key, label: ENDPOINT_LABEL[key], endpoint: health[key] }));
  }

  function clusterName(id) {
    const cluster = clusterByID(id);
    return cluster ? cluster.name : id;
  }

  // One line per endpoint: an icon and a label carry the state, the text beside
  // them carries the reason.
  function endpointHTML(key, endpoint) {
    if (!endpoint || !probedAt(endpoint.checkedAt)) return '';
    const text = endpoint.ok ? endpoint.detail || '连接正常' : endpoint.error || '未知原因';
    return (
      '<div class="endpoint"><span class="status status-' + (endpoint.ok ? 'running' : 'error') + '"><span class="status-icon">' +
      statusIcon(endpoint.ok ? 'running' : 'error') + '</span>' + ENDPOINT_LABEL[key] + (endpoint.ok ? ' 可达' : ' 连不上') +
      '</span><span class="endpoint-text">' + esc(zh(text)) + '</span></div>'
    );
  }

  function endpointsHTML(health) {
    if (!health) return '';
    return endpointHTML('kafka', health.kafka) + endpointHTML('doris', health.doris);
  }

  function metricNames(rule) {
    if (rule.metrics && rule.metrics.length) return rule.metrics;
    return rule.metric ? [rule.metric] : [];
  }

  function ruleMode(rule) {
    return rule.writeMode === 'direct' ? 'direct' : 'aggregate';
  }

  // Status never relies on colour alone: every badge is an icon plus its label.
  function statusIcon(status) {
    switch (status) {
      case 'running':
        return '<svg viewBox="0 0 12 12" aria-hidden="true"><circle cx="6" cy="6" r="4.5" fill="currentColor"/></svg>';
      case 'error':
        return (
          '<svg viewBox="0 0 12 12" aria-hidden="true"><path d="M6 .8 11.6 11H.4z" fill="currentColor"/>' +
          '<rect x="5.35" y="4.2" width="1.3" height="3.6" fill="#fff"/><rect x="5.35" y="8.5" width="1.3" height="1.3" fill="#fff"/></svg>'
        );
      case 'disabled':
        return (
          '<svg viewBox="0 0 12 12" aria-hidden="true"><circle cx="6" cy="6" r="4.2" fill="none" stroke="currentColor" stroke-width="1.6"/>' +
          '<path d="M3.1 8.9 8.9 3.1" stroke="currentColor" stroke-width="1.6"/></svg>'
        );
      default:
        return '<svg viewBox="0 0 12 12" aria-hidden="true"><circle cx="6" cy="6" r="4.2" fill="none" stroke="currentColor" stroke-width="1.6"/></svg>';
    }
  }

  function statusBadge(status) {
    return '<span class="status status-' + status + '"><span class="status-icon">' + statusIcon(status) + '</span>' + STATUS_LABEL[status] + '</span>';
  }

  function nodeStateBadge(node) {
    const state = node.state || 'stopped';
    const cls = state === 'running' ? 'running' : state === 'failed' ? 'error' : 'stopped';
    return (
      '<span class="status status-' + cls + '"><span class="status-icon">' +
      (state === 'failed' ? statusIcon('error') : statusIcon(cls)) +
      '</span>' + esc(NODE_STATE_LABEL[state] || state) + '</span>'
    );
  }

  function banner(kind, title, message) {
    return (
      '<div class="banner banner-' + kind + '"><div><div class="banner-title">' + esc(title) +
      '</div><div class="banner-msg">' + esc(message) + '</div></div></div>'
    );
  }

  function nodeSum(kind, field) {
    const detail = state.detail;
    if (!detail || !detail.nodes) return 0;
    return detail.nodes.reduce(
      (total, node) => (!kind || node.kind === kind ? total + Number(node[field] || 0) : total),
      0
    );
  }

  // ---- tooltip ----

  let tipTarget = null;

  function showTip(html, x, y, target) {
    tipTarget = target || null;
    el.tip.innerHTML = html;
    el.tip.hidden = false;
    const rect = el.tip.getBoundingClientRect();
    let left = x - rect.width / 2;
    left = Math.max(8, Math.min(left, window.innerWidth - rect.width - 8));
    let top = y - rect.height - 14;
    if (top < 8) top = y + 18;
    el.tip.style.left = Math.round(left) + 'px';
    el.tip.style.top = Math.round(top) + 'px';
  }

  function hideTip() {
    tipTarget = null;
    el.tip.hidden = true;
  }

  // ---- cluster rail ----

  const CHIPS = [
    { key: 'all', label: '全部' },
    { key: 'running', label: '运行中' },
    { key: 'error', label: '异常' },
    { key: 'stopped', label: '未运行' },
    { key: 'disabled', label: '已停用' },
  ];

  function clusterMatches(cluster, query) {
    if (!query) return true;
    const hay = [
      cluster.name,
      cluster.id,
      (cluster.kafkaTopics || []).join(' '),
      cluster.dorisDatabase,
      cluster.dorisTable,
    ].join(' ').toLowerCase();
    return hay.indexOf(query.toLowerCase()) !== -1;
  }

  function visibleClusters() {
    return state.clusters
      .filter((cluster) => matchesChip(cluster, state.clusterChip))
      .filter((cluster) => clusterMatches(cluster, state.clusterQuery))
      .sort((a, b) => {
        const rank = STATUS_RANK[clusterStatus(a)] - STATUS_RANK[clusterStatus(b)];
        return rank !== 0 ? rank : a.name.localeCompare(b.name, 'zh-CN');
      });
  }

  // ---- bulk selection: one bar per kind, shown wherever the rows are ----

  function isPicked(kind, id) {
    return state.picked[kind].indexOf(id) !== -1;
  }

  function togglePicked(kind, id, on) {
    const ids = state.picked[kind];
    const at = ids.indexOf(id);
    if (on && at === -1) ids.push(id);
    if (!on && at !== -1) ids.splice(at, 1);
  }

  // A selection that outlives the rows it was made from would offer to change
  // things that are gone, so it is trimmed to what still exists on every refresh.
  function prunePicked() {
    const clusters = new Set(state.clusters.map((cluster) => cluster.id));
    const rules = new Set(state.rules.map((rule) => rule.id));
    state.picked.clusters = state.picked.clusters.filter((id) => clusters.has(id));
    state.picked.rules = state.picked.rules.filter((id) => rules.has(id));
  }

  function bulkBarHTML(kind) {
    const ids = state.picked[kind];
    if (!ids.length) return '';
    const busy = isPending('bulk:' + kind);
    const buttons = kind === 'rules'
      ? [['enable', '启用', ''], ['disable', '停用', ''], ['delete', '删除', 'danger']]
      : [['start', '启动', ''], ['stop', '停止', 'danger']];
    return (
      '<div class="bulk-bar" role="group" aria-label="批量操作"><span class="bulk-count">已选 <b>' + ids.length + '</b> ' +
      (kind === 'rules' ? '条规则' : '个集群') + '</span>' +
      buttons.map((button) =>
        '<button type="button" class="btn compact ' + button[2] + '" data-action="bulk" data-kind="' + kind +
        '" data-bulk="' + button[0] + '" data-focus-key="bulk:' + kind + ':' + button[0] + '"' + (busy ? ' disabled' : '') + '>' +
        button[1] + '</button>'
      ).join('') +
      '<button type="button" class="btn quiet compact" data-action="clear-picked" data-kind="' + kind + '"' + (busy ? ' disabled' : '') +
      '>取消</button></div>'
    );
  }

  function renderClusterBulk() {
    const list = visibleClusters();
    if (!list.length) {
      setHTML(el.clusterBulk, '');
      return;
    }
    const all = list.every((cluster) => isPicked('clusters', cluster.id));
    setHTML(
      el.clusterBulk,
      '<label class="check"><input type="checkbox" data-action="pick-all" data-kind="clusters" data-focus-key="pick-all:clusters"' +
      (all ? ' checked' : '') + '><span>全选当前列表</span></label>' + bulkBarHTML('clusters')
    );
  }

  function matchesChip(cluster, chip) {
    if (chip === 'all') return true;
    const status = clusterStatus(cluster);
    // A cluster that is running and failing matches both filters: it is still
    // running, and it is the one that needs attention. Counting it only as
    // abnormal made "运行中" read 0 while a pipeline was live.
    if (chip === 'running') return status === 'running' || (status === 'error' && isRunning(cluster.id));
    return status === chip;
  }

  function renderRail() {
    const counts = { all: state.clusters.length, running: 0, error: 0, stopped: 0, disabled: 0 };
    state.clusters.forEach((cluster) => {
      counts[clusterStatus(cluster)] += 1;
      if (clusterStatus(cluster) === 'error' && isRunning(cluster.id)) counts.running += 1;
    });
    setHTML(
      el.clusterChips,
      CHIPS.map((chip) =>
        '<button type="button" class="chip" data-action="chip" data-chip="' + chip.key + '" data-focus-key="chip:' + chip.key +
        '" aria-pressed="' + (state.clusterChip === chip.key ? 'true' : 'false') + '">' + chip.label +
        ' <span class="count">' + counts[chip.key] + '</span></button>'
      ).join('')
    );

    renderClusterBulk();
    const list = visibleClusters();
    if (!list.length) {
      const hint = state.clusters.length ? '没有符合筛选条件的集群。' : '还没有集群。先新建一个集群，再给它添加规则。';
      setHTML(el.clusterList, '<li><div class="empty"><p>' + hint + '</p></div></li>');
      return;
    }
    setHTML(
      el.clusterList,
      list.map((cluster) => {
        const status = clusterStatus(cluster);
        const summary = summaryOf(cluster.id);
        const failing = failingEndpoints(healthOf(cluster.id));
        const meta = ['规则 ' + enabledRules(cluster.id) + '/' + rulesOf(cluster.id).length + ' 启用'];
        if (failing.length) meta.push(failing.map((item) => item.label + ' 连不上').join('、'));
        else if (summary && summary.errors) meta.push('错误 ' + num(summary.errors));
        const selected = cluster.id === state.selected;
        return (
          '<li class="cluster-row"><label class="pick"><input type="checkbox" data-action="pick" data-kind="clusters" data-id="' +
          esc(cluster.id) + '" data-focus-key="pick:' + esc(cluster.id) + '"' + (isPicked('clusters', cluster.id) ? ' checked' : '') +
          ' aria-label="选择集群 ' + esc(cluster.name) + '"></label>' +
          '<button type="button" class="cluster-item' + (selected ? ' is-selected' : '') +
          '" data-action="select-cluster" data-id="' + esc(cluster.id) + '" data-focus-key="cluster:' + esc(cluster.id) + '"' +
          (selected ? ' aria-current="true"' : '') + '>' +
          '<span class="ci-top"><span class="ci-name">' + esc(cluster.name) + '</span>' + statusBadge(status) + '</span>' +
          '<span class="ci-flow"><span>' + esc((cluster.kafkaTopics || []).join(', ') || '—') + '</span>' +
          '<span class="ci-arrow" aria-hidden="true">→</span><span>' + esc(cluster.dorisDatabase + '.' + cluster.dorisTable) + '</span></span>' +
          '<span class="ci-meta">' + meta.join(' · ') + '</span></button></li>'
        );
      }).join('')
    );
  }

  // ---- detail header: only the actions that make sense in the current state ----

  function startBlocker(cluster) {
    if (!cluster.enabled) return '集群已停用，启用后才能启动。';
    if (!enabledRules(cluster.id)) return '还没有启用的规则，至少启用一条才能启动。';
    return '';
  }

  function actionButton(action, id, label, cls, pendingLabel, disabled, title) {
    const key = action + ':' + id;
    const busy = isPending(key);
    return (
      '<button type="button" class="btn ' + cls + '" data-action="' + action + '" data-id="' + esc(id) +
      '" data-focus-key="' + esc(key) + '"' + (busy || disabled ? ' disabled' : '') +
      (title ? ' title="' + esc(title) + '"' : '') + '>' + (busy ? pendingLabel : label) + '</button>'
    );
  }

  // A healthy cluster with nothing flowing is a normal state, but in the counters
  // it looks exactly like a broken one. The banner says which of the two it is.
  function idleFor(id) {
    const detail = state.detail && state.detail.clusterID === id ? state.detail : null;
    if (!detail || !detail.traffic || detail.traffic.in || detail.traffic.out) return false;
    const samples = seriesOf(id);
    if (samples.length < 2) return false;
    return samples[samples.length - 1].t - samples[0].t >= 120000;
  }

  function renderDetailHead(cluster) {
    const status = clusterStatus(cluster);
    const running = isRunning(cluster.id);
    const blocker = startBlocker(cluster);
    let actions = '';
    if (running) {
      actions += actionButton('stop-cluster', cluster.id, '停止', '', '停止中…');
      actions += actionButton('restart-cluster', cluster.id, '重启', '', '重启中…');
    } else {
      actions += actionButton('test-cluster', cluster.id, '测试连接', '', '测试中…');
      actions += actionButton('start-cluster', cluster.id, '启动', 'primary', '启动中…', Boolean(blocker), blocker);
    }
    actions += actionButton('edit-cluster', cluster.id, '编辑配置', '', '处理中…');
    actions += actionButton('delete-cluster', cluster.id, '删除', 'quiet danger', '删除中…');

    const summary = summaryOf(cluster.id);
    const failing = running ? failingEndpoints(healthOf(cluster.id)) : [];
    let banners = '';
    if (summary && summary.error) {
      banners += banner('error', '运行出错', zh(summary.error));
    } else if (failing.length) {
      failing.forEach((item) => {
        const last = probedAt(item.endpoint.lastSuccess);
        banners += banner(
          'error',
          '连不上 ' + item.label,
          zh(item.endpoint.error || '未知原因') + (last ? '。上次连上是 ' + fmtTime(last) + '。' : '。')
        );
      });
    } else if (running && idleFor(cluster.id)) {
      banners += banner('info', '运行正常，暂无数据', 'Kafka 和 Doris 都能连上，但这个集群最近几分钟没有消费到消息，也没有写入。');
    }
    if (!cluster.enabled) banners += banner('info', '集群已停用', '配置保留，但不会启动。启用后可以重新启动。');
    else if (!running && blocker) banners += banner('warn', '暂时无法启动', blocker);
    if (!running && state.probe[cluster.id]) {
      banners += '<div class="probe" data-region="probe">' + endpointsHTML(state.probe[cluster.id].health) + '</div>';
    }

    setHTML(
      el.detailHead,
      '<div class="detail-head"><button type="button" class="back-link" data-action="back-to-list">' +
      '<span aria-hidden="true">‹</span> 集群列表</button><div class="dh-top"><div class="dh-title"><h1>' + esc(cluster.name) + '</h1>' +
      statusBadge(status) + '<span class="id-chip">' + esc(cluster.id) + '</span></div>' +
      '<div class="dh-actions">' + actions + '</div></div>' + banners + '</div>'
    );
  }

  // ---- flow strip ----

  function seriesOf(id) {
    return state.series[id] || [];
  }

  function currentRates(id) {
    const samples = seriesOf(id);
    return samples.length ? samples[samples.length - 1] : { in: 0, mid: 0, out: 0 };
  }

  // The chart is the server's history, not this page's memory: a refresh or a
  // second browser starts from the same ten minutes instead of an empty chart,
  // and the rates are the ones the sampler computed from the runtime counters.
  async function loadHistory(id) {
    if (!id) return;
    try {
      const data = await api('/api/clusters/' + encodeURIComponent(id) + '/runtime/history');
      const cutoff = Date.now() - HISTORY_MS - POLL_MS;
      state.series[id] = (data && Array.isArray(data.samples) ? data.samples : [])
        .map((sample) => ({
          t: new Date(sample.t).getTime(),
          running: Boolean(sample.running),
          in: Number(sample.in || 0),
          mid: Number(sample.mid || 0),
          out: Number(sample.out || 0),
          errors: Number(sample.errors || 0),
        }))
        .filter((sample) => !isNaN(sample.t) && sample.t >= cutoff);
    } catch (err) {
      // A cluster that was deleted in the meantime answers 404: keep what the
      // chart had rather than failing the whole refresh.
    }
  }

  function renderFlow(cluster) {
    const running = isRunning(cluster.id);
    const rates = currentRates(cluster.id);
    const rules = rulesOf(cluster.id);
    const aggregate = rules.filter((rule) => ruleMode(rule) === 'aggregate').length;
    const direct = rules.length - aggregate;
    const station = (eyebrow, main, sub, value, unit, key) =>
      '<div class="station"><div class="station-eyebrow">' + eyebrow + '</div>' +
      '<div class="station-main">' + esc(main) + '</div><div class="station-sub">' + esc(sub) + '</div>' +
      '<div class="station-rate"><span class="num">' + (running ? rate(value) : '—') +
      '</span><span class="unit">' + unit + '</span></div>' +
      (running && key ? endpointHTML(key, health && health[key]) : '') + '</div>';
    const arrow =
      '<svg class="flow-arrow" viewBox="0 0 56 12" aria-hidden="true"><path class="line" d="M1 6h47"/>' +
      '<path class="head" d="M47 1.5 55 6l-8 4.5z"/></svg>';
    const kafkaSub = ['消费组 ' + (cluster.kafkaConsumerGroup || '—')];
    if (cluster.kafkaClientID) kafkaSub.push('client ' + cluster.kafkaClientID);
    const dorisSub = ['FE ' + (cluster.dorisFEURL || '—')];
    if (cluster.dorisUser) dorisSub.push('用户 ' + cluster.dorisUser);
    const health = running ? healthOf(cluster.id) : null;
    setHTML(
      el.stations,
      station('Kafka · 消费', (cluster.kafkaTopics || []).join(', ') || '—', kafkaSub.join(' · '), rates.in, '消息/秒', 'kafka') + arrow +
      station('规则 · 处理', enabledRules(cluster.id) + ' / ' + rules.length + ' 条规则启用', '聚合 ' + aggregate + ' · 直写 ' + direct, rates.mid, '指标点/秒', '') + arrow +
      station('Doris · 写入', cluster.dorisDatabase + '.' + cluster.dorisTable, dorisSub.join(' · '), rates.out, '行/秒', 'doris')
    );
    el.stations.closest('.flow').classList.toggle('is-running', running);
  }

  function renderFigures(cluster) {
    const running = isRunning(cluster.id);
    const detail = state.detail && state.detail.clusterID === cluster.id ? state.detail : null;
    const traffic = detail && detail.traffic ? detail.traffic : null;
    const count = (field, fallback) => (running ? num(traffic ? traffic[field] : fallback) : '—');
    const rows = [
      ['累计消费', count('in', nodeSum('source', 'out'))],
      ['累计写入', count('out', nodeSum('sink', 'out'))],
      ['错误', count('errors', nodeSum('', 'errors'))],
      ['队列深度', running && detail && detail.totals ? num(detail.totals.queueDepth) : '—'],
    ];
    setHTML(
      el.figures,
      rows.map((row) => '<div><dt>' + row[0] + '</dt><dd>' + row[1] + '</dd></div>').join('')
    );
  }

  // ---- throughput chart ----

  const SPARK = { w: 720, h: 150, left: 44, right: 14, top: 10, bottom: 24 };
  const NICE_STEPS = [1, 1.2, 1.5, 2, 2.5, 3, 4, 5, 6, 8, 10];

  function niceMax(value) {
    if (value <= 0) return 1;
    const magnitude = Math.pow(10, Math.floor(Math.log10(value)));
    const fraction = value / magnitude;
    const step = NICE_STEPS.find((candidate) => candidate >= fraction) || 10;
    return step * magnitude;
  }

  function tickLabel(value) {
    return String(Math.round(value * 100) / 100);
  }

  function sparkGeometry(samples) {
    const now = Date.now();
    const plotW = SPARK.w - SPARK.left - SPARK.right;
    const plotH = SPARK.h - SPARK.top - SPARK.bottom;
    let peak = 0;
    samples.forEach((sample) => {
      peak = Math.max(peak, sample.in, sample.out);
    });
    const max = niceMax(peak);
    return {
      now: now,
      max: max,
      x: (t) => SPARK.left + ((t - (now - HISTORY_MS)) / HISTORY_MS) * plotW,
      y: (v) => SPARK.top + plotH - (v / max) * plotH,
    };
  }

  function sparkTable(samples) {
    const rows = samples.slice().reverse().slice(0, 120).map((sample) =>
      '<tr><td class="num" data-label="时间">' + esc(fmtTime(sample.t)) + '</td>' +
      '<td class="num" data-label="入站 消息/秒">' + rate(sample.in) + '</td>' +
      '<td class="num" data-label="指标点/秒">' + rate(sample.mid) + '</td>' +
      '<td class="num" data-label="出站 行/秒">' + rate(sample.out) + '</td>' +
      '<td class="num" data-label="错误/秒">' + rate(sample.errors) + '</td></tr>'
    );
    return (
      '<div class="table-wrap" data-scroll="spark-table"><table><thead><tr><th class="num">时间</th>' +
      '<th class="num">入站 消息/秒</th><th class="num">指标点/秒</th><th class="num">出站 行/秒</th><th class="num">错误/秒</th>' +
      '</tr></thead><tbody>' +
      (rows.length ? rows.join('') : '<tr><td colspan="5">暂无数据</td></tr>') + '</tbody></table></div>'
    );
  }

  function renderSpark(cluster) {
    const samples = seriesOf(cluster.id);
    const latest = samples.length ? samples[samples.length - 1] : null;
    setHTML(
      el.sparkLegend,
      '<span class="legend-item"><span class="legend-key in"></span>入站 消息 <span class="legend-value">' +
      (latest ? rate(latest.in) : '—') + '</span></span>' +
      '<span class="legend-item"><span class="legend-key out"></span>出站 行 <span class="legend-value">' +
      (latest ? rate(latest.out) : '—') + '</span></span>'
    );
    setHTML(el.sparkTableBody, sparkTable(samples));
    if (samples.length < 2) {
      setHTML(
        el.spark,
        '<div class="spark-empty">' + (isRunning(cluster.id) ? '正在采集流量数据…' : '集群未运行，没有流量数据。') + '</div>'
      );
      hideTip();
      return;
    }
    // The drawing is in CSS pixels, so a narrow screen gets its own size instead
    // of a shrunk copy of the wide one: the axis labels stay at 11px either way.
    const boxWidth = Math.round(el.spark.clientWidth);
    if (boxWidth > 0) {
      SPARK.w = Math.max(280, boxWidth);
      SPARK.h = SPARK.w < 480 ? 190 : 150;
    }
    const geo = sparkGeometry(samples);
    const bottom = SPARK.top + (SPARK.h - SPARK.top - SPARK.bottom);
    const grid = [0, geo.max / 2, geo.max].map((value) =>
      '<line class="' + (value === 0 ? 'axis' : 'grid') + '" x1="' + SPARK.left + '" x2="' + (SPARK.w - SPARK.right) +
      '" y1="' + geo.y(value).toFixed(1) + '" y2="' + geo.y(value).toFixed(1) + '"/>' +
      '<text class="tick" x="' + (SPARK.left - 8) + '" y="' + (geo.y(value) + 4).toFixed(1) + '" text-anchor="end">' +
      tickLabel(value) + '</text>'
    ).join('');
    const timeTicks = [
      [geo.now - HISTORY_MS, '10 分钟前', 'start'],
      [geo.now - HISTORY_MS / 2, '5 分钟前', 'middle'],
      [geo.now, '现在', 'end'],
    ].map((tick) =>
      '<text class="tick" x="' + geo.x(tick[0]).toFixed(1) + '" y="' + (SPARK.h - 6) + '" text-anchor="' + tick[2] + '">' +
      tick[1] + '</text>'
    ).join('');
    const path = (field) => samples.map((sample, index) =>
      (index ? 'L' : 'M') + geo.x(sample.t).toFixed(1) + ' ' + geo.y(sample[field]).toFixed(1)
    ).join(' ');
    const last = samples[samples.length - 1];
    const dots =
      '<circle class="dot-in end" cx="' + geo.x(last.t).toFixed(1) + '" cy="' + geo.y(last.in).toFixed(1) + '" r="4"/>' +
      '<circle class="dot-out end" cx="' + geo.x(last.t).toFixed(1) + '" cy="' + geo.y(last.out).toFixed(1) + '" r="4"/>';
    setHTML(
      el.spark,
      '<svg viewBox="0 0 ' + SPARK.w + ' ' + SPARK.h + '" role="img" tabindex="0" data-focus-key="spark" data-action="spark-keys" ' +
      'aria-label="入站消息与出站行数折线图，最近 10 分钟，单位每秒">' + grid + timeTicks +
      '<path class="line line-in" d="' + path('in') + '"/><path class="line line-out" d="' + path('out') + '"/>' +
      dots + '<g data-region="xhair"></g></svg>'
    );
    drawCrosshair();
  }

  function drawCrosshair() {
    const group = el.spark.querySelector('[data-region="xhair"]');
    const svg = el.spark.querySelector('svg');
    const samples = state.selected ? seriesOf(state.selected) : [];
    // A chart that is not on screen (other view, hidden tab) has no box to point
    // at, so there is nothing to draw a crosshair on and nothing to keep a tip for.
    if (!group || !svg || !samples.length || !svg.getClientRects().length) {
      if (tipTarget === 'spark') hideTip();
      return;
    }
    let index = state.sparkIndex;
    if (state.sparkHover !== null) {
      const t = Date.now() - HISTORY_MS + state.sparkHover * HISTORY_MS;
      index = 0;
      samples.forEach((sample, i) => {
        if (Math.abs(sample.t - t) < Math.abs(samples[index].t - t)) index = i;
      });
    }
    if (index === null || index === undefined) {
      group.innerHTML = '';
      if (tipTarget === 'spark') hideTip();
      return;
    }
    index = Math.max(0, Math.min(index, samples.length - 1));
    const sample = samples[index];
    const geo = sparkGeometry(samples);
    const x = geo.x(sample.t);
    group.innerHTML =
      '<line class="xhair" x1="' + x.toFixed(1) + '" x2="' + x.toFixed(1) + '" y1="' + SPARK.top +
      '" y2="' + (SPARK.h - SPARK.bottom) + '"/>' +
      '<circle class="dot-in end" cx="' + x.toFixed(1) + '" cy="' + geo.y(sample.in).toFixed(1) + '" r="4"/>' +
      '<circle class="dot-out end" cx="' + x.toFixed(1) + '" cy="' + geo.y(sample.out).toFixed(1) + '" r="4"/>';
    const rect = svg.getBoundingClientRect();
    showTip(
      '<div class="tip-title">' + esc(fmtTime(sample.t)) + '</div>' +
      '<div class="tip-row"><span class="tip-key in"></span><span class="tip-label">入站 消息</span><span class="tip-val">' +
      rate(sample.in) + '</span></div>' +
      '<div class="tip-row"><span class="tip-key out"></span><span class="tip-label">出站 行</span><span class="tip-val">' +
      rate(sample.out) + '</span></div>',
      rect.left + (x / SPARK.w) * rect.width,
      rect.top + (geo.y(Math.max(sample.in, sample.out)) / SPARK.h) * rect.height,
      'spark'
    );
  }

  // ---- detail tabs ----

  const TABS = [
    { key: 'runtime', label: '运行态' },
    { key: 'rules', label: '规则' },
    { key: 'config', label: '配置' },
  ];

  function renderTabs(cluster) {
    setHTML(
      el.tabs,
      TABS.map((tab) => {
        const label = tab.label + (tab.key === 'rules' ? ' <span class="count">' + rulesOf(cluster.id).length + '</span>' : '');
        return (
          '<button type="button" class="tab" data-action="tab" data-tab="' + tab.key + '" data-focus-key="tab:' + tab.key +
          '" aria-current="' + (state.tab === tab.key ? 'true' : 'false') + '">' + label + '</button>'
        );
      }).join('')
    );
  }

  function compact(value) {
    const n = Number(value || 0);
    if (n >= 1e9) return (n / 1e9).toFixed(1) + 'B';
    if (n >= 1e6) return (n / 1e6).toFixed(1) + 'M';
    if (n >= 1e4) return (n / 1e3).toFixed(1) + 'K';
    return num(n);
  }

  function queueLevel(node) {
    const size = Number(node.queueSize || 0);
    const depth = Number(node.queueDepth || 0);
    if (!size) return depth > 0 ? 'crit' : '';
    const ratio = depth / size;
    return ratio >= 0.9 ? 'crit' : ratio >= 0.6 ? 'warn' : '';
  }

  // The fill width is applied through the CSSOM afterwards: the page's CSP pins
  // style-src to one hash, which inline style attributes would not match.
  function applyMeters(root) {
    root.querySelectorAll('.meter-fill[data-pct]').forEach((fill) => {
      fill.style.setProperty('--pct', fill.getAttribute('data-pct') + '%');
    });
  }

  function meter(node) {
    const size = Number(node.queueSize || 0);
    const depth = Number(node.queueDepth || 0);
    const pct = size > 0 ? Math.min(100, Math.round((depth / size) * 100)) : 0;
    return (
      '<span class="meter" data-level="' + queueLevel(node) + '" role="img" aria-label="队列深度 ' + depth + ' / ' + size +
      '"><span class="meter-fill" data-pct="' + pct + '"></span></span> <span class="mono">' + num(depth) + ' / ' + num(size) + '</span>'
    );
  }

  function nodeTable(nodes) {
    const rows = nodes.map((node) => {
      const errors = Number(node.errors || 0);
      return (
        '<tr><td data-label="节点"><div class="cell-main mono">' + esc(node.name) + '</div>' +
        (node.lastError ? '<div class="cell-sub">' + esc(zh(node.lastError)) + '</div>' : '') + '</td>' +
        '<td data-label="类型">' + esc(KIND_LABEL[node.kind] || node.kind) + '</td>' +
        '<td data-label="状态">' + nodeStateBadge(node) + '</td>' +
        '<td class="num" data-label="输入">' + num(node.in) + '</td><td class="num" data-label="输出">' + num(node.out) + '</td>' +
        '<td class="num" data-label="错误">' + (errors ? '<span class="text-crit">' + num(errors) + '</span>' : '0') + '</td>' +
        '<td data-label="队列">' + meter(node) + '</td>' +
        '<td class="num" data-label="并行度">' + num(node.parallelism) + '</td></tr>'
      );
    }).join('');
    return (
      '<div class="table-wrap" data-scroll="nodes"><table><thead><tr><th>节点</th><th>类型</th><th>状态</th>' +
      '<th class="num">输入</th><th class="num">输出</th><th class="num">错误</th><th>队列</th><th class="num">并行度</th>' +
      '</tr></thead><tbody>' + rows + '</tbody></table></div>'
    );
  }

  function edgeTable(edges) {
    const rows = edges.map((edge) =>
      '<tr><td class="mono" data-label="上游">' + esc(edge.from) + '</td><td class="mono" data-label="下游">' + esc(edge.to) +
      '</td><td data-label="分发方式">' + esc(edge.mode || '—') + '</td><td class="mono" data-label="哈希键">' + esc(edge.hashKey || '—') + '</td></tr>'
    ).join('');
    return (
      '<div class="table-wrap" data-scroll="edges"><table><thead><tr><th>上游</th><th>下游</th><th>分发方式</th>' +
      '<th>哈希键</th></tr></thead><tbody>' + (rows || '<tr><td colspan="4">没有连线</td></tr>') + '</tbody></table></div>'
    );
  }

  // ---- topology ----

  const TOPO = { boxW: 216, boxH: 96, gapX: 56, gapY: 20, gapLayer: 36, pad: 16, meterW: 128, minScale: 0.85 };

  function truncate(text, limit) {
    const value = String(text || '');
    return value.length > limit ? value.slice(0, limit - 1) + '…' : value;
  }

  // Columns come from the longest path through the graph; rows inside a column are
  // then ordered by the average row of their neighbours so edges cross less. The
  // same layering is drawn left to right, or top to bottom when the panel is too
  // narrow for a row of layers to stay readable.
  function layoutTopology(nodes, edges, vertical) {
    const names = new Set(nodes.map((node) => node.name));
    const layer = new Map(nodes.map((node) => [node.name, 0]));
    for (let pass = 0, changed = true; changed && pass <= nodes.length; pass++) {
      changed = false;
      edges.forEach((edge) => {
        if (!names.has(edge.from) || !names.has(edge.to)) return;
        const next = layer.get(edge.from) + 1;
        if (next > layer.get(edge.to)) {
          layer.set(edge.to, next);
          changed = true;
        }
      });
    }
    const columns = new Map();
    nodes.forEach((node) => {
      const depth = layer.get(node.name);
      if (!columns.has(depth)) columns.set(depth, []);
      columns.get(depth).push(node);
    });
    const depths = Array.from(columns.keys()).sort((a, b) => a - b);
    const row = new Map();
    depths.forEach((depth) => {
      columns.get(depth).sort((a, b) => a.name.localeCompare(b.name));
      columns.get(depth).forEach((node, index) => row.set(node.name, index));
    });
    for (let sweep = 0; sweep < 3; sweep++) {
      depths.forEach((depth) => {
        const score = (node) => {
          const neighbours = edges.filter((edge) =>
            depth === 0 ? edge.from === node.name : edge.to === node.name
          );
          const rows = neighbours
            .map((edge) => (depth === 0 ? row.get(edge.to) : row.get(edge.from)))
            .filter((value) => value !== undefined);
          if (!rows.length) return row.get(node.name);
          return rows.reduce((sum, value) => sum + value, 0) / rows.length;
        };
        columns.get(depth).sort((a, b) => score(a) - score(b) || row.get(a.name) - row.get(b.name));
        columns.get(depth).forEach((node, index) => row.set(node.name, index));
      });
    }
    let rowsMax = 1;
    columns.forEach((list) => {
      rowsMax = Math.max(rowsMax, list.length);
    });
    const totalH = rowsMax * TOPO.boxH + (rowsMax - 1) * TOPO.gapY;
    const totalW = rowsMax * TOPO.boxW + (rowsMax - 1) * TOPO.gapX;
    const pos = new Map();
    depths.forEach((depth) => {
      const list = columns.get(depth);
      const columnH = list.length * TOPO.boxH + (list.length - 1) * TOPO.gapY;
      const columnW = list.length * TOPO.boxW + (list.length - 1) * TOPO.gapX;
      let y = TOPO.pad + (totalH - columnH) / 2;
      let x = TOPO.pad + (totalW - columnW) / 2;
      list.forEach((node) => {
        pos.set(
          node.name,
          vertical
            ? { x: x, y: TOPO.pad + depth * (TOPO.boxH + TOPO.gapLayer) }
            : { x: TOPO.pad + depth * (TOPO.boxW + TOPO.gapX), y: y }
        );
        x += TOPO.boxW + TOPO.gapX;
        y += TOPO.boxH + TOPO.gapY;
      });
    });
    if (vertical) {
      return {
        pos: pos,
        width: TOPO.pad * 2 + totalW,
        height: TOPO.pad * 2 + depths.length * TOPO.boxH + Math.max(0, depths.length - 1) * TOPO.gapLayer,
      };
    }
    return {
      pos: pos,
      width: TOPO.pad * 2 + depths.length * TOPO.boxW + Math.max(0, depths.length - 1) * TOPO.gapX,
      height: TOPO.pad * 2 + totalH,
    };
  }

  function nodeLabel(node) {
    return (
      node.name + '，' + (KIND_LABEL[node.kind] || node.kind) + '，' + (NODE_STATE_LABEL[node.state] || node.state) +
      '，输入 ' + num(node.in) + '，输出 ' + num(node.out) + '，错误 ' + num(node.errors) +
      '，队列深度 ' + num(node.queueDepth) + ' / ' + num(node.queueSize) +
      (node.lastError ? '，最近错误 ' + node.lastError : '')
    );
  }

  function nodeCountText(node) {
    return '入 ' + compact(node.in) + ' · 出 ' + compact(node.out) + ' · 错 ' + compact(node.errors);
  }

  function nodeQueueText(node) {
    return '队列 ' + compact(node.queueDepth) + ' / ' + compact(node.queueSize);
  }

  function nodeMeterWidth(node) {
    const size = Number(node.queueSize || 0);
    const depth = Number(node.queueDepth || 0);
    return (size > 0 ? Math.min(1, depth / size) : 0) * TOPO.meterW;
  }

  function topologySVG(nodes, edges, available, vertical) {
    const layout = layoutTopology(nodes, edges, vertical);
    const seen = new Set();
    const paths = edges.filter((edge) => {
      if (!layout.pos.has(edge.from) || !layout.pos.has(edge.to)) return false;
      const key = edge.from + '>' + edge.to;
      if (seen.has(key)) return false;
      seen.add(key);
      return true;
    }).map((edge) => {
      const from = layout.pos.get(edge.from);
      const to = layout.pos.get(edge.to);
      if (vertical) {
        const vx1 = from.x + TOPO.boxW / 2;
        const vy1 = from.y + TOPO.boxH;
        const vx2 = to.x + TOPO.boxW / 2;
        const vy2 = to.y;
        const vbend = Math.max(16, (vy2 - vy1) / 2);
        return (
          '<path class="tedge" d="M' + vx1 + ' ' + vy1 + ' C' + vx1 + ' ' + (vy1 + vbend) + ' ' + vx2 + ' ' + (vy2 - vbend) +
          ' ' + vx2 + ' ' + (vy2 - 8) + '"/>' +
          '<path class="tedge-head" d="M' + (vx2 - 4) + ' ' + (vy2 - 8) + 'L' + vx2 + ' ' + vy2 + 'L' + (vx2 + 4) + ' ' + (vy2 - 8) + 'z"/>'
        );
      }
      const x1 = from.x + TOPO.boxW;
      const y1 = from.y + TOPO.boxH / 2;
      const x2 = to.x;
      const y2 = to.y + TOPO.boxH / 2;
      const bend = Math.max(24, (x2 - x1) / 2);
      return (
        '<path class="tedge" d="M' + x1 + ' ' + y1 + ' C' + (x1 + bend) + ' ' + y1 + ' ' + (x2 - bend) + ' ' + y2 + ' ' + (x2 - 8) + ' ' + y2 + '"/>' +
        '<path class="tedge-head" d="M' + (x2 - 8) + ' ' + (y2 - 4) + 'L' + x2 + ' ' + y2 + 'L' + (x2 - 8) + ' ' + (y2 + 4) + 'z"/>'
      );
    }).join('');
    const boxes = nodes.map((node) => {
      const at = layout.pos.get(node.name);
      const level = queueLevel(node);
      const state = node.state || 'stopped';
      return (
        '<g class="tnode is-' + esc(state) + '" tabindex="0" role="img" aria-label="' + esc(nodeLabel(node)) +
        '" data-node="' + esc(node.name) + '" transform="translate(' + at.x + ' ' + at.y + ')">' +
        '<rect class="tnode-box" width="' + TOPO.boxW + '" height="' + TOPO.boxH + '" rx="6"/>' +
        '<circle class="tnode-dot is-' + esc(state) + '" cx="14" cy="17" r="4"/>' +
        '<text class="tnode-name" x="24" y="21">' + esc(truncate(node.name, 25)) + '</text>' +
        '<text class="tnode-meta" x="12" y="40" data-f="meta">' + esc(KIND_LABEL[node.kind] || node.kind) + ' · ' +
        esc(NODE_STATE_LABEL[state] || state) + '</text>' +
        '<text class="tnode-meta" x="12" y="57" data-f="count">' + esc(nodeCountText(node)) + '</text>' +
        '<rect class="meter-track' + (level ? ' is-' + level : '') + '" x="12" y="67" width="' + TOPO.meterW + '" height="6" rx="3"/>' +
        '<rect class="meter-fill' + (level ? ' is-' + level : '') + '" x="12" y="67" width="' + nodeMeterWidth(node).toFixed(1) +
        '" height="6" rx="3" data-f="meter"/>' +
        '<text class="tnode-queue" x="12" y="88" data-f="queue">' + esc(nodeQueueText(node)) + '</text></g>'
      );
    }).join('');
    // Shrink a graph that is a little wider than the panel so the whole flow is
    // visible, but never below a width where the node text stays readable: past
    // that the panel scrolls instead of turning the numbers into a blur.
    const scale = Math.min(1, Math.max(available, layout.width * TOPO.minScale) / layout.width);
    const width = Math.round(layout.width * scale);
    const height = Math.round(layout.height * scale);
    return (
      '<svg width="' + width + '" height="' + height + '" viewBox="0 0 ' + layout.width + ' ' + layout.height +
      '" role="group" aria-label="处理拓扑">' + paths + boxes + '</svg>'
    );
  }

  function nodeTip(node) {
    const rows = [
      ['类型', KIND_LABEL[node.kind] || node.kind],
      ['状态', NODE_STATE_LABEL[node.state] || node.state],
      ['输入 / 输出', num(node.in) + ' / ' + num(node.out)],
      ['错误', num(node.errors)],
      ['队列', num(node.queueDepth) + ' / ' + num(node.queueSize)],
      ['并行度', num(node.parallelism)],
    ];
    const labels = node.labels || {};
    Object.keys(labels).forEach((key) => rows.push([key, labels[key]]));
    let html = '<div class="tip-title">' + esc(node.name) + '</div>';
    rows.forEach((row) => {
      html += '<div class="tip-row"><span class="tip-label">' + esc(row[0]) + '</span><span class="tip-val">' + esc(row[1]) + '</span></div>';
    });
    if (node.lastError) html += '<div class="tip-msg">' + esc(node.lastError) + '</div>';
    return html;
  }

  function showNodeTip(target) {
    const detail = state.detail;
    const node = detail && detail.nodes ? detail.nodes.find((item) => item.name === target.getAttribute('data-node')) : null;
    if (!node) {
      hideTip();
      return;
    }
    const rect = target.getBoundingClientRect();
    showTip(nodeTip(node), rect.left + rect.width / 2, rect.top, target);
  }

  // The drawing is rebuilt only when its shape changes; otherwise the numbers
  // inside it are updated in place so a hovered or focused node survives a poll.
  function renderTopology(nodes, edges) {
    const host = el.tabPanel.querySelector('[data-region="topo"]');
    if (!host) return;
    if (tipTarget && tipTarget !== 'spark' && !document.contains(tipTarget)) hideTip();
    const available = Math.max(0, host.clientWidth - 32);
    const vertical = layoutTopology(nodes, edges, false).width * TOPO.minScale > available;
    const signature = JSON.stringify([
      vertical,
      nodes.map((node) => [node.name, node.kind, node.state, queueLevel(node), node.queueSize]),
      edges.map((edge) => [edge.from, edge.to]),
    ]);
    if (signature !== state.topoSig || !host.firstChild) {
      state.topoSig = signature;
      setHTML(host, topologySVG(nodes, edges, available, vertical));
      return;
    }
    const byName = new Map(nodes.map((node) => [node.name, node]));
    host.querySelectorAll('.tnode').forEach((group) => {
      const node = byName.get(group.getAttribute('data-node'));
      if (!node) return;
      group.setAttribute('aria-label', nodeLabel(node));
      group.querySelector('[data-f="meta"]').textContent =
        (KIND_LABEL[node.kind] || node.kind) + ' · ' + (NODE_STATE_LABEL[node.state] || node.state);
      group.querySelector('[data-f="count"]').textContent = nodeCountText(node);
      group.querySelector('[data-f="queue"]').textContent = nodeQueueText(node);
      group.querySelector('[data-f="meter"]').setAttribute('width', nodeMeterWidth(node).toFixed(1));
    });
    if (tipTarget && tipTarget !== 'spark' && host.contains(tipTarget)) showNodeTip(tipTarget);
  }

  // ---- rules: one table for the cluster tab and for the all-rules view ----

  function switchHTML(action, id, checked, disabled, label) {
    return (
      '<label class="switch"><input type="checkbox" role="switch" data-action="' + action + '" data-id="' + esc(id) +
      '" data-focus-key="' + esc(action + ':' + id) + '"' + (checked ? ' checked' : '') + (disabled ? ' disabled' : '') +
      ' aria-label="' + esc(label) + '"><span class="switch-track"></span></label>'
    );
  }

  function ruleWindowText(rule) {
    if (ruleMode(rule) === 'direct') return '直接映射宽表';
    let text = (rule.aggregation || 'sum') + ' · ';
    text += rule.windowType === 'sliding'
      ? '滑动 ' + rule.windowSize + ' / 步长 ' + rule.windowSlide
      : '滚动 ' + rule.windowSize;
    if (rule.delay) text += ' · 延迟 ' + rule.delay;
    return text;
  }

  function ruleTable(rules, scope) {
    state.tables[scope] = rules.map((rule) => rule.id);
    const all = rules.length > 0 && rules.every((rule) => isPicked('rules', rule.id));
    const rows = rules.map((rule) => {
      const mode = ruleMode(rule);
      return (
        '<tr><td class="pick-cell" data-label="选择"><input type="checkbox" data-action="pick" data-kind="rules" data-id="' + esc(rule.id) +
        '" data-focus-key="pick:rule:' + esc(rule.id) + '"' + (isPicked('rules', rule.id) ? ' checked' : '') +
        ' aria-label="选择规则 ' + esc(rule.name) + '"></td>' +
        '<td data-label="名称"><div class="cell-main">' + esc(rule.name) + '</div><div class="cell-sub mono">' + esc(rule.id) + '</div></td>' +
        '<td data-label="匹配">' + esc(rule.topic || '全部 topic') + '<div class="cell-sub">' + esc(rule.service || '全部 service') + '</div></td>' +
        '<td class="mono" data-label="指标">' + esc(metricNames(rule).join(', ')) + '</td>' +
        '<td class="mono" data-label="分组标签">' + esc((rule.tagKeys || []).join(', ') || '—') + '</td>' +
        '<td data-label="写入方式"><span class="tag tag-' + mode + '">' + (mode === 'direct' ? '直写' : '聚合') + '</span>' +
        '<div class="cell-sub">' + esc(ruleWindowText(rule)) + '</div></td>' +
        '<td data-label="状态">' + switchHTML('toggle-rule', rule.id, rule.enabled, isPending('toggle-rule:' + rule.id), '启用规则 ' + rule.name) + '</td>' +
        '<td data-label="操作"><div class="row-actions">' +
        '<button type="button" class="btn quiet compact" data-action="edit-rule" data-id="' + esc(rule.id) +
        '" data-focus-key="edit-rule:' + esc(rule.id) + '">编辑</button>' +
        '<button type="button" class="btn quiet danger compact" data-action="delete-rule" data-id="' + esc(rule.id) +
        '" data-focus-key="delete-rule:' + esc(rule.id) + '">删除</button>' +
        '</div></td></tr>'
      );
    }).join('');
    return (
      '<div class="table-wrap" data-scroll="rules-' + scope + '"><table><thead><tr>' +
      '<th class="pick-cell"><input type="checkbox" data-action="pick-all" data-kind="rules" data-scope="' + esc(scope) +
      '" data-focus-key="pick-all:' + esc(scope) + '"' + (all ? ' checked' : '') + ' aria-label="全选这一组规则"></th>' +
      '<th>名称</th><th>匹配</th><th>指标</th><th>分组标签</th><th>写入方式</th><th>状态</th><th><span class="visually-hidden">操作</span></th>' +
      '</tr></thead><tbody>' + rows + '</tbody></table></div>'
    );
  }

  // ---- config tab ----

  function kv(pairs) {
    return (
      '<dl class="kv">' + pairs.map((pair) =>
        '<dt>' + esc(pair[0]) + '</dt><dd' + (pair[2] ? ' class="unset"' : '') + '>' + esc(pair[1]) + '</dd>'
      ).join('') + '</dl>'
    );
  }

  function configHTML(cluster) {
    const running = isRunning(cluster.id);
    const basic =
      kv([
        ['集群 ID', cluster.id],
        ['名称', cluster.name],
        ['处理服务标识', cluster.service || 'metrics'],
        ['创建时间', fmtDate(cluster.createdAt)],
        ['更新时间', fmtDate(cluster.updatedAt)],
      ]) +
      '<div class="config-row"><span>启用集群</span>' +
      switchHTML('toggle-cluster', cluster.id, cluster.enabled, running || isPending('toggle-cluster:' + cluster.id), '启用集群 ' + cluster.name) +
      '</div>' +
      (running ? '<p class="field-hint">集群正在运行，停止后才能在这里切换启用状态。</p>' : '');
    const kafka = kv([
      ['Broker', (cluster.kafkaBrokers || []).join(', ')],
      ['Topic', (cluster.kafkaTopics || []).join(', ')],
      ['消费组', cluster.kafkaConsumerGroup],
      ['Client ID', cluster.kafkaClientID || '未设置', !cluster.kafkaClientID],
    ]);
    const doris = kv([
      ['FE 地址', cluster.dorisFEURL],
      ['库', cluster.dorisDatabase],
      ['表', cluster.dorisTable],
      ['用户', cluster.dorisUser || '未设置', !cluster.dorisUser],
      ['密码', cluster.dorisPasswordSet ? '已设置' : '未设置', !cluster.dorisPasswordSet],
      ['格式', cluster.dorisFormat || 'json'],
      ['列映射', cluster.dorisColumns || '未设置', !cluster.dorisColumns],
      ['批量大小', cluster.dorisBatchSize ? String(cluster.dorisBatchSize) : '默认 500', !cluster.dorisBatchSize],
      ['刷新间隔', cluster.dorisFlushInterval || '默认 1s', !cluster.dorisFlushInterval],
      ['最大重试', cluster.dorisMaxRetries ? String(cluster.dorisMaxRetries) : '默认 0', !cluster.dorisMaxRetries],
    ]);
    const section = (title, body) => '<section><h4 class="config-title">' + title + '</h4>' + body + '</section>';
    return '<div class="config-stack">' + section('基本信息', basic) + section('Kafka', kafka) + section('Doris', doris) + '</div>';
  }

  // ---- tab panel: a skeleton that stays put, with regions refreshed in place ----

  function skeletonFor(cluster) {
    if (state.tab === 'rules') {
      return (
        '<section class="panel"><div class="panel-head"><h3>规则</h3>' +
        '<button type="button" class="btn primary compact" data-action="new-rule" data-cluster="' + esc(cluster.id) + '">新建规则</button></div>' +
        '<div data-region="rules-bulk"></div><div data-region="rules"></div><div class="panel-foot" data-region="rules-foot"></div></section>'
      );
    }
    if (state.tab === 'config') {
      return (
        '<section class="panel"><div class="panel-head"><h3>集群配置</h3>' +
        '<button type="button" class="btn compact" data-action="edit-cluster" data-id="' + esc(cluster.id) + '">编辑配置</button></div>' +
        '<div class="panel-body" data-region="config"></div></section>'
      );
    }
    if (!isRunning(cluster.id)) {
      // The reason it cannot start is already in the banner above; what this slot
      // needs is the next step, so it offers the one that gets there.
      let cta;
      if (!cluster.enabled) {
        cta = '<button type="button" class="btn primary" data-action="tab" data-tab="config">去启用集群</button>';
      } else if (!enabledRules(cluster.id)) {
        cta = rulesOf(cluster.id).length
          ? '<button type="button" class="btn primary" data-action="tab" data-tab="rules">去启用规则</button>'
          : '<button type="button" class="btn primary" data-action="new-rule" data-cluster="' + esc(cluster.id) + '">新建规则</button>';
      } else {
        cta = '<button type="button" class="btn primary" data-action="start-cluster" data-id="' + esc(cluster.id) +
          '" data-focus-key="panel-start:' + esc(cluster.id) + '">启动集群</button>';
      }
      return (
        '<div class="empty empty-slot"><h3>集群未运行</h3><p>启动后会在这里显示拓扑、节点状态和队列深度。</p>' + cta + '</div>'
      );
    }
    return (
      '<section class="panel"><div class="panel-head"><h3>拓扑</h3><span class="hint">数据按箭头方向流过各层节点，聚焦节点可查看详情</span></div>' +
      '<div class="topo" data-region="topo" data-scroll="topo"></div></section>' +
      '<section class="panel"><div class="panel-head"><h3>节点</h3><span class="hint">错误多、队列深的节点排在前面</span></div>' +
      '<div data-region="nodes"></div></section>' +
      '<details class="panel" data-key="edges"><summary>连线</summary><div data-region="edges"></div></details>' +
      '<details class="panel" data-key="snapshot"><summary>原始运行快照</summary><div data-region="snapshot"></div></details>'
    );
  }

  function region(name) {
    return el.tabPanel.querySelector('[data-region="' + name + '"]');
  }

  function renderTabPanel(cluster) {
    const running = isRunning(cluster.id);
    const key = [cluster.id, state.tab, running ? 'run' : 'idle', startBlocker(cluster)].join('|');
    if (state.panelKey !== key) {
      state.panelKey = key;
      state.topoSig = '';
      el.tabPanel.__html = null;
      setHTML(el.tabPanel, skeletonFor(cluster));
      el.tabPanel.querySelectorAll('details[data-key]').forEach((node) => {
        node.open = Boolean(state.open[node.getAttribute('data-key')]);
      });
      hideTip();
    }
    const detail = state.detail && state.detail.clusterID === cluster.id ? state.detail : null;
    if (state.tab === 'rules') {
      const rules = rulesOf(cluster.id).slice().sort((a, b) => a.name.localeCompare(b.name, 'zh-CN'));
      setHTML(region('rules-bulk'), bulkBarHTML('rules'));
      setHTML(
        region('rules'),
        rules.length ? ruleTable(rules, 'tab') :
          '<div class="empty"><p>这个集群还没有规则。</p><button type="button" class="btn primary compact" data-action="new-rule" data-cluster="' +
          esc(cluster.id) + '">新建规则</button></div>'
      );
      setHTML(
        region('rules-foot'),
        running ? '集群正在运行：保存、停用或删除规则会自动重启它。' : '规则在集群启动时生效。'
      );
    } else if (state.tab === 'config') {
      setHTML(region('config'), configHTML(cluster));
    } else if (running && detail && detail.nodes) {
      renderTopology(detail.nodes, detail.edges || []);
      setHTML(region('nodes'), nodeTable(detail.nodes));
      setHTML(region('edges'), edgeTable(detail.edges || []));
      setHTML(
        region('snapshot'),
        '<pre class="snapshot" data-scroll="snapshot">' + esc(JSON.stringify(detail.snapshot || {}, null, 2)) + '</pre>'
      );
      applyMeters(el.tabPanel);
    }
  }

  function renderDetail() {
    const cluster = state.selected ? clusterByID(state.selected) : null;
    el.detailHead.hidden = !cluster;
    el.detailBody.hidden = !cluster;
    el.detailEmpty.hidden = Boolean(cluster);
    if (!cluster) {
      setHTML(el.detailHead, '');
      setHTML(el.detailEmpty, emptyDetail());
      return;
    }
    renderDetailHead(cluster);
    renderFlow(cluster);
    renderSpark(cluster);
    renderFigures(cluster);
    renderTabs(cluster);
    renderTabPanel(cluster);
  }

  function emptyDetail() {
    if (state.needsToken) {
      return (
        '<div class="empty empty-slot"><h3>需要访问令牌</h3><p>这个服务开启了访问控制，填写令牌后才会加载集群。</p>' +
        '<button type="button" class="btn primary" data-action="open-token">填写令牌</button></div>'
      );
    }
    if (state.loadError) {
      return (
        '<div class="empty empty-slot"><h3>集群列表加载失败</h3><p>' + esc(state.loadError) + '</p>' +
        '<button type="button" class="btn" data-action="refresh">重试</button></div>'
      );
    }
    if (!state.clusters.length) {
      return (
        '<div class="empty empty-slot"><h3>还没有集群</h3><p>集群描述一组消费 Kafka、写入 Doris 的处理进程。新建集群后，再给它添加规则。</p>' +
        '<button type="button" class="btn primary" data-action="new-cluster">新建集群</button></div>'
      );
    }
    return '<div class="empty empty-slot"><h3>选择一个集群</h3><p>在集群列表里点击集群，查看它的数据流向、运行态和规则。</p></div>';
  }

  // ---- all-rules view ----

  function renderRuleFilters() {
    const signature = state.clusters.map((cluster) => cluster.id + ':' + cluster.name).join('|');
    if (el.ruleCluster.__sig !== signature) {
      el.ruleCluster.__sig = signature;
      el.ruleCluster.innerHTML =
        '<option value="all">全部集群</option>' +
        state.clusters.map((cluster) => '<option value="' + esc(cluster.id) + '">' + esc(cluster.name) + '</option>').join('');
    }
    if (el.ruleCluster.value !== state.ruleCluster) el.ruleCluster.value = state.ruleCluster;
  }

  function ruleMatches(rule) {
    if (state.ruleCluster !== 'all' && rule.clusterID !== state.ruleCluster) return false;
    if (state.ruleMode !== 'all' && ruleMode(rule) !== state.ruleMode) return false;
    if (state.ruleStatus === 'enabled' && !rule.enabled) return false;
    if (state.ruleStatus === 'disabled' && rule.enabled) return false;
    if (!state.ruleQuery) return true;
    const hay = [rule.name, rule.id, rule.service, rule.topic].concat(metricNames(rule)).join(' ').toLowerCase();
    return hay.indexOf(state.ruleQuery.toLowerCase()) !== -1;
  }

  function renderRulesView() {
    renderRuleFilters();
    setHTML(el.rulesBulk, bulkBarHTML('rules'));
    const visible = state.rules.filter(ruleMatches);
    if (!visible.length) {
      // An empty list is an invitation: it says what is missing and offers the one
      // button that fixes it.
      let html = '<div class="empty empty-slot"><p>没有符合筛选条件的规则。</p></div>';
      if (!state.rules.length) {
        html = state.clusters.length
          ? '<div class="empty empty-slot"><h3>还没有规则</h3><p>规则决定哪些指标按什么方式写进 Doris。</p>' +
            '<button type="button" class="btn primary" data-action="new-rule">新建规则</button></div>'
          : '<div class="empty empty-slot"><h3>还没有集群</h3><p>规则要挂在集群上，先建一个集群。</p>' +
            '<button type="button" class="btn primary" data-action="new-cluster">新建集群</button></div>';
      }
      setHTML(el.rulesGroups, html);
      return;
    }
    const groups = state.clusters
      .map((cluster) => ({ cluster: cluster, rules: visible.filter((rule) => rule.clusterID === cluster.id) }))
      .filter((group) => group.rules.length);
    const orphans = visible.filter((rule) => !clusterByID(rule.clusterID));
    if (orphans.length) groups.push({ cluster: null, rules: orphans });
    setHTML(
      el.rulesGroups,
      groups.map((group, index) => {
        const rules = group.rules.slice().sort((a, b) => a.name.localeCompare(b.name, 'zh-CN'));
        const head = group.cluster
          ? '<h3>' + esc(group.cluster.name) + '</h3>' + statusBadge(clusterStatus(group.cluster)) +
            '<button type="button" class="link-btn" data-action="select-cluster" data-id="' + esc(group.cluster.id) +
            '" data-focus-key="group:' + esc(group.cluster.id) + '">查看集群</button>'
          : '<h3>' + esc(rules[0].clusterID) + '（集群不存在）</h3>';
        return (
          '<section class="group"><div class="group-head">' + head + '<span class="count">' + rules.length + ' 条</span></div>' +
          ruleTable(rules, 'view-' + index) + '</section>'
        );
      }).join('')
    );
  }

  // ---- forms ----

  let formDirty = false;
  let formClose = null;

  function fieldHTML(name, label, options) {
    const opts = options || {};
    const id = 'f-' + name;
    const attrs =
      ' id="' + id + '" name="' + name + '"' +
      (opts.placeholder ? ' placeholder="' + esc(opts.placeholder) + '"' : '') +
      (opts.when ? ' data-when="' + opts.when + '"' : '');
    let control;
    if (opts.type === 'select') {
      control = '<select' + attrs + '>' + opts.options.map((option) =>
        '<option value="' + esc(option.value) + '"' + (option.value === opts.value ? ' selected' : '') + '>' +
        esc(option.label) + '</option>'
      ).join('') + '</select>';
    } else if (opts.type === 'password') {
      control = '<input type="password"' + attrs + ' value="" autocomplete="new-password">';
    } else {
      control =
        '<input type="' + (opts.type || 'text') + '"' + attrs +
        ' value="' + esc(opts.value == null ? '' : opts.value) + '" autocomplete="off"' +
        (opts.min !== undefined ? ' min="' + opts.min + '" step="1"' : '') + '>';
    }
    return (
      '<label class="field' + (opts.span ? ' span-2' : '') + '" for="' + id + '"><span>' + esc(label) +
      (opts.required ? ' <i class="req" aria-hidden="true">*</i>' : '') + '</span>' + control +
      (opts.hint ? '<span class="field-hint">' + esc(opts.hint) + '</span>' : '') +
      '<span class="field-error" data-error-for="' + name + '" role="alert"></span></label>'
    );
  }

  function segmentedHTML(name, label, options, value) {
    return (
      '<div class="field span-2" role="radiogroup" aria-label="' + esc(label) + '"><span>' + esc(label) + '</span>' +
      '<div class="segmented">' + options.map((option) =>
        '<label><input type="radio" name="' + name + '" value="' + option.value + '"' +
        (option.value === value ? ' checked' : '') + '><span>' + esc(option.label) + '</span></label>'
      ).join('') + '</div><span class="field-error" data-error-for="' + name + '"></span></div>'
    );
  }

  function switchRow(name, label, checked) {
    return (
      '<div class="field span-2 switch-row"><span>' + esc(label) + '</span><label class="switch">' +
      '<input type="checkbox" name="' + name + '"' + (checked ? ' checked' : '') + '><span class="switch-track"></span></label></div>'
    );
  }

  function formFoot(submitLabel, extra) {
    return (
      '<div class="form-foot"><span class="foot-note">带 <i class="req">*</i> 的字段必填</span><span class="spacer"></span>' +
      (extra || '') +
      '<button type="button" class="btn" data-action="form-cancel">取消</button>' +
      '<button type="submit" class="btn primary" id="form-submit">' + submitLabel + '</button></div>'
    );
  }

  function clusterFormHTML(cluster) {
    const c = cluster || {
      name: '', service: 'metrics', kafkaBrokers: [], kafkaTopics: [], kafkaConsumerGroup: '', kafkaClientID: '',
      dorisFEURL: '', dorisDatabase: '', dorisTable: '', dorisUser: '', dorisFormat: 'json', dorisColumns: '',
      dorisBatchSize: 0, dorisFlushInterval: '', dorisMaxRetries: 0, enabled: true,
    };
    const editing = Boolean(cluster);
    const passwordSet = editing && c.dorisPasswordSet;
    const advancedOpen = Boolean(c.dorisColumns || c.dorisBatchSize || c.dorisFlushInterval || c.dorisMaxRetries);
    // Most clusters differ only in the connection details, so a new one can start
    // from an existing one instead of retyping four addresses.
    const copy = !editing && state.clusters.length
      ? '<div class="form-copy"><label class="field" for="form-copy"><span>从已有集群复制</span>' +
        '<select id="form-copy" data-action="copy-cluster"><option value="">选择要复制的集群…</option>' +
        state.clusters.map((item) => '<option value="' + esc(item.id) + '">' + esc(item.name) + '</option>').join('') +
        '</select></label><p class="field-hint" data-region="copy-note" hidden></p></div>'
      : '';
    return (
      '<form class="form" id="entity-form" novalidate>' +
      '<div class="form-head"><h2 id="dlg-form-title">' + (editing ? '编辑集群' : '新建集群') + '</h2>' +
      '<p>' + (editing ? '保存后，运行中的集群会自动重启。' : '集群描述一组消费 Kafka、写入 Doris 的处理进程。') + '</p></div>' +
      '<div class="form-body"><div class="form-error" id="form-error" role="alert" hidden></div>' +
      '<div class="probe" data-region="probe" hidden></div>' + copy +
      '<fieldset class="form-section"><legend>基本信息</legend><div class="form-grid">' +
      fieldHTML('name', '名称', { value: c.name, required: true, placeholder: '例如：核心指标' }) +
      fieldHTML('service', '处理服务标识', { value: c.service, hint: '默认 metrics' }) +
      '</div>' + switchRow('enabled', '启用集群', c.enabled) + '</fieldset>' +
      '<fieldset class="form-section"><legend>Kafka</legend><div class="form-grid">' +
      fieldHTML('kafkaBrokers', 'Broker', { value: (c.kafkaBrokers || []).join(', '), required: true, span: true, placeholder: 'host:9092, host2:9092', hint: '多个地址用逗号分隔' }) +
      fieldHTML('kafkaTopics', 'Topic', { value: (c.kafkaTopics || []).join(', '), required: true, span: true, placeholder: 'metric-test-1', hint: '多个 topic 用逗号分隔' }) +
      fieldHTML('kafkaConsumerGroup', '消费组', { value: c.kafkaConsumerGroup, required: true }) +
      fieldHTML('kafkaClientID', 'Client ID', { value: c.kafkaClientID, hint: '留空由连接器生成' }) +
      '</div></fieldset>' +
      '<fieldset class="form-section"><legend>Doris</legend><div class="form-grid">' +
      fieldHTML('dorisFEURL', 'FE 地址', { value: c.dorisFEURL, required: true, type: 'url', placeholder: 'http://doris-fe:8030' }) +
      fieldHTML('dorisUser', '用户', { value: c.dorisUser }) +
      fieldHTML('dorisDatabase', '库', { value: c.dorisDatabase, required: true }) +
      fieldHTML('dorisTable', '表', { value: c.dorisTable, required: true }) +
      fieldHTML('dorisPassword', '密码', { type: 'password', placeholder: passwordSet ? '已设置，留空保持不变' : '未设置', hint: passwordSet ? '留空表示不修改' : '' }) +
      fieldHTML('dorisFormat', '格式', { value: c.dorisFormat || 'json', hint: '默认 json' }) +
      '</div><details class="form-more"' + (advancedOpen ? ' open' : '') + '><summary>高级选项</summary><div class="form-grid">' +
      fieldHTML('dorisColumns', '列映射', { value: c.dorisColumns, span: true, hint: '留空按字段名自动对应' }) +
      fieldHTML('dorisBatchSize', '批量大小', { type: 'number', value: c.dorisBatchSize || '', min: 0, hint: '留空使用默认 500' }) +
      fieldHTML('dorisFlushInterval', '刷新间隔', { value: c.dorisFlushInterval, placeholder: '1s', hint: 'Go duration，例如 1s、500ms' }) +
      fieldHTML('dorisMaxRetries', '最大重试', { type: 'number', value: c.dorisMaxRetries || '', min: 0, hint: '留空不重试' }) +
      '</div></details></fieldset></div>' +
      formFoot(editing ? '保存配置' : '创建集群', '<button type="button" class="btn" data-action="form-test" id="form-test">测试连接</button>') + '</form>'
    );
  }

  // Fills the form from a saved cluster. The password is not copied: it is
  // write-only, so the server could not hand it back even if that were safe.
  function applyClusterCopy(form, source) {
    const values = clusterValues(source);
    values.name = source.name + ' 副本';
    values.dorisPassword = '';
    Array.from(form.elements).forEach((input) => {
      if (!input.name || !(input.name in values)) return;
      if (input.type === 'checkbox') input.checked = Boolean(values[input.name]);
      else if (input.type !== 'radio') input.value = values[input.name] == null ? '' : values[input.name];
    });
    const note = form.querySelector('[data-region="copy-note"]');
    if (note) {
      note.textContent = '已复制「' + source.name + '」的连接配置。Doris 密码不会复制，需要重新填写。';
      note.hidden = false;
    }
  }

  // Checks the form as it stands, before anything is stored or started: a wrong
  // address or a typo in a topic name shows up here instead of on the first start.
  async function testFormConnection(form, id) {
    const values = formValues(form);
    const errors = validateCluster(values);
    showErrors(form, errors);
    setFormError(form, '');
    if (Object.keys(errors).length) return;
    const box = form.querySelector('[data-region="probe"]');
    const button = form.querySelector('#form-test');
    button.disabled = true;
    button.textContent = '测试中…';
    setHTML(box, '<p class="field-hint">正在连接 Kafka 和 Doris…</p>');
    box.hidden = false;
    try {
      const payload = clusterPayload(values);
      payload.id = id || '';
      const health = await api('/api/clusters/test', { method: 'POST', body: payload });
      setHTML(box, endpointsHTML(health));
    } catch (err) {
      setHTML(box, '');
      box.hidden = true;
      setFormError(form, err.needsToken ? '需要访问令牌，请先在页面顶部填写令牌。' : err.message || '测试失败');
    } finally {
      button.disabled = false;
      button.textContent = '测试连接';
    }
  }

  function ruleFormHTML(rule, clusterID) {
    const r = rule || {
      clusterID: clusterID || '', name: '', topic: '', service: '', metrics: [], tagKeys: [],
      writeMode: 'aggregate', aggregation: 'sum', windowType: 'tumbling', windowSize: '', windowSlide: '',
      delay: '', enabled: true,
    };
    const editing = Boolean(rule);
    const clusters = state.clusters.map((cluster) =>
      '<option value="' + esc(cluster.id) + '"' + (cluster.id === r.clusterID ? ' selected' : '') + '>' +
      esc(cluster.name) + '</option>'
    ).join('');
    const aggregations = ['sum', 'count', 'avg', 'min', 'max'].map((value) =>
      '<option value="' + value + '"' + (value === (r.aggregation || 'sum') ? ' selected' : '') + '>' + value + '</option>'
    ).join('');
    return (
      '<form class="form" id="entity-form" novalidate>' +
      '<div class="form-head"><h2 id="dlg-form-title">' + (editing ? '编辑规则' : '新建规则') + '</h2>' +
      '<p>规则决定哪些指标按什么方式写进 Doris。</p></div>' +
      '<div class="form-body"><div class="form-error" id="form-error" role="alert" hidden></div>' +
      '<fieldset class="form-section"><legend>归属与匹配</legend><div class="form-grid">' +
      fieldHTML('name', '名称', { value: r.name, required: true, placeholder: '例如：带宽聚合' }) +
      '<label class="field" for="f-clusterID"><span>所属集群 <i class="req" aria-hidden="true">*</i></span>' +
      '<select id="f-clusterID" name="clusterID">' + (editing ? '' : '<option value="">请选择集群</option>') + clusters +
      '</select><span class="field-error" data-error-for="clusterID" role="alert"></span></label>' +
      fieldHTML('topic', 'Topic', { value: r.topic, hint: '留空匹配集群的全部 topic' }) +
      fieldHTML('service', 'Service', { value: r.service, hint: '留空匹配全部 service' }) +
      fieldHTML('metrics', '指标', { value: metricNames(r).join(', '), required: true, span: true, placeholder: 'inbps, outbps', hint: '多个指标用逗号分隔' }) +
      fieldHTML('tagKeys', '分组标签', { value: (r.tagKeys || []).join(', '), span: true, placeholder: 'tag1, tag2', hint: '聚合时按这些标签分组；直写时作为标签列' }) +
      '</div></fieldset>' +
      '<fieldset class="form-section"><legend>写入方式</legend>' +
      segmentedHTML('writeMode', '写入方式', [{ value: 'aggregate', label: '聚合' }, { value: 'direct', label: '直写' }], ruleMode(r)) +
      '<div class="form-grid" data-when="aggregate">' +
      '<label class="field" for="f-aggregation"><span>聚合函数</span><select id="f-aggregation" name="aggregation">' +
      aggregations + '</select></label>' +
      segmentedHTML('windowType', '窗口类型', [{ value: 'tumbling', label: '滚动' }, { value: 'sliding', label: '滑动' }], r.windowType === 'sliding' ? 'sliding' : 'tumbling') +
      fieldHTML('windowSize', '窗口大小', { value: r.windowSize, required: true, placeholder: '1m', hint: 'Go duration，例如 1m、30s' }) +
      fieldHTML('windowSlide', '滑动步长', { value: r.windowSlide, required: true, placeholder: '30s', when: 'sliding' }) +
      fieldHTML('delay', '延迟', { value: r.delay, placeholder: '5s', hint: '等待迟到数据的时间，可留空' }) +
      '</div>' +
      '<p class="note" data-when="direct">直写把每个指标点展开成一行，写进 tag1/tag2/…/time/metric1/… 结构的宽表，不需要窗口。</p>' +
      '</fieldset>' + switchRow('enabled', '启用规则', r.enabled) + '</div>' +
      formFoot(editing ? '保存规则' : '创建规则') + '</form>'
    );
  }

  function formValues(form) {
    const values = {};
    Array.from(form.elements).forEach((input) => {
      if (!input.name) return;
      if (input.type === 'checkbox') values[input.name] = input.checked;
      else if (input.type === 'radio') {
        if (input.checked) values[input.name] = input.value;
      } else values[input.name] = input.value;
    });
    return values;
  }

  function clusterPayload(values, enabled) {
    return {
      id: values.id || '',
      name: values.name.trim(),
      service: values.service.trim(),
      kafkaBrokers: splitList(values.kafkaBrokers),
      kafkaTopics: splitList(values.kafkaTopics),
      kafkaConsumerGroup: values.kafkaConsumerGroup.trim(),
      kafkaClientID: values.kafkaClientID.trim(),
      dorisFEURL: values.dorisFEURL.trim(),
      dorisDatabase: values.dorisDatabase.trim(),
      dorisTable: values.dorisTable.trim(),
      dorisUser: values.dorisUser.trim(),
      dorisPassword: values.dorisPassword || '',
      dorisFormat: values.dorisFormat.trim(),
      dorisColumns: values.dorisColumns.trim(),
      dorisBatchSize: parseInt(values.dorisBatchSize, 10) || 0,
      dorisFlushInterval: values.dorisFlushInterval.trim(),
      dorisMaxRetries: parseInt(values.dorisMaxRetries, 10) || 0,
      enabled: enabled === undefined ? Boolean(values.enabled) : enabled,
    };
  }

  function clusterValues(cluster) {
    return {
      id: cluster.id,
      name: cluster.name,
      service: cluster.service || '',
      kafkaBrokers: (cluster.kafkaBrokers || []).join(', '),
      kafkaTopics: (cluster.kafkaTopics || []).join(', '),
      kafkaConsumerGroup: cluster.kafkaConsumerGroup || '',
      kafkaClientID: cluster.kafkaClientID || '',
      dorisFEURL: cluster.dorisFEURL || '',
      dorisDatabase: cluster.dorisDatabase || '',
      dorisTable: cluster.dorisTable || '',
      dorisUser: cluster.dorisUser || '',
      dorisPassword: '',
      dorisFormat: cluster.dorisFormat || '',
      dorisColumns: cluster.dorisColumns || '',
      dorisBatchSize: cluster.dorisBatchSize || '',
      dorisFlushInterval: cluster.dorisFlushInterval || '',
      dorisMaxRetries: cluster.dorisMaxRetries || '',
      enabled: cluster.enabled,
    };
  }

  function rulePayload(values, enabled) {
    const mode = values.writeMode === 'direct' ? 'direct' : 'aggregate';
    const aggregate = mode === 'aggregate';
    const sliding = aggregate && values.windowType === 'sliding';
    return {
      id: values.id || '',
      clusterID: values.clusterID,
      name: values.name.trim(),
      topic: values.topic.trim(),
      service: values.service.trim(),
      metrics: splitList(values.metrics),
      tagKeys: splitList(values.tagKeys),
      writeMode: mode,
      aggregation: aggregate ? values.aggregation : '',
      windowType: aggregate ? values.windowType : '',
      windowSize: aggregate ? values.windowSize.trim() : '',
      windowSlide: sliding ? values.windowSlide.trim() : '',
      delay: aggregate ? values.delay.trim() : '',
      enabled: enabled === undefined ? Boolean(values.enabled) : enabled,
    };
  }

  function ruleValues(rule) {
    return {
      id: rule.id,
      clusterID: rule.clusterID,
      name: rule.name,
      topic: rule.topic || '',
      service: rule.service || '',
      metrics: metricNames(rule).join(', '),
      tagKeys: (rule.tagKeys || []).join(', '),
      writeMode: ruleMode(rule),
      aggregation: rule.aggregation || 'sum',
      windowType: rule.windowType === 'sliding' ? 'sliding' : 'tumbling',
      windowSize: rule.windowSize || '',
      windowSlide: rule.windowSlide || '',
      delay: rule.delay || '',
      enabled: rule.enabled,
    };
  }

  function validateCluster(values) {
    const errors = {};
    if (!values.name.trim()) errors.name = '请填写集群名称';
    if (!splitList(values.kafkaBrokers).length) errors.kafkaBrokers = '至少填写一个 Broker';
    if (!splitList(values.kafkaTopics).length) errors.kafkaTopics = '至少填写一个 Topic';
    if (!values.kafkaConsumerGroup.trim()) errors.kafkaConsumerGroup = '请填写消费组';
    if (!values.dorisFEURL.trim()) errors.dorisFEURL = '请填写 Doris FE 地址';
    else if (!isHTTPURL(values.dorisFEURL)) errors.dorisFEURL = '需要以 http:// 或 https:// 开头的地址';
    if (!values.dorisDatabase.trim()) errors.dorisDatabase = '请填写库名';
    if (!values.dorisTable.trim()) errors.dorisTable = '请填写表名';
    if (values.dorisFlushInterval.trim()) {
      const interval = durationMs(values.dorisFlushInterval);
      if (interval === null || interval <= 0) errors.dorisFlushInterval = '需要大于 0 的 Go duration，例如 1s';
    }
    ['dorisBatchSize', 'dorisMaxRetries'].forEach((field) => {
      const raw = String(values[field] || '').trim();
      if (raw && !/^\d+$/.test(raw)) errors[field] = '请填写不小于 0 的整数';
    });
    return errors;
  }

  function validateRule(values) {
    const errors = {};
    if (!values.name.trim()) errors.name = '请填写规则名称';
    if (!values.clusterID) errors.clusterID = '请选择所属集群';
    if (!splitList(values.metrics).length) errors.metrics = '至少填写一个指标';
    if (values.writeMode !== 'direct') {
      const size = durationMs(values.windowSize);
      if (size === null || size <= 0) errors.windowSize = '需要大于 0 的 Go duration，例如 1m';
      if (values.windowType === 'sliding') {
        const slide = durationMs(values.windowSlide);
        if (slide === null || slide <= 0) errors.windowSlide = '需要大于 0 的 Go duration，例如 30s';
        else if (size !== null && size > 0 && slide > size) errors.windowSlide = '滑动步长不能大于窗口大小';
      }
      if (values.delay.trim()) {
        const delay = durationMs(values.delay);
        if (delay === null || delay < 0) errors.delay = '需要不小于 0 的 Go duration，例如 5s';
      }
    }
    return errors;
  }

  function showErrors(form, errors) {
    form.querySelectorAll('[aria-invalid]').forEach((node) => node.removeAttribute('aria-invalid'));
    form.querySelectorAll('[data-error-for]').forEach((node) => {
      node.textContent = '';
    });
    let first = null;
    Object.keys(errors).forEach((name) => {
      const slot = form.querySelector('[data-error-for="' + name + '"]');
      if (slot) slot.textContent = errors[name];
      const input = form.elements[name];
      const control = input instanceof RadioNodeList ? input[0] : input;
      if (control) {
        control.setAttribute('aria-invalid', 'true');
        if (!first) first = control;
      }
    });
    if (first) first.focus();
  }

  // A message about a field stops being true the moment the field is edited, so it
  // goes away then; the next submit checks everything again.
  function clearFieldError(form, target) {
    const name = target && target.name;
    if (!name) return;
    const slot = form.querySelector('[data-error-for="' + name + '"]');
    if (slot) slot.textContent = '';
    const input = form.elements[name];
    const control = input instanceof RadioNodeList ? input[0] : input;
    if (control) control.removeAttribute('aria-invalid');
  }

  function setFormError(form, message) {
    const box = form.querySelector('#form-error');
    box.textContent = message || '';
    box.hidden = !message;
  }

  // Only fields the current mode uses are shown, so a form never asks for a window
  // size in direct mode or a slide interval for a tumbling window.
  function syncRuleForm(form) {
    const values = formValues(form);
    form.querySelectorAll('[data-when="aggregate"]').forEach((node) => {
      node.hidden = values.writeMode === 'direct';
    });
    form.querySelectorAll('[data-when="sliding"]').forEach((node) => {
      node.hidden = values.windowType !== 'sliding';
    });
  }

  function onBackdrop(dialog, handler) {
    dialog.addEventListener('click', (event) => {
      if (event.target !== dialog) return;
      const rect = dialog.getBoundingClientRect();
      const inside =
        event.clientX >= rect.left && event.clientX <= rect.right &&
        event.clientY >= rect.top && event.clientY <= rect.bottom;
      if (!inside) handler();
    });
  }

  function openForm(options) {
    const dialog = el.dlgForm;
    dialog.innerHTML = options.html;
    const form = dialog.querySelector('form');
    formDirty = false;
    if (options.sync) options.sync(form);

    const close = (force) => {
      if (!force && formDirty) {
        confirmDialog({
          title: '放弃未保存的修改？',
          body: '关闭后这次填写的内容不会保留。',
          okLabel: '放弃修改',
          danger: true,
        }).then((ok) => {
          if (ok) dialog.close();
        });
        return;
      }
      dialog.close();
    };
    formClose = close;
    form.addEventListener('input', (event) => {
      formDirty = true;
      clearFieldError(form, event.target);
    });
    form.addEventListener('change', (event) => {
      formDirty = true;
      clearFieldError(form, event.target);
      if (options.onChange) options.onChange(form, event.target);
      if (options.sync) options.sync(form);
    });
    form.addEventListener('click', (event) => {
      const target = event.target.closest ? event.target.closest('[data-action]') : null;
      if (!target || target.disabled || !options.onAction) return;
      options.onAction(form, target.getAttribute('data-action'));
    });
    form.addEventListener('submit', async (event) => {
      event.preventDefault();
      const values = formValues(form);
      const errors = options.validate(values);
      showErrors(form, errors);
      setFormError(form, '');
      if (Object.keys(errors).length) return;
      const submit = form.querySelector('#form-submit');
      submit.disabled = true;
      submit.textContent = '保存中…';
      try {
        await options.submit(values);
        formDirty = false;
        dialog.close();
      } catch (err) {
        const message = err.needsToken ? '需要访问令牌，请先在页面顶部填写令牌。' : err.message || '保存失败';
        setFormError(form, message);
        logOp(message, 'error');
      } finally {
        submit.disabled = false;
        submit.textContent = options.submitLabel;
      }
    });

    dialog.showModal();
    const first = form.querySelector('input:not([type="checkbox"]):not([type="radio"])');
    if (first) first.focus();
  }

  // The dialog element itself keeps its listeners for the life of the page; what
  // the current form does with Esc and a backdrop click is read from formClose.
  el.dlgForm.addEventListener('cancel', (event) => {
    if (!formClose) return;
    event.preventDefault();
    formClose(false);
  });
  onBackdrop(el.dlgForm, () => {
    if (formClose) formClose(false);
  });
  el.dlgForm.addEventListener('close', () => {
    formClose = null;
    el.dlgForm.innerHTML = '';
    hideTip();
  });

  function openClusterForm(cluster) {
    const editing = Boolean(cluster);
    openForm({
      html: clusterFormHTML(cluster),
      submitLabel: editing ? '保存配置' : '创建集群',
      validate: validateCluster,
      onChange: (form, target) => {
        if (target.getAttribute('data-action') !== 'copy-cluster') return;
        const source = clusterByID(target.value);
        if (source) applyClusterCopy(form, source);
      },
      onAction: (form, action) => {
        if (action === 'form-test') testFormConnection(form, editing ? cluster.id : '');
      },
      submit: async (values) => {
        const payload = clusterPayload(values);
        const saved = editing
          ? await api('/api/clusters/' + encodeURIComponent(cluster.id), { method: 'PUT', body: payload })
          : await api('/api/clusters', { method: 'POST', body: payload });
        const name = (saved && saved.name) || payload.name;
        // The saved configuration may point somewhere else: a test result from
        // before the save says nothing about what is stored now.
        if (saved && saved.id) delete state.probe[saved.id];
        notify((editing ? '已保存集群「' : '已创建集群「') + name + '」');
        if (saved && saved.restartError) warn('配置已保存，但运行中的集群没有重启：' + zh(saved.restartError));
        if (saved && saved.id) state.selected = saved.id;
        await refresh();
      },
    });
  }

  function openRuleForm(rule, clusterID) {
    const editing = Boolean(rule);
    openForm({
      html: ruleFormHTML(rule, clusterID),
      submitLabel: editing ? '保存规则' : '创建规则',
      sync: syncRuleForm,
      validate: validateRule,
      submit: async (values) => {
        const payload = rulePayload(values);
        const saved = editing
          ? await api('/api/rules/' + encodeURIComponent(rule.id), { method: 'PUT', body: payload })
          : await api('/api/rules', { method: 'POST', body: payload });
        const name = (saved && saved.name) || payload.name;
        notify((editing ? '已保存规则「' : '已创建规则「') + name + '」');
        if (saved && saved.restartError) warn('规则已保存，但运行中的集群没有重启：' + zh(saved.restartError));
        await refresh();
      },
    });
  }

  // ---- actions ----

  // One in-flight action per key: the button that started it shows progress and
  // cannot be clicked twice, and the list re-renders when it settles.
  async function run(key, task) {
    if (state.pending[key]) return;
    state.pending[key] = true;
    render();
    try {
      await task();
    } catch (err) {
      fail(err.needsToken ? '需要访问令牌，请先在页面顶部填写令牌。' : err.message || '操作失败');
    } finally {
      delete state.pending[key];
      render();
    }
  }

  async function act(method, path, okText, failText, body) {
    try {
      const result = await api(path, { method: method, body: body });
      if (okText) notify(okText);
      return result;
    } catch (err) {
      const wrapped = new Error((failText ? failText + '：' : '') + err.message);
      wrapped.needsToken = err.needsToken;
      throw wrapped;
    }
  }

  function reportRestart(result, what) {
    if (result && result.restartError) warn(what + '，但运行中的集群没有重启：' + zh(result.restartError));
  }

  // A stopped cluster has no live health of its own, so this is the only way to
  // learn whether it could start before trying.
  function testCluster(id) {
    if (!clusterByID(id)) return;
    run('test-cluster:' + id, async () => {
      const name = clusterName(id);
      const health = await act('POST', '/api/clusters/' + encodeURIComponent(id) + '/test', null, '测试「' + name + '」的连接失败');
      state.probe[id] = { health: health, at: Date.now() };
      const failing = failingEndpoints(health);
      if (failing.length) {
        fail('「' + name + '」连接测试未通过：' + failing.map((item) => item.label + ' ' + zh(item.endpoint.error || '未知原因')).join('；'));
      } else {
        notify('「' + name + '」的 Kafka 和 Doris 都能连上');
      }
    });
  }

  // One request for the whole selection, so every affected cluster restarts once
  // instead of once per rule.
  function bulkRules(action) {
    const ids = state.picked.rules.slice();
    if (!ids.length) return;
    const verb = { enable: '启用', disable: '停用', delete: '删除' }[action];
    const go = () => run('bulk:rules', async () => {
      const result = await act('POST', '/api/rules/bulk', null, '批量' + verb + '规则失败', { ids: ids, action: action });
      const changed = Number(result.changed || 0);
      const failed = result.failed || [];
      // What failed stays selected: it is the part still left to deal with.
      state.picked.rules = failed.map((item) => item.id);
      if (failed.length) {
        fail('批量' + verb + '规则：' + changed + ' 条成功，' + failed.length + ' 条失败：' +
          failed.map((item) => item.id + ' ' + zh(item.error)).join('；'));
      } else if (changed) {
        notify('已' + verb + ' ' + changed + ' 条规则');
      } else {
        toast('选中的规则已经是目标状态，没有改动');
      }
      const restartErrors = result.restartErrors || {};
      Object.keys(restartErrors).forEach((id) => {
        warn('规则已保存，但集群「' + clusterName(id) + '」没有重启：' + zh(restartErrors[id]));
      });
      await refresh();
    });
    if (action !== 'delete') {
      go();
      return;
    }
    confirmDialog({
      title: '删除选中的 ' + ids.length + ' 条规则？',
      body: '删除后无法恢复。运行中的集群会重启一次。',
      okLabel: '删除规则',
      danger: true,
    }).then((ok) => {
      if (ok) go();
    });
  }

  function bulkClusters(action) {
    const ids = state.picked.clusters.slice();
    if (!ids.length) return;
    const verb = action === 'start' ? '启动' : '停止';
    const go = () => run('bulk:clusters', async () => {
      const result = await act('POST', '/api/clusters/bulk', null, '批量' + verb + '集群失败', { ids: ids, action: action });
      const results = result.results || [];
      const failed = results.filter((item) => !item.ok);
      const changed = results.filter((item) => item.ok && item.status !== 'not running').length;
      state.picked.clusters = failed.map((item) => item.id);
      if (failed.length) {
        fail('批量' + verb + '集群：' + changed + ' 个成功，' + failed.length + ' 个失败：' +
          failed.map((item) => clusterName(item.id) + ' ' + zh(item.error)).join('；'));
      } else if (changed) {
        notify('已' + verb + ' ' + changed + ' 个集群');
      } else {
        toast('选中的集群都没有在运行，没有改动');
      }
      await refresh();
    });
    if (action === 'start') {
      go();
      return;
    }
    confirmDialog({
      title: '停止选中的 ' + ids.length + ' 个集群？',
      body: '停止后它们不再消费 Kafka 数据，配置和规则会保留。',
      okLabel: '停止集群',
      danger: true,
    }).then((ok) => {
      if (ok) go();
    });
  }

  function startCluster(id) {
    const cluster = clusterByID(id);
    if (!cluster) return;
    run('start-cluster:' + id, async () => {
      await act('POST', '/api/clusters/' + encodeURIComponent(id) + '/start', '已启动集群「' + cluster.name + '」', '启动「' + cluster.name + '」失败');
      await refresh();
    });
  }

  function stopCluster(id) {
    const cluster = clusterByID(id);
    if (!cluster) return;
    confirmDialog({
      title: '停止集群「' + cluster.name + '」？',
      body: '停止后不再消费 Kafka 数据，配置和规则会保留。',
      okLabel: '停止集群',
      danger: true,
    }).then((ok) => {
      if (!ok) return;
      run('stop-cluster:' + id, async () => {
        await act('POST', '/api/clusters/' + encodeURIComponent(id) + '/stop', '已停止集群「' + cluster.name + '」', '停止「' + cluster.name + '」失败');
        await refresh();
      });
    });
  }

  function restartCluster(id) {
    const cluster = clusterByID(id);
    if (!cluster) return;
    confirmDialog({
      title: '重启集群「' + cluster.name + '」？',
      body: '集群会先停止再启动，期间有几秒不再处理数据。',
      okLabel: '重启集群',
      danger: true,
    }).then((ok) => {
      if (!ok) return;
      run('restart-cluster:' + id, async () => {
        await act('POST', '/api/clusters/' + encodeURIComponent(id) + '/restart', '已重启集群「' + cluster.name + '」', '重启「' + cluster.name + '」失败');
        await refresh();
      });
    });
  }

  function deleteCluster(id) {
    const cluster = clusterByID(id);
    if (!cluster) return;
    const count = rulesOf(id).length;
    let body = count ? '这个集群下有 ' + count + ' 条规则，删除集群会一并删除它们，且无法恢复。' : '删除后无法恢复。';
    if (isRunning(id)) body += '集群正在运行，会先停止。';
    confirmDialog({
      title: '删除集群「' + cluster.name + '」？',
      body: body,
      okLabel: '删除集群',
      danger: true,
      requireText: cluster.name,
    }).then((ok) => {
      if (!ok) return;
      run('delete-cluster:' + id, async () => {
        await act('DELETE', '/api/clusters/' + encodeURIComponent(id), '已删除集群「' + cluster.name + '」', '删除「' + cluster.name + '」失败');
        if (state.selected === id) {
          state.selected = null;
          state.detail = null;
        }
        delete state.series[id];
        await refresh();
      });
    });
  }

  function deleteRule(id) {
    const rule = state.rules.find((item) => item.id === id);
    if (!rule) return;
    const running = isRunning(rule.clusterID);
    confirmDialog({
      title: '删除规则「' + rule.name + '」？',
      body: (running ? '集群正在运行，删除后会重启。' : '') + '删除后无法恢复。',
      okLabel: '删除规则',
      danger: true,
    }).then((ok) => {
      if (!ok) return;
      run('delete-rule:' + id, async () => {
        const result = await act('DELETE', '/api/rules/' + encodeURIComponent(id), '已删除规则「' + rule.name + '」', '删除「' + rule.name + '」失败');
        reportRestart(result, '规则已删除');
        await refresh();
      });
    });
  }

  function toggleRule(id, enabled) {
    const rule = state.rules.find((item) => item.id === id);
    if (!rule) return;
    run('toggle-rule:' + id, async () => {
      const result = await act(
        'PUT', '/api/rules/' + encodeURIComponent(id),
        (enabled ? '已启用规则「' : '已停用规则「') + rule.name + '」',
        '更新规则「' + rule.name + '」失败',
        rulePayload(ruleValues(rule), enabled)
      );
      reportRestart(result, '规则已更新');
      await refresh();
    });
  }

  function toggleCluster(id, enabled) {
    const cluster = clusterByID(id);
    if (!cluster) return;
    run('toggle-cluster:' + id, async () => {
      const result = await act(
        'PUT', '/api/clusters/' + encodeURIComponent(id),
        (enabled ? '已启用集群「' : '已停用集群「') + cluster.name + '」',
        '更新集群「' + cluster.name + '」失败',
        clusterPayload(clusterValues(cluster), enabled)
      );
      reportRestart(result, '配置已保存');
      await refresh();
    });
  }

  // ---- loading, routing, rendering ----

  function defaultCluster() {
    return state.clusters.slice().sort((a, b) => {
      const rank = STATUS_RANK[clusterStatus(a)] - STATUS_RANK[clusterStatus(b)];
      return rank !== 0 ? rank : a.name.localeCompare(b.name, 'zh-CN');
    })[0] || null;
  }

  function readRoute() {
    const hash = location.hash || '';
    const match = /^#\/clusters\/([^/]+)(?:\/([a-z]+))?/.exec(hash);
    if (match) {
      state.view = 'clusters';
      state.selected = decodeURIComponent(match[1]);
      if (TABS.some((tab) => tab.key === match[2])) state.tab = match[2];
      return;
    }
    if (hash === '#/rules') state.view = 'rules';
  }

  function writeRoute() {
    let hash = '#/clusters';
    if (state.view === 'rules') hash = '#/rules';
    else if (state.selected) hash = '#/clusters/' + encodeURIComponent(state.selected) + '/' + state.tab;
    if (location.hash !== hash) history.replaceState(null, '', hash);
  }

  async function refresh() {
    if (state.loading) {
      state.refreshAgain = true;
      return;
    }
    state.loading = true;
    try {
      const results = await Promise.all([api('/api/clusters'), api('/api/rules'), api('/api/runtime')]);
      state.clusters = Array.isArray(results[0]) ? results[0] : [];
      state.rules = Array.isArray(results[1]) ? results[1] : [];
      state.runtime = Array.isArray(results[2]) ? results[2] : [];
      state.needsToken = false;
      state.loadError = '';
      state.connected = true;
      if (!state.selected || !clusterByID(state.selected)) {
        // showList means the user asked to see the list: on a narrow screen the
        // list and the detail share the page, so picking a cluster for them
        // would hide the list they came back to.
        state.selected = state.showList || !defaultCluster() ? null : defaultCluster().id;
        state.detail = null;
        state.panelKey = '';
      }
      const selected = state.selected;
      state.detail = null;
      if (selected && isRunning(selected)) {
        try {
          state.detail = await api('/api/clusters/' + encodeURIComponent(selected) + '/runtime/detail');
        } catch (err) {
          if (err.status !== 404) throw err;
        }
      }
      await loadHistory(selected);
      prunePicked();
      state.lastUpdated = Date.now();
    } catch (err) {
      if (err.needsToken) {
        state.needsToken = true;
      } else {
        state.connected = false;
        state.loadError = err.message || '加载失败';
      }
    } finally {
      state.loading = false;
      writeRoute();
      render();
    }
    if (state.refreshAgain) {
      state.refreshAgain = false;
      refresh();
    }
  }

  function render() {
    el.countClusters.textContent = state.clusters.length;
    el.countRules.textContent = state.rules.length;
    el.clustersView.hidden = state.view !== 'clusters';
    el.clustersView.classList.toggle('has-selection', Boolean(state.selected));
    el.rulesView.hidden = state.view !== 'rules';
    document.querySelectorAll('.view-tab').forEach((tab) => {
      tab.setAttribute('aria-current', tab.getAttribute('data-view') === state.view ? 'true' : 'false');
    });
    el.conn.hidden = state.connected;
    el.conn.textContent = state.connected ? '' : '连接中断，正在重试';
    el.updated.textContent = state.lastUpdated
      ? '上次更新 ' + fmtTime(state.lastUpdated)
      : state.loading ? '加载中…' : '尚未加载';
    renderRail();
    if (state.view === 'clusters') renderDetail();
    else renderRulesView();
  }

  function selectCluster(id) {
    if (!clusterByID(id)) return;
    state.showList = false;
    if (state.selected !== id) {
      state.selected = id;
      state.detail = null;
      state.panelKey = '';
      state.sparkHover = null;
      state.sparkIndex = null;
    }
    state.view = 'clusters';
    writeRoute();
    render();
    refresh();
    // On a narrow screen the detail starts below the list, so a tap on a cluster
    // has to bring its heading into view or it looks like nothing happened.
    if (window.matchMedia('(max-width: 960px)').matches) window.scrollTo(0, 0);
  }

  function setTab(tab) {
    state.tab = tab;
    writeRoute();
    render();
  }

  function setView(view) {
    state.view = view;
    writeRoute();
    render();
  }

  let lastTick = Date.now();

  function manualRefresh() {
    lastTick = Date.now();
    refresh();
  }

  // Polling backs off while the tab is hidden or a dialog is open: nobody is
  // looking at the numbers, and a re-render under a form is only a distraction.
  function tick() {
    if (!el.autoRefresh.checked || document.hidden || anyDialogOpen()) return;
    // A chart needs two samples: take the second one early so the first view of a
    // running cluster has rates within a couple of seconds instead of five.
    const warming = state.selected && isRunning(state.selected) && seriesOf(state.selected).length < 2;
    if (Date.now() - lastTick < (warming ? 1500 : POLL_MS)) return;
    lastTick = Date.now();
    refresh();
  }

  // ---- events ----

  document.addEventListener('click', (event) => {
    const target = event.target.closest ? event.target.closest('[data-action]') : null;
    if (!target || target.disabled) return;
    const action = target.getAttribute('data-action');
    const id = target.getAttribute('data-id');
    switch (action) {
      case 'view':
        setView(target.getAttribute('data-view'));
        break;
      case 'refresh':
        manualRefresh();
        break;
      case 'open-token':
        promptToken().then(() => {
          if (currentToken()) refresh();
        });
        break;
      case 'open-log':
        openLog();
        break;
      case 'refresh-audit':
        loadAudit();
        break;
      case 'close-log':
        el.dlgLog.close();
        break;
      case 'dismiss-alert':
        state.alerts = state.alerts.filter((alert) => String(alert.id) !== id);
        renderAlerts();
        break;
      case 'chip':
        state.clusterChip = target.getAttribute('data-chip');
        renderRail();
        break;
      case 'select-cluster':
        selectCluster(id);
        break;
      case 'back-to-list':
        state.selected = null;
        state.showList = true;
        state.detail = null;
        state.panelKey = '';
        writeRoute();
        render();
        break;
      case 'tab':
        setTab(target.getAttribute('data-tab'));
        break;
      case 'new-cluster':
        openClusterForm(null);
        break;
      case 'edit-cluster':
        if (clusterByID(id)) openClusterForm(clusterByID(id));
        break;
      case 'delete-cluster':
        deleteCluster(id);
        break;
      case 'start-cluster':
        startCluster(id);
        break;
      case 'stop-cluster':
        stopCluster(id);
        break;
      case 'restart-cluster':
        restartCluster(id);
        break;
      case 'test-cluster':
        testCluster(id);
        break;
      case 'bulk':
        if (target.getAttribute('data-kind') === 'rules') bulkRules(target.getAttribute('data-bulk'));
        else bulkClusters(target.getAttribute('data-bulk'));
        break;
      case 'clear-picked':
        state.picked[target.getAttribute('data-kind')] = [];
        render();
        break;
      case 'new-rule':
        if (!state.clusters.length) {
          fail('先新建一个集群，再给它添加规则。');
          break;
        }
        openRuleForm(null, target.getAttribute('data-cluster') || (state.view === 'clusters' ? state.selected : null));
        break;
      case 'edit-rule': {
        const rule = state.rules.find((item) => item.id === id);
        if (rule) openRuleForm(rule, null);
        break;
      }
      case 'delete-rule':
        deleteRule(id);
        break;
      case 'form-cancel':
        if (formClose) formClose(false);
        break;
      default:
        break;
    }
  });

  document.addEventListener('change', (event) => {
    const target = event.target;
    const action = target && target.getAttribute ? target.getAttribute('data-action') : null;
    if (action === 'toggle-rule') toggleRule(target.getAttribute('data-id'), target.checked);
    else if (action === 'toggle-cluster') toggleCluster(target.getAttribute('data-id'), target.checked);
    else if (action === 'pick') {
      togglePicked(target.getAttribute('data-kind'), target.getAttribute('data-id'), target.checked);
      render();
    } else if (action === 'pick-all') {
      const kind = target.getAttribute('data-kind');
      const scope = target.getAttribute('data-scope');
      const ids = kind === 'clusters' ? visibleClusters().map((cluster) => cluster.id) : state.tables[scope] || [];
      ids.forEach((id) => togglePicked(kind, id, target.checked));
      render();
    }
  });

  document.addEventListener('toggle', (event) => {
    const target = event.target;
    if (target && target.tagName === 'DETAILS' && target.hasAttribute('data-key')) {
      state.open[target.getAttribute('data-key')] = target.open;
    }
  }, true);

  document.addEventListener('keydown', (event) => {
    if (event.defaultPrevented || event.ctrlKey || event.metaKey || event.altKey) return;
    const active = document.activeElement;
    const tag = active ? active.tagName : '';
    if (event.key === '/' && !anyDialogOpen() && tag !== 'INPUT' && tag !== 'TEXTAREA' && tag !== 'SELECT') {
      event.preventDefault();
      (state.view === 'rules' ? el.ruleSearch : el.clusterSearch).focus();
      return;
    }
    if (!active || active.getAttribute('data-action') !== 'spark-keys') return;
    if (event.key === 'Escape') {
      state.sparkIndex = null;
      drawCrosshair();
      return;
    }
    if (event.key !== 'ArrowLeft' && event.key !== 'ArrowRight') return;
    event.preventDefault();
    const samples = state.selected ? seriesOf(state.selected) : [];
    if (!samples.length) return;
    let index = state.sparkIndex === null ? samples.length - 1 : state.sparkIndex;
    index += event.key === 'ArrowLeft' ? -1 : 1;
    state.sparkIndex = Math.max(0, Math.min(index, samples.length - 1));
    state.sparkHover = null;
    drawCrosshair();
  });

  el.clusterSearch.addEventListener('input', () => {
    state.clusterQuery = el.clusterSearch.value.trim();
    renderRail();
  });
  el.ruleSearch.addEventListener('input', () => {
    state.ruleQuery = el.ruleSearch.value.trim();
    renderRulesView();
  });
  el.ruleCluster.addEventListener('change', () => {
    state.ruleCluster = el.ruleCluster.value;
    renderRulesView();
  });
  el.ruleMode.addEventListener('change', () => {
    state.ruleMode = el.ruleMode.value;
    renderRulesView();
  });
  el.ruleStatus.addEventListener('change', () => {
    state.ruleStatus = el.ruleStatus.value;
    renderRulesView();
  });
  el.autoRefresh.addEventListener('change', () => {
    try {
      sessionStorage.setItem(AUTO_KEY, el.autoRefresh.checked ? '1' : '0');
    } catch (err) {
      // The preference just does not survive a reload.
    }
    lastTick = Date.now();
  });

  el.spark.addEventListener('pointermove', (event) => {
    const svg = el.spark.querySelector('svg');
    if (!svg) return;
    const rect = svg.getBoundingClientRect();
    state.sparkHover = Math.max(0, Math.min(1, (event.clientX - rect.left) / rect.width));
    drawCrosshair();
  });
  el.spark.addEventListener('pointerleave', () => {
    state.sparkHover = null;
    const svg = el.spark.querySelector('svg');
    if (!svg || document.activeElement !== svg) state.sparkIndex = null;
    drawCrosshair();
  });

  el.tabPanel.addEventListener('pointerover', (event) => {
    const node = event.target.closest ? event.target.closest('.tnode') : null;
    if (node) showNodeTip(node);
  });
  el.tabPanel.addEventListener('pointerout', (event) => {
    const node = event.target.closest ? event.target.closest('.tnode') : null;
    if (node && !(event.relatedTarget && node.contains(event.relatedTarget))) hideTip();
  });
  el.tabPanel.addEventListener('focusin', (event) => {
    const node = event.target.closest ? event.target.closest('.tnode') : null;
    if (node) showNodeTip(node);
  });
  el.tabPanel.addEventListener('focusout', (event) => {
    if (event.target.closest && event.target.closest('.tnode')) hideTip();
  });

  onBackdrop(el.dlgLog, () => el.dlgLog.close());

  let resizeTimer = 0;
  window.addEventListener('resize', () => {
    clearTimeout(resizeTimer);
    resizeTimer = setTimeout(() => {
      if (state.view !== 'clusters') return;
      state.topoSig = '';
      render();
    }, 150);
  });

  window.addEventListener('hashchange', () => {
    const before = state.view + '|' + state.selected + '|' + state.tab;
    readRoute();
    if (state.view + '|' + state.selected + '|' + state.tab === before) return;
    if (state.detail && state.detail.clusterID !== state.selected) state.detail = null;
    state.panelKey = '';
    render();
    refresh();
  });

  // ---- start ----

  try {
    el.autoRefresh.checked = sessionStorage.getItem(AUTO_KEY) !== '0';
  } catch (err) {
    el.autoRefresh.checked = true;
  }
  readRoute();
  renderLog();
  render();
  refresh();
  setInterval(tick, 1000);
})();
