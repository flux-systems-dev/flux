//! Embedded zero-dependency Flux Operations & Workflow DAG Console served at `GET /ui` on `--metrics-listen`.
//! Zero external CDN dependencies — works 100% air-gapped inside private BYOC VPCs.

pub const FLUX_WEB_CONSOLE_HTML: &str = r##"<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="utf-8" />
<meta name="viewport" content="width=device-width, initial-scale=1" />
<title>Fluxd Console — Bare-Metal Durable Execution</title>
<style>
  :root {
    --bg: #0b0e13;
    --panel: #11161f;
    --panel-alt: #161c27;
    --border: #222b3a;
    --text: #e6edf5;
    --muted: #8b97a8;
    --cyan: #38bdf8;
    --rust: #ea580c;
    --green: #22c55e;
    --red: #ef4444;
    --amber: #f59e0b;
    --mono: ui-monospace, SFMono-Regular, Menlo, Monaco, Consolas, monospace;
    --sans: system-ui, BlinkMacSystemFont, "Inter", "Segoe UI", Roboto, sans-serif;
  }
  * { box-sizing: border-box; }
  body {
    margin: 0;
    background: var(--bg);
    color: var(--text);
    font-family: var(--sans);
    font-size: 13px;
    line-height: 1.45;
  }
  header {
    display: flex;
    align-items: center;
    justify-content: space-between;
    padding: 12px 20px;
    background: var(--panel);
    border-bottom: 1px solid var(--border);
    position: sticky;
    top: 0;
    z-index: 10;
  }
  .brand {
    display: flex;
    align-items: center;
    gap: 10px;
    font-weight: 600;
    font-size: 15px;
    letter-spacing: -0.01em;
  }
  .brand-mark {
    width: 10px;
    height: 10px;
    border-radius: 2px;
    background: var(--cyan);
  }
  .brand span.sub {
    color: var(--muted);
    font-weight: 400;
    font-family: var(--mono);
    font-size: 12px;
  }
  .controls {
    display: flex;
    align-items: center;
    gap: 10px;
  }
  .pill {
    font-family: var(--mono);
    font-size: 11px;
    padding: 3px 8px;
    border-radius: 4px;
    border: 1px solid var(--border);
    background: var(--panel-alt);
    color: var(--muted);
  }
  .pill.ok { color: var(--green); border-color: rgba(34,197,94,0.35); }
  button, select, input {
    background: var(--panel-alt);
    color: var(--text);
    border: 1px solid var(--border);
    border-radius: 5px;
    padding: 5px 10px;
    font-size: 12px;
    font-family: inherit;
  }
  button { cursor: pointer; }
  button:hover { border-color: var(--cyan); }
  button.active { border-color: var(--cyan); color: var(--cyan); }
  main { padding: 16px 20px; max-width: 1680px; margin: 0 auto; }
  .kpi-grid {
    display: grid;
    grid-template-columns: repeat(4, minmax(0, 1fr));
    gap: 12px;
    margin-bottom: 16px;
  }
  .card {
    background: var(--panel);
    border: 1px solid var(--border);
    border-radius: 6px;
    padding: 12px 14px;
  }
  .kpi-label {
    color: var(--muted);
    font-size: 11px;
    text-transform: uppercase;
    letter-spacing: 0.05em;
  }
  .kpi-val {
    font-family: var(--mono);
    font-size: 22px;
    font-weight: 600;
    margin-top: 4px;
    font-variant-numeric: tabular-nums;
  }
  .kpi-sub {
    color: var(--muted);
    font-family: var(--mono);
    font-size: 11px;
    margin-top: 3px;
  }
  .section-title {
    font-size: 12px;
    font-weight: 600;
    text-transform: uppercase;
    letter-spacing: 0.05em;
    color: var(--muted);
    margin: 0 0 10px 0;
    display: flex;
    justify-content: space-between;
    align-items: center;
  }
  table {
    width: 100%;
    border-collapse: collapse;
    font-family: var(--mono);
    font-size: 12px;
    font-variant-numeric: tabular-nums;
  }
  th, td {
    text-align: left;
    padding: 7px 10px;
    border-bottom: 1px solid var(--border);
    white-space: nowrap;
  }
  th {
    color: var(--muted);
    font-weight: 500;
    font-size: 11px;
    background: var(--panel-alt);
  }
  tr.wf-row { cursor: pointer; }
  tr.wf-row:hover { background: rgba(56, 189, 248, 0.06); }
  tr.wf-row.selected { background: rgba(56, 189, 248, 0.12); }
  .bar-wrap {
    width: 90px;
    height: 6px;
    background: #1d2533;
    border-radius: 3px;
    overflow: hidden;
    display: inline-block;
    vertical-align: middle;
    margin-right: 6px;
  }
  .bar-fill { height: 100%; background: var(--cyan); }
  .split {
    display: grid;
    grid-template-columns: 1.15fr 1fr;
    gap: 14px;
    margin-top: 16px;
  }
  @media (max-width: 1100px) {
    .kpi-grid { grid-template-columns: repeat(2, 1fr); }
    .split { grid-template-columns: 1fr; }
  }
  .badge {
    display: inline-block;
    padding: 1px 6px;
    border-radius: 3px;
    font-size: 10px;
    font-weight: 600;
    font-family: var(--mono);
  }
  .st-Completed { color: var(--green); background: rgba(34,197,94,0.12); }
  .st-Running { color: var(--cyan); background: rgba(56,189,248,0.14); }
  .st-Failed, .st-Terminated { color: var(--red); background: rgba(239,68,68,0.14); }
  .st-Canceled { color: var(--amber); background: rgba(245,158,11,0.14); }
  .badge-fork { color: #fdba74; background: rgba(234,88,12,0.2); margin-left: 5px; }
  .badge-child { color: #c4b5fd; background: rgba(139,92,246,0.2); margin-left: 5px; }
  .filter-row {
    display: flex;
    gap: 8px;
    margin-bottom: 10px;
    flex-wrap: wrap;
  }
  .filter-row input { flex: 1; min-width: 200px; }
  .scroll-box {
    max-height: 560px;
    overflow: auto;
    border: 1px solid var(--border);
    border-radius: 5px;
  }
  .branch-strip {
    display: flex;
    gap: 6px;
    flex-wrap: wrap;
    margin: 8px 0 12px 0;
    padding: 8px;
    background: var(--panel-alt);
    border: 1px solid var(--border);
    border-radius: 5px;
  }
  .ev-item {
    border-bottom: 1px solid var(--border);
    padding: 8px 10px;
    font-family: var(--mono);
    font-size: 11.5px;
  }
  .ev-head {
    display: flex;
    justify-content: space-between;
    gap: 8px;
  }
  .ev-id { color: var(--muted); min-width: 34px; display: inline-block; }
  .ev-type { color: var(--cyan); font-weight: 600; }
  .ev-type.err { color: var(--red); }
  .ev-type.done { color: var(--green); }
  .ev-delta { color: var(--muted); }
  .ev-detail { color: var(--text); margin-top: 3px; word-break: break-all; }
  .ev-payload {
    margin-top: 5px;
    padding: 6px 8px;
    background: #090c10;
    border: 1px solid var(--border);
    border-radius: 4px;
    color: #cbd5e1;
    white-space: pre-wrap;
    word-break: break-all;
    max-height: 140px;
    overflow: auto;
  }
  .meta-kv {
    display: grid;
    grid-template-columns: repeat(2, minmax(0, 1fr));
    gap: 6px 12px;
    font-family: var(--mono);
    font-size: 11.5px;
    margin-bottom: 10px;
    padding: 8px 10px;
    background: var(--panel-alt);
    border-radius: 5px;
    border: 1px solid var(--border);
  }
  .meta-kv span.k { color: var(--muted); }
</style>
</head>
<body>
<header>
  <div class="brand">
    <div class="brand-mark"></div>
    <div>fluxd</div>
    <span class="sub" id="hdr-version">v1.26.0-flux • 0 B/op Arena</span>
  </div>
  <div class="controls">
    <span class="pill ok" id="hdr-health">CONNECTING…</span>
    <select id="poll-interval">
      <option value="1500">Refresh: 1.5s</option>
      <option value="5000">Refresh: 5s</option>
      <option value="0">Paused</option>
    </select>
    <button id="btn-refresh-now">Refresh Now</button>
  </div>
</header>

<main>
  <div class="kpi-grid">
    <div class="card">
      <div class="kpi-label">Pinned Shards / Leaders</div>
      <div class="kpi-val" id="kpi-shards">-</div>
      <div class="kpi-sub" id="kpi-terms">VSR Quorum</div>
    </div>
    <div class="card">
      <div class="kpi-label">Hot Slab Executions</div>
      <div class="kpi-val" id="kpi-hot">-</div>
      <div class="kpi-sub" id="kpi-evicted">0 archived evictions</div>
    </div>
    <div class="card">
      <div class="kpi-label">WAL Sectors Committed</div>
      <div class="kpi-val" id="kpi-lsn">-</div>
      <div class="kpi-sub" id="kpi-epochs">4 KiB O_DIRECT Sectors</div>
    </div>
    <div class="card">
      <div class="kpi-label">BLAKE3 CAS Arena</div>
      <div class="kpi-val" id="kpi-cas">-</div>
      <div class="kpi-sub" id="kpi-cas-sub">0 dedup hits • 0 wraps</div>
    </div>
  </div>

  <div class="card">
    <div class="section-title">
      <span>Shared-Nothing Pinned Shards</span>
      <span style="font-family:var(--mono);font-size:11px" id="last-updated"></span>
    </div>
    <div style="overflow-x:auto">
      <table>
        <thead>
          <tr>
            <th>SHARD</th>
            <th>ROLE</th>
            <th>TERM</th>
            <th>WAL EPOCH</th>
            <th>NEXT LSN</th>
            <th>HOT SLAB</th>
            <th>DAG CHUNKS / STEPS</th>
            <th>LRU EVICTED</th>
            <th>CAS BLOBS / WRAPS</th>
            <th>META JOURNAL</th>
          </tr>
        </thead>
        <tbody id="shards-tbody"></tbody>
      </table>
    </div>
  </div>

  <div class="split">
    <div class="card">
      <div class="section-title">
        <span>Workflow Executions &amp; Fork(N) Branches</span>
        <span id="wf-count-label" style="font-family:var(--mono)">0 shown</span>
      </div>
      <div class="filter-row">
        <input id="wf-search" type="text" placeholder="Filter by workflow_id, type, run_id, or task_queue…" />
        <select id="wf-status-filter">
          <option value="">All Statuses</option>
          <option value="Running">Running</option>
          <option value="Completed">Completed</option>
          <option value="Failed">Failed / Terminated</option>
          <option value="Forked">Fork(N) Branches Only</option>
        </select>
      </div>
      <div class="scroll-box">
        <table>
          <thead>
            <tr>
              <th>SHARD</th>
              <th>STATUS</th>
              <th>WORKFLOW ID</th>
              <th>TYPE</th>
              <th>QUEUE</th>
              <th>STEPS</th>
            </tr>
          </thead>
          <tbody id="wf-tbody"></tbody>
        </table>
      </div>
    </div>

    <div class="card">
      <div class="section-title">
        <span>Execution Trace &amp; CoW Branch Inspector</span>
        <span id="trace-run-short" style="font-family:var(--mono)">Select a workflow</span>
      </div>
      <div id="inspector-empty" style="color:var(--muted);padding:32px 12px;text-align:center">
        Click any workflow row on the left to inspect its deterministic event timeline, active retries, and <code>workflow.fork(N)</code> sibling branches.
      </div>
      <div id="inspector-content" style="display:none">
        <div class="meta-kv" id="trace-meta"></div>
        <div id="branch-tree-box" style="display:none">
          <div style="font-size:11px;color:var(--muted);margin-bottom:4px">CoW Merkle-DAG Sibling Runs (same workflow_id):</div>
          <div class="branch-strip" id="branch-strip"></div>
        </div>
        <div id="pending-acts-box" style="display:none;margin-bottom:10px"></div>
        <div class="scroll-box" id="events-box" style="max-height:430px"></div>
      </div>
    </div>
  </div>
</main>

<script>
let allWorkflows = [];
let selectedKey = null; // { namespace, workflow_id, run_id }
let timerHandle = null;

function fmtBytes(b) {
  if (b >= 1048576) return (b / 1048576).toFixed(2) + ' MiB';
  if (b >= 1024) return (b / 1024).toFixed(1) + ' KiB';
  return b + ' B';
}

function esc(s) {
  return String(s ?? '').replace(/[&<>"']/g, c => ({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
}

function statusClass(st) {
  if (st.startsWith('Running')) return 'st-Running';
  if (st === 'Completed') return 'st-Completed';
  if (st === 'Canceled') return 'st-Canceled';
  return 'st-Failed';
}

async function refreshAll() {
  try {
    const [stRes, wfRes] = await Promise.all([
      fetch('/status.json'),
      fetch('/workflows.json?limit=250')
    ]);
    if (!stRes.ok || !wfRes.ok) {
      document.getElementById('hdr-health').textContent =
        (stRes.status === 401 || wfRes.status === 401) ? 'AUTH REQUIRED' : 'DISCONNECTED';
      return;
    }
    const st = await stRes.json();
    const wf = await wfRes.json();

    document.getElementById('hdr-health').textContent =
      `ONLINE • ${st.shards_count} SHARDS`;
    document.getElementById('kpi-shards').textContent =
      `${st.leaders_count} / ${st.shards_count}`;
    const shards = st.shards || [];
    const maxTerm = shards.reduce((m, s) => Math.max(m, s.consensus_term), 1);
    document.getElementById('kpi-terms').textContent = `Consensus Term ${maxTerm}`;

    const capTotal = shards.reduce((a, s) => a + s.hot_executions_capacity, 0);
    document.getElementById('kpi-hot').textContent =
      `${st.hot_executions_total.toLocaleString()} / ${capTotal.toLocaleString()}`;
    document.getElementById('kpi-evicted').textContent =
      `${st.archived_evictions_total.toLocaleString()} archived LRU evictions`;

    const totalLsn = shards.reduce((a, s) => a + s.wal_next_lsn, 0);
    const maxEp = shards.reduce((m, s) => Math.max(m, s.wal_segment_epoch), 1);
    document.getElementById('kpi-lsn').textContent = totalLsn.toLocaleString();
    document.getElementById('kpi-epochs').textContent = `Max WAL Epoch ${maxEp}`;

    const casBytes = shards.reduce((a, s) => a + s.cas_bytes_written, 0);
    const casBlobs = shards.reduce((a, s) => a + s.cas_unique_blobs, 0);
    const casDedup = shards.reduce((a, s) => a + s.cas_dedup_hits, 0);
    const casWraps = shards.reduce((a, s) => a + s.cas_wraps_total, 0);
    document.getElementById('kpi-cas').textContent = fmtBytes(casBytes);
    document.getElementById('kpi-cas-sub').textContent =
      `${casBlobs} blobs • ${casDedup} dedup • ${casWraps} GC wraps`;

    document.getElementById('last-updated').textContent =
      'Updated ' + new Date().toLocaleTimeString();

    const sb = document.getElementById('shards-tbody');
    sb.innerHTML = shards.map(s => {
      const pct = s.hot_executions_capacity > 0
        ? Math.min(100, (s.hot_executions / s.hot_executions_capacity) * 100)
        : 0;
      return `<tr>
        <td>#${s.shard_id}</td>
        <td><span class="badge ${s.is_leader ? 'st-Completed' : 'st-Running'}">${esc(s.role)}</span></td>
        <td>${s.consensus_term}</td>
        <td>${s.wal_segment_epoch}</td>
        <td>${s.wal_next_lsn.toLocaleString()}</td>
        <td><div class="bar-wrap"><div class="bar-fill" style="width:${pct.toFixed(1)}%"></div></div>${s.hot_executions}/${s.hot_executions_capacity}</td>
        <td>${s.dag_live_chunks} / ${s.dag_live_steps}</td>
        <td>${s.archived_evictions_total.toLocaleString()}</td>
        <td>${s.cas_unique_blobs} / ${s.cas_wraps_total}</td>
        <td>${fmtBytes(s.meta_journal_bytes)}</td>
      </tr>`;
    }).join('');

    allWorkflows = wf.workflows || [];
    renderWorkflows();
    if (selectedKey) {
      await loadHistory(selectedKey.namespace, selectedKey.workflow_id, selectedKey.run_id, false);
    }
  } catch (err) {
    document.getElementById('hdr-health').textContent = 'DISCONNECTED';
  }
}

function renderWorkflows() {
  const q = document.getElementById('wf-search').value.trim().toLowerCase();
  const sf = document.getElementById('wf-status-filter').value;
  const filtered = allWorkflows.filter(w => {
    if (sf === 'Running' && !w.status.startsWith('Running')) return false;
    if (sf === 'Completed' && w.status !== 'Completed') return false;
    if (sf === 'Failed' && !(w.status === 'Failed' || w.status === 'Terminated')) return false;
    if (sf === 'Forked' && !(w.branch_id > 0)) return false;
    if (!q) return true;
    return w.workflow_id.toLowerCase().includes(q)
      || w.workflow_type.toLowerCase().includes(q)
      || w.task_queue.toLowerCase().includes(q)
      || w.run_id.toLowerCase().includes(q);
  });
  document.getElementById('wf-count-label').textContent = `${filtered.length} shown`;
  const tb = document.getElementById('wf-tbody');
  tb.innerHTML = filtered.map(w => {
    const isSel = selectedKey && selectedKey.namespace === w.namespace && selectedKey.workflow_id === w.workflow_id && selectedKey.run_id === w.run_id;
    const forkBadge = w.branch_id > 0 ? `<span class="badge badge-fork">FORK #${w.branch_id}</span>` : '';
    const childBadge = w.parent_workflow_id ? `<span class="badge badge-child">CHILD</span>` : '';
    return `<tr class="wf-row ${isSel ? 'selected' : ''}" data-ns="${esc(w.namespace)}" data-wf="${esc(w.workflow_id)}" data-run="${esc(w.run_id)}">
      <td>#${w.shard_id}</td>
      <td><span class="badge ${statusClass(w.status)}">${esc(w.status)}</span></td>
      <td>${esc(w.workflow_id)}${forkBadge}${childBadge}</td>
      <td>${esc(w.workflow_type)}</td>
      <td>${esc(w.task_queue)}</td>
      <td title="${w.billable_steps ?? 0} billable / ${w.step_count} total steps">${w.step_count} (${w.billable_steps ?? 0})</td>
    </tr>`;
  }).join('');
}

async function selectWf(namespace, workflow_id, run_id) {
  selectedKey = { namespace, workflow_id, run_id };
  renderWorkflows();
  await loadHistory(namespace, workflow_id, run_id, true);
}

async function loadHistory(namespace, workflow_id, run_id, scrollTop) {
  const url = `/api/history.json?namespace=${encodeURIComponent(namespace)}&workflow_id=${encodeURIComponent(workflow_id)}&run_id=${encodeURIComponent(run_id)}`;
  const res = await fetch(url);
  if (!res.ok) return;
  const data = await res.json();

  document.getElementById('inspector-empty').style.display = 'none';
  document.getElementById('inspector-content').style.display = 'block';
  document.getElementById('trace-run-short').textContent = data.run_id.slice(0, 13) + '…';

  document.getElementById('trace-meta').innerHTML = `
    <div><span class="k">Workflow ID:</span> ${esc(data.workflow_id)}</div>
    <div><span class="k">Status:</span> <span class="badge ${statusClass(data.status)}">${esc(data.status)}</span></div>
    <div><span class="k">Type:</span> ${esc(data.workflow_type)}</div>
    <div><span class="k">Task Queue:</span> ${esc(data.task_queue)}</div>
    <div><span class="k">Run ID:</span> ${esc(data.run_id)}</div>
    <div><span class="k">Events:</span> ${data.events.length} (${data.duration_ms} ms)</div>
  `;

  const siblings = allWorkflows.filter(w => w.workflow_id === workflow_id && w.namespace === namespace);
  const bBox = document.getElementById('branch-tree-box');
  if (siblings.length > 1) {
    bBox.style.display = 'block';
    siblings.sort((a, b) => (a.branch_id || 0) - (b.branch_id || 0));
    document.getElementById('branch-strip').innerHTML = siblings.map(s => {
      const label = (s.branch_id || 0) === 0 ? 'trunk-0' : `branch-${s.branch_id}`;
      const active = s.run_id === run_id ? 'active' : '';
      return `<button class="${active}" data-ns="${esc(s.namespace)}" data-wf="${esc(s.workflow_id)}" data-run="${esc(s.run_id)}">${label} (${esc(s.status)})</button>`;
    }).join('');
  } else {
    bBox.style.display = 'none';
  }

  const pBox = document.getElementById('pending-acts-box');
  if (data.pending_activities && data.pending_activities.length > 0) {
    pBox.style.display = 'block';
    pBox.innerHTML = `<div style="font-size:11px;color:var(--muted);margin-bottom:4px">In-Flight Activities (${data.pending_activities.length}):</div>` +
      data.pending_activities.map(a =>
        `<span class="pill" style="margin-right:6px">${esc(a.activity_type)} #${esc(a.activity_id)} • attempt ${a.attempt} • ${esc(a.state)}</span>`
      ).join('');
  } else {
    pBox.style.display = 'none';
  }

  const evBox = document.getElementById('events-box');
  const t0 = data.events.length > 0 ? data.events[0].timestamp_ms : 0;
  evBox.innerHTML = data.events.map(ev => {
    const delta = ev.timestamp_ms >= t0 ? `+${ev.timestamp_ms - t0}ms` : '';
    let cls = '';
    if (ev.event_type.includes('FAILED') || ev.event_type.includes('TIMED_OUT') || ev.event_type.includes('TERMINATED')) cls = 'err';
    else if (ev.event_type.includes('COMPLETED')) cls = 'done';
    const payloadHtml = ev.payload_preview
      ? `<div class="ev-payload">${esc(ev.payload_preview)}</div>`
      : '';
    return `<div class="ev-item">
      <div class="ev-head">
        <div><span class="ev-id">#${ev.event_id}</span><span class="ev-type ${cls}">${esc(ev.event_type)}</span></div>
        <span class="ev-delta">${delta}</span>
      </div>
      ${ev.summary ? `<div class="ev-detail">${esc(ev.summary)}</div>` : ''}
      ${payloadHtml}
    </div>`;
  }).join('');
  if (scrollTop) evBox.scrollTop = 0;
}

function setupTimer() {
  if (timerHandle) clearInterval(timerHandle);
  const ms = parseInt(document.getElementById('poll-interval').value, 10);
  if (ms > 0) timerHandle = setInterval(refreshAll, ms);
}
document.getElementById('wf-tbody').addEventListener('click', ev => {
  const row = ev.target.closest('tr.wf-row');
  if (row) selectWf(row.dataset.ns || 'default', row.dataset.wf || '', row.dataset.run || '');
});
document.getElementById('branch-strip').addEventListener('click', ev => {
  const btn = ev.target.closest('button[data-wf]');
  if (btn) selectWf(btn.dataset.ns || 'default', btn.dataset.wf || '', btn.dataset.run || '');
});
document.getElementById('poll-interval').addEventListener('change', setupTimer);
document.getElementById('btn-refresh-now').addEventListener('click', refreshAll);
document.getElementById('wf-search').addEventListener('input', renderWorkflows);
document.getElementById('wf-status-filter').addEventListener('change', renderWorkflows);
refreshAll();
setupTimer();
</script>
</body>
</html>
"##;

/// Embedded SPA static assets (`(relative_path, content_type, bytes)`).
/// Built from `ui/` via `npm run sync-ui` into `crates/flux-temporal-edge/ui_dist/`.
pub const EMBEDDED_UI_ASSETS: &[(&str, &str, &[u8])] = &[
    (
        "index.html",
        "text/html; charset=utf-8",
        include_bytes!("../ui_dist/index.html"),
    ),
    (
        "assets/flux-ui.js",
        "application/javascript; charset=utf-8",
        include_bytes!("../ui_dist/assets/flux-ui.js"),
    ),
    (
        "assets/flux-ui.css",
        "text/css; charset=utf-8",
        include_bytes!("../ui_dist/assets/flux-ui.css"),
    ),
];

/// Resolve `/ui`, `/ui/`, `/ui/assets/*`, and SPA client-route fallbacks `/ui/*`.
pub fn serve_ui_asset(subpath: &str) -> Option<(&'static str, &'static [u8])> {
    let clean = subpath
        .trim_start_matches("/ui")
        .trim_start_matches('/')
        .split('?')
        .next()
        .unwrap_or("");
    if clean.contains("..") {
        return None;
    }
    if !clean.is_empty() {
        for &(rel_path, mime, data) in EMBEDDED_UI_ASSETS {
            if rel_path == clean {
                return Some((mime, data));
            }
        }
    }
    if clean.starts_with("assets/")
        || clean.ends_with(".js")
        || clean.ends_with(".css")
        || clean.ends_with(".map")
        || clean.ends_with(".ico")
        || clean.ends_with(".png")
        || clean.ends_with(".svg")
        || clean.ends_with(".woff2")
    {
        return None;
    }
    for &(rel_path, mime, data) in EMBEDDED_UI_ASSETS {
        if rel_path == "index.html" {
            return Some((mime, data));
        }
    }
    Some(("text/html; charset=utf-8", FLUX_WEB_CONSOLE_HTML.as_bytes()))
}
