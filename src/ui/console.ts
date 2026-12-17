/**
 * PulseMesh Ops Console — wireframed directly from the Nano Banana design.
 * Uses safe DOM textContent rendering (no innerHTML with untrusted task data)
 * and supports Bearer API token authentication for protected actions.
 */
export function renderOpsConsoleHtml(): string {
  return `<!doctype html>
<html lang="en" class="dark">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>PulseMesh Ops Console</title>
  <style>
    :root { color-scheme: dark; --bg:#020617; --card:#0f172a; --border:#1e293b; --text:#e2e8f0; --muted:#94a3b8; --cyan:#22d3ee; --green:#10b981; --amber:#f59e0b; --red:#ef4444; }
    * { box-sizing:border-box; }
    body { margin:0; font-family:ui-sans-serif,system-ui,-apple-system,Segoe UI,Roboto,sans-serif; background:var(--bg); color:var(--text); }
    .wrap { max-width:1440px; margin:0 auto; padding:16px; display:flex; flex-direction:column; gap:14px; }
    .topbar { display:flex; flex-wrap:wrap; align-items:center; justify-content:space-between; gap:12px; padding:12px 16px; background:var(--card); border:1px solid var(--border); border-radius:12px; }
    .brand { display:flex; align-items:center; gap:10px; font-weight:700; font-size:16px; }
    .pill { display:inline-flex; align-items:center; gap:6px; padding:3px 10px; border-radius:999px; font-size:11px; font-weight:600; border:1px solid var(--border); background:#0b1220; }
    .pill.ok { color:#34d399; border-color:rgba(16,185,129,.35); background:rgba(16,185,129,.12); }
    .pill.warn { color:#fbbf24; border-color:rgba(245,158,11,.35); background:rgba(245,158,11,.12); }
    .pill.bad { color:#f87171; border-color:rgba(239,68,68,.35); background:rgba(239,68,68,.12); }
    .pill.info { color:#38bdf8; border-color:rgba(56,189,248,.35); background:rgba(56,189,248,.12); }
    .kpis { display:flex; flex-wrap:wrap; gap:8px; align-items:center; }
    .grid-top { display:grid; grid-template-columns:2fr 1fr; gap:14px; }
    .shards { display:grid; grid-template-columns:repeat(4,1fr); gap:10px; }
    .card { background:var(--card); border:1px solid var(--border); border-radius:12px; padding:14px; }
    .card h2 { margin:0 0 8px 0; font-size:12px; text-transform:uppercase; letter-spacing:.06em; color:var(--muted); display:flex; justify-content:space-between; align-items:center; }
    .big { font-size:22px; font-weight:700; margin:4px 0; }
    .sub { font-size:11px; color:var(--muted); font-family:ui-monospace,monospace; }
    .grid-main { display:grid; grid-template-columns:1.65fr 1fr; gap:14px; }
    table { width:100%; border-collapse:collapse; font-size:12px; }
    th, td { text-align:left; padding:8px 6px; border-bottom:1px solid var(--border); font-family:ui-monospace,monospace; }
    th { color:var(--muted); font-family:ui-sans-serif,sans-serif; font-size:11px; text-transform:uppercase; }
    .btn { cursor:pointer; border:1px solid var(--border); background:#1e293b; color:var(--text); border-radius:8px; padding:6px 12px; font-size:12px; font-weight:600; }
    .btn:hover { background:#334155; }
    .btn.amber { background:#d97706; border-color:#f59e0b; color:#fff; }
    .btn.cyan { background:#0284c7; border-color:#38bdf8; color:#fff; }
    .btn.red { background:#dc2626; border-color:#ef4444; color:#fff; }
    input.tok { border:1px solid var(--border); background:#020617; color:var(--text); border-radius:8px; padding:5px 10px; font-size:11px; width:170px; }
    pre { margin:0; background:#020617; border:1px solid var(--border); border-radius:8px; padding:10px; font-size:11px; overflow:auto; max-height:190px; color:#cbd5e1; }
    .row-actions { display:flex; gap:8px; flex-wrap:wrap; margin-top:10px; }
    @media (max-width: 1024px) { .grid-top, .grid-main { grid-template-columns:1fr; } .shards { grid-template-columns:repeat(2,1fr); } }
  </style>
</head>
<body>
  <div class="wrap">
    <header class="topbar">
      <div class="brand">
        <span>PulseMesh Ops Console</span>
        <span class="pill info">v2.0</span>
        <span id="readyPill" class="pill ok">READY · Streams</span>
      </div>
      <div class="kpis">
        <span id="kpiProcessed" class="pill info">Processed: 0</span>
        <span id="kpiDepth" class="pill info">Queue Depth: 0</span>
        <span id="kpiDlq" class="pill warn">DLQ: 0</span>
        <span id="kpiBackpressure" class="pill ok">Backpressure: NORMAL</span>
        <span id="kpiAuth" class="pill info">Auth: Open Dev</span>
        <input id="apiKeyInput" class="tok" type="password" placeholder="Bearer API Key (optional)" aria-label="PulseMesh API Key" />
      </div>
    </header>

    <section class="grid-top">
      <div class="shards" id="shardsGrid"></div>
      <div class="card">
        <h2>Prometheus /metrics · Rate Limiter <span id="rlText" class="sub"></span></h2>
        <div style="display:flex;align-items:center;justify-content:space-between;gap:12px;">
          <div>
            <div class="sub">Stream Saturation</div>
            <div id="satPct" class="big">0.0%</div>
            <div id="reclaimText" class="sub">XAUTOCLAIM Reclaimed: 0</div>
          </div>
          <div style="flex:1">
            <div class="sub" style="margin-bottom:4px;">Default Token Bucket</div>
            <div style="height:10px;background:#020617;border-radius:999px;overflow:hidden;border:1px solid var(--border)">
              <div id="rlBar" style="height:100%;width:100%;background:linear-gradient(90deg,#10b981,#22d3ee)"></div>
            </div>
            <div class="row-actions">
              <button class="btn cyan" onclick="injectTask(false)">+ Enqueue Task</button>
              <button class="btn red" onclick="injectTask(true)">Inject Poison Pill</button>
              <button class="btn" onclick="testConflict()">Test 409 Conflict</button>
            </div>
          </div>
        </div>
        <div id="actionStatus" class="sub" style="margin-top:8px;">Ready.</div>
      </div>
    </section>

    <section class="grid-main">
      <div class="card">
        <h2>Task Lifecycle &amp; Idempotency Stream <span id="taskCount" class="sub">0 events</span></h2>
        <div style="overflow:auto;max-height:360px">
          <table>
            <thead>
              <tr><th>Trace ID (W3C)</th><th>Entry ID</th><th>Partition</th><th>Payload Hash</th><th>Status</th><th>Attempt</th></tr>
            </thead>
            <tbody id="taskRows"></tbody>
          </table>
        </div>
      </div>

      <div class="card">
        <h2>Dead Letter Queue (DLQ) &amp; Replay Inspector <span id="dlqCount" class="sub">0 items</span></h2>
        <pre id="dlqPreview">No failed tasks in DLQ.</pre>
        <div class="row-actions">
          <button id="replayBtn" class="btn amber" onclick="replayFirstDlq()" disabled>Replay Task</button>
        </div>
        <div style="margin-top:14px;border-top:1px solid var(--border);padding-top:10px">
          <h2>Graceful Drain / XAUTOCLAIM Worker</h2>
          <div id="workerMeta" class="sub">worker: api-worker · minIdleMs: 5000</div>
        </div>
      </div>
    </section>
  </div>

  <script>
    let latestDlqId = null;
    function authHeaders(extra) {
      const h = Object.assign({}, extra || {});
      const tok = document.getElementById('apiKeyInput').value.trim();
      if (tok) h['authorization'] = 'Bearer ' + tok;
      return h;
    }

    function cell(text) {
      const td = document.createElement('td');
      td.textContent = text;
      return td;
    }

    async function refresh() {
      try {
        const res = await fetch('/api/overview', { headers: authHeaders() });
        if (!res.ok) {
          document.getElementById('actionStatus').textContent = 'Overview returned HTTP ' + res.status + ' (enter API key if protected)';
          return;
        }
        const data = await res.json();
        document.getElementById('kpiProcessed').textContent = 'Processed: ' + data.stats.processed;
        document.getElementById('kpiDepth').textContent = 'Queue Depth: ' + data.totalPending;
        document.getElementById('kpiDlq').textContent = 'DLQ: ' + data.dlq.length;
        const bp = document.getElementById('kpiBackpressure');
        bp.textContent = 'Backpressure: ' + (data.backpressureActive ? 'THROTTLED (503)' : 'NORMAL');
        bp.className = 'pill ' + (data.backpressureActive ? 'bad' : 'ok');
        document.getElementById('kpiAuth').textContent = 'Auth: ' + (data.authRequired ? 'Bearer Active' : 'Open Dev');
        document.getElementById('satPct').textContent = data.saturationPct.toFixed(1) + '%';
        document.getElementById('reclaimText').textContent = 'XAUTOCLAIM Reclaimed: ' + data.stats.reclaimed;
        document.getElementById('rlText').textContent = data.rateLimiter.remaining + '/' + data.rateLimiter.limit;
        document.getElementById('rlBar').style.width = Math.max(2, (data.rateLimiter.remaining / data.rateLimiter.limit) * 100) + '%';

        const sg = document.getElementById('shardsGrid');
        sg.replaceChildren();
        for (const s of data.shards) {
          const card = document.createElement('div');
          card.className = 'card';
          const h2 = document.createElement('h2');
          h2.textContent = s.name + ' ';
          const pill = document.createElement('span');
          pill.className = 'pill ok';
          pill.textContent = 'ONLINE';
          h2.appendChild(pill);
          const big = document.createElement('div');
          big.className = 'big';
          big.textContent = String(s.xlen) + ' msgs';
          const sub = document.createElement('div');
          sub.className = 'sub';
          sub.textContent = 'Pending: ' + s.pending + ' · Lag: ' + s.lagMs + 'ms';
          card.append(h2, big, sub);
          sg.appendChild(card);
        }

        document.getElementById('taskCount').textContent = data.recentTasks.length + ' recent';
        const tbody = document.getElementById('taskRows');
        tbody.replaceChildren();
        for (const t of data.recentTasks) {
          const tr = document.createElement('tr');
          const tone = t.status === 'SUCCEEDED' ? 'ok' : t.status === 'DLQ' || t.status === 'FAILED' ? 'bad' : 'info';
          const statusTd = document.createElement('td');
          const badge = document.createElement('span');
          badge.className = 'pill ' + tone;
          badge.textContent = t.status;
          statusTd.appendChild(badge);
          tr.append(
            cell(t.traceId || '-'),
            cell(t.entryId),
            cell(t.partitionKey),
            cell(t.payloadHash || '-'),
            statusTd,
            cell(String(t.attempt) + '/5'),
          );
          tbody.appendChild(tr);
        }

        document.getElementById('dlqCount').textContent = data.dlq.length + ' items';
        if (data.dlq.length > 0) {
          latestDlqId = data.dlq[0].entryId;
          document.getElementById('dlqPreview').textContent = JSON.stringify(data.dlq[0], null, 2);
          document.getElementById('replayBtn').disabled = false;
        } else {
          latestDlqId = null;
          document.getElementById('dlqPreview').textContent = 'No failed tasks in DLQ.';
          document.getElementById('replayBtn').disabled = true;
        }
      } catch {}
    }

    async function injectTask(poison) {
      const key = 'ui-' + Date.now() + '-' + Math.random().toString(16).slice(2,6);
      const r = await fetch('/ingest', {
        method: 'POST',
        headers: authHeaders({ 'content-type': 'application/json', 'idempotency-key': key }),
        body: JSON.stringify({
          type: poison ? 'ops.poison_demo' : 'telemetry.ingest',
          partitionKey: 'org:' + (Math.floor(Math.random()*4)+1),
          payload: poison ? { simulatePoison: true, ts: Date.now() } : { seq: Date.now() }
        })
      });
      document.getElementById('actionStatus').textContent = 'POST /ingest -> HTTP ' + r.status;
      setTimeout(refresh, 150);
    }

    async function testConflict() {
      const key = 'conflict-demo-' + Math.floor(Date.now() / 10000);
      await fetch('/ingest', {
        method: 'POST',
        headers: authHeaders({ 'content-type': 'application/json', 'idempotency-key': key }),
        body: JSON.stringify({ type: 'ops.check', partitionKey: 'org:1', payload: { v: 1 } })
      });
      const r = await fetch('/ingest', {
        method: 'POST',
        headers: authHeaders({ 'content-type': 'application/json', 'idempotency-key': key }),
        body: JSON.stringify({ type: 'ops.check', partitionKey: 'org:1', payload: { v: 2 } })
      });
      document.getElementById('actionStatus').textContent = 'Idempotency conflict probe returned HTTP ' + r.status;
      refresh();
    }

    async function replayFirstDlq() {
      if (!latestDlqId) return;
      const r = await fetch('/dlq/' + encodeURIComponent(latestDlqId) + '/replay', {
        method: 'POST',
        headers: authHeaders()
      });
      document.getElementById('actionStatus').textContent = 'POST /dlq/.../replay -> HTTP ' + r.status;
      setTimeout(refresh, 150);
    }

    refresh();
    setInterval(refresh, 1500);
  </script>
</body>
</html>`;
}
