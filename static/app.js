const STATE = {
  summary: null,
  incidents: null,
  sleeping: null,
  heatmap: null,
  filteredRows: [],
  selectedCell: null,
};

const COLOR_MAP = {
  G: "#10b981", // Healthy
  R: "#ef4444", // Unplanned down
  P: "#f59e0b", // Planned maintenance down
  S: "#06b6d4", // Sleeping
  M: "#475569", // Missing
  D: "#1e293b", // Decommissioned
};

const STATE_NAMES = {
  G: "Healthy / Active",
  R: "Unplanned Outage (avail=0)",
  P: "Planned Maintenance Outage",
  S: "Sleeping Cell (0 traffic while Day-1 busy)",
  M: "Missing Reading",
  D: "Decommissioned",
};

const T0_MS = Date.parse("2026-12-07T00:00:00Z");

function slotToStrings(slot) {
  const ms = T0_MS + slot * 300 * 1000;
  const d = new Date(ms);
  const utc = d.toISOString().slice(0, 19).replace("T", " ") + " UTC";
  const ist = new Date(ms + 5.5 * 3600 * 1000).toISOString().slice(0, 16).replace("T", " ") + " IST";
  return { utc, ist };
}

async function apiGet(url) {
  const res = await fetch(url);
  const data = await res.json();
  if (!res.ok) throw new Error(data.error || `HTTP ${res.status}`);
  return data;
}

function initTabs() {
  document.querySelectorAll(".tab").forEach((btn) => {
    btn.addEventListener("click", () => {
      document.querySelectorAll(".tab").forEach((b) => b.classList.remove("active"));
      document.querySelectorAll(".tab-panel").forEach((p) => p.classList.remove("active"));
      btn.classList.add("active");
      document.getElementById(`tab-${btn.dataset.tab}`).classList.add("active");
      if (btn.dataset.tab === "heatmap" && STATE.summary) {
        drawHourlyChart(STATE.summary.hourly_stats);
        renderHeatmap();
      }
      if (btn.dataset.tab === "sleeping" && STATE.sleeping) {
        STATE.sleeping.sleeping_cells.forEach((sc, idx) => drawSleepSparkline(`sleepCanvas-${idx}`, sc));
      }
    });
  });
}

function initModals() {
  document.querySelectorAll(".modal-close, .modal-backdrop").forEach((el) => {
    el.addEventListener("click", () => {
      document.querySelectorAll(".modal").forEach((m) => m.classList.add("hidden"));
    });
  });
  document.getElementById("btnConfig").addEventListener("click", () => {
    populateConfigForm();
    document.getElementById("configModal").classList.remove("hidden");
  });
  document.getElementById("btnUploadModal").addEventListener("click", () => {
    document.getElementById("uploadModal").classList.remove("hidden");
  });
  document.getElementById("btnBannerUpload").addEventListener("click", () => {
    document.getElementById("uploadModal").classList.remove("hidden");
  });
  document.getElementById("btnBenchmark").addEventListener("click", runBenchmarkUI);
  document.getElementById("btnRunRecompute").addEventListener("click", runRecomputeUI);
  document.getElementById("btnResetConfig").addEventListener("click", resetConfigUI);
  document.getElementById("uploadForm").addEventListener("submit", uploadCsvsUI);
  document.getElementById("ciClose").addEventListener("click", () => {
    document.getElementById("cellInspector").classList.add("hidden");
  });
}

async function loadAllData() {
  try {
    const health = await apiGet("/api/health");
    if (!health.has_data) {
      document.getElementById("emptyBanner").classList.remove("hidden");
      return;
    }
    document.getElementById("emptyBanner").classList.add("hidden");

    const [summary, incidents, sleeping, heatmap] = await Promise.all([
      apiGet("/api/summary"),
      apiGet("/api/incidents"),
      apiGet("/api/sleeping-cells"),
      apiGet("/api/heatmap"),
    ]);

    STATE.summary = summary;
    STATE.incidents = incidents;
    STATE.sleeping = sleeping;
    STATE.heatmap = heatmap;

    renderSummary(summary);
    populateClusterSelects(heatmap.rows);
    renderHeatmap();
    renderIncidents();
    renderMaintenance(incidents.maintenance_windows);
    renderSleepingCells(sleeping);
  } catch (err) {
    console.error(err);
  }
}

function renderSummary(summary) {
  const a = summary.answers;
  const s = summary.stats;
  const p = summary.performance;

  document.getElementById("handoverRefBadge").textContent = `handover_ref: ${summary.handover_ref}`;
  document.getElementById("kpiClean").textContent = a.A1_clean_readings.toLocaleString();
  document.getElementById("kpiCleanSub").textContent = `${s.raw_rows_streamed.toLocaleString()} streamed · ${s.duplicates_dropped.toLocaleString()} dups removed`;

  document.getElementById("kpiTraffic").textContent = `${a.A2_total_traffic_gb.toLocaleString()} GB`;
  document.getElementById("kpiTrafficSub").textContent = `${s.counter_restarts} counter restarts · 1 GB = 1e9 B`;

  document.getElementById("kpiUnplanned").textContent = a.A3_unplanned_incidents;
  document.getElementById("kpiUnplannedSub").textContent = `${s.planned_incidents} planned (${s.total_incidents} total site incidents)`;

  document.getElementById("kpiPrb").textContent = `${a.A4_mean_prb_pct}%`;
  document.getElementById("kpiPrbSub").textContent = `${s.prb_samples.toLocaleString()} valid samples (CHARLIE ×100)`;

  document.getElementById("kpiSleeping").textContent = s.sleeping_cells_count;
  document.getElementById("kpiSleepingList").textContent = a.A5_sleeping_cells || "None";

  document.getElementById("tabIncCount").textContent = s.total_incidents;
  document.getElementById("tabSleepCount").textContent = s.sleeping_cells_count;

  const errata = summary.dictionary_errata;
  document.getElementById("errataText").textContent =
    `Dictionary claimed "${errata.documented}" — Observed: ${errata.observed_in_data}`;
  document.getElementById("perfPill").textContent =
    `${p.workers} workers · ${p.rows_per_second.toLocaleString()} rows/s (${p.elapsed_seconds}s)`;
  document.getElementById("errataBanner").classList.remove("hidden");

  drawHourlyChart(summary.hourly_stats);
}

function drawHourlyChart(hourly) {
  const canvas = document.getElementById("hourlyChart");
  const dpr = window.devicePixelRatio || 1;
  const width = canvas.parentElement.clientWidth - 32;
  const height = 155;
  canvas.width = width * dpr;
  canvas.height = height * dpr;
  canvas.style.width = `${width}px`;
  canvas.style.height = `${height}px`;

  const ctx = canvas.getContext("2d");
  ctx.scale(dpr, dpr);
  ctx.clearRect(0, 0, width, height);

  const pad = { l: 46, r: 46, t: 14, b: 24 };
  const plotW = width - pad.l - pad.r;
  const plotH = height - pad.t - pad.b;

  const maxTraffic = Math.max(...hourly.map((h) => h.traffic_gb), 1) * 1.1;
  const barW = plotW / hourly.length;

  // Grid & axes
  ctx.strokeStyle = "rgba(148,163,184,0.12)";
  ctx.lineWidth = 1;
  for (let i = 0; i <= 4; i++) {
    const y = pad.t + (plotH * i) / 4;
    ctx.beginPath();
    ctx.moveTo(pad.l, y);
    ctx.lineTo(width - pad.r, y);
    ctx.stroke();
  }

  // Bars for traffic_gb
  hourly.forEach((h, idx) => {
    const x = pad.l + idx * barW + 1;
    const bh = (h.traffic_gb / maxTraffic) * plotH;
    ctx.fillStyle = "rgba(59, 130, 246, 0.35)";
    ctx.fillRect(x, pad.t + plotH - bh, Math.max(2, barW - 2), bh);
  });

  // Day 2 divider at hour 24
  const d2x = pad.l + 24 * barW;
  ctx.strokeStyle = "rgba(248, 250, 252, 0.45)";
  ctx.setLineDash([4, 4]);
  ctx.beginPath();
  ctx.moveTo(d2x, pad.t);
  ctx.lineTo(d2x, pad.t + plotH);
  ctx.stroke();
  ctx.setLineDash([]);

  // PRB % line
  ctx.strokeStyle = "#f59e0b";
  ctx.lineWidth = 2;
  ctx.beginPath();
  hourly.forEach((h, idx) => {
    const x = pad.l + (idx + 0.5) * barW;
    const y = pad.t + plotH - (h.mean_prb_pct / 100) * plotH;
    if (idx === 0) ctx.moveTo(x, y);
    else ctx.lineTo(x, y);
  });
  ctx.stroke();

  // Labels
  ctx.fillStyle = "#94a3b8";
  ctx.font = "11px sans-serif";
  ctx.fillText(`${Math.round(maxTraffic)} GB`, 4, pad.t + 10);
  ctx.fillText("0 GB", 12, pad.t + plotH);
  ctx.fillText("100%", width - pad.r + 6, pad.t + 10);
  ctx.fillText("0%", width - pad.r + 10, pad.t + plotH);
  [0, 12, 24, 36, 47].forEach((idx) => {
    const x = pad.l + idx * barW;
    ctx.fillText(hourly[idx].label_utc, Math.min(width - 70, x), height - 6);
  });
}

function populateClusterSelects(rows) {
  const clusters = [...new Set(rows.map((r) => r.cluster))].sort();
  ["hmCluster", "incClusterFilter"].forEach((id) => {
    const sel = document.getElementById(id);
    const cur = sel.value;
    sel.innerHTML = `<option value="">All Clusters</option>`;
    clusters.forEach((cl) => {
      const opt = document.createElement("option");
      opt.value = cl;
      opt.textContent = cl;
      sel.appendChild(opt);
    });
    sel.value = cur;
  });
}

function renderHeatmap() {
  if (!STATE.heatmap) return;
  const q = document.getElementById("hmSearch").value.trim().toLowerCase();
  const cl = document.getElementById("hmCluster").value;
  const vn = document.getElementById("hmVendor").value;
  const bd = document.getElementById("hmBand").value;
  const flt = document.getElementById("hmFilter").value;

  const rows = STATE.heatmap.rows.filter((r) => {
    if (q && !r.cell_id.toLowerCase().includes(q) && !r.site_id.toLowerCase().includes(q)) return false;
    if (cl && r.cluster !== cl) return false;
    if (vn && r.vendor !== vn) return false;
    if (bd && String(r.band_mhz) !== bd) return false;
    if (flt === "incidents" && !r.states.includes("R") && !r.states.includes("P")) return false;
    if (flt === "sleeping" && !r.is_sleeping) return false;
    if (flt === "decommissioned" && r.status !== "decommissioned") return false;
    return true;
  });

  STATE.filteredRows = rows;
  document.getElementById("hmCountLabel").textContent = `${rows.length} of ${STATE.heatmap.rows.length} cells shown`;

  const canvas = document.getElementById("heatmapCanvas");
  const labelW = 92;
  const colW = 2; // 576 * 2 = 1152px
  const rowH = rows.length <= 60 ? 10 : rows.length <= 160 ? 5 : 3;
  const totalW = labelW + 576 * colW;
  const totalH = Math.max(40, rows.length * rowH);

  canvas.width = totalW;
  canvas.height = totalH;
  canvas.style.width = `${totalW}px`;
  canvas.style.height = `${totalH}px`;

  const ctx = canvas.getContext("2d");
  ctx.fillStyle = "#080c14";
  ctx.fillRect(0, 0, totalW, totalH);

  rows.forEach((r, rowIdx) => {
    const y = rowIdx * rowH;
    if (rowH >= 5 || rowIdx % 5 === 0) {
      ctx.fillStyle = r.is_sleeping ? "#67e8f9" : "#94a3b8";
      ctx.font = rowH >= 9 ? "10px monospace" : "8px monospace";
      ctx.fillText(r.cell_id, 4, y + Math.min(rowH, 9));
    }
    const st = r.states;
    for (let slot = 0; slot < 576; slot++) {
      const ch = st[slot];
      ctx.fillStyle = COLOR_MAP[ch] || COLOR_MAP.M;
      ctx.fillRect(labelW + slot * colW, y, colW, Math.max(1, rowH - (rowH >= 5 ? 1 : 0)));
    }
  });

  // Day 2 vertical divider
  ctx.fillStyle = "rgba(255,255,255,0.5)";
  ctx.fillRect(labelW + 288 * colW, 0, 1, totalH);

  canvas.dataset.labelW = labelW;
  canvas.dataset.colW = colW;
  canvas.dataset.rowH = rowH;
}

function initHeatmapEvents() {
  ["hmSearch", "hmCluster", "hmVendor", "hmBand", "hmFilter"].forEach((id) => {
    document.getElementById(id).addEventListener("input", renderHeatmap);
    document.getElementById(id).addEventListener("change", renderHeatmap);
  });

  const canvas = document.getElementById("heatmapCanvas");
  const tooltip = document.getElementById("hmTooltip");

  canvas.addEventListener("mousemove", (e) => {
    const rect = canvas.getBoundingClientRect();
    const x = e.clientX - rect.left;
    const y = e.clientY - rect.top;
    const labelW = Number(canvas.dataset.labelW || 92);
    const colW = Number(canvas.dataset.colW || 2);
    const rowH = Number(canvas.dataset.rowH || 3);

    const rowIdx = Math.floor(y / rowH);
    const slot = Math.floor((x - labelW) / colW);
    if (rowIdx < 0 || rowIdx >= STATE.filteredRows.length || slot < 0 || slot >= 576) {
      tooltip.classList.add("hidden");
      return;
    }

    const row = STATE.filteredRows[rowIdx];
    const ch = row.states[slot];
    const t = slotToStrings(slot);
    tooltip.innerHTML = `
      <strong>${row.cell_id}</strong> (${row.vendor} · ${row.cluster})<br/>
      <span style="color:#94a3b8">${t.utc}</span><br/>
      <span style="color:#94a3b8">${t.ist}</span><br/>
      Slot #${slot} · <strong>${STATE_NAMES[ch] || ch}</strong><br/>
      Total 48h: ${row.total_gb} GB · Mean PRB: ${row.mean_prb ?? "—"}%
    `;
    tooltip.style.left = `${Math.min(window.innerWidth - 230, e.clientX + 14)}px`;
    tooltip.style.top = `${Math.min(window.innerHeight - 110, e.clientY + 14)}px`;
    tooltip.classList.remove("hidden");
  });

  canvas.addEventListener("mouseleave", () => tooltip.classList.add("hidden"));

  canvas.addEventListener("click", (e) => {
    const rect = canvas.getBoundingClientRect();
    const y = e.clientY - rect.top;
    const rowH = Number(canvas.dataset.rowH || 3);
    const rowIdx = Math.floor(y / rowH);
    if (rowIdx >= 0 && rowIdx < STATE.filteredRows.length) {
      openCellInspector(STATE.filteredRows[rowIdx].cell_id);
    }
  });
}

async function openCellInspector(cellId) {
  try {
    const res = await apiGet(`/api/cell/${encodeURIComponent(cellId)}`);
    const c = res.cell;
    STATE.selectedCell = c;
    document.getElementById("cellInspector").classList.remove("hidden");
    document.getElementById("ciTitle").textContent = `Cell Telemetry: ${c.cell_id}`;
    document.getElementById("ciMeta").textContent =
      `Site ${c.site_id} · ${c.cluster} · ${c.vendor} · ${c.band_mhz} MHz · Status: ${c.status}` +
      (c.decommissioned_at ? ` (${c.decommissioned_at})` : "") +
      ` · 48h Traffic: ${c.total_gb} GB · Mean PRB: ${c.mean_prb ?? "—"}% · Restarts: ${c.restarts}`;
    drawCellComparisonChart(c);
    document.getElementById("cellInspector").scrollIntoView({ behavior: "smooth", block: "nearest" });
  } catch (err) {
    alert(err.message);
  }
}

function drawCellComparisonChart(c) {
  const canvas = document.getElementById("cellChart");
  const dpr = window.devicePixelRatio || 1;
  const width = canvas.parentElement.clientWidth - 32;
  const height = 170;
  canvas.width = width * dpr;
  canvas.height = height * dpr;
  canvas.style.width = `${width}px`;
  canvas.style.height = `${height}px`;

  const ctx = canvas.getContext("2d");
  ctx.scale(dpr, dpr);
  ctx.clearRect(0, 0, width, height);

  const pad = { l: 48, r: 42, t: 14, b: 24 };
  const plotW = width - pad.l - pad.r;
  const plotH = height - pad.t - pad.b;

  const d1 = c.vol_mb.slice(0, 288);
  const d2 = c.vol_mb.slice(288, 576);
  const prb2 = c.prb_pct.slice(288, 576);
  const maxMb = Math.max(...d1.filter((v) => v !== null), ...d2.filter((v) => v !== null), 10) * 1.1;

  ctx.strokeStyle = "rgba(148,163,184,0.12)";
  for (let i = 0; i <= 4; i++) {
    const y = pad.t + (plotH * i) / 4;
    ctx.beginPath();
    ctx.moveTo(pad.l, y);
    ctx.lineTo(width - pad.r, y);
    ctx.stroke();
  }

  const plotSeries = (arr, color, scaleMax, dashed = false) => {
    ctx.strokeStyle = color;
    ctx.lineWidth = 1.6;
    ctx.setLineDash(dashed ? [4, 3] : []);
    ctx.beginPath();
    let started = false;
    arr.forEach((v, i) => {
      if (v === null) {
        started = false;
        return;
      }
      const x = pad.l + (i / 287) * plotW;
      const y = pad.t + plotH - (v / scaleMax) * plotH;
      if (!started) {
        ctx.moveTo(x, y);
        started = true;
      } else {
        ctx.lineTo(x, y);
      }
    });
    ctx.stroke();
    ctx.setLineDash([]);
  };

  plotSeries(d1, "#3b82f6", maxMb, true);
  plotSeries(d2, "#06b6d4", maxMb, false);
  plotSeries(prb2, "#f59e0b", 100, false);

  ctx.fillStyle = "#94a3b8";
  ctx.font = "11px sans-serif";
  ctx.fillText(`${Math.round(maxMb)} MB`, 4, pad.t + 10);
  ctx.fillText("0 MB", 14, pad.t + plotH);
  ctx.fillText("100%", width - pad.r + 6, pad.t + 10);
  ["00:00Z", "06:00Z", "12:00Z", "18:00Z", "23:55Z"].forEach((lbl, idx) => {
    const x = pad.l + (idx / 4) * (plotW - 36);
    ctx.fillText(lbl, x, height - 6);
  });
}

function renderIncidents() {
  if (!STATE.incidents) return;
  const typ = document.getElementById("incTypeFilter").value;
  const cl = document.getElementById("incClusterFilter").value;
  const q = document.getElementById("incSearch").value.trim().toLowerCase();

  const rows = STATE.incidents.incidents.filter((inc) => {
    if (typ === "planned" && !inc.planned) return false;
    if (typ === "unplanned" && inc.planned) return false;
    if (cl && inc.cluster !== cl) return false;
    if (
      q &&
      !inc.site_id.toLowerCase().includes(q) &&
      !inc.incident_id.toLowerCase().includes(q) &&
      !inc.cells.some((c) => c.toLowerCase().includes(q)) &&
      !(inc.ticket && inc.ticket.toLowerCase().includes(q))
    ) {
      return false;
    }
    return true;
  });

  const tbody = document.getElementById("incidentsBody");
  tbody.innerHTML = "";
  rows.forEach((inc) => {
    const tr = document.createElement("tr");
    const typeBadge = inc.planned
      ? `<span class="badge badge-amber">Planned</span>`
      : `<span class="badge badge-red">Unplanned</span>`;
    tr.innerHTML = `
      <td><code>${inc.incident_id}</code></td>
      <td>${typeBadge}</td>
      <td><strong>${inc.site_id}</strong></td>
      <td>${inc.cluster} · ${inc.vendor}</td>
      <td>${inc.cells.map((c) => `<code>${c}</code>`).join(" ")}</td>
      <td>${inc.start_utc}<br/><span class="muted">${inc.start_ist}</span></td>
      <td>${inc.end_utc}<br/><span class="muted">${inc.end_ist}</span></td>
      <td>${inc.duration_minutes} min<br/><span class="muted">${inc.intervals} slots</span></td>
      <td>${inc.ticket ? `<code>${inc.ticket}</code><br/><span class="muted">${inc.activity}</span>` : `<span class="muted">—</span>`}</td>
      <td><button class="btn btn-secondary btn-sm" data-site="${inc.site_id}">Show</button></td>
    `;
    tr.querySelector("button").addEventListener("click", () => {
      document.querySelector('[data-tab="heatmap"]').click();
      document.getElementById("hmSearch").value = inc.site_id;
      document.getElementById("hmFilter").value = "all";
      renderHeatmap();
    });
    tbody.appendChild(tr);
  });
}

function initIncidentFilters() {
  ["incTypeFilter", "incClusterFilter", "incSearch"].forEach((id) => {
    document.getElementById(id).addEventListener("input", renderIncidents);
    document.getElementById(id).addEventListener("change", renderIncidents);
  });
}

function renderMaintenance(windows) {
  const tbody = document.getElementById("maintBody");
  tbody.innerHTML = "";
  windows.forEach((w) => {
    const tr = document.createElement("tr");
    tr.innerHTML = `
      <td><code>${w.ticket}</code></td>
      <td><strong>${w.site_id}</strong></td>
      <td>${w.activity}</td>
      <td>${w.start_ist} &rarr; ${w.end_ist.slice(11)}</td>
      <td>${w.start_utc} &rarr; ${w.end_utc.slice(11)}</td>
      <td>${w.work_occurred ? `<span class="badge badge-amber">Yes (Planned Outage)</span>` : `<span class="badge badge-grey">No Outage</span>`}</td>
    `;
    tbody.appendChild(tr);
  });
}

function renderSleepingCells(data) {
  document.getElementById("sleepMethodDesc").textContent =
    `${data.method.description} Rule: ${data.method.criteria}`;

  const grid = document.getElementById("sleepingGrid");
  grid.innerHTML = "";
  if (!data.sleeping_cells.length) {
    grid.innerHTML = `<p class="muted">No sleeping cells detected under current thresholds.</p>`;
    return;
  }

  data.sleeping_cells.forEach((sc, idx) => {
    const card = document.createElement("div");
    card.className = "sleep-card";
    const canvasId = `sleepCanvas-${idx}`;
    card.innerHTML = `
      <div class="sleep-head">
        <div>
          <strong style="font-size:16px; color:#67e8f9">${sc.cell_id}</strong>
          <span class="muted"> · ${sc.cluster} · ${sc.vendor} · ${sc.band_mhz} MHz</span>
        </div>
        <button class="btn btn-secondary btn-sm">Inspect 48h</button>
      </div>
      <div class="muted">
        Day-2 Silent Window: <strong>${sc.start_utc} &rarr; ${sc.end_utc}</strong> (${sc.duration_minutes} min / ${sc.intervals} intervals)<br/>
        IST: ${sc.start_ist} &rarr; ${sc.end_ist}
      </div>
      <div class="sleep-metrics">
        <div><span class="muted">Window Traffic (D1 vs D2)</span><strong>${sc.day1_window_gb} vs ${sc.day2_window_gb} GB</strong></div>
        <div><span class="muted">Avg RRC Users (D1 vs D2)</span><strong>${sc.day1_window_avg_rrc} vs ${sc.day2_window_avg_rrc}</strong></div>
        <div><span class="muted">Avg PRB % (D1 vs D2)</span><strong>${sc.day1_window_avg_prb ?? "—"}% vs ${sc.day2_window_avg_prb ?? "—"}%</strong></div>
      </div>
      <canvas id="${canvasId}" height="96"></canvas>
      <div class="muted" style="margin-top:6px;font-size:11px;">Dashed: Day-1 baseline (MB/5m) · Solid: Day-2 silent window (0 MB)</div>
    `;
    card.querySelector("button").addEventListener("click", () => {
      document.querySelector('[data-tab="heatmap"]').click();
      openCellInspector(sc.cell_id);
    });
    grid.appendChild(card);

    requestAnimationFrame(() => drawSleepSparkline(canvasId, sc));
  });
}

function drawSleepSparkline(canvasId, sc) {
  const canvas = document.getElementById(canvasId);
  if (!canvas) return;
  const dpr = window.devicePixelRatio || 1;
  const parentW = canvas.parentElement.clientWidth - 28;
  if (parentW <= 0) return;
  const width = parentW;
  const height = 96;
  canvas.width = width * dpr;
  canvas.height = height * dpr;
  canvas.style.width = "100%";
  canvas.style.height = `${height}px`;

  const ctx = canvas.getContext("2d");
  ctx.scale(dpr, dpr);
  const d1 = sc.day1_window_series_mb;
  const d2 = sc.day2_window_series_mb;
  const maxVal = Math.max(...d1, 1) * 1.1;
  const pad = { l: 6, r: 6, t: 8, b: 8 };
  const plotW = width - pad.l - pad.r;
  const plotH = height - pad.t - pad.b;

  // Day 1 dashed blue
  ctx.strokeStyle = "#3b82f6";
  ctx.lineWidth = 1.8;
  ctx.setLineDash([4, 3]);
  ctx.beginPath();
  d1.forEach((v, i) => {
    const x = pad.l + (i / Math.max(1, d1.length - 1)) * plotW;
    const y = pad.t + plotH - (v / maxVal) * plotH;
    if (i === 0) ctx.moveTo(x, y);
    else ctx.lineTo(x, y);
  });
  ctx.stroke();
  ctx.setLineDash([]);

  // Day 2 solid cyan (flat 0)
  ctx.strokeStyle = "#06b6d4";
  ctx.lineWidth = 2.2;
  ctx.beginPath();
  d2.forEach((v, i) => {
    const x = pad.l + (i / Math.max(1, d2.length - 1)) * plotW;
    const y = pad.t + plotH - (v / maxVal) * plotH;
    if (i === 0) ctx.moveTo(x, y);
    else ctx.lineTo(x, y);
  });
  ctx.stroke();
}

function populateConfigForm() {
  if (!STATE.summary) return;
  const cfg = STATE.summary.config;
  const form = document.getElementById("configForm");
  for (const [k, v] of Object.entries(cfg)) {
    const el = form.elements[k];
    if (!el) continue;
    if (Array.isArray(v)) el.value = v.join(",");
    else el.value = String(v);
  }
}

async function runRecomputeUI() {
  const form = document.getElementById("configForm");
  const statusEl = document.getElementById("recomputeStatus");
  statusEl.textContent = "Streaming pipeline running...";
  const payload = {
    workers: Number(form.elements.workers.value),
    watermark_minutes: Number(form.elements.watermark_minutes.value),
    drop_beyond_watermark: form.elements.drop_beyond_watermark.value === "true",
    gb_divisor: Number(form.elements.gb_divisor.value),
    restart_mode: form.elements.restart_mode.value,
    exclude_decommissioned: form.elements.exclude_decommissioned.value === "true",
    down_avail_threshold: Number(form.elements.down_avail_threshold.value),
    min_down_intervals: Number(form.elements.min_down_intervals.value),
    site_merge_gap_intervals: Number(form.elements.site_merge_gap_intervals.value),
    maintenance_match_mode: form.elements.maintenance_match_mode.value,
    ratio_vendors: form.elements.ratio_vendors.value
      .split(",")
      .map((s) => s.trim().toUpperCase())
      .filter(Boolean),
    sleep_min_run_intervals: Number(form.elements.sleep_min_run_intervals.value),
  };

  try {
    const res = await fetch("/api/recompute", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify(payload),
    });
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || "Recompute failed");
    statusEl.textContent = `Done in ${data.performance.elapsed_seconds}s (${data.performance.rows_per_second} rows/s)`;
    await loadAllData();
    document.getElementById("configModal").classList.add("hidden");
  } catch (err) {
    statusEl.textContent = err.message;
  }
}

async function resetConfigUI() {
  const defaults = {
    workers: 4,
    watermark_minutes: 120,
    drop_beyond_watermark: false,
    gb_divisor: 1000000000,
    restart_mode: "use_reading",
    exclude_decommissioned: false,
    down_avail_threshold: 0,
    min_down_intervals: 2,
    site_merge_gap_intervals: 0,
    maintenance_match_mode: "fully_inside",
    ratio_vendors: "CHARLIE",
    sleep_min_run_intervals: 12,
  };
  const form = document.getElementById("configForm");
  for (const [k, v] of Object.entries(defaults)) {
    if (form.elements[k]) form.elements[k].value = String(v);
  }
}

async function runBenchmarkUI() {
  const modal = document.getElementById("benchModal");
  const box = document.getElementById("benchResult");
  modal.classList.remove("hidden");
  box.textContent = "Running 1-worker vs 4-worker streaming benchmark on kpi_5min.csv...";
  try {
    const res = await fetch("/api/benchmark", { method: "POST" });
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || "Benchmark failed");
    box.textContent = JSON.stringify(data, null, 2);
  } catch (err) {
    box.textContent = `Error: ${err.message}`;
  }
}

async function uploadCsvsUI(e) {
  e.preventDefault();
  const statusEl = document.getElementById("uploadStatus");
  statusEl.textContent = "Uploading and streaming CSVs...";
  const fd = new FormData(e.target);
  try {
    const res = await fetch("/api/upload", { method: "POST", body: fd });
    const data = await res.json();
    if (!res.ok) throw new Error(data.error || "Upload failed");
    statusEl.textContent = "Processed!";
    document.getElementById("uploadModal").classList.add("hidden");
    await loadAllData();
  } catch (err) {
    statusEl.textContent = err.message;
  }
}

window.addEventListener("DOMContentLoaded", () => {
  initTabs();
  initModals();
  initHeatmapEvents();
  initIncidentFilters();
  loadAllData();
});
