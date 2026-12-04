"use strict";
(() => {
  const $ = (s, root = document) => root.querySelector(s);
  const e = (value) =>
    String(value ?? "").replace(
      /[&<>"']/g,
      (char) =>
        ({
          "&": "&amp;",
          "<": "&lt;",
          ">": "&gt;",
          '"': "&quot;",
          "'": "&#39;",
        })[char],
    );
  const paths = {
    grid: "M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z",
    plus: "M12 5v14 M5 12h14",
    clock: "M12 8v4l3 2 M21 12a9 9 0 1 1-18 0 9 9 0 0 1 18 0",
    chart: "M4 20V10 M10 20V4 M16 20v-8 M22 20H2",
    info: "M12 11v6 M12 7h.01 M21 12a9 9 0 1 1-18 0 9 9 0 0 1 18 0",
    arrow: "M5 12h14 M14 7l5 5-5 5",
    chevron: "M9 5l7 7-7 7",
    check: "M5 12l4 4L19 6",
    layers: "M12 3L2 8l10 5 10-5-10-5 M2 12l10 5 10-5 M2 16l10 5 10-5",
    spark: "M12 3l2.4 6.6L21 12l-6.6 2.4L12 21l-2.4-6.6L3 12l6.6-2.4L12 3",
    search: "M11 19a8 8 0 1 0 0-16 8 8 0 0 0 0 16 M17 17l4 4",
    refresh: "M20 8a8 8 0 1 0 0 8 M20 3v5h-5",
    copy: "M9 9h12v12H9z M15 5V3H3v12h2",
    download: "M12 3v12 M7 10l5 5 5-5 M4 16v5h16v-5",
    database:
      "M21 5c0 2-4 3-9 3S3 7 3 5s4-3 9-3 9 1 9 3 M3 5v14c0 2 4 3 9 3s9-1 9-3V5 M3 12c0 2 4 3 9 3s9-1 9-3",
    server: "M3 3h18v7H3z M3 14h18v7H3z M7 6h.01 M7 17h.01",
    shield: "M12 3l8 3v6c0 5-8 9-8 9s-8-4-8-9V6l8-3 M8 12l3 3 5-6",
    external: "M14 3h7v7 M21 3L10 14 M10 3H3v18h18v-7",
    code: "M8 6l-6 6 6 6 M16 6l6 6-6 6",
    book: "M12 5c-3-3-7-3-10-2v16c3-1 7-1 10 2 3-3 7-3 10-2V3c-3-1-7-1-10 2v16",
  };
  const icon = (name) =>
    `<svg class="icon" viewBox="0 0 24 24" aria-hidden="true"><path d="${paths[name] || paths.info}"/></svg>`;
  const uuid =
    /^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/i;
  const nav = [
    ["overview", "Overview", "grid"],
    ["new", "New Evaluation", "plus"],
    ["history", "Evaluation History", "clock"],
    ["insights", "System Insights", "chart"],
    ["about", "About the Project", "info"],
  ];
  const STORAGE = "eval-studio:jobs:v1";
  const cache = new Map(),
    reports = new Map(),
    refreshErrors = new Set();
  let jobs = [],
    storageAvailable = true,
    health = "checking",
    routeEpoch = 0,
    pollTimer,
    toastTimer;
  let draft = { prompt: "", response: "" },
    retryKey = null,
    retryBody = null,
    aboutTab = "project";
  let search = "",
    statusFilter = "all",
    lastResult = null,
    refreshing = false;
  try {
    const raw = JSON.parse(localStorage.getItem(STORAGE) || "[]");
    if (Array.isArray(raw))
      jobs = [
        ...new Set(raw.filter((id) => typeof id === "string" && uuid.test(id))),
      ].slice(0, 50);
  } catch {
    storageAvailable = false;
  }
  const countChars = (value) => Array.from(value).length;
  const short = (value, limit = 75) =>
    value.length > limit ? value.slice(0, limit) + "…" : value;
  const date = (value) =>
    value && Number.isFinite(new Date(value).getTime())
      ? new Intl.DateTimeFormat(undefined, {
          month: "short",
          day: "numeric",
          hour: "numeric",
          minute: "2-digit",
        }).format(new Date(value))
      : "Not available";
  const percent = (score) =>
    typeof score === "number" && Number.isFinite(score)
      ? `${(score * 100).toFixed(1)}%`
      : "Not measured";
  const number = (value) =>
    typeof value === "number" && Number.isFinite(value)
      ? value.toLocaleString(undefined, { maximumFractionDigits: 3 })
      : "Not available";
  const badge = (status) =>
    `<span class="badge ${["queued", "processing", "completed", "failed"].includes(status) ? status : "unknown"}">${e(status === "unknown" ? "Not refreshed" : status)}</span>`;
  const button = (label, href, ic = "arrow", kind = "") =>
    `<a class="button ${kind}" href="${e(href)}">${ic ? icon(ic) : ""}${e(label)}</a>`;
  const heading = (
    title,
    subtitle,
    action = "",
    eyebrow = "YOUR EVALUATION WORKSPACE",
  ) =>
    `<div class="page-head"><div><div class="eyebrow">${eyebrow}</div><h1>${e(title)}</h1><p>${e(subtitle)}</p></div>${action}</div>`;
  function toast(message) {
    const box = $("#toast");
    box.textContent = message;
    box.classList.add("visible");
    clearTimeout(toastTimer);
    toastTimer = setTimeout(() => box.classList.remove("visible"), 3500);
  }
  function remember(id) {
    if (!uuid.test(id)) return;
    jobs = [id, ...jobs.filter((x) => x !== id)].slice(0, 50);
    try {
      localStorage.setItem(STORAGE, JSON.stringify(jobs));
      storageAvailable = true;
    } catch {
      storageAvailable = false;
      toast(
        "Browser storage is unavailable. History will last only for this visit.",
      );
    }
  }
  async function api(path, options = {}) {
    let response;
    try {
      response = await fetch(path, {
        cache: "no-store",
        ...options,
        signal: AbortSignal.timeout(15000),
      });
    } catch {
      throw new Error(
        "We could not reach the service. Check your connection and try again. A submitted request may already have been accepted.",
      );
    }
    let body;
    try {
      body = await response.json();
    } catch {
      throw new Error(
        "The service returned an unreadable response. Please try again.",
      );
    }
    if (!response.ok) {
      const msg = body?.error?.message;
      const error = new Error(
        typeof msg === "string"
          ? msg
          : response.status === 422
            ? "Please check the request fields and try again."
            : "This request could not be completed. Please try again.",
      );
      error.status = response.status;
      throw error;
    }
    return body;
  }
  async function checkHealth() {
    try {
      const data = await api("/health");
      health = data.status === "ok" ? "online" : "offline";
    } catch {
      health = "offline";
    }
    const el = $("#api-health");
    el.textContent = health === "online" ? "API reachable" : "API unavailable";
    el.className = `connection ${health === "online" ? "" : "offline"}`;
    el.title =
      "Liveness from GET /health only; not a database, Redis, or worker readiness check.";
  }
  const currentRoute = () => location.hash.slice(1).split("/")[0] || "overview";
  function syncNav(page) {
    $("#navigation").innerHTML = nav
      .map(
        ([id, label, ic]) =>
          `<a class="nav-link ${id === page ? "active" : ""}" href="#${id}" ${id === page ? 'aria-current="page"' : ""}>${icon(ic)}${label}</a>`,
      )
      .join("");
    $("#breadcrumb-page").textContent =
      page === "result"
        ? "Evaluation report"
        : nav.find((x) => x[0] === page)?.[1] || "Overview";
    document.title = `${$("#breadcrumb-page").textContent} · Eval Studio`;
    setMenu(false);
  }
  function empty(title, message, action = "") {
    return `<div class="empty"><div class="empty-icon">${icon("layers")}</div><h3>${e(title)}</h3><p>${e(message)}</p>${action}</div>`;
  }
  function metric(label, value, sub, ic = "layers", small = false) {
    return `<div class="card metric"><div class="metric-label">${icon(ic)}${e(label)}</div><div class="metric-value ${small ? "small" : ""}">${e(value)}</div><div class="metric-sub">${e(sub)}</div></div>`;
  }
  const currentData = () =>
    jobs.map((id) => ({ id, data: cache.get(id), report: reports.get(id) }));
  function recordsTable(rows, compact = false) {
    if (!rows.length)
      return empty(
        "A clean slate, ready for your first insight.",
        "Submit an evaluation and its progress will appear here. No sample results are added to your history.",
        button("Create an evaluation", "#new", "plus", "small"),
      );
    return `<div class="table-wrap"><table><thead><tr><th>Evaluation</th><th>Status</th><th>Vocabulary overlap</th>${compact ? "" : "<th>Submitted</th>"}<th></th></tr></thead><tbody>${rows.map(({ id, data, report }) => `<tr><td><a class="record-link" href="#result/${id}">${e(report ? short(report.prompt, 48) : `Evaluation ${id.slice(0, 8)}`)}</a><div class="record-id">${e(id.slice(0, 8))} · ${e(date(data?.submitted_at))}</div></td><td>${badge(data?.status || "unknown")}</td><td>${data?.status === "completed" ? e(percent(data.relevance_score)) : "—"}</td>${compact ? "" : `<td>${e(date(data?.submitted_at))}</td>`}<td><a href="#result/${id}" aria-label="View evaluation ${id.slice(0, 8)}">${icon("chevron")}</a></td></tr>`).join("")}</tbody></table></div>`;
  }
  function benchmarkChart() {
    return `<svg class="chart" viewBox="0 0 360 185" role="img" aria-label="Recorded throughput: one worker 0.883 jobs per second; three workers 2.134 jobs per second."><path d="M42 144H340 M42 100H340 M42 56H340" stroke="#e7ece8" stroke-dasharray="3 5" fill="none"/><text x="8" y="147">0</text><text x="8" y="103">1.0</text><text x="8" y="59">2.0</text><text x="8" y="20">JOBS / SECOND</text><rect x="100" y="105.1" width="61" height="38.9" rx="5" fill="#B8CDD5"/><rect x="228" y="50.1" width="61" height="93.9" rx="5" fill="#587E8A"/><text class="chart-value" x="130" y="94" text-anchor="middle">0.883</text><text class="chart-value" x="258" y="39" text-anchor="middle">2.134</text><text x="130" y="170" text-anchor="middle">1 worker</text><text x="258" y="170" text-anchor="middle">3 workers</text></svg>`;
  }
  function heroArt() {
    return `<div class="hero-art" aria-hidden="true"><svg viewBox="0 0 300 230"><circle cx="190" cy="113" r="96" fill="#d8e4e5"/><circle cx="190" cy="113" r="65" fill="#eaf0ef" stroke="#a9c4cb"/><circle cx="190" cy="113" r="36" fill="#b8cdd5"/><path d="M68 113c36-41 71 41 108 0s71-41 104 0M68 129c36-41 71 41 108 0s71-41 104 0M68 145c36-41 71 41 108 0s71-41 104 0" fill="none" stroke="#587e8a" stroke-width="1.5" opacity=".6"/><circle cx="94" cy="62" r="9" fill="#c5ac98"/><circle cx="258" cy="188" r="5" fill="#ac8065"/><path d="M52 55h15 M59.5 47.5v15" stroke="#b89b87" stroke-width="1.4"/></svg><span class="hero-note">Small details. Clearer understanding.</span></div>`;
  }
  function overview() {
    const data = currentData(),
      completed = data.filter((x) => x.data?.status === "completed").length;
    const pending = data.filter((x) =>
      ["queued", "processing"].includes(x.data?.status),
    ).length;
    return `${heading("A clearer perspective.", "Your AI response evaluation workspace, all in one place.", button("New evaluation", "#new", "plus"))}
      <section class="hero"><div class="hero-copy"><div class="eyebrow">EVALUATION, MADE CLEAR</div><h2>See where<br>words connect.</h2><p>Explore the vocabulary your prompt and AI response share. A simple, transparent starting point for better questions.</p>${button("Start an evaluation", "#new", "arrow")}</div>${heroArt()}</section>
      <div class="section-heading"><h2>Your activity at a glance</h2><span class="tiny-label">THIS BROWSER ONLY</span></div><section class="metrics" aria-label="Browser-local evaluation summary">${metric("Evaluations", jobs.length, "Job IDs saved in this browser", "layers")}${metric("Completed", completed, "Confirmed by the evaluation API", "check")}${metric("In progress", pending, "Last reported queued or processing", "clock")}${metric("API liveness", health === "online" ? "Reachable" : health === "checking" ? "Checking" : "Unavailable", "API only · not worker readiness", "server", true)}</section>
      <div class="two-col"><section class="card card-pad"><div class="section-heading"><div><h2>Recent evaluations</h2><p>Real jobs from your browser-local history</p></div><a class="button quiet small" href="#history">View all ${icon("arrow")}</a></div>${recordsTable(data.slice(0, 4), true)}<div class="status-breakdown">${["queued", "processing", "completed", "failed"].map((s) => `<span>${s}<b>${data.filter((x) => x.data?.status === s).length}</b></span>`).join("")}</div><p class="section-note">${icon("info")}These are your saved job IDs, not system-wide totals.${refreshErrors.size ? " Some states could not be refreshed." : ""}</p></section>
      <section class="card card-pad"><div class="section-heading"><div><h2>A little more parallelism.</h2><p>Recorded local benchmark · 60 jobs per run</p></div><span class="label-chip">HISTORICAL</span></div>${benchmarkChart()}<div class="chart-callout"><span>Measured throughput improvement</span><strong>2.42×</strong></div><p class="section-note">${icon("info")}Not live system metrics. ${e("One local run per configuration.")}</p><a class="button quiet small" href="#insights">Explore the measurements ${icon("arrow")}</a></section></div>
      <section class="card how-card"><div><h3>Simple on the surface. Resilient underneath.</h3><p>A distributed pipeline does the work, so your browser doesn’t have to.</p></div>${button("Meet the project", "#about", "arrow", "quiet")}</section>`;
  }
  const examples = [
    { name: "A simple overlap", prompt: "alpha beta", response: "beta gamma" },
    {
      name: "A longer response",
      prompt: "Explain how ocean tides are influenced by the Moon and gravity.",
      response:
        "Ocean tides rise and fall as the Moon’s gravity pulls on Earth’s oceans. The Sun also influences tides.",
    },
    {
      name: "Shared words, different meaning",
      prompt: "The medicine is safe for children.",
      response: "The medicine is not safe for children.",
    },
  ];
  function newEvaluation() {
    return `${heading("A new point of view.", "Bring a prompt and an AI response. We’ll make their shared vocabulary visible.", "", "NEW EVALUATION")}
    <section class="card"><div class="form-top"><div><h2>What would you like to compare?</h2><p>Your evaluation runs automatically in the background.</p></div><button id="load-example" class="button secondary small">${icon("spark")}Load an example</button></div>
    <form id="evaluation-form" class="form-body"><div class="input-grid"><div><label class="input-label" for="prompt">Original prompt <span>Required</span></label><p class="input-hint">The question or instruction you gave the AI.</p><textarea class="text-input" id="prompt" name="prompt" placeholder="e.g. Explain how ocean tides are influenced by the Moon and gravity." required>${e(draft.prompt)}</textarea><div class="field-meta"><span>Plain text · up to 32,000 characters</span><span id="prompt-count">${countChars(draft.prompt).toLocaleString()} / 32,000</span></div></div>
    <div><label class="input-label" for="response">AI response <span>Required</span></label><p class="input-hint">The answer you’d like to explore.</p><textarea class="text-input" id="response" name="response" placeholder="Paste the AI-generated response here…" required>${e(draft.response)}</textarea><div class="field-meta"><span>Plain text · up to 32,000 characters</span><span id="response-count">${countChars(draft.response).toLocaleString()} / 32,000</span></div></div></div>
    <div class="evaluator-card">${icon("layers")}<div><h3>Vocabulary overlap · Jaccard baseline</h3><p>Compares unique words and numbers in both texts, ignoring repeats and case after Python case-folding. This measures shared vocabulary, not whether an answer is correct. No external AI service is called.</p></div></div>
    <div id="form-error" class="error-banner" role="alert"></div><div class="form-actions"><p>Your texts are stored in the local service’s database. Avoid personal or confidential information. Browser history saves job IDs only.</p><button id="run-evaluation" class="button" type="submit">${icon("arrow")}Run evaluation</button></div></form></section>
    <section class="card how-card"><div><h3>Curiosity is a good place to start.</h3><p>Try the same question with different responses. Shared words are one signal, not the whole story.</p></div>${button("How it works", "#about", "info", "quiet")}</section>`;
  }
  function historyView() {
    return `${heading("Every exploration, in one place.", "Revisit evaluations submitted from this browser.", button("New evaluation", "#new", "plus"), "EVALUATION HISTORY")}
      ${refreshErrors.size ? `<div class="info-banner">Some jobs could not be refreshed. Previously retrieved states are shown where available.</div>` : ""}<p class="browser-note">${icon("info")} <strong>Browser-local history.</strong> Only job IDs submitted or opened here are saved, with up to 50 entries. Current states come from the backend. This is not a complete database listing.${storageAvailable ? "" : " Browser storage is unavailable; history lasts only for this visit."}</p>
      <div class="toolbar"><label class="search-box">${icon("search")}<input id="history-search" type="search" placeholder="Search a prompt or job ID…" value="${e(search)}" aria-label="Search evaluation history"></label><div class="toolbar-controls"><select id="status-filter" class="filter" aria-label="Filter evaluation status">${["all", "queued", "processing", "completed", "failed", "unknown"].map((s) => `<option value="${s}" ${s === statusFilter ? "selected" : ""}>${s === "all" ? "All statuses" : s === "unknown" ? "Not refreshed" : s[0].toUpperCase() + s.slice(1)}</option>`).join("")}</select><button id="refresh-history" class="button secondary small">${icon("refresh")}Refresh</button></div></div><section class="card history-card"><div id="history-table">${filteredHistory()}</div></section><p class="section-note">${icon("shield")}Clearing browser storage removes this local list, not the jobs in PostgreSQL.</p>`;
  }
  function filteredHistory() {
    const rows = currentData().filter(
      (x) =>
        (statusFilter === "all" ||
          (x.data?.status || "unknown") === statusFilter) &&
        `${x.id} ${x.report?.prompt || ""} ${x.report?.response || ""}`
          .toLowerCase()
          .includes(search.toLowerCase()),
    );
    if (!rows.length && jobs.length)
      return empty(
        "No matching evaluations.",
        "Try a different search or status filter.",
      );
    return recordsTable(rows);
  }
  function architecture() {
    const nodes = [
      ["01", "FastAPI", "Validate & accept", 35, 35],
      ["02", "PostgreSQL", "Job + transactional outbox", 295, 35],
      ["03", "Dispatcher", "Publish after claim commit", 555, 35],
      ["04", "Redis Streams", "Identifier-only notifications", 815, 35],
      [
        "05",
        "Supervised worker",
        "Claim · heartbeat · scoring child",
        815,
        205,
      ],
      ["06", "PostgreSQL results", "Commit before acknowledgement", 555, 205],
      ["07", "FastAPI → client", "Retrieve the persisted result", 295, 205],
      ["08", "Maintenance", "Lease recovery + reconciliation", 35, 205],
    ];
    return `<div class="architecture"><svg viewBox="0 0 1070 325" role="img" aria-label="FastAPI atomically stores a PostgreSQL job and outbox event. Dispatcher publishes identifiers to Redis Streams. A supervised worker scores and persists a PostgreSQL result. The API returns the result. Maintenance recovers leases and reconciles notifications."><defs><marker id="arrow" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="6" markerHeight="6" orient="auto-start-reverse"><path d="M0 0L10 5 0 10" fill="#86a3ad"/></marker></defs><path class="flow" d="M260 81H288 M520 81H548 M780 81H808 M927 128V198 M815 251H787 M555 251H527"/><path class="flow" stroke-dasharray="4 4" d="M147 205V165H407V135 M147 205V161H1034V137"/><text class="flow-label" x="278" y="23">ONE DATABASE TRANSACTION</text><text class="flow-label" x="620" y="160">DUPLICATE-SAFE · AT-LEAST-ONCE DELIVERY</text>${nodes.map(([n, title, sub, x, y]) => `<rect class="node ${n === "02" || n === "05" ? "primary-node" : ""}" x="${x}" y="${y}" width="225" height="93" rx="11"/><text class="node-sub" x="${x + 16}" y="${y + 24}">${n}</text><text class="node-title" x="${x + 16}" y="${y + 47}">${title}</text><text class="node-sub" x="${x + 16}" y="${y + 70}">${sub}</text>`).join("")}</svg><div class="mobile-flow">${nodes
      .slice(0, 7)
      .map(
        ([n, title, sub], i) =>
          `${i ? '<p aria-hidden="true">↓</p>' : ""}<div><strong>${n} · ${title}</strong><span>${sub}</span></div>`,
      )
      .join(
        "",
      )}<p aria-hidden="true">↺</p><div><strong>Maintenance</strong><span>Independent lease recovery and notification reconciliation. PostgreSQL remains authoritative.</span></div></div></div><p class="architecture-note">The outbox is a PostgreSQL table, not a separate service. Redis acceptance does not mean evaluation is complete. Network operations and scoring run outside database locks.</p>`;
  }
  const components = [
    [
      "code",
      "FastAPI",
      "Accepts a validated request, stores the job durably, and serves current status and results.",
    ],
    [
      "database",
      "PostgreSQL & outbox",
      "One transaction creates both the job and its delivery intent. Jobs, results, and attempts remain authoritative here.",
    ],
    [
      "arrow",
      "Dispatcher",
      "Claims a bounded batch, releases database locks, then publishes to Redis and confirms the actual message ID.",
    ],
    [
      "layers",
      "Redis Streams",
      "Carries event ID, job ID, delivery generation, and schema version. No prompts or credentials travel in messages.",
    ],
    [
      "server",
      "Supervised workers",
      "The parent owns claims and heartbeats. A separate Jaccard child scores; results commit before acknowledgement.",
    ],
    [
      "shield",
      "Maintenance",
      "Independent bounded schedules recover abandoned leases and rearm lost notifications without consuming an execution attempt.",
    ],
  ];
  function componentsView() {
    return `<div class="components">${components.map(([ic, title, copy]) => `<div class="component"><h3>${icon(ic)}${title}</h3><p>${copy}</p></div>`).join("")}</div>`;
  }
  function measurementsTable() {
    return `<div class="table-wrap"><table class="bench-table"><thead><tr><th>Recorded measurement</th><th>1 worker</th><th>3 workers</th></tr></thead><tbody>${[
      ["Completed jobs", "60 / 60", "60 / 60"],
      ["Failed or timed out", "0", "0"],
      ["Throughput", "0.883 jobs/s", "2.134 jobs/s"],
      ["Median latency", "12.86 s", "5.31 s"],
      ["p95 latency", "14.51 s", "7.05 s"],
    ]
      .map(
        (r, i) =>
          `<tr class="${i === 2 ? "emphasis" : ""}">${r.map((x, j) => `<td>${j === 0 ? e(x) : `<strong>${e(x)}</strong>`}</td>`).join("")}</tr>`,
      )
      .join("")}</tbody></table></div>`;
  }
  function insights() {
    return `${heading("Under the surface.", "Understand the system behind each evaluation.", "", "SYSTEM INSIGHTS")}
      <section class="card insights-hero">${icon("info")}<div><h2>Recorded experiments. Honest context.</h2><p>The measurements below are historical local benchmarks from November 28, 2026—not live monitoring. Only API liveness is checked in the header.</p></div></section>
      <div class="benchmark-grid"><section class="card card-pad"><div class="section-heading"><div><h2>More workers, more throughput.</h2><p>Apple Silicon · Docker Desktop · 12 clients</p></div><span class="label-chip">RECORDED</span></div>${benchmarkChart()}<div class="chart-callout"><span>Observed improvement</span><strong>2.42×</strong></div></section><section class="card card-pad"><div class="section-heading"><div><h2>The numbers, in context</h2><p>60 synthetic Jaccard jobs per configuration</p></div></div>${measurementsTable()}</section></div>
      <section class="card card-pad"><div class="section-heading"><div><h2>From a question to a durable result.</h2><p>The browser submits. The background pipeline does the rest.</p></div></div>${architecture()}${componentsView()}</section>
      <details class="card disclosure"><summary>${icon("chart")}How to read these benchmark results</summary><div class="disclosure-body"><p>Each configuration was measured once, with 60 synthetic jobs, 12 concurrent clients, 100ms result polling, and no warmup. End-to-end latency includes HTTP, queue waiting, scoring-child startup, processing, and polling. Evaluator-only latency is a separate field.</p><p>One worker’s sampled usage was 48.73% CPU / 98.92 MiB. Three worker samples were 50.55–61.60% CPU and 75.72–100.10 MiB each. These are individual samples, not average or peak measurements. Docker reports one full core as 100% CPU.</p><p>The 2.42× observation is not a promise of linear scaling or a production capacity estimate. The tests say nothing about answer correctness.</p></div></details>
      <section class="card how-card"><div><h3>A dependable system starts with clear boundaries.</h3><p>Explore ownership, retries, and the choices behind the service.</p></div>${button("About the project", "#about", "arrow", "quiet")}</section>`;
  }
  const reliability = [
    [
      "Idempotency",
      "A matching submission key returns the same persisted job. Reusing the key with different inputs returns a conflict. Keys are globally scoped until tenant ownership exists.",
    ],
    [
      "Heartbeats & leases",
      "The worker parent renews a bounded database lease while its child scores. PostgreSQL’s clock determines validity and the execution deadline.",
    ],
    [
      "Fencing & concurrency",
      "Claim tokens, state versions, and delivery generations reject stale ownership. A Redis consumer name alone never authorizes execution.",
    ],
    [
      "Retries & recovery",
      "An expired processing attempt may be requeued with backoff and a new delivery generation. After three execution attempts, the job is permanently failed.",
    ],
    [
      "Acknowledgement ordering",
      "The worker commits its result and completed state before acknowledging Redis. A failed XACK can cause another delivery, not another persisted result.",
    ],
    [
      "Outbox reconciliation",
      "A lost notification can rearm the same event after safe inspection. Transport redelivery does not increment execution attempts or delivery generations.",
    ],
  ];
  function teamCard(name, initials, photo) {
    return `<article class="card team-card"><div class="portrait"><div class="portrait-placeholder"><strong>${initials}</strong><span>PROJECT TEAM MEMBER</span></div><img src="/studio-team/${photo}.webp" alt="${e(name)}, project team member" width="640" height="640" loading="lazy" class="team-photo"></div><div class="team-copy"><span class="team-role">PROJECT TEAM MEMBER</span><h3>${e(name)}</h3><p>Master of Science in Data Science<br>University of Colorado Boulder</p></div></article>`;
  }
  function aboutPanel() {
    if (aboutTab === "team")
      return `<h2>A shared curiosity. A shared project.</h2><p class="lead">Meet the two team members behind the Scalable LLM Evaluation and Observability Service.</p><div class="team-grid">${teamCard("Vishva Pavani Bhupathi", "VB", "vishva")}${teamCard("Abhinaya Allu", "AA", "abhinaya")}</div><p class="team-course">CSCI 5253 — Data Center Scale Computing<br>Fall 2026 · University of Colorado Boulder</p>`;
    if (aboutTab === "reliability")
      return `<h2>Resilience is in the details.</h2><p class="lead">Crashes and duplicate messages are expected. Durable state and explicit ownership keep recovery predictable.</p><div class="reliability-list">${reliability.map(([title, copy], i) => `<article class="card reliability-card"><span class="reliability-number">0${i + 1}</span><h3>${title}</h3><p>${copy}</p></article>`).join("")}</div><p class="section-note">${icon("shield")}Database transactions are short. No database locks are held during evaluation or Redis network operations.</p>`;
    if (aboutTab === "evidence")
      return `<h2>Built, tested, and measured.</h2><p class="lead">Historical verification, not a live test runner or monitoring dashboard.</p><div class="metrics">${metric("Complete suite", "1,087", "Recorded passing automated tests", "check")}${metric("Integration tests", "216", "Included in the complete suite", "database")}${metric("Failures / skips", "0 / 0", "At the recorded full verification", "shield")}${metric("Throughput gain", "2.42×", "One to three workers · recorded", "chart", true)}</div><section class="card card-pad">${measurementsTable()}<p class="section-note">Measured locally on November 28, 2026. One run per configuration; not a production capacity claim.</p></section><details class="card disclosure"><summary>${icon("info")}Known limitations</summary><div class="disclosure-body"><ul><li>Jaccard is a lexical baseline. It does not measure meaning, correctness, truth, confidence, or faithfulness.</li><li>Only ASCII alphanumeric runs after Python Unicode case-folding become tokens. Non-ASCII characters can split or transform during normalization; this is not multilingual semantic analysis.</li><li>Semantic workers, authentication, tenant isolation, TLS ingress, and production monitoring dashboards are not implemented.</li><li>History is local to this browser. There is no system-wide history-listing endpoint.</li><li>Docker Desktop on Apple Silicon is verified; Linux networking needs separate validation.</li><li>Retries are bounded to three attempts. Redis stream retention and production capacity tuning remain future work.</li></ul></div></details>`;
    return `<h2>Clarity for people. Reliability underneath.</h2><p class="lead">Eval Studio makes a distributed evaluation service approachable. Ask a question, paste an AI response, and explore the vocabulary they share—without needing to understand queues or HTTP requests.</p><section class="card card-pad"><div class="section-heading"><h3>A small interface to a distributed system.</h3></div>${architecture()}${componentsView()}</section><details class="card disclosure"><summary>${icon("book")}Why we built this</summary><div class="disclosure-body"><p>LLM evaluation is an opportunity to explore both measurement and distributed systems. This graduate project investigates how work can be accepted durably, processed asynchronously, and recovered safely after failures. The deterministic Jaccard baseline makes execution behavior easy to reproduce while keeping claims about language quality modest.</p><p>The browser presents results; it does not calculate its own score. PostgreSQL stores jobs and results, Redis delivers notifications, and supervised workers execute evaluations independently of web requests.</p></div></details>`;
  }
  function about() {
    return `${heading("Built with curiosity.", "Scalable LLM Evaluation and Observability Service", "", "ABOUT THE PROJECT")}<section class="card about-hero"><div><div class="eyebrow">A CSCI 5253 PROJECT · FALL 2026</div><h2>A little clarity.<br>A lot of coordination.</h2><p>Making evaluation understandable, and the system behind it dependable. A graduate project in Data Center Scale Computing at the University of Colorado Boulder.</p></div><div class="about-emblem"><div><img src="/studio-assets/mark.svg" alt=""><p>Eval Studio</p></div></div></section><div class="tabs" role="tablist" aria-label="About the project sections">${[
      ["project", "Project & architecture"],
      ["reliability", "Reliability"],
      ["evidence", "Tests & measurements"],
      ["team", "Meet the team"],
    ]
      .map(
        ([id, label]) =>
          `<button type="button" class="tab" id="tab-${id}" role="tab" aria-selected="${id === aboutTab}" aria-controls="about-panel" data-tab="${id}" tabindex="${id === aboutTab ? 0 : -1}">${label}</button>`,
      )
      .join(
        "",
      )}</div><section id="about-panel" class="about-panel" role="tabpanel" aria-labelledby="tab-${aboutTab}">${aboutPanel()}</section><div class="project-links"><a class="button secondary small" href="https://github.com/vishvap-bhupathi/scalable-llm-evaluation" target="_blank" rel="noopener">${icon("code")}GitHub repository ${icon("external")}</a><a class="button secondary small" href="/docs" target="_blank" rel="noopener">${icon("book")}Developer documentation ${icon("external")}</a></div>`;
  }
  function progress(status) {
    const states = ["submitted", "queued", "processing", "completed"],
      index =
        { queued: 1, processing: 2, completed: 3, failed: 2 }[status] ?? 0;
    return `<div class="steps" aria-label="Current job status: ${e(status)}">${states.map((label, i) => `<div class="step ${i < index ? "done" : i === index ? "current" : ""}"><span class="step-number">${i < index ? "✓" : i + 1}</span><span>${label[0].toUpperCase() + label.slice(1)}</span></div>`).join("")}</div>`;
  }
  function tokens(list, shared = false) {
    return list.length
      ? `<div class="tokens">${list.map((t) => `<span class="token ${shared ? "shared" : ""}">${e(t)}</span>`).join("")}</div>`
      : '<p class="optional-note">No tokens in this set.</p>';
  }
  function textCard(label, text, segments) {
    return `<section class="card text-card"><div class="text-card-head"><h3>${label}</h3><span class="tiny-label">ORIGINAL TEXT</span></div><div class="text-content">${segments ? segments.map((x) => (x.shared ? `<mark>${e(x.text)}</mark>` : e(x.text))).join("") : e(text || "Text is unavailable. Please retry when the service is reachable.")}</div></section>`;
  }
  function technicalDetails(result) {
    const fields = [
      ["Job ID", result.job_id],
      ["Lifecycle status", result.status],
      ["Method", result.metadata?.evaluator_name],
      ["Version", result.metadata?.evaluator_version],
      ["Raw vocabulary-overlap score", result.relevance_score],
      ["Submitted", result.submitted_at],
      ["Started", result.started_at],
      ["Completed / finished", result.finished_at],
      [
        "Evaluator processing latency",
        typeof result.processing_latency_ms === "number"
          ? `${number(result.processing_latency_ms)} ms`
          : null,
      ],
    ];
    return `<details class="card disclosure" id="technical-details"><summary>${icon("code")}Advanced technical details</summary><div class="disclosure-body"><dl class="technical-grid">${fields.map(([key, value]) => `<div><dt>${key}</dt><dd>${value === undefined || value === null ? "Not available" : e(value)}</dd></div>`).join("")}</dl><h3>Evaluator metadata</h3><pre class="json">${e(JSON.stringify(result.metadata ?? null, null, 2))}</pre><h3>Raw API response</h3><pre class="json" id="raw-response">${e(JSON.stringify(result, null, 2))}</pre><p class="optional-note">This is the actual response from the evaluation API. Missing measurements remain null. Processing latency is evaluator time, not end-to-end job latency.</p><div class="action-row"><button id="copy-json" class="button secondary small">${icon("copy")}Copy JSON</button><button id="export-json" class="button secondary small">${icon("download")}Export result</button></div></div></details>`;
  }
  function completedReport(result, report) {
    const score = result.relevance_score,
      vocab = report?.vocabulary;
    const known =
      result.metadata?.evaluator_name === "token_overlap_jaccard" &&
      result.metadata?.evaluator_version === "1.0.0";
    const valid =
      known &&
      typeof score === "number" &&
      Number.isFinite(score) &&
      score >= 0 &&
      score <= 1;
    const consistent =
      valid &&
      vocab &&
      Math.abs(
        score -
          (vocab.total_unique_count
            ? vocab.shared_count / vocab.total_unique_count
            : 0),
      ) < 1e-9;
    const explanation = consistent
      ? score === 0
        ? vocab.total_unique_count === 0
          ? "Neither text contains words or numbers recognized by this baseline. The defined overlap score is zero; this does not tell us whether the response is useful or correct."
          : `The texts share none of the ${vocab.total_unique_count} distinct recognized word or number pieces. Different vocabulary does not tell us whether the response is useful or correct.`
        : score === 1
          ? `All ${vocab.total_unique_count} distinct recognized word or number pieces appear in both texts. Identical vocabulary can still express different meanings.`
          : `${vocab.shared_count} of the ${vocab.total_unique_count} distinct recognized word or number pieces across both texts appear in both. That is ${percent(score)} vocabulary overlap, with repetitions counted only once.`
      : "This is the saved result from the evaluation service. The vocabulary breakdown is unavailable or cannot be matched to this evaluator; no explanation has been inferred.";
    const title = valid
      ? score === 0
        ? "Different words, a different starting point."
        : score === 1
          ? "The same vocabulary. Not necessarily the same meaning."
          : "Some common ground, word by word."
      : "Your persisted evaluation result.";
    const circumference = 2 * Math.PI * 88,
      arc = valid ? score * circumference : 0;
    return `${heading("A closer look at your response.", "An honest view of vocabulary overlap—one signal, not a verdict.", button("New evaluation", "#new", "plus"), "EVALUATION REPORT")}
      <div class="result-layout"><section class="card score-card"><svg class="score-ring" viewBox="0 0 220 220" role="img" aria-label="${e(valid ? `${percent(score)} vocabulary overlap` : "Vocabulary score not available")}"><circle class="ring-track" cx="110" cy="110" r="88"/><circle class="ring-value" cx="110" cy="110" r="88" stroke-dasharray="${arc} ${circumference}"/><text class="ring-percent" x="110" y="107" text-anchor="middle">${e(valid ? percent(score) : "—")}</text><text class="ring-caption" x="110" y="131" text-anchor="middle">VOCABULARY OVERLAP</text></svg><div class="score-info"><h2 class="score-label">Vocabulary overlap</h2><div class="raw-score">Raw score: ${valid ? e(score.toFixed(6)) : "not available"} / 1</div><div class="score-stats"><div><strong>${consistent ? vocab.shared_count : "—"}</strong><span>shared unique<br>tokens</span></div><div><strong>${consistent ? vocab.total_unique_count : "—"}</strong><span>total unique<br>tokens (union)</span></div></div></div></section>
      <section class="card report-summary">${badge(result.status)}<h2>${e(title)}</h2><p>${e(explanation)}</p><div class="callout">A word-overlap measure, not an answer-quality percentage. It does not establish factual accuracy, semantic correctness, confidence, or faithfulness.</div><div class="mini-facts"><span>Evaluator<strong>${e(known ? "Jaccard vocabulary baseline" : result.metadata?.evaluator_name || "Not available")}</strong></span><span>Evaluator time<strong>${typeof result.processing_latency_ms === "number" ? e(number(result.processing_latency_ms)) + " ms" : "Not available"}</strong></span><span>Finished<strong>${e(date(result.finished_at))}</strong></span></div></section></div>
      ${!report ? '<div class="info-banner">The saved result is available, but original text details could not be loaded. Refresh the report to try again.</div>' : ""}${vocab && !consistent ? '<div class="error-banner" role="alert">The token breakdown does not match the saved result. The persisted score is shown without an inferred calculation. Please investigate the evaluator version.</div>' : ""}
      <section class="comparison"><div class="section-heading"><h2>Two texts. A shared vocabulary.</h2><span class="tiny-label">SIDE BY SIDE</span></div><div class="comparison-grid">${textCard("Original prompt", report?.prompt, consistent ? vocab.prompt_segments : null)}${textCard("AI response", report?.response, consistent ? vocab.response_segments : null)}</div><p class="highlight-key">Coastal blue highlights vocabulary shared by both texts.</p></section>
      <div class="meaning-grid"><section class="card meaning-card"><h3>${icon("check")}What this tells you</h3><p>How much unique normalized vocabulary the texts share. Repeated terms count once, and punctuation does not become a token.</p></section><section class="card meaning-card"><h3>${icon("info")}What this cannot tell you</h3><p>Whether the response answers the question, is true, or is logically consistent. Negation and word order can change meaning while leaving vocabulary almost identical.</p></section></div>
      <details class="card disclosure" id="calculation-details"><summary>${icon("layers")}How is my score calculated?</summary><div class="disclosure-body"><p>Jaccard similarity compares two sets: the unique normalized tokens in your prompt (A) and response (B). The intersection contains shared tokens. The union contains every distinct token appearing in either text.</p><div class="formula">J(A, B) = |A ∩ B| / |A ∪ B|</div>${consistent ? `<p>Your submitted texts contain <strong>${vocab.prompt_tokens.length}</strong> unique prompt tokens and <strong>${vocab.response_tokens.length}</strong> unique response tokens.</p><div class="formula">${vocab.shared_count} shared / ${vocab.total_unique_count} total unique = ${score.toFixed(6)} → ${percent(score)} vocabulary overlap</div>` : "<p>The exact token calculation is not available for this result.</p>"}<p>The backend applies Python <span class="code-inline">str.casefold()</span>, then extracts <span class="code-inline">[a-z0-9]+</span> runs and converts them to sets. Punctuation and remaining non-ASCII characters separate tokens. Case-folding can transform characters (for example, ß becomes ss). Repetitions are ignored. If either token set is empty, the baseline returns zero, including when both are empty.</p>${consistent ? `<h3>Shared tokens · ${vocab.shared_count}</h3>${tokens(vocab.shared_tokens, true)}<h3>All distinct tokens · ${vocab.total_unique_count}</h3>${tokens(vocab.union_tokens)}<h3>Prompt token set (A)</h3>${tokens(vocab.prompt_tokens)}<h3>Response token set (B)</h3>${tokens(vocab.response_tokens)}` : ""}<p>Token sets and highlights come from the backend’s shared tokenizer. The browser displays the persisted score; it does not run a separate evaluator. This ASCII-oriented baseline has no understanding of synonyms, truth, negation, or context.</p></div></details>
      ${technicalDetails(result)}<section class="card next-step"><div><h3>Keep the question open.</h3><p>Read the response in context, verify important claims with trusted sources, or compare a different wording. A higher overlap score is not necessarily a better answer.</p></div>${button("Try another response", "#new", "arrow", "secondary small")}</section>`;
  }
  function pendingReport(result) {
    return `${heading("Your evaluation is on its way.", "The job is stored durably. Background processing happens independently.", "", "EVALUATION REPORT")}<section class="card progress-panel report-pending">${badge(result.status)}${progress(result.status)}<p>${result.status === "processing" ? "A worker has claimed your evaluation. Waiting for a durable result." : "Your evaluation is queued. Waiting for a worker to claim it; queue position and waiting time are not available."}</p><p class="pending-id">Job ID: ${e(result.job_id)}</p><p>${'<span class="spinner" aria-hidden="true"></span>'} Checking for updates automatically…</p><div class="action-row">${button("Back to history", "#history", "clock", "secondary small")}<button id="refresh-result" class="button secondary small">${icon("refresh")}Check now</button></div>${technicalDetails(result)}</section>`;
  }
  function failedReport(result) {
    return `${heading("This evaluation could not finish.", "The service recorded a failed job. No evaluation measurements have been invented.", "", "EVALUATION REPORT")}<section class="card card-pad">${badge("failed")}<h2>Let’s take a different path.</h2><p class="lead">${e(result.error?.message || "The evaluation failed. No further public error information is available.")}</p><div class="info-banner">No vocabulary score, processing measurement, token usage, or cost is shown for this failed evaluation.</div><p class="lead">Review your inputs and service availability, then submit a new evaluation if appropriate. The failed job remains terminal.</p><div class="action-row">${button("Start a new evaluation", "#new", "plus")}${button("View history", "#history", "clock", "secondary")}</div></section>${technicalDetails(result)}`;
  }
  function renderError(message, id) {
    return `${heading("We couldn’t open this evaluation.", "Your existing jobs have not been changed.", "", "EVALUATION REPORT")}<section class="card card-pad"><div class="error-banner" role="alert">${e(message)}</div><div class="action-row">${button("Back to history", "#history", "clock", "secondary")}<button id="refresh-result" class="button">${icon("refresh")}Try again</button></div>${id ? `<p class="pending-id">Job ID: ${e(id)}</p>` : ""}</section>`;
  }
  async function loadResult(id, epoch, started = Date.now()) {
    if (!uuid.test(id || "")) {
      $("#content").innerHTML = renderError(
        "This link does not contain a valid job identifier.",
      );
      bindResult();
      return;
    }
    try {
      const result = await api(`/evaluations/${encodeURIComponent(id)}`);
      const previous = cache.get(id);
      cache.set(id, result);
      remember(id);
      lastResult = result;
      if (
        previous &&
        ["queued", "processing"].includes(previous.status) &&
        ["completed", "failed"].includes(result.status)
      )
        toast(
          result.status === "completed"
            ? "Evaluation completed. Your vocabulary overlap report is ready."
            : "The evaluation finished with a failure. See the public error details.",
        );
      let report = reports.get(id);
      if (!report) {
        try {
          report = await api(
            `/studio/evaluations/${encodeURIComponent(id)}/report`,
          );
          reports.set(id, report);
        } catch {
          /* Persisted score remains usable if text adapter is unavailable. */
        }
      }
      if (epoch !== routeEpoch) return;
      const openDetails = [...document.querySelectorAll("details[open]")]
        .map((x) => x.id)
        .filter(Boolean);
      $("#content").innerHTML =
        result.status === "completed"
          ? completedReport(result, report)
          : result.status === "failed"
            ? failedReport(result)
            : pendingReport(result);
      for (const detail of openDetails) {
        const el = document.getElementById(detail);
        if (el instanceof HTMLDetailsElement) el.open = true;
      }
      bindResult();
      if (["queued", "processing"].includes(result.status)) {
        if (Date.now() - started < 600000)
          pollTimer = setTimeout(() => loadResult(id, epoch, started), 1200);
        else {
          const p = document.createElement("p");
          p.className = "info-banner";
          p.textContent =
            "This job is taking longer than expected. It has not been marked failed. Use Check now to resume polling.";
          $("#content").append(p);
        }
      }
    } catch (error) {
      if (epoch !== routeEpoch) return;
      $("#content").innerHTML = renderError(error.message, id);
      bindResult();
    }
  }
  function bindResult() {
    $("#refresh-result")?.addEventListener("click", () => {
      clearTimeout(pollTimer);
      loadResult(location.hash.split("/")[1], routeEpoch);
    });
    $("#copy-json")?.addEventListener("click", async () => {
      try {
        await navigator.clipboard.writeText(
          JSON.stringify(lastResult, null, 2),
        );
        toast("API result copied as JSON.");
      } catch {
        toast("Clipboard access is unavailable. Use Export result instead.");
      }
    });
    $("#export-json")?.addEventListener("click", () => {
      if (!lastResult) return;
      const url = URL.createObjectURL(
        new Blob([JSON.stringify(lastResult, null, 2)], {
          type: "application/json",
        }),
      );
      const a = document.createElement("a");
      a.href = url;
      a.download = `evaluation-${lastResult.job_id}.json`;
      a.click();
      setTimeout(() => URL.revokeObjectURL(url), 1000);
      toast("Result exported as JSON.");
    });
  }
  async function refreshHistory(epoch) {
    if (refreshing) return;
    refreshing = true;
    try {
      for (let i = 0; i < jobs.length; i += 5) {
        await Promise.all(
          jobs.slice(i, i + 5).map(async (id) => {
            try {
              cache.set(id, await api(`/evaluations/${id}`));
              refreshErrors.delete(id);
              if (!reports.has(id)) {
                try {
                  reports.set(
                    id,
                    await api(`/studio/evaluations/${id}/report`),
                  );
                } catch {}
              }
            } catch {
              refreshErrors.add(
                id,
              ); /* Keep any old snapshot explicitly last-known. */
            }
          }),
        );
      }
    } finally {
      refreshing = false;
      if (
        epoch === routeEpoch &&
        ["overview", "history"].includes(currentRoute())
      ) {
        $("#content").innerHTML =
          currentRoute() === "history" ? historyView() : overview();
        bindPage(currentRoute());
      }
    }
  }
  function bindTeam() {
    document.querySelectorAll(".team-photo").forEach((img) => {
      const unavailable = () => {
        img.hidden = true;
      };
      img.addEventListener("error", unavailable, { once: true });
      if (img.complete && !img.naturalWidth) unavailable();
    });
  }
  function bindPage(page) {
    if (page === "new") {
      const form = $("#evaluation-form");
      for (const field of ["prompt", "response"])
        $("#" + field).addEventListener("input", (event) => {
          draft[field] = event.target.value;
          $("#" + field + "-count").textContent =
            `${countChars(draft[field]).toLocaleString()} / 32,000`;
          retryKey = null;
        });
      let example = 0;
      $("#load-example").addEventListener("click", () => {
        draft = {
          prompt: examples[example].prompt,
          response: examples[example].response,
        };
        toast(`Example loaded: ${examples[example].name}`);
        example = (example + 1) % examples.length;
        $("#prompt").value = draft.prompt;
        $("#response").value = draft.response;
        for (const field of ["prompt", "response"])
          $("#" + field).dispatchEvent(new Event("input"));
      });
      form.addEventListener("submit", async (event) => {
        event.preventDefault();
        const errorBox = $("#form-error");
        errorBox.textContent = "";
        if (!draft.prompt.trim() || !draft.response.trim()) {
          errorBox.textContent =
            "Please enter both a prompt and an AI response.";
          return;
        }
        if (
          countChars(draft.prompt) > 32000 ||
          countChars(draft.response) > 32000
        ) {
          errorBox.textContent =
            "Each text must be 32,000 characters or fewer.";
          return;
        }
        const body = JSON.stringify({
          prompt: draft.prompt,
          response: draft.response,
          metrics: ["relevance"],
          evaluator: "jaccard",
        });
        if (!retryKey || retryBody !== body) {
          retryKey = `studio-${crypto.randomUUID()}`;
          retryBody = body;
        }
        const run = $("#run-evaluation");
        run.disabled = true;
        run.innerHTML = '<span class="spinner"></span>Submitting…';
        try {
          const job = await api("/evaluations", {
            method: "POST",
            headers: {
              "Content-Type": "application/json",
              "Idempotency-Key": retryKey,
            },
            body,
          });
          remember(job.job_id);
          cache.set(job.job_id, job);
          retryKey = null;
          location.hash = `result/${job.job_id}`;
        } catch (error) {
          errorBox.textContent = error.message;
          run.disabled = false;
          run.innerHTML = `${icon("refresh")}Retry submission`;
        }
      });
    }
    if (page === "history") {
      $("#history-search").addEventListener("input", (event) => {
        search = event.target.value;
        $("#history-table").innerHTML = filteredHistory();
      });
      $("#status-filter").addEventListener("change", (event) => {
        statusFilter = event.target.value;
        $("#history-table").innerHTML = filteredHistory();
      });
      $("#refresh-history").addEventListener("click", () => {
        if (!refreshing) {
          toast("Refreshing saved jobs from the backend…");
          refreshHistory(routeEpoch);
        }
      });
    }
    if (page === "about") {
      const switchTab = (id) => {
        aboutTab = id;
        document.querySelectorAll("[data-tab]").forEach((tab) => {
          tab.setAttribute("aria-selected", String(tab.dataset.tab === id));
          tab.tabIndex = tab.dataset.tab === id ? 0 : -1;
        });
        $("#about-panel").setAttribute("aria-labelledby", `tab-${id}`);
        $("#about-panel").innerHTML = aboutPanel();
        bindTeam();
      };
      document.querySelectorAll("[data-tab]").forEach((tab) => {
        tab.addEventListener("click", () => switchTab(tab.dataset.tab));
        tab.addEventListener("keydown", (event) => {
          const list = [...document.querySelectorAll("[data-tab]")];
          let index = list.indexOf(tab);
          if (event.key === "ArrowRight") index = (index + 1) % list.length;
          else if (event.key === "ArrowLeft")
            index = (index + list.length - 1) % list.length;
          else if (event.key === "Home") index = 0;
          else if (event.key === "End") index = list.length - 1;
          else return;
          event.preventDefault();
          switchTab(list[index].dataset.tab);
          list[index].focus();
        });
      });
      bindTeam();
    }
  }
  async function route() {
    clearTimeout(pollTimer);
    const epoch = ++routeEpoch;
    let page = currentRoute();
    if (![...nav.map((x) => x[0]), "result"].includes(page)) page = "overview";
    syncNav(page);
    window.scrollTo({ top: 0, behavior: "instant" });
    if (page === "result") {
      $("#content").innerHTML =
        '<div class="loading-screen"><span class="spinner"></span>Opening your persisted evaluation…</div>';
      await loadResult(location.hash.split("/")[1], epoch);
      return;
    }
    $("#content").innerHTML = {
      overview,
      new: newEvaluation,
      history: historyView,
      insights,
      about,
    }[page]();
    bindPage(page);
    if (["overview", "history"].includes(page)) refreshHistory(epoch);
  }
  function setMenu(open) {
    $("#sidebar").classList.toggle("open", open);
    $("#sidebar").inert = innerWidth <= 780 && !open;
    $("#menu-toggle").setAttribute("aria-expanded", String(open));
    $("#menu-toggle").setAttribute(
      "aria-label",
      open ? "Close navigation" : "Open navigation",
    );
  }
  $("#menu-toggle").addEventListener("click", () =>
    setMenu(!$("#sidebar").classList.contains("open")),
  );
  addEventListener("resize", () =>
    setMenu(
      innerWidth > 780 ? false : $("#sidebar").classList.contains("open"),
    ),
  );
  setMenu(false);
  document.addEventListener("keydown", (event) => {
    if (event.key === "Escape") {
      setMenu(false);
    }
  });
  document.addEventListener("click", (event) => {
    if (
      innerWidth <= 780 &&
      !event.target.closest("#sidebar") &&
      !event.target.closest("#menu-toggle")
    ) {
      setMenu(false);
    }
  });
  window.addEventListener("hashchange", route);
  checkHealth().then(() => {
    if (currentRoute() === "overview") {
      $("#content").innerHTML = overview();
      bindPage("overview");
    }
  });
  route();
  setInterval(checkHealth, 30000);
})();
