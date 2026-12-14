/* Sentiment Cluster dashboard: live view of data going IN to the workers and results coming OUT. */
"use strict";

const $ = (s, el = document) => el.querySelector(s);
const $$ = (s, el = document) => [...el.querySelectorAll(s)];
const NS = "http://www.w3.org/2000/svg";
const fmt = n => Number(n).toLocaleString("en-US");
const COLORS = { serial: "#aab3c5", mpi: "#f5b23d", ray: "#a493ff", spark: "#ff7f4d" };
const NAMES = { serial: "Serial", mpi: "MPI", ray: "Ray", spark: "Spark" };
const HINTS = {
  serial: "One process on the master reads and scores every review. This is the baseline the others are compared with.",
  mpi: "You split the data by hand. comm.scatter sends ONE big chunk to each rank (one rank per container), then comm.reduce adds the counts on rank 0.",
  ray: "Many small chunks go to a pool of Ray actors (one per container). Whichever worker is free gets the next chunk, so Ray balances the load for you.",
  spark: "The reviews become an RDD with several partitions. Spark runs one task per partition on the executors and merges the results with reduce().",
};
const ROLE = { serial: () => "process", mpi: i => `rank ${i}`, ray: () => "actor", spark: () => "executor" };

const ui = { impl: "mpi", workers: 4, nodes: [], cluster: false, busy: false, datasets: [] };
let run = null;          // the run currently on the stage
let stage = null;        // svg references

/* ------------------------------------------------------------------ helpers */
function el(tag, attrs = {}, parent) {
  const e = document.createElementNS(NS, tag);
  for (const [k, v] of Object.entries(attrs)) e.setAttribute(k, v);
  if (parent) parent.appendChild(e);
  return e;
}
function txt(parent, x, y, s, attrs = {}) { const t = el("text", { x, y, ...attrs }, parent); t.textContent = s; return t; }
async function api(path, body) {
  const r = await fetch(path, body ? { method: "POST", headers: { "Content-Type": "application/json" }, body: JSON.stringify(body) } : {});
  if (!r.ok) throw new Error((await r.json().catch(() => ({}))).detail || r.statusText);
  return r.json();
}
function setAccent(impl) { document.body.style.setProperty("--accent", COLORS[impl]); }
function since() { return run ? ((performance.now() - run.t0) / 1000).toFixed(2) : "0.00"; }

/* ------------------------------------------------------------------ stage (svg) */
function buildStage(activeNames = [], impl = ui.impl) {
  const svg = $("#stage");
  svg.innerHTML = "";
  const W = 900, H = 470;
  const names = ui.nodes.length ? ui.nodes : ["master"];
  const k = names.length;
  const nodeH = 96, nodeW = 300, nx = W - nodeW - 12;
  const gap = k > 1 ? (H - 24 - k * nodeH) / (k - 1) : 0;
  const ys = names.map((_, i) => k > 1 ? 12 + i * (nodeH + gap) : (H - nodeH) / 2);

  const defs = el("defs", {}, svg);
  const glow = el("filter", { id: "glow", x: "-50%", y: "-50%", width: "200%", height: "200%" }, defs);
  el("feGaussianBlur", { stdDeviation: "3.5", result: "b" }, glow);
  const m = el("feMerge", {}, glow); el("feMergeNode", { in: "b" }, m); el("feMergeNode", { in: "SourceGraphic" }, m);

  // driver (master)
  const dx = 18, dw = 250, dh = 210, dy = (H - dh) / 2;
  const wires = el("g", {}, svg);
  const drv = el("g", {}, svg);
  el("rect", { x: dx, y: dy, width: dw, height: dh, rx: 14, fill: "#161f30", stroke: COLORS[impl], "stroke-width": 1.5 }, drv);
  txt(drv, dx + 16, dy + 26, "MASTER · DRIVER", { "font-size": 11, "letter-spacing": 1.5, class: "muted-t", "font-weight": 600 });
  txt(drv, dx + 16, dy + 52, NAMES[impl], { "font-size": 22, "font-weight": 800, fill: COLORS[impl] });
  const splitTxt = { serial: "no split · 1 process", mpi: "scatter → 1 chunk per rank", ray: "ActorPool → many chunks", spark: "RDD → partitions → tasks" }[impl];
  txt(drv, dx + 16, dy + 72, splitTxt, { "font-size": 12, class: "muted-t mono" });
  // stacked "dataset" icon
  for (let i = 0; i < 3; i++) el("rect", { x: dx + 16 + i * 3, y: dy + 92 - i * 3, width: 42, height: 52, rx: 5, fill: "#1e2a40", stroke: "#2e3c59" }, drv);
  const dN = txt(drv, dx + 74, dy + 112, "–", { "font-size": 20, "font-weight": 700 });
  txt(drv, dx + 74, dy + 130, "reviews to score", { "font-size": 11, class: "muted-t" });
  const dSent = txt(drv, dx + 16, dy + 172, "sent 0", { "font-size": 12, class: "mono", fill: "#62b0ff" });
  const dBack = txt(drv, dx + 122, dy + 172, "returned 0", { "font-size": 12, class: "mono", fill: "#3fdc9a" });
  const dState = txt(drv, dx + 16, dy + 194, "idle", { "font-size": 11, class: "muted-t mono" });
  const ax = dx + dw, ay = dy + dh / 2;

  const nodes = {};
  names.forEach((name, i) => {
    const y = ys[i], cy = y + nodeH / 2;
    const path = el("path", { d: `M${ax},${ay} C${ax + 150},${ay} ${nx - 150},${cy} ${nx},${cy}`, class: "wire" }, wires);
    const on = activeNames.includes(name);
    const g = el("g", { class: "node" + (on ? "" : " idle-off") }, svg);
    el("rect", { x: nx, y, width: nodeW, height: nodeH, rx: 12, class: "box" }, g);
    el("rect", { x: nx, y: y + 14, width: 3, height: nodeH - 28, rx: 2, fill: on ? COLORS[impl] : "#2a3550" }, g);
    txt(g, nx + 16, y + 24, name, { "font-size": 15, "font-weight": 700 });
    const roleIdx = activeNames.indexOf(name);
    txt(g, nx + nodeW - 14, y + 24, on ? ROLE[impl](roleIdx) : "not used", { "font-size": 11, "text-anchor": "end", class: "muted-t mono" });
    const status = txt(g, nx + 16, y + 44, on ? "waiting" : "idle", { "font-size": 11.5, class: "muted-t mono" });
    el("rect", { x: nx + 16, y: y + 54, width: nodeW - 32, height: 6, rx: 3, fill: "#0c111b" }, g);
    const prog = el("rect", { x: nx + 16, y: y + 54, width: 0, height: 6, rx: 3, fill: COLORS[impl] }, g);
    const stats = txt(g, nx + 16, y + 80, "", { "font-size": 11, class: "mono" });
    const mini = el("g", {}, g);
    nodes[name] = { g, path, status, prog, stats, mini, x: nx, y, w: nodeW, on,
                    chunks: 0, reviews: 0, counts: { pos: 0, neg: 0, neu: 0 }, active: 0 };
  });
  const packets = el("g", {}, svg);
  stage = { svg, nodes, packets, dN, dSent, dBack, dState, sent: 0, back: 0 };
}

function updateNode(n) {
  if (!n) return;
  n.stats.textContent = n.on ? `chunks ${n.chunks} · ${fmt(n.reviews)} reviews` : "";
  const tot = n.counts.pos + n.counts.neg + n.counts.neu;
  n.mini.innerHTML = "";
  if (tot) {
    const bw = 60; let x = n.x + n.w - 16 - bw;
    for (const k of ["pos", "neu", "neg"]) {
      const w = bw * n.counts[k] / tot;
      el("rect", { x, y: n.y + 72, width: Math.max(w, 0), height: 9, fill: `var(--${k})` }, n.mini);
      x += w;
    }
  }
}

function setNodeState(n, cls, label) {
  n.g.classList.remove("receiving", "working", "sending");
  if (cls) n.g.classList.add(cls);
  n.status.textContent = label;
  n.path.classList.toggle("on", n.active > 0);
}

function packet(n, dir, label) {
  if (!stage || stage.packets.childElementCount > 80) return;
  const color = dir === "in" ? "#62b0ff" : "#3fdc9a";
  const g = el("g", { filter: "url(#glow)" }, stage.packets);
  el("circle", { r: 7, fill: color }, g);
  const t = txt(g, 0, -12, label, { "font-size": 10.5, "text-anchor": "middle", fill: color, class: "mono" });
  t.style.fill = color;
  const len = n.path.getTotalLength(), dur = 650, t0 = performance.now();
  (function step(now) {
    const p = Math.min((now - t0) / dur, 1);
    const e = p < .5 ? 2 * p * p : 1 - Math.pow(-2 * p + 2, 2) / 2;
    const pt = n.path.getPointAtLength((dir === "in" ? e : 1 - e) * len);
    g.setAttribute("transform", `translate(${pt.x},${pt.y})`);
    if (p < 1) requestAnimationFrame(step); else g.remove();
  })(t0);
}

/* ------------------------------------------------------------------ traffic log */
function log(kind, who, detail, arrow) {
  const ol = $("#traffic");
  const li = document.createElement("li");
  li.className = kind;
  li.innerHTML = `<span class="t">${since()}s</span><span class="a">${arrow}</span><span><span class="who"></span> <span class="d"></span></span>`;
  $(".who", li).textContent = who;
  $(".d", li).textContent = detail;
  ol.prepend(li);
  while (ol.children.length > 300) ol.lastChild.remove();
}
function consoleLine(line, target = "#console") {
  const ol = $(target);
  const li = document.createElement("li");
  li.textContent = line;
  ol.prepend(li);
  while (ol.children.length > 400) ol.lastChild.remove();
}

/* ------------------------------------------------------------------ events */
function nodeFor(name) {
  if (!stage) return null;
  if (stage.nodes[name]) return stage.nodes[name];
  const keys = Object.keys(stage.nodes);
  return keys.length === 1 ? stage.nodes[keys[0]] : null;
}

function onEvent(m) {
  switch (m.type) {
    case "hello":
      ui.nodes = m.nodes; ui.cluster = m.cluster; setBusy(m.busy, m.what);
      if (!run) buildStage([], ui.impl);
      break;
    case "busy": setBusy(m.busy, m.what); break;
    case "job_start": startRun(m); break;
    case "chunk_in": {
      if (!run || m.run_id !== run.id) return;
      const n = nodeFor(m.node); if (!n) return;
      n.active++; stage.sent += m.size; stage.dSent.textContent = `sent ${fmt(stage.sent)}`;
      packet(n, "in", fmt(m.size));
      setTimeout(() => setNodeState(n, "working", `working on chunk ${m.chunk} (${fmt(m.size)} reviews)`), 500);
      setNodeState(n, "receiving", `receiving chunk ${m.chunk}`);
      n.prog.setAttribute("width", 0);
      log("in", m.node, `chunk ${m.chunk} · ${fmt(m.size)} reviews`, "→");
      break;
    }
    case "progress": {
      if (!run || m.run_id !== run.id) return;
      const n = nodeFor(m.node); if (!n) return;
      n.prog.setAttribute("width", (n.w - 32) * m.done / m.size);
      run.partial[m.node + ":" + m.chunk] = m.done; updateOverall();
      break;
    }
    case "chunk_out": {
      if (!run || m.run_id !== run.id) return;
      const n = nodeFor(m.node); if (!n) return;
      n.active = Math.max(0, n.active - 1);
      n.chunks++; n.reviews += m.size;
      for (const k of ["pos", "neg", "neu"]) n.counts[k] += m.counts[k];
      n.prog.setAttribute("width", n.w - 32);
      delete run.partial[m.node + ":" + m.chunk];
      run.done += m.size; updateOverall();
      stage.back += m.size; stage.dBack.textContent = `returned ${fmt(stage.back)}`;
      packet(n, "out", `+${m.counts.pos} −${m.counts.neg}`);
      setNodeState(n, "sending", `sent result of chunk ${m.chunk}`);
      setTimeout(() => { if (n.active === 0) setNodeState(n, null, "done · waiting"); }, 700);
      updateNode(n);
      log("out", m.node, `chunk ${m.chunk} → pos ${m.counts.pos} · neg ${m.counts.neg} · neu ${m.counts.neu} · ${m.seconds}s`, "←");
      break;
    }
    case "log": if (run && m.run_id === run.id) consoleLine(m.line); break;
    case "job_done": finishRun(m.result); break;
    case "job_error":
      $("#err").hidden = false; $("#err").textContent = m.error || "error";
      if (stage) stage.dState.textContent = "failed";
      log("bad", "error", "run failed, see below", "✗");
      break;
    case "compare_done": showCompare(m); break;
    case "bench_log": consoleLine(m.line, "#benchLog"); break;
    case "bench_done": drawBench(m.summary); consoleLine(m.ok ? "✓ benchmark finished" : "✗ benchmark failed", "#benchLog"); break;
  }
}

function startRun(m) {
  const ds = ui.datasets.find(d => d.path === m.dataset);
  run = { id: m.run_id, impl: m.impl, n: ds ? ds.rows : 0, done: 0, partial: {}, t0: performance.now() };
  setAccent(m.impl);
  $("#stageTool").textContent = `${NAMES[m.impl]} · ${m.workers} worker${m.workers > 1 ? "s" : ""}`;
  $("#stageCmd").textContent = m.cmd;
  buildStage(m.nodes, m.impl);
  stage.dN.textContent = run.n ? fmt(run.n) : "?";
  stage.dState.textContent = "running…";
  for (const name of m.nodes) { const n = stage.nodes[name]; if (n) { setNodeState(n, null, "waiting for data"); updateNode(n); } }
  $("#err").hidden = true;
  $("#overallBar").style.width = "0";
  log("sys", "master", `start ${NAMES[m.impl]} on ${m.nodes.join(", ")}`, "▶");
  if (m.group) log("sys", "compare", `step ${["serial", "mpi", "ray", "spark"].indexOf(m.impl) + 1}/4`, "≡");
}

function updateOverall() {
  if (!run || !run.n) return;
  const partial = Object.values(run.partial).reduce((a, b) => a + b, 0);
  $("#overallBar").style.width = Math.min(100, 100 * (run.done + partial) / run.n) + "%";
}

function finishRun(r) {
  if (!run || r.run_id !== run.id) return;
  $("#overallBar").style.width = "100%";
  stage.dState.textContent = `reduced at master in ${r.seconds}s`;
  const tot = r.pos + r.neg + r.neu || 1;
  $("#rTime").textContent = `${r.seconds}s`;
  $("#rN").textContent = fmt(r.n);
  $("#rTput").textContent = `${fmt(Math.round(r.n / Math.max(r.seconds, 1e-6)))}/s`;
  $("#rNodes").textContent = (r.nodes || []).join(", ") || "–";
  const bars = $$("#sentbar div");
  bars[0].style.width = `${100 * r.pos / tot}%`; bars[1].style.width = `${100 * r.neu / tot}%`; bars[2].style.width = `${100 * r.neg / tot}%`;
  $("#sentkey").innerHTML = `<span>positive <b>${fmt(r.pos)}</b></span><span>neutral <b>${fmt(r.neu)}</b></span><span>negative <b>${fmt(r.neg)}</b></span><span>wall time incl. start-up <b>${r.wall}s</b></span>`;
  log("sys", "master", `result: pos ${r.pos} · neg ${r.neg} · neu ${r.neu} in ${r.seconds}s`, "✓");
  loadHistory();
}

function setBusy(b, what) {
  ui.busy = b;
  $("#busy").hidden = !b; $("#busy").textContent = b ? `running: ${what || ""}` : "";
  for (const id of ["#runBtn", "#cmpBtn", "#benchBtn", "#genBtn"]) $(id).disabled = b;
}

/* ------------------------------------------------------------------ socket */
function connect() {
  const ws = new WebSocket(`${location.protocol === "https:" ? "wss" : "ws"}://${location.host}/ws`);
  ws.onmessage = e => onEvent(JSON.parse(e.data));
  ws.onclose = () => setTimeout(connect, 1500);
  setInterval(() => ws.readyState === 1 && ws.send("ping"), 20000);
}

/* ------------------------------------------------------------------ panels */
async function loadDatasets(select) {
  ui.datasets = await api("/api/datasets");
  for (const id of ["#dataset", "#benchData"]) {
    const s = $(id), keep = select || s.value;
    s.innerHTML = "";
    for (const d of ui.datasets) {
      const o = document.createElement("option");
      o.value = d.path; o.textContent = `${d.path.split("/").pop()} · ${fmt(d.rows)} reviews`;
      s.appendChild(o);
    }
    if (id === "#benchData" && !ui.datasets.some(d => d.path === "data/reviews_big.csv")) {
      const o = document.createElement("option");
      o.value = "data/reviews_big.csv"; o.textContent = "reviews_big.csv · 200,000 (generated on start)";
      s.appendChild(o);
    }
    if (keep && [...s.options].some(o => o.value === keep)) s.value = keep;
  }
}

async function loadHealth() {
  try {
    const h = await api("/api/cluster");
    $("#health").innerHTML = h.nodes.map(n => `
      <div class="node-pill ${n.up ? "up" : ""}"><span class="led"></span><b>${n.name}</b>
        <span class="svc"><b class="${n.mpi ? "ok" : "no"}">MPI</b> <b class="${n.ray ? "ok" : "no"}">RAY</b> <b class="${n.spark ? "ok" : "no"}">SPARK</b></span></div>`).join("")
      + (h.cluster ? "" : `<div class="node-pill"><span class="svc">local mode (no Docker cluster)</span></div>`);
  } catch { $("#health").innerHTML = `<div class="node-pill"><span class="led"></span>dashboard offline</div>`; }
}

function showCompare(m) {
  const max = Math.max(...m.rows.map(r => r.seconds), 1e-6);
  $("#cmpTable tbody").innerHTML = m.rows.map(r => `
    <tr><td><span class="impl-dot" style="background:${COLORS[r.impl]}"></span>${NAMES[r.impl]}</td><td>${r.workers}</td>
    <td>${fmt(r.pos)}</td><td>${fmt(r.neg)}</td><td>${fmt(r.neu)}</td><td>${r.seconds}s</td>
    <td style="width:22%"><div class="bar" style="width:${100 * r.seconds / max}%;background:${COLORS[r.impl]}"></div></td>
    <td class="mono">${(r.nodes || []).join(", ")}</td><td><span class="tag ${r.status}">${r.status}</span></td></tr>`).join("");
  const v = $("#cmpVerdict");
  v.hidden = false;
  v.className = "verdict " + (m.all_pass ? "ok" : "bad");
  v.textContent = m.all_pass ? "ALL PASS: MPI, Ray and Spark give exactly the same counts as serial." : "Some versions do not match serial (or a run failed).";
  const b = $("#cmpBadge"); b.hidden = false; b.textContent = m.all_pass ? "PASS" : "FAIL"; b.className = "badge" + (m.all_pass ? "" : " fail");
  log("sys", "compare", m.all_pass ? "ALL PASS" : "SOME FAILED", m.all_pass ? "✓" : "✗");
}

function drawBench(rows) {
  const svg = $("#benchChart"); svg.innerHTML = "";
  if (!rows || !rows.length) return;
  const W = 560, H = 330, L = 46, R = 16, T = 18, B = 40;
  const ws = [...new Set(rows.map(r => r.workers))].sort((a, b) => a - b);
  const maxW = Math.max(...ws), maxS = Math.max(maxW, ...rows.map(r => r.speedup || 0));
  const X = w => L + (W - L - R) * (w - 1) / Math.max(maxW - 1, 1);
  const Y = s => H - B - (H - T - B) * s / maxS;
  for (let s = 0; s <= Math.ceil(maxS); s++) {
    el("line", { x1: L, x2: W - R, y1: Y(s), y2: Y(s), stroke: "#243049" }, svg);
    txt(svg, L - 8, Y(s) + 4, s + "×", { "text-anchor": "end" });
  }
  ws.forEach((w, i) => txt(svg, X(w), H - B + 18, `${w} worker${w > 1 ? "s" : ""}`,
    { "text-anchor": i === 0 ? "start" : i === ws.length - 1 ? "end" : "middle" }));
  el("polyline", { points: ws.map(w => `${X(w)},${Y(w)}`).join(" "), fill: "none", stroke: "#8794ad", "stroke-dasharray": "5 5" }, svg);
  txt(svg, X(maxW) - 4, Y(maxW) - 8, "ideal", { "text-anchor": "end" });
  for (const impl of ["mpi", "ray", "spark"]) {
    const d = rows.filter(r => r.impl === impl).sort((a, b) => a.workers - b.workers);
    if (!d.length) continue;
    el("polyline", { points: d.map(r => `${X(r.workers)},${Y(r.speedup)}`).join(" "), fill: "none", stroke: COLORS[impl], "stroke-width": 2.5 }, svg);
    d.forEach(r => el("circle", { cx: X(r.workers), cy: Y(r.speedup), r: 4.5, fill: COLORS[impl] }, svg));
    const last = d[d.length - 1];
    txt(svg, X(last.workers) - 8, Y(last.speedup) + 16, NAMES[impl], { "text-anchor": "end", fill: COLORS[impl] }).style.fill = COLORS[impl];
  }
  $("#benchTable tbody").innerHTML = `<tr><th>Tool</th><th>Workers</th><th>Median time</th><th>Speedup</th><th>Efficiency</th></tr>` +
    rows.map(r => `<tr><td><span class="impl-dot" style="background:${COLORS[r.impl] || "#888"}"></span>${NAMES[r.impl] || r.impl}</td><td>${r.workers}</td><td>${r.seconds}s</td><td>${r.speedup}×</td><td>${Math.round(100 * r.efficiency)}%</td></tr>`).join("");
}

async function loadHistory() {
  const rows = (await api("/api/history")).reverse();
  $("#histTable tbody").innerHTML = `<tr><th>When</th><th>Tool</th><th>Workers</th><th>Reviews</th><th>Time</th><th>pos / neg / neu</th><th>Containers</th></tr>` +
    (rows.length ? rows.map(r => `<tr><td class="mono">${new Date(r.ts * 1000).toLocaleTimeString()}</td>
      <td><span class="impl-dot" style="background:${COLORS[r.impl]}"></span>${NAMES[r.impl]}</td><td>${r.workers}</td><td>${fmt(r.n)}</td>
      <td>${r.seconds}s</td><td>${fmt(r.pos)} / ${fmt(r.neg)} / ${fmt(r.neu)}</td><td class="mono">${(r.nodes || []).join(", ")}</td></tr>`).join("")
      : `<tr><td colspan="7" class="muted">No runs yet.</td></tr>`);
}

/* ------------------------------------------------------------------ controls */
function selectImpl(impl) {
  ui.impl = impl;
  $$("#implSeg button").forEach(b => b.classList.toggle("on", b.dataset.impl === impl));
  $("#implHint").textContent = HINTS[impl];
  $("#workerSeg").style.opacity = impl === "serial" ? .4 : 1;
  setAccent(impl);
  if (!ui.busy && !(run && stage && stage.dState.textContent === "running…")) {
    run = null;
    $("#stageTool").textContent = NAMES[impl];
    $("#stageCmd").textContent = "ready";
    const w = impl === "serial" ? 1 : ui.workers;
    buildStage(ui.nodes.slice(0, w), impl);
  }
}

function wire() {
  $$(".tab").forEach(t => t.onclick = () => {
    $$(".tab").forEach(x => x.classList.toggle("active", x === t));
    for (const id of ["live", "compare", "bench", "try", "history"]) $("#tab-" + id).hidden = id !== t.dataset.tab;
    if (t.dataset.tab === "compare") $("#cmpBadge").hidden = true;
  });
  $$("#implSeg button").forEach(b => b.onclick = () => selectImpl(b.dataset.impl));
  $$("#workerSeg button").forEach(b => b.onclick = () => {
    ui.workers = +b.dataset.w;
    $$("#workerSeg button").forEach(x => x.classList.toggle("on", x === b));
    selectImpl(ui.impl);
  });
  $$("#logSeg button").forEach(b => b.onclick = () => {
    $$("#logSeg button").forEach(x => x.classList.toggle("on", x === b));
    $("#traffic").hidden = b.dataset.log !== "traffic"; $("#console").hidden = b.dataset.log !== "console";
  });
  $("#runBtn").onclick = async () => {
    try { await api("/api/run", { impl: ui.impl, workers: ui.workers, dataset: $("#dataset").value }); }
    catch (e) { alertErr(e); }
  };
  $("#cmpBtn").onclick = async () => {
    try { await api("/api/compare", { workers: ui.workers, dataset: $("#dataset").value }); }
    catch (e) { alertErr(e); }
  };
  $("#genBtn").onclick = async () => {
    const b = $("#genBtn"); b.disabled = true; b.textContent = "…";
    try { const r = await api("/api/datasets/generate", { n: +$("#genN").value }); await loadDatasets(r.path); }
    catch (e) { alertErr(e); }
    b.disabled = ui.busy; b.textContent = "Generate";
  };
  $("#benchBtn").onclick = async () => {
    $("#benchLog").innerHTML = "";
    try { await api("/api/benchmarks/run", { dataset: $("#benchData").value, runs: +$("#benchRuns").value, workers: [1, 2, 4] }); }
    catch (e) { alertErr(e); }
  };
  $("#tryBtn").onclick = async () => {
    try {
      const r = await api("/api/analyze", { text: $("#tryText").value });
      $("#needle").style.left = `${(r.compound + 1) * 50}%`;
      const name = { pos: "positive", neg: "negative", neu: "neutral" }[r.label];
      $("#tryOut").innerHTML = `<div><div class="muted">label</div><div class="big ${r.label}">${name}</div></div>
        <div><div class="muted">compound</div><div class="big">${r.compound.toFixed(3)}</div></div>
        <div><div class="muted">pos / neu / neg share</div><div class="big" style="font-size:18px;padding-top:6px">${r.pos} / ${r.neu} / ${r.neg}</div></div>`;
    } catch (e) { alertErr(e); }
  };
}
function alertErr(e) { log("bad", "error", e.message, "✗"); }

(async function init() {
  wire();
  const s = await api("/api/state");
  ui.nodes = s.nodes; ui.cluster = s.cluster;
  selectImpl("mpi");
  setBusy(s.busy, s.what);
  await loadDatasets();
  loadHealth(); setInterval(loadHealth, 10000);
  loadHistory();
  drawBench(await api("/api/benchmarks"));
  connect();
})();
