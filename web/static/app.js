// ClusterView UI (plain JS, no build step).
//
// 1. GET /api/state renders the page.
// 2. An EventSource on /api/stream sends "changed" when the cluster changes;
//    we then re-fetch /api/state.
// 3. Clicking a node or pod opens a side drawer (pods, conditions, logs, events).
"use strict";

const $ = (id) => document.getElementById(id);
let views = [], viewName = null, data = null;
let drawer = null; // {node: name} ("" = unscheduled) or {ns, pod: name, from: nodeName}
let tab = null, logAbort = null, loading = false, reloadAgain = false;

// h("div", {class: "x"}, child, ...) builds DOM safely (text is never parsed as HTML).
function h(tag, attrs, ...children) {
  const el = document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
    else if (k === "style") el.style.cssText = v;
    else if (v !== false && v != null) el.setAttribute(k, v === true ? "" : v);
  }
  el.append(...children.flat().filter((c) => c != null).map((c) => (c instanceof Node ? c : String(c))));
  return el;
}

async function getJSON(url) {
  const res = await fetch(url);
  const body = await res.json().catch(() => ({}));
  if (!res.ok) throw new Error(body.error || res.statusText);
  return body;
}

// ---------- formatting ----------
const cpu = (m) => (m >= 1000 ? `${+(m / 1000).toFixed(2)} cores` : `${m}m`);
const mem = (b) => (b >= 2 ** 30 ? `${(b / 2 ** 30).toFixed(1)} GiB` : `${Math.round(b / 2 ** 20)} MiB`);
const pct = (a, b) => (b ? Math.round((a / b) * 100) : 0);
function age(ts) {
  const s = (Date.now() - new Date(ts)) / 1000;
  if (s < 60) return `${Math.max(0, Math.floor(s))}s`;
  if (s < 3600) return `${Math.floor(s / 60)}m`;
  if (s < 86400) return `${Math.floor(s / 3600)}h`;
  return `${Math.floor(s / 86400)}d`;
}

// Color class for a pod: the kubectl-style status wins over the raw phase.
function color(p) {
  if (p.status === "Terminating") return "terminating";
  if (/Err|BackOff|OOM|Failed|Evicted/.test(p.status) || p.phase === "Failed") return "error";
  return { Running: "running", Pending: "pending", Succeeded: "succeeded" }[p.phase] || "unknown";
}
const chip = (p) => h("span", { class: "chip" }, h("i", { class: color(p) }), p.status);

// ---------- loading ----------
async function refresh() {
  if (loading) return void (reloadAgain = true); // coalesce bursts
  loading = true;
  try {
    [views, data] = await Promise.all([
      getJSON("/api/views"),
      getJSON("/api/state" + (viewName ? `?view=${encodeURIComponent(viewName)}` : "")),
    ]);
    viewName = data.view ? data.view.name : null;
    $("error").hidden = true;
    render();
  } catch (e) {
    if (viewName) viewName = null; // selected view was probably deleted
    $("error").textContent = `Failed to load cluster state: ${e.message}`;
    $("error").hidden = false;
  } finally {
    loading = false;
    if (reloadAgain) { reloadAgain = false; refresh(); }
  }
}

function connectLive() {
  const live = $("live");
  const es = new EventSource("/api/stream");
  es.addEventListener("hello", () => { live.className = "live on"; live.textContent = "● Live"; refresh(); });
  es.addEventListener("changed", refresh);
  es.onerror = () => { live.className = "live"; live.textContent = "● Reconnecting"; };
}

// ---------- main page ----------
function render() {
  $("view").replaceChildren(...(views.length
    ? views.map((v) => h("option", { value: v.name, selected: v.name === viewName }, v.name))
    : [h("option", {}, "(no ClusterView: all namespaces)")]));
  const v = data.view;
  $("scope").textContent = v ? `${v.namespaces.length ? v.namespaces.join(", ") : "all namespaces"} · refresh ${v.refreshInterval}` : "";

  renderSummary();
  renderNodes();
  renderStatus();
  // Live-refresh the static tabs only: don't restart log streams or re-query events every second.
  if (drawer && ["pods", "details", "overview"].includes(tab)) renderDrawer();
}

function tile(label, value, sub) {
  return h("div", { class: "tile" }, h("div", { class: "label" }, label), h("div", { class: "value" }, value), h("div", { class: "sub" }, sub));
}

function renderSummary() {
  const s = data.summary;
  const phases = Object.entries(s.podPhases);
  $("summary").replaceChildren(
    tile("Nodes ready", `${s.readyNodes} / ${s.nodes}`, s.notReadyNodes ? `${s.notReadyNodes} not ready` : "all healthy"),
    tile("Pods", s.pods, phases.map(([k, n]) => `${k} ${n}`).join(" · ")),
    tile("Restarts", s.restarts, `${s.unscheduled} unscheduled pod(s)`),
    tile("CPU requested", `${pct(s.requested.cpuMilli, s.allocatable.cpuMilli)}%`, `${cpu(s.requested.cpuMilli)} of ${cpu(s.allocatable.cpuMilli)} allocatable`),
    tile("Memory requested", `${pct(s.requested.memoryBytes, s.allocatable.memoryBytes)}%`, `${mem(s.requested.memoryBytes)} of ${mem(s.allocatable.memoryBytes)} allocatable`),
  );
}

function bar(label, used, total, fmt) {
  const p = pct(used, total);
  return h("div", { class: "bar" },
    h("span", {}, label),
    h("div", { class: "track" }, h("div", { class: p > 85 ? "fill hot" : "fill", style: `width:${Math.min(p, 100)}%` })),
    h("span", { class: "muted" }, `${fmt(used)} / ${fmt(total)}`));
}

const dots = (pods) => h("div", { class: "dots" },
  pods.map((p) => h("span", { class: `dot ${color(p)}`, title: `${p.namespace}/${p.name}: ${p.status}` })));

function renderNodes() {
  const cards = data.nodes.map((n) =>
    h("button", { class: `card ${n.ready ? "" : "bad"} ${drawer && drawer.node === n.name ? "selected" : ""}`, onclick: () => openNode(n.name) },
      h("div", { class: "card-head" },
        h("b", { class: "mono" }, n.name),
        n.unschedulable ? h("span", { class: "badge warn" }, "Cordoned") : null,
        h("span", { class: `badge ${n.ready ? "ok" : "err"}` }, n.ready ? "Ready" : "NotReady")),
      h("div", { class: "muted small" }, `${n.internalIP} · ${n.kubeletVersion} · ${n.pods.length} pods in view`),
      bar("CPU", n.requested.cpuMilli, n.allocatable.cpuMilli, cpu),
      bar("Mem", n.requested.memoryBytes, n.allocatable.memoryBytes, mem),
      bar("Pods", n.requested.pods, n.allocatable.pods, String),
      dots(n.pods)));
  if (data.unscheduled.length) {
    cards.push(h("button", { class: "card bad", onclick: () => openNode("") },
      h("div", { class: "card-head" }, h("b", {}, "Unscheduled"), h("span", { class: "badge warn" }, `${data.unscheduled.length} pending`)),
      h("div", { class: "muted small" }, "Pods not yet bound to a node"),
      dots(data.unscheduled)));
  }
  $("nodes").replaceChildren(...cards);
}

function renderStatus() {
  const v = data.view;
  if (!v) return $("status").replaceChildren(h("p", { class: "muted" }, "No ClusterView exists yet (kubectl apply -k config/samples)."));
  const st = v.status;
  $("status").replaceChildren(
    h("p", {},
      h("b", { class: "mono" }, `clusterview/${v.name}`),
      ` · ${st.readyNodes}/${st.nodeCount} nodes ready · ${st.podCount} pods · ${st.totalRestarts} restarts`,
      ` · last written ${st.lastUpdated ? age(st.lastUpdated) + " ago" : "never"} (generation ${st.observedGeneration})`),
    table(["Condition", "Status", "Reason", "Message"], (st.conditions || []).map((c) => [c.type, c.status, c.reason, c.message])),
    h("p", { class: "muted small" }, "Written by the reconciler at most once per refresh interval, so it can lag the live view above."));
}

function table(headers, rows, onRowClick) {
  if (!rows.length) return h("p", { class: "muted" }, "Nothing to show.");
  return h("table", {},
    h("thead", {}, h("tr", {}, headers.map((t) => h("th", {}, t)))),
    h("tbody", {}, rows.map((cells, i) =>
      h("tr", onRowClick ? { class: "clickable", onclick: () => onRowClick(i) } : {}, cells.map((c) => h("td", {}, c))))));
}

// ---------- drawer ----------
function openNode(name) { stopLogs(); drawer = { node: name }; tab = "pods"; renderDrawer(); renderNodes(); }
function openPod(p, from) { stopLogs(); drawer = { ns: p.namespace, pod: p.name, from }; tab = "overview"; renderDrawer(); }
function closeDrawer() { stopLogs(); drawer = null; renderDrawer(); renderNodes(); }
function stopLogs() { if (logAbort) logAbort.abort(); logAbort = null; }

function renderDrawer() {
  $("drawer").classList.toggle("open", !!drawer);
  if (!drawer) return;
  const body = $("drawer-body");
  const tabs = (list) => $("tabs").replaceChildren(...list.map((t) =>
    h("button", { class: t === tab ? "active" : "", onclick: () => { stopLogs(); tab = t; renderDrawer(); } }, t)));

  if ("node" in drawer) {
    const n = drawer.node ? data.nodes.find((x) => x.name === drawer.node) : { name: "", pods: data.unscheduled };
    $("drawer-title").textContent = drawer.node ? `Node ${drawer.node}` : "Unscheduled pods";
    if (!n) return body.replaceChildren(h("p", {}, "This node no longer exists."));
    tabs(drawer.node ? ["pods", "details", "events"] : ["pods"]);
    if (tab === "pods") {
      body.replaceChildren(table(["Namespace", "Pod", "Status", "Ready", "Restarts", "Age"],
        n.pods.map((p) => [p.namespace, h("span", { class: "mono" }, p.name), chip(p), p.ready, p.restarts, age(p.createdAt)]),
        (i) => openPod(n.pods[i], drawer.node)));
    } else if (tab === "details") {
      body.replaceChildren(
        h("h4", {}, "Resources"),
        table(["", "Capacity", "Allocatable", "Requested"], [
          ["CPU", cpu(n.capacity.cpuMilli), cpu(n.allocatable.cpuMilli), cpu(n.requested.cpuMilli)],
          ["Memory", mem(n.capacity.memoryBytes), mem(n.allocatable.memoryBytes), mem(n.requested.memoryBytes)],
          ["Pods", n.capacity.pods, n.allocatable.pods, n.requested.pods]]),
        h("p", { class: "muted small" }, "Allocatable = capacity minus system reservations. Requested counts every running pod on the node, in all namespaces."),
        h("h4", {}, "Conditions"),
        table(["Type", "Status", "Reason", "Message", "Since"], n.conditions.map((c) => [c.type, c.status, c.reason, c.message, age(c.since)])));
    } else {
      showEvents(body, `/api/nodes/${encodeURIComponent(n.name)}/events`);
    }
  } else {
    const p = [...data.unscheduled, ...data.nodes.flatMap((n) => n.pods)]
      .find((x) => x.namespace === drawer.ns && x.name === drawer.pod);
    $("drawer-title").textContent = `Pod ${drawer.ns}/${drawer.pod}`;
    if (!p) return body.replaceChildren(h("p", {}, "This pod no longer exists (or is outside the selected view)."));
    const base = `/api/namespaces/${encodeURIComponent(p.namespace)}/pods/${encodeURIComponent(p.name)}`;
    tabs(["overview", "logs", "events"]);
    if (tab === "overview") {
      body.replaceChildren(
        h("p", {}, drawer.from ? h("a", { href: "#", onclick: (e) => { e.preventDefault(); openNode(drawer.from); } }, `← back to ${drawer.from}`) : null),
        table(["Field", "Value"], [
          ["Status", chip(p)], ["Phase", p.phase], ["Node", p.nodeName || "unscheduled"],
          ["Ready", p.ready], ["Restarts", p.restarts], ["Containers", p.containers.join(", ")], ["Age", age(p.createdAt)]]));
    } else if (tab === "logs") {
      showLogs(body, base, p);
    } else {
      showEvents(body, `${base}/events`);
    }
  }
}

async function showEvents(body, url) {
  try {
    const events = await getJSON(url);
    body.replaceChildren(table(["Type", "Reason", "Message", "Count", "Last seen"],
      events.map((e) => [e.type, e.reason, e.message, e.count, age(e.lastSeen)])),
      h("p", { class: "muted small" }, "Kubernetes keeps events for about an hour."));
  } catch (e) {
    body.replaceChildren(h("p", { class: "error" }, `Failed to load events: ${e.message}`));
  }
}

function showLogs(body, base, pod) {
  const container = h("select", {}, pod.containers.map((c) => h("option", {}, c)));
  const previous = h("input", { type: "checkbox" });
  const pre = h("pre", { class: "logs" });
  container.onchange = previous.onchange = start;
  body.replaceChildren(
    h("div", { class: "toolbar" }, "Container ", container, h("label", {}, previous, " previous (crashed) container"), h("button", { onclick: start }, "Reload")),
    pre);

  async function start() {
    stopLogs();
    logAbort = new AbortController();
    pre.textContent = "";
    const q = new URLSearchParams({ container: container.value, tailLines: 500 });
    q.set(previous.checked ? "previous" : "follow", "true");
    try {
      const res = await fetch(`${base}/logs?${q}`, { signal: logAbort.signal });
      if (!res.ok) return void (pre.textContent = `Unable to fetch logs: ${(await res.json().catch(() => ({}))).error || res.statusText}`);
      const reader = res.body.getReader(), decoder = new TextDecoder();
      for (;;) {
        const { value, done } = await reader.read();
        if (done) break;
        const atBottom = pre.scrollHeight - pre.scrollTop - pre.clientHeight < 40;
        pre.textContent += decoder.decode(value, { stream: true });
        if (atBottom) pre.scrollTop = pre.scrollHeight;
      }
      if (!pre.textContent) pre.textContent = "(no output)";
    } catch (e) {
      if (e.name !== "AbortError") pre.textContent += `\n[stream error: ${e.message}]`;
    }
  }
  start();
}

// ---------- wiring ----------
$("view").onchange = (e) => { viewName = e.target.value; closeDrawer(); refresh(); };
$("close").onclick = closeDrawer;
document.onkeydown = (e) => { if (e.key === "Escape") closeDrawer(); };
setInterval(() => { if (!$("live").classList.contains("on")) refresh(); }, 10000); // fallback if SSE is blocked
refresh();
connectLive();
