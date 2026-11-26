// ClusterView UI. Plain JS, no build step.
//
// Data flow: GET /api/state renders everything. An EventSource on
// /api/stream says "changed" whenever an informer sees a Node/Pod/ClusterView
// change; we then re-fetch /api/state (coalescing bursts). The drawer shows
// node or pod details; logs stream via a fetch() body reader.
(() => {
  "use strict";

  const UNSCHEDULED = "__unscheduled__";
  const MAX_DOTS = 140;
  const MAX_LOG_CHARS = 1_500_000;

  const state = {
    views: [],
    view: null,      // selected ClusterView name
    data: null,      // last /api/state response
    search: "",
    drawer: null,    // {kind:'node', name, tab} | {kind:'pod', ns, name, tab, fromNode}
    logAbort: null,
    eventsFetchedAt: 0,
    refreshing: false,
    refreshQueued: false,
    live: false,
  };

  // ---------- helpers ----------

  /** Build a DOM element. Children may be strings, nodes, arrays or null. */
  function h(tag, props, ...children) {
    const el = document.createElement(tag);
    for (const [k, v] of Object.entries(props || {})) {
      if (v == null || v === false) continue;
      if (k === "class") el.className = v;
      else if (k === "style" && typeof v === "object") Object.assign(el.style, v);
      else if (k.startsWith("on")) el.addEventListener(k.slice(2), v);
      else if (k === "value") el.value = v;
      else el.setAttribute(k, v === true ? "" : v);
    }
    const add = (c) => {
      if (c == null || c === false) return;
      if (Array.isArray(c)) c.forEach(add);
      else el.append(c instanceof Node ? c : document.createTextNode(String(c)));
    };
    children.forEach(add);
    return el;
  }
  const $ = (id) => document.getElementById(id);

  async function api(path, opts) {
    const res = await fetch(path, opts);
    if (!res.ok) {
      let msg = `${res.status} ${res.statusText}`;
      try { msg = (await res.json()).error || msg; } catch (_) { /* not JSON */ }
      const err = new Error(msg);
      err.status = res.status;
      throw err;
    }
    return res.json();
  }

  function fmtCPU(m) {
    if (m >= 1000) return `${(m / 1000).toFixed(m % 1000 === 0 ? 0 : 2)}`;
    return `${m}m`;
  }
  function fmtCPUFull(m) { return m >= 1000 ? `${fmtCPU(m)} cores` : `${m}m`; }
  function fmtMem(b) {
    const u = ["B", "KiB", "MiB", "GiB", "TiB"];
    let i = 0;
    while (b >= 1024 && i < u.length - 1) { b /= 1024; i++; }
    return `${b.toFixed(b >= 10 || i === 0 ? 0 : 1)} ${u[i]}`;
  }
  function age(ts) {
    if (!ts) return "";
    const s = Math.max(0, (Date.now() - new Date(ts).getTime()) / 1000);
    if (s < 60) return `${Math.floor(s)}s`;
    if (s < 3600) return `${Math.floor(s / 60)}m`;
    if (s < 86400) return `${Math.floor(s / 3600)}h${Math.floor((s % 3600) / 60) ? Math.floor((s % 3600) / 60) + "m" : ""}`;
    return `${Math.floor(s / 86400)}d${Math.floor((s % 86400) / 3600) ? Math.floor((s % 86400) / 3600) + "h" : ""}`;
  }
  function pct(a, b) { return b > 0 ? Math.round((a / b) * 100) : 0; }

  const PHASES = ["Running", "Pending", "Succeeded", "Failed", "Unknown"];
  const LEGEND = [
    ["running", "Running"], ["pending", "Pending"], ["error", "Failing / CrashLoop"],
    ["terminating", "Terminating"], ["succeeded", "Succeeded"], ["unknown", "Unknown"],
  ];

  /** Visual class for a pod: the display status wins over the raw phase. */
  function statusClass(p) {
    const s = p.status || "";
    if (s === "Terminating") return "terminating";
    if (/Err|BackOff|CrashLoop|OOM|Failed|Error|Evicted|Invalid/i.test(s)) return "error";
    switch (p.phase) {
      case "Running": return p.readyContainers < p.totalContainers ? "pending" : "running";
      case "Pending": return "pending";
      case "Succeeded": return "succeeded";
      case "Failed": return "error";
      default: return "unknown";
    }
  }
  const phaseClass = (ph) => ({ Running: "running", Pending: "pending", Succeeded: "succeeded", Failed: "failed" }[ph] || "unknown");

  function chip(p) {
    return h("span", { class: "chip" }, h("i", { class: `s-${statusClass(p)}` }), p.status);
  }

  function matchesSearch(p) {
    if (!state.search) return true;
    const q = state.search.toLowerCase();
    return p.name.toLowerCase().includes(q) || p.namespace.toLowerCase().includes(q);
  }

  function findNode(name) {
    if (!state.data) return null;
    if (name === UNSCHEDULED) {
      return { name: UNSCHEDULED, pods: state.data.unscheduled, unscheduled: true };
    }
    return state.data.nodes.find((n) => n.name === name) || null;
  }
  function findPod(ns, name) {
    if (!state.data) return null;
    for (const n of state.data.nodes) {
      const p = n.pods.find((x) => x.namespace === ns && x.name === name);
      if (p) return p;
    }
    return state.data.unscheduled.find((x) => x.namespace === ns && x.name === name) || null;
  }

  // ---------- URL state ----------

  function readHash() {
    const p = new URLSearchParams(location.hash.slice(1));
    state.view = p.get("view") || null;
    if (p.get("pod")) {
      const [ns, ...rest] = p.get("pod").split("/");
      state.drawer = { kind: "pod", ns, name: rest.join("/"), tab: p.get("tab") || "overview", fromNode: p.get("node") };
    } else if (p.get("node")) {
      state.drawer = { kind: "node", name: p.get("node"), tab: p.get("tab") || "pods" };
    } else {
      state.drawer = null;
    }
  }
  function writeHash() {
    const p = new URLSearchParams();
    if (state.view) p.set("view", state.view);
    const d = state.drawer;
    if (d && d.kind === "node") { p.set("node", d.name); p.set("tab", d.tab); }
    if (d && d.kind === "pod") {
      if (d.fromNode) p.set("node", d.fromNode);
      p.set("pod", `${d.ns}/${d.name}`); p.set("tab", d.tab);
    }
    const next = "#" + p.toString();
    if (location.hash !== next) history.replaceState(null, "", next);
  }

  // ---------- data loading ----------

  async function refresh() {
    if (state.refreshing) { state.refreshQueued = true; return; }
    state.refreshing = true;
    try {
      const [views, data] = await Promise.all([
        api("/api/views"),
        api("/api/state" + (state.view ? `?view=${encodeURIComponent(state.view)}` : "")),
      ]);
      state.views = views;
      state.data = data;
      if (!state.view && data.view) state.view = data.view.name;
      showError(null);
      render();
    } catch (e) {
      if (e.status === 404 && state.view) {
        // Selected view was deleted: fall back to the default.
        state.view = null;
        state.refreshing = false;
        return refresh();
      }
      showError(`Failed to load cluster state: ${e.message}`);
    } finally {
      state.refreshing = false;
      if (state.refreshQueued) { state.refreshQueued = false; refresh(); }
    }
  }

  function showError(msg) {
    const el = $("error");
    el.textContent = msg || "";
    el.classList.toggle("hidden", !msg);
  }

  // ---------- live updates ----------

  function connectStream() {
    const es = new EventSource("/api/stream");
    es.addEventListener("hello", () => setLive(true));
    es.addEventListener("changed", () => { setLive(true); refresh(); });
    es.onerror = () => setLive(false); // EventSource reconnects on its own
  }
  function setLive(on) {
    if (state.live === on) return;
    state.live = on;
    const el = $("live");
    el.classList.toggle("on", on);
    el.classList.toggle("off", !on);
    el.querySelector("span").textContent = on ? "Live" : "Reconnecting";
    if (on) refresh(); // catch up on anything missed while disconnected
  }
  // Safety net if SSE is blocked by a proxy: poll while not live.
  setInterval(() => { if (!state.live) refresh(); }, 10000);
  // Keep relative ages fresh without re-fetching.
  setInterval(() => { if (state.data) renderNodes(); }, 30000);

  // ---------- rendering: main page ----------

  function render() {
    renderViewPicker();
    renderSummary();
    renderNodes();
    renderCRDStatus();
    renderDrawer(false);
    writeHash();
  }

  function renderViewPicker() {
    const sel = $("view-select");
    sel.replaceChildren(
      ...(state.views.length
        ? state.views.map((v) => h("option", { value: v.name, selected: v.name === state.view }, v.name))
        : [h("option", { value: "" }, "(no ClusterView – showing all)")])
    );
    sel.disabled = state.views.length === 0;
    const v = state.data && state.data.view;
    $("view-scope").textContent = v
      ? (v.namespaces.length ? `namespaces: ${v.namespaces.join(", ")}` : "all namespaces") + ` · refresh ${v.refreshInterval}`
      : "";
  }

  function tile(label, value, sub, extra, cls) {
    return h("div", { class: "tile " + (cls || "") },
      h("div", { class: "label" }, label),
      h("div", { class: "value" }, value),
      extra || null,
      sub ? h("div", { class: "sub" }, sub) : null);
  }

  function renderSummary() {
    const s = state.data.summary;
    const total = s.pods || 0;
    const bar = h("div", { class: "phasebar" },
      PHASES.filter((p) => s.podPhases[p]).map((p) =>
        h("span", { class: `s-${phaseClass(p)}`, style: { width: `${(s.podPhases[p] / total) * 100}%` }, title: `${p}: ${s.podPhases[p]}` })));
    const legend = h("div", { class: "phase-legend" },
      PHASES.filter((p) => s.podPhases[p]).map((p) =>
        h("span", null, h("span", { class: `swatch s-${phaseClass(p)}` }), `${p} ${s.podPhases[p]}`)));

    $("summary").replaceChildren(
      tile("Nodes ready", [String(s.readyNodes), h("small", null, ` / ${s.nodes}`)],
        s.notReadyNodes ? `${s.notReadyNodes} not ready` : "all nodes healthy"),
      tile("Pods", String(total), s.unscheduled ? `${s.unscheduled} unscheduled` : "all scheduled", null),
      tile("Pod phases", "", null, [bar, legend], "wide"),
      tile("Container restarts", String(s.restarts), "sum across observed pods"),
      tile("CPU requested", [`${pct(s.requested.cpuMilli, s.allocatable.cpuMilli)}%`],
        `${fmtCPUFull(s.requested.cpuMilli)} of ${fmtCPUFull(s.allocatable.cpuMilli)} allocatable (capacity ${fmtCPUFull(s.capacity.cpuMilli)})`),
      tile("Memory requested", [`${pct(s.requested.memoryBytes, s.allocatable.memoryBytes)}%`],
        `${fmtMem(s.requested.memoryBytes)} of ${fmtMem(s.allocatable.memoryBytes)} allocatable (capacity ${fmtMem(s.capacity.memoryBytes)})`),
    );

    $("legend").replaceChildren(...LEGEND.map(([c, l]) => h("span", null, h("span", { class: `swatch s-${c}` }), l)));
  }

  function meter(name, used, alloc, cap, fmt) {
    const p = pct(used, alloc);
    return h("div", { class: "meter", title: `requested ${fmt(used)} · allocatable ${fmt(alloc)} · capacity ${fmt(cap)}` },
      h("span", { class: "name" }, name),
      h("div", { class: "track" }, h("div", { class: "fill" + (p > 100 ? " over" : p > 80 ? " hot" : ""), style: { width: `${Math.min(p, 100)}%` } })),
      h("span", { class: "num" }, `${fmt(used)} / ${fmt(alloc)}`));
  }

  function podDots(pods) {
    const shown = pods.slice(0, MAX_DOTS);
    return h("div", { class: "dots" },
      shown.map((p) => h("span", {
        class: `dot s-${statusClass(p)}` + (matchesSearch(p) ? "" : " dim"),
        title: `${p.namespace}/${p.name} · ${p.status} · restarts ${p.restarts}`,
      })),
      pods.length > MAX_DOTS ? h("span", { class: "more" }, `+${pods.length - MAX_DOTS}`) : null);
  }

  function renderNodes() {
    const d = state.data;
    const cards = d.nodes.map((n) => {
      const sel = state.drawer && (state.drawer.name === n.name || state.drawer.fromNode === n.name);
      return h("button", {
        class: "node" + (n.ready ? "" : " notready") + (sel ? " selected" : ""),
        onclick: () => openNode(n.name),
        "aria-label": `Node ${n.name}`,
      },
        h("div", { class: "node-head" },
          h("span", { class: "node-name" }, n.name),
          n.unschedulable ? h("span", { class: "badge warn" }, "Cordoned") : null,
          h("span", { class: "badge " + (n.ready ? "ok" : "bad") }, n.ready ? "Ready" : "NotReady")),
        h("div", { class: "node-meta" },
          [n.roles.length ? n.roles.join(",") : "worker", n.internalIP, n.kubeletVersion, `age ${age(n.createdAt)}`].filter(Boolean).join(" · ")),
        meter("CPU", n.requested.cpuMilli, n.allocatable.cpuMilli, n.capacity.cpuMilli, fmtCPU),
        meter("Mem", n.requested.memoryBytes, n.allocatable.memoryBytes, n.capacity.memoryBytes, fmtMem),
        meter("Pods", n.requested.pods, n.allocatable.pods, n.capacity.pods, String),
        h("div", { class: "node-meta" }, `${n.pods.length} pod${n.pods.length === 1 ? "" : "s"} in view`),
        podDots(n.pods));
    });
    if (d.unscheduled.length) {
      cards.push(h("button", { class: "node notready", onclick: () => openNode(UNSCHEDULED) },
        h("div", { class: "node-head" },
          h("span", { class: "node-name" }, "Unscheduled"),
          h("span", { class: "badge warn" }, `${d.unscheduled.length} pending`)),
        h("div", { class: "node-meta" }, "Pods not yet bound to a node"),
        podDots(d.unscheduled)));
    }
    if (!cards.length) cards.push(h("div", { class: "empty" }, "No nodes observed."));
    $("nodes").replaceChildren(...cards);
  }

  function renderCRDStatus() {
    const v = state.data.view;
    const el = $("crd-status");
    if (!v) {
      el.replaceChildren(h("div", { class: "empty" }, "No ClusterView exists. Create one (see config/samples) to have the operator publish a summary in its status."));
      return;
    }
    const st = v.status || {};
    el.replaceChildren(
      h("dl", { class: "kv" },
        h("dt", null, "Resource"), h("dd", { class: "mono" }, `clusterview/${v.name}`),
        h("dt", null, "Observed generation"), h("dd", null, String(st.observedGeneration ?? "–")),
        h("dt", null, "Last updated"), h("dd", null, st.lastUpdated ? `${new Date(st.lastUpdated).toLocaleString()} (${age(st.lastUpdated)} ago)` : "never"),
        h("dt", null, "Counts"), h("dd", null, `${st.readyNodes ?? 0}/${st.nodeCount ?? 0} nodes ready · ${st.podCount ?? 0} pods · ${st.unscheduledPods ?? 0} unscheduled · ${st.totalRestarts ?? 0} restarts`),
        h("dt", null, "Pod phases"), h("dd", null, Object.entries(st.podPhases || {}).map(([k, n]) => `${k}=${n}`).join("  ") || "–")),
      h("table", null,
        h("thead", null, h("tr", null, ["Condition", "Status", "Reason", "Message", "Since"].map((t) => h("th", null, t)))),
        h("tbody", null, (st.conditions || []).map((c) => h("tr", null,
          h("td", null, c.type), h("td", null, c.status), h("td", null, c.reason), h("td", null, c.message), h("td", null, age(c.lastTransitionTime)))))),
      h("p", { class: "muted small" }, "The status is rate-limited to one write per refresh interval, so it may lag the live view above by up to that interval."),
    );
  }

  // ---------- drawer ----------

  function openNode(name) {
    stopLogs();
    state.drawer = { kind: "node", name, tab: "pods" };
    renderDrawer(true);
    renderNodes();
    writeHash();
  }
  function openPod(ns, name, fromNode) {
    stopLogs();
    state.drawer = { kind: "pod", ns, name, tab: "overview", fromNode };
    renderDrawer(true);
    writeHash();
  }
  function closeDrawer() {
    stopLogs();
    state.drawer = null;
    renderDrawer(true);
    renderNodes();
    writeHash();
  }
  function setTab(tab) {
    if (state.drawer.tab === tab) return;
    stopLogs();
    state.drawer.tab = tab;
    renderDrawer(true);
    writeHash();
  }

  /**
   * Render the drawer. `full` re-renders everything (navigation); otherwise
   * this is a live-data refresh and the logs tab is left untouched so the
   * stream is not interrupted.
   */
  function renderDrawer(full) {
    const d = state.drawer;
    const drawer = $("drawer");
    const open = !!d && !!state.data;
    drawer.classList.toggle("open", open);
    drawer.setAttribute("aria-hidden", String(!open));
    $("scrim").classList.toggle("hidden", !open);
    if (!open) return;

    if (d.kind === "node") renderNodeDrawer(d, full);
    else renderPodDrawer(d, full);
  }

  function tabs(list, active) {
    $("drawer-tabs").replaceChildren(...list.map(([id, label]) =>
      h("button", { class: id === active ? "active" : "", onclick: () => setTab(id) }, label)));
  }

  function renderNodeDrawer(d, full) {
    const n = findNode(d.name);
    $("drawer-back").classList.add("hidden");
    $("drawer-kind").textContent = d.name === UNSCHEDULED ? "Pending pods" : "Node";
    $("drawer-name").textContent = d.name === UNSCHEDULED ? "Unscheduled" : d.name;
    const body = $("drawer-body");
    if (!n) {
      $("drawer-tabs").replaceChildren();
      body.replaceChildren(h("div", { class: "empty" }, "This node no longer exists."));
      return;
    }
    const tabList = n.unscheduled ? [["pods", `Pods (${n.pods.length})`]]
      : [["pods", `Pods (${n.pods.length})`], ["details", "Details & conditions"], ["resources", "Resources"], ["events", "Events"]];
    if (!tabList.some(([id]) => id === d.tab)) d.tab = "pods";
    tabs(tabList, d.tab);

    switch (d.tab) {
      case "pods": body.replaceChildren(podTable(n.pods, n.unscheduled ? null : n.name)); break;
      case "details": body.replaceChildren(nodeDetails(n)); break;
      case "resources": body.replaceChildren(nodeResources(n)); break;
      case "events": if (full || eventsStale()) loadEvents(body, `/api/nodes/${encodeURIComponent(n.name)}/events`, full); break;
    }
  }

  function podTable(pods, nodeName) {
    const visible = pods.filter(matchesSearch);
    if (!visible.length) return h("div", { class: "empty" }, pods.length ? "No pods match the filter." : "No pods in this view on this node.");
    return h("table", null,
      h("thead", null, h("tr", null,
        h("th", null, "Namespace"), h("th", null, "Pod"), h("th", null, "Status"),
        h("th", { class: "num" }, "Ready"), h("th", { class: "num" }, "Restarts"), h("th", { class: "num" }, "Age"))),
      h("tbody", null, visible.map((p) => h("tr", { class: "clickable", onclick: () => openPod(p.namespace, p.name, nodeName), title: "Show pod details & logs" },
        h("td", null, p.namespace),
        h("td", { class: "wrap mono" }, p.name),
        h("td", null, chip(p)),
        h("td", { class: "num" }, `${p.readyContainers}/${p.totalContainers}`),
        h("td", { class: "num" + (p.restarts > 0 ? " restarts-hot" : "") }, String(p.restarts)),
        h("td", { class: "num" }, age(p.createdAt))))));
  }

  function nodeDetails(n) {
    const labels = Object.entries(n.labels || {}).sort(([a], [b]) => a.localeCompare(b));
    return h("div", null,
      h("dl", { class: "kv" },
        h("dt", null, "Status"), h("dd", null, h("span", { class: "badge " + (n.ready ? "ok" : "bad") }, n.ready ? "Ready" : "NotReady"), n.unschedulable ? [" ", h("span", { class: "badge warn" }, "Cordoned")] : null),
        h("dt", null, "Roles"), h("dd", null, n.roles.join(", ") || "–"),
        h("dt", null, "Internal IP"), h("dd", null, n.internalIP || "–"),
        h("dt", null, "External IP"), h("dd", null, n.externalIP || "–"),
        h("dt", null, "Kubelet"), h("dd", null, n.kubeletVersion),
        h("dt", null, "OS image"), h("dd", null, `${n.osImage} (${n.architecture})`),
        h("dt", null, "Runtime"), h("dd", null, n.containerRuntime),
        h("dt", null, "Created"), h("dd", null, `${new Date(n.createdAt).toLocaleString()} (${age(n.createdAt)} ago)`),
        h("dt", null, "Taints"), h("dd", { class: "mono" }, n.taints.length ? n.taints.join("\n") : "none")),
      h("div", { class: "section-title" }, "Conditions"),
      h("table", null,
        h("thead", null, h("tr", null, ["Type", "Status", "Reason", "Message", "Since"].map((t) => h("th", null, t)))),
        h("tbody", null, n.conditions.map((c) => {
          const bad = c.type === "Ready" ? c.status !== "True" : c.status === "True";
          return h("tr", null,
            h("td", null, c.type),
            h("td", null, h("span", { class: "badge " + (bad ? "bad" : "ok") }, c.status)),
            h("td", null, c.reason), h("td", null, c.message), h("td", { class: "num" }, age(c.lastTransitionTime)));
        }))),
      h("div", { class: "section-title" }, "Labels"),
      h("table", null, h("tbody", null, labels.map(([k, v]) => h("tr", null, h("td", { class: "mono wrap" }, k), h("td", { class: "mono wrap" }, v))))));
  }

  function nodeResources(n) {
    const row = (name, cap, alloc, req, fmt) => h("tr", null,
      h("td", null, name), h("td", { class: "num" }, fmt(cap)), h("td", { class: "num" }, fmt(alloc)),
      h("td", { class: "num" }, fmt(cap - alloc)), h("td", { class: "num" }, fmt(req)), h("td", { class: "num" }, `${pct(req, alloc)}%`));
    return h("div", null,
      h("table", null,
        h("thead", null, h("tr", null, ["Resource", "Capacity", "Allocatable", "Reserved", "Requested", "Req / Alloc"].map((t, i) => h("th", { class: i ? "num" : "" }, t)))),
        h("tbody", null,
          row("CPU", n.capacity.cpuMilli, n.allocatable.cpuMilli, n.requested.cpuMilli, fmtCPUFull),
          row("Memory", n.capacity.memoryBytes, n.allocatable.memoryBytes, n.requested.memoryBytes, fmtMem),
          row("Pods", n.capacity.pods, n.allocatable.pods, n.requested.pods, String))),
      h("p", { class: "muted small" },
        "Capacity is the node's total; allocatable is what the scheduler may hand out after system/kube reservations. ",
        "Requested sums the effective requests of all non-terminal pods on the node across every namespace, regardless of the view's namespace filter."),
      h("div", { class: "section-title" }, "Pods by phase (in view)"),
      h("div", { class: "phase-legend" }, Object.entries(n.podPhases).map(([k, v]) => h("span", null, h("span", { class: `swatch s-${phaseClass(k)}` }), `${k} ${v}`))));
  }

  function renderPodDrawer(d, full) {
    const p = findPod(d.ns, d.name);
    const back = $("drawer-back");
    back.classList.toggle("hidden", !d.fromNode);
    back.onclick = () => openNode(d.fromNode);
    $("drawer-kind").textContent = `Pod · ${d.ns}`;
    $("drawer-name").textContent = d.name;
    tabs([["overview", "Overview"], ["logs", "Logs"], ["events", "Events"]], d.tab);
    const body = $("drawer-body");
    const base = `/api/namespaces/${encodeURIComponent(d.ns)}/pods/${encodeURIComponent(d.name)}`;

    if (!p) {
      if (d.tab !== "logs") body.replaceChildren(h("div", { class: "empty" }, "This pod no longer exists (or is outside the selected view)."));
      return;
    }
    switch (d.tab) {
      case "overview": body.replaceChildren(podOverview(p)); break;
      case "logs": if (full) renderLogs(body, base, p); break;
      case "events": if (full || eventsStale()) loadEvents(body, `${base}/events`, full); break;
    }
  }

  function podOverview(p) {
    return h("dl", { class: "kv" },
      h("dt", null, "Status"), h("dd", null, chip(p), h("span", { class: "muted" }, `  (phase ${p.phase})`)),
      h("dt", null, "Node"), h("dd", null, p.nodeName ? h("a", { href: "#", onclick: (e) => { e.preventDefault(); openNode(p.nodeName); } }, p.nodeName) : "unscheduled"),
      h("dt", null, "Ready"), h("dd", null, `${p.readyContainers}/${p.totalContainers} containers`),
      h("dt", null, "Restarts"), h("dd", { class: p.restarts ? "restarts-hot" : "" }, String(p.restarts)),
      h("dt", null, "Containers"), h("dd", { class: "mono" }, p.containers.join(", ")),
      h("dt", null, "Pod IP"), h("dd", null, p.podIP || "–"),
      h("dt", null, "Owner"), h("dd", null, p.owner || "–"),
      h("dt", null, "Requests"), h("dd", null, `cpu ${fmtCPUFull(p.requests.cpuMilli)} · memory ${fmtMem(p.requests.memoryBytes)}`),
      h("dt", null, "Created"), h("dd", null, `${new Date(p.createdAt).toLocaleString()} (${age(p.createdAt)} ago)`));
  }

  // ---------- events ----------

  function eventsStale() { return Date.now() - state.eventsFetchedAt > 5000; }

  async function loadEvents(body, url, showSpinner) {
    state.eventsFetchedAt = Date.now();
    const token = (loadEvents.token = (loadEvents.token || 0) + 1);
    if (showSpinner) body.replaceChildren(h("div", { class: "empty" }, "Loading events…"));
    try {
      const events = await api(url);
      if (token !== loadEvents.token) return; // superseded by a newer request
      body.replaceChildren(events.length
        ? h("table", null,
            h("thead", null, h("tr", null, ["Type", "Reason", "Message", "Count", "Last seen", "Source"].map((t) => h("th", null, t)))),
            h("tbody", null, events.map((e) => h("tr", { class: e.type === "Warning" ? "ev-warning" : "" },
              h("td", null, e.type), h("td", null, e.reason), h("td", { class: "wrap" }, e.message),
              h("td", { class: "num" }, String(e.count)), h("td", { class: "num" }, age(e.lastSeen)), h("td", { class: "muted small" }, e.source)))))
        : h("div", { class: "empty" }, "No events (Kubernetes keeps events for about an hour by default)."));
    } catch (e) {
      if (token === loadEvents.token) body.replaceChildren(h("div", { class: "banner" }, `Failed to load events: ${e.message}`));
    }
  }

  // ---------- logs ----------

  function stopLogs() {
    if (state.logAbort) { state.logAbort.abort(); state.logAbort = null; }
  }

  function renderLogs(body, base, pod) {
    const opts = { container: pod.containers[0], tail: "500", follow: true, previous: false };
    const pre = h("pre", { class: "logs", "aria-live": "off" });
    const status = h("span", { class: "muted small" });

    const containerSel = h("select", { onchange: (e) => { opts.container = e.target.value; start(); } },
      pod.containers.map((c) => h("option", { value: c }, c)));
    const tailSel = h("select", { onchange: (e) => { opts.tail = e.target.value; start(); } },
      ["100", "500", "2000", "5000"].map((n) => h("option", { value: n, selected: n === opts.tail }, `last ${n}`)));
    const followCb = h("input", { type: "checkbox", checked: true, onchange: (e) => { opts.follow = e.target.checked; start(); } });
    const prevCb = h("input", { type: "checkbox", onchange: (e) => { opts.previous = e.target.checked; start(); } });

    body.replaceChildren(
      h("div", { class: "toolbar" },
        h("label", null, "Container ", containerSel),
        tailSel,
        h("label", null, followCb, "Follow"),
        h("label", { title: "Logs of the previous (crashed) container instance" }, prevCb, "Previous"),
        h("button", { class: "btn", onclick: start }, "Reload"),
        status),
      pre);

    async function start() {
      stopLogs();
      const ctl = new AbortController();
      state.logAbort = ctl;
      pre.textContent = "";
      status.textContent = "loading…";
      const q = new URLSearchParams({ container: opts.container, tailLines: opts.tail });
      if (opts.follow && !opts.previous) q.set("follow", "true");
      if (opts.previous) q.set("previous", "true");
      try {
        const res = await fetch(`${base}/logs?${q}`, { signal: ctl.signal });
        if (!res.ok) {
          let msg = res.statusText;
          try { msg = (await res.json()).error || msg; } catch (_) { /* ignore */ }
          status.textContent = "";
          pre.textContent = `Unable to fetch logs: ${msg}`;
          return;
        }
        status.textContent = q.has("follow") ? "streaming" : "";
        const reader = res.body.getReader();
        const dec = new TextDecoder();
        for (;;) {
          const { value, done } = await reader.read();
          if (done) break;
          const atBottom = pre.scrollHeight - pre.scrollTop - pre.clientHeight < 40;
          pre.textContent += dec.decode(value, { stream: true });
          if (pre.textContent.length > MAX_LOG_CHARS) pre.textContent = pre.textContent.slice(-MAX_LOG_CHARS);
          if (atBottom) pre.scrollTop = pre.scrollHeight;
        }
        if (!pre.textContent) pre.textContent = "(no log output)";
        status.textContent = q.has("follow") ? "stream ended" : "";
      } catch (e) {
        if (e.name !== "AbortError") status.textContent = `error: ${e.message}`;
      }
    }
    start();
  }

  // ---------- wiring ----------

  $("view-select").addEventListener("change", (e) => {
    state.view = e.target.value || null;
    closeDrawer();
    refresh();
  });
  $("search").addEventListener("input", (e) => {
    state.search = e.target.value.trim();
    if (!state.data) return;
    renderNodes();
    if (state.drawer && state.drawer.kind === "node" && state.drawer.tab === "pods") renderDrawer(false);
  });
  $("drawer-close").addEventListener("click", closeDrawer);
  $("scrim").addEventListener("click", closeDrawer);
  document.addEventListener("keydown", (e) => { if (e.key === "Escape" && state.drawer) closeDrawer(); });

  readHash();
  refresh().then(() => renderDrawer(true));
  connectStream();
})();
