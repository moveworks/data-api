"use strict";

const SVG_NS = "http://www.w3.org/2000/svg";
const EMPTY_NOTE = "No data in the synced range.";
const GLOBALS = ["start", "end", "platform", "route", "domain", "assistant"];
const VIEWS = [
  ["overview", "Overview"],
  ["plugins", "Plugins"],
  ["knowledge", "Knowledge"],
  ["escalations", "Escalations"],
  ["feedback", "Feedback"],
  ["adoption", "Adoption"],
  ["surfaces", "Surfaces and channels"],
  ["conversations", "Conversations"],
];
const PARAM_LABELS = {
  plugin: "Plugin", topic: "Topic", outcome: "Outcome", kind: "Escalation", search: "Search", user_id: "User",
};
const C = {
  success: "var(--series-1)", incomplete: "var(--series-3)", failed: "var(--series-2)",
  ticket: "var(--series-1)", live_agent: "var(--series-3)",
  helpful: "var(--series-1)", unhelpful: "var(--series-2)",
  primary: "var(--series-1)", secondary: "var(--series-2)",
};
const OUTCOME_LABEL = { success: "Success", incomplete: "Incomplete", failed: "Failed / no result" };
const OUTCOME_HELP = {
  success: "Success rate: the plugin completed. Search plugins count only when they answered with a cited source.",
  incomplete: "Incomplete: the call started but never finished, because the user didn't confirm or fill in a detail, didn't grant account access, or no result was recorded.",
  failed: "Failed / no result: it errored, found nothing, or a search cited nothing.",
};
const OUTCOME_DEFINITIONS = `${OUTCOME_HELP.success} ${OUTCOME_HELP.incomplete} ${OUTCOME_HELP.failed}`;
const GAP_LABEL = { failed: "Failed / no result", no_resources: "No resources", none_cited: "None cited" };
const ESCALATION_LABEL = { ticket: "Ticket", live_agent: "Live agent", both: "Ticket and live agent" };
const BLUES = ["#cde2fb", "#9ec5f4", "#6da7ec", "#3987e5", "#256abf", "#184f95", "#0d366b"];

const meta = { first: null, last: null, options: {} };
let state = { view: "overview", params: {} };
let renderToken = 0;

const fmtInt = new Intl.NumberFormat();
const num = v => (v === null || v === undefined ? "" : fmtInt.format(v));
const pct = v => (v === null || v === undefined ? "n/a" : `${v}%`);
const shortDay = d => (d ? new Date(`${d.slice(0, 10)}T00:00:00Z`).toLocaleDateString(undefined, { month: "short", day: "numeric", timeZone: "UTC" }) : "");
const stamp = t => (t ? t.slice(0, 16).replace("T", " ") : "");
const human = v => (v ? String(v).replace(/^(INTERACTION|RESOURCE|CONVERSATION)_TYPE_/, "").replace(/_/g, " ").toLowerCase() : "");

/* ---------- DOM helpers ---------- */

function h(tag, attrs = {}, ...children) {
  const svg = ["svg", "g", "line", "rect", "path", "text", "circle"].includes(tag);
  const node = svg ? document.createElementNS(SVG_NS, tag) : document.createElement(tag);
  for (const [k, v] of Object.entries(attrs || {})) {
    if (v === null || v === undefined || v === false) continue;
    if (k === "href") {
      if (typeof v === "string" && (v.startsWith("#") || /^https?:\/\//i.test(v))) node.setAttribute("href", v);
    } else {
      node.setAttribute(k, v === true ? "" : v);
    }
  }
  for (const child of children.flat()) {
    if (child === null || child === undefined || child === false) continue;
    node.appendChild(child instanceof Node ? child : document.createTextNode(String(child)));
  }
  return node;
}

function add(parent, ...nodes) {
  parent.append(...nodes.filter(n => n !== null && n !== undefined && n !== false));
}

function externalLink(url, text) {
  if (!url || !/^https?:\/\//i.test(url)) return text;
  return h("a", { href: url, target: "_blank", rel: "noopener noreferrer" }, text);
}

/* ---------- URL state ---------- */

function parseHash() {
  const raw = location.hash.replace(/^#\/?/, "");
  const [view, qs] = raw.split("?");
  return { view: view || "overview", params: Object.fromEntries(new URLSearchParams(qs || "")) };
}

function href(view, params) {
  const p = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) if (v !== undefined && v !== null && v !== "") p.set(k, v);
  const s = p.toString();
  return `#/${view}${s ? `?${s}` : ""}`;
}

function globalParams() {
  return Object.fromEntries(GLOBALS.filter(k => state.params[k]).map(k => [k, state.params[k]]));
}

function link(view, extra = {}) {
  return href(view, { ...globalParams(), ...extra });
}

function here(changes) {
  return href(state.view, { ...state.params, ...changes });
}

function hasNarrowingFilters() {
  return ["platform", "route", "domain", "assistant", ...Object.keys(PARAM_LABELS)].some(k => state.params[k]);
}

/* ---------- data ---------- */

async function api(name, extra = {}) {
  const p = new URLSearchParams();
  for (const [k, v] of Object.entries({ ...globalParams(), ...extra })) {
    if (v !== undefined && v !== null && v !== "") p.set(k, v);
  }
  try {
    const res = await fetch(`/api/${name}?${p}`);
    const body = await res.json();
    if (!res.ok) return { columns: [], rows: [], note: body.error || EMPTY_NOTE };
    return body;
  } catch {
    return { columns: [], rows: [], note: EMPTY_NOTE };
  }
}

const records = panel => panel.rows.map(r => Object.fromEntries(panel.columns.map((c, i) => [c, r[i]])));
const sum = (rows, key) => rows.reduce((a, r) => a + (Number(r[key]) || 0), 0);

/* ---------- layout pieces ---------- */

function emptyState(note) {
  return h("div", { class: "empty" },
    note || EMPTY_NOTE,
    hasNarrowingFilters() || state.params.start ? h("div", { class: "hint" }, "Widen the date range or clear filters to see more.") : null);
}

function panel(title, sub, opts = {}) {
  const body = h("div", { class: opts.chart ? "chart" : "" });
  const head = h("div", { class: "panel-head" }, h("div", {}, h("h2", {}, title), sub ? h("p", { class: "sub" }, sub) : null), opts.actions || null);
  const el = h("section", { class: `panel${opts.wide ? " wide" : ""}` }, head, body);
  return { el, body };
}

function fill(token, body, promise, render) {
  promise.then(result => {
    if (token !== renderToken) return;
    body.replaceChildren();
    const rows = Array.isArray(result) ? result : records(result);
    if (!rows.length) {
      body.appendChild(emptyState(result.note));
      return;
    }
    render(body, rows, result);
  });
}

function trail(items) {
  const nav = h("nav", { class: "trail", "aria-label": "Drill path" });
  items.forEach(([label, target], i) => {
    if (i) nav.appendChild(h("span", { class: "sep", "aria-hidden": "true" }, "›"));
    nav.appendChild(target ? h("a", { href: target }, label) : h("span", { class: "here" }, label));
  });
  return nav;
}

function chips(keys) {
  const active = keys.filter(k => state.params[k]);
  if (!active.length) return null;
  return h("div", { class: "chips" }, active.map(k =>
    h("span", { class: "chip" }, `${PARAM_LABELS[k] || k}: ${k === "outcome" ? OUTCOME_LABEL[state.params[k]] : k === "kind" ? ESCALATION_LABEL[state.params[k]] : state.params[k]}`,
      h("a", { href: here({ [k]: "" }), "aria-label": `Remove ${PARAM_LABELS[k] || k}` }, "×"))));
}

function toggle(param, choices) {
  return h("div", { class: "toggle", role: "group" }, choices.map(([value, label]) =>
    h("a", { href: here({ [param]: value }), "aria-current": (state.params[param] || "") === value ? "true" : "false" }, label)));
}

function tile(label, value, opts = {}) {
  const tag = opts.href ? "a" : "div";
  return h(tag, { class: "tile", href: opts.href }, h("div", { class: "label" }, label), h("div", { class: "value" }, value),
    opts.delta ? h("div", { class: `delta ${opts.delta.tone || ""}` }, opts.delta.text) : null);
}

function legend(series) {
  return h("div", { class: "legend" }, series.map(s => h("span", { style: `--swatch:${s.color}` }, s.label)));
}

function stackBar(row, series, total) {
  const all = total ?? series.reduce((a, s) => a + (Number(row[s.key]) || 0), 0);
  const bar = h("div", { class: "bar", role: "img", "aria-label": series.map(s => `${s.label} ${row[s.key] || 0}`).join(", ") });
  if (!all) return bar;
  series.forEach(s => {
    const v = Number(row[s.key]) || 0;
    if (v) bar.appendChild(h("span", { style: `width:${(100 * v) / all}%;background:${s.color}` }));
  });
  return bar;
}

function meter(value, max, color = C.primary) {
  const bar = h("div", { class: "bar", role: "img", "aria-label": String(value) });
  if (max > 0 && value > 0) bar.appendChild(h("span", { style: `width:${Math.max(2, (100 * value) / max)}%;background:${color}` }));
  return bar;
}

/* ---------- tables ---------- */

function table(rows, columns, opts = {}) {
  const limit = opts.limit || 100;
  let sortKey = opts.sort || null;
  let dir = opts.dir || "desc";
  const wrap = h("div", { class: "table-wrap" });
  const t = h("table");
  const thead = h("thead");
  const tbody = h("tbody");
  const more = h("div", { class: "more" });
  t.append(thead, tbody);
  wrap.appendChild(t);

  function value(row, col) {
    return col.sortValue ? col.sortValue(row) : row[col.key];
  }

  function draw() {
    let sorted = rows;
    if (sortKey) {
      const col = columns.find(c => c.key === sortKey);
      sorted = [...rows].sort((a, b) => {
        const x = value(a, col), y = value(b, col);
        if (x === y) return 0;
        if (x === null || x === undefined) return 1;
        if (y === null || y === undefined) return -1;
        const cmp = typeof x === "number" && typeof y === "number" ? x - y : String(x).localeCompare(String(y));
        return dir === "asc" ? cmp : -cmp;
      });
    }
    const groupRow = opts.groups
      ? h("tr", { class: "group" }, opts.groups.map(([label, span]) => h("th", { colspan: span, scope: "colgroup" }, label)))
      : null;
    thead.replaceChildren(...[groupRow, h("tr", {}, columns.map(col => {
      const sortable = col.sortable !== false;
      const aria = sortKey === col.key ? (dir === "asc" ? "ascending" : "descending") : null;
      return h("th", { class: col.num ? "num" : "", "aria-sort": aria, scope: "col", title: col.title },
        sortable ? h("button", { type: "button", "data-key": col.key }, col.label) : col.label);
    }))].filter(Boolean));
    thead.querySelectorAll("button").forEach(btn => btn.addEventListener("click", () => {
      const key = btn.dataset.key;
      if (sortKey === key) dir = dir === "asc" ? "desc" : "asc";
      else { sortKey = key; dir = columns.find(c => c.key === key).num ? "desc" : "asc"; }
      draw();
    }));
    tbody.replaceChildren(...sorted.slice(0, limit).map(row => h("tr", { class: opts.rowLink ? "row-link" : "" }, columns.map(col => {
      let content = col.render ? col.render(row) : col.num ? num(row[col.key]) : row[col.key] ?? "";
      if (col.href) {
        const target = col.href(row);
        if (target) content = h("a", { href: target }, content);
      }
      if (col.cls === "text" && typeof content === "string" && content.length > 240) {
        content = h("span", { class: "clamp", title: content }, content);
      }
      return h("td", { class: [col.num ? "num" : "", col.cls || ""].join(" ").trim() || null }, content);
    }))));
    more.textContent = rows.length > limit ? `Showing ${limit} of ${num(rows.length)} rows.` : "";
  }
  draw();
  return h("div", {}, wrap, more);
}

/* ---------- charts ---------- */

const tipEl = () => document.getElementById("tip");

function bindTip(node, lines, onEnter, onLeave) {
  node.addEventListener("mousemove", e => {
    const tip = tipEl();
    tip.replaceChildren(...lines.map(l => h("div", {}, l)));
    tip.style.display = "block";
    tip.style.left = `${Math.min(e.clientX + 12, window.innerWidth - tip.offsetWidth - 8)}px`;
    tip.style.top = `${e.clientY + 12}px`;
  });
  node.addEventListener("mouseenter", () => onEnter && onEnter());
  node.addEventListener("mouseleave", () => { tipEl().style.display = "none"; if (onLeave) onLeave(); });
}

function niceMax(v, percent) {
  if (percent) return 100;
  if (v <= 4) return 4;
  const raw = v / 4, p = Math.pow(10, Math.floor(Math.log10(raw)));
  const steps = p >= 10 ? [1, 2, 2.5, 5, 10] : [1, 2, 5, 10];
  return 4 * steps.map(m => m * p).find(m => m >= raw);
}

function frame(container, height) {
  const width = Math.max(container.clientWidth, 280);
  const m = { top: 8, right: 14, bottom: 22, left: 42 };
  const svg = h("svg", { viewBox: `0 0 ${width} ${height}`, height, role: "img" });
  container.appendChild(svg);
  return { svg, m, w: width - m.left - m.right, h: height - m.top - m.bottom };
}

function yAxis(f, max, suffix = "") {
  for (let i = 0; i <= 4; i++) {
    const y = f.m.top + f.h - (f.h * i) / 4;
    f.svg.appendChild(h("line", { x1: f.m.left, x2: f.m.left + f.w, y1: y, y2: y, stroke: i ? "#e3e5e9" : "#c6cad1" }));
    f.svg.appendChild(h("text", { x: f.m.left - 6, y: y + 4, "text-anchor": "end" }, num((max * i) / 4) + suffix));
  }
}

function xLabels(f, keys, xOf) {
  const step = Math.max(1, Math.ceil(keys.length / Math.max(2, Math.floor(f.w / 64))));
  keys.forEach((k, i) => {
    if (i % step) return;
    f.svg.appendChild(h("text", { x: xOf(i), y: f.m.top + f.h + 16, "text-anchor": "middle" }, shortDay(k)));
  });
}

function lineChart(container, rows, xKey, series, opts = {}) {
  if (series.length > 1) container.appendChild(legend(series));
  const f = frame(container, opts.height || 200);
  const max = niceMax(Math.max(0, ...rows.flatMap(r => series.map(s => Number(r[s.key]) || 0))), opts.percent);
  const suffix = opts.percent ? "%" : "";
  yAxis(f, max, suffix);
  const n = rows.length;
  const xOf = i => f.m.left + (n === 1 ? f.w / 2 : (f.w * i) / (n - 1));
  const yOf = v => f.m.top + f.h - (f.h * (Number(v) || 0)) / max;
  xLabels(f, rows.map(r => r[xKey]), xOf);
  const cross = h("line", { y1: f.m.top, y2: f.m.top + f.h, stroke: "#c6cad1", visibility: "hidden" });
  f.svg.appendChild(cross);
  series.forEach(s => {
    let d = "", pen = false;
    rows.forEach((r, i) => {
      if (r[s.key] === null || r[s.key] === undefined) { pen = false; return; }
      d += `${pen ? "L" : "M"}${xOf(i)},${yOf(r[s.key])}`;
      pen = true;
    });
    f.svg.appendChild(h("path", { d, fill: "none", stroke: s.color, "stroke-width": 2, "stroke-linejoin": "round", "stroke-linecap": "round" }));
    const lastIndex = rows.map(r => r[s.key]).findLastIndex(v => v !== null && v !== undefined);
    if (lastIndex >= 0) {
      f.svg.appendChild(h("circle", { cx: xOf(lastIndex), cy: yOf(rows[lastIndex][s.key]), r: 4, fill: s.color, stroke: "#fff", "stroke-width": 2 }));
    }
  });
  const band = f.w / Math.max(1, n - 1);
  rows.forEach((r, i) => {
    const hit = h("rect", { x: xOf(i) - band / 2, y: f.m.top, width: Math.max(band, 8), height: f.h, fill: "transparent" });
    f.svg.appendChild(hit);
    bindTip(hit, [shortDay(r[xKey]), ...series.map(s => `${s.label}: ${r[s.key] === null || r[s.key] === undefined ? "n/a" : num(r[s.key]) + suffix}`)],
      () => { cross.setAttribute("x1", xOf(i)); cross.setAttribute("x2", xOf(i)); cross.setAttribute("visibility", "visible"); },
      () => cross.setAttribute("visibility", "hidden"));
  });
}

function barPath(x, y, w, hgt, rounded) {
  if (hgt <= 0 || w <= 0) return "";
  const r = rounded ? Math.min(4, hgt, w / 2) : 0;
  return `M${x},${y + hgt}V${y + r}Q${x},${y} ${x + r},${y}H${x + w - r}Q${x + w},${y} ${x + w},${y + r}V${y + hgt}Z`;
}

function stackedColumns(container, rows, xKey, series, opts = {}) {
  container.appendChild(legend(series));
  const f = frame(container, opts.height || 200);
  const max = niceMax(Math.max(0, ...rows.map(r => series.reduce((a, s) => a + (Number(r[s.key]) || 0), 0))));
  yAxis(f, max);
  const slot = f.w / rows.length, bw = Math.min(24, slot * 0.7);
  const xOf = i => f.m.left + slot * i + slot / 2;
  xLabels(f, rows.map(r => r[xKey]), xOf);
  rows.forEach((r, i) => {
    let base = f.m.top + f.h;
    const g = h("g");
    const present = series.filter(s => Number(r[s.key]) > 0);
    present.forEach((s, si) => {
      const hgt = (f.h * Number(r[s.key])) / max;
      const gap = si ? 2 : 0;
      g.appendChild(h("path", { d: barPath(xOf(i) - bw / 2, base - hgt, bw, hgt - gap, si === present.length - 1), fill: s.color }));
      base -= hgt;
    });
    g.appendChild(h("rect", { x: xOf(i) - slot / 2, y: f.m.top, width: slot, height: f.h, fill: "transparent" }));
    f.svg.appendChild(g);
    bindTip(g, [shortDay(r[xKey]), ...series.map(s => `${s.label}: ${num(r[s.key] || 0)}`)]);
  });
}

function sparkline(values, label, max = null) {
  const w = 96, hgt = 22;
  values = values || [];
  const shown = values.map(v => (v === null || v === undefined ? "none" : v)).join(", ");
  const svg = h("svg", { width: w, height: hgt, viewBox: `0 0 ${w} ${hgt}`, role: "img", "aria-label": `${label}: ${shown}` });
  const present = values.filter(v => v !== null && v !== undefined);
  if (!present.length) return svg;
  const top = max ?? Math.max(1, ...present);
  const xOf = i => (values.length === 1 ? w / 2 : 3 + ((w - 6) * i) / (values.length - 1));
  const yOf = v => hgt - 3 - ((hgt - 6) * v) / top;
  let d = "", pen = false, last = null;
  values.forEach((v, i) => {
    if (v === null || v === undefined) { pen = false; return; }
    d += `${pen ? "L" : "M"}${xOf(i)},${yOf(v)}`;
    pen = true;
    last = i;
  });
  svg.appendChild(h("path", { d, fill: "none", stroke: C.primary, "stroke-width": 2, "stroke-linejoin": "round", "stroke-linecap": "round" }));
  svg.appendChild(h("circle", { cx: xOf(last), cy: yOf(values[last]), r: 2.5, fill: C.primary }));
  bindTip(svg, [label, shown]);
  return svg;
}

function rateCell(rate) {
  return h("div", { class: "rate" }, h("span", {}, pct(rate)), meter(rate || 0, 100, C.success));
}

function successColumns(extra = {}) {
  return [
    { key: "success_rate", label: "Success rate", num: true, title: OUTCOME_HELP.success, render: r => rateCell(r.success_rate), ...extra },
    { key: "incomplete", label: "Incomplete", num: true, title: OUTCOME_HELP.incomplete },
    { key: "failed", label: "Failed / no result", num: true, title: OUTCOME_HELP.failed },
  ];
}

function cohortGrid(rows) {
  const cohorts = [...new Set(rows.map(r => r.cohort_week))];
  const maxOffset = Math.max(...rows.map(r => r.week_offset));
  const byKey = new Map(rows.map(r => [`${r.cohort_week}|${r.week_offset}`, r]));
  const size = new Map(rows.map(r => [r.cohort_week, r.cohort_size]));
  const head = h("tr", {}, h("th", { scope: "col" }, "First week"), h("th", { class: "num", scope: "col" }, "Users"),
    Array.from({ length: maxOffset + 1 }, (_, i) => h("th", { class: "num", scope: "col" }, i === 0 ? "Week 0" : `+${i}`)));
  const body = cohorts.map(c => h("tr", {}, h("td", {}, shortDay(c)), h("td", { class: "num" }, num(size.get(c))),
    Array.from({ length: maxOffset + 1 }, (_, i) => {
      const r = byKey.get(`${c}|${i}`);
      if (!r) return h("td", {});
      const step = Math.min(BLUES.length - 1, Math.floor((r.active_pct / 100) * BLUES.length));
      const cell = h("td", { class: "num", style: `background:${BLUES[step]};color:${step >= 3 ? "#fff" : "#14181f"}` }, `${Math.round(r.active_pct)}%`);
      bindTip(cell, [`First week ${shortDay(c)}`, i ? `${i} week${i > 1 ? "s" : ""} later` : "First week", `${num(r.active_users)} of ${num(r.cohort_size)} users active`]);
      return cell;
    })));
  return h("div", { class: "table-wrap" }, h("table", {}, h("thead", {}, head), h("tbody", {}, body)));
}

/* ---------- shared column helpers ---------- */

const convLink = row => (row.conversation_id ? link("conversation", { conversation_id: row.conversation_id }) : null);
const outcomePill = v => h("span", { class: `pill ${v}` }, OUTCOME_LABEL[v] || v);

/* ---------- views ---------- */

const ROUTES = {};

ROUTES.overview = (main, token) => {
  add(main, h("h1", {}, "Overview"),
    h("p", { class: "lede" }, "Start here. The numbers compare the selected period with the period of the same length before it. Each row in What needs attention opens the plugin behind it."),
    h("details", { class: "analytics-note" }, h("summary", {}, "How these numbers relate to Moveworks Analytics"),
      h("p", {}, "This dashboard uses its own definitions, computed from the raw Data API records in your storage (see the comments in sql/ and sql/dashboard/). Moveworks Analytics computes its metrics separately, so the numbers are close but won't match exactly. Use this dashboard to find the questions, plugin calls and conversations behind a number.")));
  const tiles = h("section", { class: "tiles four" });
  main.appendChild(tiles);
  api("overview_kpis").then(result => {
    if (token !== renderToken) return;
    const rows = records(result);
    const cur = rows.find(r => r.period === "current") || {};
    const prior = rows.find(r => r.period === "prior");
    const days = state.params.start && state.params.end ? Math.round((Date.parse(state.params.end) - Date.parse(state.params.start)) / 864e5) + 1 : null;
    const defs = [
      ["active_users", "Active users", "count", 1, link("adoption")],
      ["conversations", "Conversations", "count", 1, link("conversations")],
      ["questions", "Questions asked", "count", 0, link("conversations")],
      ["deflection_pct", "Deflection rate", "pct", 1, link("escalations")],
      ["escalations", "Escalations", "count", -1, link("escalations")],
      ["helpful_pct", "Rated helpful", "pct", 1, link("feedback")],
      ["plugin_calls", "Plugin calls", "count", 0, link("plugins")],
      ["plugin_success_rate", "Plugin success rate", "pct", 1, link("plugins")],
    ];
    tiles.replaceChildren(...defs.map(([key, label, kind, goodWhenUp, target]) => {
      const v = cur[key];
      const value = kind === "pct" ? pct(v) : num(v ?? 0);
      let delta = { text: prior ? "No data in the prior period" : "Set a date range to compare" };
      const p = prior ? prior[key] : null;
      if (prior && v !== null && v !== undefined && p !== null && p !== undefined && (kind === "pct" || p > 0)) {
        const change = kind === "pct" ? Math.round((v - p) * 10) / 10 : Math.round(((v - p) / p) * 1000) / 10;
        const arrow = change > 0 ? "▲" : change < 0 ? "▼" : "";
        const tone = !goodWhenUp || !change ? "" : (change > 0) === (goodWhenUp > 0) ? "good" : "bad";
        delta = { text: `${arrow} ${Math.abs(change)}${kind === "pct" ? " pts" : "%"} vs prior ${days ? `${days} days` : "period"}`.trim(), tone };
      }
      return tile(label, value, { href: target, delta });
    }));
  });

  const attention = panel("What needs attention", "Plugin and domain pairs ranked by friction: Failed / no result + half of incomplete + Unhelpful + escalations after the call (sql/05). Hover a column name for its definition.", { wide: true });
  const grid = h("div", { class: "grid" });
  const daily = panel("Questions per day", "Typed questions from users.", { chart: true });
  const deflection = panel("Deflection rate per day", "Questions not followed by a ticket form, live agent form or negative feedback.", { chart: true });
  grid.append(daily.el, deflection.el);
  add(main, attention.el, grid);
  fill(token, attention.body, api("overview_attention"), (body, rows) => {
    const top = Math.max(...rows.map(r => r.impact_score));
    body.appendChild(table(rows, [
      { key: "plugin_name", label: "Plugin", href: r => link("plugin", { plugin: r.plugin_name, domain: r.domain === "(none)" ? state.params.domain : r.domain }) },
      { key: "domain", label: "Domain" },
      { key: "impact_score", label: "Score", num: true, render: r => num(r.impact_score) },
      { key: "bar", label: "", sortable: false, render: r => meter(r.impact_score, top, C.failed) },
      { key: "calls", label: "Calls", num: true },
      ...successColumns(),
      { key: "unhelpful", label: "Unhelpful", num: true },
      { key: "escalated", label: "Escalated", num: true },
    ]));
  });
  const dailyData = api("overview_daily");
  fill(token, daily.body, dailyData, (body, rows) => lineChart(body, rows, "day", [{ key: "questions", label: "Questions", color: C.primary }]));
  fill(token, deflection.body, dailyData, (body, rows) => lineChart(body, rows, "day", [{ key: "deflection_pct", label: "Deflection rate", color: C.primary }], { percent: true }));
};

ROUTES.plugins = (main, token) => {
  add(main, h("h1", {}, "Plugins"),
    h("p", { class: "lede" }, "Every plugin the assistant called, least successful first. Open a plugin to see the calls that didn't succeed and the questions behind them."));
  const list = panel("All plugins", OUTCOME_DEFINITIONS, { wide: true });
  main.appendChild(list.el);
  fill(token, list.body, api("plugins_list"), (body, rows) => {
    body.appendChild(table(rows, [
      { key: "plugin_name", label: "Plugin", href: r => link("plugin", { plugin: r.plugin_name }) },
      { key: "calls", label: "Calls", num: true },
      { key: "weekly_success_rate", label: "Trend", sortable: false, title: "Success rate by week", render: r => sparkline(r.weekly_success_rate, "Success rate by week", 100) },
      ...successColumns(),
      { key: "unhelpful", label: "Rated unhelpful", num: true, title: "Questions that called the plugin and were rated Unhelpful" },
      { key: "escalated_after", label: "Escalated after", num: true, title: "Questions that called the plugin and then had a ticket or live agent form. Blank for plugins whose job is to escalate.", render: r => (r.escalated_after === null ? h("span", { class: "pill quiet" }, "escalates") : num(r.escalated_after)) },
    ], { groups: [["", 4], ["Didn't succeed because", 2], ["Then", 2]] }));
  });
};

ROUTES.plugin = (main, token) => {
  const plugin = state.params.plugin;
  if (!plugin) { location.hash = link("plugins"); return; }
  add(main, trail([["Plugins", link("plugins")], [plugin]]), h("h1", {}, plugin));
  const tiles = h("section", { class: "tiles" });
  main.appendChild(tiles);
  api("plugins_list").then(result => {
    if (token !== renderToken) return;
    const r = records(result).find(x => x.plugin_name === plugin);
    if (!r) { tiles.replaceChildren(emptyState()); return; }
    tiles.replaceChildren(
      tile("Calls", num(r.calls)),
      tile("Success rate", pct(r.success_rate)),
      tile("Incomplete", num(r.incomplete), { href: here({ outcome: "incomplete" }) }),
      tile("Failed / no result", num(r.failed), { href: here({ outcome: "failed" }) }),
      tile("Rated unhelpful", num(r.unhelpful)),
      tile("Escalated after", r.escalated_after === null ? "n/a" : num(r.escalated_after), { href: link("escalations", { plugin }) }));
  });
  const trend = panel("Success rate by week", OUTCOME_DEFINITIONS, { wide: true, chart: true });
  main.appendChild(trend.el);
  fill(token, trend.body, api("plugin_trend", { plugin }), (body, rows) => lineChart(body, rows, "week", [
    { key: "success_rate", label: "Success rate", color: C.primary }], {
    percent: true,
    extra: r => [`Calls: ${num(r.calls)}`, `Incomplete: ${num(r.incomplete)}`, `Failed / no result: ${num(r.failed)}`],
  }));

  const grid = h("div", { class: "grid" });
  main.appendChild(grid);
  const breakdown = api("plugin_breakdown", { plugin });
  [["domain", "By domain"], ["topic", "By topic"], ["platform", "By platform"], ["assistant", "By assistant"]].forEach(([dim, title]) => {
    const p = panel(title, null);
    grid.appendChild(p.el);
    fill(token, p.body, breakdown.then(res => records(res).filter(r => r.dimension === dim)), (body, rows) => {
      body.appendChild(table(rows, [
        { key: "value", label: title.replace("By ", "").replace(/^./, c => c.toUpperCase()), href: dim === "domain" || dim === "platform" || dim === "assistant" ? r => (r.value.startsWith("(") ? null : link("plugin", { plugin, [dim]: r.value })) : null },
        { key: "calls", label: "Calls", num: true },
        ...successColumns(),
      ], { sort: "calls", limit: 12 }));
    });
  });

  const outcome = state.params.outcome || "";
  const calls = panel("Calls that didn't succeed", "Newest first, with the question the user asked. Open a question to see the whole conversation.", {
    wide: true,
    actions: toggle("outcome", [["", "All"], ["incomplete", "Incomplete"], ["failed", "Failed / no result"]]),
  });
  main.appendChild(calls.el);
  fill(token, calls.body, api("plugin_calls", { plugin, outcome }), (body, rows) => {
    body.appendChild(table(rows, [
      { key: "created_time", label: "Time", cls: "nowrap", render: r => stamp(r.created_time) },
      { key: "outcome", label: "Outcome", render: r => outcomePill(r.outcome) },
      { key: "question", label: "Question", cls: "text", href: convLink, render: r => r.question || "(no text)" },
      { key: "domain", label: "Domain" },
      { key: "topic", label: "Topic" },
      { key: "platform", label: "Platform" },
    ], { limit: 100 }));
  });
};

ROUTES.knowledge = (main, token) => {
  const topic = state.params.topic;
  add(main, 
    topic ? trail([["Knowledge", here({ topic: "" })], [topic]]) : null,
    h("h1", {}, topic ? `Knowledge: ${topic}` : "Knowledge and content gaps"),
    h("p", { class: "lede" }, "Questions that went to knowledge search, where they found nothing useful, and which articles do the work. Pick a domain or topic to narrow everything on this page."),
    chips(["topic"]));
  const topics = panel("Domains and topics", "A gap is a knowledge search that failed or found nothing, returned no resources, or cited none of them (sql/02). Knowledge plugins are the ones named in sql/dashboard/_macros.sql plus any plugin that returned knowledge articles.", { wide: true });
  main.appendChild(topics.el);
  fill(token, topics.body, api("knowledge_topics"), (body, rows) => {
    if (rows.every(r => !r.answered)) {
      body.appendChild(h("p", { class: "note" }, "No knowledge search in this range returned a cited answer. Check that content sources are connected."));
    }
    const domains = new Map();
    rows.forEach(r => {
      const d = domains.get(r.domain) || { domain: r.domain, questions: 0, gap_questions: 0, topics: 0 };
      d.questions += r.questions; d.gap_questions += r.gap_questions; d.topics += 1;
      domains.set(r.domain, d);
    });
    const domainRows = [...domains.values()].map(d => ({ ...d, gap_pct: d.questions ? Math.round((1000 * d.gap_questions) / d.questions) / 10 : null }));
    if (!state.params.domain && domainRows.length > 1) {
      body.appendChild(table(domainRows, [
        { key: "domain", label: "Domain", href: r => (r.domain.startsWith("(") ? null : link("knowledge", { domain: r.domain })) },
        { key: "topics", label: "Topics", num: true },
        { key: "questions", label: "Questions", num: true },
        { key: "gap_questions", label: "Gaps", num: true },
        { key: "gap_pct", label: "Gap rate", num: true, render: r => pct(r.gap_pct) },
        { key: "bar", label: "", sortable: false, render: r => meter(r.gap_pct || 0, 100, C.failed) },
      ], { sort: "gap_questions" }));
      body.appendChild(h("h2", { style: "margin-top:14px" }, "Topics"));
    }
    body.appendChild(table(rows, [
      { key: "domain", label: "Domain" },
      { key: "topic", label: "Topic", href: r => here({ topic: r.topic }) },
      { key: "questions", label: "Questions", num: true },
      { key: "gap_questions", label: "Gaps", num: true },
      { key: "gap_pct", label: "Gap rate", num: true, render: r => pct(r.gap_pct) },
      { key: "bar", label: "", sortable: false, render: r => meter(r.gap_pct || 0, 100, C.failed) },
      { key: "failed", label: "Failed / no result", num: true, title: OUTCOME_HELP.failed },
      { key: "no_resources", label: "No resources", num: true },
      { key: "none_cited", label: "None cited", num: true },
      { key: "example_question", label: "Example gap question", cls: "text" },
    ], { sort: "gap_questions", limit: 50 }));
  });

  const gaps = panel(topic ? `Gap questions for ${topic}` : "Gap questions", "Newest first. Open a question to see what the assistant returned.", { wide: true });
  main.appendChild(gaps.el);
  fill(token, gaps.body, api("knowledge_gap_questions", { topic }), (body, rows) => {
    body.appendChild(table(rows, [
      { key: "created_time", label: "Time", cls: "nowrap", render: r => stamp(r.created_time) },
      { key: "question", label: "Question", cls: "text", href: convLink },
      { key: "gap_reason", label: "Gap", render: r => h("span", { class: `pill ${r.gap_reason === "failed" ? "failed" : "incomplete"}` }, GAP_LABEL[r.gap_reason]) },
      { key: "domain", label: "Domain" },
      { key: "topic", label: "Topic", href: r => here({ topic: r.topic }) },
      { key: "plugin_name", label: "Plugin" },
    ]));
  });

  const grid = h("div", { class: "grid" });
  const cited = panel("Most cited articles", "Articles the assistant returned and cited in its answer.");
  const never = panel("Returned but never cited", "Articles that came back from search but were never used in an answer. Candidates to rewrite, retag or retire.");
  grid.append(cited.el, never.el);
  main.appendChild(grid);
  const articles = api("knowledge_articles", { topic });
  const articleCols = [
    { key: "article", label: "Article", cls: "text", render: r => externalLink(r.url, r.article) },
    { key: "returned", label: "Returned", num: true },
    { key: "cited", label: "Cited", num: true },
    { key: "cited_pct", label: "Cited rate", num: true, render: r => pct(r.cited_pct) },
    { key: "topics", label: "Topics" },
  ];
  fill(token, cited.body, articles.then(res => records(res).filter(r => r.cited > 0)), (body, rows) => body.appendChild(table(rows, articleCols, { sort: "cited", limit: 25 })));
  fill(token, never.body, articles.then(res => records(res).filter(r => r.cited === 0)), (body, rows) => body.appendChild(table(rows, articleCols.filter(c => c.key !== "cited" && c.key !== "cited_pct"), { sort: "returned", limit: 25 })));
};

ROUTES.escalations = (main, token) => {
  const plugin = state.params.plugin;
  add(main, h("h1", {}, "Escalations and deflection"),
    h("p", { class: "lede" }, "Questions that ended in a ticket form or a live agent request. Deflection follows the documented recipe: a question is deflected unless a ticket form, live agent form or negative feedback form points at it. Form names are set in sql/dashboard/_macros.sql."),
    chips(["plugin", "kind"]));
  const tiles = h("section", { class: "tiles" });
  main.appendChild(tiles);
  const trendData = api("escalations_trend");
  trendData.then(result => {
    if (token !== renderToken) return;
    const rows = records(result);
    const q = sum(rows, "questions");
    tiles.replaceChildren(
      tile("Questions", num(q)),
      tile("Ticket forms", num(sum(rows, "ticket")), { href: here({ kind: "ticket" }) }),
      tile("Live agent requests", num(sum(rows, "live_agent")), { href: here({ kind: "live_agent" }) }),
      tile("Deflection rate", q ? pct(Math.round((1000 * sum(rows, "deflected")) / q) / 10) : "n/a"));
  });
  const trend = panel("Escalations per day", null, { wide: true, chart: true });
  main.appendChild(trend.el);
  fill(token, trend.body, trendData, (body, rows) => stackedColumns(body, rows, "day", [
    { key: "ticket", label: "Ticket", color: C.ticket }, { key: "live_agent", label: "Live agent", color: C.live_agent }]));

  const grid = h("div", { class: "grid" });
  const byDomain = panel("By domain", "Select a domain to filter the whole dashboard.");
  const byPlugin = panel("After each plugin", "Questions that called the plugin and then escalated. Select a plugin to list them.");
  grid.append(byDomain.el, byPlugin.el);
  main.appendChild(grid);
  fill(token, byDomain.body, api("escalations_by_domain"), (body, rows) => body.appendChild(table(rows, [
    { key: "domain", label: "Domain", href: r => (r.domain.startsWith("(") ? null : here({ domain: r.domain })) },
    { key: "questions", label: "Questions", num: true },
    { key: "ticket", label: "Ticket", num: true },
    { key: "live_agent", label: "Live agent", num: true },
    { key: "deflection_pct", label: "Deflection", num: true, render: r => pct(r.deflection_pct) },
  ], { sort: "ticket" })));
  fill(token, byPlugin.body, api("escalations_by_plugin"), (body, rows) => body.appendChild(table(rows, [
    { key: "plugin_name", label: "Plugin", href: r => here({ plugin: r.plugin_name }), render: r => (r.escalates_by_design ? [r.plugin_name, " ", h("span", { class: "pill quiet" }, "escalates")] : r.plugin_name) },
    { key: "questions", label: "Questions", num: true },
    { key: "ticket", label: "Ticket", num: true },
    { key: "live_agent", label: "Live agent", num: true },
    { key: "escalation_pct", label: "Escalation rate", num: true, render: r => pct(r.escalation_pct) },
  ], { sort: "escalation_pct", limit: 15 })));

  const qs = panel(plugin ? `Questions that escalated after ${plugin}` : "Questions that escalated", "Newest first. Open a question to see the conversation.", {
    wide: true, actions: toggle("kind", [["", "All"], ["ticket", "Ticket"], ["live_agent", "Live agent"]]),
  });
  main.appendChild(qs.el);
  fill(token, qs.body, api("escalations_questions", { kind: state.params.kind, plugin }), (body, rows) => body.appendChild(table(rows, [
    { key: "created_time", label: "Time", cls: "nowrap", render: r => stamp(r.created_time) },
    { key: "escalation", label: "Escalation", render: r => h("span", { class: `pill ${r.escalation}` }, ESCALATION_LABEL[r.escalation]) },
    { key: "question", label: "Question", cls: "text", href: convLink, render: r => r.question || "(no text)" },
    { key: "domain", label: "Domain" },
    { key: "topic", label: "Topic" },
    { key: "plugins", label: "Plugins called" },
  ])));
};

ROUTES.feedback = (main, token) => {
  add(main, h("h1", {}, "Feedback and CSAT"),
    h("p", { class: "lede" }, "Helpful and Unhelpful signals from feedback forms and reactions, tied to the question they rate, and CSAT survey ratings from notifications."));
  const tiles = h("section", { class: "tiles" });
  main.appendChild(tiles);
  const byDomainData = api("feedback_by_domain");
  const csatData = api("feedback_csat");
  Promise.all([byDomainData, csatData]).then(([fb, csat]) => {
    if (token !== renderToken) return;
    const rows = records(fb), ratings = records(csat);
    const helpful = sum(rows, "helpful"), unhelpful = sum(rows, "unhelpful");
    const responses = sum(ratings, "responses");
    const numeric = ratings.filter(r => /^\d+$/.test(r.rating));
    const avg = numeric.length ? sum(numeric.map(r => ({ v: Number(r.rating) * r.responses })), "v") / sum(numeric, "responses") : null;
    tiles.replaceChildren(
      tile("Helpful", num(helpful)),
      tile("Unhelpful", num(unhelpful)),
      tile("Rated helpful", helpful + unhelpful ? pct(Math.round((1000 * helpful) / (helpful + unhelpful)) / 10) : "n/a"),
      tile("CSAT responses", ratings.length ? `${num(responses)} of ${num(ratings[0].surveys_sent)}` : "n/a"),
      tile("Average CSAT rating", avg === null ? "n/a" : avg.toFixed(2)));
  });
  const fbSeries = [{ key: "helpful", label: "Helpful", color: C.helpful }, { key: "unhelpful", label: "Unhelpful", color: C.unhelpful }];
  const grid = h("div", { class: "grid" });
  const byDomain = panel("By domain", null);
  const csat = panel("CSAT ratings", "The latest rating per survey (sql/07). The rating is the button text.");
  const byPlugin = panel("By plugin called", "Feedback on questions that called the plugin.", { wide: true });
  const unhelpfulPanel = panel("Unhelpful answers", "Newest first: the question, the assistant's reply and any comment. Open a question to see the conversation.", { wide: true });
  grid.append(byDomain.el, csat.el, byPlugin.el, unhelpfulPanel.el);
  main.appendChild(grid);
  const fbCols = first => [
    first,
    { key: "bar", label: "Helpful and Unhelpful", sortable: false, render: r => stackBar(r, fbSeries) },
    { key: "helpful", label: "Helpful", num: true },
    { key: "unhelpful", label: "Unhelpful", num: true },
    { key: "helpful_pct", label: "Rated helpful", num: true, render: r => pct(r.helpful_pct) },
  ];
  fill(token, byDomain.body, byDomainData, (body, rows) => { body.appendChild(legend(fbSeries)); body.appendChild(table(rows, fbCols({ key: "domain", label: "Domain", href: r => (r.domain.startsWith("(") ? null : here({ domain: r.domain })) }), { sort: "unhelpful" })); });
  fill(token, byPlugin.body, api("feedback_by_plugin"), (body, rows) => { body.appendChild(legend(fbSeries)); body.appendChild(table(rows, fbCols({ key: "plugin_name", label: "Plugin", href: r => link("plugin", { plugin: r.plugin_name }) }), { sort: "unhelpful", limit: 15 })); });

  fill(token, csat.body, csatData, (body, rows) => {
    const top = Math.max(...rows.map(r => r.responses));
    body.appendChild(table(rows, [
      { key: "rating", label: "Rating" },
      { key: "responses", label: "Responses", num: true },
      { key: "bar", label: "", sortable: false, render: r => meter(r.responses, top) },
    ], { sort: "rating" }));
  });
  fill(token, unhelpfulPanel.body, api("feedback_unhelpful"), (body, rows) => body.appendChild(table(rows, [
    { key: "created_time", label: "Time", cls: "nowrap", render: r => stamp(r.created_time) },
    { key: "question", label: "Question", cls: "text", href: convLink, render: r => r.question || "(no text)" },
    { key: "bot_reply", label: "Assistant reply", cls: "text" },
    { key: "comment", label: "Comment", cls: "text" },
    { key: "source", label: "Source" },
    { key: "domain", label: "Domain" },
    { key: "plugins", label: "Plugins called" },
  ])));
};

ROUTES.adoption = (main, token) => {
  const showNames = state.params.show_names === "1";
  add(main, h("h1", {}, "Adoption"),
    h("p", { class: "lede" }, "Who uses the assistant, where, and whether they come back. A user is new in the day or week of their first interaction in your synced data."));
  const grid = h("div", { class: "grid" });
  const daily = panel("Daily active and new users", null, { chart: true });
  const weekly = panel("New and returning users per week", null, { chart: true });
  grid.append(daily.el, weekly.el);
  main.appendChild(grid);
  fill(token, daily.body, api("adoption_daily"), (body, rows) => lineChart(body, rows, "day", [
    { key: "active_users", label: "Active users", color: C.primary }, { key: "new_users", label: "New users", color: C.secondary }]));
  fill(token, weekly.body, api("adoption_weekly"), (body, rows) => stackedColumns(body, rows, "week", [
    { key: "returning_users", label: "Returning", color: C.primary }, { key: "new_users", label: "New", color: C.secondary }]));

  const mixGrid = h("div", { class: "grid" });
  main.appendChild(mixGrid);
  const mix = api("adoption_mix");
  [["platform", "Platform"], ["language", "Preferred language"], ["route", "Route"], ["assistant", "Assistant"]].forEach(([dim, title]) => {
    const p = panel(title, null);
    mixGrid.appendChild(p.el);
    fill(token, p.body, mix.then(res => records(res).filter(r => r.dimension === dim)), (body, rows) => {
      const top = Math.max(...rows.map(r => r.users));
      const filterable = ["platform", "route", "assistant"].includes(dim);
      body.appendChild(table(rows, [
        { key: "value", label: title, href: filterable ? r => (r.value.startsWith("(") ? null : here({ [dim]: r.value })) : null },
        { key: "users", label: "Users", num: true },
        { key: "bar", label: "", sortable: false, render: r => meter(r.users, top) },
        { key: "interactions", label: "Interactions", num: true },
      ], { sort: "users", limit: 10 }));
    });
  });

  const cohorts = panel("Weekly retention", "Users grouped by the week they first used the assistant, and the share active in each later week.", { wide: true });
  main.appendChild(cohorts.el);
  fill(token, cohorts.body, api("adoption_cohorts"), (body, rows) => body.appendChild(cohortGrid(rows)));

  const users = panel("Most active users", "Users are shown by ID. Names are personal data, so they appear only when you choose to show them.", {
    wide: true, actions: toggle("show_names", [["", "IDs only"], ["1", "Show names"]]),
  });
  main.appendChild(users.el);
  fill(token, users.body, api("adoption_top_users", { show_names: showNames ? "1" : "" }), (body, rows) => body.appendChild(table(rows, [
    { key: "user_id", label: "User ID", cls: "id", href: r => link("conversations", { user_id: r.user_id }) },
    showNames ? { key: "name", label: "Name" } : null,
    { key: "language", label: "Language" },
    { key: "questions", label: "Questions", num: true },
    { key: "conversations", label: "Conversations", num: true },
    { key: "escalated", label: "Escalated", num: true },
    { key: "unhelpful", label: "Unhelpful", num: true },
    { key: "last_active", label: "Last active", render: r => shortDay(r.last_active) },
  ].filter(Boolean), { sort: "questions" })));
};

ROUTES.surfaces = (main, token) => {
  add(main, h("h1", {}, "Surfaces and channels"),
    h("p", { class: "lede" }, "Where people reach the assistant: chat apps, web, the Conversations API, and channels where it answers questions on its own. The surface mapping is one CASE in sql/views/01_tables.sql; values it does not list show as the raw platform name."));
  const metricCols = first => [
    first,
    { key: "questions", label: "Questions", num: true },
    { key: "users", label: "Users", num: true },
    { key: "conversations", label: "Conversations", num: true },
    { key: "deflection_pct", label: "Deflection", num: true, render: r => pct(r.deflection_pct) },
    { key: "escalated", label: "Escalated", num: true },
    { key: "unhelpful", label: "Rated unhelpful", num: true },
    { key: "plugin_calls", label: "Plugin calls", num: true },
    ...successColumns(),
  ];
  const summary = panel("By surface", "Select a surface's platform in the filter bar to narrow every view to it. Hover a column name for its definition.", { wide: true });
  const bots = panel("Conversations API by assistant", "Conversations API traffic split by the assistant (bot) name that served it, interactions.detail.platform_name.", { wide: true });
  const grid = h("div", { class: "grid" });
  const channels = panel("Channel interception by channel", "Questions the assistant picked up in Slack or Teams channels, and how its plugin calls did.");
  const messages = panel("Intercepted messages", "Newest first. Open one to see the conversation.");
  grid.append(channels.el, messages.el);
  add(main, summary.el, bots.el, grid);
  fill(token, summary.body, api("surfaces_summary"), (body, rows) => body.appendChild(table(rows, metricCols({ key: "item", label: "Surface" }), { sort: "questions" })));
  fill(token, bots.body, api("surfaces_api_bots"), (body, rows) => body.appendChild(table(rows, metricCols({ key: "item", label: "Assistant" }), { sort: "questions" })));
  fill(token, channels.body, api("surfaces_channels"), (body, rows) => {
    rows.forEach(r => { r.success_rate = r.plugin_calls ? Math.round((1000 * r.success) / r.plugin_calls) / 10 : null; });
    body.appendChild(table(rows, [
      { key: "channel", label: "Channel", cls: "nowrap" },
      { key: "surface", label: "Surface" },
      { key: "conversations", label: "Conversations", num: true },
      { key: "escalated", label: "Escalated", num: true },
      { key: "plugin_calls", label: "Plugin calls", num: true },
      ...successColumns(),
    ], { sort: "conversations" }));
  });
  fill(token, messages.body, api("surfaces_channel_messages"), (body, rows) => body.appendChild(table(rows, [
    { key: "created_time", label: "Time", cls: "nowrap", render: r => stamp(r.created_time) },
    { key: "message", label: "Message", cls: "text", href: convLink, render: r => r.message || "(no text)" },
    { key: "channel", label: "Channel", cls: "nowrap" },
  ], { limit: 50 })));
};

ROUTES.conversations = (main, token) => {
  add(main, h("h1", {}, "Conversations"),
    h("p", { class: "lede" }, "Conversations with activity in the selected period, newest first. Search question text or paste a conversation ID."),
    chips(["search", "user_id"]));
  const form = h("form", { class: "search", role: "search" },
    h("input", { type: "search", name: "search", placeholder: "Search questions or a conversation ID", value: state.params.search || "", "aria-label": "Search conversations" }),
    h("button", { type: "submit" }, "Search"));
  form.addEventListener("submit", e => { e.preventDefault(); location.hash = here({ search: form.search.value.trim() }); });
  const list = panel("Conversations", "Up to 200 conversations.", { wide: true });
  add(main, form, list.el);
  fill(token, list.body, api("conversation_list", { search: state.params.search, user_id: state.params.user_id }), (body, rows) => body.appendChild(table(rows, [
    { key: "started", label: "Started", cls: "nowrap", render: r => stamp(r.started) },
    { key: "first_question", label: "First question", cls: "text", href: convLink },
    { key: "route", label: "Route" },
    { key: "platform", label: "Platform" },
    { key: "domain", label: "Domain" },
    { key: "questions", label: "Questions", num: true },
    { key: "plugin_calls", label: "Plugin calls", num: true },
    { key: "calls_not_successful", label: "Didn't succeed", num: true, title: "Plugin calls in the conversation that were incomplete or failed" },
    { key: "flags", label: "Signals", sortValue: r => r.escalated + r.unhelpful, render: r => [r.escalated ? h("span", { class: "pill ticket" }, "escalated") : null, r.unhelpful ? h("span", { class: "pill failed" }, "unhelpful") : null] },
    { key: "user_id", label: "User ID", cls: "id", href: r => here({ user_id: r.user_id }) },
  ], { limit: 200 })));
};

ROUTES.conversation = (main, token) => {
  const id = state.params.conversation_id;
  if (!id) { location.hash = link("conversations"); return; }
  add(main, trail([["Conversations", link("conversations")], [id]]), h("h1", {}, "Conversation"));
  const facts = h("dl", { class: "facts" });
  const trace = panel("Timeline", "Everything recorded for this conversation, in order. Plugin calls sit under the question that triggered them, with the resources each call returned.", { wide: true });
  add(main, facts, trace.el);
  api("conversation_header", { conversation_id: id }).then(result => {
    if (token !== renderToken) return;
    const c = records(result)[0];
    if (!c) { facts.replaceChildren(); return; }
    const items = [
      ["Conversation ID", c.conversation_id], ["Started", stamp(c.created_time)], ["Route", c.route], ["Type", human(c.type)],
      ["Primary domain", c.primary_domain], ["Platform", c.platforms], ["Assistant", c.assistants],
      ["User ID", c.user_id ? h("a", { href: link("conversations", { user_id: c.user_id }) }, c.user_id) : null],
      ["Ticket", c.detail_ticket_id], ["Campaign", c.detail_campaign_name], ["Channel", c.detail_channel_name],
    ].filter(([, v]) => v);
    facts.replaceChildren(...items.map(([k, v]) => h("div", {}, h("dt", {}, k), h("dd", {}, v))));
  });
  fill(token, trace.body, api("conversation_timeline", { conversation_id: id }), (body, rows) => body.appendChild(timeline(rows)));
};

function timeline(rows) {
  const calls = rows.filter(r => r.item === "plugin_call");
  const resources = rows.filter(r => r.item === "resource");
  const interactions = rows.filter(r => r.item === "interaction");
  const ids = new Set(interactions.map(r => r.id));
  const list = h("ol", { class: "trace" });
  const describe = r => {
    if (r.type === "INTERACTION_TYPE_FREE_TEXT") return "Question";
    if (r.type === "INTERACTION_TYPE_BOT_MESSAGE") return "Reply";
    if (r.type === "INTERACTION_TYPE_UIFORM_SUBMISSION") return r.label === "feedback" ? "Feedback form" : `Form submitted${r.label ? ` (${r.label})` : ""}`;
    if (r.type === "INTERACTION_TYPE_BUTTON_CLICK") return "Button click";
    if (r.type === "INTERACTION_TYPE_LINK_CLICK") return /^(helpful|unhelpful)$/i.test(r.text || "") ? "Reaction" : "Link click";
    return human(r.type);
  };
  interactions.forEach(r => {
    const who = r.actor === "bot" ? "Assistant" : "User";
    const isChild = r.parent_id && ids.has(r.parent_id);
    const body = h("div", { class: "body" },
      h("div", { class: "who" }, `${who} · ${describe(r)}${r.assistant ? ` · ${r.assistant}` : ""}${r.domain ? ` · ${r.domain}${r.topic ? ` / ${r.topic}` : ""}` : ""}`),
      h("div", { class: "what" }, r.type === "INTERACTION_TYPE_LINK_CLICK" ? externalLink(r.text, r.text || "") : r.text || ""));
    calls.filter(c => c.parent_id === r.id).forEach(c => {
      const res = resources.filter(x => x.parent_id === c.id);
      body.appendChild(h("div", { class: "call" },
        h("div", { class: "head" }, h("span", { class: "name" }, c.plugin_name || "(unnamed plugin)"), outcomePill(c.type),
          h("a", { href: link("plugin", { plugin: c.plugin_name }) }, "Plugin details")),
        res.length ? h("ul", {}, res.map(x => h("li", {}, h("span", {}, externalLink(x.url, x.text || human(x.type))),
          h("span", { class: `pill ${x.cited ? "success" : "quiet"}` }, x.cited ? "cited" : "not cited"),
          h("span", { class: "pill quiet" }, human(x.type))))) : h("div", { class: "sub" }, "No resources returned.")));
    });
    list.appendChild(h("li", { class: `${r.actor === "bot" ? "bot" : "user"}${isChild ? " child" : ""}` },
      h("span", { class: "time" }, (r.created_time || "").slice(11, 19)), body));
  });
  const orphans = calls.filter(c => !ids.has(c.parent_id));
  orphans.forEach(c => list.appendChild(h("li", {}, h("span", { class: "time" }, (c.created_time || "").slice(11, 19)),
    h("div", { class: "body" }, h("div", { class: "who" }, "Plugin call"), h("div", { class: "call" }, h("div", { class: "head" }, h("span", { class: "name" }, c.plugin_name || ""), outcomePill(c.type)))))));
  return list;
}

/* ---------- shell ---------- */

function renderTabs() {
  const active = { plugin: "plugins", conversation: "conversations" }[state.view] || state.view;
  document.getElementById("tabs").replaceChildren(...VIEWS.map(([key, label]) =>
    h("a", { href: link(key), "aria-current": key === active ? "page" : null }, label)));
}

function setSelect(select, values, current) {
  const options = [...values];
  if (current && !options.includes(current)) options.unshift(current);
  select.replaceChildren(h("option", { value: "" }, "All"), ...options.map(v => h("option", { value: v }, v)));
  select.value = current || "";
}

function renderFilters() {
  const form = document.getElementById("filters");
  form.start.value = state.params.start || "";
  form.end.value = state.params.end || "";
  if (meta.first) { form.start.min = form.end.min = meta.first; form.start.max = form.end.max = meta.last; }
  for (const key of ["platform", "route", "domain", "assistant"]) setSelect(form[key], meta.options[key] || [], state.params[key]);
  document.getElementById("assistant-filter").hidden = !(meta.options.assistant || []).length && !state.params.assistant;
  const presets = document.getElementById("presets");
  presets.replaceChildren(...[[7, "7 days"], [28, "28 days"], [90, "90 days"], [0, "All"]].map(([days, label]) => {
    const range = presetRange(days);
    const pressed = range && range.start === (state.params.start || "") && range.end === (state.params.end || "");
    const btn = h("button", { type: "button", "aria-pressed": pressed ? "true" : "false" }, label);
    btn.addEventListener("click", () => { if (range) location.hash = here(range); });
    return btn;
  }));
}

function presetRange(days) {
  if (!meta.last) return null;
  if (!days) return { start: meta.first, end: meta.last };
  const end = new Date(`${meta.last}T00:00:00Z`);
  const start = new Date(end.getTime() - (days - 1) * 864e5);
  const s = start.toISOString().slice(0, 10);
  return { start: s < meta.first ? meta.first : s, end: meta.last };
}

function route() {
  state = parseHash();
  if (!ROUTES[state.view]) state.view = "overview";
  if (meta.last && !state.params.start && !state.params.end) {
    Object.assign(state.params, presetRange(28));
    history.replaceState(null, "", href(state.view, state.params));
  }
  renderTabs();
  renderFilters();
  const main = document.getElementById("view");
  main.replaceChildren();
  tipEl().style.display = "none";
  renderToken += 1;
  ROUTES[state.view](main, renderToken);
}

async function init() {
  const [source, range, options] = await Promise.all([
    fetch("/api/source").then(r => r.json()).catch(() => ({})),
    api("meta_range"),
    api("meta_options"),
  ]);
  const r = records(range)[0];
  if (r && r.first_day) { meta.first = r.first_day; meta.last = r.last_day; }
  for (const o of records(options)) (meta.options[o.filter] ||= []).push(o.value);
  document.getElementById("source").textContent = [source.source, meta.first ? `${meta.first} to ${meta.last} (UTC)` : "No interactions synced yet"].filter(Boolean).join(" · ");

  const form = document.getElementById("filters");
  form.addEventListener("change", e => {
    const key = e.target.name;
    if (!key) return;
    location.hash = here({ [key]: e.target.value });
  });
  document.getElementById("clear-filters").addEventListener("click", () => {
    const { start, end, plugin, conversation_id } = state.params;
    location.hash = href(state.view, { start, end, plugin, conversation_id });
  });
  window.addEventListener("hashchange", route);
  let timer;
  window.addEventListener("resize", () => { clearTimeout(timer); timer = setTimeout(route, 200); });
  route();
}

init();
