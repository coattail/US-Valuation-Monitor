import { snapshotPercentile, snapshotBadge, regimeFromPercentile, regimeLabel } from "./valuation-policy.js?v=20261212";

const paths = {
  grid: "M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z",
  list: "M4 5h1m4 0h11M4 12h1m4 0h11M4 19h1m4 0h11",
  compare: "M4 20V10h5v10z M15 20V4h5v16z",
  trend: "M3 4v16h18M6 14l5-6 4 4 6-7",
  settings: "M10 3h4l.7 2.4 2 .9L19 5.2l2 3.5-1.9 1.8v3l1.9 1.8-2 3.5-2.3-1.1-2 .9L14 21h-4l-.7-2.4-2-.9L5 18.8l-2-3.5 1.9-1.8v-3L3 8.7l2-3.5 2.3 1.1 2-.9z M15.3 12a3.3 3.3 0 1 0-6.6 0 3.3 3.3 0 1 0 6.6 0",
  down: "m6 9 6 6 6-6",
  info: "M21 12a9 9 0 1 1-18 0 9 9 0 1 1 18 0M12 11v5m0-9v.2",
  close: "M6 6l12 12M6 18 18 6",
  search: "M17 10a7 7 0 1 1-14 0 7 7 0 1 1 14 0m-2 5 6 6",
  sort: "M8 4v16l-4-4M16 20V4l4 4",
  star: "m12 2 3.1 6.4 7 1-5 5 1.1 7L12 18l-6.2 3.4 1.1-7-5-5 7-1z",
  check: "m5 12 4 4 10-10",
  plus: "M5 12h14M12 5v14",
  calendar: "M4 5h16v16H4zM8 3v4m8-4v4M4 10h16",
  open: "M6 18 18 6M7 6h11v11",
};
const icon = name => `<svg aria-hidden="true" width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.8" stroke-linecap="round" stroke-linejoin="round"><path d="${paths[name]}"/></svg>`;
const escape = value => String(value).replaceAll("&", "&amp;").replaceAll("<", "&lt;").replaceAll(">", "&gt;").replaceAll('"', "&quot;");
const byId = id => document.getElementById(id);
const number = n => Number.isFinite(n) ? n.toFixed(2) : "—";
const bandOf = row => regimeFromPercentile(snapshotPercentile(row));
const bands = ["low", "neutral", "high", "unavailable"];

export function distribution(rows) {
  const counts = { low: 0, neutral: 0, high: 0, unavailable: 0 };
  for (const row of rows) counts[bandOf(row)]++;
  return counts;
}

export function numericSort(a, b, ascending) {
  if (!Number.isFinite(a)) return Number.isFinite(b) ? 1 : 0;
  if (!Number.isFinite(b)) return -1;
  return ascending ? a - b : b - a;
}

// Keep missing sessions visible and avoid drawing through long gaps in coverage.
export function trendSeries(points, years) {
  const end = new Date(points.at(-1)?.date);
  if (!Number.isFinite(end.getTime())) return [];
  end.setUTCFullYear(end.getUTCFullYear() - years);
  const data = [];
  for (const { date, pe_ttm } of points) {
    const ts = Date.parse(date);
    if (!Number.isFinite(ts) || ts < end.getTime()) continue;
    const prev = data.at(-1)?.[0];
    if (ts - prev > 7 * 86400000) data.push([prev + 86400000, null]);
    data.push([ts, Number.isFinite(pe_ttm) ? pe_ttm : null]);
  }
  return data;
}

function plotTrend(chart, data, years) {
  const narrow = chart.getWidth() < 460;
  const valid = data.filter(([, value]) => value !== null);
  const last = valid.at(-1);
  const label = { color: "#91a0b4", fontSize: 11, hideOverlap: true };
  const mint = "#50e5c1";
  chart.setOption({
    animation: false, useUTC: true,
    grid: { left: 4, right: 12, top: 12, bottom: 4, containLabel: true },
    tooltip: {
      trigger: "axis", confine: true, backgroundColor: "#13202f", borderColor: "#37455b",
      textStyle: { color: "#f2f5fa", fontSize: 12 },
      axisPointer: { lineStyle: { color: mint, type: "dashed" } },
      formatter: items => items.map(({ data: [ts, pe] }) =>
        `${new Date(ts).toISOString().slice(0, 10)}<br>PE (TTM)　<b>${number(pe)}</b>`).join(""),
    },
    xAxis: {
      type: "time", min: "dataMin", max: "dataMax", axisTick: { show: false },
      splitNumber: narrow ? 4 : 7, axisLine: { show: false },
      axisLabel: { ...label, margin: 12, formatter: ts => {
        const date = new Date(ts).toISOString();
        return years >= 5 && date.slice(5, 7) === "01" ? date.slice(0, 4) : date.slice(0, 7).replace("-", ".");
      } },
    },
    yAxis: {
      type: "value", scale: true, splitNumber: 4, axisLabel: { ...label, margin: 14 },
      splitLine: { lineStyle: { type: "dashed", color: "#2a3443" } },
    },
    series: [{
      type: "line", data, showSymbol: valid.length === 1, symbol: "circle", symbolSize: 6,
      itemStyle: { color: mint }, lineStyle: { width: 2, color: mint },
      areaStyle: { color: { type: "linear", x: 0, y: 0, x2: 0, y2: 1, colorStops: [
        { offset: 0, color: "#32debd62" }, { offset: 1, color: "#32debd02" },
      ] } },
      markPoint: { silent: true, symbol: "circle", symbolSize: 8, label: { show: false },
        itemStyle: { color: mint, borderWidth: 5, borderColor: "#50e5c130" }, data: [{ coord: last }] },
    }],
  }, true);
}

function initTrend({ ensureIndexSeriesLoaded, ensureEchartsLoaded, openDetailIndex }) {
  const picker = byId("trend-select");
  const plot = byId("trend-plot");
  const status = byId("plot-status");
  let chart, rows, request = 0, years = 1, data = [];
  const draw = () => {
    if (!plot.clientWidth || !chart) return;
    chart.resize({ width: plot.clientWidth, height: plot.clientHeight });
    if (data.length) plotTrend(chart, data, years);
  };
  new ResizeObserver(draw).observe(plot);

  async function load() {
    const token = ++request;
    const row = rows.find(item => item.indexId === picker.value);
    chart?.clear();
    data = [];
    plot.setAttribute("aria-label", "市盈率历史走势");
    status.hidden = false;
    status.textContent = "正在加载走势…";
    if (!row) { status.textContent = "暂无标的"; return; }
    const name = byId("trend-name");
    name.textContent = row.displayName;
    name.title = row.displayName;
    const quote = byId("trend-quote");
    quote.innerHTML = `<strong>${number(row.pe_ttm)}<small>${Number.isFinite(row.pe_ttm) ? "×" : ""}</small></strong>
      <span>PE (TTM)</span>${snapshotBadge(row)}<button type="button">查看详情 ${icon("open")}</button>`;
    quote.querySelector("button").onclick = () => openDetailIndex(row.indexId);
    try {
      const [dataset, echarts] = await Promise.all([ensureIndexSeriesLoaded(row.indexId), ensureEchartsLoaded()]);
      if (token !== request) return;
      data = trendSeries(dataset?.points || [], years);
      const last = data.findLast(([, value]) => value !== null);
      if (!last) {
        data = [];
        status.textContent = "所选区间暂无 PE 数据";
        return;
      }
      const asOf = row.peDate || new Date(last[0]).toISOString().slice(0, 10);
      quote.querySelector("span").textContent = `PE (TTM) · ${asOf}`;
      plot.setAttribute("aria-label", `${row.displayName} 近 ${years} 年 PE 走势，最新值 ${number(last[1])}，截至 ${asOf}`);
      status.hidden = true;
      chart ||= echarts.init(plot, null, { renderer: "canvas", width: plot.clientWidth || 600, height: plot.clientHeight || 178 });
      draw();
    } catch {
      if (token !== request) return;
      status.innerHTML = '<button type="button">走势加载失败，点击重试</button>';
      status.querySelector("button").onclick = load;
    }
  }
  picker.onchange = load;
  const periods = document.querySelectorAll("[data-years]");
  for (const button of periods) button.onclick = () => {
    years = Number(button.dataset.years);
    for (const option of periods) option.setAttribute("aria-pressed", String(button === option));
    load();
  };
  return nextRows => {
    if (rows === nextRows) return;
    rows = nextRows;
    const selected = picker.value;
    picker.replaceChildren(...rows.map(r => new Option(`${r.displayName} · ${r.symbol}`, r.indexId)));
    if (rows.some(r => r.indexId === selected)) picker.value = selected;
    load();
  };
}

function drawDistribution(rows, active) {
  const counts = distribution(rows);
  const total = rows.length;
  let offset = 0;
  const arcs = [];
  for (const band of bands) {
    const n = counts[band];
    if (!n) continue;
    const length = 100 * n / total;
    const arc = n === total ? 100 : Math.max(length * .6, length - 1.7);
    arcs.push(`<circle class="${band}" data-band="${band}" cx="60" cy="60" r="51" fill="none"
      pathLength="100" stroke-dasharray="${arc} 100" stroke-dashoffset="${-offset}" />`);
    offset += length;
  }
  byId("ring").innerHTML = `<svg viewBox="0 0 120 120" aria-hidden="true">${arcs.join("")}</svg>
    <div><strong>${total}</strong>覆盖数量</div>`;
  const legend = byId("bands");
  for (const key of bands) {
    const button = legend.querySelector(`[data-band="${key}"]`);
    button.hidden = key === "unavailable" && !counts[key] && active !== key;
    button.disabled = !counts[key] && active !== key;
    button.setAttribute("aria-pressed", String(key === active));
    button.innerHTML = `<i class="${key}"></i>${regimeLabel(key)}<b>${counts[key]}</b><span>${total ? (counts[key] * 100 / total).toFixed(1) : "0"}%</span>`;
  }
}

function action(row, key, label, glyph, selected) {
  return `<button type="button" class="row-action" data-card-action="${key}" aria-pressed="${selected}"
    aria-label="${label} ${escape(row.displayName)}" title="${label}">${icon(glyph)}</button>`;
}

function renderRow(row, state, latest, { logoUrl, typeLabel, fmtMarketCap, fmtPct }) {
  const pct = snapshotPercentile(row);
  const watch = state.watchlist.includes(row.indexId);
  const compare = state.compare.indexIds.includes(row.indexId);
  const change = row.pe_ttm_change_1y;
  const name = escape(row.displayName);
  const ticker = escape(row.symbol);
  const stamp = date => date && date < latest ? `<small>截至 ${escape(date)}</small>` : "";
  const field = (key, label, value, extra = "") =>
    `<div class="cell ${key}"><span>${label}</span><b>${value}</b>${extra}</div>`;
  const mark = logoUrl
    ? `<img class="company-logo" src="${escape(logoUrl(row.symbol))}" width="34" height="34" loading="lazy" alt="">`
    : `<span class="index-mark" aria-hidden="true">${ticker}</span>`;
  const pctText = pct === null ? "—" : fmtPct(pct, 1);
  const bar = pct === null ? "" : `<i style="--progress:${pct * 100}%"></i>`;
  const growth = Number.isFinite(change) && Number.isFinite(row.pe_ttm)
    ? `${change > 0 ? "+" : ""}${(change * 100).toFixed(1)}%` : "—";
  return `<article class="snapshot-card ${bandOf(row)}" data-index-id="${escape(row.indexId)}">
    <button type="button" class="asset-name" data-card-action="detail" title="${name}" aria-label="查看 ${name} 估值详情">
      ${mark}<span><strong>${name}</strong><small>${logoUrl ? ticker + " · " : ""}${typeLabel(row)}</small></span>
    </button>
    ${field("ttm", "PE (TTM)", number(row.pe_ttm), stamp(row.peDate || row.date))}
    ${field("forward", "预期 PE", number(row.pe_forward), stamp(row.date))}
    ${field("pb", "PB", number(row.pb), stamp(row.pbDate || row.date))}
    ${logoUrl ? field("peg", "PEG", number(row.peg)) + field("cap", "市值 (USD)", fmtMarketCap(row.marketCap)) : ""}
    ${field("change", "PE 年变化", `<em class="${change > 0 ? "up" : change < 0 ? "down" : ""}">${growth}</em>`)}
    ${field("position", "十年分位", pctText, bar)}
    ${snapshotBadge(row, "PE 暂无")}
    <div class="row-actions">
      ${action(row, "watch", watch ? "移出自选" : "加入自选", "star", watch)}
      ${action(row, "compare", compare ? "移出对比" : "加入对比", compare ? "check" : "plus", compare)}
    </div>
  </article>`;
}

function renderHead(sort, company) {
  const heading = (key, label) => {
    const active = sort.startsWith(key + "_");
    const ascending = active && sort.endsWith("_asc");
    return `<button type="button" data-sort="${key}_${active && !ascending ? "asc" : "desc"}"
      class="${active ? "sorted" : ""}">${label} ${active ? (ascending ? "↑" : "↓") : icon("sort")}</button>`;
  };
  return `<div class="list-head"><span>${company ? "企业" : "指数"}名称</span>${heading("pe", "PE (TTM)")}
    <span>预期 PE</span>${heading("pb", "PB")}${company ? "<span>PEG</span><span>市值 (USD)</span>" : ""}
    <span>PE 年变化</span>${heading("percentile", "十年分位")}<span>估值状态</span><span>自选 / 对比</span></div>`;
}

export function initDashboard(options) {
  const { state, renderOverview, clearOverviewFilters, toggleCompareSelection, openDetailIndex, toggleWatch } = options;
  const grid = byId("snapshot-grid");
  const company = Boolean(options.logoUrl);
  const sort = byId("overview-sort-select");
  const search = byId("overview-search");
  const trend = initTrend(options);
  const legend = byId("bands");
  const filter = document.querySelector(".filter-state");
  const method = byId("method-dialog");
  const layouts = document.querySelectorAll("[data-layout]");
  const defaultSort = company ? "market_cap_desc" : "attention";
  let lastRows, latest;
  grid.classList.toggle("companies", company);
  document.querySelectorAll("[data-icon]").forEach(el => el.insertAdjacentHTML("afterbegin", icon(el.dataset.icon)));
  document.querySelector(".method").onclick = () => method.showModal();
  method.addEventListener("click", event => {
    if (event.target !== method) return;
    const rect = method.getBoundingClientRect();
    if (event.clientX < rect.left || event.clientX > rect.right ||
        event.clientY < rect.top || event.clientY > rect.bottom) method.close();
  });
  function layout(value) {
    grid.dataset.mode = value === "cards" ? "cards" : "list";
    for (const btn of layouts) btn.setAttribute("aria-pressed", String(grid.dataset.mode === btn.dataset.layout));
  }
  layout(localStorage.getItem("usvm-layout"));
  for (const btn of layouts) btn.onclick = () => {
    layout(btn.dataset.layout);
    localStorage.setItem("usvm-layout", btn.dataset.layout);
  };

  document.addEventListener("keydown", event => {
    if (event.key !== "/" || event.altKey || event.metaKey || event.ctrlKey || event.isComposing ||
        event.target.matches("input,select,textarea,[contenteditable]") || method.open ||
        !byId("view-overview").classList.contains("is-active")) return;
    event.preventDefault();
    search.focus();
    search.select();
  });
  legend.innerHTML = bands.map(key => `<button type="button" data-band="${key}"></button>`).join("");
  function chooseBand(event) {
    const band = event.target.closest("[data-band]")?.dataset.band;
    if (!band) return;
    state.overview.band = state.overview.band === band ? "" : band;
    state.overview.visibleCount = 20;
    renderOverview();
  }
  legend.onclick = chooseBand;
  byId("ring").onclick = chooseBand;

  grid.addEventListener("error", event => {
    if (event.target.matches(".company-logo")) event.target.hidden = true;
  }, true);
  grid.addEventListener("click", event => {
    const header = event.target.closest("[data-sort]");
    if (header) {
      sort.value = header.dataset.sort;
      sort.dispatchEvent(new Event("change"));
      grid.querySelector(".sorted")?.focus({ preventScroll: true });
      return;
    }
    if (event.target.closest("[data-reset]")) {
      clearOverviewFilters();
      search.focus();
      return;
    }
    const card = event.target.closest(".snapshot-card");
    if (!card) return;
    const id = card.dataset.indexId;
    const action = event.target.closest("[data-card-action]")?.dataset.cardAction;
    if (action === "watch") toggleWatch(id);
    else if (action === "compare") toggleCompareSelection(id, !state.compare.indexIds.includes(id));
    else { openDetailIndex(id); return; }
    renderOverview();
    const replacement = grid.querySelector(`[data-index-id="${CSS.escape(id)}"] [data-card-action="${action}"]`);
    (replacement || document.querySelector('.filter-chip[aria-pressed="true"]'))?.focus({ preventScroll: true });
  });

  function filterRows(rows) {
    if (lastRows !== state.snapshotRows) {
      lastRows = state.snapshotRows;
      latest = lastRows.reduce((max, row) => row.date > max ? row.date : max, "");
      byId("snapshot-date").innerHTML = latest ? `${icon("calendar")}${escape(latest)}` : "";
      trend(lastRows);
    }
    const { group, search, band, sort: sortOrder } = state.overview;
    drawDistribution(rows, band);
    const labels = [
      group !== "all" && byId("overview-group-filter").selectedOptions[0]?.textContent,
      search.trim() && `“${search.trim()}”`, band && regimeLabel(band),
      sortOrder !== defaultSort && sort.selectedOptions[0]?.textContent,
    ].filter(Boolean);
    filter.hidden = !labels.length;
    filter.querySelector("span").textContent = labels.join("  /  ");
    return band ? rows.filter(row => bandOf(row) === band) : rows;
  }
  function render(rows) {
    grid.innerHTML = rows.length ? renderHead(state.overview.sort, company)
      + rows.map(row => renderRow(row, state, latest, options)).join("")
      : `<div class="empty-state" role="status"><strong>没有匹配结果</strong>
          <p>尝试其他名称、代码或估值区间。</p><button type="button" class="btn ghost" data-reset>查看全部</button></div>`;
  }
  return { filterRows, render };
}

// Keep history local to this document. The browser can return to the same
// filtered list without refetching data or losing the current comparison.
export function initViewNavigation({ state, renderOverview, renderDetail, renderCompareCharts, renderSettings }) {
  const views = { overview: renderOverview, detail: renderDetail, compare: renderCompareCharts, settings: renderSettings };
  const buttons = document.querySelectorAll(".tab[data-view]");
  let current = "overview";
  let listY = 0;
  function activate(view, push = true) {
    if (!state.dataset || !Object.hasOwn(views, view)) return;
    if (push && current === view) return;
    if (current === "overview") listY = window.scrollY;
    if (push && current !== view) history.pushState({ view }, "");
    current = view;
    state.runtime.detailRenderToken++;
    state.runtime.compareRenderToken++;
    for (const button of buttons) {
      const active = button.dataset.view === view;
      button.classList.toggle("is-active", active);
      button.setAttribute("aria-pressed", String(active));
      byId(button.getAttribute("aria-controls")).classList.toggle("is-active", active);
    }
    views[view]();
    window.scrollTo(0, view === "overview" ? listY : 0);
  }
  for (const button of buttons) button.addEventListener("click", () => activate(button.dataset.view));
  window.addEventListener("popstate", event => activate(event.state?.view || "overview", false));
  return activate;
}
