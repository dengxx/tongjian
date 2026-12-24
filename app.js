/* 舆地通鉴 · Pipeline 看板
 * 数据源（W18/W19 实时通道）：
 *   ① GitHub API 取 live 分支 head sha（匿名配额 60 次/小时/IP → 按 x-ratelimit-remaining/reset 预算自适应，≥5 分钟查一次）
 *      https://api.github.com/repos/dengxx/tongjian/git/ref/heads/live?cb=<rand>
 *      （不加随机 query 时 GitHub 服务端会缓存该端点响应 ≤60s，实测加 ?cb= 后即时返回新提交 sha）
 *   ② 用不可变 commit sha 取 raw 纯 JSON（分支 URL 被 raw CDN 缓存约 5 分钟且各边缘不一致 → 必须走 sha URL）：
 *      https://raw.githubusercontent.com/dengxx/tongjian/<sha>/data/pipeline_status.json
 *      https://raw.githubusercontent.com/dengxx/tongjian/<sha>/data/pipeline_history.json
 *   ③ tools/publish_live.py 每 10 分钟检查快照（W19 与发布循环同节奏）、有变化就 amend+force 推到站点仓 live 分支（单滚动提交，不触发 Pages 构建）。
 *   端到端新鲜度：live 推送每 10 分钟 + 发现新提交 ≤5 分钟 → 约 10–15 分钟级；配额耗尽/网络失败时保留上次画面并标「重连中」，超 30 分钟回退静态兜底。
 * 静态兜底：同源 data/pipeline_status.js / pipeline_history.js（Pages main 由 publish_site.py 每 10 分钟发布）。
 * 兼容 schema v2（schema/kpis/stages/events/lines）与旧键（L0_catalog…lines_active）降级。
 * 全部动态文本走 textContent，防注入。
 */
"use strict";

var REFRESH_MS = 15000;          // W18：页面 tick（到点且配额预算允许时才查 GitHub API 拿新 sha）
var STALE_MS = 45 * 60 * 1000;   // 静态兜底（Pages main 10 分钟发布 + 部署延迟）超过 45 分钟算过期
var UPDATE_NOTE = "实时通道约 10–15 分钟级（推送与发布循环同节奏每 10 分钟，页面 ≤5 分钟发现新提交）+ 静态兜底每 10 分钟发布";
var LIVE_SHA_API = "https://api.github.com/repos/dengxx/tongjian/git/ref/heads/live";
var LIVE_RAW_BASE = "https://raw.githubusercontent.com/dengxx/tongjian/";
var LIVE_MIN_GAP_MS = 20000;         // API 两次请求最小间隔
var LIVE_MAX_GAP_MS = 300000;        // API 轮询间隔下限（W19：推送 10 分钟一次，5 分钟查新足够；配额紧张时更久）
var LIVE_STALE_MS = 30 * 60 * 1000;  // 实时源超过 30 分钟没更新（≈3 个推送周期）→ 标“实时源滞后”，随后切静态兜底
var STAGE_ORDER = ["L0_radar", "L1_fetch", "L2_archive", "L3_ingest",
  "L4_extract", "L5_material", "L6_publish", "V_verify"];
var STAGE_LABEL = {
  L0_radar: "雷达", L1_fetch: "采集", L2_archive: "归档", L3_ingest: "入库",
  L4_extract: "抽取", L5_material: "素材/考据", L6_publish: "产出/发布", V_verify: "验证"
};
var STATE_LABEL = {
  running: "运行中", ok: "正常", warn: "告警",
  blocked: "受阻", manual: "人工驱动", idle: "空闲"
};
var KPI_DEFS = [
  { key: "books", label: "古籍 · 部" },
  { key: "chars", label: "字符总量" },
  { key: "passages", label: "段落" },
  { key: "mentions", label: "地名提及" },
  { key: "evidence", label: "证据链" },
  { key: "material_verified", label: "素材已核" },
  { key: "material_active", label: "已收录素材" },
  { key: "material_total", label: "素材池总量" },
  { key: "material_s", label: "S+A 级素材" },
  { key: "research", label: "研究稿" },
  { key: "verify_ok", label: "验证通过" }
];
var HIST_SERIES = [
  { key: "books", label: "古籍（部）", color: "#5b9dff" },
  { key: "evidence", label: "证据链", color: "#45c07d" },
  { key: "material_verified", label: "素材已核", color: "#e6b455" },
  { key: "material_active", label: "已收录素材", color: "#7be0b0" }
];
/* W13 趋势区大图序列（从 pipeline_history.js k 键取；旧数据缺键自动跳过） */
var TREND_SERIES = [
  { key: "books", label: "古籍（部）", color: "#5b9dff" },
  { key: "chars", label: "字符总量", color: "#4cc9f0" },
  { key: "passages", label: "段落", color: "#39b8a0" },
  { key: "mentions", label: "地名提及", color: "#9a8cff" },
  { key: "evidence", label: "证据链", color: "#45c07d" },
  { key: "material_verified", label: "素材已核", color: "#e6b455" },
  { key: "material_active", label: "已收录素材", color: "#7be0b0" },
  { key: "material_total", label: "素材池总量", color: "#d98f4e" },
  { key: "research", label: "研究稿", color: "#f072a8" }
];
var TREND_RANGE_S = { "12h": 12 * 3600, "24h": 24 * 3600, "all": null };
var gTrendRange = "all";

var gPipe = null;          // 最近一次成功加载的 window.PIPELINE
var gHist = null;
var gLoadOk = false;       // 本轮 status.js 是否加载成功
var gLoadErr = false;      // 是否出现加载失败（网络/404）
var gLastTopTs = null;     // 事件流上次首条 ts（新事件高亮用）
var gPrevSamples = null;   // 上一轮 history 样本数（KPI 趋势）
var gLive = false;         // W18：当前展示的数据是否来自实时通道（false=静态兜底）
var gLiveErr = false;      // 最近一次实时 fetch 是否失败（重连中提示）
var gLiveFailAt = 0;       // 实时通道连续失败起点（epoch ms）
var gLastFallbackMs = 0;   // 上次静态兜底加载时刻（节流）
var gLiveSha = null;       // 当前展示数据对应的 live 分支 commit sha
var gLiveNextAt = 0;       // 下次允许请求 GitHub API 的时刻（按配额预算推算）

/* ---------- W19c token 门：站点数据全量 AES-256-GCM 密文，持 token 者本地解密 ----------
 * token 生成：python tools/site_crypto.py --gen-token（写入 data/secrets/site_admin_token.txt，不入仓）。
 * 密钥派生：SHA-256(token) 32B → AES-GCM decrypt-only Key；密文格式 {"v":1,"enc":"<b64(iv||ct)>"}
 * 或 js 侧 window.__ENC_<NAME>="<b64>"。无 token / 错 token：页面显示假 404 或「连接失败」，拿不到业务数据。
 */
var ADMIN_LS = "ytj_admin_token";
var ADMIN_TOKEN_RE = /^ytj_[0-9a-fA-F]{8,64}$/;
var gAesKey = null;        // 解锁后的 CryptoKey(AES-GCM)；null = 门未过，不发起任何数据请求

function gateHasCrypto() {
  return !!(window.crypto && window.crypto.subtle && window.crypto.subtle.importKey
    && window.crypto.subtle.decrypt && window.TextEncoder);
}
function gateTokenFromUrl() {
  var m = location.search.match(/[?&]t=(ytj_[0-9a-fA-F]{8,64})/) || location.hash.match(/t=(ytj_[0-9a-fA-F]{8,64})/);
  return m ? m[1] : "";
}
function gateStoredToken() {
  try { var t = localStorage.getItem(ADMIN_LS); return t || ""; } catch (e) { return ""; }
}
function gateSaveToken(t) { try { localStorage.setItem(ADMIN_LS, t); } catch (e) { /* 隐私模式忽略 */ } }
function gateDeriveKey(token) {
  return crypto.subtle.digest("SHA-256", new TextEncoder().encode(token)).then(function (kd) {
    return crypto.subtle.importKey("raw", kd, { name: "AES-GCM" }, false, ["decrypt"]);
  });
}
function decryptJson(b64) {
  var bin = atob(String(b64));
  var raw = new Uint8Array(bin.length);
  for (var i = 0; i < bin.length; i++) raw[i] = bin.charCodeAt(i);
  if (raw.length < 13) throw new Error("bad ciphertext");
  return crypto.subtle.decrypt({ name: "AES-GCM", iv: raw.slice(0, 12) }, gAesKey, raw.slice(12))
    .then(function (pt) { return JSON.parse(new TextDecoder().decode(pt)); });
}
/* live 通道：fetchJSON 返回 {"v":1,"enc":...} → 解密出业务 JSON（兼容明文旧数据） */
function fetchEncJSON(url) {
  return fetchJSON(url).then(function (j) {
    if (j && typeof j.enc === "string") return decryptJson(j.enc);
    return j;
  });
}
/* 静态兜底 / 图鉴：loadScriptOnce 后读 window.__ENC_<name> 密文串（兼容明文全局变量） */
function readEncGlobal(name) {
  var enc = window["__ENC_" + name];
  if (typeof enc === "string") return decryptJson(enc);
  return Promise.resolve(window[name] || null);
}
function gateSetup() {
  var g = $("gate");
  if (!g) return Promise.resolve(false);
  g.classList.remove("hidden");
  var box = $("gatePass"), btn = $("gateGo");
  function tryToken() {
    var t = (box && box.value || "").trim();
    if (!ADMIN_TOKEN_RE.test(t) || !gateHasCrypto()) { if (box) { box.value = ""; box.focus(); } return; }
    gateDeriveKey(t).then(function (k) {
      gAesKey = k;
      gateSaveToken(t);
      g.classList.add("hidden");
      bootData();
    }).catch(function () { if (box) { box.value = ""; box.focus(); } });
  }
  if (btn) btn.addEventListener("click", tryToken);
  if (box) box.addEventListener("keydown", function (ev) { if (ev.key === "Enter") tryToken(); });
  return Promise.resolve(false);
}
function gateInit() {
  var g = $("gate");
  if (!g) return Promise.resolve(true);          // 无门元素（理论上 index 之外不引用本文件）直接放行
  var t = gateTokenFromUrl();
  if (t) {                                       // ?t= / #t= 注入 → 存下并从地址栏抹掉
    gateSaveToken(t);
    try {
      history.replaceState(null, "", location.pathname
        + location.search.replace(/([?&])t=[^&]+/g, function (_, p) { return p === "?" ? "?" : ""; })
        + location.hash.replace(/t=[^&]+/g, ""));
    } catch (e) { /* 无视 */ }
    t = "";
  }
  t = t || gateStoredToken();
  if (!ADMIN_TOKEN_RE.test(t) || !gateHasCrypto()) return gateSetup();
  return gateDeriveKey(t).then(function (k) {
    gAesKey = k;
    g.classList.add("hidden");
    return true;
  }).catch(function () { return gateSetup(); });
}
function bootData() {
  /* W18 缓存 sha 先秒出（raw sha URL 不可变可缓存），再按配额预算走 API 流程 */
  try {
    var cached = localStorage.getItem("ytj_live_sha");
    if (cached && /^[0-9a-f]{40}$/.test(cached)) fetchLiveSha(cached).catch(function () { });
  } catch (e) { /* 隐私模式忽略 */ }
  loadLiveData().then(loadMaterials);
}

function $(id) { return document.getElementById(id); }
function setText(el, s) { if (el) el.textContent = (s === null || s === undefined) ? "" : String(s); }
function fmtNum(n) {
  if (typeof n !== "number" || !isFinite(n)) return "—";
  return n.toLocaleString("en-US");
}
function parseTs(s) {
  if (!s || typeof s !== "string") return null;
  var m = s.match(/^(\d{4})-(\d{2})-(\d{2})[ T](\d{2}):(\d{2}):(\d{2})/);
  if (!m) return null;
  return new Date(+m[1], +m[2] - 1, +m[3], +m[4], +m[5], +m[6]);
}
function fmtRel(tsStr, nowMs) {
  var d = parseTs(tsStr);
  if (!d || isNaN(d.getTime())) return tsStr ? String(tsStr) : "—";
  var diff = Math.max(0, (nowMs !== undefined ? nowMs : Date.now()) - d.getTime());
  if (diff < 60 * 1000) return Math.floor(diff / 1000) + " 秒前";
  if (diff < 3600 * 1000) return Math.floor(diff / 60 / 1000) + " 分钟前";
  if (diff < 86400 * 1000) return Math.floor(diff / 3600 / 1000) + " 小时前";
  return Math.floor(diff / 86400 / 1000) + " 天前";
}
function el(tag, cls, text) {
  var e = document.createElement(tag);
  if (cls) e.className = cls;
  if (text !== undefined && text !== null) e.textContent = String(text);
  return e;
}

/* ---------- 数据加载 ---------- */
function loadScriptOnce(src) {
  return new Promise(function (resolve, reject) {
    var s = document.createElement("script");
    s.dataset.dshData = "1";
    s.src = src + "?t=" + Date.now();      // 缓存击穿
    s.onload = function () { resolve(); };
    s.onerror = function () { reject(new Error("load failed: " + src)); };
    document.head.appendChild(s);
    // 清理旧的数据 script，防止 head 无限增长
    var olds = document.querySelectorAll("script[data-dsh-data='1']");
    for (var i = 0; i < olds.length - 1; i++) olds[i].remove();
  });
}
function loadData() {
  gPipe = null; gHist = null; gLoadOk = false; gLoadErr = false; gLive = false;
  /* W13：分两段加载——快照到手先渲染整页，历史随后补渲染（KPI 迷你线/趋势区），互不阻塞 */
  return loadScriptOnce("data/pipeline_status.js").then(function () {
    /* W19c：数据是 AES-GCM 密文（window.__ENC_PIPELINE_STATUS）；明文旧格式兜底 */
    return readEncGlobal("PIPELINE").then(function (p) {
      gPipe = p;
      gLoadOk = !!gPipe;
    }).catch(function () { gLoadErr = true; });
  }).catch(function () {
    gLoadErr = true;
  }).then(function () {
    renderAll();                       // 第一段：不等历史
    return loadScriptOnce("data/pipeline_history.js").then(function () {
      return readEncGlobal("PIPELINE_HISTORY").then(function (h) { gHist = h; });
    }).catch(function () {
      gHist = null;                    // 历史缺失不阻塞、不报错
    }).then(function () {
      var nowMs = Date.now();
      renderKpis(nowMs);               // 第二段：历史相关区块
      renderHistory();
      renderTrends();
      renderFooter();
    });
  });
}

/* ---------- W18：实时通道（GitHub API 解析 live 分支 head sha → raw 按 sha 取数） ---------- */
function fetchJSON(url) {
  return fetch(url, { cache: "no-store" }).then(function (r) {
    if (!r.ok) throw new Error("HTTP " + r.status);
    return r.json();
  });
}
/* 用不可变 commit sha 取 live 分支数据（sha URL 首取 MISS 即最新；旧 sha 内容永远不变，可安全缓存） */
function fetchLiveSha(sha) {
  return Promise.all([
    fetchEncJSON(LIVE_RAW_BASE + sha + "/data/pipeline_status.json"),
    fetchEncJSON(LIVE_RAW_BASE + sha + "/data/pipeline_history.json").catch(function () { return null; })
  ]).then(function (res) {
    var p = res[0], h = res[1];
    if (!p || typeof p !== "object" || !p.updated || !Array.isArray(p.stages)) throw new Error("bad live payload");
    gPipe = p;
    gHist = h || gHist || null;
    gLive = true; gLiveErr = false; gLoadOk = true; gLoadErr = false; gLiveFailAt = 0;
    gLiveSha = sha;
    try { localStorage.setItem("ytj_live_sha", sha); } catch (e) { /* 隐私模式忽略 */ }
    renderAll();
    return true;
  });
}
/* 查询 live 分支 head（按 x-ratelimit-remaining/reset 自适应间隔：≥5 分钟/次，留 3 次余量；配额尽 → 等 reset） */
function liveNextPollDelay(r) {
  var now = Date.now(), delay = LIVE_MAX_GAP_MS;
  var rem = parseInt(r.headers.get("x-ratelimit-remaining"), 10);
  var reset = parseInt(r.headers.get("x-ratelimit-reset"), 10) * 1000;
  if (isFinite(rem) && isFinite(reset) && reset > now) {
    var usable = Math.max(0, rem - 3);
    delay = usable <= 0 ? (reset - now + 2000)
      : Math.max(LIVE_MAX_GAP_MS, Math.floor((reset - now) / usable));
  }
  return Math.max(LIVE_MIN_GAP_MS, delay);
}
function loadLiveData(ts) {
  ts = ts || Date.now();
  if (gLiveNextAt && ts < gLiveNextAt) return Promise.resolve();
  /* ?cb= 随机串击穿 GitHub 服务端 ~60s 响应缓存（实测有效；cache:"no-store" 管浏览器缓存） */
  return fetch(LIVE_SHA_API + "?cb=" + ts + "-" + Math.random().toString(36).slice(2), { cache: "no-store" })
    .then(function (r) {
      gLiveNextAt = Date.now() + liveNextPollDelay(r);
      if (!r.ok) throw new Error("api HTTP " + r.status);
      return r.json();
    })
    .then(function (ref) {
      var sha = ref && ref.object && ref.object.sha;
      if (!sha) throw new Error("bad ref payload");
      if (gLiveSha === sha && gLive) { gLiveErr = false; renderHeader(Date.now()); return null; }
      return fetchLiveSha(sha);
    })
    .catch(function () {
    gLiveErr = true;
    if (!gLiveNextAt || gLiveNextAt < ts + LIVE_MIN_GAP_MS) gLiveNextAt = ts + LIVE_MAX_GAP_MS;
    if (!gLiveFailAt) gLiveFailAt = ts;
    /* 实时不可达：从未成功过 → 立即回退静态；已展示实时数据 → 先保留画面，
       连续失败超过 LIVE_STALE_MS 再切静态兜底（每 REFRESH_MS 重试一次） */
    if (!gLoadOk || (ts - gLiveFailAt >= LIVE_STALE_MS && ts - (gLastFallbackMs || 0) >= REFRESH_MS)) {
      gLastFallbackMs = ts;
      return loadData();
    }
    renderHeader(Date.now());          // 刷新“重连中”提示
    return null;
  });
}

/* ---------- 页头 / 连接态 ---------- */
function renderHeader(nowMs) {
  var conn = $("conn"), connText = $("connText"), updAt = $("updAt");
  conn.className = "conn";
  if (!gLoadOk) {
    conn.classList.add("conn--err");
    setText(connText, gLoadErr ? "连接失败" : "等待数据…");
    setText(updAt, "尚未取到任何快照");
    document.title = "舆地通鉴 · Pipeline（离线）";
    return;
  }
  var updated = gPipe && gPipe.updated;
  var d = parseTs(updated);
  var age = d ? (nowMs - d.getTime()) : NaN;
  var rel = fmtRel(updated, nowMs);
  var connCls, connStr;
  if (!d || isNaN(age) || age < 0) { connCls = "conn--stale"; connStr = "时间戳异常"; }
  else if (gLive) {
    if (age > LIVE_STALE_MS) { connCls = "conn--stale"; connStr = "实时源滞后 · 数据 " + rel + " · 等待恢复"; }
    else { connCls = "conn--ok"; connStr = "实时 · 数据 " + rel + (gLiveErr ? " · 重连中" : " · 约 10 分钟刷新"); }
  }
  else if (age > STALE_MS) { connCls = "conn--stale"; connStr = "静态兜底 · 数据过期 · " + rel; }
  else { connCls = "conn--ok"; connStr = "静态兜底 · 数据 " + rel + " · " + (REFRESH_MS / 1000) + " 秒重试实时源"; }
  conn.classList.add(connCls);
  setText(connText, connStr);
  setText(updAt, "快照 " + (updated || "—"));
  document.title = "舆地通鉴 · Pipeline · " + rel;
}

/* ---------- 降级提示 ---------- */
function renderBanner() {
  var b = $("banner");
  b.textContent = "";
  if (gLoadOk && gPipe && !(gPipe.stages && gPipe.stages.length)) {
    b.classList.remove("hidden");
    setText(b, "当前快照为旧版结构（无 stages 字段），已降级展示基础指标；待 schema v2 快照推送后自动呈现完整 8 阶段视图。");
  } else if (gLoadOk) {
    b.classList.add("hidden");
  } else {
    b.classList.add("hidden");
  }
}

/* ---------- KPI ---------- */
function kpisFromLegacy(p) {
  var l2 = p && p.L2_ingest || {};
  var l3 = p && p.L3_geo || {};
  return {
    books: typeof l2.books === "number" ? l2.books : null,
    chars: typeof l2.chars === "number" ? l2.chars : null,
    mentions: typeof l3.mentions === "number" ? l3.mentions : null,
    evidence: null, passages: null,
    material_verified: null, material_active: null, material_total: null, material_s: null,
    research: null, verify_ok: null
  };
}
function lastSampleK() {
  var s = gHist && gHist.samples;
  if (s && s.length && s[s.length - 1] && s[s.length - 1].k) return s[s.length - 1].k;
  return null;
}
/* history 样本 → [{t, e(epoch 秒), v}]；缺键/非数值样本自动跳过（兼容旧数据） */
function sampleEpoch(s) {
  if (s && typeof s._e === "number") return s._e;
  var d = parseTs(s && s.t);
  return d ? Math.round(d.getTime() / 1000) : null;
}
function histSeries(key, samples) {
  var pts = [];
  (samples || []).forEach(function (s) {
    var kk = s && s.k;
    if (!kk) return;
    var vv = kk[key];
    if (typeof vv === "boolean") vv = vv ? 1 : 0;   /* verify_ok 新契约为布尔，按 0/1 台阶绘制 */
    if (typeof vv === "number") pts.push({ t: s.t, e: sampleEpoch(s), v: vv });
  });
  return pts;
}
function trendColor(key) {
  for (var i = 0; i < TREND_SERIES.length; i++) if (TREND_SERIES[i].key === key) return TREND_SERIES[i].color;
  for (var j = 0; j < HIST_SERIES.length; j++) if (HIST_SERIES[j].key === key) return HIST_SERIES[j].color;
  return "#5b9dff";
}
function renderKpis(nowMs) {
  var row = $("kpiRow");
  row.textContent = "";
  if (!gLoadOk) return;
  var isV2 = gPipe && typeof gPipe.schema === "number" && gPipe.schema >= 2 && gPipe.kpis;
  var k = isV2 ? gPipe.kpis : kpisFromLegacy(gPipe);
  var samples = gHist && Array.isArray(gHist.samples) ? gHist.samples : [];
  var prev = lastSampleK();
  KPI_DEFS.forEach(function (def) {
    var v = k ? k[def.key] : null;
    var card = el("div", "kpi");
    card.appendChild(el("div", "kpi-label", def.label));
    /* verify_ok 是布尔值：fmtNum 只接受 number（旧代码把它显示成 —） */
    var vText = fmtNum(v);
    if (def.key === "verify_ok") {
      vText = (v === true || v === 1) ? "通过" : ((v === false || v === 0) ? "未通过" : "—");
    }
    card.appendChild(el("div", "kpi-value", vText));
    var delta = el("div", "kpi-delta");
    if (prev && typeof prev[def.key] === "number" && typeof v === "number" && v !== prev[def.key]) {
      var diffv = v - prev[def.key];
      delta.classList.add(diffv > 0 ? "up" : "down");
      setText(delta, (diffv > 0 ? "▲ " : "▼ ") + fmtNum(Math.abs(diffv)) + " 较上一采样");
    }
    card.appendChild(delta);
    /* W13：KPI 迷你趋势线（≥2 个历史采样才画；verify_ok 0/1 也画成台阶线） */
    var pts = histSeries(def.key, samples);
    if (pts.length >= 2) {
      var spark = sparkSVG(pts.map(function (p) { return p.v; }),
                           trendColor(def.key), 120, 24, 2.5);
      spark.classList.add("kpi-spark");
      var t0 = fmtAxisT(pts[0].t), t1 = fmtAxisT(pts[pts.length - 1].t);
      var tip = document.createElementNS("http://www.w3.org/2000/svg", "title");
      tip.textContent = def.label + "：" + fmtNum(pts[0].v) + "（" + t0 + "）→ " +
        fmtNum(pts[pts.length - 1].v) + "（" + t1 + "）";
      spark.appendChild(tip);
      spark.setAttribute("aria-label", tip.textContent);
      card.appendChild(spark);
      /* 迷你趋势也带时间轴：左=首个采样，右=最新采样（悬停可看完整起止值与变化） */
      var ax = el("div", "kpi-axis");
      ax.appendChild(el("span", null, t0));
      ax.appendChild(el("span", null, t1));
      card.appendChild(ax);
    }
    row.appendChild(card);
  });
}

/* ---------- 阶段卡片 ---------- */
function sortStages(stages) {
  return stages.slice().sort(function (a, b) {
    var ia = STAGE_ORDER.indexOf(a && a.id), ib = STAGE_ORDER.indexOf(b && b.id);
    if (ia === -1) ia = 99; if (ib === -1) ib = 99;
    return ia - ib;
  });
}
function stageCard(st) {
  var card = el("div", "stage");
  var top = el("div", "stage-top");
  top.appendChild(el("span", "stage-layer", st.layer || (st.id || "").split("_")[0] || "—"));
  top.appendChild(el("span", "stage-name", st.name || STAGE_LABEL[st.id] || st.id || "未知阶段"));
  var state = STATE_LABEL[st.state] ? st.state : "idle";
  var badge = el("span", "badge badge--" + state, STATE_LABEL[state]);
  top.appendChild(badge);
  card.appendChild(top);

  var p = st.progress || null;
  var pct = (p && typeof p.pct === "number") ? Math.max(0, Math.min(100, p.pct)) : null;
  if (pct !== null) {
    var prog = el("div", "prog");
    var bar = el("div", "prog-bar");
    bar.style.width = pct.toFixed(1) + "%";
    prog.appendChild(bar);
    var meta = el("div", "prog-meta");
    meta.appendChild(el("span", null, pct.toFixed(1) + "%"));
    meta.appendChild(el("span", null,
      (p.done !== undefined && p.done !== null ? fmtNum(p.done) : "—") +
      " / " + (p.total !== undefined && p.total !== null ? fmtNum(p.total) : "—") +
      (p.unit ? " " + p.unit : "")));
    card.appendChild(prog);
    card.appendChild(meta);
  }

  if (st.summary) card.appendChild(el("div", "stage-summary", st.summary));

  if (st.metrics && st.metrics.length) {
    var mwrap = el("div", "stage-metrics");
    st.metrics.forEach(function (m) {
      if (!m) return;
      var item = el("span", "m");
      item.appendChild(document.createTextNode((m.label || "—") + " "));
      item.appendChild(el("b", null, m.value !== undefined && m.value !== null ? m.value : "—"));
      mwrap.appendChild(item);
    });
    if (mwrap.childNodes.length) card.appendChild(mwrap);
  }

  var det = st.detail;
  var hasDet = det && (typeof det === "object" && Object.keys(det).length);
  if (hasDet) {
    card.classList.add("clickable");
    var detBox = el("div", "stage-detail hidden");
    Object.keys(det).forEach(function (k) {
      var row = el("div", "d-row");
      row.appendChild(el("span", "d-key", k));
      var v = det[k];
      var vs;
      if (Array.isArray(v)) vs = v.join("、");
      else if (v && typeof v === "object") vs = JSON.stringify(v);
      else vs = String(v);
      row.appendChild(el("span", "d-val", vs.length > 220 ? vs.slice(0, 220) + "…" : vs));
      detBox.appendChild(row);
    });
    card.appendChild(detBox);
    card.appendChild(el("div", "stage-hint", "点击展开/收起详情"));
    card.addEventListener("click", function () { detBox.classList.toggle("hidden"); });
  }

  var foot = el("div", "stage-foot");
  setText(foot, st.updated_at ? "阶段数据更新于 " + fmtRel(st.updated_at, Date.now()) : "");
  card.appendChild(foot);
  if (st && st.id === "L5_material") {
    var jump = el("button", "stage-jump", "查看素材图鉴 →");
    jump.type = "button";
    jump.addEventListener("click", function (ev) {
      if (ev && ev.stopPropagation) ev.stopPropagation();
      var sec = $("materialSection");
      if (sec && sec.scrollIntoView) sec.scrollIntoView({ behavior: "smooth", block: "start" });
    });
    card.insertBefore(jump, foot);
  }
  return card;
}

/* 旧键 → 伪 stages（降级，不白屏） */
function legacyStages(p) {
  var out = [];
  function push(id, layer, state, summary, metrics) {
    out.push({ id: id, name: STAGE_LABEL[id] || id, layer: layer, state: state,
      summary: summary, metrics: metrics, updated_at: p && p.updated, detail: null });
  }
  var l0 = p && p.L0_catalog || {};
  var radar = l0.radar || {};
  var src = l0.sources || {};
  var srcMetrics = Object.keys(src).map(function (k) { return { label: k, value: fmtNum(src[k]) }; });
  push("L0_radar", "L0", radar.covered ? "ok" : "idle",
    "雷达源覆盖 " + (radar.covered || 0) + "/" + (radar.total || 19) +
    "；待处理 " + (radar.pending !== undefined ? radar.pending : "—") + " 条",
    srcMetrics);

  var l1 = p && p.L1_fetch || {};
  var gw = l1.guji_work || {};
  var lines = p && p.lines_active || [];
  push("L1_fetch", "L1", lines.length ? "running" : "idle",
    "古籍队列 done=" + (gw.done || 0) + " queued=" + (gw.queued || 0) +
    " hold=" + (gw.hold || 0) + " 大部头=" + (gw.big || 0) +
    "；活动线 " + lines.length + " 条",
    [{ label: "排队", value: fmtNum(gw.queued) }, { label: "完成", value: fmtNum(gw.done) }]);

  var l2 = p && p.L2_ingest || {};
  push("L3_ingest", "L3", "ok",
    "已入库 " + fmtNum(l2.books) + " 部 / " + fmtNum(l2.chars) + " 字符；入库 worker " + (l2.workers || 0),
    [{ label: "书籍", value: fmtNum(l2.books) }, { label: "字符", value: fmtNum(l2.chars) }]);

  var l3 = p && p.L3_geo || {};
  push("L4_extract", "L4", "warn",
    "旧快照合并视图：地名提及 " + fmtNum(l3.mentions) + "，消歧解析 " + fmtNum(l3.resolved),
    [{ label: "提及", value: fmtNum(l3.mentions) }, { label: "解析", value: fmtNum(l3.resolved) }]);

  var l4 = p && p.L4_engines || {};
  var yange = l4.yange || {};
  var gate = typeof yange.gate === "string" ? yange.gate : "";
  var gateState = gate.indexOf("fail") === 0 ? "blocked" : "warn";
  push("L5_material", "L5", "manual",
    "旧快照无素材分状态；引擎闸门 yange gate = " + (gate || "—"),
    [{ label: "claims", value: fmtNum(yange.claims) }, { label: "闸门", value: gate || "—" }]);

  push("L6_publish", "L6", "warn", "旧快照无发布状态；发布循环由 publish_site.py 推送", []);
  push("V_verify", "V", "warn", "旧快照无验证汇总；待 W1 verify_report 接入", []);
  push("L2_archive", "L2", "warn", "旧快照无归档覆盖数据；待 v2 快照", []);
  return out;
}

function renderStages() {
  var grid = $("stageGrid");
  grid.textContent = "";
  if (!gLoadOk) {
    grid.appendChild(el("div", "ev-empty", "尚未取到快照数据。页面每 " + (REFRESH_MS / 1000) + " 秒重试；若长时间无数据请检查发布循环。"));
    return;
  }
  var stages = (gPipe && Array.isArray(gPipe.stages) && gPipe.stages.length)
    ? sortStages(gPipe.stages)
    : legacyStages(gPipe);
  stages.forEach(function (st) { grid.appendChild(stageCard(st)); });
}

/* ---------- 事件流 ---------- */
function renderEvents() {
  var list = $("eventList");
  var prevTop = gLastTopTs;
  list.textContent = "";
  var evs = (gLoadOk && gPipe && Array.isArray(gPipe.events)) ? gPipe.events.slice(0, 40) : [];
  if (!evs.length) {
    list.appendChild(el("li", "ev-empty", gLoadOk ? "暂无事件（等待调度器写入 pipeline_event）" : "尚未取到快照数据"));
    gLastTopTs = prevTop;
    return;
  }
  var newTop = evs[0] && evs[0].ts;
  var freshCount = (prevTop && newTop && prevTop !== newTop) ? 3 : 0;
  evs.forEach(function (ev, i) {
    if (!ev) return;
    var li = el("li", "ev ev--" + (ev.kind || "info"));
    if (i < freshCount) li.classList.add("fresh");
    li.appendChild(el("span", "ev-ts", (ev.ts || "—").slice(5)));   // 去掉年份，省宽
    li.appendChild(el("span", "ev-stage", ev.stage || "system"));
    li.appendChild(el("span", "ev-msg", ev.message || ""));
    list.appendChild(li);
  });
  gLastTopTs = newTop;
}

/* ---------- 历史趋势 ---------- */
/* history 采样时间兼容两种形态：契约字符串 "YYYY-MM-DD HH:MM:SS" 与 epoch 秒（数字） */
function fmtHistT(t) {
  if (typeof t === "number") {
    var d = new Date(t < 1e12 ? t * 1000 : t); // 秒 / 毫秒都容忍
    if (!isNaN(d.getTime())) {
      function p2(n) { return (n < 10 ? "0" : "") + n; }
      return p2(d.getMonth() + 1) + "-" + p2(d.getDate()) + " " +
        p2(d.getHours()) + ":" + p2(d.getMinutes());
    }
    return String(t);
  }
  return String(t == null ? "" : t);
}
/* KPI 迷你趋势轴用短时间：MM-DD HH:MM（同年省略年份） */
function fmtAxisT(t) {
  var s = fmtHistT(t);
  var m = s.match(/^(?:\d{4}-)?(\d{2}-\d{2})[ T](\d{2}:\d{2})/);
  return m ? (m[1] + " " + m[2]) : s;
}
function sparkSVG(values, color, w, h, pad) {
  pad = pad || 3;
  var n = values.length;
  var min = Math.min.apply(null, values), max = Math.max.apply(null, values);
  if (max === min) { max = min + 1; }
  var pts = values.map(function (v, i) {
    var x = pad + (w - pad * 2) * (n === 1 ? 0.5 : i / (n - 1));
    var y = h - pad - (h - pad * 2) * ((v - min) / (max - min));
    return [Math.round(x * 10) / 10, Math.round(y * 10) / 10];
  });
  var svgNS = "http://www.w3.org/2000/svg";
  var svg = document.createElementNS(svgNS, "svg");
  svg.setAttribute("viewBox", "0 0 " + w + " " + h);
  svg.setAttribute("preserveAspectRatio", "none");
  svg.classList.add("hist-svg");
  var areaPts = pts.slice();
  areaPts.push([pts[pts.length - 1][0], h - 1], [pts[0][0], h - 1]);
  var area = document.createElementNS(svgNS, "polygon");
  area.setAttribute("points", areaPts.map(function (p) { return p.join(","); }).join(" "));
  area.setAttribute("fill", color);
  area.setAttribute("opacity", "0.12");
  svg.appendChild(area);
  var line = document.createElementNS(svgNS, "polyline");
  line.setAttribute("points", pts.map(function (p) { return p.join(","); }).join(" "));
  line.setAttribute("fill", "none");
  line.setAttribute("stroke", color);
  line.setAttribute("stroke-width", "1.8");
  line.setAttribute("stroke-linejoin", "round");
  line.setAttribute("stroke-linecap", "round");
  svg.appendChild(line);
  var last = pts[pts.length - 1];
  var dot = document.createElementNS(svgNS, "circle");
  dot.setAttribute("cx", last[0]); dot.setAttribute("cy", last[1]); dot.setAttribute("r", "2.6");
  dot.setAttribute("fill", color);
  svg.appendChild(dot);
  return svg;
}
/* ---------- W13 趋势区（大图 + 时间轴 + 起止/变化标注 + 12h/24h/全部） ---------- */
function inTrendRange(e, refE) {
  var win = TREND_RANGE_S[gTrendRange];
  if (!win || typeof e !== "number" || typeof refE !== "number") return true;
  return e >= refE - win;
}
function trendSVG(pts, color, w, h, pad) {
  pad = pad || 4;
  var values = pts.map(function (p) { return p.v; });
  var min = Math.min.apply(null, values), max = Math.max.apply(null, values);
  if (max === min) { max = min + 1; }
  var n = pts.length;
  var x0 = typeof pts[0].e === "number" ? pts[0].e : 0;
  var x1 = typeof pts[n - 1].e === "number" ? pts[n - 1].e : x0 + 1;
  var span = (x1 - x0) || 1;
  var svgNS = "http://www.w3.org/2000/svg";
  var svg = document.createElementNS(svgNS, "svg");
  svg.setAttribute("viewBox", "0 0 " + w + " " + h);
  svg.setAttribute("preserveAspectRatio", "none");
  svg.classList.add("trend-svg");
  /* 时间轴网格：5 条等距纵线（横轴按真实采样时刻定位，右侧留最新点） */
  for (var gi = 0; gi <= 4; gi++) {
    var gx = pad + (w - pad * 2) * gi / 4;
    var grid = document.createElementNS(svgNS, "line");
    grid.setAttribute("x1", gx); grid.setAttribute("x2", gx);
    grid.setAttribute("y1", pad); grid.setAttribute("y2", h - pad);
    grid.setAttribute("stroke", "currentColor");
    grid.setAttribute("stroke-opacity", "0.10");
    grid.setAttribute("stroke-dasharray", "2 3");
    grid.setAttribute("vector-effect", "non-scaling-stroke");
    svg.appendChild(grid);
  }
  var base = document.createElementNS(svgNS, "line");
  base.setAttribute("x1", pad); base.setAttribute("x2", w - pad);
  base.setAttribute("y1", h - pad + 0.5); base.setAttribute("y2", h - pad + 0.5);
  base.setAttribute("stroke", "currentColor");
  base.setAttribute("stroke-opacity", "0.22");
  base.setAttribute("vector-effect", "non-scaling-stroke");
  svg.appendChild(base);
  var pts2 = pts.map(function (p) {
    var fx = typeof p.e === "number" ? (p.e - x0) / span : (n === 1 ? 0.5 : pts.indexOf(p) / (n - 1));
    var y = h - pad - (h - pad * 2) * ((p.v - min) / (max - min));
    return [Math.round((pad + (w - pad * 2) * fx) * 10) / 10, Math.round(y * 10) / 10];
  });
  var areaPts = pts2.slice();
  areaPts.push([pts2[pts2.length - 1][0], h - 1], [pts2[0][0], h - 1]);
  var area = document.createElementNS(svgNS, "polygon");
  area.setAttribute("points", areaPts.map(function (p) { return p.join(","); }).join(" "));
  area.setAttribute("fill", color);
  area.setAttribute("opacity", "0.10");
  svg.appendChild(area);
  var line = document.createElementNS(svgNS, "polyline");
  line.setAttribute("points", pts2.map(function (p) { return p.join(","); }).join(" "));
  line.setAttribute("fill", "none");
  line.setAttribute("stroke", color);
  line.setAttribute("stroke-width", "1.8");
  line.setAttribute("stroke-linejoin", "round");
  line.setAttribute("stroke-linecap", "round");
  svg.appendChild(line);
  var last = pts2[pts2.length - 1];
  var dot = document.createElementNS(svgNS, "circle");
  dot.setAttribute("cx", last[0]); dot.setAttribute("cy", last[1]); dot.setAttribute("r", "2.6");
  dot.setAttribute("fill", color);
  svg.appendChild(dot);
  return svg;
}
function renderTrendSwitch() {
  var box = $("trendRange");
  if (!box) return;
  var buttons = box.querySelectorAll("button[data-range]");
  Array.prototype.forEach.call(buttons, function (b) {
    b.classList.toggle("on", b.getAttribute("data-range") === gTrendRange);
    b.onclick = function () {
      gTrendRange = b.getAttribute("data-range") || "all";
      renderTrendSwitch();
      renderTrends();
    };
  });
}
function renderTrends() {
  var grid = $("trendGrid");
  if (!grid) return;
  grid.textContent = "";
  var sub = $("trendSub");
  var samples = gHist && Array.isArray(gHist.samples) ? gHist.samples : [];
  if (!samples.length) {
    if (sub) setText(sub, "等待历史采样…");
    grid.appendChild(el("div", "hist-empty", "历史采样积累中（快照循环每 ≥120s 采一条）…"));
    return;
  }
  /* 过滤时间窗：以最新样本为参照，页面时钟偏移也不影响 */
  var refE = sampleEpoch(samples[samples.length - 1]) || 0;
  var win = TREND_RANGE_S[gTrendRange];
  var kept = samples.filter(function (s) { return inTrendRange(sampleEpoch(s), refE); });
  var firstT = kept.length ? fmtHistT(kept[0].t) : "—";
  var lastT = fmtHistT(samples[samples.length - 1].t);
  if (sub) setText(sub, kept.length + " 个采样 · " + firstT + " → " + lastT +
    (win ? "（近 " + (gTrendRange === "12h" ? "12" : "24") + " 小时）" : "（全部 " + samples.length + " 条 · 保留全史，早期样本自动抽稀）"));
  var drawn = 0;
  TREND_SERIES.forEach(function (def) {
    var pts = histSeries(def.key, kept);
    if (pts.length < 2) return;
    drawn++;
    var v0 = pts[0].v, v1 = pts[pts.length - 1].v;
    var diff = v1 - v0;
    var pct = v0 ? Math.round(diff * 1000 / v0) / 10 : null;
    var card = el("div", "trend-card");
    var top = el("div", "trend-top");
    var left = el("div", "trend-left");
    left.appendChild(el("span", "trend-label", def.label));
    var nowWrap = el("span", "trend-now-wrap");
    nowWrap.appendChild(el("b", "trend-now", fmtNum(v1)));
    var delta = el("span", "trend-delta " + (diff > 0 ? "up" : diff < 0 ? "down" : "flat"));
    setText(delta, (diff > 0 ? "▲+" : diff < 0 ? "▼" : "±") + fmtNum(Math.abs(diff)) +
      (pct !== null && diff !== 0 ? "（" + (diff > 0 ? "+" : "") + pct + "%）" : ""));
    nowWrap.appendChild(delta);
    left.appendChild(nowWrap);
    top.appendChild(left);
    top.appendChild(el("span", "trend-n", pts.length + " 点"));
    card.appendChild(top);
    card.appendChild(trendSVG(pts, def.color, 300, 64, 5));
    var axis = el("div", "trend-axis");
    axis.appendChild(el("span", null, "起 " + fmtHistT(pts[0].t) + " · " + fmtNum(v0)));
    var mid = pts[Math.floor(pts.length / 2)];
    axis.appendChild(el("span", null, mid ? fmtHistT(mid.t) : ""));
    axis.appendChild(el("span", null, "止 " + fmtHistT(pts[pts.length - 1].t) + " · " + fmtNum(v1)));
    card.appendChild(axis);
    grid.appendChild(card);
  });
  if (!drawn) {
    grid.appendChild(el("div", "hist-empty", "该时间窗内暂无可绘序列（历史样本较少或键缺失）…"));
  }
}

function renderHistory() {
  var box = $("histCharts");
  box.textContent = "";
  var strip = $("stageStrip");
  strip.textContent = "";
  var samples = gHist && Array.isArray(gHist.samples) ? gHist.samples : [];
  if (!samples.length) {
    box.appendChild(el("div", "hist-empty", "历史采样积累中（快照循环每 ≥120s 采一条，保留全史，超容量时较早样本自动抽稀）…"));
    return;
  }
  HIST_SERIES.forEach(function (def) {
    var pts = [];
    samples.forEach(function (s) {
      var k = s && s.k;
      if (k && typeof k[def.key] === "number") pts.push({ t: s.t, v: k[def.key] });
    });
    if (!pts.length) return;
    var card = el("div", "hist-card");
    var head = el("div", "hist-head");
    head.appendChild(el("span", "hist-label", def.label));
    head.appendChild(el("span", "hist-now", fmtNum(pts[pts.length - 1].v)));
    card.appendChild(head);
    var values = pts.map(function (p) { return p.v; });
    card.appendChild(sparkSVG(values, def.color, 300, 54, 4));
    card.appendChild(el("div", "hist-range",
      pts.length + " 个采样 · " + fmtHistT(pts[0].t) + " → " + fmtHistT(pts[pts.length - 1].t)));
    box.appendChild(card);
  });
  if (!box.childNodes.length) {
    box.appendChild(el("div", "hist-empty", "历史采样暂无可绘序列…"));
  }

  /* 阶段状态条带（每阶段一行，时间→右） */
  var stageIds = [];
  samples.forEach(function (s) {
    var sMap = s && s.s;
    if (sMap) Object.keys(sMap).forEach(function (id) {
      if (stageIds.indexOf(id) === -1) stageIds.push(id);
    });
  });
  stageIds.sort(function (a, b) {
    var ia = STAGE_ORDER.indexOf(a), ib = STAGE_ORDER.indexOf(b);
    if (ia === -1) ia = 99; if (ib === -1) ib = 99;
    return ia - ib;
  });
  if (stageIds.length) {
    /* W18：全史样本最多 720 条，条带列数封顶 ~180（等距抽样，保留最后一条），避免 DOM 膨胀 */
    var step = Math.max(1, Math.ceil(samples.length / 180));
    var shown = [];
    for (var si = 0; si < samples.length; si += step) shown.push(samples[si]);
    if (shown.length && shown[shown.length - 1] !== samples[samples.length - 1]) shown.push(samples[samples.length - 1]);
    stageIds.forEach(function (id) {
      var row = el("div", "strip-row");
      row.appendChild(el("span", "strip-name", id));
      var cells = el("div", "strip-cells");
      shown.forEach(function (s) {
        var stv = s && s.s && s.s[id];
        var cell = el("span", "strip-cell" + (stv ? " st-" + String(stv).toUpperCase() : ""));
        cell.title = fmtHistT(s.t) + " " + (STAGE_LABEL[id] || id) +
          " = " + (STATE_LABEL[stv] || stv || "—");
        cells.appendChild(cell);
      });
      row.appendChild(cells);
      strip.appendChild(row);
    });
  }
}

/* ---------- 页脚 ---------- */
function renderFooter() {
  var f = $("ftrBody");
  f.textContent = "";
  f.appendChild(document.createTextNode(gLive
    ? "数据源 实时通道 raw.githubusercontent.com/dengxx/tongjian/<commit sha> · 推送与发布循环同节奏每 10 分钟 · 页面 ≤5 分钟发现新提交（GitHub API 配额自适应）· 静态兜底每 10 分钟发布"
    : "数据源 静态兜底 data/map/pipeline_status.js（Pages main 每 10 分钟发布）· 页面每 " + (REFRESH_MS / 1000) + " 秒重试实时通道"));
  if (gLoadOk && gPipe && gPipe.updated) {
    f.appendChild(el("span", null, " · 快照生成 " + gPipe.updated));
  }
  if (gHist && Array.isArray(gHist.samples) && gHist.samples.length) {
    f.appendChild(el("span", null, " · 历史采样 " + gHist.samples.length + " 条"));
  }
  if (gLive && gLiveSha) {
    fetchJSON(LIVE_RAW_BASE + gLiveSha + "/data/meta_live.json").then(function (meta) {
      if (meta && meta.pushed_at) f.appendChild(el("span", null, " · 实时推送 " + meta.pushed_at));
    }).catch(function () { /* meta 缺失不打扰 */ });
  } else {
    fetchJSON("data/meta.json?t=" + Date.now()).then(function (meta) {
      if (meta && meta.built_at) {
        f.appendChild(el("span", null, " · 页面发布 " + meta.built_at));
      }
    }).catch(function () { /* meta 缺失不打扰 */ });
  }
}

function renderLocalLink() {
  var host = location.hostname;
  var isLocal = host === "127.0.0.1" || host === "localhost" || host === "[::1]" || host === "";
  var a = $("localPanelLink");
  if (isLocal) a.classList.remove("hidden"); else a.classList.add("hidden");
}

/* ---------- W15 素材图鉴 ---------- */
var MAT_PAGE = 10;                    // 分页：默认每页 10 条（W19b）
var MAT_SIZES = [10, 20, 50, 100];    // 可选每页条数
var MAT_REFRESH_MS = 300000;          // 图鉴体量 ~1MB，5 分钟刷一次即可；入库后最迟一次快照+轮询可见
var gMat = null;
var gMatLoaded = false;
var gMatErr = false;
var matState = { dim: "all", type: "all", lensAxis: "", lensKey: "", q: "", page: 1, size: MAT_PAGE };

function matGradeClass(g) {
  g = String(g || "").toUpperCase();
  if (g === "S") return "mat-g--s";
  if (g === "A") return "mat-g--a";
  if (g === "B") return "mat-g--b";
  if (g === "C") return "mat-g--c";
  return "";
}

function matTypeName(code) {
  var t = gMat && gMat.types ? gMat.types[code] : null;
  return t ? t.name : code;
}

function matDimByKey(key) {
  if (!gMat || !Array.isArray(gMat.dims)) return null;
  for (var i = 0; i < gMat.dims.length; i++) {
    if (gMat.dims[i].key === key) return gMat.dims[i];
  }
  return null;
}

/* W16 读法：同一批素材的 6 种横向问法（时代 / 地域 / 体裁 / 母题 / 成色 / 出处） */
function matLensAxis(key) {
  if (!gMat || !Array.isArray(gMat.lenses)) return null;
  for (var i = 0; i < gMat.lenses.length; i++) {
    if (gMat.lenses[i].key === key) return gMat.lenses[i];
  }
  return null;
}

function matLensGroup(axis, key) {
  var ax = typeof axis === "string" ? matLensAxis(axis) : axis;
  if (!ax || !Array.isArray(ax.groups)) return null;
  for (var i = 0; i < ax.groups.length; i++) {
    if (ax.groups[i].key === key) return ax.groups[i];
  }
  return null;
}

function matLensLabel(axis, key) {
  var g = matLensGroup(axis, key);
  return g ? g.name : "";
}

function matLensHit(it, axis, key) {
  var lv = it && it.lens ? it.lens[axis] : null;
  if (lv === undefined || lv === null) return false;
  if (Object.prototype.toString.call(lv) === "[object Array]") return lv.indexOf(key) !== -1;
  return lv === key;
}

function matChip(box, text, count, on, attrs, disabled, title) {
  var b = el("button", null);
  b.type = "button";
  b.setAttribute("role", "tab");
  b.setAttribute("aria-selected", on ? "true" : "false");
  if (on) b.classList.add("on");
  if (disabled) b.classList.add("disabled");
  Object.keys(attrs || {}).forEach(function (k) { b.setAttribute(k, attrs[k]); });
  b.appendChild(document.createTextNode(text));
  if (count !== null && count !== undefined) {
    b.appendChild(el("span", "mat-count", count));
  }
  if (title) b.title = title;
  box.appendChild(b);
  return b;
}

function matSearchText(it) {
  return [it.title, it.hook, it.ev, it.note, it.src, it.type, matTypeName(it.type)]
    .join(" ").toLowerCase();
}

function matCard(it) {
  var card = el("article", "mat-card");
  var top = el("div", "mat-card-top");
  top.appendChild(el("span", "mat-type", it.type + " · " + matTypeName(it.type)));
  var g = String(it.grade || "").toUpperCase();
  if (g) top.appendChild(el("span", "mat-grade " + matGradeClass(g), g + " 级"));
  top.appendChild(el("span", "mat-status " + (it.status === "pending" ? "mat-status--pending" : "mat-status--ok"),
    it.status === "pending" ? "待考" : "已核"));
  if (it.article) {
    top.appendChild(el("span", "mat-article",
      it.article.st === "published" ? "已发布" : "已产出"));
  }
  if (typeof it.fun === "number") top.appendChild(el("span", "mat-score", "趣 " + it.fun));
  if (typeof it.know === "number") top.appendChild(el("span", "mat-score", "知 " + it.know));
  card.appendChild(top);
  card.appendChild(el("h3", "mat-title", it.title || "（无标题）"));
  if (it.hook) card.appendChild(el("div", "mat-hook", it.hook));
  if (it.ev) {
    var ev = el("blockquote", "mat-ev");
    ev.appendChild(el("span", "mat-ev-tag", "证据"));
    ev.appendChild(document.createTextNode(it.ev));
    card.appendChild(ev);
  }
  if (it.note) {
    var n = el("div", "mat-note");
    n.appendChild(el("span", "mat-note-tag", "考据"));
    n.appendChild(document.createTextNode(it.note));
    card.appendChild(n);
  }
  if (it.lens) {
    var tags = [];
    if (it.lens.era !== "unmarked") {
      var eraN = matLensLabel("era", it.lens.era);
      if (eraN) tags.push("时代 " + eraN);
    }
    var geos = [];
    (it.lens.geo || []).forEach(function (g) {
      if (g === "unk") return;
      var gn = matLensLabel("geo", g);
      if (gn && geos.indexOf(gn) === -1) geos.push(gn);
    });
    if (geos.length) tags.push("地域 " + geos.slice(0, 3).join("/"));
    if (it.lens.motif !== "other") {
      var motifN = matLensLabel("motif", it.lens.motif);
      if (motifN) tags.push("母题 " + motifN);
    }
    if (tags.length) card.appendChild(el("div", "mat-lens-tags", tags.join(" · ")));
  }
  if (it.article) {
    var ab = el("div", "mat-article-link");
    var aa = document.createElement("a");
    aa.className = "mat-article-a";
    aa.href = it.article.u || ("articles.html#" + it.article.k);
    aa.target = "_blank";
    aa.rel = "noopener";
    aa.textContent = it.article.u ? "读文章 →" : "文章导航 →";
    ab.appendChild(aa);
    card.appendChild(ab);
  }
  if (it.src) card.appendChild(el("div", "mat-src", "出处：" + it.src));
  return card;
}

function renderMaterials(scrollTop) {
  var statsBox = $("matStats"), dimsBox = $("matDims"), typesBox = $("matTypes");
  var lensesBox = $("matLenses"), lensGroupsBox = $("matLensGroups");
  var head = $("matListHead"), list = $("matList"), moreWrap = $("matMoreWrap");
  if (!statsBox || !list) return;
  statsBox.textContent = "";
  dimsBox.textContent = "";
  typesBox.textContent = "";
  if (lensesBox) lensesBox.textContent = "";
  if (lensGroupsBox) lensGroupsBox.textContent = "";
  head.textContent = "";
  list.textContent = "";

  if (!gMat) {
    statsBox.appendChild(el("span", "mat-stat", gMatErr ? "素材数据加载失败，5 分钟后重试…" : "素材图鉴加载中…"));
    moreWrap.classList.add("hidden");
    return;
  }

  /* 概览条 */
  [["已收录素材", gMat.total, ""], ["已核", gMat.verified, ""], ["待考", gMat.pending, ""],
   ["S 级", gMat.s, "mat-stat--s"], ["A 级", gMat.a, ""]].forEach(function (p) {
    var c = el("span", "mat-stat " + p[2]);
    c.appendChild(document.createTextNode(p[0] + " "));
    c.appendChild(el("b", null, fmtNum(p[1])));
    statsBox.appendChild(c);
  });
  if (gMat.generated) statsBox.appendChild(el("span", "mat-stat mat-stat--t", "图鉴生成于 " + gMat.generated));

  /* 副标题动态化：题材维度 + 读法维度 = 总维度；题材视角 + 读法切片 = 总视角 */
  var matSub = $("matSub");
  if (matSub) {
    var lensDefs = Array.isArray(gMat.lenses) ? gMat.lenses : [];
    var slices = 0;
    lensDefs.forEach(function (l) { slices += (l.groups || []).length; });
    matSub.textContent = (gMat.dims.length + lensDefs.length) + " 维度（" + gMat.dims.length + " 题材 + " +
      lensDefs.length + " 读法）· " + (Object.keys(gMat.types || {}).length + slices) + " 视角 · 逐条素材可查";
  }

  /* 维度页签 */
  if (matState.dim !== "all" && !matDimByKey(matState.dim)) matState.dim = "all";
  matChip(dimsBox, "全部维度", fmtNum(gMat.total), matState.dim === "all", { "data-dim": "all" });
  gMat.dims.forEach(function (d) {
    matChip(dimsBox, d.name, fmtNum(d.total), matState.dim === d.key, { "data-dim": d.key }, false,
      d.full + " · 已核 " + fmtNum(d.verified) + " · S " + fmtNum(d.s) + " · A " + fmtNum(d.a));
  });

  /* 视角页签：单维度显示全部视角（空视角置灰为规划中），全部维度只列有素材的视角 */
  var listTypes = [];
  if (matState.dim === "all") {
    Object.keys(gMat.types).forEach(function (k) { if (gMat.types[k].built) listTypes.push(k); });
    listTypes.sort(function (a, b) {
      var ia = parseInt(String(a).replace(/\D/g, ""), 10) || 0;
      var ib = parseInt(String(b).replace(/\D/g, ""), 10) || 0;
      return ia - ib;
    });
  } else {
    var dim = matDimByKey(matState.dim);
    listTypes = dim ? dim.types.slice() : [];
  }
  var curTypes = {};
  listTypes.forEach(function (k) { curTypes[k] = true; });
  if (matState.type !== "all" && !curTypes[matState.type]) matState.type = "all";
  var sumTotal = 0, sumVerified = 0;
  listTypes.forEach(function (k) { sumTotal += gMat.types[k].total || 0; sumVerified += gMat.types[k].verified || 0; });
  matChip(typesBox, "全部视角 · 已核 " + fmtNum(sumVerified) + " / " + fmtNum(sumTotal), null,
    matState.type === "all", { "data-type": "all" });
  listTypes.forEach(function (k) {
    var t = gMat.types[k];
    var label = t.code + " " + t.name;
    if (!t.built) {
      matChip(typesBox, label, "待建", false, { "data-type": k }, true,
        "规划中的视角：素材引擎尚未产出（" + (t.desc || t.family) + "）");
    } else {
      matChip(typesBox, label, fmtNum(t.total), matState.type === k, { "data-type": k }, false,
        "已核 " + fmtNum(t.verified) + " / 共 " + fmtNum(t.total) + " · 待考 " + fmtNum(t.pending) +
        " · S " + fmtNum(t.s) + " · A " + fmtNum(t.a) + (t.desc ? " · " + t.desc : ""));
    }
  });

  /* 读法页签（W16）：选一条读法轴 → 展开该轴的切片 → 与题材筛选叠加 */
  var lensDefsR = Array.isArray(gMat.lenses) ? gMat.lenses : [];
  if (lensesBox) {
    if (!lensDefsR.length) {
      lensesBox.classList.add("hidden");
    } else {
      lensesBox.classList.remove("hidden");
      var axisOk = false;
      lensDefsR.forEach(function (l) {
        if (l.key === matState.lensAxis) axisOk = true;
        matChip(lensesBox, l.name, null, matState.lensAxis === l.key, { "data-lens-axis": l.key }, false,
          l.desc + "（点开可挑切片）");
      });
      if (!axisOk) { matState.lensAxis = ""; matState.lensKey = ""; }
    }
  }
  if (lensGroupsBox) {
    var lax = matState.lensAxis ? matLensAxis(matState.lensAxis) : null;
    if (!lax) {
      lensGroupsBox.classList.add("hidden");
    } else {
      lensGroupsBox.classList.remove("hidden");
      matChip(lensGroupsBox, "全部" + lax.name, null, matState.lensKey === "", { "data-lens-group": "" }, false,
        "不按" + lax.name + "筛选");
      var lensKeyOk = matState.lensKey === "";
      lax.groups.forEach(function (g) {
        var on = matState.lensKey === g.key;
        if (on) lensKeyOk = true;
        matChip(lensGroupsBox, g.name, fmtNum(g.count), on, { "data-lens-group": g.key }, false,
          g.desc + " · 已核 " + fmtNum(g.verified) + " / 共 " + fmtNum(g.count));
      });
      if (!lensKeyOk) matState.lensKey = "";
    }
  }

  /* 过滤 */
  var q = String(matState.q || "").trim().toLowerCase();
  var pool;
  if (q) {
    pool = gMat.items.filter(function (it) { return matSearchText(it).indexOf(q) !== -1; });
  } else {
    pool = gMat.items.filter(function (it) {
      if (matState.type !== "all") {
        if (it.type !== matState.type) return false;
      } else if (matState.dim !== "all") {
        var dm = matDimByKey(matState.dim);
        if (!(dm && dm.types.indexOf(it.type) !== -1)) return false;
      }
      if (matState.lensKey && !matLensHit(it, matState.lensAxis, matState.lensKey)) return false;
      return true;
    });
  }

  /* 列表说明 */
  var poolVerified = 0;
  pool.forEach(function (it) { if (it.status !== "pending") poolVerified++; });
  if (q) {
    head.appendChild(document.createTextNode("搜索「" + matState.q.trim() + "」"));
    head.appendChild(el("b", null, " · " + fmtNum(pool.length) + " 条"));
    head.appendChild(document.createTextNode("（范围：全部素材的标题 / 钩子 / 证据 / 考据）"));
  } else {
    var selT = null;
    if (matState.type !== "all") {
      selT = gMat.types[matState.type];
      head.appendChild(document.createTextNode("视角：" + selT.code + " " + selT.name));
    } else if (matState.dim !== "all") {
      var dm2 = matDimByKey(matState.dim);
      head.appendChild(document.createTextNode("维度：" + dm2.full));
    } else {
      head.appendChild(document.createTextNode("全部素材"));
    }
    head.appendChild(el("b", null, " · " + fmtNum(pool.length) + " 条（已核 " + fmtNum(poolVerified) +
      " · 待考 " + fmtNum(pool.length - poolVerified) + "）"));
    if (matState.type === "all" && matState.dim === "all" && !matState.lensKey) {
      head.appendChild(document.createTextNode(" · 已核在前（S → A → B → C），待考在后"));
    }
    if (matState.lensKey) {
      var laxNow = matLensAxis(matState.lensAxis);
      var lgNow = matLensGroup(laxNow, matState.lensKey);
      if (laxNow && lgNow) {
        head.appendChild(el("span", "mat-lens-active",
          "读法：" + laxNow.name + " · " + lgNow.name + " — " + (lgNow.desc || "")));
      }
    }
    if (selT && selT.desc) head.appendChild(el("span", "mat-desc", "说明：" + selT.desc));
  }

  if (!pool.length) {
    var emptyText;
    if (q) emptyText = "没有匹配「" + matState.q.trim() + "」的素材，换个关键词或清空搜索。";
    else if (matState.type !== "all" && !gMat.types[matState.type].built) {
      emptyText = "该视角尚无素材（规划中）。" + (gMat.types[matState.type].desc || "");
    } else emptyText = "该筛选下暂无素材。";
    list.appendChild(el("div", "mat-empty", emptyText));
    moreWrap.classList.add("hidden");
    return;
  }

  /* 分页（W19b）：默认每页 10 条，页码条 + 每页条数切换 */
  var pages = Math.max(1, Math.ceil(pool.length / matState.size));
  if (matState.page > pages) matState.page = pages;
  if (matState.page < 1) matState.page = 1;
  var start = (matState.page - 1) * matState.size;
  var shown = pool.slice(start, start + matState.size);
  shown.forEach(function (it) { list.appendChild(matCard(it)); });
  matRenderPager(moreWrap, pool.length, pages);
  if (scrollTop && head.scrollIntoView) {
    try { head.scrollIntoView({ behavior: "smooth", block: "start" }); }
    catch (e) { head.scrollIntoView(); }
  }
}

function matPagerNums(cur, total) {
  if (total <= 9) {
    var all = [];
    for (var i = 1; i <= total; i++) all.push(i);
    return all;
  }
  var nums = [1];
  var lo = Math.max(2, cur - 1), hi = Math.min(total - 1, cur + 1);
  if (lo > 2) nums.push("…");
  for (var j = lo; j <= hi; j++) nums.push(j);
  if (hi < total - 1) nums.push("…");
  nums.push(total);
  return nums;
}

function matRenderPager(wrap, totalItems, pages) {
  wrap.classList.remove("hidden");
  wrap.textContent = "";
  var pager = el("div", "mat-pager");
  var prev = el("button", "mat-pg-btn");
  prev.type = "button";
  prev.setAttribute("data-mat-page", String(matState.page - 1));
  prev.disabled = matState.page <= 1;
  prev.textContent = "‹ 上一页";
  pager.appendChild(prev);
  matPagerNums(matState.page, pages).forEach(function (n) {
    if (n === "…") { pager.appendChild(el("span", "mat-pg-gap", "…")); return; }
    var b = el("button", "mat-pg-btn" + (n === matState.page ? " on" : ""));
    b.type = "button";
    b.setAttribute("data-mat-page", String(n));
    b.textContent = String(n);
    pager.appendChild(b);
  });
  var next = el("button", "mat-pg-btn");
  next.type = "button";
  next.setAttribute("data-mat-page", String(matState.page + 1));
  next.disabled = matState.page >= pages;
  next.textContent = "下一页 ›";
  pager.appendChild(next);
  wrap.appendChild(pager);

  var foot = el("div", "mat-pager mat-pager--foot");
  MAT_SIZES.forEach(function (s) {
    var b = el("button", "mat-pg-btn mat-pg-size" + (s === matState.size ? " on" : ""));
    b.type = "button";
    b.setAttribute("data-mat-size", String(s));
    b.textContent = s + " 条/页";
    foot.appendChild(b);
  });
  foot.appendChild(el("span", "mat-pg-info",
    "第 " + matState.page + " / " + pages + " 页 · 共 " + fmtNum(totalItems) + " 条"));
  wrap.appendChild(foot);
}

function loadMaterials() {
  return loadScriptOnce("data/pipeline_materials.js").then(function () {
    return readEncGlobal("PIPELINE_MATERIALS").then(function (m) {
      if (m) gMat = m;
      gMatLoaded = !!gMat;
      gMatErr = !gMat;
    }).catch(function () { gMatErr = true; });   // 保留上一份图鉴，不清空
  }).catch(function () {
    gMatErr = true;                    // 保留上一份图鉴，不清空
  }).then(function () {
    renderMaterials();
  });
}

function matBind() {
  var dimsBox = $("matDims"), typesBox = $("matTypes"), search = $("matSearch");
  var lensesBox = $("matLenses"), lensGroupsBox = $("matLensGroups"), clear = $("matSearchClear");
  function resetSearch() {
    if (search && matState.q) search.value = "";
    matState.q = "";
    if (clear) clear.classList.add("hidden");
  }
  if (dimsBox) {
    dimsBox.addEventListener("click", function (ev) {
      var t = ev.target;
      while (t && t !== dimsBox && !(t.getAttribute && t.getAttribute("data-dim"))) t = t.parentNode;
      if (!t || t === dimsBox || t.classList.contains("disabled")) return;
      matState.dim = t.getAttribute("data-dim") || "all";
      matState.type = "all";
      matState.page = 1;
      resetSearch();
      renderMaterials();
    });
  }
  if (typesBox) {
    typesBox.addEventListener("click", function (ev) {
      var t = ev.target;
      while (t && t !== typesBox && !(t.getAttribute && t.getAttribute("data-type"))) t = t.parentNode;
      if (!t || t === typesBox) return;
      matState.type = t.getAttribute("data-type") || "all";
      matState.page = 1;
      resetSearch();
      renderMaterials();
    });
  }
  if (lensesBox) {
    lensesBox.addEventListener("click", function (ev) {
      var t = ev.target;
      while (t && t !== lensesBox && !(t.getAttribute && t.hasAttribute && t.hasAttribute("data-lens-axis"))) t = t.parentNode;
      if (!t || t === lensesBox) return;
      var axis = t.getAttribute("data-lens-axis");
      if (matState.lensAxis === axis) {
        matState.lensAxis = ""; matState.lensKey = "";
      } else {
        matState.lensAxis = axis; matState.lensKey = "";
      }
      matState.page = 1;
      resetSearch();
      renderMaterials();
    });
  }
  if (lensGroupsBox) {
    lensGroupsBox.addEventListener("click", function (ev) {
      var t = ev.target;
      while (t && t !== lensGroupsBox && !(t.getAttribute && t.hasAttribute && t.hasAttribute("data-lens-group"))) t = t.parentNode;
      if (!t || t === lensGroupsBox) return;
      matState.lensKey = t.getAttribute("data-lens-group") || "";
      matState.page = 1;
      resetSearch();
      renderMaterials();
    });
  }
  /* 分页条（W19b）：页码 + 每页条数 */
  var pagerWrap = $("matMoreWrap");
  if (pagerWrap) {
    pagerWrap.addEventListener("click", function (ev) {
      var t = ev.target;
      while (t && t !== pagerWrap &&
             !(t.getAttribute && (t.getAttribute("data-mat-page") || t.getAttribute("data-mat-size")))) {
        t = t.parentNode;
      }
      if (!t || t === pagerWrap) return;
      var ps = t.getAttribute("data-mat-size");
      if (ps) {
        var s = parseInt(ps, 10);
        if (!s || s === matState.size) return;
        matState.size = s;
        matState.page = 1;
      } else {
        var p = parseInt(t.getAttribute("data-mat-page"), 10);
        if (!p || p === matState.page) return;
        matState.page = p;
      }
      renderMaterials(true);
    });
  }
  if (search) {
    search.addEventListener("input", function () {
      matState.q = search.value || "";
      matState.page = 1;
      if (clear) {
        if (matState.q) clear.classList.remove("hidden"); else clear.classList.add("hidden");
      }
      renderMaterials();
    });
  }
  if (clear) {
    clear.addEventListener("click", function () {
      if (search) { search.value = ""; search.focus(); }
      matState.q = "";
      matState.page = 1;
      clear.classList.add("hidden");
      renderMaterials();
    });
  }
}

function renderAll() {
  var nowMs = Date.now();
  renderHeader(nowMs);
  renderBanner();
  renderKpis(nowMs);
  renderStages();
  renderEvents();
  renderHistory();
  renderTrends();
  renderTrendSwitch();
  renderFooter();
  renderLocalLink();
}

/* ---------- 启动 ---------- */
matBind();
renderAll();                 // 先渲染空骨架，避免白屏
/* W19c：先过 token 门，放行后才拉数据；轮询在解锁后才有意义 */
gateInit().then(function (ok) { if (ok) bootData(); });
setInterval(function () { if (gAesKey) loadLiveData(); }, REFRESH_MS);
setInterval(function () { if (gAesKey) loadMaterials(); }, MAT_REFRESH_MS);
