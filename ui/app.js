"use strict";

/* ============================================================
   Kafka Forge · frontend logic
   ============================================================ */

const $ = (id) => document.getElementById(id);

const MAX_VEHICLES = 512;
const MAX_TEMPLATES = 256;
const MAX_ROUNDS = 10000000;
const MAX_INTERVAL_MS = 3600000;
const MAX_BROWSE_LIMIT = 500;
const LIMIT_OPTIONS = [20, 50, 100, 200];
const TIMEOUT_OPTIONS = [3000, 5000, 10000];
const STATE_VERSION = 2;
const DIR_WRITE_DEBOUNCE_MS = 650;
const DIR_POLL_INTERVAL_MS = 1500;
const MAX_FIND_MATCHES = 20000;

const DEFAULT_CONNECTION = Object.freeze({
  bootstrapServers: "localhost:9092",
  topic: "TrainData_PMA8S_RiomDedup",
  clientId: "kafka-forge",
  timeoutMs: 5000,
});

const NEW_TEMPLATE_CONTENT = `{
  "packKey": "{{now_ms}}",
  "signals": {
    "30000811050": "0",
    "30000811051": "0"
  },
  "time": {{now_ms}},
  "train_id": "{{vehicle5}}",
  "p_id": "A8S"
}`;

const PLACEHOLDER_REGEX = /\{\{(vehicle5|vehicle|partition|now_ms)\}\}/g;
const SENTINEL_NONCE = Math.random().toString(36).slice(2, 10);

const tauri = window.__TAURI__ || null;
const invoke = tauri && tauri.core ? tauri.core.invoke.bind(tauri.core) : async () => {
  throw new Error("Tauri 运行时不可用，请在桌面应用中打开本页面");
};

/* ---------- DOM handles ---------- */
const viewSend = $("view-send");
const viewBrowse = $("view-browse");
const viewSettings = $("view-settings");
const navItems = Array.from(document.querySelectorAll(".nav-item"));
const connPills = Array.from(document.querySelectorAll(".conn-pill"));
const quickChips = Array.from(document.querySelectorAll(".quick-chip"));

const sidebarConn = $("sidebar-conn");
const connDot = $("conn-dot");
const connState = $("conn-state");
const connSummary = $("conn-summary");
const saveText = $("save-text");
const saveLine = saveText.parentElement;

const btnTestConn = $("btn-test-conn");
const btnTestConnText = $("btn-test-conn-text");

const editorCard = document.querySelector(".editor-card");
const planCard = document.querySelector(".plan-card");
const templateCountLabel = $("template-count-label");
const btnDupTemplate = $("btn-dup-template");
const btnDeleteTemplate = $("btn-delete-template");
const templateTabs = $("template-tabs");
const btnAddTemplate = $("btn-add-template");
const templateName = $("template-name");
const templateSizeChip = $("template-size-chip");
const templateEditor = $("template-editor");
const editorFrame = templateEditor.closest(".editor-frame");
const editorFindBar = $("editor-find-bar");
const editorFindInput = $("editor-find-input");
const editorFindCount = $("editor-find-count");
const editorFindPrev = $("editor-find-prev");
const editorFindNext = $("editor-find-next");
const editorFindClose = $("editor-find-close");
const editorFindHighlights = $("editor-find-highlights");
const jsonState = $("json-state");
const jsonStateText = $("json-state-text");
const signalCount = $("signal-count");
const placeholderCount = $("placeholder-count");
const btnImport = $("btn-import");
const btnSample = $("btn-sample");
const btnMinify = $("btn-minify");
const btnFormat = $("btn-format");
const btnValidate = $("btn-validate");
const templateFileInput = $("template-file-input");
const templateNameLabel = $("template-name-label");
const messageDirPath = $("message-dir-path");
const dirBadge = $("message-dir-badge");
const btnDirChoose = $("btn-dir-choose");
const btnDirRefresh = $("btn-dir-refresh");
const btnDirExit = $("btn-dir-exit");

const planSummaryPill = $("plan-summary-pill");
const vehicleSelectedCount = $("vehicle-selected-count");
const rangeStart = $("range-start");
const rangeEnd = $("range-end");
const btnApplyRange = $("btn-apply-range");
const vehicleGrid = $("vehicle-grid");
const partitionWarning = $("partition-warning");
const partitionWarningText = $("partition-warning-text");
const maxRoundsInput = $("max-rounds");
const intervalInput = $("interval-ms");
const infiniteLoop = $("infinite-loop");
const planTotal = $("plan-total");
const refreshTime = $("refresh-time");
const autoTrainId = $("auto-train-id");
const btnSend = $("btn-send");
const sendBtnIcon = $("send-btn-icon");
const sendBtnText = $("send-btn-text");
const btnStop = $("btn-stop");
const stopBtnText = $("stop-btn-text");
const sendNote = $("send-note");

const runStatePill = $("run-state-pill");
const statDelivered = $("stat-delivered");
const statFailed = $("stat-failed");
const statAttempted = $("stat-attempted");
const statRate = $("stat-rate");
const runProgressTrack = $("run-progress-track");
const runProgressFill = $("run-progress-fill");
const runProgressText = $("run-progress-text");
const runElapsed = $("run-elapsed");
const runVehicleBody = $("run-vehicle-body");
const runVehicleEmpty = $("run-vehicle-empty");
const errorLog = $("error-log");

const browsePartitionHint = $("browse-partition-hint");
const browseOffsetSegment = $("browse-offset-segment");
const browseLimit = $("browse-limit");
const browseTimeout = $("browse-timeout");
const btnBrowseQuery = $("btn-browse-query");
const browseQueryIcon = $("browse-query-icon");
const browseQueryText = $("browse-query-text");
const browsePartitions = $("browse-partitions");
const browseResultMeta = $("browse-result-meta");
const browseSplit = $("browse-split");
const browseListCount = $("browse-list-count");
const browseList = $("browse-list");
const browseDetailPane = $("browse-detail-pane");
const browseState = $("browse-state");

const settingsConnBadge = $("settings-conn-badge");
const setBootstrap = $("set-bootstrap");
const setTopic = $("set-topic");
const setClientId = $("set-client-id");
const inputTimeout = $("set-timeout");
const btnSettingsTest = $("btn-settings-test");
const settingsTestIcon = $("settings-test-icon");
const settingsTestText = $("settings-test-text");
const btnSettingsReset = $("btn-settings-reset");
const settingsResult = $("settings-result");
const settingsPartitionSummary = $("settings-partition-summary");
const settingsBrokers = $("settings-brokers");
const partitionTableWrap = $("partition-table-wrap");
const partitionTbody = $("partition-tbody");
const partitionEmpty = $("partition-empty");
const toastStack = $("toast-stack");

/* ---------- application state ---------- */
const state = {
  connection: { ...DEFAULT_CONNECTION },
  connectionInfo: null,
  templates: [],
  activeTemplateId: "",
  vehicleRange: { start: 1, end: 42 },
  selectedVehicles: [],
  intervalMs: 500,
  maxRounds: 1,
  infiniteLoop: false,
  refreshTime: true,
  autoTrainId: true,
  messageDirPath: "",
  directory: {
    active: false,
    path: "",
    revision: "",
    scannedAtMs: 0,
  },
  browse: {
    partitions: [],
    offset: "latest",
    limit: 20,
    timeoutMs: 3000,
  },
};

const runtime = {
  view: "send",
  loading: true,
  activeRun: null,
  activeRunId: null,
  isSending: false,
  isStarting: false,
  isStopping: false,
  connectionTesting: false,
  connectionError: null,
  connSeq: 0,
  saveTimer: null,
  saveStatus: "saved",
  saveSeq: 0,
  metaTimer: null,
  templateMeta: { valid: false, error: null, signals: 0, placeholders: 0, bytes: 0, ready: false },
  sampleText: null,
  rate: { lastTs: 0, lastDelivered: 0, value: 0 },
  polling: false,
  templateSeq: 0,
  builtinTemplatesBackup: null,
  dirLoading: false,
  dirPolling: false,
  dirDirty: new Set(),
  dirWriting: new Map(),
  dirWriteTimer: null,
  dirErrorNotified: false,
  editorFind: {
    open: false,
    query: "",
    anchor: 0,
    matches: [],
    index: -1,
    truncated: false,
    timer: null,
    inputTimer: null,
  },
  browse: {
    loading: false,
    error: null,
    result: null,
    messages: [],
    selectedIndex: -1,
    pretty: true,
    hasLoaded: false,
    detail: null,
  },
};

/* ============================================================
   Small utilities
   ============================================================ */
function escapeHtml(value) {
  return String(value ?? "")
    .replace(/&/g, "&amp;")
    .replace(/</g, "&lt;")
    .replace(/>/g, "&gt;")
    .replace(/"/g, "&quot;")
    .replace(/'/g, "&#39;");
}

function errorText(error) {
  if (typeof error === "string") return error;
  if (error && typeof error === "object" && typeof error.message === "string") return error.message;
  try {
    return JSON.stringify(error);
  } catch {
    return String(error);
  }
}

function fmtNum(value) {
  const n = Number(value);
  if (!Number.isFinite(n)) return "0";
  return n.toLocaleString("en-US");
}

function fmtBytes(bytes) {
  const n = Number(bytes) || 0;
  if (n < 1024) return `${n} B`;
  if (n < 1024 * 1024) return `${(n / 1024).toFixed(1)} KB`;
  return `${(n / (1024 * 1024)).toFixed(2)} MB`;
}

function utf8Bytes(text) {
  try {
    return new TextEncoder().encode(text).length;
  } catch {
    return text.length;
  }
}

function pad2(n) {
  return String(n).padStart(2, "0");
}

function pad3(n) {
  return String(n).padStart(3, "0");
}

function fmtShortTime(ms) {
  if (ms === null || ms === undefined) return "—";
  const d = new Date(Number(ms));
  if (Number.isNaN(d.getTime())) return "—";
  return `${pad2(d.getMonth() + 1)}-${pad2(d.getDate())} ${pad2(d.getHours())}:${pad2(d.getMinutes())}:${pad2(d.getSeconds())}.${pad3(d.getMilliseconds())}`;
}

function fmtFullTime(ms) {
  if (ms === null || ms === undefined) return "—";
  const d = new Date(Number(ms));
  if (Number.isNaN(d.getTime())) return "—";
  return `${d.getFullYear()}-${pad2(d.getMonth() + 1)}-${pad2(d.getDate())} ${pad2(d.getHours())}:${pad2(d.getMinutes())}:${pad2(d.getSeconds())}.${pad3(d.getMilliseconds())}`;
}

function fmtElapsed(ms) {
  return `${(Math.max(0, ms) / 1000).toFixed(1)} s`;
}

function fmtRate(rate) {
  if (!Number.isFinite(rate) || rate <= 0) return "0";
  if (rate >= 100) return String(Math.round(rate));
  return rate.toFixed(1);
}

function truncate(text, max) {
  const s = String(text ?? "");
  return s.length > max ? `${s.slice(0, max)}…` : s;
}

function rangeVehicles(start, end) {
  const out = [];
  for (let v = start; v <= end; v += 1) out.push(v);
  return out;
}

function dedupeInts(values, min, max) {
  const seen = new Set();
  for (const raw of values) {
    const n = Number(raw);
    if (!Number.isInteger(n) || n < min || n > max) continue;
    seen.add(n);
  }
  return Array.from(seen).sort((a, b) => a - b);
}

/* ============================================================
   Toast notifications
   ============================================================ */
function toast(message, type = "info", title = "") {
  if (!toastStack) return;
  const icons = { success: "i-check", error: "i-alert", warning: "i-alert", info: "i-info" };
  while (toastStack.children.length >= 4) toastStack.firstElementChild.remove();
  const node = document.createElement("div");
  node.className = `toast ${type}`;
  const iconId = icons[type] || icons.info;
  node.innerHTML = `<span class="toast-icon"><svg class="icon"><use href="#${iconId}"></use></svg></span>
    <div class="toast-body">${title ? `<div class="toast-title">${escapeHtml(title)}</div>` : ""}<div class="toast-message">${escapeHtml(message)}</div></div>
    <button class="toast-close" type="button" aria-label="关闭提示"><svg class="icon"><use href="#i-x"></use></svg></button>`;
  const remove = () => {
    if (!node.isConnected) return;
    node.classList.add("out");
    window.setTimeout(() => node.remove(), 210);
  };
  node.querySelector(".toast-close").addEventListener("click", (event) => {
    event.stopPropagation();
    remove();
  });
  node.addEventListener("click", remove);
  toastStack.appendChild(node);
  window.setTimeout(remove, type === "error" ? 7000 : 4500);
}

/* ============================================================
   Connection helpers
   ============================================================ */
function normalizeConnection(raw) {
  const defaults = DEFAULT_CONNECTION;
  const pick = (value, fallback) => (typeof value === "string" && value.trim() ? value.trim() : fallback);
  let timeout = Number(raw && raw.timeoutMs);
  if (!Number.isFinite(timeout) || timeout < 100 || timeout > 60000) timeout = defaults.timeoutMs;
  return {
    bootstrapServers: pick(raw && raw.bootstrapServers, defaults.bootstrapServers),
    topic: pick(raw && raw.topic, defaults.topic),
    clientId: pick(raw && raw.clientId, defaults.clientId),
    timeoutMs: Math.trunc(timeout),
  };
}

function cleanConnection(conn) {
  const c = conn || {};
  const timeout = Number(c.timeoutMs);
  return {
    bootstrapServers: String(c.bootstrapServers ?? "").trim(),
    topic: String(c.topic ?? "").trim(),
    clientId: String(c.clientId ?? "").trim(),
    timeoutMs: Number.isFinite(timeout) ? Math.trunc(timeout) : NaN,
  };
}

function usableConnection() {
  return cleanConnection(state.connection);
}

function validateConnection(conn) {
  const c = cleanConnection(conn);
  if (!c.bootstrapServers) return "Kafka 地址不能为空，例如 localhost:9092";
  if (/\s/.test(c.bootstrapServers)) return "Kafka 地址中不能包含空格，多个地址请用英文逗号分隔";
  if (!c.topic) return "Topic 不能为空";
  if (/\s/.test(c.topic)) return "Topic 名称中不能包含空白字符";
  if (!c.clientId) return "Client ID 不能为空";
  if (!Number.isInteger(c.timeoutMs) || c.timeoutMs < 100 || c.timeoutMs > 60000) {
    return "超时时间需在 100–60000 ms 之间，且为整数";
  }
  return null;
}

function connectionSignature(conn) {
  const c = cleanConnection(conn);
  return JSON.stringify([c.bootstrapServers, c.topic, c.clientId, c.timeoutMs]);
}

function updateTestConnButton() {
  const busy = runtime.connectionTesting || runtime.loading || runtime.isSending || runtime.isStarting;
  btnTestConn.disabled = busy;
  btnTestConnText.textContent = runtime.connectionTesting ? "检测中…" : "检测连接";
  const icon = btnTestConn.querySelector("svg");
  if (icon) icon.classList.toggle("spinning", runtime.connectionTesting);
}

function renderConnectionStatus() {
  const testing = runtime.connectionTesting;
  const info = state.connectionInfo;
  let mode = "idle";
  let pillText = "未检测";
  let sidebarState = "未检测";
  let summary = "点击配置 Kafka 连接";
  let title = "查看连接设置";

  if (testing) {
    mode = "testing";
    pillText = "检测中…";
    sidebarState = "检测中…";
    summary = "正在连接 Kafka…";
    title = "正在检测连接";
  } else if (info) {
    mode = "connected";
    pillText = `已连接 · ${info.partitionCount} 分区`;
    sidebarState = "已连接";
    summary = `${info.topic} · ${info.partitionCount} 分区`;
    title = runtime.connectionError || "连接正常，点击查看设置";
  } else if (runtime.connectionError) {
    mode = "failed";
    pillText = "连接失败";
    sidebarState = "连接失败";
    summary = `${state.connection.topic || DEFAULT_CONNECTION.topic} · 点击重试或修改配置`;
    title = runtime.connectionError;
  }

  for (const pill of connPills) {
    pill.classList.toggle("connected", mode === "connected");
    pill.classList.toggle("failed", mode === "failed");
    pill.classList.toggle("testing", mode === "testing");
    const dot = pill.querySelector(".status-dot");
    if (dot) dot.className = `status-dot ${mode === "connected" ? "on" : mode === "failed" ? "err" : mode === "testing" ? "testing" : ""}`;
    const text = pill.querySelector(".conn-pill-text");
    if (text) text.textContent = pillText;
    pill.title = title;
  }
  connDot.className = `status-dot ${mode === "connected" ? "on" : mode === "failed" ? "err" : mode === "testing" ? "testing" : ""}`;
  connState.textContent = sidebarState;
  connSummary.textContent = summary;
  sidebarConn.title = title;
  updateTestConnButton();
  if (runtime.view === "settings") renderSettingsState();
}

function applyConnectionInfo(info) {
  state.connectionInfo = info;
  runtime.connectionError = null;
  let changed = false;
  const maxVehicle = info.partitionCount;
  const keptVehicles = state.selectedVehicles.filter((v) => v <= maxVehicle);
  if (keptVehicles.length !== state.selectedVehicles.length) {
    state.selectedVehicles = keptVehicles;
    changed = true;
  }
  const keptPartitions = state.browse.partitions.filter((p) => p < info.partitionCount);
  if (keptPartitions.length !== state.browse.partitions.length) {
    state.browse.partitions = keptPartitions;
    changed = true;
  }
  if (changed) scheduleSave();
}

function invalidateConnectionInfo() {
  runtime.connSeq += 1;
  state.connectionInfo = null;
  runtime.connectionError = null;
  runtime.connectionTesting = false;
  state.browse.partitions = [];
  renderConnectionStatus();
  renderVehicleGrid();
  updatePlanSummary();
  renderSendControls();
  renderBrowsePartitions();
  renderBrowseControls();
  renderBrowseResults();
}

async function testConnection({ silent = false } = {}) {
  if (runtime.connectionTesting || runtime.loading) return;
  const conn = usableConnection();
  const validationError = validateConnection(conn);
  if (validationError) {
    state.connectionInfo = null;
    runtime.connectionError = validationError;
    renderConnectionStatus();
    if (runtime.view !== "settings") renderSettingsState();
    if (!silent) toast(validationError, "error", "连接配置有误");
    return;
  }

  const seq = ++runtime.connSeq;
  runtime.connectionTesting = true;
  runtime.connectionError = null;
  renderConnectionStatus();
  if (runtime.view === "settings") renderSettingsState();
  try {
    const info = await invoke("check_connection", { connection: conn });
    if (seq !== runtime.connSeq) return;
    runtime.connectionTesting = false;
    if (connectionSignature(state.connection) !== connectionSignature(conn)) {
      invalidateConnectionInfo();
      return;
    }
    applyConnectionInfo(info);
    renderConnectionStatus();
    renderVehicleGrid();
    updatePlanSummary();
    renderSendControls();
    renderBrowsePartitions();
    renderBrowseControls();
    renderBrowseResults();
    renderSettingsState();
    if (!silent) {
      toast(`主题 ${info.topic} 共 ${info.partitionCount} 个分区，连接耗时 ${info.elapsedMs} ms`, "success", "Kafka 连接正常");
    }
    maybeAutoQueryBrowse();
  } catch (error) {
    if (seq !== runtime.connSeq) return;
    runtime.connectionTesting = false;
    state.connectionInfo = null;
    runtime.connectionError = errorText(error);
    renderConnectionStatus();
    renderVehicleGrid();
    updatePlanSummary();
    renderSendControls();
    renderBrowsePartitions();
    renderBrowseControls();
    renderBrowseResults();
    renderSettingsState();
    if (!silent) toast(runtime.connectionError, "error", "Kafka 连接失败");
  }
}

/* ============================================================
   Persistence
   ============================================================ */
function serializeState() {
  const backup = isDirectoryMode() ? runtime.builtinTemplatesBackup : null;
  const templates = backup ? backup.templates : state.templates;
  const activeTemplateId = backup ? backup.activeTemplateId : state.activeTemplateId;
  return {
    version: STATE_VERSION,
    connection: { ...state.connection },
    templates: templates.map((t) => ({ id: t.id, name: t.name, content: t.content })),
    activeTemplateId,
    vehicleRange: { ...state.vehicleRange },
    selectedVehicles: [...state.selectedVehicles],
    intervalMs: state.intervalMs,
    maxRounds: state.maxRounds,
    infiniteLoop: state.infiniteLoop,
    refreshTime: state.refreshTime,
    autoTrainId: state.autoTrainId,
    browse: {
      partitions: [...state.browse.partitions],
      offset: state.browse.offset,
      limit: state.browse.limit,
      timeoutMs: state.browse.timeoutMs,
    },
    messageDirPath: state.messageDirPath || "",
  };
}

function hydrateState(saved) {
  if (!saved || typeof saved !== "object" || Array.isArray(saved)) return false;
  const savedVersion = Number(saved.version) || 1;
  state.directory = { active: false, path: "", revision: "", scannedAtMs: 0 };
  runtime.builtinTemplatesBackup = null;
  runtime.dirDirty.clear();
  runtime.dirWriting.clear();
  clearTimeout(runtime.dirWriteTimer);
  runtime.dirWriteTimer = null;
  runtime.dirErrorNotified = false;
  state.connection = normalizeConnection(saved.connection);

  if (Array.isArray(saved.templates)) {
    const seen = new Set();
    const templates = [];
    for (const raw of saved.templates.slice(0, MAX_TEMPLATES)) {
      if (!raw || typeof raw !== "object") continue;
      let id = typeof raw.id === "string" && raw.id ? raw.id : nextTemplateId();
      while (seen.has(id)) id = nextTemplateId();
      seen.add(id);
      templates.push({
        id,
        name: typeof raw.name === "string" ? raw.name.slice(0, 40) : "",
        content: typeof raw.content === "string" ? raw.content : "",
      });
    }
    if (templates.length) {
      state.templates = templates;
      state.activeTemplateId = templates.some((t) => t.id === saved.activeTemplateId)
        ? saved.activeTemplateId
        : templates[0].id;
    }
  }

  let range = { start: 1, end: 42 };
  if (saved.vehicleRange && typeof saved.vehicleRange === "object") {
    const start = Number(saved.vehicleRange.start);
    const end = Number(saved.vehicleRange.end);
    if (Number.isInteger(start) && Number.isInteger(end) && start >= 1 && end <= MAX_VEHICLES && start <= end) {
      range = { start, end };
    }
  }
  let selected = null;
  if (savedVersion >= 2 && Array.isArray(saved.selectedVehicles)) {
    selected = dedupeInts(saved.selectedVehicles, 1, MAX_VEHICLES);
    if (selected.length) {
      range = {
        start: Math.min(range.start, selected[0]),
        end: Math.max(range.end, selected[selected.length - 1]),
      };
    }
  }
  state.vehicleRange = range;
  state.selectedVehicles = selected === null ? [] : selected;

  const interval = Number(saved.intervalMs);
  state.intervalMs = savedVersion >= 2 && Number.isInteger(interval) && interval >= 0 && interval <= MAX_INTERVAL_MS ? interval : 500;
  const rounds = Number(saved.maxRounds);
  state.maxRounds = Number.isInteger(rounds) && rounds >= 1 && rounds <= MAX_ROUNDS ? rounds : 1;
  state.infiniteLoop = Boolean(saved.infiniteLoop);
  state.refreshTime = saved.refreshTime === undefined ? true : Boolean(saved.refreshTime);
  state.autoTrainId = saved.autoTrainId === undefined ? true : Boolean(saved.autoTrainId);

  if (saved.browse && typeof saved.browse === "object") {
    const b = saved.browse;
    state.browse.partitions = Array.isArray(b.partitions) ? dedupeInts(b.partitions, 0, 1000000) : [];
    state.browse.offset = b.offset === "earliest" ? "earliest" : "latest";
    const limit = Number(b.limit);
    state.browse.limit = LIMIT_OPTIONS.includes(limit) ? limit : 20;
    const timeout = Number(b.timeoutMs);
    state.browse.timeoutMs = TIMEOUT_OPTIONS.includes(timeout) ? timeout : 3000;
  }
  state.messageDirPath = typeof saved.messageDirPath === "string" ? saved.messageDirPath.trim() : "";
  return true;
}

function renderSaveStatus() {
  const map = {
    saved: ["配置已保存", ""],
    saving: ["正在保存…", "saving"],
    unsaved: ["有未保存的更改", "saving"],
    error: ["保存失败", "error"],
  };
  const entry = map[runtime.saveStatus] || map.saved;
  saveText.textContent = entry[0];
  saveLine.classList.remove("saving", "error");
  if (entry[1]) saveLine.classList.add(entry[1]);
}

function scheduleSave(delay = 500) {
  runtime.saveStatus = "unsaved";
  renderSaveStatus();
  clearTimeout(runtime.saveTimer);
  runtime.saveTimer = window.setTimeout(() => {
    saveNow();
  }, delay);
}

async function saveNow() {
  clearTimeout(runtime.saveTimer);
  runtime.saveTimer = null;
  runtime.saveStatus = "saving";
  renderSaveStatus();
  const seq = ++runtime.saveSeq;
  try {
    await invoke("save_state", { state: serializeState() });
    if (seq === runtime.saveSeq) {
      runtime.saveStatus = "saved";
      renderSaveStatus();
    }
  } catch (error) {
    if (seq === runtime.saveSeq) {
      runtime.saveStatus = "error";
      renderSaveStatus();
      toast(errorText(error), "error", "保存本地配置失败");
    }
  }
}

/* ============================================================
   Template engine (mirrors Rust backend)
   ============================================================ */
function isInsideJsonString(text, index) {
  let inString = false;
  let escaped = false;
  for (let i = 0; i < index; i += 1) {
    const ch = text[i];
    if (escaped) {
      escaped = false;
      continue;
    }
    if (inString && ch === "\\") {
      escaped = true;
      continue;
    }
    if (ch === '"') inString = !inString;
  }
  return inString;
}

function buildTemplateProbe(content) {
  const tokens = [];
  const probe = content.replace(PLACEHOLDER_REGEX, (match, _name, offset) => {
    const inString = isInsideJsonString(content, offset);
    const sentinel = `__KF_PH_${SENTINEL_NONCE}_${tokens.length}__`;
    tokens.push({ original: match, sentinel, inString });
    return inString ? sentinel : `"${sentinel}"`;
  });
  return { probe, tokens };
}

function restoreTemplateJson(json, tokens) {
  let out = json;
  for (const token of tokens) {
    if (token.inString) {
      out = out.split(token.sentinel).join(token.original);
    } else {
      out = out.split(`"${token.sentinel}"`).join(token.original);
    }
  }
  return out;
}

function analyzeTemplate(content) {
  const text = String(content ?? "");
  let valid = false;
  let parsed = null;
  let error = null;
  if (!text.trim()) {
    error = "内容为空";
  } else {
    const { probe } = buildTemplateProbe(text);
    try {
      parsed = JSON.parse(probe);
      valid = true;
    } catch (err) {
      error = errorText(err);
    }
  }
  let signals = 0;
  if (valid && parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
    const sig = parsed.signals;
    if (sig && typeof sig === "object" && !Array.isArray(sig)) signals = Object.keys(sig).length;
  }
  const names = new Set();
  for (const match of text.matchAll(PLACEHOLDER_REGEX)) names.add(match[1]);
  return {
    valid,
    error,
    signals,
    placeholders: names.size,
    bytes: utf8Bytes(text),
  };
}

function nextTemplateId() {
  runtime.templateSeq += 1;
  return `tpl-${Date.now().toString(36)}-${runtime.templateSeq}`;
}

function activeTemplate() {
  return state.templates.find((t) => t.id === state.activeTemplateId) || state.templates[0] || null;
}

function isDirectoryMode() {
  return Boolean(state.directory.active);
}

function directoryFileLabel(fileName) {
  const raw = String(fileName || "");
  return raw.replace(/\.json$/i, "") || raw;
}

function snapshotToDirectoryTemplates(snapshot) {
  const files = Array.isArray(snapshot && snapshot.files) ? snapshot.files : [];
  return files.map((file) => ({
    id: `file:${file.fileName}`,
    name: directoryFileLabel(file.fileName),
    content: typeof file.content === "string" ? file.content : "",
    fileName: file.fileName,
    filePath: file.path,
    modifiedMs: file.modifiedMs || 0,
  }));
}

function analyzeActiveTemplate() {
  clearTimeout(runtime.metaTimer);
  runtime.metaTimer = null;
  const tpl = activeTemplate();
  if (!tpl) return runtime.templateMeta;
  const analysis = analyzeTemplate(tpl.content);
  runtime.templateMeta = { ...analysis, ready: true };
  templateSizeChip.textContent = fmtBytes(analysis.bytes);
  jsonState.classList.toggle("valid", analysis.valid);
  jsonState.classList.toggle("invalid", !analysis.valid);
  jsonStateText.textContent = analysis.valid ? "JSON 有效" : `JSON 无效 · ${truncate(analysis.error || "解析失败", 96)}`;
  jsonState.title = analysis.valid ? "当前模板 JSON 有效" : analysis.error || "JSON 解析失败";
  signalCount.textContent = `信号 ${fmtNum(analysis.signals)}`;
  placeholderCount.textContent = `占位符 ${analysis.placeholders}`;
  updatePlanSummary();
  renderSendControls();
  return runtime.templateMeta;
}

function validateAllTemplates() {
  for (let i = 0; i < state.templates.length; i += 1) {
    const tpl = state.templates[i];
    const name = isDirectoryMode()
      ? tpl.fileName || `文件 ${i + 1}`
      : tpl.name.trim() || `报文 ${i + 1}`;
    if (!tpl.content.trim()) return `模板「${name}」的内容为空`;
    const { probe } = buildTemplateProbe(tpl.content);
    try {
      JSON.parse(probe);
    } catch (err) {
      return `模板「${name}」不是有效的 JSON：${errorText(err)}`;
    }
  }
  return null;
}

function renderTemplateTabs() {
  const scroll = templateTabs.scrollLeft;
  const dir = isDirectoryMode();
  templateCountLabel.textContent = dir
    ? `${state.templates.length} 个文件 · 目录循环`
    : `${state.templates.length} 条模板`;
  templateTabs.innerHTML = state.templates
    .map((tpl, index) => {
      const active = tpl.id === state.activeTemplateId;
      const label = dir
        ? tpl.fileName || `文件 ${index + 1}`
        : tpl.name.trim() || `报文 ${index + 1}`;
      const close =
        !dir && state.templates.length > 1
          ? `<button class="tab-close" type="button" data-close-template="${escapeHtml(tpl.id)}" title="删除模板" aria-label="删除模板 ${escapeHtml(label)}"><svg class="icon"><use href="#i-x"></use></svg></button>`
          : "";
      const dirty = dir && tpl.fileName && runtime.dirDirty.has(tpl.fileName);
      const dirtyDot = dirty ? '<span class="tab-dirty" title="修改待保存"></span>' : "";
      return `<div class="template-tab ${active ? "active" : ""}" role="tab" tabindex="0" aria-selected="${active}" data-template-id="${escapeHtml(tpl.id)}" title="${escapeHtml(label)}">
        <span class="tab-idx">${pad2(index + 1)}</span><span class="tab-name">${escapeHtml(label)}</span>${dirtyDot}${close}
      </div>`;
    })
    .join("");
  templateTabs.scrollLeft = scroll;
}

/* ============================================================
   Editor find (Ctrl+F)
   ============================================================ */
function isEditorFindOpen() {
  return runtime.editorFind.open && !editorFindBar.classList.contains("hidden");
}

function collectEditorFindMatches(query) {
  const value = templateEditor.value;
  if (!query) return { matches: [], truncated: false };
  const needle = query.toLowerCase();
  const haystack = value.toLowerCase();
  const matches = [];
  let index = 0;
  while ((index = haystack.indexOf(needle, index)) !== -1) {
    matches.push({ start: index, end: index + needle.length });
    if (matches.length >= MAX_FIND_MATCHES) return { matches, truncated: true };
    index += needle.length;
  }
  return { matches, truncated: false };
}

function pickEditorFindIndex(matches, anchor) {
  if (!matches.length) return -1;
  const index = matches.findIndex((match) => match.end > anchor);
  return index === -1 ? 0 : index;
}

function renderEditorFindState() {
  const ef = runtime.editorFind;
  const total = ef.matches.length;
  const empty = ef.query.length > 0 && total === 0;
  editorFindCount.classList.toggle("no-match", empty);
  if (!ef.query) editorFindCount.textContent = "0 / 0";
  else if (!total) editorFindCount.textContent = "无匹配";
  else editorFindCount.textContent = `${ef.index + 1} / ${total}${ef.truncated ? "+" : ""}`;
  editorFindPrev.disabled = total === 0;
  editorFindNext.disabled = total === 0;
}

function measureEditorTextWidth(text) {
  if (!text) return 0;
  const style = window.getComputedStyle(templateEditor);
  const span = document.createElement("span");
  span.style.position = "absolute";
  span.style.left = "-9999px";
  span.style.top = "-9999px";
  span.style.visibility = "hidden";
  span.style.whiteSpace = "pre";
  span.style.fontStyle = style.fontStyle;
  span.style.fontWeight = style.fontWeight;
  span.style.fontSize = style.fontSize;
  span.style.fontFamily = style.fontFamily;
  span.style.tabSize = style.tabSize || "2";
  span.textContent = text;
  document.body.appendChild(span);
  const width = span.getBoundingClientRect().width;
  span.remove();
  return width;
}

function getEditorFindLineHeight(value) {
  const style = window.getComputedStyle(templateEditor);
  const fallback = Number.parseFloat(style.lineHeight) || 20;
  const scrollHeight = templateEditor.scrollHeight;
  const clientHeight = templateEditor.clientHeight;
  if (scrollHeight <= clientHeight + 1) return fallback;
  const padTop = Number.parseFloat(style.paddingTop) || 13;
  const padBottom = Number.parseFloat(style.paddingBottom) || 13;
  const lineCount = value.split("\n").length;
  const measured = (scrollHeight - padTop - padBottom) / Math.max(1, lineCount);
  return Number.isFinite(measured) && measured > 4 ? measured : fallback;
}

function editorFindLineIndex(lineStarts, offset) {
  let low = 0;
  let high = lineStarts.length - 1;
  while (low <= high) {
    const mid = (low + high) >> 1;
    if (lineStarts[mid] <= offset) low = mid + 1;
    else high = mid - 1;
  }
  return Math.max(0, high);
}

function clearEditorFindHighlights() {
  editorFindHighlights.replaceChildren();
  editorFindHighlights.classList.add("hidden");
}

function renderEditorFindHighlights() {
  const ef = runtime.editorFind;
  if (!isEditorFindOpen() || !ef.matches.length) {
    clearEditorFindHighlights();
    return;
  }
  const value = templateEditor.value;
  const viewWidth = templateEditor.clientWidth;
  const viewHeight = templateEditor.clientHeight;
  if (!viewWidth || !viewHeight) {
    clearEditorFindHighlights();
    return;
  }
  const style = window.getComputedStyle(templateEditor);
  const lineHeight = getEditorFindLineHeight(value);
  const padTop = Number.parseFloat(style.paddingTop) || 13;
  const padLeft = Number.parseFloat(style.paddingLeft) || 15;
  const scrollTop = templateEditor.scrollTop;
  const scrollLeft = templateEditor.scrollLeft;
  const lineStarts = [0];
  let newline = value.indexOf("\n");
  while (newline !== -1) {
    lineStarts.push(newline + 1);
    newline = value.indexOf("\n", newline + 1);
  }
  const firstLine = Math.max(0, Math.floor((scrollTop - padTop) / lineHeight));
  const lastLine = Math.min(
    lineStarts.length - 1,
    Math.ceil((scrollTop + viewHeight - padTop) / lineHeight),
  );
  const rangeStart = lineStarts[firstLine];
  const rangeEnd = lastLine + 1 < lineStarts.length ? lineStarts[lastLine + 1] : value.length;
  let low = 0;
  let high = ef.matches.length;
  while (low < high) {
    const mid = (low + high) >> 1;
    if (ef.matches[mid].end <= rangeStart) low = mid + 1;
    else high = mid;
  }
  const fragment = document.createDocumentFragment();
  let boxCount = 0;
  for (let i = low; i < ef.matches.length && boxCount < 400; i += 1) {
    const match = ef.matches[i];
    if (match.start >= rangeEnd) break;
    const lineIndex = editorFindLineIndex(lineStarts, match.start);
    const lineStart = lineStarts[lineIndex];
    const left = padLeft + measureEditorTextWidth(value.slice(lineStart, match.start)) - scrollLeft;
    const top = padTop + lineIndex * lineHeight - scrollTop;
    const width = Math.max(1, measureEditorTextWidth(value.slice(match.start, match.end)));
    if (left > viewWidth || left + width < 0 || top > viewHeight || top + lineHeight < 0) continue;
    const box = document.createElement("div");
    box.className = "find-highlight" + (i === ef.index ? " is-current" : "");
    box.style.left = `${left}px`;
    box.style.top = `${top}px`;
    box.style.width = `${width}px`;
    box.style.height = `${lineHeight}px`;
    fragment.appendChild(box);
    boxCount += 1;
  }
  editorFindHighlights.style.left = `${templateEditor.offsetLeft + templateEditor.clientLeft}px`;
  editorFindHighlights.style.top = `${templateEditor.offsetTop + templateEditor.clientTop}px`;
  editorFindHighlights.style.width = `${viewWidth}px`;
  editorFindHighlights.style.height = `${viewHeight}px`;
  editorFindHighlights.replaceChildren(fragment);
  editorFindHighlights.classList.toggle("hidden", boxCount === 0);
}

function scrollEditorFindRangeIntoView(start, end) {
  const value = templateEditor.value;
  let lineStart = start;
  while (lineStart > 0 && value.charCodeAt(lineStart - 1) !== 10) lineStart -= 1;
  let lineEnd = value.indexOf("\n", start);
  if (lineEnd === -1) lineEnd = value.length;
  let lineIndex = 0;
  for (let i = 0; i < lineStart; i += 1) {
    if (value.charCodeAt(i) === 10) lineIndex += 1;
  }
  const style = window.getComputedStyle(templateEditor);
  const lineHeight = getEditorFindLineHeight(value);
  const padTop = Number.parseFloat(style.paddingTop) || 13;
  const padLeft = Number.parseFloat(style.paddingLeft) || 15;
  const contentTop = padTop + lineIndex * lineHeight;
  const viewHeight = templateEditor.clientHeight;
  const marginY = lineHeight;
  const top = templateEditor.scrollTop;
  const bottom = top + viewHeight;
  if (contentTop - marginY < top) {
    templateEditor.scrollTop = Math.max(0, contentTop - marginY);
  } else if (contentTop + lineHeight + marginY > bottom) {
    templateEditor.scrollTop = Math.max(0, contentTop + lineHeight * 2 - viewHeight);
  }
  const prefix = value.slice(lineStart, start);
  const matchText = value.slice(start, Math.min(end, lineEnd));
  const x1 = padLeft + measureEditorTextWidth(prefix);
  const x2 = x1 + measureEditorTextWidth(matchText);
  const viewWidth = templateEditor.clientWidth;
  const marginX = 28;
  const left = templateEditor.scrollLeft;
  const right = left + viewWidth;
  if (x1 - marginX < left) {
    templateEditor.scrollLeft = Math.max(0, x1 - marginX);
  } else if (x2 + marginX > right) {
    templateEditor.scrollLeft = Math.max(0, x2 + marginX - viewWidth);
  }
}

function selectEditorFindMatch(index, { scroll = true } = {}) {
  const ef = runtime.editorFind;
  const total = ef.matches.length;
  if (!total) return;
  ef.index = ((index % total) + total) % total;
  const match = ef.matches[ef.index];
  templateEditor.setSelectionRange(match.start, match.end);
  if (scroll) scrollEditorFindRangeIntoView(match.start, match.end);
  renderEditorFindState();
  renderEditorFindHighlights();
}

function runEditorFind({ anchor = runtime.editorFind.anchor, jump = true } = {}) {
  const ef = runtime.editorFind;
  const query = editorFindInput.value;
  const result = collectEditorFindMatches(query);
  ef.query = query;
  ef.matches = result.matches;
  ef.truncated = result.truncated;
  ef.index = pickEditorFindIndex(result.matches, anchor);
  renderEditorFindState();
  if (jump && ef.index >= 0) selectEditorFindMatch(ef.index, { scroll: true });
  else renderEditorFindHighlights();
}

function refreshEditorFindAfterEditorChange() {
  const ef = runtime.editorFind;
  if (!isEditorFindOpen()) return;
  clearTimeout(ef.timer);
  ef.timer = null;
  const length = templateEditor.value.length;
  const jump = document.activeElement !== templateEditor;
  const anchor = Math.min(jump ? ef.anchor : templateEditor.selectionStart, length);
  runEditorFind({ anchor, jump });
}

function scheduleEditorFindRefresh() {
  const ef = runtime.editorFind;
  if (!isEditorFindOpen()) return;
  clearTimeout(ef.timer);
  ef.timer = window.setTimeout(() => {
    ef.timer = null;
    if (!isEditorFindOpen()) return;
    runEditorFind({
      anchor: Math.min(templateEditor.selectionStart, templateEditor.value.length),
      jump: false,
    });
  }, 140);
}

function openEditorFind() {
  const ef = runtime.editorFind;
  clearTimeout(ef.inputTimer);
  ef.inputTimer = null;
  const start = templateEditor.selectionStart;
  const end = templateEditor.selectionEnd;
  const selected = end > start ? templateEditor.value.slice(start, end) : "";
  if (selected && selected.length <= 200 && !/[\r\n]/.test(selected)) {
    editorFindInput.value = selected;
  }
  ef.anchor = start;
  ef.open = true;
  editorFindBar.classList.remove("hidden");
  editorFindInput.focus({ preventScroll: true });
  editorFindInput.select();
  runEditorFind({ anchor: ef.anchor, jump: true });
}

function closeEditorFind({ focusEditor = false } = {}) {
  const ef = runtime.editorFind;
  clearTimeout(ef.timer);
  ef.timer = null;
  clearTimeout(ef.inputTimer);
  ef.inputTimer = null;
  ef.open = false;
  ef.query = "";
  ef.matches = [];
  ef.index = -1;
  ef.truncated = false;
  editorFindBar.classList.add("hidden");
  clearEditorFindHighlights();
  renderEditorFindState();
  if (focusEditor) templateEditor.focus({ preventScroll: true });
}

function moveEditorFind(delta) {
  const ef = runtime.editorFind;
  if (ef.query !== editorFindInput.value) {
    runEditorFind({ anchor: ef.anchor, jump: true });
    return;
  }
  if (!ef.matches.length) return;
  const total = ef.matches.length;
  const next = ef.index < 0 ? 0 : (ef.index + delta + total) % total;
  selectEditorFindMatch(next, { scroll: true });
}

function canOpenEditorFindFromFocus() {
  if (runtime.view !== "send") return false;
  const active = document.activeElement;
  if (!active || active === document.body) return true;
  if (active === templateEditor || editorFindBar.contains(active)) return true;
  if (active instanceof HTMLInputElement || active instanceof HTMLTextAreaElement || active instanceof HTMLSelectElement) {
    return false;
  }
  return viewSend.contains(active);
}

function renderEditor() {
  clearTimeout(runtime.metaTimer);
  runtime.metaTimer = null;
  const tpl = activeTemplate();
  if (!tpl) return;
  const dir = isDirectoryMode();
  templateNameLabel.textContent = dir ? "报文文件" : "模板名称";
  templateName.value = dir ? tpl.fileName || "" : tpl.name;
  templateName.disabled = isLocked() || dir;
  templateEditor.value = tpl.content;
  templateEditor.scrollTop = 0;
  templateEditor.scrollLeft = 0;
  renderTemplateTabs();
  analyzeActiveTemplate();
  refreshEditorFindAfterEditorChange();
}

function switchTemplate(id) {
  if (isLocked() || id === state.activeTemplateId) return;
  if (!state.templates.some((t) => t.id === id)) return;
  if (isDirectoryMode()) {
    flushDirectoryEdits().catch((error) => console.error("flush directory", error));
  }
  state.activeTemplateId = id;
  renderEditor();
  if (!isDirectoryMode()) scheduleSave();
  else renderDirectoryBar();
}

function addTemplate() {
  if (isLocked() || isDirectoryMode()) return;
  if (state.templates.length >= MAX_TEMPLATES) {
    toast(`最多支持 ${MAX_TEMPLATES} 条报文模板`, "warning", "模板数量已达上限");
    return;
  }
  const tpl = {
    id: nextTemplateId(),
    name: `报文 ${state.templates.length + 1}`,
    content: NEW_TEMPLATE_CONTENT,
  };
  state.templates.push(tpl);
  state.activeTemplateId = tpl.id;
  renderEditor();
  scheduleSave();
  templateEditor.focus();
}

function duplicateTemplate() {
  if (isLocked() || isDirectoryMode()) return;
  const current = activeTemplate();
  if (!current) return;
  if (state.templates.length >= MAX_TEMPLATES) {
    toast(`最多支持 ${MAX_TEMPLATES} 条报文模板`, "warning", "模板数量已达上限");
    return;
  }
  const baseName = current.name.trim() || "报文";
  const copy = {
    id: nextTemplateId(),
    name: `${baseName} 副本`.slice(0, 40),
    content: current.content,
  };
  const index = state.templates.findIndex((t) => t.id === current.id);
  state.templates.splice(index + 1, 0, copy);
  state.activeTemplateId = copy.id;
  renderEditor();
  scheduleSave();
  toast(`已复制模板「${copy.name}」`, "success");
}

function deleteTemplate(id) {
  if (isLocked() || isDirectoryMode()) return;
  if (state.templates.length <= 1) {
    toast("至少需要保留一条报文模板", "warning", "无法删除");
    return;
  }
  const index = state.templates.findIndex((t) => t.id === id);
  if (index === -1) return;
  const removed = state.templates[index];
  state.templates.splice(index, 1);
  if (state.activeTemplateId === id) {
    const next = state.templates[Math.min(index, state.templates.length - 1)];
    state.activeTemplateId = next.id;
  }
  renderEditor();
  scheduleSave();
  toast(`已删除模板「${removed.name.trim() || `报文 ${index + 1}`}」`, "info");
}

function transformActiveTemplate(kind) {
  if (isLocked()) return;
  const tpl = activeTemplate();
  if (!tpl) return;
  if (!tpl.content.trim()) {
    toast("模板内容为空，无法处理", "warning");
    return;
  }
  const { probe, tokens } = buildTemplateProbe(tpl.content);
  let parsed;
  try {
    parsed = JSON.parse(probe);
  } catch (error) {
    toast(errorText(error), "error", kind === "format" ? "无法格式化 JSON" : "无法压缩 JSON");
    return;
  }
  const json = kind === "format" ? JSON.stringify(parsed, null, 2) : JSON.stringify(parsed);
  const restored = restoreTemplateJson(json, tokens);
  tpl.content = restored;
  templateEditor.value = restored;
  templateEditor.scrollTop = 0;
  templateEditor.scrollLeft = 0;
  analyzeActiveTemplate();
  refreshEditorFindAfterEditorChange();
  if (isDirectoryMode()) {
    runtime.dirDirty.add(tpl.fileName);
    renderTemplateTabs();
    renderDirectoryBar();
    scheduleDirectoryWrite(0);
    toast(kind === "format" ? "已格式化，正在保存到目录文件" : "已压缩，正在保存到目录文件", "success");
  } else {
    scheduleSave();
    toast(kind === "format" ? "已格式化为易读的 JSON" : "已压缩为单行 JSON", "success");
  }
}

async function getSampleText() {
  if (runtime.sampleText !== null) return runtime.sampleText;
  const text = await invoke("sample_message");
  runtime.sampleText = text;
  return text;
}

async function loadSampleIntoActive() {
  if (isLocked() || isDirectoryMode()) return;
  try {
    const sample = await getSampleText();
    const tpl = activeTemplate();
    if (!tpl) return;
    tpl.content = sample;
    if (!tpl.name.trim()) tpl.name = "示例报文";
    templateName.value = tpl.name;
    templateEditor.value = sample;
    templateEditor.scrollTop = 0;
    templateEditor.scrollLeft = 0;
    renderTemplateTabs();
    const meta = analyzeActiveTemplate();
    refreshEditorFindAfterEditorChange();
    scheduleSave();
    if (meta.valid) {
      toast(`已载入示例报文（${fmtNum(meta.signals)} 个信号）`, "success");
    } else {
      toast("已载入示例文件，但内容未能通过 JSON 校验", "warning");
    }
  } catch (error) {
    toast(errorText(error), "error", "载入示例失败");
  }
}

async function importTemplateFile(file) {
  if (!file) return;
  if (isLocked() || isDirectoryMode()) return;
  if (file.size > 20 * 1024 * 1024) {
    toast("文件超过 20 MB，暂不支持导入", "warning", "文件过大");
    return;
  }
  try {
    const text = await file.text();
    if (!text.trim()) {
      toast("文件内容为空", "warning", "无法导入");
      return;
    }
    const tpl = activeTemplate();
    if (!tpl) return;
    tpl.content = text;
    const baseName = file.name.replace(/\.[^.]+$/, "").trim().slice(0, 40);
    if (baseName) tpl.name = baseName;
    templateName.value = tpl.name;
    templateEditor.value = text;
    templateEditor.scrollTop = 0;
    templateEditor.scrollLeft = 0;
    renderTemplateTabs();
    const meta = analyzeActiveTemplate();
    refreshEditorFindAfterEditorChange();
    scheduleSave();
    if (meta.valid) toast(`已导入 ${file.name}`, "success");
    else toast("文件已导入，但当前内容未通过 JSON 校验", "warning");
  } catch (error) {
    toast(errorText(error), "error", "读取文件失败");
  }
}

/* ============================================================
   Message directory mode (.json files, cached scan, auto-save)
   ============================================================ */
function directoryBusyWithEdits() {
  return runtime.dirDirty.size > 0 || runtime.dirWriting.size > 0;
}

function scheduleDirectoryWrite(delay = DIR_WRITE_DEBOUNCE_MS) {
  if (!isDirectoryMode()) return;
  clearTimeout(runtime.dirWriteTimer);
  runtime.dirWriteTimer = window.setTimeout(() => {
    runtime.dirWriteTimer = null;
    const tpl = activeTemplate();
    if (!isDirectoryMode() || !tpl || !tpl.fileName || !runtime.dirDirty.has(tpl.fileName)) return;
    writeDirectoryFile(tpl);
  }, delay);
}

async function writeDirectoryFile(tpl) {
  if (!isDirectoryMode() || !tpl || !tpl.fileName) return true;
  const file = tpl.fileName;
  if (runtime.dirWriting.has(file)) return runtime.dirWriting.get(file);
  const content = tpl.content;
  if (!analyzeTemplate(content).valid) return false;
  const dirPath = state.directory.path;
  const run = (async () => {
    try {
      const ack = await invoke("write_message_file", { dirPath, fileName: file, content });
      const current = state.templates.find((t) => t.fileName === file);
      if (current) current.modifiedMs = ack.modifiedMs ?? current.modifiedMs;
      if (current && current.content === content) runtime.dirDirty.delete(file);
      return true;
    } catch (error) {
      toast(errorText(error), "error", `保存 ${file} 失败`);
      return false;
    } finally {
      runtime.dirWriting.delete(file);
      const current = state.templates.find((t) => t.fileName === file);
      if (isDirectoryMode() && current && runtime.dirDirty.has(file) && state.activeTemplateId === current.id) {
        scheduleDirectoryWrite(250);
      }
      renderTemplateTabs();
      renderDirectoryBar();
    }
  })();
  runtime.dirWriting.set(file, run);
  return run;
}

async function flushDirectoryEdits() {
  if (!isDirectoryMode()) return true;
  clearTimeout(runtime.dirWriteTimer);
  runtime.dirWriteTimer = null;
  for (let guard = 0; guard < 20 && runtime.dirWriting.size > 0; guard += 1) {
    await Promise.allSettled(Array.from(runtime.dirWriting.values()));
  }
  for (const file of Array.from(runtime.dirDirty)) {
    const tpl = state.templates.find((t) => t.fileName === file);
    if (!tpl) {
      runtime.dirDirty.delete(file);
      continue;
    }
    if (!analyzeTemplate(tpl.content).valid) continue;
    const inflight = runtime.dirWriting.get(file);
    if (inflight) await inflight;
    const latest = state.templates.find((t) => t.fileName === file);
    if (latest && runtime.dirDirty.has(file) && analyzeTemplate(latest.content).valid) {
      await writeDirectoryFile(latest);
    }
  }
  return runtime.dirDirty.size === 0 && runtime.dirWriting.size === 0;
}

function applyDirectorySnapshot(snapshot) {
  const previousActiveFile = activeTemplate()?.fileName || "";
  const nextTemplates = snapshotToDirectoryTemplates(snapshot);
  state.templates = nextTemplates;
  const preferred = previousActiveFile
    ? nextTemplates.find((t) => t.fileName === previousActiveFile)
    : null;
  state.activeTemplateId = preferred ? preferred.id : (nextTemplates[0]?.id || "");
  state.directory.revision = snapshot.revision;
  state.directory.scannedAtMs = snapshot.scannedAtMs || 0;
  runtime.dirDirty.clear();
  renderDirectoryBar();
  const current = activeTemplate();
  if (!current) return;
  const currentName = current.fileName || "";
  const editorMatches = templateEditor.value === current.content && templateName.value === currentName;
  if (!editorMatches) {
    renderEditor();
  } else {
    renderTemplateTabs();
    analyzeActiveTemplate();
  }
  updatePlanSummary();
  renderSendControls();
  renderDirectoryBar();
}

function renderDirectoryBar() {
  if (!messageDirPath) return;
  const active = isDirectoryMode();
  const locked = isLocked() || runtime.loading;
  if (active) {
    messageDirPath.textContent = state.directory.path;
    messageDirPath.title = state.directory.path;
    messageDirPath.classList.add("active");
    dirBadge.classList.remove("hidden");
    dirBadge.textContent = `目录循环 · ${state.templates.length} 个文件`;
    btnDirChoose.textContent = "更换目录";
    btnDirChoose.title = "更换报文目录（当前目录有未保存修改时会先尝试保存）";
    btnDirRefresh.classList.remove("hidden");
    btnDirExit.classList.remove("hidden");
  } else {
    messageDirPath.textContent = "未选择目录 · 使用本机模板";
    messageDirPath.title = "选择存放 .json 报文的目录；目录内文件按文件名顺序循环发送";
    messageDirPath.classList.remove("active");
    dirBadge.classList.add("hidden");
    btnDirChoose.textContent = "选择目录";
    btnDirChoose.title = "选择存放 .json 报文的目录";
    btnDirRefresh.classList.add("hidden");
    btnDirExit.classList.add("hidden");
  }
  btnDirChoose.disabled = locked || runtime.dirLoading;
  btnDirRefresh.disabled = !active || locked || runtime.dirLoading || runtime.dirPolling;
  btnDirExit.disabled = !active || locked || runtime.dirLoading;
}

async function enterMessageDirectory(path, { announce = true } = {}) {
  if (runtime.loading || runtime.dirLoading || runtime.isSending || runtime.isStarting) return false;
  const target = String(path || "").trim();
  if (!target) return false;
  if (isDirectoryMode() && directoryBusyWithEdits()) {
    if (announce) toast("当前目录报文尚有修改未保存，请等待自动保存完成后再切换目录。", "warning", "无法切换报文目录");
    return false;
  }
  runtime.dirLoading = true;
  renderDirectoryBar();
  try {
    const snap = await invoke("scan_message_dir", { path: target, force: false });
    const wasActive = isDirectoryMode();
    const previousActiveFile = activeTemplate()?.fileName || "";
    const nextTemplates = snapshotToDirectoryTemplates(snap);
    if (!wasActive) {
      runtime.builtinTemplatesBackup = {
        templates: state.templates.map((t) => ({ ...t })),
        activeTemplateId: state.activeTemplateId,
      };
    }
    state.directory.active = true;
    state.directory.path = snap.path;
    state.directory.revision = snap.revision;
    state.directory.scannedAtMs = snap.scannedAtMs || 0;
    state.messageDirPath = snap.path;
    runtime.dirErrorNotified = false;
    runtime.dirDirty.clear();
    state.templates = nextTemplates;
    const preferred = previousActiveFile
      ? nextTemplates.find((t) => t.fileName === previousActiveFile)
      : null;
    state.activeTemplateId = preferred ? preferred.id : (nextTemplates[0]?.id || "");
    runtime.dirLoading = false;
    renderEditor();
    renderDirectoryBar();
    updatePlanSummary();
    renderSendControls();
    scheduleSave();
    if (announce) {
      toast(`已载入报文目录：${snap.files.length} 个 JSON 文件（读取 ${snap.loadedFiles}，缓存 ${snap.cachedFiles}）。将按文件名顺序循环发送。`, "success", "目录模式已启用");
    }
    return true;
  } catch (error) {
    runtime.dirLoading = false;
    renderDirectoryBar();
    if (announce) toast(errorText(error), "error", "无法加载报文目录");
    return false;
  }
}

async function restoreMessageDirectory() {
  if (!state.messageDirPath) return;
  const target = state.messageDirPath;
  const ok = await enterMessageDirectory(target, { announce: false });
  if (ok) return;
  state.messageDirPath = "";
  state.directory = { active: false, path: "", revision: "", scannedAtMs: 0 };
  runtime.dirDirty.clear();
  toast("上次使用的报文目录不可用，已恢复本机模板。请检查目录是否存在或重新选择。", "warning", "报文目录未加载");
  renderDirectoryBar();
  updatePlanSummary();
  renderSendControls();
  scheduleSave();
}

async function chooseMessageDirectory() {
  if (runtime.loading || runtime.dirLoading || runtime.isSending || runtime.isStarting) return;
  if (isDirectoryMode() && directoryBusyWithEdits()) {
    const ok = await flushDirectoryEdits();
    if (!ok) {
      toast("当前目录报文有未保存的修改，无法更换目录。请修正无效 JSON 或检查目录写入权限。", "warning", "无法更换报文目录");
      return;
    }
  }
  let picked = "";
  try {
    picked = await invoke("pick_message_dir");
  } catch (error) {
    toast(errorText(error), "error", "选择报文目录失败");
    return;
  }
  if (!picked) return;
  await enterMessageDirectory(picked, { announce: true });
}

async function refreshMessageDirectory() {
  if (!isDirectoryMode() || runtime.dirLoading || runtime.isSending || runtime.isStarting) return;
  if (directoryBusyWithEdits()) {
    toast("目录报文有未保存的修改，请稍候片刻再刷新。", "warning", "暂时无法刷新目录");
    return;
  }
  const path = state.directory.path;
  runtime.dirLoading = true;
  renderDirectoryBar();
  renderSendControls();
  updatePlanSummary();
  try {
    const snap = await invoke("scan_message_dir", { path, force: false });
    if (!isDirectoryMode() || state.directory.path !== path) return;
    runtime.dirErrorNotified = false;
    const changed = snap.revision !== state.directory.revision;
    if (changed) applyDirectorySnapshot(snap);
    else state.directory.scannedAtMs = snap.scannedAtMs || 0;
    const cacheNote = `读取 ${snap.loadedFiles} 个，缓存 ${snap.cachedFiles} 个`;
    toast(changed ? `目录已变化并重新加载（${cacheNote}）` : `目录内容没有变化（${cacheNote}）`, "success", "报文目录已刷新");
  } catch (error) {
    toast(errorText(error), "error", "刷新报文目录失败");
  } finally {
    runtime.dirLoading = false;
    renderDirectoryBar();
    updatePlanSummary();
    renderSendControls();
  }
}

async function pollMessageDirectory() {
  if (
    !isDirectoryMode() || runtime.loading || runtime.dirLoading ||
    runtime.isSending || runtime.isStarting || runtime.dirPolling
  ) return;
  if (directoryBusyWithEdits()) return;
  const path = state.directory.path;
  runtime.dirPolling = true;
  renderDirectoryBar();
  try {
    const snap = await invoke("scan_message_dir", { path, force: false });
    if (!isDirectoryMode() || state.directory.path !== path) return;
    runtime.dirErrorNotified = false;
    if (snap.revision !== state.directory.revision) applyDirectorySnapshot(snap);
    else state.directory.scannedAtMs = snap.scannedAtMs || 0;
  } catch (error) {
    if (isDirectoryMode() && state.directory.path === path && !runtime.dirErrorNotified) {
      runtime.dirErrorNotified = true;
      toast(`${errorText(error)}；当前仍保留已加载的报文，可点击「刷新」重试或退出目录。`, "error", "报文目录不可用");
    }
  } finally {
    runtime.dirPolling = false;
    renderDirectoryBar();
  }
}

async function exitMessageDirectory() {
  if (!isDirectoryMode() || runtime.loading || runtime.dirLoading || runtime.isSending || runtime.isStarting) return;
  if (directoryBusyWithEdits()) {
    const ok = await flushDirectoryEdits();
    if (!ok) {
      toast("当前目录报文有未保存的修改，无法退出目录。请修正无效 JSON 或检查目录写入权限后再试。", "warning", "无法退出目录");
      return;
    }
  }
  clearTimeout(runtime.dirWriteTimer);
  runtime.dirWriteTimer = null;
  runtime.dirDirty.clear();
  runtime.dirWriting.clear();
  const backup = runtime.builtinTemplatesBackup;
  state.templates = backup && backup.templates.length
    ? backup.templates.map((t) => ({ ...t }))
    : [{ id: nextTemplateId(), name: "示例报文", content: NEW_TEMPLATE_CONTENT }];
  state.activeTemplateId = backup && state.templates.some((t) => t.id === backup.activeTemplateId)
    ? backup.activeTemplateId
    : state.templates[0].id;
  state.directory = { active: false, path: "", revision: "", scannedAtMs: 0 };
  state.messageDirPath = "";
  runtime.builtinTemplatesBackup = null;
  runtime.dirErrorNotified = false;
  renderEditor();
  renderDirectoryBar();
  updatePlanSummary();
  renderSendControls();
  scheduleSave();
  toast("已退出报文目录模式，恢复本机模板。", "info");
}

/* ============================================================
   Send plan & vehicle selection
   ============================================================ */
function isLocked() {
  return runtime.loading || runtime.isSending || runtime.isStarting || runtime.dirLoading;
}

function isVehicleAvailable(vehicle) {
  if (!state.connectionInfo) return true;
  return vehicle <= state.connectionInfo.partitionCount;
}

function getPlanParamError() {
  if (!Number.isInteger(state.intervalMs) || state.intervalMs < 0 || state.intervalMs > MAX_INTERVAL_MS) {
    return `报文间隔需为 0–${fmtNum(MAX_INTERVAL_MS)} ms 之间的整数`;
  }
  if (!state.infiniteLoop) {
    if (!Number.isInteger(state.maxRounds) || state.maxRounds < 1 || state.maxRounds > MAX_ROUNDS) {
      return `循环轮次需为 1–${fmtNum(MAX_ROUNDS)} 之间的整数`;
    }
  }
  return null;
}

function setEditorLocked(locked) {
  const dir = isDirectoryMode();
  templateName.disabled = locked || dir;
  templateEditor.readOnly = locked;
  for (const el of [btnDupTemplate, btnDeleteTemplate, btnAddTemplate, btnImport, btnSample]) {
    el.disabled = locked || dir;
  }
  for (const el of [btnMinify, btnFormat, btnValidate]) {
    el.disabled = locked;
  }
  editorCard.classList.toggle("locked", locked);
}

function updatePlanDisabledState() {
  const locked = isLocked();
  for (const el of [rangeStart, rangeEnd, btnApplyRange, infiniteLoop, refreshTime, autoTrainId]) {
    el.disabled = locked;
  }
  maxRoundsInput.disabled = locked || state.infiniteLoop;
  intervalInput.disabled = locked;
  for (const chip of quickChips) chip.disabled = locked;
  planCard.classList.toggle("locked", locked);
  vehicleGrid.classList.toggle("locked", locked);
  for (const btn of vehicleGrid.querySelectorAll(".vehicle-chip")) {
    btn.disabled = locked || btn.classList.contains("unavailable");
  }
}

function renderVehicleGrid(preserveScroll = true) {
  const { start, end } = state.vehicleRange;
  const scrollTop = vehicleGrid.scrollTop;
  const vehicles = rangeVehicles(start, end);
  const selected = new Set(state.selectedVehicles);
  vehicleGrid.innerHTML = vehicles
    .map((vehicle) => {
      const partition = vehicle - 1;
      const unavailable = !isVehicleAvailable(vehicle);
      const isSelected = selected.has(vehicle) && !unavailable;
      const title = unavailable
        ? `车辆 ${vehicle} → 分区 ${partition}（超出当前主题分区范围）`
        : `车辆 ${vehicle} → 分区 ${partition}`;
      return `<button type="button" class="vehicle-chip ${isSelected ? "selected" : ""} ${unavailable ? "unavailable" : ""}" data-vehicle="${vehicle}" aria-pressed="${isSelected}" ${unavailable ? "disabled" : ""} title="${escapeHtml(title)}">
        <span class="v-num">${pad2(vehicle)}</span><small>P${partition}</small>
      </button>`;
    })
    .join("");
  vehicleGrid.classList.toggle("locked", isLocked());
  if (isLocked()) {
    for (const btn of vehicleGrid.querySelectorAll(".vehicle-chip")) btn.disabled = true;
  }
  vehicleGrid.scrollTop = preserveScroll ? scrollTop : 0;

  let warning = "";
  if (state.connectionInfo && vehicles.some((v) => v > state.connectionInfo.partitionCount)) {
    const maxVehicle = state.connectionInfo.partitionCount;
    warning = `当前主题「${state.connectionInfo.topic}」只有 ${maxVehicle} 个分区，可发送车辆为 1–${maxVehicle} 号；超出范围的车辆已禁用。`;
  }
  partitionWarningText.textContent = warning;
  partitionWarning.classList.toggle("hidden", !warning);
}

function restoreRangeInputs() {
  rangeStart.value = String(state.vehicleRange.start);
  rangeEnd.value = String(state.vehicleRange.end);
}

function applyRangePreset(startRaw, endRaw) {
  if (isLocked()) return false;
  const start = Number(startRaw);
  const end = Number(endRaw);
  if (!Number.isInteger(start) || !Number.isInteger(end) || start < 1 || end < 1 || start > MAX_VEHICLES || end > MAX_VEHICLES) {
    toast(`车号范围需为 1–${MAX_VEHICLES} 之间的整数`, "error", "车辆范围无效");
    restoreRangeInputs();
    return false;
  }
  if (start > end) {
    toast("起始车号不能大于结束车号", "error", "车辆范围无效");
    restoreRangeInputs();
    return false;
  }
  state.vehicleRange = { start, end };
  const all = rangeVehicles(start, end);
  const available = all.filter(isVehicleAvailable);
  state.selectedVehicles = available;
  rangeStart.value = String(start);
  rangeEnd.value = String(end);
  renderVehicleGrid(false);
  updatePlanSummary();
  renderSendControls();
  scheduleSave();
  if (available.length < all.length && state.connectionInfo) {
    toast(`当前主题只有 ${state.connectionInfo.partitionCount} 个分区，${state.connectionInfo.partitionCount + 1} 号以后的车辆不可用`, "warning", "已建立车辆范围");
  }
  return true;
}

function selectAllInRange() {
  if (isLocked()) return;
  const { start, end } = state.vehicleRange;
  state.selectedVehicles = rangeVehicles(start, end).filter(isVehicleAvailable);
  renderVehicleGrid();
  updatePlanSummary();
  renderSendControls();
  scheduleSave();
}

function clearVehicleSelection() {
  if (isLocked()) return;
  state.selectedVehicles = [];
  renderVehicleGrid();
  updatePlanSummary();
  renderSendControls();
  scheduleSave();
}

function applyStateToPlanInputs() {
  rangeStart.value = String(state.vehicleRange.start);
  rangeEnd.value = String(state.vehicleRange.end);
  maxRoundsInput.value = String(state.maxRounds);
  intervalInput.value = String(state.intervalMs);
  infiniteLoop.checked = state.infiniteLoop;
  refreshTime.checked = state.refreshTime;
  autoTrainId.checked = state.autoTrainId;
  updatePlanDisabledState();
}

function updatePlanSummary() {
  const selectedCount = state.selectedVehicles.length;
  const templateCount = state.templates.length;
  const dir = isDirectoryMode();
  planSummaryPill.textContent = `${selectedCount} 辆 · ${templateCount} ${dir ? "文件" : "条"}`;
  vehicleSelectedCount.textContent = `已选 ${selectedCount} 辆`;
  templateCountLabel.textContent = dir
    ? `${templateCount} 个文件 · 目录循环`
    : `${templateCount} 条模板`;

  const paramError = getPlanParamError();
  let plannedText;
  if (state.infiniteLoop) {
    plannedText = "持续发送 · 手动停止";
  } else {
    const rounds = Number.isInteger(state.maxRounds) && state.maxRounds > 0 ? state.maxRounds : 0;
    plannedText = `预计发送 ${fmtNum(selectedCount * templateCount * rounds)} 条`;
  }
  planTotal.textContent = plannedText;

  let note = "";
  let warn = false;
  if (runtime.loading) {
    note = "正在加载配置…";
  } else if (runtime.isStarting) {
    note = "正在校验报文并启动发送任务…";
  } else if (runtime.isSending) {
    const cancelling = runtime.isStopping || (runtime.activeRun && runtime.activeRun.state === "cancelling");
    note = cancelling ? "正在停止发送，等待在途消息完成…" : "发送进行中，完成或停止后可修改计划与报文";
  } else if (paramError) {
    note = paramError;
    warn = true;
  } else if (selectedCount === 0) {
    note = "请至少选择一辆车后再发送";
    warn = true;
  } else if (!runtime.templateMeta.valid) {
    note = "当前模板 JSON 无效，修正后才能发送";
    warn = true;
  } else if (state.infiniteLoop) {
    note = `${dir ? "按目录文件名顺序，" : ""}每辆车独立发送 ${templateCount} 条/轮，间隔 ${fmtNum(state.intervalMs)} ms，无限循环`;
  } else {
    note = `${dir ? "按目录文件名顺序，" : ""}每辆车独立发送 ${fmtNum(templateCount * state.maxRounds)} 条，间隔 ${fmtNum(state.intervalMs)} ms`;
  }
  sendNote.textContent = note;
  sendNote.classList.toggle("warn", warn);
}

function renderSendControls() {
  const locked = isLocked();
  setEditorLocked(locked);
  updatePlanDisabledState();
  updateTestConnButton();
  renderDirectoryBar();

  const meta = runtime.templateMeta;
  const paramError = getPlanParamError();
  const canSend =
    !runtime.loading && !runtime.isStarting && !runtime.isSending && !runtime.dirLoading &&
    state.selectedVehicles.length > 0 && meta.valid && !paramError;

  btnSend.disabled = !canSend;
  if (runtime.loading) {
    sendBtnIcon.innerHTML = '<span class="spinner small"></span>';
    sendBtnText.textContent = "加载中…";
  } else if (runtime.isStarting) {
    sendBtnIcon.innerHTML = '<span class="spinner small"></span>';
    sendBtnText.textContent = "正在启动…";
  } else if (runtime.isSending) {
    sendBtnIcon.innerHTML = '<span class="spinner small"></span>';
    sendBtnText.textContent = "发送中…";
  } else {
    sendBtnIcon.innerHTML = '<svg class="icon"><use href="#i-play"></use></svg>';
    sendBtnText.textContent = "开始发送";
  }

  const cancelling = runtime.activeRun && runtime.activeRun.state === "cancelling";
  btnStop.disabled = !runtime.isSending || runtime.isStopping || cancelling;
  stopBtnText.textContent = runtime.isStopping || cancelling ? "停止中…" : "停止";

  let reason = "";
  if (runtime.loading) reason = "正在加载配置";
  else if (runtime.dirLoading) reason = "正在加载报文目录";
  else if (runtime.isStarting || runtime.isSending) reason = "发送任务忙碌中";
  else if (!meta.valid) reason = "当前模板 JSON 无效";
  else if (state.selectedVehicles.length === 0) reason = "请至少选择一辆车";
  else if (paramError) reason = paramError;
  /* 发送中不要给禁用的开始按钮挂 title：WebKitGTK 下悬浮提示会干扰旁边停止按钮的点击 */
  btnSend.title = runtime.isStarting || runtime.isSending ? "" : reason;

  if (runtime.view === "send") {
    /* keep input values as typed; only disabled state changes here */
  }
}

function buildPlan() {
  return {
    connection: usableConnection(),
    vehicles: [...state.selectedVehicles].sort((a, b) => a - b),
    templates: state.templates.map((t) => ({ name: t.name.trim(), content: t.content })),
    intervalMs: Math.trunc(state.intervalMs),
    maxRounds: state.infiniteLoop ? null : Math.trunc(state.maxRounds),
    refreshTime: Boolean(state.refreshTime),
    autoTrainId: Boolean(state.autoTrainId),
  };
}

/* ============================================================
   Run snapshots & progress
   ============================================================ */
function isSnapshotActive(snap) {
  return Boolean(snap) && (snap.state === "running" || snap.state === "cancelling");
}

function resetRate(snap) {
  runtime.rate = {
    lastTs: performance.now(),
    lastDelivered: snap && Number.isFinite(Number(snap.delivered)) ? Number(snap.delivered) : 0,
    value: 0,
  };
}

function updateRate(snap) {
  if (!snap) return;
  const now = performance.now();
  const dt = (now - runtime.rate.lastTs) / 1000;
  if (dt >= 0.12) {
    const delivered = Number(snap.delivered) || 0;
    const instant = Math.max(0, (delivered - runtime.rate.lastDelivered) / dt);
    runtime.rate.value = runtime.rate.value * 0.4 + instant * 0.6;
    runtime.rate.lastDelivered = delivered;
    runtime.rate.lastTs = now;
  }
}

function snapshotSignature(snap) {
  if (!snap) return "";
  const vehicles = Array.isArray(snap.vehicles)
    ? snap.vehicles.map((v) => `${v.vehicle}:${v.delivered}:${v.failed}:${v.state}`).join(",")
    : "";
  return [
    snap.runId, snap.state, snap.attempted, snap.delivered, snap.failed,
    snap.finishedAtMs || "", Array.isArray(snap.errors) ? snap.errors.length : 0, vehicles,
  ].join("|");
}

function vehicleStateLabel(value) {
  return { idle: "等待", running: "发送中", completed: "完成", failed: "失败", stopped: "已停止" }[value] || value || "等待";
}

function renderRunTiming() {
  const snap = runtime.activeRun;
  if (!snap || !isSnapshotActive(snap)) return;
  const elapsed = Math.max(0, Date.now() - snap.startedAtMs);
  runElapsed.textContent = fmtElapsed(elapsed);
}

function renderRun() {
  const snap = runtime.activeRun;
  if (!snap) {
    runStatePill.textContent = "待发送";
    runStatePill.className = "run-state-pill state-idle";
    statDelivered.textContent = "0";
    statFailed.textContent = "0";
    statAttempted.textContent = "0";
    statRate.innerHTML = "0<small> /s</small>";
    runProgressTrack.classList.remove("indeterminate");
    runProgressFill.style.width = "0%";
    runProgressText.textContent = "尚未开始发送";
    runElapsed.textContent = "0.0 s";
    runVehicleBody.innerHTML = "";
    runVehicleEmpty.textContent = "暂无进行中的任务";
    runVehicleEmpty.classList.remove("hidden");
    errorLog.innerHTML = '<div class="log-empty">没有错误，一切顺利。</div>';
    return;
  }

  const stateLabels = {
    running: ["发送中", "state-running"],
    cancelling: ["停止中", "state-cancelling"],
    completed: ["已完成", "state-completed"],
    cancelled: ["已停止", "state-cancelled"],
    failed: ["失败", "state-failed"],
  };
  const label = stateLabels[snap.state] || [snap.state || "未知", "state-idle"];
  runStatePill.textContent = label[0];
  runStatePill.className = `run-state-pill ${label[1]}`;

  const attempted = Number(snap.attempted) || 0;
  const delivered = Number(snap.delivered) || 0;
  const failed = Number(snap.failed) || 0;
  statDelivered.textContent = fmtNum(delivered);
  statFailed.textContent = fmtNum(failed);
  statAttempted.textContent = fmtNum(attempted);

  const active = isSnapshotActive(snap);
  const startedAt = Number(snap.startedAtMs) || 0;
  const endAt = snap.finishedAtMs === null || snap.finishedAtMs === undefined ? Date.now() : Number(snap.finishedAtMs);
  const elapsedMs = Math.max(0, endAt - startedAt);
  runElapsed.textContent = fmtElapsed(elapsedMs);

  let rate = 0;
  if (active) {
    rate = runtime.rate.value;
  } else if (elapsedMs > 0) {
    rate = delivered / (elapsedMs / 1000);
  }
  statRate.innerHTML = `${escapeHtml(fmtRate(rate))}<small> /s</small>`;

  const planned = snap.planned;
  if (planned === null || planned === undefined) {
    if (active) {
      runProgressTrack.classList.add("indeterminate");
      runProgressFill.style.width = "";
      runProgressText.textContent = `持续发送中 · 已尝试 ${fmtNum(attempted)} 条`;
    } else {
      runProgressTrack.classList.remove("indeterminate");
      runProgressFill.style.width = "100%";
      runProgressText.textContent = `${snap.state === "failed" ? "发送失败" : "已停止"} · 共尝试 ${fmtNum(attempted)} 条`;
    }
  } else {
    runProgressTrack.classList.remove("indeterminate");
    const total = Number(planned) || 0;
    const done = total > 0 ? Math.min(total, attempted) : 0;
    const percent = total > 0 ? Math.min(100, (done / total) * 100) : (active ? 0 : 100);
    runProgressFill.style.width = `${percent}%`;
    runProgressText.textContent = `${fmtNum(done)} / ${fmtNum(total)} 条 · ${Math.round(percent)}%`;
  }

  const vehicles = Array.isArray(snap.vehicles) ? snap.vehicles : [];
  if (vehicles.length) {
    runVehicleEmpty.classList.add("hidden");
    runVehicleBody.innerHTML = vehicles
      .map((v) => {
        const stateLabel = vehicleStateLabel(v.state);
        return `<tr title="${escapeHtml(v.lastError || "")}">
          <td>${pad2(Number(v.vehicle) || 0)}</td>
          <td>P${Number(v.partition) || 0}</td>
          <td>${fmtNum(v.delivered)}</td>
          <td>${Number(v.failed) > 0 ? `<span style="color:#ff9eac">${fmtNum(v.failed)}</span>` : "0"}</td>
          <td><span class="state-tag ${escapeHtml(v.state || "")}">${escapeHtml(stateLabel)}</span></td>
        </tr>`;
      })
      .join("");
  } else {
    runVehicleBody.innerHTML = "";
    runVehicleEmpty.textContent = snap.state === "failed" ? "任务在发送前失败" : "该任务没有车辆数据";
    runVehicleEmpty.classList.remove("hidden");
  }

  const errors = Array.isArray(snap.errors) ? snap.errors : [];
  if (errors.length) {
    errorLog.innerHTML = [...errors]
      .reverse()
      .map((entry) => {
        const time = new Date(Number(entry.timestampMs) || Date.now());
        const timeText = `${pad2(time.getHours())}:${pad2(time.getMinutes())}:${pad2(time.getSeconds())}`;
        const where = entry.vehicle !== null && entry.vehicle !== undefined ? `车辆 ${pad2(Number(entry.vehicle))} · ` : "";
        return `<div class="log-item"><span class="log-time">${escapeHtml(timeText)}</span><span>${escapeHtml(where)}${escapeHtml(entry.message || "发送失败")}</span></div>`;
      })
      .join("");
  } else {
    errorLog.innerHTML = `<div class="log-empty">${snap.state === "failed" ? "任务失败" : "没有错误，一切顺利。"}</div>`;
  }
}

function handleSnapshot(snap) {
  if (!snap || typeof snap !== "object") return;
  if (runtime.activeRunId && snap.runId !== runtime.activeRunId) return;
  const previous = runtime.activeRun;
  const wasActiveThis = Boolean(previous && previous.runId === snap.runId && isSnapshotActive(previous));
  const isNewRun = !previous || previous.runId !== snap.runId;
  if (isNewRun) resetRate(snap);

  runtime.activeRunId = snap.runId;
  runtime.activeRun = snap;
  const active = isSnapshotActive(snap);
  if (active) {
    runtime.isSending = true;
    runtime.isStarting = false;
    updateRate(snap);
  } else {
    runtime.isSending = false;
    runtime.isStarting = false;
    runtime.isStopping = false;
  }

  renderRun();
  renderSendControls();
  updatePlanSummary();

  if (wasActiveThis && !active) {
    if (snap.state === "completed") {
      if (Number(snap.failed) > 0) {
        toast(`共发送 ${fmtNum(snap.delivered)} 条，失败 ${fmtNum(snap.failed)} 条，请查看错误日志。`, "warning", "发送完成");
      } else {
        toast(`已成功送达 ${fmtNum(snap.delivered)} 条消息。`, "success", "发送完成");
      }
    } else if (snap.state === "cancelled") {
      toast(`任务已停止，已送达 ${fmtNum(snap.delivered)} 条。`, "info", "发送已停止");
    } else if (snap.state === "failed") {
      toast(snap.message || "发送任务失败，请查看错误日志。", "error", "发送失败");
    }
  }
}

async function syncActiveSend() {
  try {
    const snap = await invoke("get_active_send");
    if (!snap) return;
    runtime.activeRunId = snap.runId;
    runtime.activeRun = snap;
    runtime.isSending = isSnapshotActive(snap);
    runtime.isStarting = false;
    runtime.isStopping = false;
    if (runtime.isSending) resetRate(snap);
    renderRun();
    renderSendControls();
    updatePlanSummary();
  } catch (error) {
    console.error("get_active_send", error);
  }
}

async function startSend() {
  if (runtime.loading || runtime.isSending || runtime.isStarting || runtime.dirLoading) return;
  if (runtime.view !== "send") switchView("send");

  const connError = validateConnection(state.connection);
  if (connError) {
    toast(connError, "error", "连接配置有误");
    return;
  }
  if (!state.selectedVehicles.length) {
    toast("请至少选择一辆车：点击车辆方块切换，或输入车号范围后点击「应用范围」。", "warning", "未选择车辆");
    return;
  }
  if (!state.templates.length) {
    toast("至少需要一条报文模板", "warning", "没有报文");
    return;
  }
  const paramError = getPlanParamError();
  if (paramError) {
    toast(paramError, "error", "发送计划无效");
    return;
  }
  const templateError = validateAllTemplates();
  if (templateError) {
    toast(templateError, "error", "报文校验失败");
    return;
  }
  if (isDirectoryMode()) {
    const flushed = await flushDirectoryEdits();
    if (!flushed) {
      toast("报文目录中还有未保存或无效的报文，请修正并等待保存后再发送。", "warning", "目录报文未就绪");
      return;
    }
  }
  if (state.connectionInfo) {
    const overflow = state.selectedVehicles.find((v) => v > state.connectionInfo.partitionCount);
    if (overflow) {
      toast(`车辆 ${overflow} 需要分区 ${overflow - 1}，当前主题只有 ${state.connectionInfo.partitionCount} 个分区（0–${state.connectionInfo.partitionCount - 1}）`, "error", "主题分区不足");
      return;
    }
  }

  runtime.isStarting = true;
  runtime.isStopping = false;
  runtime.activeRunId = null;
  runtime.activeRun = null;
  renderRun();
  renderSendControls();
  updatePlanSummary();

  try {
    const plan = buildPlan();
    const ack = await invoke("start_send", { plan });
    runtime.isStarting = false;
    if (ack && ack.snapshot) {
      runtime.activeRunId = ack.runId || ack.snapshot.runId;
      handleSnapshot(ack.snapshot);
    }
    renderSendControls();
  } catch (error) {
    runtime.isStarting = false;
    toast(errorText(error), "error", "启动发送失败");
    await syncActiveSend();
    renderSendControls();
    updatePlanSummary();
  }
}

async function stopSend() {
  if (!runtime.isSending || runtime.isStopping) return;
  const runId = runtime.activeRunId || (runtime.activeRun && runtime.activeRun.runId);
  if (!runId) return;
  runtime.isStopping = true;
  renderSendControls();
  updatePlanSummary();
  try {
    await invoke("cancel_send", { runId });
  } catch (error) {
    runtime.isStopping = false;
    toast(errorText(error), "error", "停止发送失败");
    await syncActiveSend();
    renderSendControls();
    updatePlanSummary();
  }
}

/* ============================================================
   Message browser
   ============================================================ */
function renderBrowsePartitions() {
  const ids = state.connectionInfo
    ? [...state.connectionInfo.partitions].map((p) => p.id).sort((a, b) => a - b)
    : [];
  const selected = new Set(state.browse.partitions);
  let html = "";
  if (!state.connectionInfo) {
    html = '<span class="picker-hint">检测连接后可选择分区；当前查询将读取全部分区。</span>';
    browsePartitionHint.textContent = "全部分区";
  } else {
    html += `<button type="button" class="all-chip ${selected.size === 0 ? "active" : ""}" data-partition="all">全部</button>`;
    for (const id of ids) {
      html += `<button type="button" class="part-chip ${selected.has(id) ? "active" : ""}" data-partition="${id}">P${id}</button>`;
    }
    if (!ids.length) html += '<span class="picker-hint">主题没有可用分区</span>';
    browsePartitionHint.textContent = selected.size === 0 ? `全部分区（${ids.length}）` : `已选 ${selected.size} 个分区`;
  }
  browsePartitions.innerHTML = html;
}

function renderBrowseControls() {
  const loading = runtime.browse.loading;
  for (const btn of browseOffsetSegment.querySelectorAll("button[data-offset]")) {
    btn.classList.toggle("active", btn.dataset.offset === state.browse.offset);
  }
  browseLimit.value = String(state.browse.limit);
  browseTimeout.value = String(state.browse.timeoutMs);
  btnBrowseQuery.disabled = loading || runtime.loading;
  browseQueryText.textContent = loading ? "读取中…" : "查询消息";
  browseQueryIcon.innerHTML = loading
    ? '<span class="spinner small"></span>'
    : '<svg class="icon"><use href="#i-search"></use></svg>';
}

function maybeAutoQueryBrowse() {
  if (runtime.view === "browse" && !runtime.browse.loading && !runtime.loading && state.connectionInfo) {
    queryMessages({ silent: true });
  }
}

async function queryMessages({ silent = false } = {}) {
  if (runtime.browse.loading) return;
  const connError = validateConnection(state.connection);
  if (connError) {
    runtime.browse.loading = false;
    runtime.browse.error = connError;
    runtime.browse.result = null;
    runtime.browse.messages = [];
    runtime.browse.selectedIndex = -1;
    runtime.browse.hasLoaded = true;
    renderBrowseControls();
    renderBrowseResults();
    if (!silent) toast(connError, "error", "无法查询消息");
    return;
  }
  runtime.browse.loading = true;
  runtime.browse.error = null;
  renderBrowseControls();
  renderBrowseResults();
  try {
    const request = {
      connection: usableConnection(),
      partitions: [...state.browse.partitions],
      offset: state.browse.offset,
      limit: Math.min(MAX_BROWSE_LIMIT, Math.max(1, Math.trunc(Number(state.browse.limit) || 20))),
      timeoutMs: state.browse.timeoutMs,
    };
    const result = await invoke("browse_messages", { request });
    runtime.browse.result = result;
    runtime.browse.messages = Array.isArray(result.messages) ? result.messages : [];
    runtime.browse.selectedIndex = runtime.browse.messages.length ? 0 : -1;
    runtime.browse.pretty = true;
    runtime.browse.hasLoaded = true;
    runtime.browse.error = null;
  } catch (error) {
    runtime.browse.result = null;
    runtime.browse.messages = [];
    runtime.browse.selectedIndex = -1;
    runtime.browse.hasLoaded = true;
    runtime.browse.error = errorText(error);
    if (!silent) toast(runtime.browse.error, "error", "读取消息失败");
  } finally {
    runtime.browse.loading = false;
    renderBrowseControls();
    renderBrowseResults();
  }
}

function renderBrowseResults() {
  const b = runtime.browse;
  if (b.loading) {
    browseResultMeta.textContent = "正在读取…";
  } else if (b.error) {
    browseResultMeta.textContent = "读取失败";
  } else if (!b.hasLoaded) {
    browseResultMeta.textContent = runtime.connectionTesting ? "正在检测连接…" : "尚未查询";
  } else if (b.result) {
    browseResultMeta.textContent = `共 ${b.messages.length} 条 · ${b.result.elapsedMs} ms · ${b.result.offset === "earliest" ? "最早" : "最新"} ${b.result.limit} 条`;
  } else {
    browseResultMeta.textContent = "尚未查询";
  }

  const showState = b.loading || b.error || !b.hasLoaded || b.messages.length === 0;
  if (!showState) {
    browseState.classList.add("hidden");
    browseSplit.classList.remove("hidden");
    renderBrowseList();
    renderBrowseDetail();
    return;
  }

  browseSplit.classList.add("hidden");
  browseState.classList.remove("hidden");
  browseState.classList.toggle("error", Boolean(b.error));

  if (b.loading) {
    browseState.innerHTML = '<div class="browse-state"><div class="state-spinner"><span class="spinner"></span><span>正在读取 Kafka 消息…</span></div><div class="state-desc">消息较多或网络较慢时可能需要几秒钟。</div></div>';
    return;
  }
  if (b.error) {
    browseState.innerHTML = `<div class="state-icon"><svg class="icon"><use href="#i-alert"></use></svg></div>
      <div class="state-title">读取消息失败</div>
      <div class="state-desc">${escapeHtml(b.error)}</div>
      <div class="state-action"><button type="button" class="btn btn-soft" data-action="browse-query"><svg class="icon"><use href="#i-refresh"></use></svg><span>重新查询</span></button></div>`;
    return;
  }
  if (!b.hasLoaded) {
    if (runtime.connectionTesting) {
      browseState.innerHTML = '<div class="state-spinner"><span class="spinner"></span><span>正在检测 Kafka 连接…</span></div><div class="state-desc">连接成功后会自动读取当前主题的消息。</div>';
    } else if (!state.connectionInfo) {
      const desc = runtime.connectionError
        ? `连接未成功：${runtime.connectionError}`
        : "请先在「连接设置」中配置并检测 Kafka 连接，然后再查询消息。";
      browseState.innerHTML = `<div class="state-icon"><svg class="icon"><use href="#i-plug"></use></svg></div>
        <div class="state-title">尚未连接 Kafka</div>
        <div class="state-desc">${escapeHtml(desc)}</div>
        <div class="state-action">
          <button type="button" class="btn btn-primary" data-goto="settings"><svg class="icon"><use href="#i-settings"></use></svg><span>前往连接设置</span></button>
          ${runtime.connectionError ? '<button type="button" class="btn btn-soft" data-action="test-connection"><svg class="icon"><use href="#i-refresh"></use></svg><span>重新检测</span></button>' : ""}
        </div>`;
    } else {
      browseState.innerHTML = `<div class="state-icon"><svg class="icon"><use href="#i-database"></use></svg></div>
        <div class="state-title">还没有查询消息</div>
        <div class="state-desc">选择分区和读取方式后点击「查询消息」。</div>
        <div class="state-action"><button type="button" class="btn btn-primary" data-action="browse-query"><svg class="icon"><use href="#i-search"></use></svg><span>查询消息</span></button></div>`;
    }
    return;
  }
  browseState.classList.remove("error");
  browseState.innerHTML = `<div class="state-icon"><svg class="icon"><use href="#i-file"></use></svg></div>
    <div class="state-title">没有读取到消息</div>
    <div class="state-desc">当前分区和读取条件下没有消息。可以尝试「最早」位置、增加读取条数，或先在发送中心发送一条数据。</div>
    <div class="state-action"><button type="button" class="btn btn-soft" data-action="browse-query"><svg class="icon"><use href="#i-refresh"></use></svg><span>重新查询</span></button></div>`;
}

function renderBrowseList() {
  const b = runtime.browse;
  browseListCount.textContent = `${b.messages.length} 条`;
  browseList.innerHTML = b.messages
    .map((msg, index) => {
      const selected = index === b.selectedIndex;
      const preview = String(msg.payload ?? "").slice(0, 220).replace(/\s+/g, " ");
      const keyPart = msg.key === null || msg.key === undefined ? "" : ` · key ${truncate(String(msg.key), 24)}`;
      return `<button type="button" class="msg-row ${selected ? "selected" : ""}" data-index="${index}" aria-pressed="${selected}">
        <div class="msg-row-top">
          <span class="partition-badge">P${msg.partition}</span>
          <span class="offset-text">#${fmtNum(msg.offset)}</span>
          <span class="msg-time">${escapeHtml(fmtShortTime(msg.timestampMs))}</span>
        </div>
        <div class="msg-preview">${escapeHtml(preview || "(空消息)")}</div>
        <div class="msg-size">${escapeHtml(fmtBytes(msg.size))}${escapeHtml(keyPart)}</div>
      </button>`;
    })
    .join("");
}

function renderBrowseDetail() {
  const b = runtime.browse;
  const msg = b.messages[b.selectedIndex];
  if (!msg) {
    b.detail = null;
    browseDetailPane.innerHTML = '<div class="browse-state"><div class="state-title">请选择一条消息</div></div>';
    return;
  }
  const raw = typeof msg.payload === "string" ? msg.payload : String(msg.payload ?? "");
  let parsed = null;
  let isJson = false;
  try {
    parsed = JSON.parse(raw);
    isJson = true;
  } catch {
    isJson = false;
  }
  let text = raw;
  if (b.pretty && isJson) {
    try {
      text = JSON.stringify(parsed, null, 2);
    } catch {
      text = raw;
    }
  }
  const headers = Array.isArray(msg.headers) ? msg.headers : [];
  const headerHtml = headers.length
    ? `<div class="detail-headers">${headers
        .map((h) => `<span class="header-chip">${escapeHtml(h.key)}${h.value === null || h.value === undefined ? "" : ` = ${escapeHtml(h.value)}`}</span>`)
        .join("")}</div>`
    : "";
  browseDetailPane.innerHTML = `<div class="detail-head">
      <div class="detail-title-row">
        <div class="detail-title"><span class="partition-badge">P${msg.partition}</span><span>#${fmtNum(msg.offset)}</span></div>
        <div class="detail-actions">
          <button type="button" class="btn btn-soft" data-msg-action="pretty" ${isJson ? "" : "disabled"} title="${isJson ? "切换格式化 / 原始显示" : "当前消息不是有效的 JSON"}">
            <svg class="icon"><use href="#i-sparkles"></use></svg><span>${isJson && b.pretty ? "查看原始" : "格式化"}</span>
          </button>
          <button type="button" class="btn btn-soft" data-msg-action="copy" title="复制当前显示的内容">
            <svg class="icon"><use href="#i-copy"></use></svg><span>复制内容</span>
          </button>
        </div>
      </div>
      <div class="detail-meta">
        <div class="meta-item"><span class="meta-label">分区</span><span class="meta-value">P${msg.partition}</span></div>
        <div class="meta-item"><span class="meta-label">偏移量</span><span class="meta-value">${fmtNum(msg.offset)}</span></div>
        <div class="meta-item"><span class="meta-label">时间</span><span class="meta-value">${escapeHtml(fmtFullTime(msg.timestampMs))}</span></div>
        <div class="meta-item"><span class="meta-label">大小</span><span class="meta-value">${escapeHtml(fmtBytes(msg.size))}</span></div>
        <div class="meta-item"><span class="meta-label">Key</span><span class="meta-value">${msg.key === null || msg.key === undefined ? "—" : escapeHtml(truncate(String(msg.key), 48))}</span></div>
      </div>
      ${headerHtml}
    </div>
    <div class="detail-body">
      ${!isJson ? '<div class="detail-note invalid"><svg class="icon"><use href="#i-info"></use></svg>该消息不是有效的 JSON，以下按原始内容显示。</div>' : ""}
      <pre class="detail-pre" id="detail-pre"></pre>
    </div>`;
  const pre = browseDetailPane.querySelector("#detail-pre");
  if (pre) pre.textContent = text;
  b.detail = { text, raw, isJson };
}

function selectBrowseMessage(index) {
  if (!Number.isInteger(index) || index < 0 || index >= runtime.browse.messages.length) return;
  runtime.browse.selectedIndex = index;
  runtime.browse.pretty = true;
  for (const row of browseList.querySelectorAll(".msg-row")) {
    const selected = Number(row.dataset.index) === index;
    row.classList.toggle("selected", selected);
    row.setAttribute("aria-pressed", String(selected));
  }
  renderBrowseDetail();
}

async function copyText(text) {
  try {
    if (navigator.clipboard && window.isSecureContext) {
      await navigator.clipboard.writeText(text);
      return true;
    }
  } catch {
    /* fall through to execCommand */
  }
  try {
    const ta = document.createElement("textarea");
    ta.value = text;
    ta.setAttribute("readonly", "");
    ta.style.position = "fixed";
    ta.style.left = "-9999px";
    ta.style.top = "0";
    document.body.appendChild(ta);
    ta.select();
    ta.setSelectionRange(0, text.length);
    const ok = document.execCommand("copy");
    ta.remove();
    return ok;
  } catch {
    return false;
  }
}

/* ============================================================
   Settings
   ============================================================ */
function renderSettingsForm() {
  setBootstrap.value = state.connection.bootstrapServers;
  setTopic.value = state.connection.topic;
  setClientId.value = state.connection.clientId;
  inputTimeout.value = String(state.connection.timeoutMs);
}

function renderSettingsResult() {
  if (runtime.connectionTesting) {
    settingsResult.innerHTML = '<div class="result-box hint"><span class="spinner small"></span><span>正在连接 Kafka 并读取主题分区，请稍候…</span></div>';
  } else if (state.connectionInfo) {
    const info = state.connectionInfo;
    settingsResult.innerHTML = `<div class="result-box success"><svg class="icon"><use href="#i-check"></use></svg><span>连接成功 · ${escapeHtml(info.topic)} · ${info.partitionCount} 个分区 · 耗时 ${info.elapsedMs} ms</span></div>`;
  } else if (runtime.connectionError) {
    settingsResult.innerHTML = `<div class="result-box error"><svg class="icon"><use href="#i-alert"></use></svg><span>${escapeHtml(runtime.connectionError)}</span></div>`;
  } else {
    settingsResult.innerHTML = '<div class="result-box hint"><svg class="icon"><use href="#i-info"></use></svg><span>点击「保存并检测连接」验证集群地址与主题分区。</span></div>';
  }
}

function renderSettingsState() {
  const testing = runtime.connectionTesting;
  const info = state.connectionInfo;
  settingsConnBadge.className = `pill ${info ? "pill-accent" : ""}`;
  settingsConnBadge.textContent = testing
    ? "检测中…"
    : info
      ? `已连接 · ${info.partitionCount} 分区`
      : runtime.connectionError
        ? "连接失败"
        : "未检测";

  btnSettingsTest.disabled = testing || runtime.loading;
  btnSettingsReset.disabled = testing || runtime.loading;
  settingsTestText.textContent = testing ? "正在检测…" : "保存并检测连接";
  settingsTestIcon.innerHTML = testing
    ? '<span class="spinner small"></span>'
    : '<svg class="icon"><use href="#i-refresh"></use></svg>';

  renderSettingsResult();

  if (info) {
    settingsPartitionSummary.textContent = `${info.topic} · ${info.partitionCount} 个分区`;
    const brokers = Array.isArray(info.brokers) ? info.brokers : [];
    settingsBrokers.innerHTML = brokers.length
      ? brokers
          .map((b) => `<span class="broker-chip"><svg class="icon"><use href="#i-server"></use></svg>${escapeHtml(b)}</span>`)
          .join("")
      : '<span class="picker-hint">Broker 未返回地址信息</span>';
    const partitions = Array.isArray(info.partitions) ? info.partitions : [];
    partitionTbody.innerHTML = partitions
      .map((p) => {
        const countCell = p.error
          ? `<span style="color:#ff9eac" title="${escapeHtml(p.error)}">读取失败</span>`
          : fmtNum(p.count);
        return `<tr>
          <td>P${p.id}</td>
          <td>${fmtNum(p.low)}</td>
          <td>${fmtNum(p.high)}</td>
          <td>${countCell}</td>
        </tr>`;
      })
      .join("");
    partitionTableWrap.classList.toggle("hidden", partitions.length === 0);
    partitionEmpty.classList.toggle("hidden", partitions.length !== 0);
    partitionEmpty.textContent = "该主题没有分区信息";
  } else {
    settingsPartitionSummary.textContent = testing ? "正在读取分区…" : "尚未检测";
    settingsBrokers.innerHTML = "";
    partitionTbody.innerHTML = "";
    partitionTableWrap.classList.add("hidden");
    partitionEmpty.classList.remove("hidden");
    partitionEmpty.textContent = testing
      ? "正在读取主题分区…"
      : runtime.connectionError
        ? "连接失败，暂时无法读取分区"
        : "检测连接后显示分区信息";
  }
}

function connectionEdited() {
  invalidateConnectionInfo();
  scheduleSave();
}

/* ============================================================
   Navigation
   ============================================================ */
function switchView(view) {
  if (!["send", "browse", "settings"].includes(view)) return;
  runtime.view = view;
  for (const btn of navItems) btn.classList.toggle("active", btn.dataset.view === view);
  for (const section of [viewSend, viewBrowse, viewSettings]) {
    section.classList.toggle("hidden", section.id !== `view-${view}`);
  }
  if (view !== "send" && isEditorFindOpen()) closeEditorFind();
  if (view === "send") {
    renderVehicleGrid();
    updatePlanSummary();
    renderSendControls();
    renderRun();
  } else if (view === "browse") {
    renderBrowsePartitions();
    renderBrowseControls();
    if (state.connectionInfo) {
      queryMessages({ silent: true });
    } else {
      renderBrowseResults();
    }
  } else if (view === "settings") {
    renderSettingsForm();
    renderSettingsState();
  }
}

/* ============================================================
   Event bindings
   ============================================================ */
function bindEvents() {
  /* nav */
  for (const btn of navItems) {
    btn.addEventListener("click", () => switchView(btn.dataset.view));
  }
  document.addEventListener("click", (event) => {
    const goto = event.target.closest("[data-goto]");
    if (goto) switchView(goto.dataset.goto);
  });

  /* connection */
  btnTestConn.addEventListener("click", () => testConnection({ silent: false }));

  for (const el of [setBootstrap, setTopic, setClientId]) {
    el.addEventListener("input", () => {
      state.connection.bootstrapServers = setBootstrap.value;
      state.connection.topic = setTopic.value;
      state.connection.clientId = setClientId.value;
      connectionEdited();
    });
  }
  inputTimeout.addEventListener("input", () => {
    const raw = inputTimeout.value.trim();
    const n = raw === "" ? NaN : Number(raw);
    state.connection.timeoutMs = Number.isFinite(n) ? Math.trunc(n) : NaN;
    connectionEdited();
  });

  btnSettingsTest.addEventListener("click", () => {
    testConnection({ silent: false });
  });
  btnSettingsReset.addEventListener("click", () => {
    state.connection = { ...DEFAULT_CONNECTION };
    renderSettingsForm();
    invalidateConnectionInfo();
    renderSettingsState();
    scheduleSave();
    toast("已恢复默认连接配置", "info");
  });

  /* templates */
  templateTabs.addEventListener("click", (event) => {
    const closeBtn = event.target.closest("[data-close-template]");
    if (closeBtn) {
      event.stopPropagation();
      deleteTemplate(closeBtn.dataset.closeTemplate);
      return;
    }
    const tab = event.target.closest(".template-tab");
    if (tab) switchTemplate(tab.dataset.templateId);
  });
  templateTabs.addEventListener("keydown", (event) => {
    if (event.key !== "Enter" && event.key !== " ") return;
    const tab = event.target.closest(".template-tab");
    if (tab && event.target === tab) {
      event.preventDefault();
      switchTemplate(tab.dataset.templateId);
    }
  });
  btnAddTemplate.addEventListener("click", addTemplate);
  btnDupTemplate.addEventListener("click", duplicateTemplate);
  btnDeleteTemplate.addEventListener("click", () => {
    if (state.activeTemplateId) deleteTemplate(state.activeTemplateId);
  });
  templateName.addEventListener("input", () => {
    if (isDirectoryMode()) return;
    const tpl = activeTemplate();
    if (!tpl) return;
    tpl.name = templateName.value;
    renderTemplateTabs();
    scheduleSave();
  });
  templateEditor.addEventListener("input", () => {
    const tpl = activeTemplate();
    if (!tpl) return;
    tpl.content = templateEditor.value;
    templateSizeChip.textContent = fmtBytes(utf8Bytes(tpl.content));
    clearTimeout(runtime.metaTimer);
    runtime.metaTimer = window.setTimeout(() => {
      runtime.metaTimer = null;
      analyzeActiveTemplate();
    }, 180);
    if (isDirectoryMode()) {
      if (tpl.fileName && !runtime.dirDirty.has(tpl.fileName)) {
        runtime.dirDirty.add(tpl.fileName);
        renderTemplateTabs();
        renderDirectoryBar();
      }
      scheduleDirectoryWrite();
    } else {
      scheduleSave();
    }
    if (isEditorFindOpen()) scheduleEditorFindRefresh();
  });
  templateEditor.addEventListener("keydown", (event) => {
    if (event.key === "Tab" && !event.ctrlKey && !event.metaKey && !event.altKey && !templateEditor.readOnly) {
      event.preventDefault();
      templateEditor.setRangeText("  ", templateEditor.selectionStart, templateEditor.selectionEnd, "end");
      templateEditor.dispatchEvent(new Event("input", { bubbles: true }));
    }
  });
  editorFindInput.addEventListener("input", () => {
    if (!isEditorFindOpen()) return;
    const ef = runtime.editorFind;
    clearTimeout(ef.inputTimer);
    ef.inputTimer = window.setTimeout(() => {
      ef.inputTimer = null;
      if (!isEditorFindOpen()) return;
      runEditorFind({ anchor: ef.anchor, jump: true });
    }, 220);
  });
  editorFindInput.addEventListener("keydown", (event) => {
    if (event.isComposing) return;
    if (event.key === "Enter") {
      event.preventDefault();
      event.stopPropagation();
      moveEditorFind(event.shiftKey ? -1 : 1);
      return;
    }
    if (event.key === "Escape") {
      event.preventDefault();
      event.stopPropagation();
      closeEditorFind({ focusEditor: true });
    }
  });
  editorFindPrev.addEventListener("click", () => moveEditorFind(-1));
  editorFindNext.addEventListener("click", () => moveEditorFind(1));
  editorFindClose.addEventListener("click", () => closeEditorFind({ focusEditor: true }));
  templateEditor.addEventListener(
    "scroll",
    () => {
      if (isEditorFindOpen()) renderEditorFindHighlights();
    },
    { passive: true },
  );

  btnImport.addEventListener("click", () => {
    if (isLocked()) return;
    templateFileInput.value = "";
    templateFileInput.click();
  });
  templateFileInput.addEventListener("change", async () => {
    const file = templateFileInput.files && templateFileInput.files[0];
    try {
      await importTemplateFile(file);
    } finally {
      templateFileInput.value = "";
    }
  });
  btnSample.addEventListener("click", loadSampleIntoActive);
  btnFormat.addEventListener("click", () => transformActiveTemplate("format"));
  btnMinify.addEventListener("click", () => transformActiveTemplate("minify"));
  btnValidate.addEventListener("click", () => {
    if (isLocked()) return;
    const meta = analyzeActiveTemplate();
    if (meta.valid) {
      toast(`JSON 有效 · ${fmtNum(meta.signals)} 个信号 · ${meta.placeholders} 个占位符`, "success", "模板校验通过");
    } else {
      toast(meta.error || "JSON 解析失败", "error", "模板校验失败");
    }
  });
  btnDirChoose.addEventListener("click", chooseMessageDirectory);
  btnDirRefresh.addEventListener("click", refreshMessageDirectory);
  btnDirExit.addEventListener("click", exitMessageDirectory);

  /* plan */
  btnApplyRange.addEventListener("click", () => {
    applyRangePreset(rangeStart.value, rangeEnd.value);
  });
  for (const chip of quickChips) {
    chip.addEventListener("click", () => {
      if (isLocked()) return;
      const preset = chip.dataset.preset;
      if (preset === "42") applyRangePreset(1, 42);
      else if (preset === "100") applyRangePreset(1, 100);
      else if (preset === "all") selectAllInRange();
      else if (preset === "none") clearVehicleSelection();
    });
  }
  vehicleGrid.addEventListener("click", (event) => {
    if (isLocked()) return;
    const btn = event.target.closest(".vehicle-chip");
    if (!btn || btn.disabled) return;
    const vehicle = Number(btn.dataset.vehicle);
    const set = new Set(state.selectedVehicles);
    if (set.has(vehicle)) set.delete(vehicle);
    else set.add(vehicle);
    state.selectedVehicles = Array.from(set).sort((a, b) => a - b);
    renderVehicleGrid();
    updatePlanSummary();
    renderSendControls();
    scheduleSave();
  });
  maxRoundsInput.addEventListener("input", () => {
    const raw = maxRoundsInput.value.trim();
    const n = raw === "" ? NaN : Number(raw);
    state.maxRounds = Number.isInteger(n) ? n : -1;
    updatePlanSummary();
    renderSendControls();
    scheduleSave();
  });
  intervalInput.addEventListener("input", () => {
    const raw = intervalInput.value.trim();
    const n = raw === "" ? NaN : Number(raw);
    state.intervalMs = Number.isInteger(n) ? n : -1;
    updatePlanSummary();
    renderSendControls();
    scheduleSave();
  });
  infiniteLoop.addEventListener("change", () => {
    state.infiniteLoop = infiniteLoop.checked;
    updatePlanDisabledState();
    updatePlanSummary();
    renderSendControls();
    scheduleSave();
  });
  refreshTime.addEventListener("change", () => {
    state.refreshTime = refreshTime.checked;
    scheduleSave();
  });
  autoTrainId.addEventListener("change", () => {
    state.autoTrainId = autoTrainId.checked;
    scheduleSave();
  });
  btnSend.addEventListener("click", startSend);
  btnStop.addEventListener("click", stopSend);

  /* browse */
  browsePartitions.addEventListener("click", (event) => {
    const btn = event.target.closest("button[data-partition]");
    if (!btn) return;
    const value = btn.dataset.partition;
    if (value === "all") {
      state.browse.partitions = [];
    } else {
      const p = Number(value);
      if (!Number.isInteger(p)) return;
      const current = new Set(state.browse.partitions);
      if (current.size === 0) {
        current.add(p);
      } else if (current.has(p)) {
        current.delete(p);
      } else {
        current.add(p);
      }
      let next = Array.from(current).sort((a, b) => a - b);
      if (state.connectionInfo && next.length >= state.connectionInfo.partitionCount) next = [];
      state.browse.partitions = next;
    }
    renderBrowsePartitions();
    scheduleSave();
  });
  browseOffsetSegment.addEventListener("click", (event) => {
    const btn = event.target.closest("button[data-offset]");
    if (!btn) return;
    state.browse.offset = btn.dataset.offset === "earliest" ? "earliest" : "latest";
    renderBrowseControls();
    scheduleSave();
  });
  browseLimit.addEventListener("change", () => {
    const n = Number(browseLimit.value);
    state.browse.limit = LIMIT_OPTIONS.includes(n) ? n : 20;
    scheduleSave();
  });
  browseTimeout.addEventListener("change", () => {
    const n = Number(browseTimeout.value);
    state.browse.timeoutMs = TIMEOUT_OPTIONS.includes(n) ? n : 3000;
    scheduleSave();
  });
  btnBrowseQuery.addEventListener("click", () => queryMessages({ silent: false }));
  browseState.addEventListener("click", (event) => {
    if (event.target.closest('[data-action="browse-query"]')) {
      queryMessages({ silent: false });
    } else if (event.target.closest('[data-action="test-connection"]')) {
      testConnection({ silent: false });
    }
  });
  browseList.addEventListener("click", (event) => {
    const row = event.target.closest(".msg-row");
    if (row) selectBrowseMessage(Number(row.dataset.index));
  });
  browseDetailPane.addEventListener("click", async (event) => {
    const actionBtn = event.target.closest("[data-msg-action]");
    if (!actionBtn) return;
    const action = actionBtn.dataset.msgAction;
    if (action === "pretty") {
      if (!runtime.browse.detail || !runtime.browse.detail.isJson) return;
      runtime.browse.pretty = !runtime.browse.pretty;
      renderBrowseDetail();
    } else if (action === "copy") {
      if (!runtime.browse.detail) return;
      const ok = await copyText(runtime.browse.detail.text);
      if (ok) toast("已复制消息内容到剪贴板", "success");
      else toast("复制失败，请手动选择内容后复制", "error");
    }
  });

  /* keyboard shortcuts */
  document.addEventListener("keydown", (event) => {
    if ((event.ctrlKey || event.metaKey) && !event.shiftKey && !event.altKey && event.key.toLowerCase() === "f") {
      if (!canOpenEditorFindFromFocus()) return;
      event.preventDefault();
      openEditorFind();
      return;
    }
    if (event.key === "Escape" && isEditorFindOpen()) {
      event.preventDefault();
      closeEditorFind({ focusEditor: true });
      return;
    }
    if (event.key === "Escape" && runtime.isSending && !runtime.isStopping) {
      event.preventDefault();
      stopSend();
      return;
    }
    if ((event.ctrlKey || event.metaKey) && event.key.toLowerCase() === "s") {
      event.preventDefault();
      if (!runtime.loading) saveNow();
    }
  });

  /* window close best-effort save */
  window.addEventListener("beforeunload", () => {
    if (isDirectoryMode()) {
      clearTimeout(runtime.dirWriteTimer);
      runtime.dirWriteTimer = null;
      for (const file of runtime.dirDirty) {
        const tpl = state.templates.find((t) => t.fileName === file);
        if (tpl && analyzeTemplate(tpl.content).valid) {
          invoke("write_message_file", { dirPath: state.directory.path, fileName: file, content: tpl.content }).catch(() => {});
        }
      }
    }
    if (runtime.saveTimer && !runtime.loading) {
      clearTimeout(runtime.saveTimer);
      runtime.saveTimer = null;
      invoke("save_state", { state: serializeState() }).catch(() => {});
    }
  });
}

/* ============================================================
   Init
   ============================================================ */
async function init() {
  runtime.loading = true;
  bindEvents();

  let saved = null;
  try {
    saved = await invoke("load_state");
  } catch (error) {
    toast(errorText(error), "error", "读取本地配置失败，已使用默认配置");
  }
  const hadSaved = hydrateState(saved);

  runtime.templateSeq += state.templates.length;
  if (!state.templates.length) {
    try {
      const sample = await getSampleText();
      state.templates = [{ id: nextTemplateId(), name: "示例报文", content: sample }];
    } catch (error) {
      state.templates = [{ id: nextTemplateId(), name: "示例报文", content: NEW_TEMPLATE_CONTENT }];
      toast(errorText(error), "error", "加载示例报文失败，已使用空白模板");
    }
    state.activeTemplateId = state.templates[0].id;
  }
  if (!state.activeTemplateId || !state.templates.some((t) => t.id === state.activeTemplateId)) {
    state.activeTemplateId = state.templates[0].id;
  }

  runtime.loading = false;
  applyStateToPlanInputs();
  renderSaveStatus();
  renderEditor();
  renderVehicleGrid(false);
  renderSettingsForm();
  renderSettingsState();
  renderConnectionStatus();
  renderBrowsePartitions();
  renderBrowseControls();
  renderBrowseResults();
  renderRun();
  renderSendControls();
  updatePlanSummary();
  if (state.messageDirPath) {
    await restoreMessageDirectory();
  }

  if (!hadSaved || !saved) scheduleSave(80);

  if (tauri && tauri.event && typeof tauri.event.listen === "function") {
    try {
      await tauri.event.listen("send-progress", (event) => {
        handleSnapshot(event.payload);
      });
    } catch (error) {
      console.error("listen send-progress", error);
    }
  }
  await syncActiveSend();

  /* polling fallback for progress events */
  window.setInterval(async () => {
    if (!runtime.isSending || runtime.isStarting || runtime.polling) return;
    runtime.polling = true;
    try {
      const snap = await invoke("get_active_send");
      if (snap && runtime.isSending) {
        if (!runtime.activeRun || snapshotSignature(snap) !== snapshotSignature(runtime.activeRun)) {
          handleSnapshot(snap);
        }
      }
    } catch {
      /* transient; events or next poll will recover */
    } finally {
      runtime.polling = false;
    }
  }, 450);

  /* directory polling: cached scan only re-reads files whose metadata changed */
  window.setInterval(() => {
    pollMessageDirectory().catch((error) => console.error("poll_message_directory", error));
  }, DIR_POLL_INTERVAL_MS);

  /* live elapsed clock */
  window.setInterval(() => {
    if (runtime.activeRun && isSnapshotActive(runtime.activeRun)) renderRunTiming();
  }, 250);

  /* initial silent connection check */
  testConnection({ silent: true });
}

init().catch((error) => {
  console.error(error);
  runtime.loading = false;
  toast(errorText(error), "error", "初始化失败");
});
