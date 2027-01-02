const pages = {
  strategy: ["BATTLEFIELD", "격전지 전략 계산기", "참가자별 기본정보와 보스 시간을 입력하고 날짜별 전략을 기록합니다. 점수 계산: (100 + 프로필 격추 + 지역 격추 + 6) × 1.09 × 10 × 초. 길드원 닉네임이 일치하면 격전지 막타 분배 계산기의 프로필 점수를 프로필 격추에 반영합니다."],
  attendance: ["GUILD LOG", "회명표 기록", "길드원별 회명 정보를 날짜별로 기록하고 이전 기록을 조회합니다."],
  kills: ["GUILD LOG", "격추 기록", "길드원별 격추 수를 날짜별로 남기고 변화를 확인합니다."],
  rewards: ["EVENTS", "이벤트 보상 분배", "이벤트별 총 보상과 길드원별 분배 항목·수량을 각각 기록합니다."],
  lottery: ["BOSS REWARDS", "보스 통합추첨기", "추첨권 가중 추첨을 진행하고 남은 보상을 나눕니다."],
  packages: ["PACKAGES", "패키지 효율", "게임 내 아이템 패키지의 아이템·수량·가격을 입력하면 어떤 패키지가 이득인지, 아이템이 개당 얼마인지 계산합니다. 저장하면 공개 사이트(/package/)에 바로 반영됩니다."],
  rivals: ["RIVAL GUILDS", "타길드 격전지 기록", "균격에서 만난 길드와 길드원(닉네임)을 추가하고 보스별 점수를 기록해 길드별로 요약합니다."]
};
const snapshotKinds = ["strategy", "attendance", "kills", "rewards", "lottery", "rivals"];
const pageContent = document.querySelector("#page-content");
// 왼쪽 메뉴 접기/펼치기 (이 브라우저에 저장)
{
  const shell = document.querySelector(".app-shell"), toggle = document.getElementById("sidebar-toggle");
  const apply = collapsed => { shell?.classList.toggle("sidebar-collapsed", collapsed); toggle?.setAttribute("aria-expanded", String(!collapsed)); };
  let collapsed = false;
  try { collapsed = localStorage.getItem("cathero-manager-sidebar-collapsed") === "1"; } catch { /* 저장소 사용 불가 */ }
  apply(collapsed);
  toggle?.addEventListener("click", () => {
    collapsed = !shell.classList.contains("sidebar-collapsed");
    apply(collapsed);
    try { localStorage.setItem("cathero-manager-sidebar-collapsed", collapsed ? "1" : "0"); } catch { /* 무시 */ }
  });
}

function loadRivalFolded() {
  try { const saved = JSON.parse(localStorage.getItem("cathero-manager-rival-folded") || "{}"); return saved && typeof saved === "object" ? saved : {}; } catch { return {}; }
}
function loadStrategySort() {
  try {
    const raw = localStorage.getItem("cathero-manager-strategy-sort");
    if (raw === null) return { key: "remain", dir: "desc" };
    const v = JSON.parse(raw);
    return v && ["remain", "remainScore", "used", "currentSeconds", "currentScore"].includes(v.key) && ["asc", "desc"].includes(v.dir) ? v : null;
  } catch { return { key: "remain", dir: "desc" }; }
}
const state = {
  page: "strategy", members: [], strategyTimes: {}, strategyBoss: 1, strategyBossCount: 10, strategyRegions: {}, rivalSumSort: null, strategyView: null, strategySort: loadStrategySort(),
  basicInfoOpen: false, pkg: { unit: "", packages: [], itemValues: {}, currencies: [], exchanges: [], exchangePick: {}, hiddenItems: [], updatedAt: "", dirty: false, saving: false, previewKey: 0, draft: null, editingId: null, showList: false, listSort: null, stepups: [], openSteps: [], stepDraft: null, stepEditingId: null, showStepList: false },
  lastImportAt: localStorage.getItem("cathero-manager-last-kills-import") || "",
  snapshots: Object.fromEntries(snapshotKinds.map(kind => [kind, []])),
  historySelection: {}, drafts: { attendance: {}, kills: {} },
  draftUpdatedAt: "", rewardDraft: null, rewardPlans: {}, rewardMemos: {}, rewardEditId: null, rewardDraftStash: null, lotteryDraft: null, rivalDraft: null, toastTimer: null, rivalFolded: loadRivalFolded(), rivalOcr: { boss: 1, guild: "", log: [], busy: false }
};

const KST = "Asia/Seoul";
const dateToday = () => new Date().toLocaleDateString("sv-SE", { timeZone: KST });
// D1의 CURRENT_TIMESTAMP("YYYY-MM-DD HH:MM:SS")는 UTC이므로 UTC로 해석한 뒤 한국 시간으로 표시한다.
const parseStamp = value => {
  const text = String(value ?? "");
  return new Date(/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/.test(text) ? `${text.replace(" ", "T")}Z` : text);
};
const formatKst = (value, options = { year: "numeric", month: "numeric", day: "numeric", hour: "2-digit", minute: "2-digit" }) =>
  parseStamp(value).toLocaleString("ko-KR", { timeZone: KST, ...options });
const escapeHtml = value => String(value ?? "").replace(/[&<>"']/g, char => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[char]);
const number = value => Number(value) || 0;
const formatNumber = value => Math.round(number(value)).toLocaleString("ko-KR");
const formatTime = seconds => `${Math.floor(seconds / 60)}:${String(Math.floor(seconds % 60)).padStart(2, "0")}`;
const makeId = () => crypto.randomUUID();

function showToast(message) {
  const toast = document.querySelector("#toast");
  toast.textContent = message;
  toast.classList.add("visible");
  clearTimeout(state.toastTimer);
  state.toastTimer = setTimeout(() => toast.classList.remove("visible"), 2600);
}

async function api(path, options = {}) {
  const response = await fetch(path, { ...options, headers: { Accept: "application/json", ...options.headers } });
  const body = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(body.error || `요청 실패 (${response.status})`);
  return body;
}

async function adminToken() {
  let token = sessionStorage.getItem("cathero-manager-admin-token");
  if (token) return token;
  return new Promise(resolve => {
    const dialog = document.querySelector("#admin-dialog");
    const form = document.querySelector("#admin-form");
    const input = document.querySelector("#admin-token-input");
    input.value = "";
    const finish = value => {
      form.removeEventListener("submit", submit);
      dialog.removeEventListener("close", close);
      resolve(value);
    };
    const close = () => finish(dialog.returnValue === "confirm" ? input.value : null);
    const submit = event => {
      event.preventDefault();
      if (!input.value.trim()) return;
      sessionStorage.setItem("cathero-manager-admin-token", input.value);
      dialog.close("confirm");
    };
    form.addEventListener("submit", submit);
    dialog.addEventListener("close", close, { once: true });
    dialog.showModal();
    input.focus();
  });
}

async function adminDelete(path) {
  const token = await adminToken();
  if (!token) throw new Error("삭제를 취소했습니다.");
  try {
    return await api(path, {
      method: "DELETE",
      headers: { "X-Admin-Token": token }
    });
  } catch (error) {
    if (error.message.includes("관리자 저장 키")) sessionStorage.removeItem("cathero-manager-admin-token");
    throw error;
  }
}

function normalizeMember(member, index) {
  return {
    id: String(member.id || makeId()), name: String(member.name || `길드원 ${index + 1}`),
    profileKills: number(member.profileKills), regionKills: number(member.regionKills),
    totalMin: number(member.totalMin ?? 20), totalSec: number(member.totalSec),
    tickets: number(member.tickets),
    ...(member.regions ? { regions: memberRegions(member) } : {})
  };
}

async function loadSnapshots(kind) {
  state.snapshots[kind] = await api(`/api/manager/snapshots?kind=${kind}`);
}

// ── 임시저장 (공용) ──
// 임시저장 버튼을 누르면 현재 입력 중인 내용이 서버에 저장되고, 새로고침하면 누구나 같은 내용을 본다.
const draftKinds = ["attendance", "kills", "rewards", "lottery", "rivals"];
const sync = { saved: {} };
function getDraft(kind) {
  if (kind === "rewards") return state.rewardDraft;
  if (kind === "lottery") return state.lotteryDraft;
  if (kind === "rivals") return state.rivalDraft;
  return state.drafts[kind];
}
function setDraft(kind, value) {
  if (kind === "rewards") state.rewardDraft = value;
  else if (kind === "lottery") state.lotteryDraft = value;
  else if (kind === "rivals") state.rivalDraft = value;
  else state.drafts[kind] = value || {};
}
const hasSavedDraft = kind => draftKinds.includes(kind) && Boolean(sync.saved[kind]) && sync.saved[kind] !== "{}";
async function putDraft(kind, payload) {
  return kind === "strategy"
    ? api("/api/manager/strategy-draft", { method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ payload }) })
    : api("/api/manager/drafts", { method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ kind, payload }) });
}
async function saveDraftNow() {
  const page = state.page;
  if (page === "strategy") {
    if (state.strategyView) return showToast("이전 기록 열람 중에는 임시저장할 수 없습니다.");
    await api("/api/manager/settings", { method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ members: state.members }) });
    await putDraft("strategy", { boss: state.strategyBoss, times: state.strategyTimes, regions: state.strategyRegions, bossCount: state.strategyBossCount });
  } else {
    const draft = getDraft(page);
    if (!draft || state.historySelection[page]) return showToast("이전 기록 열람 중에는 임시저장할 수 없습니다.");
    await putDraft(page, draft);
    sync.saved[page] = JSON.stringify(draft);
  }
  showToast("임시저장했습니다. 새로고침하면 모두 같은 내용을 볼 수 있습니다.");
}
// 기록으로 저장한 뒤에는 공용 임시저장을 비운다.
async function clearDraft(kind) {
  if (!draftKinds.includes(kind)) return;
  sync.saved[kind] = "{}";
  try { await putDraft(kind, {}); } catch { /* 다음 임시저장 때 덮어쓴다 */ }
}
async function loadDraftFor(kind) {
  const draft = await api(kind === "strategy" ? "/api/manager/strategy-draft" : `/api/manager/drafts?kind=${kind}`);
  if (!draft?.payload || (kind !== "strategy" && !Object.keys(draft.payload).length)) return false;
  if (kind === "strategy") {
    state.strategyTimes = draft.payload.times || {};
    state.strategyBoss = draft.payload.boss || 1;
    state.strategyRegions = bossRegionsFrom(draft.payload);
    state.strategyBossCount = clampBossCount(draft.payload.bossCount);
  } else { setDraft(kind, draft.payload); sync.saved[kind] = JSON.stringify(draft.payload); }
  return true;
}

// ── 페이지 위치 유지 (#page 또는 #page/current 또는 #page/<기록 id>) ──
function writeRoute() {
  const page = state.page;
  let hash = `#${page}`;
  if (page === "strategy") { if (state.strategyView) hash += `/${state.strategyView.id}`; }
  else hash += `/${state.historySelection[page] || "current"}`;
  if (location.hash !== hash) history.replaceState(null, "", hash);
}
function applyRoute() {
  const [page, sel] = location.hash.slice(1).split("/");
  if (!pages[page]) { writeRoute(); return render(); }
  state.page = page;
  state.strategyView = null;
  if (page === "packages") {
    document.querySelectorAll(".nav-item").forEach(button => button.classList.toggle("active", button.dataset.page === page));
    return render();
  }
  if (page === "strategy") {
    const snapshot = sel && getSnapshot("strategy", sel);
    if (snapshot) { state.strategyView = snapshot; state.strategyBoss = snapshot.payload.boss || 1; }
  } else if (sel === "current") state.historySelection[page] = null;
  else if (sel && getSnapshot(page, sel)) state.historySelection[page] = getSnapshot(page, sel).id;
  else state.historySelection[page] = hasSavedDraft(page) ? null : (state.snapshots[page][0]?.id || null);
  document.querySelectorAll(".nav-item").forEach(button => button.classList.toggle("active", button.dataset.page === page));
  render();
}
window.addEventListener("hashchange", applyRoute);

async function initialize() {
  document.querySelector("#today-label").textContent = new Date().toLocaleDateString("ko-KR", { timeZone: KST, year: "numeric", month: "long", day: "numeric" });
  try {
    const config = await api("/api/manager/settings");
    if (config?.members?.length) {
      state.members = config.members.map(normalizeMember);
    } else {
      const source = await api("/api/manager/guild-members");
      state.members = source.members.map((member, index) => normalizeMember({ ...member, id: `guild-${index}-${member.name}`, totalMin: 20 }, index));
    }
    await Promise.all(snapshotKinds.map(loadSnapshots));
    await Promise.all(["strategy", ...draftKinds].map(kind => loadDraftFor(kind)));
    try { applyPackageData(await api("/api/manager/packages")); } catch { /* 패키지 데이터 없음 */ }
    try { const saved = (await api("/api/manager/drafts?kind=rewardPlans"))?.payload; state.rewardPlans = saved?.plans || {}; state.rewardMemos = saved?.memos || {}; } catch { state.rewardPlans = {}; state.rewardMemos = {}; }
    document.querySelector("#connection-status").textContent = "D1 연결됨";
    applyRoute();
  } catch (error) {
    document.querySelector("#connection-status").textContent = "연결 오류";
    pageContent.innerHTML = `<div class="panel empty-state">${escapeHtml(error.message)}<br><br>D1 스키마와 Cloudflare 설정을 확인하세요.</div>`;
  }
}

function setPage(page) {
  if (!pages[page]) return;
  state.page = page;
  state.strategyView = null;
  if (["attendance", "kills", "rewards", "lottery", "rivals"].includes(page) && !state.historySelection[page]) {
    state.historySelection[page] = hasSavedDraft(page) ? null : (state.snapshots[page][0]?.id || null);
  }
  document.querySelectorAll(".nav-item").forEach(button => button.classList.toggle("active", button.dataset.page === page));
  render();
}

function render() {
  writeRoute();
  const [eyebrow, title, description] = pages[state.page];
  document.querySelector("#page-eyebrow").textContent = eyebrow;
  document.querySelector("#page-title").textContent = title;
  document.querySelector("#page-description").textContent = description;
  if (state.page === "strategy") renderStrategy();
  if (state.page === "attendance") renderAttendance();
  if (state.page === "kills") renderKills();
  if (state.page === "rewards") renderRewards();
  if (state.page === "lottery") renderLottery();
  if (state.page === "rivals") renderRivals();
  if (state.page === "packages") renderPackages();
}

function snapshotHistory(kind, list) {
  const rows = list || state.snapshots[kind];
  if (!rows.length) return `<div class="empty-state">아직 저장된 기록이 없습니다.</div>`;
  return `<div class="history-list">${rows.map(item => `
    <div class="history-row">
      <button class="history-button" data-action="open-history" data-kind="${kind}" data-id="${item.id}"><strong>${escapeHtml(item.title)}</strong><small>${escapeHtml(item.date)} · 저장 ${formatKst(item.createdAt)}</small></button>
      <span class="chip">${escapeHtml(item.date)}</span>
      <button class="button button-secondary button-small" data-action="rename-history" data-kind="${kind}" data-id="${item.id}" title="제목 수정">제목 수정</button>
      <button class="button button-danger button-small" data-action="delete-history" data-id="${item.id}" title="기록 삭제" aria-label="${escapeHtml(item.title)} 기록 삭제">삭제</button>
    </div>`).join("")}</div>`;
}

function memberSnapshotForStrategy() {
  return state.strategyView?.payload?.members || state.members;
}

function strategyTimesForView() {
  return state.strategyView?.payload?.times || state.strategyTimes;
}

const TOTAL_SECONDS = [1200, 1220, 1260, 1320];
function totalSecondsSelect(member, disabled) {
  const current = number(member.totalMin) * 60 + number(member.totalSec);
  const options = TOTAL_SECONDS.includes(current) ? TOTAL_SECONDS : [...TOTAL_SECONDS, current].sort((a, b) => a - b);
  return `<select class="pick-select" data-member="${escapeHtml(member.id)}" data-prop="totalSeconds" aria-label="${escapeHtml(member.name)} 총 시간" ${disabled ? "disabled" : ""}>${options.map(sec => `<option value="${sec}" ${sec === current ? "selected" : ""}>${sec}</option>`).join("")}</select>`;
}

// 보스는 기본 B1~B10이고 '보스 추가'로 최대 20개까지 늘릴 수 있다. (strategy·rivals 공통 한도)
const MIN_BOSSES = 10, MAX_BOSSES = 20;
const clampBossCount = value => Math.min(MAX_BOSSES, Math.max(MIN_BOSSES, Math.round(number(value)) || MIN_BOSSES));
const bossRange = count => Array.from({ length: clampBossCount(count) }, (_, index) => index + 1);
const strategyBossCount = () => clampBossCount(state.strategyView?.payload?.bossCount ?? state.strategyBossCount);
const KILL_CATS = [["pirate", "해적"], ["cat", "고양이"], ["wolf", "늑대"], ["food", "음식"]];
// 지역 격추는 해적·고양이·늑대·음식 4가지이며, 보스마다 지역을 골라 그 지역의 격추로 계산한다. 중앙은 지역 격추를 더하지 않는다.
// 지역을 고르지 않은 보스와 아직 쓰지 않은 남은 시간은 4개 지역의 평균으로 계산한다.
const BOSS_REGIONS = [...KILL_CATS, ["center", "중앙(지역 격추 X)"]];
const regionLabel = region => (region === "center" ? "중앙" : KILL_CATS.find(([key]) => key === region)?.[1] || "");
// 지역별 값이 없는 예전 참가자 정보·전략 기록은 지역 격추 하나(regionKills)를 4개 지역에 똑같이 쓴다.
const memberRegions = member => Object.fromEntries(KILL_CATS.map(([key]) => [key, number(member.regions ? member.regions[key] : member.regionKills)]));
const regionAverage = member => Object.values(memberRegions(member)).reduce((sum, value) => sum + value, 0) / KILL_CATS.length;
// 예전 기록의 '지역 격추 제외'(center) 체크는 중앙으로 바꿔 읽는다.
const bossRegionsFrom = payload => (payload?.regions ? { ...payload.regions } : Object.fromEntries((payload?.center || []).map(boss => [String(boss), "center"])));
const strategyRegionMap = () => (state.strategyView ? bossRegionsFrom(state.strategyView.payload) : state.strategyRegions);
const killFactor = (member, region) => (100 + number(member.profileKills) + region + 6) * 1.09 * 10;
function bossFactor(member, boss, regions) {
  const region = boss === "mob" ? "" : regions[String(boss)]; // 일몹은 항상 4지역 평균
  return killFactor(member, region === "center" ? 0 : region ? memberRegions(member)[region] : regionAverage(member));
}
function scoreMember(member, times, boss, regions = strategyRegionMap()) {
  const total = number(member.totalMin) * 60 + number(member.totalSec);
  const memberTimes = times[member.id] || {};
  const secondsOf = item => number(item.min) * 60 + number(item.sec);
  const used = Object.values(memberTimes).reduce((sum, item) => sum + secondsOf(item), 0);
  const currentSeconds = secondsOf(memberTimes[boss] || {});
  const usedScore = Object.entries(memberTimes).reduce((sum, [key, item]) => sum + bossFactor(member, key, regions) * secondsOf(item), 0);
  const remainRaw = killFactor(member, regionAverage(member)) * Math.max(0, total - used);
  // 총점수 = 보스별로 실제 낸 점수 + 남은 점수
  return { total, used, remain: Math.max(0, total - used), currentSeconds, currentScore: Math.round(bossFactor(member, boss, regions) * currentSeconds), totalScore: Math.round(usedScore + remainRaw), remainScore: Math.round(remainRaw) };
}

async function copyText(text) {
  try {
    await navigator.clipboard.writeText(text);
  } catch {
    const area = document.createElement("textarea");
    area.value = text;
    area.style.cssText = "position:fixed;opacity:0";
    document.body.appendChild(area);
    area.select();
    const ok = document.execCommand("copy");
    area.remove();
    if (!ok) throw new Error("복사에 실패했습니다.");
  }
}

const bossLabel = boss => boss === "mob" ? "일몹" : `B${boss}`;

function absentSummaryText(snapshot) {
  const members = snapshot.payload?.members || [];
  const times = snapshot.payload?.times || {};
  const secondsOf = (member, boss) => {
    const time = times[member.id]?.[boss] || {};
    return number(time.min) * 60 + number(time.sec);
  };
  const isStandby = (member, boss) => Boolean(times[member.id]?.[boss]?.standby);
  const lastBoss = Math.max(0, ...bossRange(snapshot.payload?.bossCount)
    .filter(boss => members.some(member => secondsOf(member, boss) >= 1 || isStandby(member, boss))));
  const bosses = Array.from({ length: lastBoss }, (_, index) => index + 1);
  const missCount = new Map(members.map(member => [member.id, 0]));
  const lines = bosses.map(boss => {
    const idle = members.filter(member => secondsOf(member, boss) < 1);
    const standby = idle.filter(member => isStandby(member, boss));
    const absent = idle.filter(member => !isStandby(member, boss));
    absent.forEach(member => missCount.set(member.id, missCount.get(member.id) + 1));
    const parts = [];
    if (standby.length) parts.push(`${standby.map(member => member.name).join(", ")}${standby.length > 1 ? " " : ""}(오더대기)`);
    if (absent.length) parts.push(absent.map(member => member.name).join(", "));
    return `${boss}. ${parts.length ? parts.join(" / ") : "X"}`;
  });
  const maxMiss = Math.max(0, ...missCount.values());
  const summary = Array.from({ length: maxMiss }, (_, index) =>
    `${index + 1}회미참: ${members.filter(member => missCount.get(member.id) === index + 1).map(member => member.name).join(", ")}`)
    .filter((line, index) => members.some(member => missCount.get(member.id) === index + 1));
  // 기록명이 날짜 그대로(기본값)면 "2026.12.12 균격", 직접 수정한 기록명이면 그대로 첫 줄에 사용한다.
  const heading = !snapshot.title || snapshot.title === snapshot.date ? `${String(snapshot.date).replaceAll("-", ".")} 균격` : snapshot.title;
  return `${heading}\n${lines.join("\n")}${summary.length ? `\n\n${summary.join("\n")}` : ""}`;
}

function renderStrategySummary(snapshot) {
  const members = snapshot.payload?.members || [];
  const times = snapshot.payload?.times || {};
  const bossTotals = [...bossRange(snapshot.payload?.bossCount), "mob"].map(boss => {
    const seconds = members.reduce((sum, member) => {
      const time = times[member.id]?.[boss] || {};
      return sum + number(time.min) * 60 + number(time.sec);
    }, 0);
    const standby = members.some(member => times[member.id]?.[boss]?.standby);
    return { boss, seconds, standby, mob: boss === "mob" };
  }).filter(item => item.seconds >= 1 || item.standby);

  const regions = bossRegionsFrom(snapshot.payload);
  const rows = members.map(member => {
    const bossValues = bossTotals.map(({ boss }) => {
      const factor = bossFactor(member, boss, regions);
      const time = times[member.id]?.[boss] || {};
      const seconds = number(time.min) * 60 + number(time.sec);
      return { seconds, score: Math.round(factor * seconds), standby: Boolean(time.standby) && seconds < 1, mob: boss === "mob" };
    });
    return { member, bossValues };
  });

  pageContent.innerHTML = `
    <div class="toolbar">
      <div class="toolbar-left"><span class="chip">${escapeHtml(snapshot.date)}</span><span class="muted">${escapeHtml(snapshot.title)}</span></div>
      <div class="toolbar-right"><button class="button button-primary" data-action="copy-absent">미참자 결과 복사</button><button class="button button-secondary" data-action="strategy-current">현재 입력으로 돌아가기</button><button class="button button-primary" data-action="copy-history" data-kind="strategy">이 기록 불러와 새로 작성</button></div>
    </div>
    <div class="notice" style="margin-bottom:12px">이전 전략 기록 요약 · 보스별로 1초 이상 입력된 시간과 오더대기 표시만 보여줍니다. 일몹은 마지막 보스 뒤에 별도 색으로 표시됩니다.</div>
    <div class="metric-grid">
      <div class="metric"><div class="metric-label">참가자</div><div class="metric-value">${members.length}<span class="muted"> 명</span></div></div>
      <div class="metric"><div class="metric-label">시간 입력·오더대기 보스</div><div class="metric-value">${bossTotals.filter(item => !item.mob).length}<span class="muted"> / ${clampBossCount(snapshot.payload?.bossCount)}</span></div></div>
      <div class="metric"><div class="metric-label">총 보스 사용시간</div><div class="metric-value">${formatTime(bossTotals.reduce((sum, item) => sum + item.seconds, 0))}</div></div>
      <div class="metric"><div class="metric-label">전체 보스 점수</div><div class="metric-value">${formatNumber(rows.reduce((sum, row) => sum + row.bossValues.reduce((value, item) => value + item.score, 0), 0))}</div></div>
    </div>
    <section class="panel">
      <div class="panel-header"><h2>${escapeHtml(snapshot.title || snapshot.date)} 보스별 전략 요약</h2><span class="chip">읽기 전용</span></div>
      ${bossTotals.length ? `<div class="table-wrap"><table class="strategy-summary-table"><thead>
        <tr><th rowspan="2">닉네임</th>${bossTotals.map(item => `<th colspan="2" class="${item.mob ? "mob-col" : ""}">${bossLabel(item.boss)}${!item.mob && regions[item.boss] ? ` <span class="center-badge">${regionLabel(regions[item.boss])}</span>` : ""}</th>`).join("")}<th rowspan="2">총 사용시간</th><th rowspan="2">총 점수</th></tr>
        <tr>${bossTotals.map(item => `<th class="${item.mob ? "mob-col" : ""}">시간</th><th class="${item.mob ? "mob-col" : ""}">점수</th>`).join("")}</tr>
      </thead><tbody>
        ${rows.map(row => `<tr><td class="name-cell">${escapeHtml(row.member.name)}</td>${row.bossValues.map(item => item.standby ? `<td class="summary-time"><span class="standby-badge">오더대기</span></td><td class="score-cell">-</td>` : `<td class="summary-time ${item.mob ? "mob-col" : ""}">${formatTime(item.seconds)}</td><td class="score-cell ${item.mob ? "mob-col" : ""}">${formatNumber(item.score)}</td>`).join("")}<td class="summary-time">${formatTime(row.bossValues.reduce((sum, item) => sum + item.seconds, 0))}</td><td class="score-cell">${formatNumber(row.bossValues.reduce((sum, item) => sum + item.score, 0))}</td></tr>`).join("")}
        <tr class="summary-total"><th>길드 합계</th>${bossTotals.map((item, index) => `<td class="summary-time ${item.mob ? "mob-col" : ""}">${formatTime(item.seconds)}</td><td class="score-cell ${item.mob ? "mob-col" : ""}">${formatNumber(rows.reduce((sum, row) => sum + row.bossValues[index].score, 0))}</td>`).join("")}<td class="summary-time">${formatTime(bossTotals.reduce((sum, item) => sum + item.seconds, 0))}</td><td class="score-cell">${formatNumber(rows.reduce((sum, row) => sum + row.bossValues.reduce((value, item) => value + item.score, 0), 0))}</td></tr>
      </tbody></table></div>` : `<div class="empty-state">이 기록에는 1초 이상 입력된 보스 시간이 없습니다.</div>`}
    </section>
    <section class="panel" style="margin-top:14px"><div class="panel-header"><h3>이전 전략 기록</h3></div><div class="panel-body">${snapshotHistory("strategy")}</div></section>`;
}

// 전략표 열 정렬 (표시 순서만 바꾸며 참가자 순서는 유지)
function sortHeader(key, label, cls = "") {
  const active = state.strategySort?.key === key;
  const arrow = active ? (state.strategySort.dir === "asc" ? " ▲" : " ▼") : "";
  return `<th${cls ? ` class="${cls}"` : ""}><button type="button" class="sort-button ${active ? "active" : ""}" data-action="sort-strategy" data-key="${key}" title="클릭: 오름차순 → 내림차순 → 해제">${label}${arrow}</button></th>`;
}
function strategyOrder(metrics) {
  const order = metrics.map((_, index) => index);
  const sort = state.strategySort;
  if (!sort) return order;
  const sign = sort.dir === "asc" ? 1 : -1;
  return order.sort((a, b) => sign * (metrics[a][sort.key] - metrics[b][sort.key]) || a - b);
}

function renderStrategy() {
  const viewing = Boolean(state.strategyView);
  if (viewing) {
    renderStrategySummary(state.strategyView);
    return;
  }
  const members = memberSnapshotForStrategy();
  const times = strategyTimesForView();
  const boss = state.strategyView?.payload?.boss || state.strategyBoss;
  const date = state.strategyView?.date || dateToday();
  const regions = strategyRegionMap();
  const bossRegion = boss === "mob" ? "" : regions[String(boss)] || "";
  const metrics = members.map(member => scoreMember(member, times, boss, regions));
  const totalRemainTime = metrics.reduce((sum, item) => sum + item.remain, 0);
  const totalTime = metrics.reduce((sum, item) => sum + item.total, 0);
  const totalRemainScore = metrics.reduce((sum, item) => sum + item.remainScore, 0);
  const totalScoreSum = metrics.reduce((sum, item) => sum + item.totalScore, 0);
  const bossScore = metrics.reduce((sum, item) => sum + item.currentScore, 0);

  pageContent.innerHTML = `
    <div class="toolbar">
      <div class="toolbar-left">
        <label class="field-label">기록 날짜<input id="strategy-date" class="date-input" type="date" value="${escapeHtml(date)}" ${viewing ? "disabled" : ""}></label>
        <div class="boss-switch" role="group" aria-label="현재 보스">${bossRange(strategyBossCount()).map((_, index) => `<button class="boss-choice ${boss === index + 1 ? "active" : ""}" data-action="select-boss" data-boss="${index + 1}" type="button" ${viewing ? "disabled" : ""}>B${index + 1}</button>`).join("")}<button class="boss-choice boss-choice-mob ${boss === "mob" ? "active" : ""}" data-action="select-boss" data-boss="mob" type="button" ${viewing ? "disabled" : ""}>일몹</button>${viewing ? "" : `<button class="boss-choice boss-add" data-action="add-strategy-boss" type="button" title="보스 추가 (최대 ${MAX_BOSSES}개)" ${strategyBossCount() >= MAX_BOSSES ? "disabled" : ""}>＋ 보스 추가</button>${strategyBossCount() > MIN_BOSSES ? `<button class="boss-choice boss-add" data-action="remove-strategy-boss" type="button" title="마지막 보스(B${strategyBossCount()}) 삭제 — 입력된 시간이 없을 때만">－ B${strategyBossCount()} 삭제</button>` : ""}`}</div>
        ${boss === "mob" ? "" : `<label class="field-label">${bossLabel(boss)} 지역<select data-strategy-region="${boss}" ${viewing ? "disabled" : ""}><option value="">선택 안 함 (4지역 평균)</option>${BOSS_REGIONS.map(([key, label]) => `<option value="${key}" ${bossRegion === key ? "selected" : ""}>${label}</option>`).join("")}</select></label>`}
      </div>
      <div class="toolbar-right">
        ${viewing ? `<button class="button button-secondary" data-action="strategy-current">현재 입력으로 돌아가기</button><button class="button button-primary" data-action="copy-history" data-kind="strategy">이 기록 불러와 새로 작성</button>` : `<button class="button button-secondary" data-action="add-member">＋ 참가자 추가</button><span class="import-time">${state.lastImportAt ? `마지막 불러옴 ${formatKst(state.lastImportAt, { month: "numeric", day: "numeric", hour: "2-digit", minute: "2-digit" })}` : "불러온 시각 없음"}</span><button class="button button-secondary" data-action="import-kills">↻ 격추 불러오기</button><button class="button button-secondary" data-action="save-draft">임시저장</button><button class="button button-primary" data-action="save-strategy">전략 기록 저장</button><button class="button button-secondary" data-action="new-strategy">새 기록 작성</button>`}
      </div>
    </div>
    ${viewing ? `<div class="notice" style="margin-bottom:12px">이전 기록 열람 중 · ${escapeHtml(state.strategyView.title)}</div>` : ""}
    <div class="metric-grid">
      <div class="metric"><div class="metric-label">길드 남은 시간 / 총 시간</div><div class="metric-value">${formatTime(totalRemainTime)} <span class="muted">/ ${formatTime(totalTime)}</span></div></div>
      <div class="metric"><div class="metric-label">길드 남은 점수</div><div class="metric-value">${formatNumber(totalRemainScore)} <span class="muted">/ ${formatNumber(totalScoreSum)}</span></div></div>
      <div class="metric"><div class="metric-label">${bossLabel(boss)} 예상 점수${boss === "mob" ? " (4지역 평균)" : bossRegion ? ` (${regionLabel(bossRegion)})` : ""}</div><div class="metric-value">${formatNumber(bossScore)}</div></div>
      <div class="metric"><div class="metric-label">참가자</div><div class="metric-value">${members.length}<span class="muted"> 명</span></div></div>
    </div>
    <details id="participant-basic-info" class="panel participant-settings" ${state.basicInfoOpen ? "open" : ""}>
      <summary><span>참가자 기본 정보 설정</span><span class="settings-summary-meta">${members.length}명 · 프로필/지역별 격추 · 총시간</span></summary>
      <div class="table-wrap"><table><thead><tr><th>닉네임</th><th>프로필 격추</th>${KILL_CATS.map(([, label]) => `<th>${label}</th>`).join("")}<th>총시간(초)</th>${viewing ? "" : "<th>제외</th>"}</tr></thead><tbody>${members.map(member => `<tr>
        <td><input type="text" value="${escapeHtml(member.name)}" data-member="${escapeHtml(member.id)}" data-prop="name" aria-label="${escapeHtml(member.name)} 이름" ${viewing ? "disabled" : ""}></td>
        <td><input type="number" min="0" step="any" value="${number(member.profileKills)}" data-member="${escapeHtml(member.id)}" data-prop="profileKills" aria-label="${escapeHtml(member.name)} 프로필 격추" ${viewing ? "disabled" : ""}></td>
        ${KILL_CATS.map(([key, label]) => `<td><input type="number" min="0" step="any" value="${memberRegions(member)[key]}" data-member="${escapeHtml(member.id)}" data-prop="region" data-region="${key}" aria-label="${escapeHtml(member.name)} ${label} 지역 격추" ${viewing ? "disabled" : ""}></td>`).join("")}
        <td>${totalSecondsSelect(member, viewing)}</td>
        ${viewing ? "" : `<td><button class="button button-danger button-small participant-remove" data-action="remove-member" data-member="${escapeHtml(member.id)}" type="button" title="참가자 제외" aria-label="${escapeHtml(member.name)} 참가자 제외">×</button></td>`}
      </tr>`).join("")}</tbody></table></div>
    </details>
    <div class="panel">
      <div class="panel-header"><h2>전략표 · ${bossLabel(boss)}</h2><span class="chip">${viewing ? "이전 기록" : "자동 계산"}</span></div>
      <div class="table-wrap"><table class="strategy-table"><thead><tr><th>닉네임</th>${sortHeader("currentSeconds", `${bossLabel(boss)} 사용시간`, "active-boss-column")}${sortHeader("currentScore", `${bossLabel(boss)} 점수`)}${sortHeader("used", "사용시간")}${sortHeader("remain", "남은시간 / 총시간")}${sortHeader("remainScore", "남은점수 / 총점수")}${boss === "mob" ? "" : `<th>${bossLabel(boss)} 오더대기</th>`}</tr></thead>
      <tbody>${strategyOrder(metrics).map(index => {
        const member = members[index];
        const score = metrics[index];
        const disabled = viewing ? "disabled" : "";
        const standbyNow = Boolean(times[member.id]?.[boss]?.standby);
        return `<tr data-strategy-row="${escapeHtml(member.id)}" class="${standbyNow ? "standby-row" : ""}">
          <td class="name-cell">${escapeHtml(member.name)}${standbyNow ? ' <span class="standby-badge">오더대기</span>' : ""}</td>
          ${(() => {
            const time = (times[member.id] || {})[boss] || {};
            return `<td class="boss-time-column active-boss-column"><div class="time-cell"><input type="number" min="0" value="${number(time.min)}" data-member="${escapeHtml(member.id)}" data-time="min" data-boss="${boss}" aria-label="${escapeHtml(member.name)} ${bossLabel(boss)} 분" ${disabled}><span>:</span><input type="number" min="0" max="59" value="${number(time.sec)}" data-member="${escapeHtml(member.id)}" data-time="sec" data-boss="${boss}" aria-label="${escapeHtml(member.name)} ${bossLabel(boss)} 초" ${disabled}></div></td>`;
          })()}
          <td data-output="currentScore" class="score-cell">${formatNumber(score.currentScore)}</td><td data-output="used" class="muted">${formatTime(score.used)}</td><td data-output="remainTime">${formatTime(score.remain)} / ${formatTime(score.total)}</td><td data-output="remainScore" class="score-cell">${formatNumber(score.remainScore)} / ${formatNumber(score.totalScore)}</td>
          ${boss === "mob" ? "" : `<td class="standby-cell"><input type="checkbox" data-standby-member="${escapeHtml(member.id)}" data-boss="${boss}" ${times[member.id]?.[boss]?.standby ? "checked" : ""} aria-label="${escapeHtml(member.name)} ${bossLabel(boss)} 오더대기" ${disabled}></td>`}
        </tr>`;
      }).join("")}</tbody></table></div>
    </div>
    <section class="panel" style="margin-top:14px"><div class="panel-header"><h3>이전 전략 기록</h3></div><div class="panel-body">${snapshotHistory("strategy")}</div></section>`;
  pageContent.querySelector("#participant-basic-info")?.addEventListener("toggle", event => {
    state.basicInfoOpen = event.currentTarget.open;
  });
}

function getSnapshot(kind, id) { return state.snapshots[kind].find(item => String(item.id) === String(id)); }

const fmt = value => Number(number(value).toFixed(2)).toLocaleString("ko-KR");
const deltaHtml = value => value > 0 ? `<span class="delta-up">+${fmt(value)}</span>` : value < 0 ? `<span class="delta-down">−${fmt(-value)}</span>` : `<span class="muted">0</span>`;

function recordHistory(kind) {
  return `<section class="panel" style="margin-top:14px"><div class="panel-header"><h3>이전 기록</h3></div><div class="panel-body">${snapshotHistory(kind)}</div></section>`;
}

// ── 표 행 숨기기 / 순서 바꾸기 (화면 표시용, 이 브라우저에 저장) ──
const tvStore = (() => { try { const v = JSON.parse(localStorage.getItem("cathero-manager-table-view") || "{}"); return v && typeof v === "object" ? v : {}; } catch { return {}; } })();
const tvLast = {};
const tvSave = () => { try { localStorage.setItem("cathero-manager-table-view", JSON.stringify(tvStore)); } catch { /* 저장 불가 시 무시 */ } };
const tvCfg = table => { const cfg = (tvStore[table] ||= {}); cfg.order ||= []; cfg.colOrder ||= []; cfg.colHidden ||= {}; return cfg; };
const tvOpen = {}, tvCols = {};
// 표의 열 숨기기·순서 바꾸기: 표(data-tv)를 그린 뒤 머리글(th) 기준으로 셀을 옮기거나 가린다. 고정 열(data-fixed)은 그대로 둔다.
function applyTableViews() {
  pageContent.querySelectorAll("table[data-tv]").forEach(table => {
    const name = table.dataset.tv, cfg = tvCfg(name);
    const headRow = table.tHead?.rows[table.tHead.rows.length - 1];
    if (!headRow) return;
    const ths = [...headRow.cells];
    const idOf = th => th.dataset.col || th.textContent.replace(/[▲▼]/g, "").trim();
    const ids = ths.map(idOf);
    const movable = ths.map((th, i) => (th.dataset.fixed ? null : i)).filter(i => i !== null);
    const pos = new Map(cfg.colOrder.map((id, i) => [id, i]));
    const sorted = movable.slice().sort((a, b) => (pos.has(ids[a]) ? pos.get(ids[a]) : 1e9 + a) - (pos.has(ids[b]) ? pos.get(ids[b]) : 1e9 + b));
    const target = ths.map((th, i) => i);
    movable.forEach((slot, k) => { target[slot] = sorted[k]; });
    tvCols[name] = sorted.map(i => ids[i]);
    const rows = [...table.querySelectorAll("tr")];
    rows.forEach(tr => {
      const cells = [...tr.cells];
      if (cells.length !== ths.length) return;
      target.forEach(from => tr.appendChild(cells[from]));
      target.forEach((from, k) => { cells[from].style.display = !ths[from].dataset.fixed && cfg.colHidden[ids[from]] ? "none" : ""; });
    });
  });
  pageContent.querySelectorAll("[data-tv-panel]").forEach(box => {
    const name = box.dataset.tvPanel, cfg = tvCfg(name), cols = tvCols[name];
    if (!cols) { box.innerHTML = ""; return; }
    const hiddenCount = cols.filter(id => cfg.colHidden[id]).length;
    box.innerHTML = `<button class="button button-secondary button-small" type="button" data-action="tv-col-panel" data-table="${escapeHtml(name)}">열 설정${hiddenCount ? ` (숨김 ${hiddenCount})` : ""}</button>${tvOpen[name] ? `<div class="tv-pop">${cols.map((id, i) => `<div class="tv-pop-row ${cfg.colHidden[id] ? "off" : ""}"><button class="mini-button" type="button" data-action="tv-col-move" data-table="${escapeHtml(name)}" data-col="${escapeHtml(id)}" data-dir="-1" ${i === 0 ? "disabled" : ""} aria-label="앞으로">◀</button><button class="mini-button" type="button" data-action="tv-col-move" data-table="${escapeHtml(name)}" data-col="${escapeHtml(id)}" data-dir="1" ${i === cols.length - 1 ? "disabled" : ""} aria-label="뒤로">▶</button><label><input type="checkbox" data-action="tv-col-hide" data-table="${escapeHtml(name)}" data-col="${escapeHtml(id)}" ${cfg.colHidden[id] ? "" : "checked"}> ${escapeHtml(id)}</label></div>`).join("")}<button class="button button-quiet button-small" type="button" data-action="tv-col-reset" data-table="${escapeHtml(name)}">열 초기화</button></div>` : ""}`;
  });
}
new MutationObserver(() => applyTableViews()).observe(pageContent, { childList: true });
// items(기본 순서)를 저장된 순서대로 정렬하고 숨김 여부를 붙인다. 숨긴 행은 '숨긴 행 보기'를 켜기 전에는 빠진다.
function tvEntries(table, items, nameOf, useOrder = true, sortVal = null) {
  const cfg = tvCfg(table), seen = {};
  let list = items.map((item, index) => {
    const base = String(nameOf(item) || `#${index}`);
    seen[base] = (seen[base] || 0) + 1;
    const key = seen[base] > 1 ? `${base}#${seen[base]}` : base;
    return { item, index, key, hidden: false };
  });
  if (useOrder && cfg.order.length) {
    const pos = new Map(cfg.order.map((key, i) => [key, i]));
    list = list.map((entry, i) => ({ entry, i })).sort((a, b) => (pos.has(a.entry.key) ? pos.get(a.entry.key) : 1e9 + a.i) - (pos.has(b.entry.key) ? pos.get(b.entry.key) : 1e9 + b.i)).map(x => x.entry);
  }
  if (sortVal && cfg.sort) {
    const { col, dir } = cfg.sort;
    list = list.map((entry, i) => ({ entry, i, v: sortVal(col, entry.item) })).sort((a, b) => ((a.v > b.v) - (a.v < b.v)) * dir || a.i - b.i).map(x => x.entry);
  }
  tvLast[table] = list.map(entry => entry.key);
  const hiddenCount = list.filter(entry => entry.hidden).length;
  return { rows: cfg.show ? list : list.filter(entry => !entry.hidden), hiddenCount, shown: cfg.show };
}
function tvControls(table, entry) {
  const attrs = `data-table="${escapeHtml(table)}" data-key="${escapeHtml(entry.key)}"`;
  return `<div class="rank-cell"><button class="mini-button" type="button" data-action="tv-move" ${attrs} data-dir="-1" aria-label="위로" title="위로">▲</button><button class="mini-button" type="button" data-action="tv-move" ${attrs} data-dir="1" aria-label="아래로" title="아래로">▼</button></div>`;
}
const tvSortTh = (table, col, label, attrs = "") => {
  const sort = tvCfg(table).sort, on = sort && sort.col === col;
  return `<th ${attrs}><button class="sort-btn ${on ? "active" : ""}" type="button" data-action="tv-sort" data-table="${table}" data-col="${col}" title="눌러서 정렬 (내림차순 → 오름차순 → 해제)">${label}${on ? (sort.dir < 0 ? " ▼" : " ▲") : ""}</button></th>`;
};
const dealSortValue = text => { const d = parseDeal(text); return d.m > 0 ? d.u * Math.log(1000) + Math.log(d.m) : -Infinity; };

function rankControls(kind, index, row, selected) {
  if (selected) return `<span class="rank-no">${index + 1}</span>`;
  return `<div class="rank-cell"><button class="mini-button" type="button" data-action="move-row" data-kind="${kind}" data-index="${index}" data-dir="-1" aria-label="순위 올리기">▲</button><button class="mini-button" type="button" data-action="move-row" data-kind="${kind}" data-index="${index}" data-dir="1" aria-label="순위 내리기">▼</button><button class="mini-button ${row.highlight ? "active" : ""}" type="button" data-action="toggle-highlight" data-kind="${kind}" data-index="${index}" aria-label="행 강조" title="행 강조">●</button><span class="rank-no">${index + 1}</span></div>`;
}

/* ---------- 회명표 ---------- */
// 딜 표기: "451AI" = 숫자 + 단위(A=1, B=2 … Z=26, AA=27 …). 단위가 한 단계 오를 때마다 1000배.
function parseDeal(text) {
  const match = String(text ?? "").trim().toUpperCase().match(/^(\d+(?:\.\d+)?|\.\d+)\s*([A-Z]*)$/);
  if (!match) return { m: 0, u: 0 };
  return { m: Number(match[1]), u: [...match[2]].reduce((sum, ch) => sum * 26 + ch.charCodeAt(0) - 64, 0) };
}

function dealUnitLabel(unit) {
  let label = "";
  while (unit > 0) { unit -= 1; label = String.fromCharCode(65 + (unit % 26)) + label; unit = Math.floor(unit / 26); }
  return label;
}

// 딜 증감은 이전 대비 배율로 표시한다. (100AA → 1AB 이면 ×10)
function dealRatio(current, previous) {
  const a = parseDeal(current), b = parseDeal(previous);
  if (b.m === 0) return a.m === 0 ? 1 : Infinity;
  return (a.m / b.m) * 1000 ** (a.u - b.u);
}

function dealDeltaHtml(current, previous) {
  const ratio = dealRatio(current, previous);
  if (ratio === 1) return `<span class="muted">×1</span>`;
  if (!Number.isFinite(ratio)) return `<span class="delta-up">신규</span>`;
  const text = ratio >= 1e6 || (ratio > 0 && ratio < 0.01) ? ratio.toExponential(2) : Number(ratio.toFixed(2)).toLocaleString("ko-KR");
  return `<span class="${ratio > 1 ? "delta-up" : "delta-down"}">×${text}</span>`;
}

// 회명표 행 그룹(군): 행마다 1~5군 중 하나를 골라 색으로 구분한다.
const ATT_GROUPS = ["1군", "2군", "3군", "4군", "5군"];
const attGroupOf = value => (ATT_GROUPS.includes(value) ? value : "");
const attGroupClass = group => (group ? ` grp-${ATT_GROUPS.indexOf(group) + 1}` : "");
function normalizeAttendanceRows(payload) {
  if (Array.isArray(payload?.rows)) {
    return payload.rows.map(row => ({
      id: String(row.id || makeId()), name: String(row.name || ""),
      hit: number(row.hit), evade: number(row.evade), deal: String(row.deal ?? ""), deck: String(row.deck ?? ""),
      highlight: Boolean(row.highlight), group: attGroupOf(row.group),
      prevHit: number(row.prevHit), prevEvade: number(row.prevEvade), prevDeal: String(row.prevDeal ?? "")
    }));
  }
  return (payload?.entries || []).map(entry => ({
    id: String(entry.id || makeId()), name: String(entry.name || ""),
    hit: 0, evade: 0, deal: "", deck: String(entry.value ?? ""), highlight: false, group: "", prevHit: 0, prevEvade: 0, prevDeal: ""
  }));
}

function initAttendanceDraft() {
  const draft = state.drafts.attendance;
  if (draft._ready) return;
  const latest = state.snapshots.attendance[0];
  const previous = latest ? normalizeAttendanceRows(latest.payload) : [];
  const used = new Set();
  const ordered = [];
  previous.forEach(prev => {
    const member = state.members.find(item => item.name.trim() === String(prev.name || "").trim());
    if (member && !used.has(member.id)) { used.add(member.id); ordered.push([member, prev]); }
  });
  state.members.forEach(member => { if (!used.has(member.id)) ordered.push([member, null]); });
  draft.rows = ordered.map(([member, prev]) => ({
    id: member.id, name: member.name,
    hit: prev ? prev.hit : 0, evade: prev ? prev.evade : 0, deal: prev ? prev.deal : "", deck: prev ? prev.deck : "",
    highlight: prev ? prev.highlight : false, group: prev ? attGroupOf(prev.group) : "",
    hasPrev: Boolean(prev),
    prevHit: prev ? prev.hit : 0, prevEvade: prev ? prev.evade : 0, prevDeal: prev ? prev.deal : ""
  }));
  draft._ready = true;
}

// 저장된 회명표의 '이전' 값은 지금 남아 있는 바로 이전(더 오래된) 기록 기준으로 다시 계산한다.
// 비교하던 이전 기록이 삭제되면 그다음 이전 기록으로 자동으로 바뀐다.
function attendanceRowsWithPrev(snapshot) {
  const rows = normalizeAttendanceRows(snapshot.payload);
  const list = state.snapshots.attendance;
  const index = list.findIndex(item => item.id === snapshot.id);
  const older = index >= 0 ? list[index + 1] : null;
  const olderRows = older ? normalizeAttendanceRows(older.payload) : [];
  return rows.map(row => withAttendancePrev(row, olderRows));
}
// 닉네임이 같은 사람끼리만 이전 기록과 비교한다. 새로 추가됐거나 이전 기록이 없으면 이전 값은 0, 딜 증감은 '신규'.
function withAttendancePrev(row, prevRows) {
  const name = String(row.name || "").trim();
  const prev = name ? prevRows.find(item => String(item.name || "").trim() === name) : null;
  return { ...row, hasPrev: Boolean(prev), prevHit: prev ? prev.hit : 0, prevEvade: prev ? prev.evade : 0, prevDeal: prev ? prev.deal : "" };
}
const attendanceDealDelta = row => (row.hasPrev === false ? `<span class="delta-up">신규</span>` : dealDeltaHtml(row.deal, row.prevDeal));

function attendanceCalc(row) {
  const sub = row.hit + row.evade;
  const prevSub = row.prevHit + row.prevEvade;
  if (row.hasPrev === false) return { sub, prevSub: 0, dHit: 0, dEvade: 0, dSub: 0 };
  return {
    sub, prevSub, dHit: row.hit - row.prevHit, dEvade: row.evade - row.prevEvade,
    dSub: sub - prevSub
  };
}

function renderAttendance() {
  const selected = getSnapshot("attendance", state.historySelection.attendance);
  if (!selected) initAttendanceDraft();
  const rows = selected ? attendanceRowsWithPrev(selected) : state.drafts.attendance.rows;
  const date = selected?.date || state.drafts.attendance._date || dateToday();
  const dis = selected ? "disabled" : "";
  const attSort = (col, row) => { const c = attendanceCalc(row); return { group: row.group ? ATT_GROUPS.indexOf(row.group) : 99, hit: row.hit, evade: row.evade, sub: c.sub, deal: dealSortValue(row.deal), dHit: c.dHit, dEvade: c.dEvade, dSub: c.dSub, dDeal: row.hasPrev === false ? Infinity : dealRatio(row.deal, row.prevDeal) }[col]; };
  const attView = tvEntries("attendance", rows, row => row.name, Boolean(selected), attSort);
  pageContent.innerHTML = `
    <div class="toolbar"><div class="toolbar-left"><label class="field-label">기록 날짜<input class="date-input" type="date" data-field="record-date" value="${escapeHtml(date)}" ${dis}></label>${selected ? `<span class="chip">이전 기록 보기</span>` : ""}</div><div class="toolbar-right">${selected ? `<button class="button button-secondary" data-action="back-current" data-kind="attendance">현재 입력으로 돌아가기</button><button class="button button-secondary" data-action="snapshot-current" data-kind="attendance">새 기록 작성</button><button class="button button-primary" data-action="copy-history" data-kind="attendance">이 기록 불러와 새로 작성</button>` : `<button class="button button-secondary" data-action="save-draft">임시저장</button><button class="button button-primary" data-action="save-member-snapshot" data-kind="attendance">날짜 기록 저장</button>`}</div></div>
    <div class="notice" style="margin-bottom:12px">딜은 451AI처럼 숫자+단위로 입력합니다(A→B, Z→AA처럼 단위가 한 단계 오르면 1000배). 딜 증감은 이전 대비 배율로 표시합니다. (100AA → 1AB = ×10) 이전 값은 가장 최근 저장된 기록에서 자동으로 가져옵니다. ▲▼로 순위를 바꾸고 ●로 행을 강조합니다.</div>
    <section class="panel"><div class="panel-header"><h2>회명표 · ${escapeHtml(date)}</h2><span class="chip">${rows.length}명</span>${ATT_GROUPS.map(group => ({ group, count: rows.filter(row => row.group === group).length })).filter(item => item.count).map(item => `<span class="grp-badge grp-${ATT_GROUPS.indexOf(item.group) + 1}">${item.group} ${item.count}명</span>`).join("")}<span class="tv-box" data-tv-panel="attendance"></span>${selected ? "" : `<button class="button button-secondary button-small" data-action="add-attendance-member">＋ 길드원 추가</button>`}</div>
    <div class="table-wrap"><table class="record-table rank-table" data-tv="attendance"><thead><tr><th data-fixed="1">순위</th><th data-fixed="1">닉네임</th>${tvSortTh("attendance", "group", "군")}${tvSortTh("attendance", "hit", "명중")}${tvSortTh("attendance", "evade", "회피")}${tvSortTh("attendance", "sub", "소계")}${tvSortTh("attendance", "deal", "딜")}<th>덱</th><th>이전 명중</th>${tvSortTh("attendance", "dHit", "명중 증감")}<th>이전 회피</th>${tvSortTh("attendance", "dEvade", "회피 증감")}<th>이전 소계</th>${tvSortTh("attendance", "dSub", "소계 증감")}<th>이전 딜</th>${tvSortTh("attendance", "dDeal", "딜 증감")}${selected ? "" : `<th data-fixed="1">제외</th>`}${selected ? `<th data-fixed="1">순서</th>` : ""}</tr></thead>
    <tbody>${attView.rows.map(({ item: row, index, key, hidden }) => {
      const calc = attendanceCalc(row);
      const input = (prop, type = "number") => `<input type="${type}" ${type === "number" ? 'step="any"' : ""} value="${escapeHtml(row[prop])}" data-att-row="${index}" data-att-prop="${prop}" ${dis}>`;
      return `<tr class="${row.highlight ? "row-highlight" : ""}${attGroupClass(row.group)}${hidden ? " row-hidden" : ""}" data-att-tr="${index}">
        <td>${rankControls("attendance", index, row, selected)}</td><td class="name-cell">${selected ? escapeHtml(row.name) : `<input type="text" value="${escapeHtml(row.name)}" placeholder="닉네임" data-att-name="${index}" aria-label="닉네임">`}</td>
        <td>${selected ? (row.group ? `<span class="grp-badge grp-${ATT_GROUPS.indexOf(row.group) + 1}">${row.group}</span>` : "-") : `<select class="pick-select" data-att-group="${index}" aria-label="군"><option value="">-</option>${ATT_GROUPS.map(group => `<option value="${group}" ${group === row.group ? "selected" : ""}>${group}</option>`).join("")}</select>`}</td>
        <td>${input("hit")}</td><td>${input("evade")}</td><td data-ao="sub">${fmt(calc.sub)}</td><td>${input("deal", "text")}</td><td>${input("deck", "text")}</td>
        <td class="muted" data-ao="prevHit">${fmt(row.prevHit)}</td><td data-ao="dHit">${deltaHtml(calc.dHit)}</td>
        <td class="muted" data-ao="prevEvade">${fmt(row.prevEvade)}</td><td data-ao="dEvade">${deltaHtml(calc.dEvade)}</td>
        <td class="muted" data-ao="prevSub">${fmt(calc.prevSub)}</td><td data-ao="dSub">${deltaHtml(calc.dSub)}</td>
        <td class="muted" data-ao="prevDeal">${escapeHtml(row.prevDeal || "0")}</td><td data-ao="dDeal">${attendanceDealDelta(row)}</td>${selected ? "" : `<td><button class="button button-danger button-small" data-action="remove-attendance-member" data-index="${index}" aria-label="${escapeHtml(row.name || "길드원")} 제외">×</button></td>`}${selected ? `<td>${tvControls("attendance", { key, hidden })}</td>` : ""}</tr>`;
    }).join("")}</tbody></table></div></section>
    ${recordHistory("attendance")}`;
}

function updateAttendanceRow(index) {
  const row = state.drafts.attendance.rows[index];
  const tr = pageContent.querySelector(`[data-att-tr="${index}"]`);
  if (!row || !tr) return;
  const calc = attendanceCalc(row);
  tr.querySelector('[data-ao="sub"]').textContent = fmt(calc.sub);
  tr.querySelector('[data-ao="dHit"]').innerHTML = deltaHtml(calc.dHit);
  tr.querySelector('[data-ao="dEvade"]').innerHTML = deltaHtml(calc.dEvade);
  tr.querySelector('[data-ao="dSub"]').innerHTML = deltaHtml(calc.dSub);
  tr.querySelector('[data-ao="dDeal"]').innerHTML = attendanceDealDelta(row);
  const setText = (key, text) => { const el = tr.querySelector(`[data-ao="${key}"]`); if (el) el.textContent = text; };
  setText("prevHit", fmt(row.prevHit)); setText("prevEvade", fmt(row.prevEvade)); setText("prevSub", fmt(calc.prevSub)); setText("prevDeal", row.prevDeal || "0");
}

/* ---------- 격추 ---------- */
const defaultTiers = () => [{ label: "보템", need: 180 }, { label: "파템", need: 140 }, { label: "초템", need: 120 }];

const KILL_SECONDS = [1200, 1220, 1260, 1320];
const killRowSeconds = row => (KILL_SECONDS.includes(number(row.seconds)) ? number(row.seconds) : 1200);
// 총점수 = (100 + 프로필 격추 + 지역평균 + 6) × 1.09 × 10 × 초 (격전지 전략 계산기와 같은 식)
const killRegionAvg = row => KILL_CATS.reduce((sum, [key]) => sum + number(row.p[key]), 0) / KILL_CATS.length;
const killNetScore = row => Math.round((100 + number(row.p.profile) + 6) * 1.09 * 10 * killRowSeconds(row));
const killTotalScore = row => Math.round((100 + number(row.p.profile) + killRegionAvg(row) + 6) * 1.09 * 10 * killRowSeconds(row));
const killSecondsSelect = (row, index, dis) => `<select class="pick-select" data-kill-seconds="${index}" aria-label="총 시간" ${dis}>${KILL_SECONDS.map(sec => `<option value="${sec}" ${sec === killRowSeconds(row) ? "selected" : ""}>${sec}</option>`).join("")}</select>`;

function normalizeKillRow(row) {
  const p = row.p || {};
  return {
    id: String(row.id || makeId()), name: String(row.name || ""), highlight: Boolean(row.highlight), seconds: KILL_SECONDS.includes(number(row.seconds)) ? number(row.seconds) : 1200,
    p: { profile: number(p.profile ?? p.base), pirate: number(p.pirate), cat: number(p.cat), wolf: number(p.wolf), food: number(p.food) }
  };
}

function normalizeKillData(payload) {
  const tiers = Array.isArray(payload?.tiers) && payload.tiers.length === 3
    ? payload.tiers.map((tier, index) => ({ label: defaultTiers()[index].label, need: number(tier.need) }))
    : defaultTiers();
  if (Array.isArray(payload?.rows)) {
    const server = payload.server;
    return { server: number(typeof server === "object" ? server?.base : server), tiers, rows: payload.rows.map(normalizeKillRow) };
  }
  return { server: 0, tiers, rows: (payload?.entries || []).map(entry => normalizeKillRow({ id: entry.id, name: entry.name, p: { profile: entry.value } })) };
}

function initKillsDraft() {
  const draft = state.drafts.kills;
  if (draft._ready) return;
  const latest = state.snapshots.kills[0];
  const previous = latest ? normalizeKillData(latest.payload) : { server: 0, tiers: defaultTiers(), rows: [] };
  draft.server = previous.server;
  draft.tiers = previous.tiers;
  draft.rows = state.members.map(member => {
    const prev = previous.rows.find(row => row.id === member.id || row.name === member.name);
    return normalizeKillRow({ id: member.id, name: member.name, highlight: prev?.highlight, seconds: prev?.seconds, p: prev ? prev.p : { profile: number(member.profileKills) } });
  });
  draft._ready = true;
}

// 소계 = 프로필 + 서버, 지역평균 = 해적·고양이·늑대·음식 평균, 균격기준 = 소계 + 지역평균
function killCalc(row, server) {
  const region = KILL_CATS.reduce((sum, [key]) => sum + row.p[key], 0) / KILL_CATS.length;
  const sub = row.p.profile + server;
  const base = sub + region;
  return { sub, region, base, strike: base - server };
}

// 이전 기록(열람 중이면 바로 앞의 더 오래된 기록, 작성 중이면 가장 최근 저장 기록)과 닉네임이 같은 사람끼리 비교한다.
function killsPreviousData(selected) {
  const list = state.snapshots.kills;
  const index = selected ? list.findIndex(item => item.id === selected.id) : -1;
  const older = selected ? (index >= 0 ? list[index + 1] : null) : list[0];
  return older ? normalizeKillData(older.payload) : null;
}
function killPrevCompare(row, server, prevData) {
  const name = String(row.name || "").trim();
  const prevRow = prevData && name ? prevData.rows.find(item => String(item.name || "").trim() === name) : null;
  const cur = killCalc(row, server);
  if (!prevRow) return { prevSub: 0, prevRegion: 0, prevBase: 0, dSub: 0, dRegion: 0, dBase: 0 };
  const prev = killCalc(prevRow, prevData.server);
  return { prevSub: prev.sub, prevRegion: prev.region, prevBase: prev.base, dSub: cur.sub - prev.sub, dRegion: cur.region - prev.region, dBase: cur.base - prev.base };
}
let killsPrevCache = null;

function killRanks(rows, server) {
  const bases = rows.map(row => killCalc(row, server).base);
  return bases.map(value => 1 + bases.filter(other => other > value).length);
}

const markHtml = (score, need) => score >= need ? `<span class="mark-o">O</span>` : `<span class="mark-x">X</span>`;

function renderKills() {
  const selected = getSnapshot("kills", state.historySelection.kills);
  if (!selected) initKillsDraft();
  const data = selected ? normalizeKillData(selected.payload) : state.drafts.kills;
  const { server, tiers } = data;
  const rows = data.rows;
  rows.sort((a, b) => killCalc(b, server).base - killCalc(a, server).base);
  const date = selected?.date || state.drafts.kills._date || dateToday();
  const dis = selected ? "disabled" : "";
  const ranks = killRanks(rows, server);
  const prevData = killsPreviousData(selected);
  killsPrevCache = prevData;
  const killSort = (col, row) => { const c = killCalc(row, server), m = killPrevCompare(row, server, prevData); return { sub: c.sub, base: c.base, dSub: m.dSub, dBase: m.dBase, seconds: killRowSeconds(row), total: killTotalScore(row), net: killNetScore(row) }[col]; };
  const killView = tvEntries("kills", rows, row => row.name, true, killSort);
  const strikeView = tvEntries("strike", rows.map((row, index) => ({ row, index, strike: killCalc(row, server).strike })).sort((a, b) => b.strike - a.strike), x => x.row.name);
  const killInput = (value, attrs) => `<input type="number" step="any" value="${escapeHtml(value)}" ${attrs} ${dis}>`;
  pageContent.innerHTML = `
    <div class="toolbar"><div class="toolbar-left"><label class="field-label">기록 날짜<input class="date-input" type="date" data-field="record-date" value="${escapeHtml(date)}" ${dis}></label>${selected ? `<span class="chip">이전 기록 보기</span>` : ""}</div><div class="toolbar-right">${selected ? `<button class="button button-secondary" data-action="back-current" data-kind="kills">현재 입력으로 돌아가기</button><button class="button button-secondary" data-action="snapshot-current" data-kind="kills">새 기록 작성</button><button class="button button-primary" data-action="copy-history" data-kind="kills">이 기록 불러와 새로 작성</button>` : `<button class="button button-secondary" data-action="import-kill-profiles">↻ 격추 불러오기</button><button class="button button-secondary" data-action="save-draft">임시저장</button><button class="button button-primary" data-action="save-member-snapshot" data-kind="kills">날짜 기록 저장</button>`}</div></div>
    <div class="notice" style="margin-bottom:12px">소계 = 프로필 + 서버, 지역평균 = 해적·고양이·늑대·음식의 평균, 균격기준 = 소계 + 지역평균입니다. 순위는 균격기준 내림차순이며 정렬은 저장·새로고침·행 강조 시 갱신됩니다. 이전 기록 비교는 닉네임이 같은 사람끼리만 하며, 이전 기록이 없으면 0입니다.</div>
    <section class="panel" style="margin-bottom:14px"><div class="panel-header"><h2>서버 격추 (전 길드원 공통)</h2></div><div class="panel-body"><div class="server-kill-grid"><label class="field-label">서버${killInput(server, 'data-kill-server="1"')}</label></div></div></section>
    <section class="panel"><div class="panel-header"><h2>격추 기록 · ${escapeHtml(date)}</h2><span class="chip">${rows.length}명</span><span class="tv-box" data-tv-panel="kills"></span>${selected ? "" : `<button class="button button-secondary button-small" data-action="add-kill-member">＋ 길드원 추가</button>`}</div>
    <div class="table-wrap"><table class="record-table kills-table rank-table" data-tv="kills"><thead>
      <tr><th data-fixed="1">순위</th><th data-fixed="1">닉네임</th><th>프로필</th><th>서버</th>${tvSortTh("kills", "sub", "소계")}<th>해적</th><th>고양이</th><th>늑대</th><th>음식</th><th>지역평균</th>${tvSortTh("kills", "base", "균격기준")}${tvSortTh("kills", "seconds", "시간")}${tvSortTh("kills", "total", "균격 총점수")}${tvSortTh("kills", "net", "총점수")}<th>이전 소계</th>${tvSortTh("kills", "dSub", "소계 증감")}<th>이전 지역평균</th><th>지역평균 증감</th><th>이전 균격기준</th>${tvSortTh("kills", "dBase", "균격기준 증감")}${selected ? "" : `<th data-fixed="1">제외</th>`}<th data-fixed="1">순서</th></tr>
    </thead><tbody>${killView.rows.map(({ item: row, index, key, hidden }) => {
      const calc = killCalc(row, server);
      const cmp = killPrevCompare(row, server, prevData);
      return `<tr class="${row.highlight ? "row-highlight" : ""}${hidden ? " row-hidden" : ""}" data-kill-tr="${index}">
        <td>${selected ? `<span class="rank-no" data-ko="rank" data-i="${index}">${ranks[index]}</span>` : `<div class="rank-cell"><button class="mini-button ${row.highlight ? "active" : ""}" type="button" data-action="toggle-highlight" data-kind="kills" data-index="${index}" aria-label="행 강조" title="행 강조">●</button><span class="rank-no" data-ko="rank" data-i="${index}">${ranks[index]}</span></div>`}</td>
        <td class="name-cell">${selected ? escapeHtml(row.name) : `<input type="text" value="${escapeHtml(row.name)}" placeholder="닉네임" data-kill-name="${index}" aria-label="닉네임">`}</td>
        <td>${killInput(row.p.profile, `data-kill-row="${index}" data-kill-prop="profile"`)}</td>
        <td class="muted" data-ko="server" data-i="${index}">${fmt(server)}</td>
        <td class="score-cell" data-ko="sub" data-i="${index}">${fmt(calc.sub)}</td>
        ${KILL_CATS.map(([key]) => `<td>${killInput(row.p[key], `data-kill-row="${index}" data-kill-prop="${key}"`)}</td>`).join("")}
        <td data-ko="region" data-i="${index}">${fmt(calc.region)}</td>
        <td class="score-cell" data-ko="base" data-i="${index}"><strong>${fmt(calc.base)}</strong></td>
        <td>${killSecondsSelect(row, index, dis)}</td><td class="score-cell" data-ko="total" data-i="${index}">${fmt(killTotalScore(row))}</td><td class="score-cell" data-ko="net" data-i="${index}">${fmt(killNetScore(row))}</td>
        <td class="muted" data-ko="prevSub" data-i="${index}">${fmt(cmp.prevSub)}</td><td data-ko="dSub" data-i="${index}">${deltaHtml(cmp.dSub)}</td>
        <td class="muted" data-ko="prevRegion" data-i="${index}">${fmt(cmp.prevRegion)}</td><td data-ko="dRegion" data-i="${index}">${deltaHtml(cmp.dRegion)}</td>
        <td class="muted" data-ko="prevBase" data-i="${index}">${fmt(cmp.prevBase)}</td><td data-ko="dBase" data-i="${index}">${deltaHtml(cmp.dBase)}</td>${selected ? "" : `<td><button class="button button-danger button-small" data-action="remove-kill-member" data-index="${index}" aria-label="${escapeHtml(row.name)} 제외">×</button></td>`}<td>${tvControls("kills", { key, hidden })}</td></tr>`;
    }).join("")}</tbody></table></div></section>
    <section class="panel" style="margin-top:14px"><div class="panel-header"><h2>일격 분배표</h2><span class="tv-box" data-tv-panel="strike"></span><span class="muted">일격 점수 = 균격기준 − 서버 · 기준 숫자를 수정하면 O/X가 바뀝니다</span></div>
    <div class="table-wrap"><table class="record-table strike-table" data-tv="strike"><thead><tr><th data-fixed="1">닉네임</th><th>일격 점수</th>${tiers.map((tier, ti) => `<th>${tier.label} <input type="number" class="tier-input" step="any" value="${escapeHtml(tier.need)}" data-kill-tier="${ti}" aria-label="${tier.label} 기준" ${dis}></th>`).join("")}<th data-fixed="1">순서</th></tr></thead>
    <tbody>${strikeView.rows.map(({ item: { row, index, strike }, key, hidden }) => {
      return `<tr class="${row.highlight ? "row-highlight" : ""}${hidden ? " row-hidden" : ""}"><td class="name-cell" data-kill-name-cell="${index}">${escapeHtml(row.name)}</td><td class="score-cell" data-ko="strike" data-i="${index}">${fmt(strike)}</td>${tiers.map((tier, ti) => `<td class="mark-cell" data-ko="tier${ti}" data-i="${index}">${markHtml(strike, tier.need)}</td>`).join("")}<td>${tvControls("strike", { key, hidden })}</td></tr>`;
    }).join("")}</tbody></table></div></section>
    ${recordHistory("kills")}`;
}

function updateKillsOutputs() {
  const { rows, server, tiers } = state.drafts.kills;
  const ranks = killRanks(rows, server);
  const set = (key, index, html) => { const el = pageContent.querySelector(`[data-ko="${key}"][data-i="${index}"]`); if (el) el.innerHTML = html; };
  rows.forEach((row, index) => {
    const calc = killCalc(row, server);
    set("rank", index, ranks[index]);
    set("server", index, fmt(server));
    set("sub", index, fmt(calc.sub));
    set("region", index, fmt(calc.region));
    set("base", index, `<strong>${fmt(calc.base)}</strong>`);
    const cmp = killPrevCompare(row, server, killsPrevCache);
    set("prevSub", index, fmt(cmp.prevSub)); set("dSub", index, deltaHtml(cmp.dSub));
    set("prevRegion", index, fmt(cmp.prevRegion)); set("dRegion", index, deltaHtml(cmp.dRegion));
    set("prevBase", index, fmt(cmp.prevBase)); set("dBase", index, deltaHtml(cmp.dBase));
    set("total", index, fmt(killTotalScore(row)));
    set("net", index, fmt(killNetScore(row)));
    set("strike", index, fmt(calc.strike));
    tiers.forEach((tier, ti) => set(`tier${ti}`, index, markHtml(calc.strike, tier.need)));
  });
}

/* ---------- 타길드 격전지 기록 ---------- */
const rivalFolded = (guild, gi, scope) => Boolean(state.rivalFolded[`${scope}:${guild.id || `i${gi}`}`]);
const rivalFoldButton = (guild, gi, scope) => `<button type="button" class="fold-button" data-action="toggle-rival-fold" data-scope="${scope}" data-key="${guild.id || `i${gi}`}" aria-expanded="${!rivalFolded(guild, gi, scope)}" title="접기/펼치기">${rivalFolded(guild, gi, scope) ? "▸" : "▾"}</button>`;
// 지금 화면의 타길드 기록 데이터: 이전 기록을 열람 중이면 그 기록(payload), 아니면 작성 중인 입력.
const rivalData = () => getSnapshot("rivals", state.historySelection.rivals)?.payload || state.rivalDraft;
const newRivalMember = () => ({ id: makeId(), name: "", scores: {} });
const newRivalGuild = () => ({ id: makeId(), name: "", estimateApplied: false, members: [newRivalMember()] });
const rivalScore = (member, boss) => number(member.scores?.[boss]);
const rivalGuildBoss = (guild, boss) => guild.members.reduce((sum, member) => sum + rivalScore(member, boss), 0);
// 길드마다 보스 수가 다를 수 있다(기본 10, 최대 20). 계산은 B1~B20 전체를 훑고, 표시는 길드별 보스 수(guild.bossCount)만큼 보여준다.
const RIVAL_ALL_BOSSES = bossRange(MAX_BOSSES);
const rivalBossesOf = guild => bossRange(guild?.bossCount);
const rivalAllBossesOf = data => bossRange(Math.max(MIN_BOSSES, ...(data.guilds || []).map(guild => clampBossCount(guild.bossCount))));
const rivalMemberTotal = member => RIVAL_ALL_BOSSES.reduce((sum, boss) => sum + rivalScore(member, boss), 0);
const rivalGuildTotal = guild => RIVAL_ALL_BOSSES.reduce((sum, boss) => sum + rivalGuildBoss(guild, boss), 0);

// 은격: 길드마다 같은 B1이라도 다른 보스를 친다. 보스 지역·레벨을 길드별(guild.bossRegions / guild.bossLevels)로 따로 기록한다.
// 보스 이름은 입력받지 않고 지역과 레벨만 기록한다.
// 예전 기록에 입력돼 있던 보스 이름(name)이 있으면 지역·레벨 대신 이름만 보여준다(새로 입력받지는 않는다).
const rivalBossInfo = (region, level, name) => String(name || "").trim() || [region, number(level) > 0 ? `Lv.${number(level)}` : ""].filter(Boolean).join(" ");
const rivalRegionSelect = (attr, value, label) => `<select class="boss-region-select" ${attr} aria-label="${escapeHtml(label)} 지역"><option value="">지역</option>${RIVAL_REGIONS.map(r => `<option ${value === r ? "selected" : ""}>${r}</option>`).join("")}</select>`;
const rivalLevelInput = (attr, value, label) => `<input type="number" min="1" step="1" class="boss-name-input" value="${number(value) > 0 ? number(value) : ""}" placeholder="레벨" ${attr} aria-label="${escapeHtml(label)} 레벨">`;
const rivalGuildOf = (member, data) => (data.guilds || []).find(guild => guild.members.includes(member));
const rivalRegionsFor = (member, data) => (data.silver ? rivalGuildOf(member, data)?.bossRegions : data.bossRegions) || {};

// ── 격추점 예상 ──
// 보스 점수 = 추가점수(0~7000, 500 단위) + 웨이브 수 × 1웨이브 점수, 1웨이브 점수 = (100 + 격추점) × 10, 격추점 = 프로필 + 지역 + 6 (20~420 → 1,200~5,200).
// 같은 지역 보스의 점수들이 모두 맞아떨어지는 (100+격추점) 값을 역으로 찾는다. 격추점은 20~420 범위.
// 예상 총점 = 1웨이브 점수 × 1.09 × 초 (기본 1200초, 길드원별로 수정 가능).
const RIVAL_REGIONS = ["늑대", "고양이", "해적", "음식", "중앙"]; // 중앙은 지역 격추 0으로 계산 (격추점 = 프로필 + 0 + 6)
const RIVAL_EXTRA_STEPS = Array.from({ length: 15 }, (_, i) => i * 500);
const RIVAL_MAX_WAVES = 1500;
const estimateMemo = new Map();
function parseRivalExtras(text) {
  const out = {};
  String(text || "").split(/[,\s]+/).forEach(part => { const m = part.match(/^(\d+)\s*[:=]\s*(\d+)$/); if (m) out[m[1]] = Number(m[2]); });
  return out;
}
function waveMatch(score, extra, per) {
  for (const e of extra === null ? RIVAL_EXTRA_STEPS : [extra]) {
    const d = score - e;
    if (d < 0) continue;
    if (d === 0) return { extra: e, waves: 0 };
    if (d % per === 0 && d / per <= RIVAL_MAX_WAVES) return { extra: e, waves: d / per };
  }
  return null;
}
// 1웨이브 점수가 정해졌을 때 점수별로 가능한 추가점수 목록
function rivalExtraOptions(score, extra, wave) {
  return (extra === null ? RIVAL_EXTRA_STEPS : [extra]).filter(e => { const d = score - e; return d === 0 || (d > 0 && d % wave === 0 && d / wave <= RIVAL_MAX_WAVES); });
}
function rivalWaveCandidates(entries) {
  const key = JSON.stringify(entries.map(e => [e.score, e.extra]));
  if (estimateMemo.has(key)) return estimateMemo.get(key);
  const found = [];
  for (let wave = 1200; wave <= 5200; wave++) if (entries.every(e => waveMatch(e.score, e.extra, wave))) found.push(wave);
  if (estimateMemo.size > 500) estimateMemo.clear();
  estimateMemo.set(key, found);
  return found;
}
const killPoint = wave => String(Math.round((wave / 10 - 100) * 10) / 10);
const RIVAL_SECONDS = [1200, 1220, 1260, 1320];
const rivalSeconds = member => (RIVAL_SECONDS.includes(number(member.seconds)) ? number(member.seconds) : 1200);
const rivalTotalScore = (wave, member) => Math.round(wave * 1.09 * rivalSeconds(member));
// 지역별 예상: 후보(found) 중 선택한 값(chosen)이 있으면 그것을, 후보가 하나뿐이면 그것을 쓴다.
// 직접 입력한 추가점수만 (자동으로 채운 값은 제외)
function rivalManualExtras(member) {
  const auto = member.autoExtras || {};
  // 숫자 하나만 적으면 모든 보스에 같은 추가점수. 자동 입력된 값이 모두 같아서 하나로 줄인 경우는 자동 값 그대로 둔다.
  const bare = String(member.extraText || "").trim().match(/^\d+$/);
  if (bare) {
    const value = Number(bare[0]), keys = Object.keys(auto);
    if (keys.length && keys.every(boss => auto[boss] === value)) return {};
    return Object.fromEntries(RIVAL_ALL_BOSSES.map(boss => [boss, value]));
  }
  const all = parseRivalExtras(member.extraText);
  return Object.fromEntries(Object.entries(all).filter(([boss, value]) => auto[boss] !== value));
}
// 역산으로 하나로 정해지는 추가점수를 '추가점수 지정' 칸에 자동 입력한다. 직접 입력한 값은 그대로 두고 격추점 계산에 쓴다.
function syncRivalAutoExtras(member, data) {
  const manual = rivalManualExtras(member), auto = {};
  RIVAL_REGIONS.forEach(region => {
    const cell = rivalEstimateCell(member, region, data, manual);
    (cell.options || []).forEach(e => { if (e.extra === null && e.options.length === 1) auto[e.boss] = e.options[0]; });
  });
  member.autoExtras = auto;
  if (/^\d+$/.test(String(member.extraText || "").trim()) && Object.keys(manual).length) return; // 직접 입력한 공통 추가점수는 그대로 둔다
  const merged = { ...auto, ...manual };
  const keys = Object.keys(merged).sort((a, b) => a - b);
  const sameAuto = !Object.keys(manual).length && keys.length > 1 && keys.every(boss => merged[boss] === merged[keys[0]]);
  member.extraText = sameAuto ? String(merged[keys[0]]) : keys.map(boss => `${boss}:${merged[boss]}`).join(", ");
}
function syncAllRivalAutoExtras(data) {
  (data.guilds || []).forEach(guild => guild.members.forEach(member => syncRivalAutoExtras(member, data)));
}
function rivalEstimateCell(member, region, data, manualExtras = rivalManualExtras(member)) {
  const regions = rivalRegionsFor(member, data);
  const extras = manualExtras;
  let entries = RIVAL_ALL_BOSSES.filter(boss => regions[boss] === region && rivalScore(member, boss) > 0)
    .map(boss => ({ boss, score: rivalScore(member, boss), extra: extras[boss] ?? null }));
  if (!entries.length) return { text: "-", title: "해당 지역 보스 점수가 없습니다", found: [] };
  let found = rivalWaveCandidates(entries);
  // 불일치·추정 불가이고 같은 지역 보스가 여러 개면, 가장 높은 점수부터 하나씩 빼고 나머지로 다시 역산한다
  const dropped = [];
  if (!found.length || found.length > 6) {
    let rest = entries, ok = false;
    while (rest.length > 1) {
      const top = rest.reduce((a, b) => (b.score > a.score ? b : a));
      rest = rest.filter(e => e !== top);
      const retry = rivalWaveCandidates(rest);
      dropped.push(top.boss);
      if (retry.length && retry.length <= 6) { entries = rest; found = retry; ok = true; break; }
    }
    if (!ok) dropped.length = 0;
  }
  if (!found.length) return { text: "불일치", title: "점수가 계산식과 맞지 않습니다. 점수나 추가점수를 확인해 주세요", found };
  if (found.length > 6) return { text: "추정 불가", title: `점수가 부족해 후보가 ${found.length}개입니다. 같은 지역 보스 점수를 더 입력하거나 추가점수를 지정해 주세요`, found: [] };
  const note = dropped.length ? `최고 점수 ${dropped.map(boss => `B${boss}`).join(", ")} 제외하고 역산\n` : "";
  const picked = Number(member.picks?.[region]);
  const chosen = found.includes(picked) ? picked : (found.length === 1 ? found[0] : null);
  const options = chosen ? entries.map(e => ({ ...e, options: rivalExtraOptions(e.score, e.extra, chosen) })) : [];
  // 추가점수가 하나로 정해지는 보스는 예측값으로 보여준다 (직접 지정한 값은 그대로 사용)
  const detail = options.map(e => e.options.length === 1 ? `B${e.boss}: 추가 ${formatNumber(e.options[0])} + ${(e.score - e.options[0]) / chosen}웨이브` : `B${e.boss}: 추가점수 후보 ${e.options.map(formatNumber).join(" / ")}`).join("\n");
  return {
    found, chosen, text: chosen ? `격추점 ${killPoint(chosen)}` : `후보 ${found.length}개 · 선택 필요`,
    options,
    total: chosen ? `${formatNumber(rivalSeconds(member))}초 ${formatNumber(rivalTotalScore(chosen, member))}` : "",
    title: chosen ? `${note}1웨이브 ${formatNumber(chosen)}점 = (100 + 격추점) × 10\n${detail}` : `${note}후보 중 하나를 선택해 주세요`
  };
}
// 길드원의 지역별 선택된 격추점·예상 총점 (요약표용)
function rivalMemberEstimates(member, data) {
  return RIVAL_REGIONS.map(region => ({ region, cell: rivalEstimateCell(member, region, data) })).filter(item => item.cell.chosen);
}
// 요약표에 보여줄 격추점 하나: 지역별 예상값 중 고른 것 또는 직접 입력한 값
function rivalSummaryOptions(member, data) {
  const options = rivalMemberEstimates(member, data).map(({ region, cell }) => ({ key: region, label: `${region} ${killPoint(cell.chosen)}`, wave: cell.chosen }));
  const manual = Number(member.manualKill);
  if (member.manualKill !== "" && member.manualKill != null && Number.isFinite(manual) && manual > 0) options.push({ key: "manual", label: `직접 ${manual}`, wave: Math.round((100 + manual) * 100) / 10 });
  return options;
}
function rivalSummaryPick(member, data) {
  const options = rivalSummaryOptions(member, data);
  if (!options.length) return null;
  const pick = options.find(option => option.key === member.summaryPick) || options[0];
  return { ...pick, kill: pick.key === "manual" ? String(Number(member.manualKill)) : killPoint(pick.wave), total: rivalTotalScore(pick.wave, member) };
}
// 요약표의 격추점·예상 총점은 길드별 '적용하기'를 눌렀을 때만 보인다(적용 시점의 값을 길드원(member.applied)에 저장).
// 이 기능 이전에 저장된 옛 기록(적용 정보 없음)도 적용하기 전까지는 표시하지 않는다.
const rivalShownPick = (member, data) => {
  const guild = rivalGuildOf(member, data);
  return guild?.estimateApplied ? (member.applied || null) : null;
};
function applyRivalEstimate(guild, data) {
  guild.members.forEach(member => { const pick = rivalSummaryPick(member, data); member.applied = pick ? { kill: pick.kill, total: pick.total } : null; });
  guild.estimateApplied = true;
}
function clearRivalEstimate(guild) {
  guild.members.forEach(member => { delete member.applied; });
  guild.estimateApplied = false;
}
const rivalKillText = (member, data) => rivalShownPick(member, data)?.kill || "";
const rivalTotalValue = (member, data) => rivalShownPick(member, data)?.total || 0;
const rivalTotalText = (member, data) => { const total = rivalTotalValue(member, data); return total ? formatNumber(total) : ""; };
const rivalGuildTotalText = (guild, data) => { const total = guild.members.reduce((sum, member) => sum + rivalTotalValue(member, data), 0); return total ? formatNumber(total) : "-"; };
const rivalPickSelect = (member, data, gi, mi, disabled) => {
  const options = rivalSummaryOptions(member, data), current = rivalSummaryPick(member, data)?.key;
  return options.length ? `<select class="pick-select" data-rival-guild="${gi}" data-rival-member="${mi}" data-rival-summary="1" ${disabled ? "disabled" : ""} aria-label="요약표에 표시할 격추점">${options.map(option => `<option value="${option.key}" ${option.key === current ? "selected" : ""}>${escapeHtml(option.label)}</option>`).join("")}</select>` : "-";
};
const rivalNameHtml = (member, data) => { const kill = rivalKillText(member, data); return `↳ ${escapeHtml(member.name || "(닉네임 없음)")}${kill ? `<small class="est-total">${escapeHtml(kill)}</small>` : ""}`; };
function rivalEstimateHtml(cell, gi, mi, ri, disabled) {
  const select = cell.found?.length > 1
    ? `<select class="pick-select" data-rival-guild="${gi}" data-rival-member="${mi}" data-rival-pick="${ri}" ${disabled ? "disabled" : ""} aria-label="격추점 후보 선택"><option value="">후보 선택</option>${cell.found.map(wave => `<option value="${wave}" ${wave === cell.chosen ? "selected" : ""}>${killPoint(wave)}</option>`).join("")}</select>`
    : "";
  return `${escapeHtml(cell.text)}${cell.total ? `<small class="est-total">${escapeHtml(cell.total)}</small>` : ""}${select}`;
}
function rivalEstimatePanel(guilds, data, selected) {
  const regions = data.bossRegions || {};
  const dis = selected ? "disabled" : "";
  return `<section class="panel" style="margin-bottom:14px"><div class="panel-header"><h2 class="nowrap-title" style="display:flex;align-items:center;gap:6px">${rivalFoldButton({ id: "estimate" }, 0, "e")}격추점 예상</h2></div>
    ${rivalFolded({ id: "estimate" }, 0, "e") ? "" : `<div class="panel-body"><p class="muted" style="margin:0 0 4px">${data.silver ? "은격: 길드마다 보스가 달라서 보스 지역·레벨은 각 길드 입력표 머리글에서 길드별로 지정합니다." : "보스 지역·레벨은 보스별 길드 점수 요약표 머리글에서 지정합니다."}</p></div>
    ${guilds.map((guild, gi) => `<div class="table-wrap"><table class="record-table"><thead><tr><th>${rivalFoldButton(guild, gi, "e")}${escapeHtml(guild.name || `길드 ${gi + 1}`)}${` <button class="button button-primary button-small" type="button" data-action="apply-rival-estimate" data-guild="${gi}" title="이 길드의 현재 설정(요약표 표시 선택값)을 보스별 길드 점수 요약표 닉네임 아래에 표시합니다${selected ? " (이전 기록에 저장됩니다)" : ""}">적용하기</button>${guild.estimateApplied ? ` <button class="button button-secondary button-small" type="button" data-action="clear-rival-estimate" data-guild="${gi}" title="요약표에서 이 길드의 격추점 표시를 지웁니다">해제</button><span class="chip">적용됨</span>` : ""}`}</th>${RIVAL_REGIONS.map(r => `<th>${r}</th>`).join("")}<th>초</th><th>추가점수 지정</th><th>격추점 직접 입력</th><th>요약표 표시</th></tr></thead><tbody>
      ${rivalFolded(guild, gi, "e") ? "" : guild.members.map((member, mi) => `<tr><td class="name-cell">${escapeHtml(member.name || "(닉네임 없음)")}</td>${RIVAL_REGIONS.map((r, ri) => { const cell = rivalEstimateCell(member, r, data); return `<td class="score-cell" data-ro="est:${gi}:${mi}:${ri}" title="${escapeHtml(cell.title)}">${rivalEstimateHtml(cell, gi, mi, ri, false)}</td>`; }).join("")}<td><select class="sec-input" data-rival-guild="${gi}" data-rival-member="${mi}" data-rival-seconds="1" aria-label="초">${RIVAL_SECONDS.map(sec => `<option value="${sec}" ${rivalSeconds(member) === sec ? "selected" : ""}>${sec}</option>`).join("")}</select></td><td><input type="text" class="extra-input" value="${escapeHtml(member.extraText || "")}" placeholder="예: 2:5500, 3:0" data-rival-guild="${gi}" data-rival-member="${mi}" data-rival-extra="1" aria-label="추가점수 지정"></td><td><input type="number" class="sec-input" min="0" step="0.1" value="${escapeHtml(member.manualKill ?? "")}" placeholder="예: 119.7" data-rival-guild="${gi}" data-rival-member="${mi}" data-rival-manualkill="1" aria-label="격추점 직접 입력"></td><td class="pick-cell" data-ro="sp:${gi}:${mi}">${rivalPickSelect(member, data, gi, mi, false)}</td></tr>`).join("")}
      </tbody></table></div>`).join("")}
    <p class="muted" style="margin:8px 14px 12px">추가점수가 하나로 정해지면 이 칸에 자동으로 입력됩니다. 모두 같으면 숫자 하나만 입력됩니다. 직접 "보스번호:점수"(쉼표로 구분, 숫자 하나면 모든 보스 공통)로 고치면 그 값으로 격추점을 다시 계산합니다. 지정하지 않은 보스는 0~7000(500 단위) 중에서 찾습니다. 길드원마다 "요약표 표시"에서 격추점 하나(직접 입력한 격추점도 가능)를 고른 뒤 길드의 "적용하기"를 누르면 그 값이 보스별 길드 점수 요약표의 닉네임 아래와 예상총점에 표시됩니다. 적용하지 않은 길드는 요약표에 표시되지 않고, 설정을 바꾼 뒤에는 다시 적용해야 반영됩니다.</p>`}</section>`;
}

function ensureRivalDraft() {
  if (!state.rivalDraft) state.rivalDraft = { date: dateToday(), title: "", guilds: [newRivalGuild()] };
}

const rivalSwapButton = (gi, boss, count = MIN_BOSSES) => boss >= count ? "" : `<button class="boss-swap icon-sort" type="button" data-action="swap-rival-boss" data-guild="${gi}" data-boss="${boss}" title="이 길드의 B${boss}와 B${boss + 1} 순서 바꾸기" aria-label="${gi + 1}번째 길드 B${boss}와 B${boss + 1} 순서 바꾸기">⇄</button>`;
// 요약표 '합계' 머리글 정렬: 길드 줄의 표시 순서만 바꾸고 실제 길드 순서(데이터)는 그대로 둔다.
function rivalSumOrder(guilds) {
  const order = guilds.map((_, index) => index), sort = state.rivalSumSort;
  if (!sort) return order;
  const sign = sort === "asc" ? 1 : -1;
  return order.sort((a, b) => sign * (rivalGuildTotal(guilds[a]) - rivalGuildTotal(guilds[b])) || a - b);
}
// 요약표 길드 줄의 합계·보스 칸 옆 ⇅ 버튼: 그 길드의 길드원을 해당 점수 순으로 정렬한다(내림차순 → 오름차순 → 해제, 표시 순서만 바뀜).
const rivalMemberSortValue = (col, member) => col === "name" ? (String(member.name || "").trim() || "\uffff") : col === "total" ? rivalMemberTotal(member) : rivalScore(member, Number(String(col).slice(1)));
// 요약표 길드 줄은 아이콘 없이 칸(합계·B# 점수·길드 이름)을 누르면 그 길드 길드원이 정렬된다. 정렬 중인 칸에만 ▼/▲ 표시가 붙는다.
const rivalSortAttrs = (gi, col, label) => `class="sortable-cell ${col === "name" ? "name-cell" : "score-cell"}" data-action="tv-sort" data-table="rival:${gi}" data-col="${col}" title="누르면 ${label} 순으로 이 길드 길드원 정렬 (${col === "name" ? "가나다 → 역순" : "내림차순 → 오름차순"} → 해제, 표시 순서만 바뀜)"`;
const rivalSortMark = (gi, col) => { const sort = tvCfg(`rival:${gi}`).sort; return sort && sort.col === col ? ` <span class="sort-mark">${col === "name" ? (sort.dir > 0 ? "▲" : "▼") : (sort.dir < 0 ? "▼" : "▲")}</span>` : ""; };
function rivalSilverHead(guild, gi, selected) {
  return rivalBossesOf(guild).map(boss => {
    const region = guild.bossRegions?.[boss] || "", level = guild.bossLevels?.[boss] || "";
    if (selected) return `<th data-col="B${boss}">B${boss}<small class="boss-name">${escapeHtml(rivalBossInfo(region, level, guild.bossNames?.[boss]))}</small></th>`;
    const label = `${guild.name || `길드 ${gi + 1}`} B${boss}`;
    return `<th data-col="B${boss}">B${boss}${rivalSwapButton(gi, boss, clampBossCount(guild.bossCount))}${guild.bossNames?.[boss] ? `<small class="boss-name">${escapeHtml(guild.bossNames[boss])}</small>` : ""}${rivalRegionSelect(`data-silver-region="${gi}:${boss}"`, region, label)}${rivalLevelInput(`data-silver-level="${gi}:${boss}"`, level, label)}</th>`;
  }).join("");
}

// 길드별 보스 순서 변경: 해당 길드의 B(n)과 B(n+1)을 통째로 맞바꾼다(길드원 점수·추가점수, 은격이면 보스 지역·레벨·이름도).
function swapRivalBosses(guild, boss) {
  const a = String(boss), b = String(boss + 1);
  const swapKeys = obj => { if (!obj) return obj; const hasA = a in obj, hasB = b in obj, va = obj[a], vb = obj[b]; delete obj[a]; delete obj[b]; if (hasB) obj[a] = vb; if (hasA) obj[b] = va; return obj; };
  ["bossRegions", "bossLevels", "bossNames"].forEach(key => swapKeys(guild[key]));
  guild.members.forEach(member => {
    swapKeys(member.scores);
    swapKeys(member.autoExtras);
    const text = String(member.extraText || "").trim();
    if (text && !/^\d+$/.test(text)) {
      const extras = swapKeys(parseRivalExtras(text));
      member.extraText = Object.keys(extras).sort((x, y) => x - y).map(key => `${key}:${extras[key]}`).join(", ");
    }
  });
}

function refreshRivalBossInfo(boss) {
  const text = rivalBossInfo(state.rivalDraft.bossRegions?.[boss], state.rivalDraft.bossLevels?.[boss], state.rivalDraft.bossNames?.[boss]);
  pageContent.querySelectorAll(`[data-boss-info="${boss}"]`).forEach(el => { el.textContent = text; });
}

function renderRivals() {
  ensureRivalDraft();
  const selected = getSnapshot("rivals", state.historySelection.rivals);
  const data = selected ? selected.payload : state.rivalDraft;
  syncAllRivalAutoExtras(data);
  const guilds = data.guilds || [];
  const dis = selected ? "disabled" : "";
  const bossInfoOf = boss => escapeHtml(rivalBossInfo(data.bossRegions?.[boss], data.bossLevels?.[boss], data.bossNames?.[boss]));
  const sumViews = guilds.map((guild, gi) => tvEntries(`rival:${gi}`, guild.members, member => member.name, true, rivalMemberSortValue));
  const allBosses = rivalAllBossesOf(data);
  const bossHead = allBosses.map(boss => `<th>B${boss}<small class="boss-name" data-boss-info="${boss}">${bossInfoOf(boss)}</small></th>`).join("");
  const silver = Boolean(data.silver);
  const bossHeadEdit = allBosses.map(boss => silver ? `<th data-col="B${boss}">B${boss}</th>` : selected
    ? `<th data-col="B${boss}">B${boss}<small class="boss-name">${bossInfoOf(boss)}</small></th>`
    : `<th data-col="B${boss}">B${boss}${data.bossNames?.[boss] ? `<small class="boss-name">${escapeHtml(data.bossNames[boss])}</small>` : ""}${rivalRegionSelect(`data-rival-region="${boss}"`, data.bossRegions?.[boss], `B${boss}`)}${rivalLevelInput(`data-rival-level="${boss}"`, data.bossLevels?.[boss], `B${boss}`)}</th>`).join("");
  pageContent.innerHTML = `
    <div class="toolbar"><div class="toolbar-left"><label class="field-label">${data.silver ? "은격" : "균격"} 날짜<input class="date-input" type="date" data-rival-field="date" value="${escapeHtml(data.date || dateToday())}" ${dis}></label><label class="field-label" style="min-width:190px">제목<input type="text" data-rival-field="title" value="${escapeHtml(data.title || "")}" placeholder="예: 12월 5일 ${data.silver ? "은격" : "균격"}" ${dis}></label><label class="center-check" title="은격은 길드마다 같은 B번호라도 서로 다른 보스를 칩니다"><input type="checkbox" data-action="toggle-silver" ${data.silver ? "checked" : ""} ${dis}><span class="center-track" aria-hidden="true"></span><span class="center-text">은격 (길드별 다른 보스)</span></label></div><div class="toolbar-right">${selected ? `<button class="button button-secondary" data-action="back-current" data-kind="rivals">현재 입력으로 돌아가기</button><button class="button button-secondary" data-action="snapshot-current" data-kind="rivals">새 기록 작성</button><button class="button button-primary" data-action="copy-history" data-kind="rivals">이 기록 불러와 새로 작성</button>` : `<button class="button button-secondary" data-action="add-rival-guild">＋ 길드 추가</button><button class="button button-secondary" data-action="save-draft">임시저장</button><button class="button button-primary" data-action="save-rivals">기록 저장</button>`}</div></div>
    ${selected ? `<div class="notice" style="margin-bottom:12px">이전 기록 열람 중 · ${escapeHtml(selected.title)}</div>` : ""}
    ${selected ? "" : rivalOcrPanel(guilds)}
    <section class="panel" style="margin-bottom:14px"><div class="panel-header"><h2 class="nowrap-title">보스별 길드 점수 요약</h2><span class="tv-box" data-tv-panel="rival-sum"></span><span class="chip">${guilds.length}개 길드</span>${guilds.map((guild, gi) => `<span class="chip">${escapeHtml(guild.name || `길드 ${gi + 1}`)} ${guild.members.length}명</span>`).join("")}</div>
      <div class="table-wrap"><table class="record-table" data-tv="rival-sum"><thead><tr><th data-fixed="1">길드</th><th><button type="button" class="sort-button ${state.rivalSumSort ? "active" : ""}" data-action="sort-rival-sum" title="클릭: 내림차순 → 오름차순 → 해제 (표시 순서만 바뀝니다)">합계${state.rivalSumSort === "desc" ? " ▼" : state.rivalSumSort === "asc" ? " ▲" : ""}</button></th><th>예상총점</th>${bossHeadEdit}<th data-fixed="1">순서</th></tr></thead><tbody>
      ${rivalSumOrder(guilds).map(gi => [guilds[gi], gi]).map(([guild, gi]) => `<tr class="rival-guild-row"><td ${rivalSortAttrs(gi, "name", "닉네임")}>${rivalFoldButton(guild, gi, "s")}${escapeHtml(guild.name || `길드 ${gi + 1}`)}${rivalSortMark(gi, "name")}</td><td ${rivalSortAttrs(gi, "total", "합계")}><span data-ro="gt:${gi}"><strong>${formatNumber(rivalGuildTotal(guild))}</strong></span>${rivalSortMark(gi, "total")}</td><td class="est-cell" data-ro="gx:${gi}"><strong>${escapeHtml(rivalGuildTotalText(guild, data))}</strong></td>${allBosses.map(boss => `<td ${rivalSortAttrs(gi, `b${boss}`, `B${boss}`)}>${silver ? `<span data-ro="gb:${gi}:${boss}">${formatNumber(rivalGuildBoss(guild, boss))}</span>${rivalSortMark(gi, `b${boss}`)}<small class="boss-name" data-silver-info="${gi}:${boss}">${escapeHtml(rivalBossInfo(guild.bossRegions?.[boss], guild.bossLevels?.[boss], guild.bossNames?.[boss]))}</small>` : `<span data-ro="gb:${gi}:${boss}">${formatNumber(rivalGuildBoss(guild, boss))}</span>${rivalSortMark(gi, `b${boss}`)}`}</td>`).join("")}<td>${selected ? "" : `<div class="rank-cell"><button class="mini-button" type="button" data-action="move-rival-guild" data-guild="${gi}" data-dir="-1" aria-label="길드 위로" title="길드 순서 올리기" ${gi === 0 || state.rivalSumSort ? "disabled" : ""}>▲</button><button class="mini-button" type="button" data-action="move-rival-guild" data-guild="${gi}" data-dir="1" aria-label="길드 아래로" title="길드 순서 내리기" ${gi === guilds.length - 1 || state.rivalSumSort ? "disabled" : ""}>▼</button></div>`}</td></tr>${rivalFolded(guild, gi, "s") ? "" : sumViews[gi].rows.map(({ item: member, index: mi, key, hidden }) => `<tr class="rival-member-row${hidden ? " row-hidden" : ""}"><td class="name-cell" data-ro="mn:${gi}:${mi}">${rivalNameHtml(member, data)}</td><td class="score-cell" data-ro="mt:${gi}:${mi}">${formatNumber(rivalMemberTotal(member))}</td><td class="est-cell" data-ro="mx:${gi}:${mi}">${escapeHtml(rivalTotalText(member, data)) || "-"}</td>${allBosses.map(boss => `<td data-ro="ms:${gi}:${mi}:${boss}">${rivalScore(member, boss) ? formatNumber(rivalScore(member, boss)) : "-"}</td>`).join("")}<td>${tvControls(`rival:${gi}`, { key, hidden })}</td></tr>`).join("")}`).join("")}
      </tbody></table></div></section>
    ${guilds.map((guild, gi) => `<section class="panel" style="margin-bottom:14px"><div class="panel-header"><h2 style="display:flex;align-items:center;gap:6px">${rivalFoldButton(guild, gi, "i")}<input type="text" class="guild-name-input" value="${escapeHtml(guild.name)}" placeholder="길드명" data-rival-guild="${gi}" data-rival-prop="name" aria-label="길드명" ${dis}></h2><span class="chip">${guild.members.length}명</span>${rivalFolded(guild, gi, "i") ? `<span class="chip">합계 ${formatNumber(rivalGuildTotal(guild))}</span>` : ""}${selected ? "" : `<div class="toolbar-right"><button class="button button-secondary button-small" data-action="add-rival-member" data-guild="${gi}">＋ 닉네임 추가</button><button class="button button-secondary button-small" data-action="add-rival-boss" data-guild="${gi}" title="이 길드에 보스 추가 (최대 ${MAX_BOSSES}개)" ${clampBossCount(guild.bossCount) >= MAX_BOSSES ? "disabled" : ""}>＋ 보스 추가</button>${clampBossCount(guild.bossCount) > MIN_BOSSES ? `<button class="button button-secondary button-small" data-action="remove-rival-boss" data-guild="${gi}" title="이 길드의 마지막 보스 삭제 — 점수가 없을 때만">－ B${clampBossCount(guild.bossCount)} 삭제</button>` : ""}<button class="button button-danger button-small" data-action="remove-rival-guild" data-guild="${gi}">길드 삭제</button></div>`}</div>
      ${rivalFolded(guild, gi, "i") ? "" : `<div class="table-wrap"><table class="record-table"><thead><tr><th>닉네임${selected ? "" : ` <button type="button" class="mini-button icon-sort" data-action="sort-rival-members" data-guild="${gi}" title="닉네임 가나다순 정렬 (다시 누르면 반대로)" aria-label="${escapeHtml(guild.name || `길드 ${gi + 1}`)} 닉네임순 정렬">⇅</button>`}</th><th>합계</th>${silver ? rivalSilverHead(guild, gi, selected) : (selected ? bossHead : rivalBossesOf(guild).map(boss => `<th>B${boss}${rivalSwapButton(gi, boss, clampBossCount(guild.bossCount))}<small class="boss-name" data-boss-info="${boss}">${bossInfoOf(boss)}</small></th>`).join(""))}${selected ? "" : "<th>제외</th>"}</tr></thead><tbody>
      ${guild.members.map((member, mi) => `<tr><td><input type="text" value="${escapeHtml(member.name)}" placeholder="닉네임" data-rival-guild="${gi}" data-rival-member="${mi}" data-rival-prop="name" ${dis}></td><td class="score-cell" data-ro="mt:${gi}:${mi}">${formatNumber(rivalMemberTotal(member))}</td>${rivalBossesOf(guild).map(boss => `<td><input type="number" min="0" step="any" value="${rivalScore(member, boss) || ""}" data-rival-guild="${gi}" data-rival-member="${mi}" data-rival-boss="${boss}" aria-label="${escapeHtml(member.name)} B${boss} 점수" ${dis}></td>`).join("")}${selected ? "" : `<td><button class="button button-danger button-small" data-action="remove-rival-member" data-guild="${gi}" data-member="${mi}" aria-label="길드원 제외">×</button></td>`}</tr>`).join("")}
      <tr class="summary-total"><th>길드 합계</th><td class="score-cell" data-ro="gt:${gi}">${formatNumber(rivalGuildTotal(guild))}</td>${rivalBossesOf(guild).map(boss => `<td class="score-cell" data-ro="gb:${gi}:${boss}">${formatNumber(rivalGuildBoss(guild, boss))}</td>`).join("")}${selected ? "" : "<td></td>"}</tr>
      </tbody></table></div>`}</section>`).join("")}
    ${rivalEstimatePanel(guilds, data, selected)}
    ${recordHistory("rivals")}`;
}

// ── 순위 이미지(OCR)로 타길드 보스 점수 자동 등록 ──
// 게임의 "길드 내 순위" 화면 캡처(1080 기준 비율 레이아웃)에서 길드명·닉네임·점수를 읽는다.
// 점수(숫자)는 정확히 읽히지만 닉네임·길드명은 OCR 오차가 있어 기존 이름과의 유사도로 매칭한다.
const OCR_LAYOUT = { guild: [435, 893, 745, 952], firstTop: 1156, pitch: 160, rows: 5, name: [370, 10, 700, 80], score: [740, 40, 990, 110] };
function rivalOcrPanel(guilds) {
  const ocr = state.rivalOcr;
  return `<section class="panel" style="margin-bottom:14px"><div class="panel-header"><h2 class="nowrap-title">순위 이미지로 점수 등록</h2></div>
    <div class="panel-body"><div class="ocr-form">
      <label class="field-label">보스<select data-ocr-field="boss" ${ocr.busy ? "disabled" : ""}>${RIVAL_ALL_BOSSES.map(boss => `<option value="${boss}" ${Number(ocr.boss) === boss ? "selected" : ""}>B${boss}</option>`).join("")}</select></label>
      <label class="field-label">길드<select data-ocr-field="guild" ${ocr.busy ? "disabled" : ""}><option value="">이미지에서 자동 인식</option>${guilds.map((guild, gi) => `<option value="${gi}" ${String(ocr.guild) === String(gi) ? "selected" : ""}>${escapeHtml(guild.name || `길드 ${gi + 1}`)}</option>`).join("")}</select></label>
      <label class="field-label ocr-files">이미지 (여러 장 가능)<input type="file" id="ocr-files" accept="image/*" multiple ${ocr.busy ? "disabled" : ""}></label>
      <button class="button button-primary" data-action="run-rival-ocr" ${ocr.busy ? "disabled" : ""}>이미지 읽어 점수 등록</button>
    </div>
    <div id="ocr-status" class="muted" style="margin-top:8px">${ocr.busy ? "처리 중..." : ""}</div>
    ${ocr.log.length ? `<ul class="ocr-log">${ocr.log.map(line => `<li>${escapeHtml(line)}</li>`).join("")}</ul>` : ""}</div></section>`;
}

let tesseractPromise = null;
function loadTesseract() {
  if (window.Tesseract) return Promise.resolve(window.Tesseract);
  tesseractPromise ||= new Promise((resolve, reject) => {
    const script = document.createElement("script");
    script.src = "https://cdn.jsdelivr.net/npm/tesseract.js@5/dist/tesseract.min.js";
    script.onload = () => resolve(window.Tesseract);
    script.onerror = () => { tesseractPromise = null; reject(new Error("OCR 라이브러리를 불러오지 못했습니다. 네트워크를 확인해 주세요.")); };
    document.head.appendChild(script);
  });
  return tesseractPromise;
}

// 한글을 자모로 풀어 편집거리로 비교 (OCR 오인식에 강하게)
function toJamo(text) {
  return [...String(text).normalize("NFC")].map(ch => {
    const code = ch.charCodeAt(0);
    if (code < 0xAC00 || code > 0xD7A3) return ch;
    const n = code - 0xAC00;
    const cho = "ㄱㄲㄴㄷㄸㄹㅁㅂㅃㅅㅆㅇㅈㅉㅊㅋㅌㅍㅎ"[Math.floor(n / 588)];
    const jung = "ㅏㅐㅑㅒㅓㅔㅕㅖㅗㅘㅙㅚㅛㅜㅝㅞㅟㅠㅡㅢㅣ"[Math.floor((n % 588) / 28)];
    const jong = ["", "ㄱ", "ㄲ", "ㄳ", "ㄴ", "ㄵ", "ㄶ", "ㄷ", "ㄹ", "ㄺ", "ㄻ", "ㄼ", "ㄽ", "ㄾ", "ㄿ", "ㅀ", "ㅁ", "ㅂ", "ㅄ", "ㅅ", "ㅆ", "ㅇ", "ㅈ", "ㅊ", "ㅋ", "ㅌ", "ㅍ", "ㅎ"][n % 28];
    return cho + jung + jong;
  }).join("");
}
const normName = text => String(text || "").toUpperCase().replace(/[^0-9A-Z가-힣]/g, "");
function nameSimilarity(a, b, skip = 0) {
  // skip: 길드원 닉네임이 모두 같은 글자로 시작할 때(예: "뽀○○") 그 공통 접두 글자는 비교에서 뺀다
  let nx = normName(a), ny = normName(b);
  if (skip && nx.length > skip && ny.length > skip) { nx = nx.slice(skip); ny = ny.slice(skip); }
  const x = toJamo(nx), y = toJamo(ny);
  if (!x || !y) return 0;
  if (x === y) return 1;
  const dp = Array.from({ length: x.length + 1 }, (_, i) => [i, ...Array(y.length).fill(0)]);
  for (let j = 1; j <= y.length; j++) dp[0][j] = j;
  for (let i = 1; i <= x.length; i++) for (let j = 1; j <= y.length; j++)
    dp[i][j] = Math.min(dp[i - 1][j] + 1, dp[i][j - 1] + 1, dp[i - 1][j - 1] + (x[i - 1] === y[j - 1] ? 0 : 1));
  return 1 - dp[x.length][y.length] / Math.max(x.length, y.length);
}
function guildSimilarity(ocrText, guildName) {
  const name = String(guildName || "");
  const tag = (name.match(/\[([^\]]+)\]/) || [])[1];
  const bare = name.replace(/\[[^\]]*\]/, "");
  const text = String(ocrText || "").replace(/길드\s*내\s*순위.*/, "");
  let score = Math.max(nameSimilarity(text, name), bare ? nameSimilarity(text, bare) : 0);
  if (tag && normName(text).includes(normName(tag))) score = Math.max(score, 0.6 + 0.4 * nameSimilarity(text, name));
  return score;
}

function cropCanvas(bitmap, scale, box, zoom) {
  const [x1, y1, x2, y2] = box;
  const sx = Math.max(0, Math.round(x1 * scale)), sy = Math.max(0, Math.round(y1 * scale));
  const sw = Math.min(bitmap.width - sx, Math.round((x2 - x1) * scale)), sh = Math.min(bitmap.height - sy, Math.round((y2 - y1) * scale));
  const canvas = document.createElement("canvas");
  if (sw <= 0 || sh <= 0) { canvas.width = canvas.height = 1; return canvas; }
  canvas.width = Math.round(sw * zoom); canvas.height = Math.round(sh * zoom);
  const ctx = canvas.getContext("2d");
  ctx.filter = "grayscale(1) contrast(1.5)";
  ctx.drawImage(bitmap, sx, sy, sw, sh, 0, 0, canvas.width, canvas.height);
  return canvas;
}

// 같은 영역을 밝기 기준을 달리해 여러 번 읽어 가장 알맞은 후보를 고른다 (모드: plain / inv / 임계값)
function cropVariant(bitmap, scale, box, zoom, mode) {
  const canvas = cropCanvas(bitmap, scale, box, zoom);
  if (mode === "plain") return canvas;
  const ctx = canvas.getContext("2d");
  const image = ctx.getImageData(0, 0, canvas.width, canvas.height), px = image.data;
  for (let i = 0; i < px.length; i += 4) {
    const v = px[i];
    const out = mode === "inv" ? 255 - v : (v > mode ? 0 : 255); // 임계값 이상(밝은 글자)을 검정으로
    px[i] = px[i + 1] = px[i + 2] = out;
  }
  ctx.putImageData(image, 0, 0);
  return canvas;
}

// 순위 카드의 위·아래 테두리(어두운 선)를 찾아 줄 위치를 자동으로 잡는다. (1080 기준 좌표 반환)
// 내 순위 카드(밝은 베이지 카드)가 보이면 그 위치를 기준으로 줄 검색 시작점과 길드명 위치를 잡는다.
// 화면이 잘려 있거나 크기가 다른 캡처(예: 834×984 창 캡처)도 같은 비율의 레이아웃이라 세로 위치만 달라진다. (1080 기준 좌표 반환)
function detectOwnCard(bitmap, scale) {
  const x0 = Math.round(100 * scale), w = Math.max(1, Math.round(50 * scale));
  if (x0 + w > bitmap.width) return null;
  const canvas = document.createElement("canvas");
  canvas.width = w; canvas.height = bitmap.height;
  const ctx = canvas.getContext("2d", { willReadFrequently: true });
  ctx.drawImage(bitmap, x0, 0, w, bitmap.height, 0, 0, w, bitmap.height);
  const data = ctx.getImageData(0, 0, w, bitmap.height).data;
  const flags = [];
  for (let y = 0; y < bitmap.height; y++) {
    let r = 0, g = 0, b = 0;
    for (let x = 0; x < w; x++) { const i = (y * w + x) * 4; r += data[i]; g += data[i + 1]; b += data[i + 2]; }
    r /= w; g /= w; b /= w;
    flags.push(r > 205 && g > 170 && b > 100 && b < r - 25);
  }
  // 번호 글자로 끊긴 틈(최대 80px)은 이어 붙여 가장 먼저 나오는 충분히 큰 덩어리를 내 순위 카드로 본다
  const gap = Math.round(80 * scale), minLen = Math.round(90 * scale);
  let start = null, last = null;
  for (let y = 0; y <= flags.length; y++) {
    if (y < flags.length && flags[y]) { if (start === null) start = y; last = y; continue; }
    if (start !== null && (y === flags.length || y - last > gap)) {
      if (last - start >= minLen) return { top: start / scale, bottom: last / scale };
      start = null;
    }
  }
  return null;
}

function detectRivalRows(bitmap, scale, ownCard = null) {
  const y0 = ownCard ? Math.round((ownCard.bottom + 4) * scale) : Math.round(1090 * scale), y1 = ownCard ? bitmap.height : Math.min(bitmap.height, Math.round(2100 * scale));
  const x0 = Math.round(96 * scale), w = Math.max(1, Math.round(28 * scale));
  if (y1 - y0 < 50 || x0 + w > bitmap.width) return [];
  const canvas = document.createElement("canvas");
  canvas.width = w; canvas.height = y1 - y0;
  const ctx = canvas.getContext("2d", { willReadFrequently: true });
  ctx.drawImage(bitmap, x0, y0, w, y1 - y0, 0, 0, w, y1 - y0);
  const data = ctx.getImageData(0, 0, w, y1 - y0).data;
  const lum = [];
  for (let y = 0; y < y1 - y0; y++) {
    let sum = 0;
    for (let x = 0; x < w; x++) { const i = (y * w + x) * 4; sum += data[i] * 0.299 + data[i + 1] * 0.587 + data[i + 2] * 0.114; }
    lum.push(sum / w);
  }
  const sorted = [...lum].sort((a, b) => a - b);
  const threshold = Math.min(26, sorted[Math.floor(sorted.length * 0.5)] * 0.7);
  const lines = [];
  let start = null;
  lum.forEach((value, index) => {
    if (value < threshold && start === null) start = index;
    if ((value >= threshold || index === lum.length - 1) && start !== null) { lines.push((y0 + (start + index - 1) / 2) / scale); start = null; }
  });
  const rows = [];
  for (let i = 0; i + 1 < lines.length; i++) {
    const height = lines[i + 1] - lines[i];
    if (height > 125 && height < 160) { rows.push(lines[i]); i++; }
  }
  return rows;
}

// 점수 후보 중 "1,234,567" 형식에 맞는 값을 다수결로 고른다
function pickScore(candidates) {
  const valid = candidates.filter(text => /^\d{1,3}(,\d{3})*$/.test(text));
  const pool = valid.length ? valid : candidates.filter(text => /\d/.test(text));
  const counts = new Map();
  pool.forEach(text => counts.set(text, (counts.get(text) || 0) + 1));
  const top = [...counts.entries()].sort((a, b) => b[1] - a[1] || b[0].length - a[0].length)[0];
  return top ? Number(top[0].replace(/[^0-9]/g, "")) : 0;
}

async function runRivalOcr() {
  const ocr = state.rivalOcr;
  const files = [...(pageContent.querySelector("#ocr-files")?.files || [])];
  if (!files.length) return showToast("순위 이미지를 먼저 선택해 주세요.");
  const draft = state.rivalDraft;
  if (!draft?.guilds?.length) return showToast("먼저 길드를 추가해 주세요.");
  const boss = Number(ocr.boss) || 1;
  const status = text => { const el = pageContent.querySelector("#ocr-status"); if (el) el.textContent = text; };
  ocr.busy = true; ocr.log = [];
  renderRivals();
  let textWorker, mixedWorker, digitWorker;
  try {
    status("OCR 엔진을 불러오는 중... (처음에는 시간이 걸립니다)");
    const Tesseract = await loadTesseract();
    textWorker = await Tesseract.createWorker("kor");
    await textWorker.setParameters({ tessedit_pageseg_mode: "7" });
    mixedWorker = await Tesseract.createWorker("kor+eng");
    await mixedWorker.setParameters({ tessedit_pageseg_mode: "7" });
    digitWorker = await Tesseract.createWorker("eng");
    await digitWorker.setParameters({ tessedit_pageseg_mode: "7", tessedit_char_whitelist: "0123456789," });
    const L = OCR_LAYOUT;
    for (const [fileIndex, file] of files.entries()) {
      const label = `${fileIndex + 1}번째 이미지(${file.name})`;
      status(`${label} 읽는 중... (${fileIndex + 1}/${files.length})`);
      const bitmap = await createImageBitmap(file);
      const scale = bitmap.width / 1080;
      // 길드 결정: 직접 선택한 길드가 있으면 그대로 사용
      const ownCard = detectOwnCard(bitmap, scale);
      const shift = ownCard ? ownCard.top - 968 : 0; // 기본 레이아웃(내 순위 카드 상단 968)에서 세로로 얼마나 이동했는지
      let guildIndex = ocr.guild === "" || draft.guilds[Number(ocr.guild)] === undefined ? -1 : Number(ocr.guild);
      if (guildIndex < 0) {
        const guildText = (await mixedWorker.recognize(cropCanvas(bitmap, scale, [L.guild[0], L.guild[1] + shift, L.guild[2], L.guild[3] + shift], 3))).data.text.trim();
        const ranked = draft.guilds.map((guild, gi) => ({ gi, score: guildSimilarity(guildText, guild.name) })).sort((a, b) => b.score - a.score);
        if (ranked[0].score >= 0.5) guildIndex = ranked[0].gi;
        else if (draft.guilds.length === 1) guildIndex = 0;
        else { ocr.log.push(`${label}: 길드를 찾지 못했습니다 (읽은 값: "${guildText}"). 위에서 길드를 직접 선택한 뒤 다시 시도해 주세요.`); bitmap.close?.(); continue; }
      }
      const guild = draft.guilds[guildIndex];
      const gname = guild.name || `길드 ${guildIndex + 1}`;
      // 줄 위치 자동 감지 (실패하면 기본 레이아웃 사용)
      let tops = detectRivalRows(bitmap, scale, ownCard);
      if (!tops.length) tops = Array.from({ length: L.rows }, (_, row) => L.firstTop + 4 + shift + L.pitch * row);
      // 1) 줄마다 점수·닉네임 후보 읽기
      const rows = [];
      for (const [rowIndex, top] of tops.entries()) {
        status(`${label} · ${rowIndex + 1}/${tops.length}번째 줄 읽는 중...`);
        const scoreBox = [L.score[0], top + L.score[1], L.score[2], top + L.score[3]];
        const scoreTexts = [];
        for (const mode of ["plain", "inv", 120, 200]) scoreTexts.push((await digitWorker.recognize(cropVariant(bitmap, scale, scoreBox, 2, mode))).data.text.trim());
        const score = pickScore(scoreTexts);
        if (!score) continue; // 점수가 없으면 순위 '-' 이거나 빈 칸이므로 무시
        const nameBox = [L.name[0], top + L.name[1], L.name[2], top + L.name[3]];
        const candidates = [];
        for (const mode of ["plain", "inv", 120, 200]) {
          const text = (await textWorker.recognize(cropVariant(bitmap, scale, nameBox, 3, mode))).data.text.replace(/[^0-9A-Za-z가-힣]/g, "");
          if (text) candidates.push(text);
        }
        const mixed = (await mixedWorker.recognize(cropVariant(bitmap, scale, nameBox, 3, "plain"))).data.text.replace(/[^0-9A-Za-z가-힣]/g, "");
        if (mixed) candidates.push(mixed);
        rows.push({ rowIndex, score, candidates });
      }
      // 2) 전체 줄과 길드원의 유사도를 한꺼번에 비교해 가장 비슷한 쌍부터 확정 (줄 순서에 의존하지 않음)
      // 닉네임 대부분이 같은 글자로 시작하면(예: 전원 "뽀") 그 글자는 비교에서 제외 — 안 그러면 서로 다른 닉네임도 비슷하게 보인다
      const firstChars = [...guild.members.map(member => normName(member.name)), ...rows.map(row => normName(row.candidates[0] || ""))].filter(Boolean).map(text => text[0]);
      const freq = new Map(); firstChars.forEach(ch => freq.set(ch, (freq.get(ch) || 0) + 1));
      const topFreq = Math.max(0, ...freq.values());
      const skip = firstChars.length >= 4 && topFreq / firstChars.length >= 0.7 ? 1 : 0;
      const pairs = [];
      rows.forEach(row => guild.members.forEach((member, mi) => {
        let best = 0, text = "";
        for (const candidate of row.candidates) { const sim = nameSimilarity(candidate, member.name, skip); if (sim > best) { best = sim; text = candidate; } }
        // 이미 같은 점수가 등록된 길드원이면 같은 사람으로 확정 (여러 장의 캡처에 같은 줄이 겹쳐 찍힌 경우)
        if (member.scores?.[boss] === row.score) pairs.push({ row, mi, sim: 2, text: best >= 0.5 ? text : member.name });
        else if (best >= 0.6) pairs.push({ row, mi, sim: best, text });
      }));
      pairs.sort((a, b) => b.sim - a.sim);
      const usedRows = new Set(), usedMembers = new Set(), assigned = new Map();
      for (const pair of pairs) {
        if (usedRows.has(pair.row) || usedMembers.has(pair.mi)) continue;
        usedRows.add(pair.row); usedMembers.add(pair.mi); assigned.set(pair.row, pair);
      }
      let count = 0, previous = Infinity;
      for (const row of rows) {
        const pair = assigned.get(row);
        const warn = row.score > previous ? " ⚠ 앞 줄보다 점수가 커서 다시 확인 필요" : "";
        previous = row.score;
        if (pair) {
          const member = guild.members[pair.mi];
          member.scores ||= {};
          member.scores[boss] = row.score;
          ocr.log.push(`${gname} · B${boss} · ${member.name}${member.name === pair.text ? "" : ` (읽은 값 "${pair.text}", ${pair.sim > 1 ? "같은 점수" : `유사도 ${Math.round(pair.sim * 100)}%`})`} ← ${formatNumber(row.score)}${warn}`);
        } else {
          // 여러 번 읽은 후보 중 가장 많이 같게 읽힌 값을 사용 (동률이면 한글이 많은 쪽)
          const hangul = text => (text.match(/[가-힣]/g) || []).length;
          const votes = new Map(); row.candidates.forEach(text => votes.set(text, (votes.get(text) || 0) + 1));
          const name = [...votes.entries()].sort((a, b) => b[1] - a[1] || hangul(b[0]) - hangul(a[0]) || a[0].length - b[0].length)[0]?.[0] || `(닉네임 미확인 ${row.rowIndex + 1}번째 줄)`;
          const member = newRivalMember();
          member.name = name; member.scores = { [boss]: row.score };
          guild.members.push(member);
          ocr.log.push(`${gname} · B${boss} · 새 닉네임 "${name}" 추가 ← ${formatNumber(row.score)} (후보: ${row.candidates.join(" / ") || "없음"} · 닉네임은 직접 확인해 주세요)${warn}`);
        }
        count++;
      }
      if (!count) ocr.log.push(`${label}: 읽은 점수가 없습니다. 길드 내 순위 화면 캡처가 맞는지 확인해 주세요.`);
      bitmap.close?.();
    }
    showToast("이미지 점수 등록을 마쳤습니다. 읽은 닉네임이 맞는지 아래 결과를 확인해 주세요.");
  } catch (error) {
    ocr.log.push(`오류: ${error.message}`);
  } finally {
    await textWorker?.terminate().catch(() => {});
    await mixedWorker?.terminate().catch(() => {});
    await digitWorker?.terminate().catch(() => {});
    ocr.busy = false;
    renderRivals();
  }
}

function updateRivalOutputs() {
  const guilds = rivalData().guilds;
  syncAllRivalAutoExtras(rivalData());
  pageContent.querySelectorAll("[data-rival-extra]").forEach(input => {
    const member = guilds[Number(input.dataset.rivalGuild)]?.members[Number(input.dataset.rivalMember)];
    if (member && input !== document.activeElement) input.value = member.extraText || "";
  });
  pageContent.querySelectorAll("[data-ro]").forEach(el => {
    const [type, gi, extra, boss] = el.dataset.ro.split(":");
    const guild = guilds[Number(gi)];
    if (!guild) return;
    if (type === "gb") el.textContent = formatNumber(rivalGuildBoss(guild, Number(extra)));
    if (type === "gt") el.textContent = formatNumber(rivalGuildTotal(guild));
    if (type === "ms") { const value = rivalScore(guild.members[Number(extra)], Number(boss)); el.textContent = value ? formatNumber(value) : "-"; }
    if (type === "mn" && guild.members[Number(extra)]) el.innerHTML = rivalNameHtml(guild.members[Number(extra)], rivalData());
    if (type === "gx") el.innerHTML = `<strong>${escapeHtml(rivalGuildTotalText(guild, rivalData()))}</strong>`;
    if (type === "sp" && guild.members[Number(extra)] && !el.contains(document.activeElement)) el.innerHTML = rivalPickSelect(guild.members[Number(extra)], rivalData(), Number(gi), Number(extra), false);
    if (type === "mx" && guild.members[Number(extra)]) el.textContent = rivalTotalText(guild.members[Number(extra)], rivalData()) || "-";
    if (type === "mt") el.textContent = formatNumber(rivalMemberTotal(guild.members[Number(extra)]));
    if (type === "est" && guild.members[Number(extra)]) {
      const cell = rivalEstimateCell(guild.members[Number(extra)], RIVAL_REGIONS[Number(boss)], rivalData());
      el.innerHTML = rivalEstimateHtml(cell, Number(gi), Number(extra), Number(boss), false); el.title = cell.title;
    }
  });
}

// 이벤트 보상: 이벤트 총 보상(rewards: 보상명·수량)과 길드원별 분배(distributions: 길드원 id → [{ item, qty }])를 따로 기록한다.
// 예전 기록(보상 항목별 수량 격자, allocations)은 길드원별 분배 목록으로 바꿔 보여준다.
function rewardDistributions(data) {
  if (data.distributions) return data.distributions;
  const out = {};
  Object.entries(data.allocations || {}).forEach(([id, list]) => {
    const lines = (data.rewards || []).map((reward, i) => ({ item: reward.name || "", qty: number(list?.[i]) })).filter(line => line.qty > 0);
    if (lines.length) out[id] = lines;
  });
  return out;
}
function ensureRewardDraft() {
  if (!state.rewardDraft) state.rewardDraft = { date: dateToday(), title: "", rewards: [{ id: makeId(), name: "", quantity: 1 }], distributions: {} };
  const draft = state.rewardDraft;
  draft.penalties ||= {};
  draft.memberNotes ||= {};
  draft.currency ||= { item: "", conditions: [], assign: {} };
  draft.members ||= state.members.map(member => ({ id: member.id, name: member.name }));
  if (!draft.distributions) { draft.distributions = rewardDistributions(draft); delete draft.allocations; }
}

// 총 보상 대비 분배 현황: 보상명별 총 수량 · 분배한 수량 · 남은 수량
function rewardSummaryHtml(rewards, distributions) {
  const given = new Map();
  Object.values(distributions).forEach(lines => (lines || []).forEach(line => {
    const name = String(line.item || "").trim();
    if (name && number(line.qty) > 0) given.set(name, (given.get(name) || 0) + number(line.qty));
  }));
  const totals = new Map();
  rewards.forEach(reward => { const name = String(reward.name || "").trim(); if (name) totals.set(name, (totals.get(name) || 0) + number(reward.quantity)); });
  const names = [...new Set([...totals.keys(), ...given.keys()])];
  if (!names.length) return `<div class="empty-state">보상명과 분배 항목을 입력하면 분배 현황이 표시됩니다.</div>`;
  return `<div class="table-wrap"><table class="record-table"><thead><tr><th>보상</th><th>총 보상</th><th>분배</th><th>남음</th></tr></thead><tbody>${names.map(name => {
    const total = totals.get(name) || 0, used = given.get(name) || 0, left = total - used;
    return `<tr><td class="name-cell">${escapeHtml(name)}</td><td>${fmt(total)}</td><td>${fmt(used)}</td><td class="${left < 0 ? "delta-down" : ""}">${fmt(left)}${!totals.has(name) ? " (총 보상에 없음)" : ""}</td></tr>`;
  }).join("")}</tbody></table></div>`;
}

// 길드원 × 보상 한 표: 받은 사람만 행으로, 보상명을 열로 보여준다.
function rewardMatrix(members, distributions, rewards, penalties = {}, notes = {}) {
  const itemOrder = [];
  const addItem = name => { name = String(name || "").trim(); if (name && !itemOrder.includes(name)) itemOrder.push(name); };
  (rewards || []).forEach(reward => addItem(reward.name));
  const rows = [];
  members.forEach(member => {
    const lines = (distributions[member.id] || []).filter(line => String(line.item || "").trim() && number(line.qty) > 0);
    const penalty = penalties[member.id]?.on ? penalties[member.id] : null;
    const note = String(notes[member.id] || "").trim();
    if (!lines.length && !penalty && !note) return;
    const byItem = {};
    lines.forEach(line => { const name = String(line.item).trim(); addItem(name); byItem[name] = (byItem[name] || 0) + number(line.qty); });
    rows.push({ name: member.name, byItem, penalty, note });
  });
  return { items: itemOrder, rows };
}
function rewardMatrixHtml({ items, rows }) {
  if (!rows.length) return `<div class="empty-state">길드원별 분배나 보상 제외를 입력하면 한 표로 모아 보여줍니다.</div>`;
  const used = items.filter(item => rows.some(row => row.byItem[item]));
  const hasPen = rows.some(row => row.penalty), hasNote = rows.some(row => row.note);
  const total = item => rows.reduce((sum, row) => sum + (row.byItem[item] || 0), 0);
  return `<div class="table-wrap rm-wrap"><table class="record-table reward-matrix" style="--cols:${used.length + 1}"><thead><tr><th class="rm-name">닉네임</th>${used.map(item => `<th class="rm-num">${escapeHtml(item)}</th>`).join("")}${hasPen ? `<th class="rm-text">보상 제외</th>` : ""}${hasNote ? `<th class="rm-text">비고</th>` : ""}</tr></thead><tbody>${rows.map(row => `<tr class="${row.penalty ? "pen-row" : ""}"><td class="rm-name name-cell">${escapeHtml(row.name)}</td>${used.map(item => `<td class="rm-num ${row.byItem[item] ? "" : "rm-empty"}">${row.byItem[item] ? fmt(row.byItem[item]) : "·"}</td>`).join("")}${hasPen ? `<td class="rm-text">${row.penalty ? `<span class="pen-badge">${row.penalty.note ? escapeHtml(row.penalty.note) : "제외"}</span>` : ""}</td>` : ""}${hasNote ? `<td class="rm-text">${escapeHtml(row.note || "")}</td>` : ""}</tr>`).join("")}</tbody><tfoot><tr class="summary-total"><th class="rm-name">합계 (${rows.length}명)</th>${used.map(item => `<td class="rm-num"><strong>${fmt(total(item))}</strong></td>`).join("")}${hasPen ? `<td class="rm-text">${rows.filter(row => row.penalty).length}명</td>` : ""}${hasNote ? `<td></td>` : ""}</tr></tfoot></table></div>`;
}
const rewardEventName = snapshot => String(snapshot.payload?.title || snapshot.title || "").trim() || "이름 없는 이벤트";
// 이벤트(이름)별로 지난 기록을 모아, 총 보상 누계·길드원별 누계와 기록 목록을 보여준다.
function rewardHistoryHtml() {
  const list = state.snapshots.rewards;
  if (!list.length) return `<div class="empty-state">아직 저장된 기록이 없습니다.</div>`;
  const groups = new Map();
  list.forEach(snapshot => { const name = rewardEventName(snapshot); if (!groups.has(name)) groups.set(name, []); groups.get(name).push(snapshot); });
  return [...groups].map(([name, snaps]) => {
    // 기록(날짜)마다 펼치면 그때의 총 보상 · 보상 제외 · 길드원별 분배 상세표를 볼 수 있다.
    const records = snaps.map(snap => {
      const data = snap.payload || {}, members = data.members || [], dist = rewardDistributions(data), pens = data.penalties || {};
      const excluded = members.filter(member => pens[member.id]?.on);
      const rewardText = (data.rewards || []).filter(r => String(r.name || "").trim()).map(r => `${escapeHtml(r.name)} ${fmt(number(r.quantity))}`).join(" · ");
      const key = `rec:${snap.id}`;
      return `<details class="reward-record" data-group="${escapeHtml(key)}" ${rewardGroupOpen[key] ? "open" : ""}><summary><strong>${escapeHtml(snap.date)}</strong>${data.note ? `<span class="chip">${escapeHtml(data.note)}</span>` : ""}<span class="muted">${rewardText || "총 보상 기록 없음"}</span>${excluded.length ? `<span class="pen-badge">보상 제외 ${excluded.length}명</span>` : ""}</summary>
        <div class="reward-group-body"><h4>그때의 총 보상</h4>${rewardText ? `<p>${rewardText}</p>` : `<div class="empty-state">총 보상 기록이 없습니다.</div>`}
        ${currencyDetailHtml(data)}
        <h4>길드원별 분배 상세</h4>${rewardMatrixHtml(rewardMatrix(members, dist, data.rewards || [], pens, data.memberNotes || {}))}
        <div class="plan-actions"><button class="button button-secondary button-small" data-action="edit-reward" data-id="${snap.id}">수정</button><button class="button button-secondary button-small" data-action="rename-history" data-kind="rewards" data-id="${snap.id}">제목 수정</button><button class="button button-danger button-small" data-action="delete-history" data-id="${snap.id}" aria-label="${escapeHtml(snap.title)} 기록 삭제">삭제</button></div></div></details>`;
    }).join("");
    return `<details class="reward-group" data-group="${escapeHtml(name)}" ${rewardGroupOpen[name] ? "open" : ""}><summary><strong>${escapeHtml(name)}</strong><span class="chip">${snaps.length}회</span><span class="muted">최근 ${escapeHtml(snaps[0].date)}</span>${state.rewardMemos[name] ? `<span class="muted memo-peek">📝 ${escapeHtml(String(state.rewardMemos[name]).split("\n")[0].slice(0, 40))}</span>` : ""}</summary>
      <div class="reward-group-body"><h4>이벤트 메모</h4>${rewardMemoHtml(name)}<h4>다음 회차 보상 예정자</h4>${rewardPlanHtml(name)}<h4>${escapeHtml(name)} 기록 (날짜를 눌러 상세표 보기)</h4>${records}</div></details>`;
  }).join("");
}

// 다음 회차 보상 예정자: 이벤트(이름)별로 따로 등록하고, 기록과 별개로 서버에 바로 저장한다.
const rewardGroupOpen = {};
pageContent.addEventListener("toggle", event => { const el = event.target; if (el.matches?.("details[data-group]")) rewardGroupOpen[el.dataset.group] = el.open; }, true);
let planSaveTimer = null;
function saveRewardPlans() {
  clearTimeout(planSaveTimer);
  planSaveTimer = setTimeout(() => {
    api("/api/manager/drafts", { method: "PUT", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ kind: "rewardPlans", payload: { plans: state.rewardPlans, memos: state.rewardMemos } }) })
      .catch(() => showToast("예정자 저장에 실패했습니다. 다시 시도해 주세요."));
  }, 500);
}
// 이벤트별 메모: 이벤트(이름)마다 자유롭게 적는 메모. 예정자와 같은 공용 저장소에 바로 저장된다.
function rewardMemoHtml(event) {
  if (!event) return `<div class="empty-state">이벤트명을 입력하면 이 이벤트의 메모를 적을 수 있습니다.</div>`;
  return `<textarea class="event-memo" rows="3" data-memo-event="${escapeHtml(event)}" placeholder="이 이벤트에 대한 메모 (규칙, 주의사항 등)">${escapeHtml(state.rewardMemos[event] || "")}</textarea>`;
}
const rewardPlanOf = event => (state.rewardPlans[event] || []);
function rewardPlanHtml(event) {
  const attr = escapeHtml(event);
  if (!event) return `<div class="empty-state">이벤트명을 입력하면 이 이벤트의 다음 회차 보상 예정자를 등록할 수 있습니다.</div>`;
  const list = rewardPlanOf(event);
  return `<div class="plan-box" data-plan-box="${attr}">${list.length ? `<div class="reward-items">${list.map((item, index) => `<div class="reward-line next-line"><select class="pick-select" data-plan-event="${attr}" data-plan-index="${index}" data-plan-prop="member"><option value="">길드원 선택</option>${state.members.map(member => `<option value="${escapeHtml(member.id)}" ${member.id === item.memberId ? "selected" : ""}>${escapeHtml(member.name)}</option>`).join("")}${item.memberId && !state.members.some(member => member.id === item.memberId) ? `<option value="${escapeHtml(item.memberId)}" selected>${escapeHtml(item.name || "")}</option>` : ""}</select><input type="text" data-plan-event="${attr}" data-plan-index="${index}" data-plan-prop="note" value="${escapeHtml(item.note || "")}" placeholder="예정 보상 / 메모"><button class="button button-danger button-small" data-action="remove-plan" data-event="${attr}" data-index="${index}" aria-label="예정자 삭제">×</button></div>`).join("")}</div>` : `<div class="empty-state">등록된 예정자가 없습니다.</div>`}
    <div class="plan-actions"><button class="button button-secondary button-small" data-action="add-plan" data-event="${attr}">＋ 예정자 추가</button>${list.length ? `<button class="button button-quiet button-small" data-action="clear-plan" data-event="${attr}">모두 비우기</button>` : ""}</div></div>`;
}

// 재화 분배 규칙: 총 재화(보상 하나)를 '기본지급 1000, 성 점령 500'처럼 조건별 1인당 수량으로 정하고,
// 길드원마다 해당 조건을 체크하면 조건 수량의 합이 그 길드원의 분배 수량이 된다(보상 제외 체크한 사람은 0).
const emptyCurrency = () => ({ item: "", conditions: [], assign: {} });
function currencyCalc(cur, members, penalties, rewards) {
  const conditions = cur.conditions || [], byId = new Map(conditions.map(cond => [cond.id, cond]));
  const per = {}, counts = {}, subtotals = {};
  conditions.forEach(cond => { counts[cond.id] = 0; subtotals[cond.id] = 0; });
  let sum = 0;
  members.forEach(member => {
    const excluded = Boolean(penalties[member.id]?.on);
    let total = 0;
    (cur.assign?.[member.id] || []).forEach(id => {
      const cond = byId.get(id);
      if (!cond || excluded) return;
      total += number(cond.amount); counts[id] += 1; subtotals[id] += number(cond.amount);
    });
    per[member.id] = total; sum += total;
  });
  const item = String(cur.item || "").trim();
  const total = (rewards || []).filter(reward => String(reward.name || "").trim() === item).reduce((acc, reward) => acc + number(reward.quantity), 0);
  return { per, counts, subtotals, sum, total, item };
}
function currencySummaryHtml(calc) {
  if (!calc.item) return `<span class="muted">분배할 재화를 선택하세요.</span>`;
  const left = calc.total - calc.sum;
  return `<span class="chip">총 ${escapeHtml(calc.item)} ${fmt(calc.total)}</span><span class="chip">배분 ${fmt(calc.sum)}</span><span class="chip ${left < 0 ? "chip-warn" : ""}">${left < 0 ? "초과" : "남음"} ${fmt(Math.abs(left))}</span>`;
}
function currencyPanelHtml(cur, members, penalties, rewards, selected) {
  const dis = selected ? "disabled" : "";
  const calc = currencyCalc(cur, members, penalties, rewards);
  const names = [...new Set((rewards || []).map(reward => String(reward.name || "").trim()).filter(Boolean))];
  const conds = cur.conditions || [];
  return `<section class="panel" style="margin-top:14px"><div class="panel-header"><h2>재화 분배 규칙</h2><span id="currency-summary" class="cur-summary">${currencySummaryHtml(calc)}</span><span class="muted">조건을 고치면 길드원별 분배에 바로 반영됩니다</span></div>
    <div class="panel-body"><div class="cur-top"><label class="field-label">분배할 재화<select data-cur-item="1" ${dis}><option value="">선택</option>${names.map(name => `<option value="${escapeHtml(name)}" ${name === cur.item ? "selected" : ""}>${escapeHtml(name)}</option>`).join("")}${cur.item && !names.includes(cur.item) ? `<option value="${escapeHtml(cur.item)}" selected>${escapeHtml(cur.item)}</option>` : ""}</select></label>${selected ? "" : `<button class="button button-secondary button-small" data-action="add-cur-cond">＋ 조건 추가</button>`}</div>
    ${conds.length ? `<div class="table-wrap"><table class="record-table"><thead><tr><th>조건</th><th>1인당 수량</th><th>대상</th><th>소계</th>${selected ? "" : "<th></th>"}</tr></thead><tbody>${conds.map(cond => `<tr><td><input type="text" data-cur-cond="${escapeHtml(cond.id)}" data-cur-prop="name" value="${escapeHtml(cond.name)}" placeholder="예: 기본지급" ${dis}></td><td><input type="number" min="0" step="any" data-cur-cond="${escapeHtml(cond.id)}" data-cur-prop="amount" value="${number(cond.amount)}" ${dis}></td><td data-cur-count="${escapeHtml(cond.id)}">${calc.counts[cond.id]}명</td><td class="score-cell" data-cur-sub="${escapeHtml(cond.id)}">${fmt(calc.subtotals[cond.id])}</td>${selected ? "" : `<td><button class="button button-secondary button-small" data-action="cur-cond-all" data-cid="${escapeHtml(cond.id)}">전원</button><button class="button button-secondary button-small" data-action="cur-cond-none" data-cid="${escapeHtml(cond.id)}">해제</button><button class="button button-danger button-small" data-action="remove-cur-cond" data-cid="${escapeHtml(cond.id)}" aria-label="조건 삭제">×</button></td>`}</tr>`).join("")}</tbody></table></div>` : `<div class="empty-state">조건을 추가하세요. 예) 기본지급 1000, 성 점령 500, 간부진 300, 1군 200</div>`}</div></section>`;
}
// 이전 기록 상세: 재화 분배 내역 (조건 · 길드원별 합계)
function currencyDetailHtml(data) {
  const cur = data.currency;
  if (!cur?.item || !(cur.conditions || []).length) return "";
  const members = data.members || [], pens = data.penalties || {}, conds = cur.conditions;
  const calc = currencyCalc(cur, members, pens, data.rewards || []);
  const rows = members.map(member => ({ member, ids: new Set(cur.assign?.[member.id] || []), excluded: Boolean(pens[member.id]?.on) })).filter(row => conds.some(cond => row.ids.has(cond.id)));
  return `<h4>재화 분배 · ${escapeHtml(cur.item)} (적용 조건별)</h4><p class="cur-summary">${currencySummaryHtml(calc)}</p>
    <div class="table-wrap rm-wrap"><table class="record-table reward-matrix" style="--cols:${conds.length + 1}"><thead><tr><th class="rm-name">닉네임</th>${conds.map(cond => `<th class="rm-num">${escapeHtml(cond.name || "조건")}<small class="rm-sub">1인당 ${fmt(number(cond.amount))}</small></th>`).join("")}<th class="rm-num">합계</th></tr></thead>
    <tbody>${rows.length ? rows.map(({ member, ids, excluded }) => `<tr class="${excluded ? "pen-row" : ""}"><td class="rm-name name-cell">${escapeHtml(member.name)}${excluded ? ` <span class="pen-badge">제외</span>` : ""}</td>${conds.map(cond => `<td class="rm-num ${ids.has(cond.id) && !excluded ? "" : "rm-empty"}">${ids.has(cond.id) ? (excluded ? "<s>" + fmt(number(cond.amount)) + "</s>" : fmt(number(cond.amount))) : "·"}</td>`).join("")}<td class="rm-num"><strong>${calc.per[member.id] ? fmt(calc.per[member.id]) : "-"}</strong></td></tr>`).join("") : `<tr><td colspan="${conds.length + 2}" class="muted">조건이 적용된 길드원이 없습니다.</td></tr>`}</tbody>
    <tfoot><tr class="summary-total"><th class="rm-name">대상 인원 · 소계</th>${conds.map(cond => `<td class="rm-num">${calc.counts[cond.id]}명 · <strong>${fmt(calc.subtotals[cond.id])}</strong></td>`).join("")}<td class="rm-num"><strong>${fmt(calc.sum)}</strong></td></tr></tfoot></table></div>`;
}
const distLineHtml = (member, line, li, dis, selected) => `<span class="dist-line"><input type="text" list="reward-names" data-dist-member="${escapeHtml(member.id)}" data-dist-index="${li}" data-dist-prop="item" value="${escapeHtml(line.item)}" placeholder="분배 항목" aria-label="${escapeHtml(member.name)} 분배 항목" ${dis}><input type="number" min="0" step="any" data-dist-member="${escapeHtml(member.id)}" data-dist-index="${li}" data-dist-prop="qty" value="${number(line.qty)}" aria-label="수량" ${dis}>${selected ? "" : `<button class="button button-danger button-small" data-action="remove-dist" data-member="${escapeHtml(member.id)}" data-index="${li}" aria-label="분배 항목 삭제">×</button>`}</span>`;
// 재화 규칙을 길드원별 분배 줄에 자동 반영한다(규칙을 고칠 때마다). 규칙으로 만든 줄은 cur.applied에 기억해 두었다가 재화·조건이 바뀌면 함께 정리한다.
function syncCurrencyLines(draft) {
  const cur = draft.currency, item = String(cur.item || "").trim(), prev = cur.applied;
  const dropApplied = name => draft.members.forEach(member => {
    const lines = draft.distributions[member.id]; if (!lines) return;
    const index = lines.findIndex(line => String(line.item || "").trim() === name && number(line.qty) === number(prev?.per?.[member.id]));
    if (index >= 0) lines.splice(index, 1);
  });
  if (prev?.item && (prev.item !== item || !cur.conditions.length)) dropApplied(prev.item);
  if (!item || !cur.conditions.length) { cur.applied = null; return; }
  const calc = currencyCalc(cur, draft.members, draft.penalties, draft.rewards);
  const before = prev?.item === item ? prev.per || {} : {};
  draft.members.forEach(member => {
    const lines = (draft.distributions[member.id] ||= []);
    const amount = calc.per[member.id] || 0;
    const index = lines.findIndex(line => String(line.item || "").trim() === item);
    if (amount > 0) { if (index >= 0) lines[index].qty = amount; else lines.push({ item, qty: amount }); }
    else if (index >= 0 && number(before[member.id]) > 0) lines.splice(index, 1);
  });
  cur.applied = { item, per: { ...calc.per } };
}
// 입력하는 즉시 화면 전체(재화 요약·조건 표·길드원별 분배·분배 현황·분배표)를 맞춘다.
function refreshRewardLive(sync) {
  const draft = state.rewardDraft;
  if (!draft || state.page !== "rewards" || state.historySelection.rewards) return;
  if (sync) syncCurrencyLines(draft);
  updateCurrencyLive();
  const names = [...new Set(draft.rewards.map(reward => String(reward.name || "").trim()).filter(Boolean))];
  const select = pageContent.querySelector("[data-cur-item]");
  if (select && document.activeElement !== select) {
    const cur = String(draft.currency.item || "");
    select.innerHTML = `<option value="">선택</option>${names.map(name => `<option value="${escapeHtml(name)}" ${name === cur ? "selected" : ""}>${escapeHtml(name)}</option>`).join("")}${cur && !names.includes(cur) ? `<option value="${escapeHtml(cur)}" selected>${escapeHtml(cur)}</option>` : ""}`;
  }
  const list = document.getElementById("reward-names"); if (list) list.innerHTML = names.map(name => `<option value="${escapeHtml(name)}"></option>`).join("");
  draft.currency.conditions.forEach(cond => pageContent.querySelectorAll(`[data-cur-chipname="${CSS.escape(cond.id)}"]`).forEach(el => { el.textContent = cond.name || "조건"; }));
  draft.members.forEach(member => {
    const box = pageContent.querySelector(`[data-dist-lines="${CSS.escape(member.id)}"]`);
    if (!box || box.contains(document.activeElement)) return;
    const lines = draft.distributions[member.id] || [];
    box.innerHTML = lines.map((line, li) => distLineHtml(member, line, li, "", false)).join("") || `<span class="muted">-</span>`;
  });
  const summary = document.getElementById("reward-summary"); if (summary) summary.innerHTML = rewardSummaryHtml(draft.rewards, draft.distributions);
  const matrix = document.getElementById("reward-matrix"); if (matrix) matrix.innerHTML = rewardMatrixHtml(rewardMatrix(draft.members, draft.distributions, draft.rewards, draft.penalties, draft.memberNotes));
}
function updateCurrencyLive() {
  const draft = state.rewardDraft;
  if (!draft) return;
  const calc = currencyCalc(draft.currency, draft.members, draft.penalties, draft.rewards);
  const box = document.getElementById("currency-summary"); if (box) box.innerHTML = currencySummaryHtml(calc);
  (draft.currency.conditions || []).forEach(cond => {
    const count = pageContent.querySelector(`[data-cur-count="${CSS.escape(cond.id)}"]`); if (count) count.textContent = `${calc.counts[cond.id]}명`;
    const sub = pageContent.querySelector(`[data-cur-sub="${CSS.escape(cond.id)}"]`); if (sub) sub.textContent = fmt(calc.subtotals[cond.id]);
  });
  draft.members.forEach(member => { const cell = pageContent.querySelector(`[data-cur-total="${CSS.escape(member.id)}"]`); if (cell) cell.textContent = calc.per[member.id] ? fmt(calc.per[member.id]) : "-"; });
}

// 저장된 기록 수정: 기록 내용을 작성 화면으로 불러와 고친 뒤 '수정 저장'으로 그 기록을 덮어쓴다(새 기록이 생기지 않음).
// 작성 중이던 내용은 따로 보관했다가 수정이 끝나면 되돌린다.
function cancelRewardEdit() {
  if (!state.rewardEditId) return;
  state.rewardDraft = state.rewardDraftStash || null;
  state.rewardDraftStash = null; state.rewardEditId = null;
}
function rewardPayloadFromDraft(draft) {
  return { ...draft, members: draft.members.map(member => ({ id: member.id, name: String(member.name).trim() })).filter(member => member.name) };
}

function renderRewards() {
  if (state.rewardEditId && state.historySelection.rewards) cancelRewardEdit();
  ensureRewardDraft();
  const draft = state.rewardDraft;
  const selected = getSnapshot("rewards", state.historySelection.rewards);
  const rewardSet = selected?.payload || null;
  const rewards = rewardSet?.rewards || draft.rewards;
  const distributions = rewardSet ? rewardDistributions(rewardSet) : draft.distributions;
  const penalties = rewardSet ? (rewardSet.penalties || {}) : draft.penalties;
  const memberNotes = rewardSet ? (rewardSet.memberNotes || {}) : draft.memberNotes;
  const currency = rewardSet ? (rewardSet.currency || emptyCurrency()) : draft.currency;
  const eventName = String((rewardSet ? rewardEventName(selected) : draft.title) || "").trim();
  const planCount = eventName ? rewardPlanOf(eventName).filter(item => item.memberId).length : 0;
  const members = rewardSet?.members || draft.members;
  const curCalc = currencyCalc(currency, members, penalties, rewards);
  const dis = selected ? "disabled" : "";
  const lineHtml = (member, line, li) => distLineHtml(member, line, li, dis, selected);
  pageContent.innerHTML = `
    <div class="toolbar"><div class="toolbar-left"><label class="field-label">행사 날짜<input class="date-input" type="date" data-reward-field="date" value="${escapeHtml(rewardSet?.date || draft.date)}" ${dis}></label><label class="field-label" style="min-width:190px">이벤트명<input type="text" data-reward-field="title" value="${escapeHtml(rewardSet?.title || draft.title)}" placeholder="예: 점령전" list="reward-events" ${dis}></label><label class="field-label" style="min-width:150px">결과 / 비고<input type="text" data-reward-field="note" value="${escapeHtml(rewardSet?.note ?? draft.note ?? "")}" placeholder="예: 2위" ${dis}></label></div><div class="toolbar-right">${selected ? `<button class="button button-secondary" data-action="back-current" data-kind="rewards">현재 입력으로 돌아가기</button><button class="button button-secondary" data-action="snapshot-current" data-kind="rewards">새 분배 작성</button><button class="button button-secondary" data-action="copy-history" data-kind="rewards">이 기록 불러와 새로 작성</button><button class="button button-primary" data-action="edit-reward" data-id="${selected.id}">수정</button>` : state.rewardEditId ? `<button class="button button-secondary" data-action="add-reward">＋ 총 보상 항목</button><button class="button button-secondary" data-action="cancel-reward-edit">수정 취소</button><button class="button button-primary" data-action="save-reward-edit">수정 저장</button>` : `<button class="button button-secondary" data-action="add-reward">＋ 총 보상 항목</button><button class="button button-secondary" data-action="save-draft">임시저장</button><button class="button button-primary" data-action="save-rewards">분배 기록 저장</button>`}</div></div>
    ${selected ? `<div class="notice" style="margin-bottom:12px">이전 기록 열람 중 · ${escapeHtml(selected.title)}</div>` : state.rewardEditId ? `<div class="notice" style="margin-bottom:12px">기록 수정 중 · 고친 뒤 '수정 저장'을 눌러야 반영됩니다. (작성 중이던 내용은 수정이 끝나면 그대로 돌아옵니다)</div>` : ""}
    <datalist id="reward-events">${[...new Set(state.snapshots.rewards.map(rewardEventName))].map(name => `<option value="${escapeHtml(name)}"></option>`).join("")}</datalist>
    <datalist id="reward-names">${[...new Set(rewards.map(reward => String(reward.name || "").trim()).filter(Boolean))].map(name => `<option value="${escapeHtml(name)}"></option>`).join("")}</datalist>
    <div class="split-layout"><section class="panel"><div class="panel-header"><h2>이벤트 총 보상</h2><span class="chip">${rewards.length}종</span></div><div class="panel-body"><div class="reward-items">${rewards.map((reward, index) => `<div class="reward-line${selected ? "" : " has-give"}"><input type="text" data-reward-index="${index}" data-reward-prop="name" value="${escapeHtml(reward.name)}" placeholder="보상명" ${dis}><input type="number" min="0" data-reward-index="${index}" data-reward-prop="quantity" value="${number(reward.quantity)}" aria-label="수량" ${dis}>${selected ? "" : `<button class="button button-secondary button-small" data-action="give-all" data-index="${index}" title="이 보상을 길드원 전원에게 같은 수량으로 지급">전원 지급</button><button class="button button-danger button-small" data-action="remove-reward" data-index="${index}" aria-label="보상 삭제">×</button>`}</div>`).join("")}</div></div></section>
    <section class="panel"><div class="panel-header"><h2>분배 현황</h2><span class="muted">총 보상 − 길드원별 분배</span></div><div id="reward-summary">${rewardSummaryHtml(rewards, distributions)}</div></section></div>
    ${currencyPanelHtml(currency, members, penalties, rewards, selected)}
    <section class="panel" style="margin-top:14px"><div class="panel-header"><h2>길드원별 분배</h2><span class="chip">${members.length}명</span>${selected ? "" : `<button class="button button-secondary button-small" data-action="add-reward-member">＋ 길드원 추가</button><button class="button button-secondary button-small" data-action="load-reward-members" title="현재 길드원 중 이 목록에 없는 사람을 추가">현재 길드원 불러오기</button>`}<span class="muted">이전 이벤트는 당시 길드원으로 맞춰 추가·제외할 수 있습니다</span></div><div class="table-wrap"><table class="record-table"><thead><tr><th>닉네임</th>${currency.conditions.length ? "<th>재화 조건</th>" : ""}<th>분배 항목 · 수량</th><th>보상 제외</th><th>비고</th>${selected ? "" : "<th></th>"}</tr></thead><tbody>${members.map(member => {
      const lines = distributions[member.id] || [];
      const pen = penalties[member.id] || {};
      return `<tr class="${pen.on ? "pen-row" : ""}"><td class="name-cell">${selected ? escapeHtml(member.name) : `<input type="text" data-rmember-name="${escapeHtml(member.id)}" value="${escapeHtml(member.name)}" placeholder="닉네임" aria-label="닉네임">`}</td>${currency.conditions.length ? `<td class="cur-assign">${currency.conditions.map(cond => `<label class="cur-chip"><input type="checkbox" data-cur-assign="${escapeHtml(member.id)}" data-cur-cid="${escapeHtml(cond.id)}" ${(currency.assign?.[member.id] || []).includes(cond.id) ? "checked" : ""} ${dis}> <span data-cur-chipname="${escapeHtml(cond.id)}">${escapeHtml(cond.name || "조건")}</span></label>`).join("")}<span class="cur-total">= <strong data-cur-total="${escapeHtml(member.id)}">${curCalc.per[member.id] ? fmt(curCalc.per[member.id]) : "-"}</strong></span></td>` : ""}<td><div class="dist-lines" data-dist-lines="${escapeHtml(member.id)}">${lines.map((line, li) => lineHtml(member, line, li)).join("") || `<span class="muted">-</span>`}</div></td><td><label class="pen-label"><input type="checkbox" data-pen-member="${escapeHtml(member.id)}" ${pen.on ? "checked" : ""} ${dis}> 보상 제외</label><input type="text" class="pen-note" data-pen-note="${escapeHtml(member.id)}" value="${escapeHtml(pen.note || "")}" placeholder="사유" ${dis}></td><td><input type="text" class="member-note-input" data-member-note="${escapeHtml(member.id)}" value="${escapeHtml(memberNotes[member.id] || "")}" placeholder="비고" aria-label="${escapeHtml(member.name)} 비고" ${dis}></td>${selected ? "" : `<td><button class="button button-secondary button-small" data-action="add-dist" data-member="${escapeHtml(member.id)}">＋ 항목</button><button class="button button-danger button-small" data-action="remove-reward-member" data-member="${escapeHtml(member.id)}" aria-label="${escapeHtml(member.name)} 제외" title="이 이벤트 당시 없던 길드원이면 제외">×</button></td>`}</tr>`;
    }).join("")}</tbody></table></div></section>
    <section class="panel" style="margin-top:14px"><div class="panel-header"><h2>분배표 (한눈에 보기)</h2><span class="muted">받은 길드원만 · 길드원 × 보상</span></div><div id="reward-matrix">${rewardMatrixHtml(rewardMatrix(members, distributions, rewards, penalties, memberNotes))}</div></section>
    <section class="panel" style="margin-top:14px"><div class="panel-header"><h2>이벤트 메모${eventName ? ` · ${escapeHtml(eventName)}` : ""}</h2><span class="muted">이벤트마다 따로 저장됩니다</span></div><div class="panel-body">${rewardMemoHtml(eventName)}</div></section>
    <section class="panel" style="margin-top:14px"><div class="panel-header"><h2>다음 회차 보상 예정자${eventName ? ` · ${escapeHtml(eventName)}` : ""}</h2>${planCount ? `<span class="chip">${planCount}명</span>` : ""}${!selected && planCount ? `<button class="button button-secondary button-small" data-action="apply-plan" data-event="${escapeHtml(eventName)}">이번 분배에 반영</button>` : ""}<span class="muted">이벤트마다 따로 저장됩니다</span></div><div class="panel-body" data-plan-wrap>${rewardPlanHtml(eventName)}</div></section>
    <section class="panel" style="margin-top:14px"><div class="panel-header"><h3>이벤트별 이전 기록</h3><span class="muted">같은 이벤트 이름끼리 모아 누적해서 봅니다</span></div><div class="panel-body">${rewardHistoryHtml()}</div></section>`;
}

function ensureLotteryDraft() {
  if (!state.lotteryDraft) state.lotteryDraft = { date: dateToday(), title: "", members: state.members.map(member => ({ id: member.id, name: member.name, tickets: number(member.tickets) })), rewards: [{ id: makeId(), boss: "통합", name: "", quantity: 1 }], draws: [], leftovers: [] };
}

function renderLottery() {
  ensureLotteryDraft();
  const draft = state.lotteryDraft;
  const selected = getSnapshot("lottery", state.historySelection.lottery);
  const data = selected?.payload || draft;
  const disabled = selected ? "disabled" : "";
  pageContent.innerHTML = `
    <div class="toolbar"><div class="toolbar-left"><label class="field-label">추첨 날짜<input class="date-input" type="date" data-lottery-field="date" value="${escapeHtml(data.date || dateToday())}" ${disabled}></label><label class="field-label" style="min-width:190px">보스 / 회차명<input type="text" data-lottery-field="title" value="${escapeHtml(data.title || "")}" placeholder="예: 바나냥 통합 추첨" ${disabled}></label></div><div class="toolbar-right">${selected ? `<button class="button button-secondary" data-action="snapshot-current" data-kind="lottery">새 추첨 준비</button><button class="button button-primary" data-action="copy-history" data-kind="lottery">이 기록 불러와 새로 작성</button>` : `<button class="button button-secondary" data-action="add-lottery-reward">＋ 보상 추가</button><button class="button button-secondary" data-action="save-draft">임시저장</button><button class="button button-secondary" data-action="draw">추첨 실행</button><button class="button button-primary" data-action="divide-leftovers">잔여 보상 나누기</button><button class="button button-quiet" data-action="save-lottery">기록 저장</button>`}</div></div>
    ${selected ? `<div class="notice" style="margin-bottom:12px">이전 기록 열람 중 · ${escapeHtml(selected.title)}</div>` : ""}
    <div class="split-layout"><section class="panel"><div class="panel-header"><h2>길드원 추첨권</h2><span class="chip">총 ${data.members.reduce((sum, member) => sum + number(member.tickets), 0)}장</span></div><div class="table-wrap"><table><thead><tr><th>닉네임</th><th>추첨권</th></tr></thead><tbody>${data.members.map((member, index) => `<tr><td class="name-cell">${escapeHtml(member.name)}</td><td><input type="number" min="0" step="1" data-lottery-member="${index}" value="${number(member.tickets)}" ${disabled}></td></tr>`).join("")}</tbody></table></div></section>
    <section class="panel"><div class="panel-header"><h2>보스별 보상</h2><span class="chip">${data.rewards.reduce((sum, item) => sum + number(item.quantity), 0)}개</span></div><div class="panel-body"><div class="reward-items">${data.rewards.map((reward, index) => `<div class="reward-line lottery-reward-line"><input type="text" data-lottery-reward="${index}" data-lottery-reward-prop="boss" value="${escapeHtml(reward.boss || "통합")}" placeholder="보스" aria-label="보스명" ${disabled}><input type="text" data-lottery-reward="${index}" data-lottery-reward-prop="name" value="${escapeHtml(reward.name)}" placeholder="보상명" ${disabled}><input type="number" min="0" step="1" data-lottery-reward="${index}" data-lottery-reward-prop="quantity" value="${number(reward.quantity)}" aria-label="수량" ${disabled}>${selected ? "" : `<button class="button button-danger button-small" data-action="remove-lottery-reward" data-index="${index}" aria-label="보상 삭제">×</button>`}</div>`).join("")}</div></div></section></div>
    <div class="split-layout" style="margin-top:14px"><section class="panel"><div class="panel-header"><h2>추첨 결과</h2><span class="muted">티켓 가중 · 당첨 시 티켓 1장 사용</span></div><div class="panel-body">${data.draws.length ? `<ol class="draw-log">${data.draws.map((draw, index) => `<li><span>${index + 1}. ${escapeHtml(draw.memberName)}</span><strong>${escapeHtml(draw.rewardName)}</strong></li>`).join("")}</ol>` : `<div class="empty-state">추첨을 실행하면 당첨 결과가 여기에 표시됩니다.</div>`}</div></section>
    <section class="panel"><div class="panel-header"><h2>잔여 보상 분배</h2></div><div class="panel-body">${data.leftovers?.length ? `<ul class="draw-log">${data.leftovers.map(item => `<li><span>${escapeHtml(item.memberName)}</span><strong>${escapeHtml(item.rewardName)} × ${item.quantity}</strong></li>`).join("")}</ul>` : `<div class="empty-state">추첨 후 남은 보상을 티켓 보유자에게 나눌 수 있습니다.</div>`}</div></section></div>
    <section class="panel" style="margin-top:14px"><div class="panel-header"><h3>이전 추첨 기록</h3></div><div class="panel-body">${snapshotHistory("lottery")}</div></section>`;
}

function updateStrategyOutput(memberId) {
  const member = state.members.find(item => item.id === memberId);
  const row = pageContent.querySelector(`[data-strategy-row="${CSS.escape(memberId)}"]`);
  if (!member || !row) return;
  const values = scoreMember(member, state.strategyTimes, state.strategyBoss);
  const standbyNow = Boolean(state.strategyTimes[memberId]?.[state.strategyBoss]?.standby);
  row.classList.toggle("standby-row", standbyNow);
  row.querySelector(".name-cell").innerHTML = `${escapeHtml(member.name)}${standbyNow ? ' <span class="standby-badge">오더대기</span>' : ""}`;
  row.querySelector('[data-output="used"]').textContent = formatTime(values.used);
  row.querySelector('[data-output="currentScore"]').textContent = formatNumber(values.currentScore);
  row.querySelector('[data-output="remainTime"]').textContent = `${formatTime(values.remain)} / ${formatTime(values.total)}`;
  row.querySelector('[data-output="remainScore"]').textContent = `${formatNumber(values.remainScore)} / ${formatNumber(values.totalScore)}`;
  const members = state.members;
  const scores = members.map(item => scoreMember(item, state.strategyTimes, state.strategyBoss));
  const metrics = pageContent.querySelectorAll(".metric-value");
  if (metrics.length >= 4) {
    metrics[0].innerHTML = `${formatTime(scores.reduce((sum, item) => sum + item.remain, 0))} <span class="muted">/ ${formatTime(scores.reduce((sum, item) => sum + item.total, 0))}</span>`;
    metrics[1].innerHTML = `${formatNumber(scores.reduce((sum, item) => sum + item.remainScore, 0))} <span class="muted">/ ${formatNumber(scores.reduce((sum, item) => sum + item.totalScore, 0))}</span>`;
    metrics[2].textContent = formatNumber(scores.reduce((sum, item) => sum + item.currentScore, 0));
  }
}

async function saveSettings() {
  await api("/api/manager/settings", {
    method: "PUT",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ members: state.members })
  });
  showToast("참가자 기본정보를 저장했습니다.");
}

async function importKills() {
  const source = await api("/api/manager/guild-members");
  const byName = new Map(source.members.map(member => [member.name, member]));
  let updated = 0;
  let unmatched = 0;
  state.members.forEach(member => {
    const sourceMember = byName.get(member.name.trim());
    if (sourceMember) { member.profileKills = number(sourceMember.profileKills); updated += 1; }
    else unmatched += 1;
  });
  await loadSnapshots("kills");
  const latestKills = state.snapshots.kills[0];
  const rowByName = new Map(), secondsByName = new Map();
  let regionUpdated = 0, timeUpdated = 0;
  if (latestKills) {
    const { rows } = normalizeKillData(latestKills.payload);
    rows.forEach(row => { rowByName.set(row.name.trim(), row); secondsByName.set(row.name.trim(), killRowSeconds(row)); });
    state.members.forEach(member => {
      // 지역별로 더 높을 때만 갱신한다. 지역별 값이 아직 없는 참가자는 기록 값을 그대로 가져온다.
      const row = rowByName.get(member.name.trim());
      if (row && KILL_CATS.some(([key]) => number(row.p[key]) > 0)) {
        const before = member.regions ? memberRegions(member) : null;
        const next = Object.fromEntries(KILL_CATS.map(([key]) => [key, Math.max(before?.[key] ?? 0, number(row.p[key]))]));
        if (!before || KILL_CATS.some(([key]) => next[key] !== before[key])) {
          member.regions = next;
          regionUpdated += 1;
        }
      }
      const seconds = secondsByName.get(member.name.trim());
      if (seconds) { member.totalMin = Math.floor(seconds / 60); member.totalSec = seconds % 60; timeUpdated += 1; }
    });
  }
  await saveSettings();
  state.lastImportAt = new Date().toISOString();
  localStorage.setItem("cathero-manager-last-kills-import", state.lastImportAt);
  renderStrategy();
  showToast(`동기화 완료 · 프로필 갱신 ${updated}명, 매칭 없음 ${unmatched}명 · 지역 격추 갱신 ${regionUpdated}명 · 시간 갱신 ${timeUpdated}명${latestKills ? "" : " (격추 기록 없음)"}`);
}

// 격추 기록 페이지: 길드원 사이트의 프로필 격추를 닉네임이 같은 행에 불러온다 (격전지 전략 계산기의 격추 불러오기와 같은 출처)
async function importKillProfiles() {
  const source = await api("/api/manager/guild-members");
  const byName = new Map(source.members.map(member => [member.name, member]));
  let updated = 0, unmatched = 0;
  state.drafts.kills.rows.forEach(row => {
    const found = byName.get(row.name.trim());
    if (found) { row.p.profile = number(found.profileKills); updated += 1; } else unmatched += 1;
  });
  renderKills();
  showToast(`프로필 격추 불러오기 완료 · 갱신 ${updated}명, 매칭 없음 ${unmatched}명`);
}

async function saveSnapshot(kind, title, payload, date = dateToday(), keepInput = false) {
  const saved = await api("/api/manager/snapshots", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ kind, date, title, payload })
  });
  await loadSnapshots(kind);
  if (keepInput) return;
  state.historySelection[kind] = saved.id;
  await clearDraft(kind);
}

function randomInteger(max) {
  if (max <= 0) return 0;
  const values = new Uint32Array(1);
  crypto.getRandomValues(values);
  return values[0] % max;
}

function drawRewards() {
  const lottery = state.lotteryDraft;
  const rewards = lottery.rewards.flatMap(reward => Array.from({ length: Math.max(0, Math.floor(number(reward.quantity))) }, () => ({ name: `${reward.boss && reward.boss !== "통합" ? `${reward.boss} · ` : ""}${reward.name || "미지정 보상"}` })));
  lottery.draws = [];
  const remainingTickets = lottery.members.map(member => Math.max(0, Math.floor(number(member.tickets))));
  for (const reward of rewards) {
    const total = remainingTickets.reduce((sum, count) => sum + count, 0);
    if (!total) break;
    let ticket = randomInteger(total);
    let winner = 0;
    while (ticket >= remainingTickets[winner]) { ticket -= remainingTickets[winner]; winner += 1; }
    remainingTickets[winner] -= 1;
    lottery.draws.push({ memberName: lottery.members[winner].name, rewardName: reward.name });
  }
  lottery.leftovers = [];
  renderLottery();
  showToast(`추첨 완료 · ${lottery.draws.length}개 당첨`);
}

function divideLeftovers() {
  const lottery = state.lotteryDraft;
  const remainingRewards = new Map(lottery.rewards.map(reward => [`${reward.boss && reward.boss !== "통합" ? `${reward.boss} · ` : ""}${reward.name || "미지정 보상"}`, Math.max(0, Math.floor(number(reward.quantity)))]));
  lottery.draws.forEach(draw => remainingRewards.set(draw.rewardName, Math.max(0, (remainingRewards.get(draw.rewardName) || 0) - 1)));
  const eligible = lottery.members.filter(member => number(member.tickets) > 0);
  if (!eligible.length) return showToast("추첨권을 1장 이상 입력한 길드원이 없습니다.");
  lottery.leftovers = [];
  for (const [rewardName, quantity] of remainingRewards) {
    const base = Math.floor(quantity / eligible.length);
    const shuffled = [...eligible];
    for (let index = shuffled.length - 1; index > 0; index -= 1) {
      const swapIndex = randomInteger(index + 1);
      [shuffled[index], shuffled[swapIndex]] = [shuffled[swapIndex], shuffled[index]];
    }
    const extras = new Set(shuffled.slice(0, quantity % eligible.length).map(member => member.id));
    eligible.forEach(member => {
      const amount = base + (extras.has(member.id) ? 1 : 0);
      if (amount > 0) lottery.leftovers.push({ memberName: member.name, rewardName, quantity: amount });
    });
  }
  renderLottery();
  showToast("잔여 보상을 추첨권 보유자에게 균등 분배했습니다.");
}

// ── 패키지 효율 (입력은 여기서, 계산·표시는 공개 사이트 /package/) ──
const PUBLIC_PACKAGE_URL = "https://cathero-bbo.dami3db0.workers.dev/package/";
function applyPackageData(data) {
  const pkg = state.pkg;
  pkg.unit = String(data?.unit || "");
  pkg.packages = (data?.packages || []).map(pack => ({
    id: pack.id || makeId(), name: pack.name || "", price: pack.price ?? "",
    items: (pack.items || []).map(item => ({ name: item.name || "", qty: item.qty ?? "" }))
  }));
  pkg.itemValues = { ...(data?.itemValues || {}) };
  pkg.currencies = Object.entries(data?.currencies || {}).map(([name, rate]) => ({ name, rate }));
  pkg.exchanges = (data?.exchanges || []).map(rule => ({ from: rule.from || "", to: rule.to || "", fromQty: rule.fromQty ?? "", toQty: rule.toQty ?? "" }));
  pkg.exchangePick = { ...(data?.exchangePick || {}) };
  pkg.hiddenItems = [...(data?.hiddenItems || [])];
  pkg.stepups = (data?.stepups || []).map(stepup => ({ id: stepup.id || makeId(), name: stepup.name || "", steps: (stepup.steps || []).map(step => ({
    name: step.name || "", price: step.price ?? "", count: step.count ?? "",
    items: (step.items || []).map(item => ({ name: item.name || "", qty: item.qty ?? "" })),
    bonus: (step.bonus || []).map(item => ({ name: item.name || "", qty: item.qty ?? "" }))
  })) }));
  pkg.updatedAt = data?.updatedAt || "";
  pkg.dirty = false;
}
function packageItemNames(withDraft = false) {
  const names = new Set();
  const packs = withDraft && state.pkg.draft ? [...state.pkg.packages, state.pkg.draft] : state.pkg.packages;
  packs.forEach(pack => pack.items.forEach(item => { const name = item.name.trim(); if (name) names.add(name); }));
  // 교환으로 받는 아이템(패키지에 없어도 시세를 입력할 수 있게)도 목록에 넣는다.
  state.pkg.exchanges.forEach(rule => { const name = rule.to.trim(); if (name) names.add(name); });
  // 스텝업에 나오는 아이템도 포함한다(시세를 직접 입력할 수 있게).
  const stepPacks = withDraft && state.pkg.stepDraft ? [...state.pkg.stepups, state.pkg.stepDraft] : state.pkg.stepups;
  stepPacks.forEach(stepup => stepup.steps.forEach(step => [...step.items, ...step.bonus].forEach(item => { const name = item.name.trim(); if (name) names.add(name); })));
  return [...names];
}
const newPackageDraft = () => ({ id: makeId(), name: "", price: "", items: [{ name: "", qty: "" }] });
const packageDraftHasContent = () => { const d = state.pkg.draft; return !!d && !!(d.name.trim() || d.price !== "" || d.items.some(item => item.name.trim() || item.qty !== "")); };
function packageSummary(pack) { return pack.items.filter(item => item.name.trim()).map(item => `${escapeHtml(item.name)} ×${escapeHtml(item.qty)}`).join(" · "); }
function packageDraftHtml() {
  const pkg = state.pkg, draft = pkg.draft ||= newPackageDraft(), editing = !!pkg.editingId;
  return `<section class="panel pkg-card" style="margin-top:12px"><div class="panel-header"><h2>${editing ? `패키지 수정 중${draft.name ? ` · ${escapeHtml(draft.name)}` : ""}` : "새 패키지 등록"}</h2></div>
    <div class="panel-body">
      <div class="pkg-card-head">
        <label class="field-label">패키지 이름<input type="text" maxlength="80" data-draft-field="name" value="${escapeHtml(draft.name)}" placeholder="예: 성장 패키지"></label>
        <label class="field-label">가격<input type="number" step="any" min="0" data-draft-field="price" value="${escapeHtml(draft.price)}"></label>
        <div class="pkg-card-actions">
          <button class="button button-primary" data-action="register-package" type="button">${editing ? "수정 완료" : "등록"}</button>
          <button class="button button-secondary" data-action="cancel-draft" type="button">${editing ? "수정 취소" : "비우기"}</button>
        </div>
      </div>
      <div class="pkg-items">${draft.items.map((item, ii) => `
        <div class="pkg-item-row">
          <input type="text" list="pkg-item-names" maxlength="80" data-draft-item="name" data-ii="${ii}" value="${escapeHtml(item.name)}" placeholder="아이템 이름" aria-label="아이템 이름">
          <span class="muted">×</span>
          <input type="number" step="any" min="0" data-draft-item="qty" data-ii="${ii}" value="${escapeHtml(item.qty)}" placeholder="수량" aria-label="수량">
          <button class="button button-quiet button-small" data-action="remove-package-item" data-ii="${ii}" type="button" aria-label="아이템 삭제">✕</button>
        </div>`).join("")}
        <button class="button button-secondary button-small" data-action="add-package-item" type="button">+ 아이템 추가</button>
      </div>
    </div></section>`;
}
function packageListHtml() {
  const pkg = state.pkg, unit = escapeHtml(pkg.unit);
  if (!pkg.showList) return "";
  if (!pkg.packages.length) return `<div class="panel empty-state" style="margin-top:12px">등록된 패키지가 없습니다.</div>`;
  // 이름 순 정렬은 보이는 순서만 바꾼다(저장 순서·수정/복제/삭제 대상은 그대로). 이름이 없는 패키지는 맨 뒤로 보낸다.
  const order = pkg.packages.map((pack, pi) => pi);
  if (pkg.listSort) order.sort((a, b) => {
    const x = pkg.packages[a].name.trim(), y = pkg.packages[b].name.trim();
    if (!x || !y) return (x ? 0 : 1) - (y ? 0 : 1);
    return x.localeCompare(y, "ko") * (pkg.listSort === "asc" ? 1 : -1);
  });
  const mark = pkg.listSort === "asc" ? " ▲" : pkg.listSort === "desc" ? " ▼" : "";
  return `<section class="panel" style="margin-top:12px"><div class="panel-header"><h2>등록된 패키지 전체 목록 (${pkg.packages.length}개)</h2></div>
    <div class="table-wrap"><table class="record-table pkg-list"><thead><tr><th><button class="th-sort" data-action="sort-package-list" type="button" title="이름 순 정렬 (오름차순 → 내림차순 → 해제)">이름${mark || " ↕"}</button></th><th>가격</th><th>구성</th><th></th></tr></thead><tbody>
    ${order.map(pi => [pkg.packages[pi], pi]).map(([pack, pi]) => `<tr class="${pack.id === pkg.editingId ? "row-highlight" : ""}"><td class="name-cell">${escapeHtml(pack.name || "(이름 없음)")}${pack.id === pkg.editingId ? ` <span class="chip">수정 중</span>` : ""}</td><td>${escapeHtml(pack.price)} ${unit}</td><td class="name-cell pkg-list-items">${packageSummary(pack)}</td>
      <td class="pkg-list-actions"><button class="button button-secondary button-small" data-action="edit-package" data-pi="${pi}" type="button">수정</button>
      <button class="button button-secondary button-small" data-action="copy-package" data-pi="${pi}" type="button">복제</button>
      <button class="button button-danger button-small" data-action="remove-package" data-pi="${pi}" type="button">삭제</button></td></tr>`).join("")}
    </tbody></table></div></section>`;
}
const packageCurrencyNames = () => new Set(state.pkg.currencies.map(coin => coin.name.trim()).filter(Boolean));
function packageCurrenciesHtml() {
  const pkg = state.pkg, unit = escapeHtml(pkg.unit || "가격 단위");
  return `${pkg.currencies.map((coin, ci) => `
    <div class="pkg-coin-row">
      <input type="text" list="pkg-item-names" maxlength="80" data-pkg-coin="name" data-ci="${ci}" value="${escapeHtml(coin.name)}" placeholder="재화 이름 (예: 검은 보석)" aria-label="재화 이름">
      <span class="muted">1개 =</span>
      <input type="number" step="any" min="0" data-pkg-coin="rate" data-ci="${ci}" value="${escapeHtml(coin.rate)}" placeholder="환산값" aria-label="1개당 환산값">
      <span class="muted">${unit}</span>
      <button class="button button-quiet button-small" data-action="remove-package-coin" data-ci="${ci}" type="button" aria-label="재화 삭제">✕</button>
    </div>`).join("")}
    <button class="button button-secondary button-small" data-action="add-package-coin" type="button">+ 재화 추가</button>`;
}
function packageExchangePicksHtml() {
  const pkg = state.pkg;
  const froms = [...new Set(pkg.exchanges.map(rule => rule.from.trim()).filter(Boolean))].filter(from => pkg.exchanges.filter(rule => rule.from.trim() === from && rule.to.trim()).length > 1);
  return `${froms.map(from => `<label class="field-label pkg-pick">${escapeHtml(from)}의 가치 기준
      <select data-pkg-pick="${escapeHtml(from)}"><option value="">자동 (가장 값어치 높은 교환)</option>${[...new Set(pkg.exchanges.filter(rule => rule.from.trim() === from && rule.to.trim()).map(rule => rule.to.trim()))].map(to => `<option value="${escapeHtml(to)}" ${pkg.exchangePick[from] === to ? "selected" : ""}>${escapeHtml(to)}</option>`).join("")}</select></label>`).join("")}`;
}

function packageExchangesHtml() {
  const pkg = state.pkg;
  return `${pkg.exchanges.map((rule, ei) => `
    <div class="pkg-coin-row pkg-exchange-row">
      <input type="text" list="pkg-item-names" maxlength="80" data-pkg-ex="from" data-ei="${ei}" value="${escapeHtml(rule.from)}" placeholder="가진 아이템 (예: A)" aria-label="가진 아이템">
      <input type="number" step="any" min="0" data-pkg-ex="fromQty" data-ei="${ei}" value="${escapeHtml(rule.fromQty)}" placeholder="수량" aria-label="가진 수량">
      <span class="muted">개 →</span>
      <input type="text" list="pkg-item-names" maxlength="80" data-pkg-ex="to" data-ei="${ei}" value="${escapeHtml(rule.to)}" placeholder="바꿀 아이템" aria-label="바꿀 아이템">
      <input type="number" step="any" min="0" data-pkg-ex="toQty" data-ei="${ei}" value="${escapeHtml(rule.toQty)}" placeholder="수량" aria-label="바꿀 수량">
      <span class="muted">개</span>
      <button class="button button-quiet button-small" data-action="remove-package-exchange" data-ei="${ei}" type="button" aria-label="교환 규칙 삭제">✕</button>
    </div>`).join("")}
<button class="button button-secondary button-small" data-action="add-package-exchange" type="button">+ 교환 규칙 추가</button>
    <div id="pkg-pick-box">${packageExchangePicksHtml()}</div>`;
}
function packageValuesHtml() {
  const coins = packageCurrencyNames();
  const names = packageItemNames().filter(name => !coins.has(name));
  if (!names.length) return `<div class="empty-state">패키지에 아이템을 입력하면 여기에 나타납니다.</div>`;
  return `<div class="pkg-values">${names.map(name => `<label class="field-label"><span>${escapeHtml(name)}</span>
    <input type="number" step="any" min="0" data-pkg-value="${escapeHtml(name)}" value="${escapeHtml(state.pkg.itemValues[name] ?? "")}" placeholder="자동 계산"></label>`).join("")}</div>`;
}
function packageShowHtml() {
  const coins = packageCurrencyNames();
  const names = packageItemNames().filter(name => !coins.has(name));
  if (!names.length) return `<div class="empty-state">패키지에 아이템을 입력하면 여기에 나타납니다.</div>`;
  return `<div class="pkg-values">${names.map(name => `<label class="pkg-show"><input type="checkbox" data-pkg-show="${escapeHtml(name)}" ${state.pkg.hiddenItems.includes(name) ? "" : "checked"}> <span>${escapeHtml(name)}</span></label>`).join("")}</div>`;
}
function packageStatusText() {
  const pkg = state.pkg;
  if (pkg.saving) return "저장 중...";
  if (pkg.dirty) return "저장하지 않은 변경이 있습니다.";
  return pkg.updatedAt ? `저장됨 · ${formatKst(pkg.updatedAt)}` : "아직 저장된 내용이 없습니다.";
}

// ── 스텝업: 단계마다 패키지를 정해진 횟수만큼 사면 보너스 아이템을 더 준다 ──
const newStepRow = () => ({ name: "", price: "", count: "1", items: [{ name: "", qty: "" }], bonus: [{ name: "", qty: "" }] });
const newStepupDraft = () => ({ id: makeId(), name: "", steps: [newStepRow()] });
const stepupDraftHasContent = () => { const d = state.pkg.stepDraft; return !!d && !!(d.name.trim() || d.steps.some(step => step.name.trim() || step.price !== "" || [...step.items, ...step.bonus].some(item => item.name.trim() || item.qty !== ""))); };
function stepItemRowsHtml(step, si, kind) {
  return step[kind].map((item, ii) => `
        <div class="pkg-item-row">
          <input type="text" list="pkg-item-names" maxlength="80" data-su-item="name" data-si="${si}" data-kind="${kind}" data-ii="${ii}" value="${escapeHtml(item.name)}" placeholder="아이템 이름" aria-label="아이템 이름">
          <span class="muted">×</span>
          <input type="number" step="any" min="0" data-su-item="qty" data-si="${si}" data-kind="${kind}" data-ii="${ii}" value="${escapeHtml(item.qty)}" placeholder="수량" aria-label="수량">
          <button class="button button-quiet button-small" data-action="remove-step-item" data-si="${si}" data-kind="${kind}" data-ii="${ii}" type="button" aria-label="아이템 삭제">✕</button>
        </div>`).join("");
}
function stepupDraftHtml() {
  const pkg = state.pkg, draft = pkg.stepDraft ||= newStepupDraft(), editing = !!pkg.stepEditingId;
  return `<section class="panel pkg-card stepup-card" style="margin-top:12px"><div class="panel-header"><h2>${editing ? `스텝업 수정 중${draft.name ? ` · ${escapeHtml(draft.name)}` : ""}` : "새 스텝업 등록"}</h2></div>
    <div class="panel-body">
      <div class="pkg-card-head">
        <label class="field-label">스텝업명<input type="text" maxlength="80" data-su-field="name" value="${escapeHtml(draft.name)}" placeholder="예: A 아이템 스텝업 (겨울)"></label>
        <span></span>
        <div class="pkg-card-actions">
          <button class="button button-primary" data-action="register-stepup" type="button">${editing ? "수정 완료" : "등록"}</button>
          <button class="button button-secondary" data-action="cancel-stepup" type="button">${editing ? "수정 취소" : "비우기"}</button>
        </div>
      </div>
      ${draft.steps.map((step, si) => `
      <div class="step-box">
        <div class="step-head"><strong>${si + 1}단계</strong>
          <label class="field-label">패키지 이름(선택)<input type="text" maxlength="80" data-su-step="name" data-si="${si}" value="${escapeHtml(step.name)}"></label>
          <label class="field-label">가격(1개)<input type="number" step="any" min="0" data-su-step="price" data-si="${si}" value="${escapeHtml(step.price)}"></label>
          <label class="field-label">구매 횟수<input type="number" step="any" min="0" data-su-step="count" data-si="${si}" value="${escapeHtml(step.count)}"></label>
          <button class="button button-quiet button-small" data-action="remove-step" data-si="${si}" type="button" ${draft.steps.length < 2 ? "disabled" : ""}>단계 삭제</button>
        </div>
        <div class="step-cols">
          <div><div class="step-sub">패키지 1개의 구성</div><div class="pkg-items">${stepItemRowsHtml(step, si, "items")}
            <button class="button button-secondary button-small" data-action="add-step-item" data-si="${si}" data-kind="items" type="button">+ 아이템 추가</button></div></div>
          <div><div class="step-sub">이 단계를 채우면 추가로 받는 보너스</div><div class="pkg-items">${stepItemRowsHtml(step, si, "bonus")}
            <button class="button button-secondary button-small" data-action="add-step-item" data-si="${si}" data-kind="bonus" type="button">+ 보너스 추가</button></div></div>
        </div>
      </div>`).join("")}
      <button class="button button-secondary" data-action="add-step" type="button" style="margin-top:10px">+ 단계 추가</button>
    </div></section>`;
}
function stepupDetailHtml(stepup, unit) {
  const list = items => items.length ? items.map(item => `<b>${escapeHtml(item.name)}</b> ${escapeHtml(formatNumber(number(item.qty)))}개`).join(" + ") : "-";
  let cumCost = 0;
  const rows = stepup.steps.map((step, index) => {
    const count = number(step.count) || 1, cost = number(step.price) * count;
    cumCost += cost;
    return `<tr><td>${index + 1}단계${step.name ? `<br><small class="muted">${escapeHtml(step.name)}</small>` : ""}</td>
      <td>${escapeHtml(formatNumber(number(step.price)))} ${unit} × ${escapeHtml(formatNumber(count))}</td>
      <td>${escapeHtml(formatNumber(cost))} ${unit}</td><td>${escapeHtml(formatNumber(cumCost))} ${unit}</td>
      <td class="left">${list(step.items.filter(item => item.name.trim()))}</td>
      <td class="left">${list(step.bonus.filter(item => item.name.trim()))}</td></tr>`;
  }).join("");
  return `<table class="record-table pkg-step-table"><thead><tr><th>단계</th><th>가격 × 횟수</th><th>단계 비용</th><th>누적 비용</th><th>패키지 구성 (1개당)</th><th>보너스</th></tr></thead><tbody>${rows}</tbody></table>`;
}
function stepupListHtml() {
  const pkg = state.pkg, unit = escapeHtml(pkg.unit);
  if (!pkg.showStepList) return "";
  if (!pkg.stepups.length) return `<div class="panel empty-state" style="margin-top:12px">등록된 스텝업이 없습니다.</div>`;
  return `<section class="panel" style="margin-top:12px"><div class="panel-header"><h2>등록된 스텝업 전체 목록 (${pkg.stepups.length}개)</h2></div>
    <div class="table-wrap"><table class="record-table pkg-list"><thead><tr><th>스텝업명</th><th>단계</th><th>총 비용</th><th></th></tr></thead><tbody>
    ${pkg.stepups.map((stepup, ui) => `<tr class="${stepup.id === pkg.stepEditingId ? "row-highlight" : ""}"><td class="name-cell">${escapeHtml(stepup.name || "(이름 없음)")}${stepup.id === pkg.stepEditingId ? ` <span class="chip">수정 중</span>` : ""}</td>
      <td>${stepup.steps.length}단계</td><td>${escapeHtml(formatNumber(stepup.steps.reduce((sum, step) => sum + number(step.price) * (number(step.count) || 1), 0)))} ${unit}</td>
      <td class="pkg-list-actions"><button class="button button-secondary button-small" data-action="toggle-stepup-detail" data-ui="${ui}" type="button">${pkg.openSteps.includes(stepup.id) ? "접기" : "펼치기"}</button>
      <button class="button button-secondary button-small" data-action="edit-stepup" data-ui="${ui}" type="button">수정</button>
      <button class="button button-secondary button-small" data-action="copy-stepup" data-ui="${ui}" type="button">복제</button>
      <button class="button button-danger button-small" data-action="remove-stepup" data-ui="${ui}" type="button">삭제</button></td></tr>${pkg.openSteps.includes(stepup.id) ? `<tr class="pkg-step-detail"><td colspan="4">${stepupDetailHtml(stepup, unit)}</td></tr>` : ""}`).join("")}
    </tbody></table></div></section>`;
}
function renderPackages() {
  const pkg = state.pkg;
  pageContent.innerHTML = `
    <section class="panel"><div class="panel-body">
      <div class="toolbar"><div class="toolbar-left">
        <label class="field-label pkg-unit">가격 단위<input type="text" maxlength="10" data-pkg-unit value="${escapeHtml(pkg.unit)}" placeholder="원, 다이아 등"></label>
      </div><div class="toolbar-right">
        <span class="muted" id="pkg-status">${packageStatusText()}</span>
        <a class="button button-secondary" href="${PUBLIC_PACKAGE_URL}" target="_blank" rel="noopener">공개 페이지 열기 ↗</a>
        <button class="button button-secondary" data-action="toggle-stepup-list" type="button">${pkg.showStepList ? "스텝업 목록 닫기" : `스텝업 목록 (${pkg.stepups.length})`}</button>
        <button class="button button-secondary" data-action="toggle-package-list" type="button">${pkg.showList ? "목록 닫기" : `전체 목록 보기 (${pkg.packages.length})`}</button>
        <button class="button button-primary" data-action="save-packages" type="button" ${pkg.saving ? "disabled" : ""}>저장</button>
      </div></div>
      <div class="pkg-coin-block"><div class="pkg-coin-title"><strong>게임 내 재화 환산 (선택)</strong></div>
        <div class="pkg-coins" id="pkg-coins-box">${packageCurrenciesHtml()}</div></div>
      <div class="pkg-coin-block"><div class="pkg-coin-title"><strong>아이템 교환 규칙 (선택)</strong></div>
        <div class="pkg-coins" id="pkg-exchange-box">${packageExchangesHtml()}</div></div>
    </div></section>
    <datalist id="pkg-item-names">${packageItemNames(true).map(name => `<option value="${escapeHtml(name)}"></option>`).join("")}</datalist>
    ${packageListHtml()}
    ${packageDraftHtml()}
    ${stepupListHtml()}
    ${stepupDraftHtml()}
    <section class="panel" style="margin-top:12px"><div class="panel-header"><h2>아이템 기준 개당 가치 (선택)</h2><span class="muted">비워 두면 가장 싼 단가로 자동 계산합니다. 시세를 알면 직접 입력하세요.</span></div>
      <div class="panel-body" id="pkg-values-box">${packageValuesHtml()}</div></section>
    <section class="panel" style="margin-top:12px"><div class="panel-header"><h2>공개 페이지에 보여줄 아이템</h2><span class="muted">'선택한 아이템 기준 추천'에 나타낼 아이템입니다. 체크 해제한 아이템은 선택 버튼에서 빠집니다.</span></div>
      <div class="panel-body" id="pkg-show-box">${packageShowHtml()}</div></section>
    <section class="panel" style="margin-top:12px"><div class="panel-header"><h2>계산 결과 미리보기</h2><span class="muted">저장한 내용이 공개 페이지에 보이는 모습입니다.</span></div>
      <iframe class="pkg-preview" id="pkg-preview" title="공개 페이지 미리보기" src="${PUBLIC_PACKAGE_URL}?v=${pkg.previewKey}"></iframe></section>`;
}
function markPackagesDirty() {
  state.pkg.dirty = true;
  const status = document.querySelector("#pkg-status");
  if (status) status.textContent = packageStatusText();
}
function refreshPackageNames() {
  const list = document.querySelector("#pkg-item-names");
  if (list) list.innerHTML = packageItemNames(true).map(name => `<option value="${escapeHtml(name)}"></option>`).join("");
  const box = document.querySelector("#pkg-values-box");
  if (box) box.innerHTML = packageValuesHtml();
  const showBox = document.querySelector("#pkg-show-box");
  if (showBox) showBox.innerHTML = packageShowHtml();
}
async function savePackages() {
  const pkg = state.pkg;
  if (pkg.saving) return;
  const names = new Set(packageItemNames());
  const currencies = {};
  for (const coin of pkg.currencies) if (coin.name.trim() && coin.rate !== "" && coin.rate != null) currencies[coin.name.trim()] = number(coin.rate);
  const exchanges = pkg.exchanges.filter(rule => rule.from.trim() && rule.to.trim()).map(rule => ({ from: rule.from.trim(), to: rule.to.trim(), fromQty: number(rule.fromQty), toQty: number(rule.toQty) }));
  const exchangePick = {};
  for (const [from, to] of Object.entries(pkg.exchangePick)) if (to && exchanges.some(rule => rule.from === from && rule.to === to)) exchangePick[from] = to;
  const itemValues = {};
  for (const [name, value] of Object.entries(pkg.itemValues)) if (names.has(name) && !(name in currencies) && value !== "" && value != null) itemValues[name] = number(value);
  const hiddenItems = pkg.hiddenItems.filter(name => names.has(name) && !(name in currencies));
  pkg.saving = true;
  const status = document.querySelector("#pkg-status");
  if (status) status.textContent = packageStatusText();
  try {
    const saved = await api("/api/manager/packages", {
      method: "PUT", headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ unit: pkg.unit, hiddenItems, itemValues, currencies, exchanges, exchangePick, stepups: pkg.stepups.map(stepup => ({ id: stepup.id, name: stepup.name, steps: stepup.steps.map(step => ({
        name: step.name, price: number(step.price), count: number(step.count),
        items: step.items.filter(item => item.name.trim() && number(item.qty) > 0).map(item => ({ name: item.name.trim(), qty: number(item.qty) })),
        bonus: step.bonus.filter(item => item.name.trim() && number(item.qty) > 0).map(item => ({ name: item.name.trim(), qty: number(item.qty) }))
      })) })), packages: pkg.packages.map(pack => ({
        id: pack.id, name: pack.name, price: number(pack.price),
        items: pack.items.filter(item => item.name.trim() || number(item.qty)).map(item => ({ name: item.name, qty: number(item.qty) }))
      })) })
    });
    pkg.itemValues = itemValues;
    pkg.exchangePick = exchangePick;
    pkg.hiddenItems = hiddenItems;
    pkg.updatedAt = saved.updatedAt || pkg.updatedAt;
    pkg.dirty = false;
    pkg.previewKey += 1;
    showToast("저장했습니다. 공개 페이지에 반영됩니다.");
  } catch (error) {
    showToast(`저장하지 못했습니다: ${error.message}`);
  } finally {
    pkg.saving = false;
    if (state.page === "packages") {
      const frame = document.querySelector("#pkg-preview");
      if (frame && !pkg.dirty) frame.src = `${PUBLIC_PACKAGE_URL}?v=${pkg.previewKey}`;
      if (document.querySelector("#pkg-status")) document.querySelector("#pkg-status").textContent = packageStatusText();
      const saveButton = document.querySelector('[data-action="save-packages"]');
      if (saveButton) saveButton.disabled = false;
    }
  }
}
pageContent.addEventListener("input", event => {
  const target = event.target;
  if (state.page !== "packages") return;
  const pkg = state.pkg;
  if (target.dataset.pkgUnit !== undefined) { pkg.unit = target.value; markPackagesDirty(); }
  else if (target.dataset.draftField) { if (pkg.draft) pkg.draft[target.dataset.draftField] = target.value; }
  else if (target.dataset.draftItem) { const item = pkg.draft?.items[Number(target.dataset.ii)]; if (item) item[target.dataset.draftItem] = target.value; }
  else if (target.dataset.pkgCoin) { const coin = pkg.currencies[Number(target.dataset.ci)]; if (coin) { coin[target.dataset.pkgCoin] = target.value; markPackagesDirty(); } }
  else if (target.dataset.suField) { if (pkg.stepDraft) pkg.stepDraft[target.dataset.suField] = target.value; }
  else if (target.dataset.suStep) { const step = pkg.stepDraft?.steps[Number(target.dataset.si)]; if (step) step[target.dataset.suStep] = target.value; }
  else if (target.dataset.suItem) { const item = pkg.stepDraft?.steps[Number(target.dataset.si)]?.[target.dataset.kind]?.[Number(target.dataset.ii)]; if (item) item[target.dataset.suItem] = target.value; }
  else if (target.dataset.pkgEx) { const rule = pkg.exchanges[Number(target.dataset.ei)]; if (rule) { rule[target.dataset.pkgEx] = target.value; markPackagesDirty(); } }
  else if (target.dataset.pkgPick !== undefined) { if (target.value) pkg.exchangePick[target.dataset.pkgPick] = target.value; else delete pkg.exchangePick[target.dataset.pkgPick]; markPackagesDirty(); }
  else if (target.dataset.pkgShow !== undefined) { const name = target.dataset.pkgShow; pkg.hiddenItems = pkg.hiddenItems.filter(n => n !== name); if (!target.checked) pkg.hiddenItems.push(name); markPackagesDirty(); }
  else if (target.dataset.pkgValue !== undefined) { pkg.itemValues[target.dataset.pkgValue] = target.value; markPackagesDirty(); }
});
// 아이템 이름을 다 입력(포커스 이동)한 뒤에 목록·기준 가치 칸을 갱신한다. 입력 중에 다시 그리면 커서가 사라진다.
pageContent.addEventListener("change", event => {
  if (state.page === "packages" && (event.target.dataset.draftItem === "name" || event.target.dataset.pkgCoin === "name" || event.target.dataset.suItem === "name")) refreshPackageNames();
  if (state.page === "packages" && (event.target.dataset.pkgEx === "from" || event.target.dataset.pkgEx === "to")) { const box = document.querySelector("#pkg-pick-box"); if (box) box.innerHTML = packageExchangePicksHtml(); refreshPackageNames(); }
});
window.addEventListener("beforeunload", event => { if (state.pkg.dirty || packageDraftHasContent() || stepupDraftHasContent()) { event.preventDefault(); event.returnValue = ""; } });

document.addEventListener("click", async event => {
  if (event.target.closest('[data-action="cancel-admin"]')) {
    document.querySelector("#admin-dialog").close("cancel");
    return;
  }
  const nav = event.target.closest("[data-page]");
  if (nav) return setPage(nav.dataset.page);
  const button = event.target.closest("[data-action]");
  if (!button) return;
  const action = button.dataset.action;
  try {
    if (action === "toggle-stepup-detail") {
      const id = state.pkg.stepups[Number(button.dataset.ui)]?.id;
      if (id) state.pkg.openSteps = state.pkg.openSteps.includes(id) ? state.pkg.openSteps.filter(x => x !== id) : [...state.pkg.openSteps, id];
      renderPackages(); return;
    }
    if (action === "toggle-stepup-list") { state.pkg.showStepList = !state.pkg.showStepList; renderPackages(); return; }
    if (action === "add-step") { state.pkg.stepDraft.steps.push(newStepRow()); renderPackages(); return; }
    if (action === "remove-step") { const steps = state.pkg.stepDraft.steps; if (steps.length > 1) steps.splice(Number(button.dataset.si), 1); renderPackages(); return; }
    if (action === "add-step-item") { state.pkg.stepDraft.steps[Number(button.dataset.si)]?.[button.dataset.kind]?.push({ name: "", qty: "" }); renderPackages(); return; }
    if (action === "remove-step-item") {
      const list = state.pkg.stepDraft.steps[Number(button.dataset.si)]?.[button.dataset.kind];
      if (list) { if (list.length > 1) list.splice(Number(button.dataset.ii), 1); else list[0] = { name: "", qty: "" }; }
      renderPackages(); return;
    }
    if (action === "register-stepup") {
      const pkg = state.pkg, draft = pkg.stepDraft;
      const clean = list => list.filter(item => item.name.trim() && number(item.qty) > 0).map(item => ({ name: item.name.trim(), qty: number(item.qty) }));
      const steps = draft.steps.map(step => ({ name: step.name.trim(), price: number(step.price), count: number(step.count) || 1, items: clean(step.items), bonus: clean(step.bonus) }))
        .filter(step => step.price > 0 || step.items.length || step.bonus.length);
      if (!draft.name.trim()) return showToast("스텝업명을 입력해 주세요.");
      if (!steps.length) return showToast("단계를 하나 이상 입력해 주세요.");
      if (steps.some(step => !(step.price > 0))) return showToast("모든 단계에 가격을 입력해 주세요.");
      if (steps.some(step => !step.items.length && !step.bonus.length)) return showToast("각 단계에 패키지 구성이나 보너스를 입력해 주세요.");
      const stepup = { id: draft.id, name: draft.name.trim(), steps };
      const index = pkg.stepups.findIndex(item => item.id === pkg.stepEditingId);
      if (pkg.stepEditingId && index >= 0) pkg.stepups[index] = stepup; else pkg.stepups.push(stepup);
      const wasEditing = !!pkg.stepEditingId;
      pkg.stepDraft = newStepupDraft(); pkg.stepEditingId = null; pkg.dirty = true;
      renderPackages();
      await savePackages();
      if (!pkg.dirty) showToast(wasEditing ? "스텝업을 수정했습니다." : "스텝업을 등록했습니다.");
      return;
    }
    if (action === "cancel-stepup") {
      if (stepupDraftHasContent() && !state.pkg.stepEditingId && !window.confirm("입력한 내용을 비울까요?")) return;
      state.pkg.stepDraft = newStepupDraft(); state.pkg.stepEditingId = null; renderPackages(); return;
    }
    if (action === "edit-stepup") {
      const pkg = state.pkg, source = pkg.stepups[Number(button.dataset.ui)];
      if (!source) return;
      if (stepupDraftHasContent() && !window.confirm("입력 중인 내용이 사라집니다. 이 스텝업을 수정할까요?")) return;
      pkg.stepDraft = structuredClone(source); pkg.stepEditingId = source.id;
      renderPackages(); document.querySelector(".stepup-card")?.scrollIntoView({ behavior: "smooth", block: "start" }); return;
    }
    if (action === "copy-stepup") {
      const pkg = state.pkg, source = pkg.stepups[Number(button.dataset.ui)];
      if (source) { pkg.stepups.splice(Number(button.dataset.ui) + 1, 0, { ...structuredClone(source), id: makeId(), name: source.name ? `${source.name} (복사)` : "" }); pkg.dirty = true; renderPackages(); await savePackages(); }
      return;
    }
    if (action === "remove-stepup") {
      const pkg = state.pkg, source = pkg.stepups[Number(button.dataset.ui)];
      if (source && window.confirm(`'${source.name || "(이름 없음)"}' 스텝업을 삭제할까요?`)) {
        pkg.stepups.splice(Number(button.dataset.ui), 1);
        if (pkg.stepEditingId === source.id) { pkg.stepDraft = newStepupDraft(); pkg.stepEditingId = null; }
        pkg.dirty = true; renderPackages(); await savePackages();
      }
      return;
    }
    if (action === "sort-package-list") { const pkg = state.pkg; pkg.listSort = pkg.listSort === null ? "asc" : pkg.listSort === "asc" ? "desc" : null; renderPackages(); return; }
    if (action === "toggle-package-list") { state.pkg.showList = !state.pkg.showList; renderPackages(); return; }
    if (action === "register-package") {
      const pkg = state.pkg, draft = pkg.draft;
      const items = draft.items.filter(item => item.name.trim() && number(item.qty) > 0).map(item => ({ name: item.name.trim(), qty: number(item.qty) }));
      if (!draft.name.trim()) return showToast("패키지 이름을 입력해 주세요.");
      if (!(number(draft.price) > 0)) return showToast("가격을 입력해 주세요.");
      if (!items.length) return showToast("아이템 이름과 수량을 하나 이상 입력해 주세요.");
      const pack = { id: draft.id, name: draft.name.trim(), price: number(draft.price), items };
      const index = pkg.packages.findIndex(item => item.id === pkg.editingId);
      if (pkg.editingId && index >= 0) pkg.packages[index] = pack; else pkg.packages.push(pack);
      const wasEditing = !!pkg.editingId;
      pkg.draft = newPackageDraft(); pkg.editingId = null; pkg.dirty = true;
      renderPackages();
      await savePackages();
      if (!pkg.dirty) showToast(wasEditing ? "수정했습니다." : "등록했습니다.");
      return;
    }
    if (action === "cancel-draft") {
      if (packageDraftHasContent() && !state.pkg.editingId && !window.confirm("입력한 내용을 비울까요?")) return;
      state.pkg.draft = newPackageDraft(); state.pkg.editingId = null; renderPackages(); return;
    }
    if (action === "edit-package") {
      const pkg = state.pkg, source = pkg.packages[Number(button.dataset.pi)];
      if (!source) return;
      if (packageDraftHasContent() && !window.confirm("입력 중인 내용이 사라집니다. 이 패키지를 수정할까요?")) return;
      pkg.draft = structuredClone(source); pkg.editingId = source.id;
      renderPackages(); document.querySelector(".pkg-card")?.scrollIntoView({ behavior: "smooth", block: "start" }); return;
    }
    if (action === "copy-package") {
      const pkg = state.pkg, source = pkg.packages[Number(button.dataset.pi)];
      if (source) { pkg.packages.splice(Number(button.dataset.pi) + 1, 0, { ...structuredClone(source), id: makeId(), name: source.name ? `${source.name} (복사)` : "" }); pkg.dirty = true; renderPackages(); await savePackages(); }
      return;
    }
    if (action === "remove-package") {
      const pkg = state.pkg, source = pkg.packages[Number(button.dataset.pi)];
      if (source && window.confirm(`'${source.name || "(이름 없음)"}' 패키지를 삭제할까요?`)) {
        pkg.packages.splice(Number(button.dataset.pi), 1);
        if (pkg.editingId === source.id) { pkg.draft = newPackageDraft(); pkg.editingId = null; }
        pkg.dirty = true; renderPackages(); await savePackages();
      }
      return;
    }
    if (action === "add-package-item") { state.pkg.draft.items.push({ name: "", qty: "" }); renderPackages(); return; }
    if (action === "remove-package-item") {
      const items = state.pkg.draft.items;
      if (items.length > 1) items.splice(Number(button.dataset.ii), 1); else items[0] = { name: "", qty: "" };
      renderPackages(); return;
    }
    if (action === "add-package-exchange") { state.pkg.exchanges.push({ from: "", to: "", fromQty: "", toQty: "" }); markPackagesDirty(); renderPackages(); return; }
    if (action === "remove-package-exchange") { state.pkg.exchanges.splice(Number(button.dataset.ei), 1); markPackagesDirty(); renderPackages(); return; }
    if (action === "add-package-coin") { state.pkg.currencies.push({ name: "", rate: "" }); markPackagesDirty(); renderPackages(); return; }
    if (action === "remove-package-coin") { state.pkg.currencies.splice(Number(button.dataset.ci), 1); markPackagesDirty(); renderPackages(); return; }
    if (action === "save-packages") { await savePackages(); return; }
    if (action === "copy-absent") {
      await copyText(absentSummaryText(state.strategyView));
      showToast("미참 결과를 복사했습니다.");
    }
    if (action === "sort-strategy") {
      const key = button.dataset.key, cur = state.strategySort;
      state.strategySort = !cur || cur.key !== key ? { key, dir: "asc" } : cur.dir === "asc" ? { key, dir: "desc" } : null;
      localStorage.setItem("cathero-manager-strategy-sort", JSON.stringify(state.strategySort));
      renderStrategy();
    }
    if (action === "toggle-silver") {
      state.rivalDraft.silver = button.checked; renderRivals(); return;
    }
    if (action === "add-strategy-boss") {
      if (state.strategyBossCount >= MAX_BOSSES) return;
      state.strategyBossCount += 1; state.strategyBoss = state.strategyBossCount; renderStrategy(); return;
    }
    if (action === "remove-strategy-boss") {
      const last = state.strategyBossCount;
      if (last <= MIN_BOSSES) return;
      const used = state.members.some(member => { const t = state.strategyTimes[member.id]?.[last]; return t && (number(t.min) * 60 + number(t.sec) >= 1 || t.standby); });
      if (used) return showToast(`B${last}에 입력된 시간·오더대기가 있어 삭제할 수 없습니다. 먼저 비워 주세요.`);
      state.members.forEach(member => { delete state.strategyTimes[member.id]?.[last]; });
      delete state.strategyRegions[last];
      state.strategyBossCount -= 1;
      if (state.strategyBoss === last) state.strategyBoss = state.strategyBossCount;
      renderStrategy(); return;
    }
    if (action === "select-boss") { state.strategyBoss = button.dataset.boss === "mob" ? "mob" : Number(button.dataset.boss); renderStrategy(); }
    if (action === "add-member") {
      state.members.push(normalizeMember({ id: makeId(), name: "새 참가자", totalMin: 20 }, state.members.length));
      renderStrategy();
    }
    if (action === "remove-member") {
      const memberId = button.dataset.member;
      state.members = state.members.filter(member => member.id !== memberId);
      delete state.strategyTimes[memberId];
      await saveSettings();
      renderStrategy();
      showToast("참가자를 목록에서 제외하고 저장했습니다.");
    }
    if (action === "save-settings") await saveSettings();
    if (action === "save-draft") await saveDraftNow();
    if (action === "import-kills") await importKills();
    if (action === "save-strategy") {
      await saveSettings();
      const date = pageContent.querySelector("#strategy-date").value || dateToday();
      const payload = { members: state.members, boss: state.strategyBoss, times: state.strategyTimes, regions: state.strategyRegions, bossCount: state.strategyBossCount };
      await saveSnapshot("strategy", date, payload, date);
      showToast("전략표를 날짜 기록으로 저장했습니다. 새로 작성하려면 '새 기록 작성'을 누르세요.");
    }
    if (action === "new-strategy") {
      if (!window.confirm("입력 중인 보스 시간과 오더대기를 초기화하고 새로 작성합니다. 계속할까요?")) return;
      state.strategyTimes = {};
      state.strategyBoss = 1;
      state.strategyRegions = {};
      state.strategyBossCount = MIN_BOSSES;
      try { await putDraft("strategy", { boss: 1, times: {}, regions: {}, bossCount: MIN_BOSSES }); } catch { /* 다음 임시저장 때 덮어쓴다 */ }
      renderStrategy(); showToast("새 전략표를 작성할 수 있습니다.");
    }
    if (action === "back-current") { state.historySelection[button.dataset.kind] = null; render(); }
    if (action === "strategy-current") { state.strategyView = null; renderStrategy(); }
    if (action === "open-history") {
      const snapshot = getSnapshot(button.dataset.kind, button.dataset.id);
      if (snapshot?.kind === "strategy") { state.strategyView = snapshot; state.strategyBoss = snapshot.payload.boss || 1; }
      else state.historySelection[button.dataset.kind] = snapshot?.id || null;
      render();
    }
    if (action === "copy-history") {
      const kind = button.dataset.kind;
      const source = kind === "strategy" ? state.strategyView : getSnapshot(kind, state.historySelection[kind]);
      if (!source) return;
      if (kind === "strategy" && !window.confirm("현재 입력 중인 전략표를 이 기록의 내용으로 바꿉니다. 계속할까요?")) return;
      const payload = structuredClone(source.payload);
      if (kind === "strategy") {
        state.strategyTimes = payload.times || {};
        state.strategyBoss = payload.boss || 1;
        state.strategyRegions = bossRegionsFrom(payload);
        state.strategyBossCount = clampBossCount(payload.bossCount);
        state.strategyView = null;
      } else {
        if (kind === "attendance") {
          const latest = state.snapshots.attendance[0] ? normalizeAttendanceRows(state.snapshots.attendance[0].payload) : [];
          const rows = normalizeAttendanceRows(payload).map(row => withAttendancePrev(row, latest));
          state.drafts.attendance = { rows, _ready: true, _date: dateToday() };
        } else if (kind === "kills") {
          state.drafts.kills = { ...normalizeKillData(payload), _ready: true, _date: dateToday() };
        } else {
          setDraft(kind, { ...payload, date: dateToday() });
        }
        state.historySelection[kind] = null;
      }
      render();
      showToast("이전 기록을 불러왔습니다. 수정한 뒤 저장하면 새 기록으로 저장됩니다.");
    }
    if (action === "snapshot-current") { state.historySelection[button.dataset.kind] = null; if (button.dataset.kind === "rewards") state.rewardDraft = null; if (button.dataset.kind === "lottery") state.lotteryDraft = null; if (button.dataset.kind === "rivals") { state.rivalDraft = null; clearDraft("rivals"); } if (button.dataset.kind === "attendance" || button.dataset.kind === "kills") state.drafts[button.dataset.kind]._ready = false; render(); }
    if (action === "rename-history") {
      const kind = button.dataset.kind, snap = getSnapshot(kind, button.dataset.id);
      const next = prompt("기록 제목을 입력하세요.", snap?.title || "");
      if (next === null) return;
      const title = next.trim();
      if (!title) { showToast("제목을 비울 수 없습니다."); return; }
      await api(`/api/manager/snapshots/${button.dataset.id}?kind=${kind}`, { method: "PATCH", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ title }) });
      await loadSnapshots(kind);
      if (kind === "strategy" && state.strategyView) state.strategyView = getSnapshot("strategy", state.strategyView.id) || state.strategyView;
      render(); showToast("제목을 수정했습니다.");
    }
    if (action === "delete-history") {
      await adminDelete(`/api/manager/snapshots/${button.dataset.id}?kind=${state.page}`);
      await loadSnapshots(state.page);
      state.historySelection[state.page] = null;
      render(); showToast("기록을 삭제했습니다.");
    }
    if (action === "save-member-snapshot") {
      const kind = button.dataset.kind;
      const date = pageContent.querySelector('[data-field="record-date"]').value || dateToday();
      const draft = state.drafts[kind];
      const payload = kind === "attendance" ? { version: 2, rows: draft.rows } : { version: 3, server: draft.server, tiers: draft.tiers, rows: draft.rows };
      await saveSnapshot(kind, `${kind === "attendance" ? "회명표" : "격추"} · ${date}`, payload, date);
      draft._ready = false; delete draft._date; render(); showToast("날짜 기록을 저장했습니다.");
    }
    if (action === "move-row") {
      const rows = state.drafts[button.dataset.kind].rows;
      const from = Number(button.dataset.index);
      const to = from + Number(button.dataset.dir);
      if (to >= 0 && to < rows.length) { [rows[from], rows[to]] = [rows[to], rows[from]]; render(); }
    }
    if (action === "tv-sort") {
      const cfg = tvCfg(button.dataset.table), col = button.dataset.col;
      const first = col === "group" || col === "name" ? 1 : -1;
      if (!cfg.sort || cfg.sort.col !== col) cfg.sort = { col, dir: first };
      else if (cfg.sort.dir === first) cfg.sort = { col, dir: -first };
      else cfg.sort = null;
      tvSave(); render();
    }
    if (action === "tv-move") {
      const table = button.dataset.table, cfg = tvCfg(table), key = button.dataset.key;
      const all = (tvLast[table] || []).slice();
      const a = all.indexOf(key), b = a + Number(button.dataset.dir);
      if (a < 0 || b < 0 || b >= all.length) return;
      [all[a], all[b]] = [all[b], all[a]];
      cfg.order = all; cfg.sort = null;
      tvSave(); render();
    }
    if (action === "tv-col-panel") { const t = button.dataset.table; tvOpen[t] = !tvOpen[t]; render(); }
    if (action === "tv-col-hide") { const cfg = tvCfg(button.dataset.table), id = button.dataset.col; if (cfg.colHidden[id]) delete cfg.colHidden[id]; else cfg.colHidden[id] = true; tvSave(); render(); }
    if (action === "tv-col-move") {
      const t = button.dataset.table, cfg = tvCfg(t), ids = (tvCols[t] || []).slice(), a = ids.indexOf(button.dataset.col), b = a + Number(button.dataset.dir);
      if (a < 0 || b < 0 || b >= ids.length) return;
      [ids[a], ids[b]] = [ids[b], ids[a]];
      cfg.colOrder = ids; tvSave(); render();
    }
    if (action === "tv-col-reset") { const cfg = tvCfg(button.dataset.table); cfg.colOrder = []; cfg.colHidden = {}; tvSave(); render(); }
    if (action === "toggle-highlight") {
      const row = state.drafts[button.dataset.kind].rows[Number(button.dataset.index)];
      if (row) { row.highlight = !row.highlight; render(); }
    }
    if (action === "toggle-rival-fold") {
      const k = `${button.dataset.scope}:${button.dataset.key}`;
      if (state.rivalFolded[k]) delete state.rivalFolded[k]; else state.rivalFolded[k] = true;
      try { localStorage.setItem("cathero-manager-rival-folded", JSON.stringify(state.rivalFolded)); } catch { /* 저장 불가 시 무시 */ }
      renderRivals();
    }
    if (action === "add-attendance-member") {
      state.drafts.attendance.rows.push({ id: makeId(), name: "", hit: 0, evade: 0, deal: "", deck: "", highlight: false, group: "", hasPrev: false, prevHit: 0, prevEvade: 0, prevDeal: "" });
      renderAttendance();
    }
    if (action === "remove-attendance-member") {
      const index = Number(button.dataset.index), row = state.drafts.attendance.rows[index];
      if (row && window.confirm(`${row.name || "이 길드원"}을(를) 회명표에서 제외할까요?`)) { state.drafts.attendance.rows.splice(index, 1); renderAttendance(); }
    }
    if (action === "import-kill-profiles") await importKillProfiles();
    if (action === "add-kill-member") {
      state.drafts.kills.rows.push(normalizeKillRow({ name: "", p: {} }));
      renderKills();
    }
    if (action === "remove-kill-member") {
      const index = Number(button.dataset.index), row = state.drafts.kills.rows[index];
      if (row && window.confirm(`${row.name || "이 길드원"}을(를) 격추 기록에서 제외할까요?`)) { state.drafts.kills.rows.splice(index, 1); renderKills(); }
    }
    if (action === "run-rival-ocr") await runRivalOcr();
    if (action === "swap-rival-boss") {
      const guild = state.rivalDraft.guilds[Number(button.dataset.guild)];
      if (guild) { swapRivalBosses(guild, Number(button.dataset.boss)); syncAllRivalAutoExtras(state.rivalDraft); renderRivals(); }
      return;
    }
    if (action === "add-rival-guild") { state.rivalDraft.guilds.push(newRivalGuild()); renderRivals(); }
    if (action === "remove-rival-guild") { state.rivalDraft.guilds.splice(Number(button.dataset.guild), 1); renderRivals(); }
    if (action === "apply-rival-estimate" || action === "clear-rival-estimate") {
      const snapshot = getSnapshot("rivals", state.historySelection.rivals);
      const data = rivalData(), guild = data.guilds[Number(button.dataset.guild)];
      if (!guild) return;
      if (action === "apply-rival-estimate") { syncAllRivalAutoExtras(data); applyRivalEstimate(guild, data); } else clearRivalEstimate(guild);
      if (snapshot) { // 이전 기록은 서버에 바로 저장한다.
        await api(`/api/manager/snapshots/${snapshot.id}?kind=rivals`, { method: "PATCH", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ payload: data }) });
        await loadSnapshots("rivals");
      }
      renderRivals();
      showToast(action === "apply-rival-estimate" ? (snapshot ? "격추점 예상을 요약표에 적용하고 기록에 저장했습니다." : "격추점 예상을 요약표에 적용했습니다.") : (snapshot ? "요약표의 격추점 표시를 해제하고 기록에 저장했습니다." : "요약표의 격추점 표시를 해제했습니다."));
      return;
    }
    if (action === "sort-rival-members") {
      const guild = state.rivalDraft.guilds[Number(button.dataset.guild)];
      if (!guild) return;
      const cmp = (x, y) => { const nx = String(x.name || "").trim(), ny = String(y.name || "").trim(); return !nx - !ny || nx.localeCompare(ny, "ko"); };
      const sorted = [...guild.members].sort(cmp);
      const already = sorted.every((member, index) => member === guild.members[index]);
      guild.members = already ? [...sorted].reverse().sort((x, y) => (!String(x.name || "").trim() - !String(y.name || "").trim())) : sorted;
      renderRivals(); return;
    }
    if (action === "sort-rival-sum") {
      state.rivalSumSort = state.rivalSumSort === null ? "desc" : state.rivalSumSort === "desc" ? "asc" : null;
      renderRivals(); return;
    }
    if (action === "move-rival-guild") {
      const guilds = state.rivalDraft.guilds, from = Number(button.dataset.guild), to = from + Number(button.dataset.dir);
      if (!guilds[from] || !guilds[to]) return;
      [guilds[from], guilds[to]] = [guilds[to], guilds[from]];
      // 길드별 표 보기 설정(정렬·순서)은 표 이름에 길드 번호가 들어 있어 함께 맞바꾼다.
      const a = `rival:${from}`, b = `rival:${to}`, tmp = tvStore[a];
      if (tvStore[b]) tvStore[a] = tvStore[b]; else delete tvStore[a];
      if (tmp) tvStore[b] = tmp; else delete tvStore[b];
      renderRivals(); return;
    }
    if (action === "add-rival-boss") {
      const guild = state.rivalDraft.guilds[Number(button.dataset.guild)];
      if (guild && clampBossCount(guild.bossCount) < MAX_BOSSES) { guild.bossCount = clampBossCount(guild.bossCount) + 1; renderRivals(); }
      return;
    }
    if (action === "remove-rival-boss") {
      const guild = state.rivalDraft.guilds[Number(button.dataset.guild)];
      const last = guild ? clampBossCount(guild.bossCount) : 0;
      if (!guild || last <= MIN_BOSSES) return;
      if (guild.members.some(member => rivalScore(member, last) > 0)) return showToast(`B${last}에 입력된 점수가 있어 삭제할 수 없습니다. 먼저 비워 주세요.`);
      guild.members.forEach(member => { delete member.scores?.[last]; });
      ["bossRegions", "bossLevels", "bossNames"].forEach(key => { if (guild[key]) delete guild[key][last]; });
      guild.bossCount = last - 1; renderRivals(); return;
    }
    if (action === "add-rival-member") { state.rivalDraft.guilds[Number(button.dataset.guild)].members.push(newRivalMember()); renderRivals(); }
    if (action === "remove-rival-member") { state.rivalDraft.guilds[Number(button.dataset.guild)].members.splice(Number(button.dataset.member), 1); renderRivals(); }
    if (action === "save-rivals") {
      const date = state.rivalDraft.date || dateToday();
      const payload = structuredClone(state.rivalDraft);
      await saveSnapshot("rivals", state.rivalDraft.title.trim() || `타길드 ${state.rivalDraft.silver ? "은격" : "균격"} · ${date}`, payload, date, true);
      // 저장 후에도 입력을 유지하도록 현재 입력을 임시저장에도 남긴다 (다른 페이지 이동·새로고침해도 입력 화면 유지)
      state.historySelection.rivals = null;
      try { await putDraft("rivals", state.rivalDraft); sync.saved.rivals = JSON.stringify(state.rivalDraft); } catch { /* 다음 임시저장 때 덮어쓴다 */ }
      renderRivals();
      showToast("타길드 격전지 기록을 저장했습니다. 새로 작성하려면 '새 기록 작성'을 누르세요.");
    }
    if (action === "add-plan") { (state.rewardPlans[button.dataset.event] ||= []).push({ id: makeId(), memberId: "", name: "", note: "" }); saveRewardPlans(); renderRewards(); }
    if (action === "remove-plan") { state.rewardPlans[button.dataset.event]?.splice(Number(button.dataset.index), 1); saveRewardPlans(); renderRewards(); }
    if (action === "clear-plan") { if (!window.confirm("이 이벤트의 예정자를 모두 비울까요?")) return; delete state.rewardPlans[button.dataset.event]; saveRewardPlans(); renderRewards(); }
    if (action === "apply-plan") {
      const target = item => state.rewardDraft.members.find(member => member.id === item.memberId) || state.rewardDraft.members.find(member => member.name === item.name);
      const items = rewardPlanOf(button.dataset.event).filter(item => item.memberId && target(item));
      if (!items.length) { showToast("반영할 예정자가 없습니다. (이 이벤트 길드원 목록에 없을 수 있습니다)"); return; }
      items.forEach(item => { const lines = (state.rewardDraft.distributions[target(item).id] ||= []); lines.push({ item: item.note || "", qty: 1 }); });
      renderRewards(); showToast(`예정자 ${items.length}명을 분배에 반영했습니다. 항목·수량을 확인해 주세요.`);
    }
    if (action === "give-all") {
      const draft = state.rewardDraft, reward = draft.rewards[Number(button.dataset.index)];
      const name = String(reward?.name || "").trim();
      if (!name) { showToast("보상명을 먼저 입력해 주세요."); return; }
      const roster = draft.members;
      const eligible = roster.filter(member => !draft.penalties[member.id]?.on).length;
      const suggestion = eligible ? Math.max(1, Math.floor(number(reward.quantity) / eligible)) : 1;
      const input = window.prompt(`${name}을(를) 길드원 ${roster.filter(member => !draft.penalties[member.id]?.on).length}명(보상 제외 체크한 사람은 빠짐)에게 1인당 몇 개씩 지급할까요?`, String(suggestion));
      if (input === null) return;
      const qty = number(input);
      if (qty <= 0) { showToast("1 이상의 수량을 입력해 주세요."); return; }
      const targets = roster.filter(member => !draft.penalties[member.id]?.on);
      const skipped = roster.length - targets.length;
      targets.forEach(member => {
        const lines = (draft.distributions[member.id] ||= []);
        const found = lines.find(line => String(line.item || "").trim() === name);
        if (found) found.qty = qty; else lines.push({ item: name, qty });
      });
      renderRewards(); if (skipped) showToast(`보상 제외 ${skipped}명은 지급에서 뺐습니다.`);
    }
    if (action === "add-cur-cond") { state.rewardDraft.currency.conditions.push({ id: makeId(), name: "", amount: 0 }); renderRewards(); }
    if (action === "remove-cur-cond") {
      const cur = state.rewardDraft.currency, cid = button.dataset.cid;
      cur.conditions = cur.conditions.filter(cond => cond.id !== cid);
      Object.keys(cur.assign).forEach(id => { cur.assign[id] = cur.assign[id].filter(x => x !== cid); });
      syncCurrencyLines(state.rewardDraft); renderRewards();
    }
    if (action === "cur-cond-all" || action === "cur-cond-none") {
      const draft = state.rewardDraft, cid = button.dataset.cid;
      draft.members.forEach(member => {
        const list = (draft.currency.assign[member.id] ||= []);
        const has = list.includes(cid);
        if (action === "cur-cond-all" && !has && !draft.penalties[member.id]?.on) list.push(cid);
        if (action === "cur-cond-none" && has) draft.currency.assign[member.id] = list.filter(x => x !== cid);
      });
      syncCurrencyLines(draft); renderRewards();
    }
    if (action === "add-reward-member") { state.rewardDraft.members.push({ id: makeId(), name: "" }); renderRewards(); }
    if (action === "load-reward-members") {
      const draft = state.rewardDraft, have = new Set(draft.members.map(member => String(member.name).trim()));
      const missing = state.members.filter(member => !have.has(String(member.name).trim()));
      missing.forEach(member => draft.members.push({ id: member.id, name: member.name }));
      renderRewards(); showToast(missing.length ? `현재 길드원 ${missing.length}명을 추가했습니다.` : "추가할 길드원이 없습니다.");
    }
    if (action === "remove-reward-member") {
      const draft = state.rewardDraft, id = button.dataset.member, member = draft.members.find(item => item.id === id);
      const has = (draft.distributions[id] || []).length || draft.penalties[id]?.on;
      if (has && !window.confirm(`${member?.name || "이 길드원"}의 분배·보상 제외 기록도 함께 지웁니다. 계속할까요?`)) return;
      draft.members = draft.members.filter(item => item.id !== id);
      delete draft.distributions[id]; delete draft.penalties[id]; delete draft.memberNotes[id]; delete draft.currency.assign[id];
      renderRewards();
    }
    if (action === "add-dist") { const d = state.rewardDraft.distributions; (d[button.dataset.member] ||= []).push({ item: "", qty: 1 }); renderRewards(); }
    if (action === "remove-dist") { const list = state.rewardDraft.distributions[button.dataset.member]; if (list) list.splice(Number(button.dataset.index), 1); renderRewards(); }
    if (action === "add-reward") { state.rewardDraft.rewards.push({ id: makeId(), name: "", quantity: 1 }); renderRewards(); }
    if (action === "remove-reward") { state.rewardDraft.rewards.splice(Number(button.dataset.index), 1); renderRewards(); }
    if (action === "edit-reward") {
      const snap = getSnapshot("rewards", button.dataset.id);
      if (!snap) return;
      if (!state.rewardEditId) state.rewardDraftStash = state.rewardDraft;
      state.rewardEditId = snap.id;
      state.rewardDraft = { ...structuredClone(snap.payload), date: snap.date };
      state.historySelection.rewards = null;
      state.page = "rewards";
      document.querySelectorAll(".nav-item").forEach(item => item.classList.toggle("active", item.dataset.page === "rewards"));
      render(); showToast("기록 수정 중입니다. 고친 뒤 '수정 저장'을 눌러 주세요.");
    }
    if (action === "cancel-reward-edit") { cancelRewardEdit(); renderRewards(); }
    if (action === "save-reward-edit") {
      const draft = state.rewardDraft, id = state.rewardEditId;
      if (!id) return;
      const date = draft.date || dateToday();
      const title = `${draft.title || "이벤트 분배"}${draft.note ? ` · ${draft.note}` : ""}`;
      await api(`/api/manager/snapshots/${id}?kind=rewards`, { method: "PATCH", headers: { "Content-Type": "application/json" }, body: JSON.stringify({ title, date, payload: rewardPayloadFromDraft(draft) }) });
      await loadSnapshots("rewards");
      cancelRewardEdit();
      state.historySelection.rewards = id;
      renderRewards(); showToast("기록을 수정했습니다.");
    }
    if (action === "save-rewards") {
      const date = state.rewardDraft.date || dateToday();
      const payload = { ...state.rewardDraft, members: state.rewardDraft.members.map(member => ({ id: member.id, name: String(member.name).trim() })).filter(member => member.name) };
      await saveSnapshot("rewards", `${state.rewardDraft.title || "이벤트 분배"}${state.rewardDraft.note ? ` · ${state.rewardDraft.note}` : ""}`, payload, date);
      state.rewardDraft = null; renderRewards(); showToast("이벤트 분배 내역을 저장했습니다.");
    }
    if (action === "add-lottery-reward") { state.lotteryDraft.rewards.push({ id: makeId(), boss: "통합", name: "", quantity: 1 }); renderLottery(); }
    if (action === "remove-lottery-reward") { state.lotteryDraft.rewards.splice(Number(button.dataset.index), 1); renderLottery(); }
    if (action === "draw") drawRewards();
    if (action === "divide-leftovers") divideLeftovers();
    if (action === "save-lottery") {
      const date = state.lotteryDraft.date || dateToday();
      const payload = structuredClone(state.lotteryDraft);
      await saveSnapshot("lottery", state.lotteryDraft.title || `보스 추첨 · ${date}`, payload, date);
      state.lotteryDraft = null; renderLottery(); showToast("추첨 결과를 저장했습니다.");
    }
  } catch (error) { showToast(error.message); }
});

document.addEventListener("input", event => {
  const target = event.target;
  if (target.dataset.member && target.dataset.prop) {
    const member = state.members.find(item => item.id === target.dataset.member);
    if (member) {
      if (target.dataset.prop === "totalSeconds") { const sec = number(target.value); member.totalMin = Math.floor(sec / 60); member.totalSec = sec % 60; }
      else if (target.dataset.prop === "region") member.regions = { ...memberRegions(member), [target.dataset.region]: number(target.value) };
      else member[target.dataset.prop] = target.dataset.prop === "name" ? target.value : number(target.value);
      if (target.dataset.prop === "name") {
        const navChip = pageContent.querySelector(`[data-strategy-row="${CSS.escape(member.id)}"] .name-cell`);
        if (navChip) navChip.dataset.name = member.name;
      }
      updateStrategyOutput(member.id);
    }
  }
  if (target.dataset.strategyRegion) {
    const boss = target.dataset.strategyRegion;
    if (target.value) state.strategyRegions[boss] = target.value;
    else delete state.strategyRegions[boss];
    renderStrategy();
  }
  if (target.dataset.member && target.dataset.time) {
    const id = target.dataset.member;
    state.strategyTimes[id] ||= {};
    state.strategyTimes[id][target.dataset.boss] ||= { min: 0, sec: 0 };
    state.strategyTimes[id][target.dataset.boss][target.dataset.time] = number(target.value);
    updateStrategyOutput(id);
  }
  if (target.dataset.attRow !== undefined) {
    const row = state.drafts.attendance.rows[Number(target.dataset.attRow)];
    if (row) {
      row[target.dataset.attProp] = ["deck", "deal"].includes(target.dataset.attProp) ? target.value : number(target.value);
      updateAttendanceRow(Number(target.dataset.attRow));
    }
  }
  if (target.dataset.attName !== undefined) {
    const index = Number(target.dataset.attName), row = state.drafts.attendance.rows[index];
    if (row) {
      row.name = target.value;
      const latest = state.snapshots.attendance[0] ? normalizeAttendanceRows(state.snapshots.attendance[0].payload) : [];
      Object.assign(row, withAttendancePrev(row, latest));
      updateAttendanceRow(index);
    }
  }
  if (target.dataset.killName !== undefined) {
    const row = state.drafts.kills.rows[Number(target.dataset.killName)];
    if (row) {
      row.name = target.value;
      const cell = pageContent.querySelector(`[data-kill-name-cell="${target.dataset.killName}"]`);
      if (cell) cell.textContent = target.value;
      updateKillsOutputs();
    }
  }
  if (target.dataset.killSeconds !== undefined) {
    const row = state.drafts.kills.rows[Number(target.dataset.killSeconds)];
    if (row) { row.seconds = number(target.value); updateKillsOutputs(); }
  }
  if (target.dataset.killRow !== undefined) {
    const row = state.drafts.kills.rows[Number(target.dataset.killRow)];
    if (row) {
      row.p[target.dataset.killProp] = number(target.value);
      updateKillsOutputs();
    }
  }
  if (target.dataset.killServer) {
    state.drafts.kills.server = number(target.value);
    updateKillsOutputs();
  }
  if (target.dataset.killTier !== undefined) {
    state.drafts.kills.tiers[Number(target.dataset.killTier)].need = number(target.value);
    updateKillsOutputs();
  }
  if (target.dataset.rivalField) state.rivalDraft[target.dataset.rivalField] = target.value;
  if (target.dataset.rivalRegion) {
    state.rivalDraft.bossRegions ||= {};
    state.rivalDraft.bossRegions[target.dataset.rivalRegion] = target.value;
    refreshRivalBossInfo(target.dataset.rivalRegion);
    updateRivalOutputs();
  }
  if (target.dataset.silverRegion || target.dataset.silverLevel) {
    const [gi, boss] = String(target.dataset.silverRegion || target.dataset.silverLevel).split(":");
    const guild = state.rivalDraft.guilds[Number(gi)];
    if (guild) {
      if (target.dataset.silverRegion) (guild.bossRegions ||= {})[boss] = target.value;
      else (guild.bossLevels ||= {})[boss] = target.value === "" ? "" : number(target.value);
      pageContent.querySelectorAll(`[data-silver-info="${gi}:${boss}"]`).forEach(el => { el.textContent = rivalBossInfo(guild.bossRegions?.[boss], guild.bossLevels?.[boss], guild.bossNames?.[boss]); });
      if (target.dataset.silverRegion) updateRivalOutputs();
    }
  }
  if (target.dataset.rivalLevel) {
    const boss = target.dataset.rivalLevel;
    (state.rivalDraft.bossLevels ||= {})[boss] = target.value === "" ? "" : number(target.value);
    refreshRivalBossInfo(boss);
  }
  if (target.dataset.rivalGuild !== undefined) {
    const guild = rivalData().guilds[Number(target.dataset.rivalGuild)];
    if (guild && target.dataset.rivalMember === undefined) guild[target.dataset.rivalProp] = target.value;
    if (guild && target.dataset.rivalMember !== undefined) {
      const member = guild.members[Number(target.dataset.rivalMember)];
      if (target.dataset.rivalExtra) { member.extraText = target.value; updateRivalOutputs(); }
      else if (target.dataset.rivalPick !== undefined) { (member.picks ||= {})[RIVAL_REGIONS[Number(target.dataset.rivalPick)]] = Number(target.value) || null; updateRivalOutputs(); }
      else if (target.dataset.rivalManualkill) { member.manualKill = target.value === "" ? "" : number(target.value); updateRivalOutputs(); }
      else if (target.dataset.rivalSummary) { member.summaryPick = target.value; updateRivalOutputs(); }
      else if (target.dataset.rivalSeconds) { member.seconds = number(target.value); updateRivalOutputs(); }
      else if (target.dataset.rivalBoss) { member.scores[target.dataset.rivalBoss] = number(target.value); updateRivalOutputs(); }
      else { member[target.dataset.rivalProp] = target.value; updateRivalOutputs(); }
    }
  }
  if (target.dataset.rewardField) state.rewardDraft[target.dataset.rewardField] = target.value;
  if (state.page === "rewards" && !state.historySelection.rewards && (target.dataset.rewardIndex !== undefined || target.dataset.distMember || target.dataset.penMember || target.dataset.penNote || target.dataset.memberNote !== undefined || target.dataset.rmemberName !== undefined)) {
    queueMicrotask(() => refreshRewardLive(target.dataset.rewardIndex !== undefined));
  }
  if (target.dataset.rewardIndex !== undefined) {
    const reward = state.rewardDraft.rewards[Number(target.dataset.rewardIndex)];
    if (reward) reward[target.dataset.rewardProp] = target.dataset.rewardProp === "quantity" ? number(target.value) : target.value;
  }
  if (target.dataset.planEvent !== undefined && target.dataset.planIndex !== undefined) {
    const item = state.rewardPlans[target.dataset.planEvent]?.[Number(target.dataset.planIndex)];
    if (item) {
      if (target.dataset.planProp === "member") { item.memberId = target.value; item.name = state.members.find(member => member.id === target.value)?.name || ""; }
      else item.note = target.value;
      saveRewardPlans();
    }
  }
  if (target.dataset.attGroup !== undefined) {
    const row = state.drafts.attendance.rows[Number(target.dataset.attGroup)];
    if (row) {
      row.group = attGroupOf(target.value);
      const tr = target.closest("tr");
      if (tr) { tr.className = tr.className.replace(/\s*grp-\d/g, ""); if (row.group) tr.classList.add(`grp-${ATT_GROUPS.indexOf(row.group) + 1}`); }
    }
  }
  if (target.dataset.memoEvent !== undefined) {
    const event = target.dataset.memoEvent;
    if (target.value.trim()) state.rewardMemos[event] = target.value; else delete state.rewardMemos[event];
    saveRewardPlans();
  }
  if (target.dataset.curItem !== undefined) { state.rewardDraft.currency.item = target.value; refreshRewardLive(true); }
  if (target.dataset.curCond !== undefined) {
    const cond = state.rewardDraft.currency.conditions.find(item => item.id === target.dataset.curCond);
    if (cond) { if (target.dataset.curProp === "amount") cond.amount = number(target.value); else cond.name = target.value; refreshRewardLive(true); }
  }
  if (target.dataset.curAssign !== undefined) {
    const cur = state.rewardDraft.currency, list = (cur.assign[target.dataset.curAssign] ||= []), cid = target.dataset.curCid;
    cur.assign[target.dataset.curAssign] = target.checked ? [...new Set([...list, cid])] : list.filter(x => x !== cid);
    refreshRewardLive(true);
  }
  if (target.dataset.memberNote !== undefined) state.rewardDraft.memberNotes[target.dataset.memberNote] = target.value;
  if (target.dataset.rmemberName !== undefined) {
    const member = state.rewardDraft.members.find(item => item.id === target.dataset.rmemberName);
    if (member) member.name = target.value;
  }
  if (target.dataset.penMember || target.dataset.penNote) {
    const id = target.dataset.penMember || target.dataset.penNote;
    const pen = (state.rewardDraft.penalties[id] ||= { on: false, note: "" });
    if (target.dataset.penMember) { pen.on = target.checked; queueMicrotask(() => refreshRewardLive(true)); target.closest("tr")?.classList.toggle("pen-row", pen.on); }
    else pen.note = target.value;
  }
  if (target.dataset.distMember) {
    const list = state.rewardDraft.distributions[target.dataset.distMember];
    const line = list?.[Number(target.dataset.distIndex)];
    if (line) line[target.dataset.distProp] = target.dataset.distProp === "qty" ? number(target.value) : target.value;
  }
  if (target.dataset.lotteryField) state.lotteryDraft[target.dataset.lotteryField] = target.value;
  if (target.dataset.lotteryMember !== undefined) state.lotteryDraft.members[Number(target.dataset.lotteryMember)].tickets = number(target.value);
  if (target.dataset.lotteryReward !== undefined) {
    const reward = state.lotteryDraft.rewards[Number(target.dataset.lotteryReward)];
    if (reward) reward[target.dataset.lotteryRewardProp] = target.dataset.lotteryRewardProp === "quantity" ? number(target.value) : target.value;
  }
});

document.addEventListener("change", event => {
  const standbyId = event.target.dataset?.standbyMember;
  if (standbyId) {
    const boss = event.target.dataset.boss;
    state.strategyTimes[standbyId] ||= {};
    state.strategyTimes[standbyId][boss] ||= { min: 0, sec: 0 };
    if (event.target.checked) state.strategyTimes[standbyId][boss].standby = true;
    else delete state.strategyTimes[standbyId][boss].standby;
    updateStrategyOutput(standbyId);
    return;
  }
  if (event.target.id === "strategy-date") return;
  if (event.target.dataset.action === "open-history") return;
});

document.querySelector("#page-content").addEventListener("change", event => {
  const target = event.target;
  if (target.dataset?.ocrField) state.rivalOcr[target.dataset.ocrField] = target.value;
  if (target.matches("[data-field='record-date']")) state.drafts[state.page]._date = target.value;
  if (target.matches("[data-action='open-history']")) return;
});

initialize();