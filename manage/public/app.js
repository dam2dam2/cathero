const pages = {
  strategy: ["BATTLEFIELD", "격전지 전략 계산기", "참가자별 기본정보와 보스 시간을 입력하고 날짜별 전략을 기록합니다. 점수 계산: (100 + 프로필 격추 + 지역 격추 + 6) × 1.09 × 10 × 초. 길드원 이름이 일치하면 격전지 막타 분배 계산기의 프로필 점수를 프로필 격추에 반영합니다."],
  attendance: ["GUILD LOG", "회명표 기록", "길드원별 회명 정보를 날짜별로 기록하고 이전 기록을 조회합니다."],
  kills: ["GUILD LOG", "격추 기록", "길드원별 격추 수를 날짜별로 남기고 변화를 확인합니다."],
  rewards: ["EVENTS", "이벤트 보상 분배", "이벤트별 보상 항목과 길드원별 분배 수량을 기록합니다."],
  lottery: ["BOSS REWARDS", "보스 통합추첨기", "추첨권 가중 추첨을 진행하고 남은 보상을 나눕니다."]
};
const snapshotKinds = ["strategy", "attendance", "kills", "rewards", "lottery"];
const pageContent = document.querySelector("#page-content");
const state = {
  page: "strategy", members: [], strategyTimes: {}, strategyBoss: 1, strategyView: null,
  basicInfoOpen: false,
  lastImportAt: localStorage.getItem("cathero-manager-last-kills-import") || "",
  snapshots: Object.fromEntries(snapshotKinds.map(kind => [kind, []])),
  historySelection: {}, drafts: { attendance: {}, kills: {} },
  rewardDraft: null, lotteryDraft: null, toastTimer: null
};

const dateToday = () => new Date().toLocaleDateString("sv-SE");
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
    tickets: number(member.tickets)
  };
}

async function loadSnapshots(kind) {
  state.snapshots[kind] = await api(`/api/manager/snapshots?kind=${kind}`);
}

async function initialize() {
  document.querySelector("#today-label").textContent = new Date().toLocaleDateString("ko-KR", { year: "numeric", month: "long", day: "numeric" });
  try {
    const config = await api("/api/manager/settings");
    if (config?.members?.length) {
      state.members = config.members.map(normalizeMember);
    } else {
      const source = await api("/api/manager/guild-members");
      state.members = source.members.map((member, index) => normalizeMember({ ...member, id: `guild-${index}-${member.name}`, totalMin: 20 }, index));
    }
    await Promise.all(snapshotKinds.map(loadSnapshots));
    document.querySelector("#connection-status").textContent = "D1 연결됨";
    render();
  } catch (error) {
    document.querySelector("#connection-status").textContent = "연결 오류";
    pageContent.innerHTML = `<div class="panel empty-state">${escapeHtml(error.message)}<br><br>D1 스키마와 Cloudflare 설정을 확인하세요.</div>`;
  }
}

function setPage(page) {
  if (!pages[page]) return;
  state.page = page;
  state.strategyView = null;
  if (["attendance", "kills", "rewards", "lottery"].includes(page) && !state.historySelection[page]) {
    state.historySelection[page] = state.snapshots[page][0]?.id || null;
  }
  document.querySelectorAll(".nav-item").forEach(button => button.classList.toggle("active", button.dataset.page === page));
  render();
}

function render() {
  const [eyebrow, title, description] = pages[state.page];
  document.querySelector("#page-eyebrow").textContent = eyebrow;
  document.querySelector("#page-title").textContent = title;
  document.querySelector("#page-description").textContent = description;
  if (state.page === "strategy") renderStrategy();
  if (state.page === "attendance" || state.page === "kills") renderMemberSnapshotPage(state.page);
  if (state.page === "rewards") renderRewards();
  if (state.page === "lottery") renderLottery();
}

function snapshotHistory(kind) {
  const rows = state.snapshots[kind];
  if (!rows.length) return `<div class="empty-state">아직 저장된 기록이 없습니다.</div>`;
  return `<div class="history-list">${rows.map(item => `
    <div class="history-row">
      <button class="history-button" data-action="open-history" data-kind="${kind}" data-id="${item.id}"><strong>${escapeHtml(item.title)}</strong><small>${escapeHtml(item.date)} · 저장 ${new Date(item.createdAt).toLocaleString("ko-KR")}</small></button>
      <span class="chip">${escapeHtml(item.date)}</span>
      <button class="button button-danger button-small" data-action="delete-history" data-id="${item.id}" title="기록 삭제" aria-label="${escapeHtml(item.title)} 기록 삭제">삭제</button>
    </div>`).join("")}</div>`;
}

function memberSnapshotForStrategy() {
  return state.strategyView?.payload?.members || state.members;
}

function strategyTimesForView() {
  return state.strategyView?.payload?.times || state.strategyTimes;
}

function scoreMember(member, times, boss) {
  const total = number(member.totalMin) * 60 + number(member.totalSec);
  const memberTimes = times[member.id] || {};
  const used = Object.values(memberTimes).reduce((sum, item) => sum + number(item.min) * 60 + number(item.sec), 0);
  const current = memberTimes[boss] || {};
  const currentSeconds = number(current.min) * 60 + number(current.sec);
  const factor = (100 + number(member.profileKills) + number(member.regionKills) + 6) * 1.09 * 10;
  return { total, used, remain: Math.max(0, total - used), currentSeconds, currentScore: Math.round(factor * currentSeconds), totalScore: Math.round(factor * total), remainScore: Math.round(factor * Math.max(0, total - used)) };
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

function absentSummaryText(snapshot) {
  const members = snapshot.payload?.members || [];
  const times = snapshot.payload?.times || {};
  const secondsOf = (member, boss) => {
    const time = times[member.id]?.[boss] || {};
    return number(time.min) * 60 + number(time.sec);
  };
  const lastBoss = Math.max(0, ...Array.from({ length: 10 }, (_, index) => index + 1)
    .filter(boss => members.some(member => secondsOf(member, boss) >= 1)));
  const bosses = Array.from({ length: lastBoss }, (_, index) => index + 1);
  const missCount = new Map(members.map(member => [member.id, 0]));
  const lines = bosses.map(boss => {
    const absent = members.filter(member => secondsOf(member, boss) < 1);
    absent.forEach(member => missCount.set(member.id, missCount.get(member.id) + 1));
    return `${boss}. ${absent.length ? absent.map(member => member.name).join(", ") : "X"}`;
  });
  const maxMiss = Math.max(0, ...missCount.values());
  const summary = Array.from({ length: maxMiss }, (_, index) =>
    `${index + 1}회미참: ${members.filter(member => missCount.get(member.id) === index + 1).map(member => member.name).join(", ")}`)
    .filter((line, index) => members.some(member => missCount.get(member.id) === index + 1));
  return `${String(snapshot.date).replaceAll("-", ".")} 균격\n${lines.join("\n")}${summary.length ? `\n\n${summary.join("\n")}` : ""}`;
}

function renderStrategySummary(snapshot) {
  const members = snapshot.payload?.members || [];
  const times = snapshot.payload?.times || {};
  const bossTotals = Array.from({ length: 10 }, (_, index) => {
    const boss = index + 1;
    const seconds = members.reduce((sum, member) => {
      const time = times[member.id]?.[boss] || {};
      return sum + number(time.min) * 60 + number(time.sec);
    }, 0);
    return { boss, seconds };
  }).filter(item => item.seconds >= 1);

  const rows = members.map(member => {
    const factor = (100 + number(member.profileKills) + number(member.regionKills) + 6) * 1.09 * 10;
    const bossValues = bossTotals.map(({ boss }) => {
      const time = times[member.id]?.[boss] || {};
      const seconds = number(time.min) * 60 + number(time.sec);
      return { seconds, score: Math.round(factor * seconds) };
    });
    return { member, bossValues };
  });

  pageContent.innerHTML = `
    <div class="toolbar">
      <div class="toolbar-left"><span class="chip">${escapeHtml(snapshot.date)}</span><span class="muted">${escapeHtml(snapshot.title)}</span></div>
      <div class="toolbar-right"><button class="button button-primary" data-action="copy-absent">미참자 결과 복사</button><button class="button button-secondary" data-action="strategy-current">현재 입력으로 돌아가기</button></div>
    </div>
    <div class="notice" style="margin-bottom:12px">이전 전략 기록 요약 · 보스별로 1초 이상 입력된 시간만 표시합니다.</div>
    <div class="metric-grid">
      <div class="metric"><div class="metric-label">참가자</div><div class="metric-value">${members.length}<span class="muted"> 명</span></div></div>
      <div class="metric"><div class="metric-label">시간 입력된 보스</div><div class="metric-value">${bossTotals.length}<span class="muted"> / 10</span></div></div>
      <div class="metric"><div class="metric-label">총 보스 사용시간</div><div class="metric-value">${formatTime(bossTotals.reduce((sum, item) => sum + item.seconds, 0))}</div></div>
      <div class="metric"><div class="metric-label">전체 보스 점수</div><div class="metric-value">${formatNumber(rows.reduce((sum, row) => sum + row.bossValues.reduce((value, item) => value + item.score, 0), 0))}</div></div>
    </div>
    <section class="panel">
      <div class="panel-header"><h2>${escapeHtml(snapshot.date)} 보스별 전략 요약</h2><span class="chip">읽기 전용</span></div>
      ${bossTotals.length ? `<div class="table-wrap"><table class="strategy-summary-table"><thead>
        <tr><th rowspan="2">이름</th>${bossTotals.map(item => `<th colspan="2">B${item.boss}</th>`).join("")}<th rowspan="2">총 사용시간</th><th rowspan="2">총 점수</th></tr>
        <tr>${bossTotals.map(() => "<th>시간</th><th>점수</th>").join("")}</tr>
      </thead><tbody>
        ${rows.map(row => `<tr><td class="name-cell">${escapeHtml(row.member.name)}</td>${row.bossValues.map(item => `<td class="summary-time">${formatTime(item.seconds)}</td><td class="score-cell">${formatNumber(item.score)}</td>`).join("")}<td class="summary-time">${formatTime(row.bossValues.reduce((sum, item) => sum + item.seconds, 0))}</td><td class="score-cell">${formatNumber(row.bossValues.reduce((sum, item) => sum + item.score, 0))}</td></tr>`).join("")}
        <tr class="summary-total"><th>길드 합계</th>${bossTotals.map((item, index) => `<td class="summary-time">${formatTime(item.seconds)}</td><td class="score-cell">${formatNumber(rows.reduce((sum, row) => sum + row.bossValues[index].score, 0))}</td>`).join("")}<td class="summary-time">${formatTime(bossTotals.reduce((sum, item) => sum + item.seconds, 0))}</td><td class="score-cell">${formatNumber(rows.reduce((sum, row) => sum + row.bossValues.reduce((value, item) => value + item.score, 0), 0))}</td></tr>
      </tbody></table></div>` : `<div class="empty-state">이 기록에는 1초 이상 입력된 보스 시간이 없습니다.</div>`}
    </section>
    <section class="panel" style="margin-top:14px"><div class="panel-header"><h3>이전 전략 기록</h3></div><div class="panel-body">${snapshotHistory("strategy")}</div></section>`;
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
  const metrics = members.map(member => scoreMember(member, times, boss));
  const totalRemainTime = metrics.reduce((sum, item) => sum + item.remain, 0);
  const totalTime = metrics.reduce((sum, item) => sum + item.total, 0);
  const totalRemainScore = metrics.reduce((sum, item) => sum + item.remainScore, 0);
  const bossScore = metrics.reduce((sum, item) => sum + item.currentScore, 0);

  pageContent.innerHTML = `
    <div class="toolbar">
      <div class="toolbar-left">
        <label class="field-label">기록 날짜<input id="strategy-date" class="date-input" type="date" value="${escapeHtml(date)}" ${viewing ? "disabled" : ""}></label>
        <div class="boss-switch" role="group" aria-label="현재 보스">${Array.from({ length: 10 }, (_, index) => `<button class="boss-choice ${boss === index + 1 ? "active" : ""}" data-action="select-boss" data-boss="${index + 1}" type="button" ${viewing ? "disabled" : ""}>B${index + 1}</button>`).join("")}</div>
      </div>
      <div class="toolbar-right">
        ${viewing ? `<button class="button button-secondary" data-action="strategy-current">현재 입력으로 돌아가기</button>` : `<button class="button button-secondary" data-action="add-member">＋ 참가자 추가</button><span class="import-time">${state.lastImportAt ? `마지막 불러옴 ${new Date(state.lastImportAt).toLocaleString("ko-KR", { month: "numeric", day: "numeric", hour: "2-digit", minute: "2-digit" })}` : "불러온 시각 없음"}</span><button class="button button-secondary" data-action="import-kills">↻ 격추 불러오기</button><button class="button button-secondary" data-action="save-settings">기본정보 저장</button><button class="button button-primary" data-action="save-strategy">전략 기록 저장</button>`}
      </div>
    </div>
    ${viewing ? `<div class="notice" style="margin-bottom:12px">이전 기록 열람 중 · ${escapeHtml(state.strategyView.title)}</div>` : ""}
    <div class="metric-grid">
      <div class="metric"><div class="metric-label">길드 남은 시간 / 총 시간</div><div class="metric-value">${formatTime(totalRemainTime)} <span class="muted">/ ${formatTime(totalTime)}</span></div></div>
      <div class="metric"><div class="metric-label">길드 남은 점수</div><div class="metric-value">${formatNumber(totalRemainScore)}</div></div>
      <div class="metric"><div class="metric-label">B${boss} 예상 점수</div><div class="metric-value">${formatNumber(bossScore)}</div></div>
      <div class="metric"><div class="metric-label">참가자</div><div class="metric-value">${members.length}<span class="muted"> 명</span></div></div>
    </div>
    <details id="participant-basic-info" class="panel participant-settings" ${state.basicInfoOpen ? "open" : ""}>
      <summary><span>참가자 기본 정보 설정</span><span class="settings-summary-meta">${members.length}명 · 프로필/지역 격추 · 총시간</span></summary>
      <div class="table-wrap"><table><thead><tr><th>이름</th><th>프로필 격추</th><th>지역 격추</th><th>총시간 분</th><th>총시간 초</th>${viewing ? "" : "<th>제외</th>"}</tr></thead><tbody>${members.map(member => `<tr>
        <td><input type="text" value="${escapeHtml(member.name)}" data-member="${escapeHtml(member.id)}" data-prop="name" aria-label="${escapeHtml(member.name)} 이름" ${viewing ? "disabled" : ""}></td>
        <td><input type="number" min="0" step="any" value="${number(member.profileKills)}" data-member="${escapeHtml(member.id)}" data-prop="profileKills" aria-label="${escapeHtml(member.name)} 프로필 격추" ${viewing ? "disabled" : ""}></td>
        <td><input type="number" min="0" step="any" value="${number(member.regionKills)}" data-member="${escapeHtml(member.id)}" data-prop="regionKills" aria-label="${escapeHtml(member.name)} 지역 격추" ${viewing ? "disabled" : ""}></td>
        <td><input type="number" min="0" value="${number(member.totalMin)}" data-member="${escapeHtml(member.id)}" data-prop="totalMin" ${viewing ? "disabled" : ""}></td>
        <td><input type="number" min="0" max="59" value="${number(member.totalSec)}" data-member="${escapeHtml(member.id)}" data-prop="totalSec" ${viewing ? "disabled" : ""}></td>
        ${viewing ? "" : `<td><button class="button button-danger button-small participant-remove" data-action="remove-member" data-member="${escapeHtml(member.id)}" type="button" title="참가자 제외" aria-label="${escapeHtml(member.name)} 참가자 제외">×</button></td>`}
      </tr>`).join("")}</tbody></table></div>
    </details>
    <div class="panel">
      <div class="panel-header"><h2>전략표 · B${boss}</h2><span class="chip">${viewing ? "이전 기록" : "자동 계산"}</span></div>
      <div class="table-wrap"><table class="strategy-table"><thead><tr><th>이름</th><th class="active-boss-column">B${boss} 사용시간</th><th>사용시간</th><th>B${boss} 점수</th><th>남은시간 / 총시간</th><th>남은점수 / 총점수</th></tr></thead>
      <tbody>${members.map((member, index) => {
        const score = metrics[index];
        const disabled = viewing ? "disabled" : "";
        return `<tr data-strategy-row="${escapeHtml(member.id)}">
          <td class="name-cell">${escapeHtml(member.name)}</td>
          ${(() => {
            const time = (times[member.id] || {})[boss] || {};
            return `<td class="boss-time-column active-boss-column"><div class="time-cell"><input type="number" min="0" value="${number(time.min)}" data-member="${escapeHtml(member.id)}" data-time="min" data-boss="${boss}" aria-label="${escapeHtml(member.name)} B${boss} 분" ${disabled}><span>:</span><input type="number" min="0" max="59" value="${number(time.sec)}" data-member="${escapeHtml(member.id)}" data-time="sec" data-boss="${boss}" aria-label="${escapeHtml(member.name)} B${boss} 초" ${disabled}></div></td>`;
          })()}
          <td data-output="used" class="muted">${formatTime(score.used)}</td><td data-output="currentScore" class="score-cell">${formatNumber(score.currentScore)}</td><td data-output="remainTime">${formatTime(score.remain)} / ${formatTime(score.total)}</td><td data-output="remainScore" class="score-cell">${formatNumber(score.remainScore)} / ${formatNumber(score.totalScore)}</td>
        </tr>`;
      }).join("")}</tbody></table></div>
    </div>
    <section class="panel" style="margin-top:14px"><div class="panel-header"><h3>이전 전략 기록</h3></div><div class="panel-body">${snapshotHistory("strategy")}</div></section>`;
  pageContent.querySelector("#participant-basic-info")?.addEventListener("toggle", event => {
    state.basicInfoOpen = event.currentTarget.open;
  });
}

function getSnapshot(kind, id) { return state.snapshots[kind].find(item => String(item.id) === String(id)); }

function initMemberDraft(kind) {
  if (!state.drafts[kind]._ready) {
    state.drafts[kind] = Object.fromEntries(state.members.map(member => [member.id, kind === "attendance" ? "" : number(member.profileKills)]));
    state.drafts[kind]._ready = true;
  }
}

function renderMemberSnapshotPage(kind) {
  const title = kind === "attendance" ? "회명표" : "격추 기록";
  const selected = getSnapshot(kind, state.historySelection[kind]);
  const entries = selected?.payload?.entries || null;
  if (!selected) initMemberDraft(kind);
  const date = selected?.date || dateToday();
  const draft = state.drafts[kind];
  const valueLabel = kind === "attendance" ? "회명" : "격추 수";
  pageContent.innerHTML = `
    <div class="toolbar"><div class="toolbar-left"><label class="field-label">기록 날짜<input class="date-input" type="date" data-field="record-date" value="${escapeHtml(date)}" ${selected ? "disabled" : ""}></label>${selected ? `<span class="chip">이전 기록 보기</span>` : ""}</div><div class="toolbar-right">${selected ? `<button class="button button-secondary" data-action="snapshot-current" data-kind="${kind}">새 기록 작성</button>` : `<button class="button button-primary" data-action="save-member-snapshot" data-kind="${kind}">날짜 기록 저장</button>`}</div></div>
    <div class="split-layout"><section class="panel"><div class="panel-header"><h2>${title} · ${escapeHtml(date)}</h2><span class="chip">${state.members.length}명</span></div>
      <div class="table-wrap"><table><thead><tr><th>이름</th><th>${valueLabel}</th></tr></thead><tbody>${state.members.map(member => {
        const saved = entries?.find(item => item.id === member.id || item.name === member.name);
        const value = saved ? saved.value : (draft[member.id] ?? (kind === "kills" ? member.profileKills : ""));
        return `<tr><td class="name-cell">${escapeHtml(saved?.name || member.name)}</td><td>${kind === "attendance" ? `<input type="text" value="${escapeHtml(value)}" data-entry-member="${escapeHtml(member.id)}" ${selected ? "disabled" : ""} placeholder="회명 입력">` : `<input type="number" min="0" step="any" value="${number(value)}" data-entry-member="${escapeHtml(member.id)}" ${selected ? "disabled" : ""}>`}</td></tr>`;
      }).join("")}</tbody></table></div></section>
      <aside class="panel"><div class="panel-header"><h3>이전 기록</h3></div><div class="panel-body">${snapshotHistory(kind)}</div></aside></div>`;
}

function ensureRewardDraft() {
  if (!state.rewardDraft) state.rewardDraft = { date: dateToday(), title: "", rewards: [{ id: makeId(), name: "", quantity: 1 }], allocations: {} };
}

function renderRewards() {
  ensureRewardDraft();
  const draft = state.rewardDraft;
  const selected = getSnapshot("rewards", state.historySelection.rewards);
  const rewardSet = selected?.payload || null;
  const rewards = rewardSet?.rewards || draft.rewards;
  const allocations = rewardSet?.allocations || draft.allocations;
  const members = rewardSet?.members || state.members;
  pageContent.innerHTML = `
    <div class="toolbar"><div class="toolbar-left"><label class="field-label">행사 날짜<input class="date-input" type="date" data-reward-field="date" value="${escapeHtml(rewardSet?.date || draft.date)}" ${selected ? "disabled" : ""}></label><label class="field-label" style="min-width:190px">이벤트명<input type="text" data-reward-field="title" value="${escapeHtml(rewardSet?.title || draft.title)}" placeholder="예: 길드 레이드 보상" ${selected ? "disabled" : ""}></label></div><div class="toolbar-right">${selected ? `<button class="button button-secondary" data-action="snapshot-current" data-kind="rewards">새 분배 작성</button>` : `<button class="button button-secondary" data-action="add-reward">＋ 보상 항목</button><button class="button button-primary" data-action="save-rewards">분배 기록 저장</button>`}</div></div>
    ${selected ? `<div class="notice" style="margin-bottom:12px">이전 기록 열람 중 · ${escapeHtml(selected.title)}</div>` : ""}
    <div class="split-layout"><section class="panel"><div class="panel-header"><h2>보상 항목</h2><span class="chip">${rewards.length}종</span></div><div class="panel-body"><div class="reward-items">${rewards.map((reward, index) => `<div class="reward-line"><input type="text" data-reward-index="${index}" data-reward-prop="name" value="${escapeHtml(reward.name)}" placeholder="보상명" ${selected ? "disabled" : ""}><input type="number" min="0" data-reward-index="${index}" data-reward-prop="quantity" value="${number(reward.quantity)}" aria-label="수량" ${selected ? "disabled" : ""}>${selected ? "" : `<button class="button button-danger button-small" data-action="remove-reward" data-index="${index}" aria-label="보상 삭제">×</button>`}</div>`).join("")}</div></div></section>
    <section class="panel"><div class="panel-header"><h2>길드원별 분배 수량</h2><span class="muted">항목별 분배량</span></div><div class="table-wrap"><table class="allocation-grid"><thead><tr><th>이름</th>${rewards.map(reward => `<th>${escapeHtml(reward.name || "보상")}</th>`).join("")}</tr></thead><tbody>${members.map(member => `<tr><td class="name-cell">${escapeHtml(member.name)}</td>${rewards.map((reward, index) => `<td><input type="number" min="0" step="any" data-allocation-member="${escapeHtml(member.id)}" data-allocation-index="${index}" value="${number(allocations?.[member.id]?.[index])}" ${selected ? "disabled" : ""}></td>`).join("")}</tr>`).join("")}</tbody></table></div></section></div>
    <section class="panel" style="margin-top:14px"><div class="panel-header"><h3>이전 이벤트 분배</h3></div><div class="panel-body">${snapshotHistory("rewards")}</div></section>`;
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
    <div class="toolbar"><div class="toolbar-left"><label class="field-label">추첨 날짜<input class="date-input" type="date" data-lottery-field="date" value="${escapeHtml(data.date || dateToday())}" ${disabled}></label><label class="field-label" style="min-width:190px">보스 / 회차명<input type="text" data-lottery-field="title" value="${escapeHtml(data.title || "")}" placeholder="예: 바나냥 통합 추첨" ${disabled}></label></div><div class="toolbar-right">${selected ? `<button class="button button-secondary" data-action="snapshot-current" data-kind="lottery">새 추첨 준비</button>` : `<button class="button button-secondary" data-action="add-lottery-reward">＋ 보상 추가</button><button class="button button-secondary" data-action="draw">추첨 실행</button><button class="button button-primary" data-action="divide-leftovers">잔여 보상 나누기</button><button class="button button-quiet" data-action="save-lottery">기록 저장</button>`}</div></div>
    ${selected ? `<div class="notice" style="margin-bottom:12px">이전 기록 열람 중 · ${escapeHtml(selected.title)}</div>` : ""}
    <div class="split-layout"><section class="panel"><div class="panel-header"><h2>길드원 추첨권</h2><span class="chip">총 ${data.members.reduce((sum, member) => sum + number(member.tickets), 0)}장</span></div><div class="table-wrap"><table><thead><tr><th>이름</th><th>추첨권</th></tr></thead><tbody>${data.members.map((member, index) => `<tr><td class="name-cell">${escapeHtml(member.name)}</td><td><input type="number" min="0" step="1" data-lottery-member="${index}" value="${number(member.tickets)}" ${disabled}></td></tr>`).join("")}</tbody></table></div></section>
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
  row.querySelector(".name-cell").textContent = member.name;
  row.querySelector('[data-output="used"]').textContent = formatTime(values.used);
  row.querySelector('[data-output="currentScore"]').textContent = formatNumber(values.currentScore);
  row.querySelector('[data-output="remainTime"]').textContent = `${formatTime(values.remain)} / ${formatTime(values.total)}`;
  row.querySelector('[data-output="remainScore"]').textContent = `${formatNumber(values.remainScore)} / ${formatNumber(values.totalScore)}`;
  const members = state.members;
  const scores = members.map(item => scoreMember(item, state.strategyTimes, state.strategyBoss));
  const metrics = pageContent.querySelectorAll(".metric-value");
  if (metrics.length >= 4) {
    metrics[0].innerHTML = `${formatTime(scores.reduce((sum, item) => sum + item.remain, 0))} <span class="muted">/ ${formatTime(scores.reduce((sum, item) => sum + item.total, 0))}</span>`;
    metrics[1].textContent = formatNumber(scores.reduce((sum, item) => sum + item.remainScore, 0));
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
  await saveSettings();
  state.lastImportAt = new Date().toISOString();
  localStorage.setItem("cathero-manager-last-kills-import", state.lastImportAt);
  renderStrategy();
  showToast(`프로필 점수 동기화 완료 · 갱신 ${updated}명, 매칭 없음 ${unmatched}명`);
}

async function saveSnapshot(kind, title, payload, date = dateToday()) {
  const saved = await api("/api/manager/snapshots", {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify({ kind, date, title, payload })
  });
  await loadSnapshots(kind);
  state.historySelection[kind] = saved.id;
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
    if (action === "copy-absent") {
      await copyText(absentSummaryText(state.strategyView));
      showToast("미참 결과를 복사했습니다.");
    }
    if (action === "select-boss") { state.strategyBoss = Number(button.dataset.boss); renderStrategy(); }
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
    if (action === "import-kills") await importKills();
    if (action === "save-strategy") {
      await saveSettings();
      const date = pageContent.querySelector("#strategy-date").value || dateToday();
      const payload = { members: state.members, boss: state.strategyBoss, times: state.strategyTimes };
      await saveSnapshot("strategy", `B${state.strategyBoss} 전략 · ${date}`, payload, date);
      renderStrategy(); showToast("전략표를 날짜 기록으로 저장했습니다.");
    }
    if (action === "strategy-current") { state.strategyView = null; renderStrategy(); }
    if (action === "open-history") {
      const snapshot = getSnapshot(button.dataset.kind, button.dataset.id);
      if (snapshot?.kind === "strategy") { state.strategyView = snapshot; state.strategyBoss = snapshot.payload.boss || 1; }
      else state.historySelection[button.dataset.kind] = snapshot?.id || null;
      render();
    }
    if (action === "snapshot-current") { state.historySelection[button.dataset.kind] = null; if (button.dataset.kind === "rewards") state.rewardDraft = null; if (button.dataset.kind === "lottery") state.lotteryDraft = null; render(); }
    if (action === "delete-history") {
      await adminDelete(`/api/manager/snapshots/${button.dataset.id}`);
      await loadSnapshots(state.page);
      state.historySelection[state.page] = null;
      render(); showToast("기록을 삭제했습니다.");
    }
    if (action === "save-member-snapshot") {
      const kind = button.dataset.kind;
      const date = pageContent.querySelector('[data-field="record-date"]').value || dateToday();
      const entries = state.members.map(member => ({ id: member.id, name: member.name, value: state.drafts[kind][member.id] ?? "" }));
      await saveSnapshot(kind, `${kind === "attendance" ? "회명표" : "격추"} · ${date}`, { entries }, date);
      state.drafts[kind]._ready = false; render(); showToast("날짜 기록을 저장했습니다.");
    }
    if (action === "add-reward") { state.rewardDraft.rewards.push({ id: makeId(), name: "", quantity: 1 }); renderRewards(); }
    if (action === "remove-reward") { state.rewardDraft.rewards.splice(Number(button.dataset.index), 1); renderRewards(); }
    if (action === "save-rewards") {
      const date = state.rewardDraft.date || dateToday();
      const payload = { ...state.rewardDraft, members: state.members.map(member => ({ id: member.id, name: member.name })) };
      await saveSnapshot("rewards", state.rewardDraft.title || `이벤트 분배 · ${date}`, payload, date);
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
      member[target.dataset.prop] = target.dataset.prop === "name" ? target.value : number(target.value);
      if (target.dataset.prop === "name") {
        const navChip = pageContent.querySelector(`[data-strategy-row="${CSS.escape(member.id)}"] .name-cell`);
        if (navChip) navChip.dataset.name = member.name;
      }
      updateStrategyOutput(member.id);
    }
  }
  if (target.dataset.member && target.dataset.time) {
    const id = target.dataset.member;
    state.strategyTimes[id] ||= {};
    state.strategyTimes[id][target.dataset.boss] ||= { min: 0, sec: 0 };
    state.strategyTimes[id][target.dataset.boss][target.dataset.time] = number(target.value);
    updateStrategyOutput(id);
  }
  if (target.dataset.entryMember) {
    state.drafts[state.page][target.dataset.entryMember] = target.value;
  }
  if (target.dataset.rewardField) state.rewardDraft[target.dataset.rewardField] = target.value;
  if (target.dataset.rewardIndex !== undefined) {
    const reward = state.rewardDraft.rewards[Number(target.dataset.rewardIndex)];
    if (reward) reward[target.dataset.rewardProp] = target.dataset.rewardProp === "quantity" ? number(target.value) : target.value;
  }
  if (target.dataset.allocationMember) {
    state.rewardDraft.allocations[target.dataset.allocationMember] ||= [];
    state.rewardDraft.allocations[target.dataset.allocationMember][Number(target.dataset.allocationIndex)] = number(target.value);
  }
  if (target.dataset.lotteryField) state.lotteryDraft[target.dataset.lotteryField] = target.value;
  if (target.dataset.lotteryMember !== undefined) state.lotteryDraft.members[Number(target.dataset.lotteryMember)].tickets = number(target.value);
  if (target.dataset.lotteryReward !== undefined) {
    const reward = state.lotteryDraft.rewards[Number(target.dataset.lotteryReward)];
    if (reward) reward[target.dataset.lotteryRewardProp] = target.dataset.lotteryRewardProp === "quantity" ? number(target.value) : target.value;
  }
});

document.addEventListener("change", event => {
  if (event.target.id === "strategy-date") return;
  if (event.target.dataset.action === "open-history") return;
});

document.querySelector("#page-content").addEventListener("change", event => {
  const target = event.target;
  if (target.matches("[data-field='record-date']")) state.drafts[state.page]._date = target.value;
  if (target.matches("[data-action='open-history']")) return;
});

initialize();