const initialMembers = [
  ["뽀청천", 350.5, 0], ["뽀댕댕", 349.3, 15], ["뽀시핑", 329.2, 5],
  ["뽀시냥", 260.5, 0], ["뽀스타", 245.1, 5], ["뽀봉", 208.2, 5],
  ["뽀빠이", 211.2, 0], ["뽀라돌이", 184.2, 0], ["뽀카리", 166, 0],
  ["뽀맨", 175.1, 5], ["뽀따빅", 173.8, 5], ["뽀무룩", 180.2, 5],
  ["뽀시태공", 151.1, 0], ["뽀나스", 157.3, 0], ["뽀송송", 116.9, 0],
  ["뽀글이", 101.9, 0], ["뽀대", 85.3, 0], ["십캣", 4, 0],
  ["뽀텐", 96.3, 5], ["뽀시", 73, 0], ["실험", 150, 5]
].map(([name, bonus, battleBonus], index) => ({
  id: `member-${index + 1}`,
  name,
  bonus,
  battleBonus
}));

const storageKey = "cathero-guild-config-v1";
const adminTokenKey = "cathero-admin-token";
const bossNames = { 500000: "바나냥", 450000: "루나", 400000: "루니", 350000: "루이" };
const state = {
  members: initialMembers,
  serverBonus: 6,
  selected: new Set(),
  bossHp: 500000,
  safety: 101,
  toastTimer: null
};

const editor = document.querySelector("#member-editor");
const participantList = document.querySelector("#participant-list");
const results = document.querySelector("#results");
const serverBonusInput = document.querySelector("#server-bonus");
const safetyInput = document.querySelector("#safety");
const saveStatus = document.querySelector("#save-status");

function escapeText(value) {
  return String(value ?? "");
}

function makeInput(type, placeholder, value, onChange, className = "") {
  const input = document.createElement("input");
  input.type = type;
  input.placeholder = placeholder;
  input.value = value;
  input.className = className;
  if (type === "number") input.step = "any";
  input.addEventListener("input", onChange);
  return input;
}

function renderEditor() {
  editor.replaceChildren();

  state.members.forEach(member => {
    const card = document.createElement("div");
    card.className = "member-card";

    const nameInput = makeInput("text", "이름", escapeText(member.name), event => {
      member.name = event.currentTarget.value;
      renderParticipants();
      calculate();
    }, "member-name");
    nameInput.maxLength = 80;
    nameInput.setAttribute("aria-label", "이름");

    const scoreInput = makeInput("number", "프로필 점수", member.bonus, event => {
      member.bonus = Number(event.currentTarget.value) || 0;
      calculate();
    });
    scoreInput.setAttribute("aria-label", `${member.name || "길드원"} 프로필 점수`);

    const killsInput = makeInput("number", "격전지 전용 격추", member.battleBonus, event => {
      member.battleBonus = Number(event.currentTarget.value) || 0;
      calculate();
    });
    killsInput.setAttribute("aria-label", `${member.name || "길드원"} 격전지 전용 격추`);

    const removeButton = document.createElement("button");
    removeButton.type = "button";
    removeButton.className = "icon-button";
    removeButton.textContent = "×";
    removeButton.title = "길드원 삭제";
    removeButton.setAttribute("aria-label", `${member.name || "길드원"} 삭제`);
    removeButton.addEventListener("click", () => {
      state.members = state.members.filter(item => item.id !== member.id);
      state.selected.delete(member.id);
      render();
    });

    card.append(nameInput, scoreInput, killsInput, removeButton);
    editor.append(card);
  });

  document.querySelector("#roster-count").textContent = `${state.members.length}명`;
}

function renderParticipants() {
  participantList.replaceChildren();
  state.members.forEach(member => {
    const button = document.createElement("button");
    button.type = "button";
    button.className = `participant-chip${state.selected.has(member.id) ? " active" : ""}`;
    button.textContent = member.name || "이름 미입력";
    button.setAttribute("aria-pressed", String(state.selected.has(member.id)));
    button.addEventListener("click", () => {
      if (state.selected.has(member.id)) state.selected.delete(member.id);
      else state.selected.add(member.id);
      renderParticipants();
      calculate();
    });
    participantList.append(button);
  });
}

function getAttackPlan() {
  const players = state.members.filter(member => state.selected.has(member.id));
  if (!players.length) return [];

  const weights = players.map(member =>
    100 + member.bonus + member.battleBonus + state.serverBonus
  );
  const totalWeight = weights.reduce((sum, weight) => sum + weight, 0);
  const totalDps = players.reduce((sum, member) =>
    sum + 1000 + ((member.bonus + member.battleBonus + state.serverBonus) * 10), 0
  );
  const attackSeconds = totalDps > 0 ? state.bossHp / totalDps : 0;
  const minutes = Math.floor(attackSeconds / 60);
  const seconds = Math.round(attackSeconds % 60);

  return players.map((member, index) => {
    const attack = totalWeight > 0 ? (weights[index] / totalWeight) * state.safety : 0;
    return {
      name: member.name || "이름 미입력",
      attack,
      stop: 100 - attack,
      minutes,
      seconds
    };
  });
}

function calculate() {
  state.serverBonus = Number(serverBonusInput.value) || 0;
  state.safety = Number(safetyInput.value) || 0;

  const players = state.members.filter(member => state.selected.has(member.id));
  document.querySelector("#participant-count").textContent = `${players.length}명`;
  results.replaceChildren();

  const plan = getAttackPlan();
  if (!plan.length) {
    const empty = document.createElement("div");
    empty.className = "empty-results";
    empty.textContent = "참여할 길드원을 선택하면 분배 결과가 표시됩니다.";
    results.append(empty);
    return;
  }

  plan.forEach(item => {
    const card = document.createElement("article");
    card.className = "result-card";
    const name = document.createElement("div");
    name.className = "player-name";
    name.textContent = item.name;
    const attack = document.createElement("div");
    attack.className = "attack";
    attack.textContent = `${item.attack.toFixed(2)}%`;
    const stop = document.createElement("div");
    stop.className = "stop";
    stop.textContent = `🔴 ${item.stop.toFixed(2)}% 공격 중단`;
    const time = document.createElement("div");
    time.className = "attack-time";
    time.textContent = `⏱ ${item.minutes}분 ${item.seconds}초 공격`;
    card.append(name, attack, stop, time);
    results.append(card);
  });
}

function render() {
  renderEditor();
  renderParticipants();
  calculate();
}

function showToast(message) {
  const toast = document.querySelector("#toast");
  toast.textContent = message;
  toast.classList.add("visible");
  clearTimeout(state.toastTimer);
  state.toastTimer = setTimeout(() => toast.classList.remove("visible"), 2400);
}

function normalizeConfig(config) {
  if (!config || !Array.isArray(config.members)) return null;
  return {
    members: config.members.map((member, index) => ({
      id: String(member.id || `member-${index + 1}-${crypto.randomUUID()}`),
      name: String(member.name || ""),
      bonus: Number(member.bonus) || 0,
      battleBonus: Number(member.battleBonus) || 0
    })),
    serverBonus: Number(config.serverBonus) || 0
  };
}

async function loadMembers() {
  try {
    const response = await fetch("/api/guild", { headers: { Accept: "application/json" } });
    if (!response.ok) throw new Error("공용 저장소 연결 실패");
    const shared = normalizeConfig(await response.json());
    if (shared) {
      state.members = shared.members;
      state.serverBonus = shared.serverBonus;
      saveStatus.textContent = "공용 데이터 불러옴";
      saveStatus.dataset.state = "ok";
    } else {
      saveStatus.textContent = "초기 길드원 목록";
    }
  } catch {
    const local = normalizeConfig(JSON.parse(localStorage.getItem(storageKey) || "null"));
    if (local) {
      state.members = local.members;
      state.serverBonus = local.serverBonus;
      saveStatus.textContent = "브라우저 저장 데이터 사용 중";
    } else {
      saveStatus.textContent = "오프라인 · 브라우저에 저장됩니다";
    }
  }
  serverBonusInput.value = state.serverBonus;
  render();
}

async function saveMembers() {
  const config = {
    members: state.members,
    serverBonus: Number(serverBonusInput.value) || 0
  };
  state.serverBonus = config.serverBonus;
  localStorage.setItem(storageKey, JSON.stringify(config));

  let adminToken = sessionStorage.getItem(adminTokenKey);
  if (!adminToken) {
    adminToken = window.prompt("공용 저장을 위한 관리자 키를 입력하세요.");
    if (adminToken === null) {
      saveStatus.textContent = "브라우저에만 저장됨 · 공용 저장 취소";
      saveStatus.dataset.state = "error";
      showToast("공용 저장을 취소했습니다. 변경은 이 브라우저에 저장되었습니다.");
      calculate();
      return;
    }
    if (!adminToken.trim()) {
      saveStatus.textContent = "브라우저에만 저장됨 · 관리자 키 필요";
      saveStatus.dataset.state = "error";
      showToast("공용 저장에는 관리자 키가 필요합니다.");
      calculate();
      return;
    }
    sessionStorage.setItem(adminTokenKey, adminToken);
  }

  try {
    const response = await fetch("/api/guild", {
      method: "PUT",
      headers: {
        "Content-Type": "application/json",
        "X-Admin-Token": adminToken
      },
      body: JSON.stringify(config)
    });
    if (response.status === 403) {
      sessionStorage.removeItem(adminTokenKey);
      saveStatus.textContent = "브라우저에만 저장됨 · 관리자 키 확인 필요";
      saveStatus.dataset.state = "error";
      showToast("관리자 키가 올바르지 않습니다. 다시 저장할 때 입력해 주세요.");
      calculate();
      return;
    }
    if (!response.ok) throw new Error("공용 저장 실패");
    saveStatus.textContent = `공용 저장 완료 · ${new Date().toLocaleTimeString("ko-KR", { hour: "2-digit", minute: "2-digit" })}`;
    saveStatus.dataset.state = "ok";
    showToast("길드원 정보가 공용 저장소에 저장되었습니다.");
  } catch {
    saveStatus.textContent = "브라우저에만 저장됨 · Cloudflare D1 연결을 확인하세요";
    saveStatus.dataset.state = "error";
    showToast("이 브라우저에 저장했습니다. 공용 저장에는 D1 연결이 필요합니다.");
  }
  calculate();
}

document.querySelector("#add-member").addEventListener("click", () => {
  const member = { id: crypto.randomUUID(), name: "", bonus: 0, battleBonus: 0 };
  state.members.push(member);
  render();
  editor.lastElementChild?.querySelector("input")?.focus();
});

document.querySelector("#save-members").addEventListener("click", saveMembers);
serverBonusInput.addEventListener("input", calculate);
safetyInput.addEventListener("input", calculate);

document.querySelectorAll(".boss-button").forEach(button => {
  button.addEventListener("click", () => {
    state.bossHp = Number(button.dataset.hp);
    document.querySelectorAll(".boss-button").forEach(item => {
      const active = item === button;
      item.classList.toggle("active", active);
      item.setAttribute("aria-pressed", String(active));
    });
    calculate();
  });
});

document.querySelector("#copy-results").addEventListener("click", async () => {
  const plan = getAttackPlan();
  if (!plan.length) {
    showToast("참여자를 선택하세요.");
    return;
  }
  const text = plan.map(item =>
    `${item.name}\n${item.attack.toFixed(2)}%\n🔴 ${item.stop.toFixed(2)}% 공격 중단\n⏱ ${item.minutes}분 ${item.seconds}초 공격`
  ).join("\n\n");
  try {
    await navigator.clipboard.writeText(text);
    showToast("계산 결과를 복사했습니다.");
  } catch {
    showToast("클립보드 접근이 차단되었습니다.");
  }
});

document.querySelector("#results-title").setAttribute("aria-label", "참여자 계산 결과");
document.title = `${bossNames[state.bossHp]} · 격전지 막타 분배 계산기 | 뽀시뽀시`;
loadMembers();