const jsonHeaders = {
  "Content-Type": "application/json; charset=utf-8",
  "Cache-Control": "no-store"
};

const snapshotKinds = new Set(["strategy", "attendance", "kills", "rewards", "lottery", "rivals"]);

// 'rivals' 기록은 기존 manager_snapshots의 kind CHECK 제약에 없어 별도 테이블을 사용한다.
const rivalsTable = "manager_rival_snapshots";
const tableFor = kind => kind === "rivals" ? rivalsTable : "manager_snapshots";
async function ensureRivalsTable(env) {
  await env.DB.prepare(`CREATE TABLE IF NOT EXISTS ${rivalsTable} (
    id INTEGER PRIMARY KEY AUTOINCREMENT, kind TEXT NOT NULL, record_date TEXT NOT NULL,
    title TEXT NOT NULL, payload TEXT NOT NULL, created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)`).run();
}

// 여러 사람이 함께 수정하는 현재 전략표 임시저장 (단일 행)
async function ensureDraftTable(env) {
  await env.DB.prepare(`CREATE TABLE IF NOT EXISTS manager_strategy_draft (
    id INTEGER PRIMARY KEY CHECK (id = 1), payload TEXT NOT NULL,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)`).run();
}

// rewardPlans: 이벤트별 다음 회차 보상 예정자(기록과 별개로 항상 공용 저장)
const draftKinds = new Set(["attendance", "kills", "rewards", "lottery", "rivals", "rewardPlans"]);
async function ensureDraftsTable(env) {
  await env.DB.prepare(`CREATE TABLE IF NOT EXISTS manager_drafts (
    kind TEXT PRIMARY KEY, payload TEXT NOT NULL,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)`).run();
}

// 패키지 효율: 공개 사이트(cathero-bbo)가 같은 D1에서 읽는다. 여기서 입력·저장한다.
async function ensurePackageTable(env) {
  await env.DB.prepare(`CREATE TABLE IF NOT EXISTS package_config (
    id INTEGER PRIMARY KEY CHECK (id = 1), payload TEXT NOT NULL,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)`).run();
}

// 입력값을 검사하면서 저장 형태로 정리한다. 올바르지 않으면 null.
function cleanPackages(body) {
  if (!body || !Array.isArray(body.packages) || body.packages.length > 200) return null;
  const text = (value, max) => typeof value === "string" ? value.trim().slice(0, max) : "";
  const packages = [];
  for (const pack of body.packages) {
    if (!pack || !Array.isArray(pack.items) || pack.items.length > 50) return null;
    const price = Number(pack.price);
    if (!Number.isFinite(price) || price < 0) return null;
    const items = [];
    for (const item of pack.items) {
      const qty = Number(item?.qty);
      if (!Number.isFinite(qty) || qty < 0) return null;
      items.push({ name: text(item?.name, 80), qty });
    }
    packages.push({ id: text(pack.id, 80) || crypto.randomUUID(), name: text(pack.name, 80), price, items });
  }
  const itemValues = {};
  const values = body.itemValues && typeof body.itemValues === "object" ? Object.entries(body.itemValues) : [];
  if (values.length > 500) return null;
  for (const [name, value] of values) {
    const key = text(name, 80), num = Number(value);
    if (!key || value === "" || value === null) continue;
    if (!Number.isFinite(num) || num < 0) return null;
    itemValues[key] = num;
  }
  const currencies = {};
  const coins = body.currencies && typeof body.currencies === "object" ? Object.entries(body.currencies) : [];
  if (coins.length > 50) return null;
  for (const [name, rate] of coins) {
    const key = text(name, 80), num = Number(rate);
    if (!key || rate === "" || rate === null) continue;
    if (!Number.isFinite(num) || num < 0) return null;
    currencies[key] = num;
  }
  const exchanges = [];
  if (body.exchanges !== undefined && (!Array.isArray(body.exchanges) || body.exchanges.length > 100)) return null;
  for (const rule of body.exchanges || []) {
    const from = text(rule?.from, 80), to = text(rule?.to, 80), fromQty = Number(rule?.fromQty), toQty = Number(rule?.toQty);
    if (!from && !to) continue;
    if (!Number.isFinite(fromQty) || !Number.isFinite(toQty) || fromQty < 0 || toQty < 0) return null;
    exchanges.push({ from, to, fromQty, toQty });
  }
  const exchangePick = {};
  const picks = body.exchangePick && typeof body.exchangePick === "object" ? Object.entries(body.exchangePick) : [];
  if (picks.length > 100) return null;
  for (const [from, to] of picks) { const a = text(from, 80), b = text(to, 80); if (a && b) exchangePick[a] = b; }
  const stepups = [];
  if (body.stepups !== undefined && (!Array.isArray(body.stepups) || body.stepups.length > 50)) return null;
  const cleanItems = list => {
    if (!Array.isArray(list) || list.length > 30) return null;
    const out = [];
    for (const item of list) {
      const qty = Number(item?.qty);
      if (!Number.isFinite(qty) || qty < 0) return null;
      out.push({ name: text(item?.name, 80), qty });
    }
    return out;
  };
  for (const stepup of body.stepups || []) {
    if (!stepup || !Array.isArray(stepup.steps) || stepup.steps.length > 30) return null;
    const steps = [];
    for (const step of stepup.steps) {
      const price = Number(step?.price), count = Number(step?.count);
      const items = cleanItems(step?.items ?? []), bonus = cleanItems(step?.bonus ?? []);
      if (!Number.isFinite(price) || price < 0 || !Number.isFinite(count) || count < 0 || !items || !bonus) return null;
      steps.push({ name: text(step?.name, 80), price, count, items, bonus });
    }
    stepups.push({ id: text(stepup.id, 80) || crypto.randomUUID(), name: text(stepup.name, 80), steps });
  }
  const hiddenItems = Array.isArray(body.hiddenItems) ? [...new Set(body.hiddenItems.map(name => text(name, 80)).filter(Boolean))].slice(0, 500) : [];
  return { unit: text(body.unit, 10), packages, itemValues, currencies, exchanges, exchangePick, hiddenItems, stepups };
}

function jsonResponse(data, status = 200) {
  return new Response(JSON.stringify(data), { status, headers: jsonHeaders });
}

function isValidMember(member) {
  return member &&
    typeof member.id === "string" &&
    typeof member.name === "string" &&
    member.name.trim().length > 0 &&
    member.name.length <= 80 &&
    [member.profileKills, member.regionKills, member.totalMin, member.totalSec]
      .every(value => Number.isFinite(value) && value >= 0);
}

function isValidDate(value) {
  return typeof value === "string" && /^\d{4}-\d{2}-\d{2}$/.test(value) &&
    !Number.isNaN(Date.parse(`${value}T00:00:00Z`));
}

async function requireAdmin(request, env) {
  if (!env.ADMIN_TOKEN) return jsonResponse({ error: "관리자 저장 키가 설정되지 않았습니다." }, 503);
  if (request.headers.get("X-Admin-Token") !== env.ADMIN_TOKEN) {
    return jsonResponse({ error: "관리자 저장 키가 올바르지 않습니다." }, 403);
  }
  return null;
}

async function handleManagerApi(request, env, url) {
  if (!env.DB) return jsonResponse({ error: "D1 데이터베이스 바인딩 DB가 없습니다." }, 503);

  if (url.pathname === "/api/manager/settings" && request.method === "GET") {
    const row = await env.DB.prepare(
      "SELECT members, updated_at FROM manager_config WHERE id = 1"
    ).first();
    return jsonResponse(row ? { members: JSON.parse(row.members), updatedAt: row.updated_at } : null);
  }

  if (url.pathname === "/api/manager/settings" && request.method === "PUT") {
    let body;
    try { body = await request.json(); } catch { return jsonResponse({ error: "요청 JSON이 올바르지 않습니다." }, 400); }
    if (!Array.isArray(body.members) || body.members.length > 300 || !body.members.every(isValidMember)) {
      return jsonResponse({ error: "참가자 기본정보를 확인해 주세요." }, 400);
    }

    await env.DB.prepare(`
      INSERT INTO manager_config (id, members, updated_at)
      VALUES (1, ?, CURRENT_TIMESTAMP)
      ON CONFLICT(id) DO UPDATE SET members = excluded.members, updated_at = CURRENT_TIMESTAMP
    `).bind(JSON.stringify(body.members)).run();
    return jsonResponse({ saved: true });
  }

  if (url.pathname === "/api/manager/strategy-draft" && request.method === "GET") {
    await ensureDraftTable(env);
    const row = await env.DB.prepare("SELECT payload, updated_at FROM manager_strategy_draft WHERE id = 1").first();
    return jsonResponse(row ? { payload: JSON.parse(row.payload), updatedAt: row.updated_at } : null);
  }

  if (url.pathname === "/api/manager/strategy-draft" && request.method === "PUT") {
    let body;
    try { body = await request.json(); } catch { return jsonResponse({ error: "요청 JSON이 올바르지 않습니다." }, 400); }
    if (!body.payload || typeof body.payload !== "object" || JSON.stringify(body.payload).length > 900000) {
      return jsonResponse({ error: "임시저장 내용이 올바르지 않습니다." }, 400);
    }
    await ensureDraftTable(env);
    const saved = await env.DB.prepare(`
      INSERT INTO manager_strategy_draft (id, payload, updated_at) VALUES (1, ?, CURRENT_TIMESTAMP)
      ON CONFLICT(id) DO UPDATE SET payload = excluded.payload, updated_at = CURRENT_TIMESTAMP
      RETURNING updated_at
    `).bind(JSON.stringify(body.payload)).first();
    return jsonResponse({ saved: true, updatedAt: saved?.updated_at });
  }

  // 페이지별 작성 중인 내용(공용 초안): 모든 사용자가 같은 내용을 보고 수정한다.
  if (url.pathname === "/api/manager/drafts" && request.method === "GET") {
    const kind = url.searchParams.get("kind");
    if (!draftKinds.has(kind)) return jsonResponse({ error: "초안 종류가 올바르지 않습니다." }, 400);
    await ensureDraftsTable(env);
    const row = await env.DB.prepare("SELECT payload, updated_at FROM manager_drafts WHERE kind = ?").bind(kind).first();
    return jsonResponse(row ? { payload: JSON.parse(row.payload), updatedAt: row.updated_at } : null);
  }

  if (url.pathname === "/api/manager/drafts" && request.method === "PUT") {
    let body;
    try { body = await request.json(); } catch { return jsonResponse({ error: "요청 JSON이 올바르지 않습니다." }, 400); }
    if (!draftKinds.has(body.kind) || !body.payload || typeof body.payload !== "object" ||
        JSON.stringify(body.payload).length > 900000) {
      return jsonResponse({ error: "초안 내용이 올바르지 않습니다." }, 400);
    }
    await ensureDraftsTable(env);
    const saved = await env.DB.prepare(`
      INSERT INTO manager_drafts (kind, payload, updated_at) VALUES (?, ?, CURRENT_TIMESTAMP)
      ON CONFLICT(kind) DO UPDATE SET payload = excluded.payload, updated_at = CURRENT_TIMESTAMP
      RETURNING updated_at
    `).bind(body.kind, JSON.stringify(body.payload)).first();
    return jsonResponse({ saved: true, updatedAt: saved?.updated_at });
  }

  if (url.pathname === "/api/manager/packages" && request.method === "GET") {
    await ensurePackageTable(env);
    const row = await env.DB.prepare("SELECT payload, updated_at FROM package_config WHERE id = 1").first();
    return jsonResponse(row
      ? { currencies: {}, exchanges: [], exchangePick: {}, hiddenItems: [], stepups: [], ...JSON.parse(row.payload), updatedAt: row.updated_at }
      : { unit: "", packages: [], itemValues: {}, currencies: {}, exchanges: [], exchangePick: {}, hiddenItems: [], stepups: [], updatedAt: null });
  }

  if (url.pathname === "/api/manager/packages" && request.method === "PUT") {
    let body;
    try { body = await request.json(); } catch { return jsonResponse({ error: "요청 JSON이 올바르지 않습니다." }, 400); }
    const data = cleanPackages(body);
    if (!data || JSON.stringify(data).length > 400000) return jsonResponse({ error: "패키지 내용을 확인해 주세요." }, 400);
    await ensurePackageTable(env);
    const saved = await env.DB.prepare(`
      INSERT INTO package_config (id, payload, updated_at) VALUES (1, ?, CURRENT_TIMESTAMP)
      ON CONFLICT(id) DO UPDATE SET payload = excluded.payload, updated_at = CURRENT_TIMESTAMP
      RETURNING updated_at
    `).bind(JSON.stringify(data)).first();
    return jsonResponse({ saved: true, updatedAt: saved?.updated_at, ...data });
  }

  if (url.pathname === "/api/manager/guild-members" && request.method === "GET") {
    const guildRequest = new Request("https://cathero-bbo.dami3db0.workers.dev/api/guild", {
      headers: { Accept: "application/json" }
    });
    const response = env.GUILD_WORKER
      ? await env.GUILD_WORKER.fetch(guildRequest)
      : await fetch(guildRequest);
    if (!response.ok) return jsonResponse({ error: "길드원 사이트에서 데이터를 가져오지 못했습니다." }, 502);
    const data = await response.json();
    const members = Array.isArray(data?.members) ? data.members.map(member => ({
      name: String(member.name || "").trim(),
      profileKills: Number(member.bonus) || 0
    })).filter(member => member.name) : [];
    return jsonResponse({ members, sourceUpdatedAt: data?.updatedAt || null });
  }

  if (url.pathname === "/api/manager/snapshots" && request.method === "GET") {
    const kind = url.searchParams.get("kind");
    if (!snapshotKinds.has(kind)) return jsonResponse({ error: "기록 종류가 올바르지 않습니다." }, 400);
    if (kind === "rivals") await ensureRivalsTable(env);
    const rows = await env.DB.prepare(`
      SELECT id, kind, record_date, title, payload, created_at
      FROM ${tableFor(kind)} WHERE kind = ? ORDER BY record_date DESC, id DESC LIMIT 200
    `).bind(kind).all();
    return jsonResponse(rows.results.map(row => ({
      id: row.id,
      kind: row.kind,
      date: row.record_date,
      title: row.title,
      payload: JSON.parse(row.payload),
      createdAt: row.created_at
    })));
  }

  if (url.pathname === "/api/manager/snapshots" && request.method === "POST") {
    let body;
    try { body = await request.json(); } catch { return jsonResponse({ error: "요청 JSON이 올바르지 않습니다." }, 400); }
    if (!snapshotKinds.has(body.kind) || !isValidDate(body.date) ||
        typeof body.title !== "string" || body.title.length > 120 ||
        !body.payload || typeof body.payload !== "object" ||
        JSON.stringify(body.payload).length > 900000) {
      return jsonResponse({ error: "기록의 날짜, 제목 또는 내용이 올바르지 않습니다." }, 400);
    }

    if (body.kind === "rivals") await ensureRivalsTable(env);
    const result = await env.DB.prepare(`
      INSERT INTO ${tableFor(body.kind)} (kind, record_date, title, payload)
      VALUES (?, ?, ?, ?)
    `).bind(body.kind, body.date, body.title.trim() || body.date, JSON.stringify(body.payload)).run();
    return jsonResponse({ saved: true, id: result.meta.last_row_id });
  }

  if (url.pathname.startsWith("/api/manager/snapshots/") && request.method === "PATCH") {
    const id = Number(url.pathname.split("/").at(-1));
    if (!Number.isInteger(id) || id < 1) return jsonResponse({ error: "기록 ID가 올바르지 않습니다." }, 400);
    const kind = url.searchParams.get("kind");
    if (!snapshotKinds.has(kind)) return jsonResponse({ error: "기록 종류가 올바르지 않습니다." }, 400);
    let body;
    try { body = await request.json(); } catch { return jsonResponse({ error: "요청 JSON이 올바르지 않습니다." }, 400); }
    // 제목만 바꾸거나, 기록 수정 시 제목·날짜·내용(payload)을 함께 바꾼다.
    const hasTitle = typeof body.title === "string";
    const title = hasTitle ? body.title.trim() : "";
    const hasPayload = body.payload !== undefined;
    const hasDate = body.date !== undefined;
    if (!hasTitle && !hasPayload && !hasDate) return jsonResponse({ error: "수정할 내용이 없습니다." }, 400);
    if (hasTitle && (!title || title.length > 120)) return jsonResponse({ error: "제목은 1~120자로 입력해 주세요." }, 400);
    if (hasDate && !isValidDate(body.date)) return jsonResponse({ error: "날짜가 올바르지 않습니다." }, 400);
    if (hasPayload && (!body.payload || typeof body.payload !== "object" || JSON.stringify(body.payload).length > 900000)) {
      return jsonResponse({ error: "기록 내용이 올바르지 않습니다." }, 400);
    }
    if (kind === "rivals") await ensureRivalsTable(env);
    const sets = [], values = [];
    if (hasTitle) { sets.push("title = ?"); values.push(title); }
    if (hasDate) { sets.push("record_date = ?"); values.push(body.date); }
    if (hasPayload) { sets.push("payload = ?"); values.push(JSON.stringify(body.payload)); }
    await env.DB.prepare(`UPDATE ${tableFor(kind)} SET ${sets.join(", ")} WHERE id = ? AND kind = ?`).bind(...values, id, kind).run();
    return jsonResponse({ updated: true });
  }

  if (url.pathname.startsWith("/api/manager/snapshots/") && request.method === "DELETE") {
    const denied = await requireAdmin(request, env);
    if (denied) return denied;
    const id = Number(url.pathname.split("/").at(-1));
    if (!Number.isInteger(id) || id < 1) return jsonResponse({ error: "기록 ID가 올바르지 않습니다." }, 400);
    const kind = url.searchParams.get("kind");
    if (kind === "rivals") await ensureRivalsTable(env);
    await env.DB.prepare(`DELETE FROM ${tableFor(kind === "rivals" ? "rivals" : "")} WHERE id = ?`).bind(id).run();
    return jsonResponse({ deleted: true });
  }

  return jsonResponse({ error: "API 경로를 찾을 수 없습니다." }, 404);
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname.startsWith("/api/manager/")) {
      try {
        return await handleManagerApi(request, env, url);
      } catch (error) {
        console.error("Manager API error", error);
        return jsonResponse({ error: "요청을 처리하지 못했습니다. D1 스키마를 확인해 주세요." }, 500);
      }
    }
    return env.ASSETS.fetch(request);
  }
};