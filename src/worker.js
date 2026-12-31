const jsonHeaders = {
  "Content-Type": "application/json; charset=utf-8",
  "Cache-Control": "no-store"
};

const defaultGuildConfig = {
  serverBonus: 6,
  members: [
    ["뽀청천", 350.5, 0], ["뽀댕댕", 349.3, 15], ["뽀시핑", 329.2, 5],
    ["뽀시냥", 260.5, 0], ["뽀스타", 245.1, 5], ["뽀봉", 208.2, 5],
    ["뽀빠이", 211.2, 0], ["뽀라돌이", 184.2, 0], ["뽀카리", 166, 0],
    ["뽀맨", 175.1, 5], ["뽀따빅", 173.8, 5], ["뽀무룩", 180.2, 5],
    ["뽀시태공", 151.1, 0], ["뽀나스", 157.3, 0], ["뽀송송", 116.9, 0],
    ["뽀글이", 101.9, 0], ["뽀대", 85.3, 0], ["십캣", 4, 0],
    ["뽀텐", 96.3, 5], ["뽀시", 73, 0], ["실험", 150, 5]
  ].map(([name, bonus, battleBonus], index) => ({
    id: `member-${index + 1}`, name, bonus, battleBonus
  }))
};

function jsonResponse(data, status = 200) {
  return new Response(JSON.stringify(data), {
    status,
    headers: jsonHeaders
  });
}

function validateConfig(config) {
  if (!config || !Array.isArray(config.members) || !Number.isFinite(config.serverBonus)) {
    return false;
  }

  return config.members.every(member =>
    member &&
    typeof member.id === "string" &&
    typeof member.name === "string" &&
    member.name.length <= 80 &&
    Number.isFinite(member.bonus) &&
    Number.isFinite(member.battleBonus)
  );
}

async function handleApi(request, env) {
  if (!env.DB) {
    return jsonResponse({ error: "D1 데이터베이스가 연결되지 않았습니다." }, 503);
  }

  if (request.method === "GET") {
    const row = await env.DB.prepare(
      "SELECT config, updated_at FROM guild_config WHERE id = 1"
    ).first();

    return jsonResponse(row ? { ...JSON.parse(row.config), updatedAt: row.updated_at } : defaultGuildConfig);
  }

  if (request.method === "PUT") {
    let config;
    try {
      config = await request.json();
    } catch {
      return jsonResponse({ error: "요청 형식이 올바르지 않습니다." }, 400);
    }

    if (!validateConfig(config)) {
      return jsonResponse({ error: "길드원 정보를 확인해 주세요." }, 400);
    }

    const serialized = JSON.stringify({
      members: config.members,
      serverBonus: config.serverBonus
    });

    await env.DB.prepare(`
      INSERT INTO guild_config (id, config, updated_at)
      VALUES (1, ?, CURRENT_TIMESTAMP)
      ON CONFLICT(id) DO UPDATE SET
        config = excluded.config,
        updated_at = CURRENT_TIMESTAMP
    `).bind(serialized).run();

    return jsonResponse({ saved: true });
  }

  return jsonResponse({ error: "지원하지 않는 요청입니다." }, 405);
}

// 패키지 효율 데이터(관리 사이트에서 입력, 여기서는 읽기만 한다)
async function handlePackages(request, env) {
  if (request.method !== "GET") return jsonResponse({ error: "지원하지 않는 요청입니다." }, 405);
  if (!env.DB) return jsonResponse({ error: "D1 데이터베이스가 연결되지 않았습니다." }, 503);
  await env.DB.prepare(`CREATE TABLE IF NOT EXISTS package_config (
    id INTEGER PRIMARY KEY CHECK (id = 1), payload TEXT NOT NULL,
    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)`).run();
  const row = await env.DB.prepare("SELECT payload, updated_at FROM package_config WHERE id = 1").first();
  return jsonResponse(row
    ? { currencies: {}, exchanges: [], exchangePick: {}, hiddenItems: [], stepups: [], ...JSON.parse(row.payload), updatedAt: row.updated_at }
    : { unit: "", packages: [], itemValues: {}, currencies: {}, exchanges: [], exchangePick: {}, hiddenItems: [], stepups: [], updatedAt: null });
}

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    if (url.pathname === "/api/packages") {
      try {
        return await handlePackages(request, env);
      } catch (error) {
        console.error("Packages API error", error);
        return jsonResponse({ error: "저장소에 연결하지 못했습니다." }, 500);
      }
    }

    if (url.pathname === "/api/guild") {
      try {
        return await handleApi(request, env);
      } catch (error) {
        console.error("Guild API error", error);
        return jsonResponse({ error: "저장소에 연결하지 못했습니다." }, 500);
      }
    }

    return env.ASSETS.fetch(request);
  }
};