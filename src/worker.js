const jsonHeaders = {
  "Content-Type": "application/json; charset=utf-8",
  "Cache-Control": "no-store"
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

    return jsonResponse(row ? { ...JSON.parse(row.config), updatedAt: row.updated_at } : null);
  }

  if (request.method === "PUT") {
    if (!env.ADMIN_TOKEN) {
      return jsonResponse({ error: "관리자 저장 키가 설정되지 않았습니다." }, 503);
    }

    if (request.headers.get("X-Admin-Token") !== env.ADMIN_TOKEN) {
      return jsonResponse({ error: "관리자 저장 키가 올바르지 않습니다." }, 403);
    }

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

export default {
  async fetch(request, env) {
    const url = new URL(request.url);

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