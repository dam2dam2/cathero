// 패키지 효율 계산 (화면과 분리한 순수 함수)
//
// 기준 개당 가치(v): 직접 입력한 값이 있으면 그 값, 없으면 패키지들에서 추정한다.
//   - 아이템 한 종류만 든 패키지는 가격 ÷ 수량이 곧 개당 가격이다.
//   - 모르는 아이템이 하나뿐인 패키지는 (가격 − 아는 아이템 값 합) ÷ 수량으로 구한다.
//   - 후보가 여러 개면 가장 싼 값을 기준으로 삼는다. (그래서 효율 1.00 = 그 아이템의 최저가 수준)
// 패키지 효율 = Σ(수량 × 기준 개당 가치) ÷ 가격. 1보다 클수록 이득이다.
// 실질 개당 가격 = 가격을 아이템 가치 비율로 나눠 배분한 뒤 수량으로 나눈 값 = v ÷ 효율.

const num = value => { const n = Number(value); return Number.isFinite(n) ? n : 0; };

export function cleanPackage(pack) {
  const merged = new Map();
  for (const item of pack?.items || []) {
    const name = String(item?.name ?? "").trim();
    const qty = num(item?.qty);
    if (!name || qty <= 0) continue;
    merged.set(name, (merged.get(name) || 0) + qty);
  }
  return {
    id: String(pack?.id ?? ""),
    name: String(pack?.name ?? "").trim(),
    price: num(pack?.price),
    items: [...merged].map(([name, qty]) => ({ name, qty }))
  };
}

export function analyze(data, selected = []) {
  const packs = (data?.packages || []).map(cleanPackage).filter(pack => pack.items.length);
  const manual = new Map();
  for (const [name, value] of Object.entries(data?.itemValues || {})) {
    if (num(value) > 0) manual.set(name.trim(), num(value));
  }

  // 1) 기준 개당 가치 추정
  const auto = new Map();
  const valueOf = name => manual.get(name) ?? auto.get(name);
  for (let round = 0; round < 30; round += 1) {
    let changed = false;
    for (const pack of packs) {
      if (pack.price <= 0) continue;
      // 직접 입력값이 없는 아이템 중, 나머지가 모두 알려진 경우만 이 패키지에서 후보를 얻는다.
      for (const target of pack.items) {
        if (manual.has(target.name)) continue;
        const others = pack.items.filter(item => item !== target);
        if (others.some(item => valueOf(item.name) === undefined)) continue;
        const rest = pack.price - others.reduce((sum, item) => sum + item.qty * valueOf(item.name), 0);
        if (rest <= 0) continue;
        const candidate = rest / target.qty;
        const current = auto.get(target.name);
        if (current === undefined || candidate < current - 1e-9) { auto.set(target.name, candidate); changed = true; }
      }
    }
    if (!changed) break;
  }

  // 2) 패키지별 효율
  const picked = new Set(selected);
  const rows = packs.map(pack => {
    const known = pack.items.every(item => valueOf(item.name) !== undefined);
    const value = known ? pack.items.reduce((sum, item) => sum + item.qty * valueOf(item.name), 0) : null;
    const efficiency = known && pack.price > 0 ? value / pack.price : null;
    const items = pack.items.map(item => {
      const base = valueOf(item.name);
      return {
        ...item,
        base: base ?? null,
        // 실질 개당 가격: 효율을 알면 v ÷ 효율, 아이템이 하나뿐이면 가격 ÷ 수량
        unit: pack.items.length === 1 && pack.price > 0 ? pack.price / item.qty : efficiency ? base / efficiency : null
      };
    });
    let pickedValue = null, pickedEfficiency = null;
    if (picked.size && known && pack.price > 0) {
      pickedValue = pack.items.filter(item => picked.has(item.name)).reduce((sum, item) => sum + item.qty * valueOf(item.name), 0);
      pickedEfficiency = pickedValue > 0 ? pickedValue / pack.price : null;
    }
    return { ...pack, known, value, efficiency, items, pickedValue, pickedEfficiency };
  });

  // 3) 아이템별 요약: 기준 개당 가치와 가장 싼 패키지
  const names = new Set();
  packs.forEach(pack => pack.items.forEach(item => names.add(item.name)));
  const items = [...names].map(name => {
    const offers = rows
      .map(row => ({ pack: row, item: row.items.find(item => item.name === name) }))
      .filter(entry => entry.item && entry.item.unit != null && entry.pack.price > 0)
      .map(entry => ({ packId: entry.pack.id, packName: entry.pack.name, qty: entry.item.qty, unit: entry.item.unit, single: entry.pack.items.length === 1 }))
      .sort((a, b) => a.unit - b.unit);
    return {
      name,
      base: valueOf(name) ?? null,
      source: manual.has(name) ? "manual" : auto.has(name) ? "auto" : "none",
      best: offers[0] || null,
      offers
    };
  }).sort((a, b) => a.name.localeCompare(b.name, "ko"));

  const key = row => picked.size ? row.pickedEfficiency : row.efficiency;
  const ranked = rows.filter(row => key(row) != null && row.price > 0).sort((a, b) => key(b) - key(a));
  return { rows, items, ranked, key };
}
