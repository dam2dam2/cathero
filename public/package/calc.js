// 패키지 효율 계산 (화면과 분리한 순수 함수)
//
// 기준 개당 가치(v): 직접 입력한 값이 있으면 그 값, 없으면 패키지들에서 추정한다.
//   - 아이템 한 종류만 든 패키지는 가격 ÷ 수량이 곧 개당 가격이다.
//   - 모르는 아이템이 하나뿐인 패키지는 (가격 − 아는 아이템 값 합) ÷ 수량으로 구한다.
//   - 후보가 여러 개면 가장 싼 값을 기준으로 삼는다. (그래서 효율 1.00 = 그 아이템의 최저가 수준)
// 게임 내 재화(예: 검은 보석)는 'currencies'에 1개당 실제 돈 환산값을 등록한다. 패키지 가격에서 재화 환산액(수량 × 환산값)을
//   먼저 빼고 남은 금액을 나머지 아이템의 값으로 본다. 예) 37000원 = A 25개 + 검은 보석 3700개(1개 5원) → A는 (37000 − 18500) ÷ 25 = 740원.
// 패키지 효율 = Σ(아이템 수량 × 기준 개당 가치) ÷ (가격 − 재화 환산액). 1보다 클수록 이득이다.
// 실질 개당 가격 = (가격 − 재화 환산액)을 아이템 가치 비율로 나눠 배분한 뒤 수량으로 나눈 값 = v ÷ 효율.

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

  // 재화: 이름 → 1개당 실제 돈 환산값 (항상 이 값을 쓴다)
  const currency = new Map();
  for (const [name, rate] of Object.entries(data?.currencies || {})) {
    if (num(rate) > 0) currency.set(name.trim(), num(rate));
  }

  // 1) 기준 개당 가치 추정
  const auto = new Map();
  const valueOf = name => currency.get(name) ?? manual.get(name) ?? auto.get(name);
  for (let round = 0; round < 30; round += 1) {
    let changed = false;
    for (const pack of packs) {
      if (pack.price <= 0) continue;
      // 직접 입력값이 없는 아이템 중, 나머지가 모두 알려진 경우만 이 패키지에서 후보를 얻는다.
      for (const target of pack.items) {
        if (manual.has(target.name) || currency.has(target.name)) continue;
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

  // 2) 패키지별 효율 (재화 환산액을 가격에서 먼저 뺀다)
  const picked = new Set(selected);
  const rows = packs.map(pack => {
    const known = pack.items.every(item => valueOf(item.name) !== undefined);
    const coins = pack.items.filter(item => currency.has(item.name));
    const goods = pack.items.filter(item => !currency.has(item.name));
    const currencyCost = coins.reduce((sum, item) => sum + item.qty * currency.get(item.name), 0);
    const itemPrice = pack.price - currencyCost; // 재화를 뺀 뒤 아이템 값으로 치르는 금액
    const over = coins.length > 0 && goods.length > 0 && itemPrice <= 0; // 재화 환산액이 가격 이상
    const value = known ? goods.reduce((sum, item) => sum + item.qty * valueOf(item.name), 0) : null;
    const rated = known && goods.length > 0 && pack.price > 0 && itemPrice > 0;
    const efficiency = rated ? value / itemPrice : null;
    const items = pack.items.map(item => {
      const isCoin = currency.has(item.name);
      const base = valueOf(item.name);
      return {
        ...item,
        currency: isCoin,
        base: base ?? null,
        // 재화는 환산값 그대로, 아이템은 한 종류뿐이면 (가격 − 재화) ÷ 수량, 아니면 v ÷ 효율
        unit: isCoin ? base : goods.length === 1 && itemPrice > 0 ? itemPrice / item.qty : efficiency ? base / efficiency : null
      };
    });
    let pickedValue = null, pickedEfficiency = null;
    if (picked.size && rated) {
      pickedValue = goods.filter(item => picked.has(item.name)).reduce((sum, item) => sum + item.qty * valueOf(item.name), 0);
      pickedEfficiency = pickedValue > 0 ? pickedValue / itemPrice : null;
    }
    return { ...pack, known, value, efficiency, items, currencyCost, itemPrice, over, hasCurrency: coins.length > 0, pickedValue, pickedEfficiency };
  });

  // 3) 아이템별 요약: 기준 개당 가치와 가장 싼 패키지
  const names = new Set();
  packs.forEach(pack => pack.items.forEach(item => { if (!currency.has(item.name)) names.add(item.name); }));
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
  const currencies = [...currency].map(([name, rate]) => ({ name, rate }));
  return { rows, items, ranked, key, currencies };
}
