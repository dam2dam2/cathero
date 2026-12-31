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

  // 교환 규칙: "A fromQty개 = X toQty개" (A로 X를 바꿀 수 있다). 같은 A에 여러 규칙이 있으면 가장 값어치 높은 쪽을 기준으로 삼고,
  // 교환 기준(exchangePick)을 정해 두었으면 그 아이템 기준으로 계산한다.
  const rules = (data?.exchanges || []).map(rule => ({
    from: String(rule?.from ?? "").trim(), to: String(rule?.to ?? "").trim(), fromQty: num(rule?.fromQty), toQty: num(rule?.toQty)
  })).filter(rule => rule.from && rule.to && rule.from !== rule.to && rule.fromQty > 0 && rule.toQty > 0);
  const pick = data?.exchangePick || {};

  // 1) 기준 개당 가치 추정. 직접 입력·재화 환산·교환으로 정해진 값(fixed)은 그대로 두고, 나머지를 패키지 가격에서 역산한다.
  // viaMap: 교환으로 값이 정해진 아이템 → 그 값의 기준이 된 아이템. 어떤 아이템 값이 T에 달려 있으면(교환 사슬 포함),
  //   그 아이템이 든 패키지에서 거꾸로 T의 값을 구하면 순환(T → 그 아이템 → T)이 되어 값이 엉뚱해지므로 그 후보는 쓰지 않는다.
  const propagate = (fixed, viaMap = new Map()) => {
    const dependsOn = (name, target, seen = new Set()) => {
      const via = viaMap.get(name);
      if (!via || seen.has(name)) return false;
      if (via === target) return true;
      seen.add(name);
      return dependsOn(via, target, seen);
    };
    const auto = new Map();
    const valueOf = name => fixed.get(name) ?? auto.get(name);
    for (let round = 0; round < 30; round += 1) {
      let changed = false;
      for (const pack of packs) {
        if (pack.price <= 0) continue;
        // 값이 고정되지 않은 아이템 중, 나머지가 모두 알려진 경우만 이 패키지에서 후보를 얻는다.
        for (const target of pack.items) {
          if (fixed.has(target.name)) continue;
          const others = pack.items.filter(item => item !== target);
          if (others.some(item => valueOf(item.name) === undefined)) continue;
          if (others.some(item => dependsOn(item.name, target.name))) continue;
          const rest = pack.price - others.reduce((sum, item) => sum + item.qty * valueOf(item.name), 0);
          if (rest <= 0) continue;
          const candidate = rest / target.qty;
          const current = auto.get(target.name);
          if (current === undefined || candidate < current - 1e-9) { auto.set(target.name, candidate); changed = true; }
        }
      }
      if (!changed) break;
    }
    return { auto, valueOf };
  };
  const base = new Map([...manual, ...currency]);
  let exchange = new Map(); // 이름 → { value, via, options }
  let solved = propagate(base);
  for (let pass = 0; pass < 6 && rules.length; pass += 1) {
    const next = new Map();
    for (const from of new Set(rules.map(rule => rule.from))) {
      if (base.has(from)) continue;
      const options = rules.filter(rule => rule.from === from).map(rule => {
        const target = solved.valueOf(rule.to);
        return { to: rule.to, fromQty: rule.fromQty, toQty: rule.toQty, value: target === undefined ? null : target * rule.toQty / rule.fromQty };
      });
      const usable = options.filter(option => option.value != null);
      const chosen = usable.find(option => option.to === pick[from]) || usable.sort((x, y) => y.value - x.value)[0];
      if (chosen) next.set(from, { value: chosen.value, via: chosen.to, options });
      else next.set(from, { value: null, via: null, options });
    }
    const same = [...next].every(([name, info]) => exchange.get(name)?.value === info.value) && next.size === exchange.size;
    exchange = next;
    const fixed = new Map(base), viaMap = new Map();
    exchange.forEach((info, name) => { if (info.value != null) { fixed.set(name, info.value); viaMap.set(name, info.via); } });
    solved = propagate(fixed, viaMap);
    if (same) break;
  }
  const { auto, valueOf } = solved;

  // 2) 패키지별 효율 (재화 환산액을 가격에서 먼저 뺀다)
  const picked = new Set(selected);
  // 선택한 아이템으로 바꿀 수 있는 아이템(교환 사슬)도 선택한 것으로 센다. 예) 룬 소환서를 고르면 '영웅 특수룬 소환권(= 룬 소환서 1111개)'의 가치도 포함.
  const isPicked = name => {
    const seen = new Set();
    for (let cur = name; cur && !seen.has(cur); cur = exchange.get(cur)?.via) {
      if (picked.has(cur)) return true;
      seen.add(cur);
    }
    return false;
  };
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
    // 순위에는 선택한 아이템이 실제로 든 패키지만 올린다. (교환으로 이어진 아이템만 든 패키지는 관련 없는 것으로 본다.)
    if (picked.size && rated && pack.items.some(item => picked.has(item.name))) {
      pickedValue = goods.filter(item => isPicked(item.name)).reduce((sum, item) => sum + item.qty * valueOf(item.name), 0);
      pickedEfficiency = pickedValue > 0 ? pickedValue / itemPrice : null;
    }
    return { ...pack, known, value, efficiency, items, currencyCost, itemPrice, over, hasCurrency: coins.length > 0, pickedValue, pickedEfficiency };
  });

  // 3) 스텝업: 단계마다 패키지를 정해진 횟수만큼 사면 보너스 아이템을 더 준다.
  //    일반 패키지와 같은 기준으로 비교한다: 효율 = (받는 아이템·보너스의 가치) ÷ (낸 돈 − 직접 산 재화 환산액).
  //    구간 효율은 그 단계만, 누적 효율은 1단계부터 그 단계까지의 합계다. 보너스로 받는 재화는 환산값만큼 가치로 본다.
  //    가치를 모르는 아이템이 있으면 그 단계와 이후 누적은 계산하지 않는다.
  const goodsOf = list => {
    const merged = new Map();
    for (const item of list || []) {
      const name = String(item?.name ?? "").trim(), qty = num(item?.qty);
      if (name && qty > 0) merged.set(name, (merged.get(name) || 0) + qty);
    }
    return [...merged].map(([name, qty]) => ({ name, qty }));
  };
  const stepups = (data?.stepups || []).map(stepup => {
    let cumCost = 0, cumNet = 0, cumValue = 0, cumPicked = 0, cumBroken = false, hasPicked = false;
    const cumQty = new Map();
    const steps = (stepup?.steps || []).map((step, index) => {
      const count = num(step?.count) > 0 ? num(step.count) : 1;
      const price = num(step?.price);
      const items = goodsOf(step?.items), bonus = goodsOf(step?.bonus);
      const unknown = [...new Set([...items, ...bonus].filter(item => valueOf(item.name) === undefined).map(item => item.name))];
      const worth = item => item.qty * (valueOf(item.name) ?? 0);
      const cost = price * count;
      const coinCost = items.filter(item => currency.has(item.name)).reduce((sum, item) => sum + worth(item) * count, 0);
      const netCost = cost - coinCost;
      const itemsValue = unknown.length ? null : items.filter(item => !currency.has(item.name)).reduce((sum, item) => sum + worth(item) * count, 0);
      const bonusValue = unknown.length ? null : bonus.reduce((sum, item) => sum + worth(item), 0);
      const value = unknown.length ? null : itemsValue + bonusValue;
      // 패키지 1개만 샀을 때(보너스 제외)의 효율: 보너스 가치를 몰라도 구성 아이템의 가치만 알면 계산한다.
      const goodsOnly = items.filter(item => !currency.has(item.name));
      const baseUnknown = items.some(item => valueOf(item.name) === undefined);
      const baseNet = price - items.filter(item => currency.has(item.name)).reduce((sum, item) => sum + worth(item), 0);
      const baseEfficiency = !baseUnknown && goodsOnly.length && baseNet > 0 ? goodsOnly.reduce((sum, item) => sum + worth(item), 0) / baseNet : null;
      if (unknown.length || netCost <= 0) cumBroken = true;
      cumCost += cost; cumNet += netCost;
      const received = new Map();
      items.forEach(item => received.set(item.name, (received.get(item.name) || 0) + item.qty * count));
      bonus.forEach(item => received.set(item.name, (received.get(item.name) || 0) + item.qty));
      received.forEach((qty, name) => { cumQty.set(name, (cumQty.get(name) || 0) + qty); if (picked.has(name)) hasPicked = true; });
      if (!cumBroken) {
        cumValue += value;
        received.forEach((qty, name) => { if (isPicked(name) && !currency.has(name)) cumPicked += qty * valueOf(name); });
      }
      return {
        index: index + 1, name: String(step?.name ?? "").trim(), count, price, cost, coinCost, netCost, items, bonus, unknown,
        itemsValue, bonusValue, value, baseEfficiency,
        efficiency: value != null && netCost > 0 ? value / netCost : null,
        cumCost, cumNet,
        cumEfficiency: cumBroken ? null : cumValue / cumNet,
        cumPickedEfficiency: cumBroken || !picked.size || !hasPicked ? null : (cumPicked > 0 ? cumPicked / cumNet : null),
        cumGoods: [...cumQty].map(([name, qty]) => ({ name, qty, currency: currency.has(name) }))
      };
    });
    const keyOf = step => picked.size ? step.cumPickedEfficiency : step.cumEfficiency;
    const rated = steps.filter(step => keyOf(step) != null);
    const best = rated.length ? rated.reduce((top, step) => keyOf(step) > keyOf(top) + 1e-9 ? step : top) : null;
    const last = steps[steps.length - 1];
    return {
      id: String(stepup?.id ?? ""), name: String(stepup?.name ?? "").trim(),
      steps, bestIndex: best?.index ?? null, total: last && last.cumEfficiency != null ? last : null
    };
  }).filter(stepup => stepup.steps.length)
    .reverse(); // 나중에 등록한 스텝업이 먼저

  // 4) 아이템별 요약: 기준 개당 가치와 가장 싼 구성(패키지·스텝업 모두)
  const names = new Set();
  packs.forEach(pack => pack.items.forEach(item => { if (!currency.has(item.name)) names.add(item.name); }));
  stepups.forEach(stepup => stepup.steps.forEach(step => [...step.items, ...step.bonus].forEach(item => { if (!currency.has(item.name)) names.add(item.name); })));
  const stepOffers = name => stepups.flatMap(stepup => {
    const points = new Map();
    const last = stepup.steps[stepup.steps.length - 1];
    if (last?.cumEfficiency != null) points.set(last.index, last);
    const top = stepup.steps.find(step => step.index === stepup.bestIndex);
    if (top?.cumEfficiency != null) points.set(top.index, top);
    return [...points.values()].map(step => {
      const got = step.cumGoods.find(goods => goods.name === name);
      const v = valueOf(name);
      if (!got || v === undefined || !step.cumEfficiency) return null;
      return {
        kind: "stepup", packId: stepup.id, packName: stepup.name || "스텝업",
        label: step.index === last.index ? `전체 ${stepup.steps.length}단계` : `${step.index}단계까지`,
        qty: got.qty, unit: v / step.cumEfficiency, single: false, goods: step.cumGoods
      };
    }).filter(Boolean);
  });
  const items = [...names].map(name => {
    const offers = [
      ...rows
        .map(row => ({ pack: row, item: row.items.find(item => item.name === name) }))
        .filter(entry => entry.item && entry.item.unit != null && entry.pack.price > 0)
        .map(entry => ({ kind: "package", packId: entry.pack.id, packName: entry.pack.name, qty: entry.item.qty, unit: entry.item.unit, single: entry.pack.items.length === 1,
          goods: entry.pack.items.map(item => ({ name: item.name, qty: item.qty, currency: currency.has(item.name) })) })),
      ...stepOffers(name)
    ].sort((a, b) => a.unit - b.unit);
    return {
      name,
      base: valueOf(name) ?? null,
      source: manual.has(name) ? "manual" : exchange.get(name)?.value != null ? "exchange" : auto.has(name) ? "auto" : "none",
      exchange: exchange.get(name) ? { via: exchange.get(name).via, options: exchange.get(name).options } : null,
      best: offers[0] || null,
      offers
    };
  }).sort((a, b) => a.name.localeCompare(b.name, "ko"));

  // 5) 순위: 일반 패키지와 스텝업(전체·가장 효율적인 지점)을 함께 놓고 비교한다.
  const keyOf = row => picked.size ? row.pickedEfficiency : row.efficiency;
  const stepRows = stepups.flatMap(stepup => {
    const last = stepup.steps[stepup.steps.length - 1];
    const top = stepup.steps.find(step => step.index === stepup.bestIndex);
    return [...new Map([last, top].filter(Boolean).map(step => [step.index, step])).values()].map(step => ({
      kind: "stepup", id: `${stepup.id}:${step.index}`, name: stepup.name || "스텝업",
      label: step.index === last.index ? `전체 ${stepup.steps.length}단계` : `${step.index}단계까지`,
      steps: stepup.steps.length, upTo: step.index, price: step.cumCost,
      items: step.cumGoods, efficiency: step.cumEfficiency, pickedEfficiency: step.cumPickedEfficiency, best: step.index === stepup.bestIndex
    }));
  });
  const key = keyOf;
  const ranked = [...rows.map(row => ({ ...row, kind: "package" })), ...stepRows]
    .filter(row => key(row) != null && row.price > 0).sort((a, b) => key(b) - key(a));
  const currencies = [...currency].map(([name, rate]) => ({ name, rate }));
  return { rows, items, ranked, key, currencies, stepups };
}
