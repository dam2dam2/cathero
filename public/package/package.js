import { analyze } from "/package/calc.js";

const app = document.querySelector("#package-app");
const state = { data: null, selected: loadSelected(), error: "" };

function loadSelected() {
  try { const v = JSON.parse(localStorage.getItem("cathero-package-selected") || "[]"); return Array.isArray(v) ? v : []; } catch { return []; }
}
const esc = value => String(value ?? "").replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" })[c]);
const fmt = (value, digits = 1) => value == null ? "-" : Number(value).toLocaleString("ko-KR", { maximumFractionDigits: value >= 100 ? 0 : digits });
const stamp = value => {
  const text = String(value || "");
  const date = new Date(/^\d{4}-\d{2}-\d{2} \d{2}:\d{2}:\d{2}$/.test(text) ? `${text.replace(" ", "T")}Z` : text);
  return Number.isNaN(date.getTime()) ? "" : date.toLocaleString("ko-KR", { timeZone: "Asia/Seoul", year: "numeric", month: "numeric", day: "numeric", hour: "2-digit", minute: "2-digit" });
};
const percent = eff => {
  const diff = (eff - 1) * 100;
  return Math.abs(diff) < 0.05 ? "기준" : `${diff > 0 ? "+" : ""}${diff.toFixed(1)}%`;
};

function render() {
  if (state.error) { app.innerHTML = `<div class="pkg-empty">${esc(state.error)}</div>`; return; }
  const data = state.data;
  if (!data) return;
  const unit = esc(data.unit || "");
  const result = analyze(data, state.selected);
  if (!result.rows.length && !result.stepups.length) {
    app.innerHTML = `<div class="pkg-empty">아직 등록된 패키지가 없습니다.</div>`;
    return;
  }
  const picking = state.selected.length > 0;
  const many = result.ranked.length > 1; // 하나뿐이면 '추천' 비교가 의미 없다
    const only = result.ranked.length === 1 ? result.ranked[0] : null;
  const unrated = result.rows.filter(row => !row.known);

  const hidden = new Set(state.data?.hiddenItems || []);
  const chips = result.items.filter(item => !hidden.has(item.name)).map(item => `<button type="button" class="pkg-chip${state.selected.includes(item.name) ? " on" : ""}" data-pick="${esc(item.name)}" aria-pressed="${state.selected.includes(item.name)}">${esc(item.name)}</button>`).join("");

  const rankRows = result.ranked.map((row, index) => {
    const eff = result.key(row);
    return `<tr class="${many && index === 0 ? "top" : ""}">
      <td class="rank">${index + 1}</td>
      <td class="left"><div class="pkg-goods">${row.items.map(item => `<span class="pkg-good${item.currency ? " coin" : ""}"><b>${esc(item.name)}</b> <em>${fmt(item.qty, 2)}개</em></span>`).join('<span class="pkg-plus">+</span>')}${many && index === 0 ? `<span class="pkg-badge">추천</span>` : ""}</div>
        <div class="pkg-name">${row.kind === "stepup" ? `<span class="pkg-tag step">스텝업</span> ${esc(row.name)} · ${esc(row.label)}${row.best && row.steps > 1 && row.upTo < row.steps ? " (가장 효율적인 지점)" : ""}` : esc(row.name || "(이름 없음)")}</div>
        ${row.hasCurrency ? `<div class="pkg-contents coin">재화 환산 ${fmt(row.currencyCost, 2)} ${unit} 제외 → 아이템 값 ${fmt(row.itemPrice, 2)} ${unit}</div>` : ""}</td>
      <td>${fmt(row.price, 2)} ${unit}</td>
      <td class="eff"><b>${eff.toFixed(2)}</b><small class="${eff >= 1 ? "good" : "bad"}">${percent(eff)}</small></td>
    </tr>`;
  }).join("");

  // 구성: 패키지명 대신 아이템과 수량으로 보여 준다(스텝업은 표시와 단계만 덧붙인다).
  const composition = offer => `${offer.kind === "stepup" ? `<span class="pkg-tag step">스텝업</span> <small>${esc(offer.label)}</small> ` : ""}<span class="pkg-comp">${(offer.goods || []).map(g => `<span class="pkg-comp-item${g.currency ? " coin" : ""}"><b>${esc(g.name)}</b> ${fmt(g.qty, 2)}개</span>`).join('<span class="pkg-plus">+</span>')}</span>`;
  const itemRows = result.items.map(item => {
    const offers = item.offers.map((offer, i) => `<span class="pkg-offer${i === 0 ? " first" : ""}"><b>${fmt(offer.unit, 2)}</b> ${composition(offer)}${offer.single ? "" : "<sup>*</sup>"}</span>`).join("");
    return `<tr>
      <td class="left"><strong>${esc(item.name)}</strong>${item.exchange ? `<div class="pkg-exch">${item.exchange.options.map(option => `<span class="${option.to === item.exchange.via && option.value != null ? "used" : ""}">${esc(item.name)} ${fmt(option.fromQty, 2)}개 → ${esc(option.to)} ${fmt(option.toQty, 2)}개${option.value != null ? ` (개당 ${fmt(option.value, 2)} ${unit})` : " (가치 모름)"}</span>`).join("")}<small>${item.exchange.via ? `교환 기준: ${esc(item.exchange.via)}` : "교환 대상의 가치를 몰라 계산하지 못했습니다"}</small></div>` : ""}</td>
      <td>${item.best ? `<b class="unit">${fmt(item.best.unit, 2)}</b> ${unit}` : "-"}</td>
      <td class="left">${item.best ? composition(item.best) : "<span class=\"muted\">기준 부족</span>"}</td>
      <td class="left offers">${offers || ""}</td>
    </tr>`;
  }).join("");

  const goods = (list, times = 1) => list.map(item => `<span class="pkg-good"><b>${esc(item.name)}</b> <em>${fmt(item.qty * times, 2)}개</em></span>`).join('<span class="pkg-plus">+</span>');
  const stepupHtml = result.stepups.map(stepup => {
    const total = stepup.total;
    const bestStep = stepup.steps.find(step => step.index === stepup.bestIndex);
    const rows = stepup.steps.map(step => `<tr class="${step.index === stepup.bestIndex ? "top" : ""}">
      <td class="rank">${step.index}단계</td>
      <td class="left"><div class="pkg-goods">${goods(step.items, step.count) || "-"}</div>
        ${step.bonus.length ? `<div class="pkg-bonus"><span>보너스</span><div class="pkg-goods">${goods(step.bonus)}</div></div>` : ""}
        <div class="pkg-name">${step.name ? `${esc(step.name)} · ` : ""}${fmt(step.price, 2)} ${unit} × ${fmt(step.count, 2)} = ${fmt(step.cost, 2)} ${unit}</div>
        ${step.unknown.length ? `<div class="pkg-note warn">${step.baseEfficiency != null ? "보너스 포함 효율은" : "효율은"} 가치를 모르는 아이템 때문에 계산하지 못했습니다: ${step.unknown.map(esc).join(", ")}</div>` : ""}</td>
      <td class="eff base">${step.baseEfficiency != null ? `<b>${step.baseEfficiency.toFixed(2)}</b><small class="${step.baseEfficiency >= 1 ? "good" : "bad"}">${percent(step.baseEfficiency)}</small>` : "-"}</td>
      <td class="eff">${step.efficiency != null ? `<b>${step.efficiency.toFixed(2)}</b><small class="${step.efficiency >= 1 ? "good" : "bad"}">${percent(step.efficiency)}</small>` : "-"}</td>
      <td>${fmt(step.cumCost, 2)} ${unit}</td>
      <td class="eff">${step.cumEfficiency != null ? `<b>${step.cumEfficiency.toFixed(2)}</b><small class="${step.cumEfficiency >= 1 ? "good" : "bad"}">${percent(step.cumEfficiency)}</small>${step.index === stepup.bestIndex && stepup.steps.length > 1 ? ` <span class="pkg-badge">최고</span>` : ""}` : "-"}</td>
    </tr>`).join("");
    const first = stepup === result.stepups[0];
    return `<details class="panel pkg-panel pkg-stepup"${first ? " open" : ""}><summary><span class="pkg-tag step">스텝업</span> <strong>${esc(stepup.name || "스텝업")}</strong>
        <span class="pkg-sum">${total ? `전체 ${total.cumEfficiency.toFixed(2)}` : "전체 계산 불가"}${bestStep && stepup.steps.length > 1 ? ` · 최고 ${bestStep.index}단계까지 ${(picking ? bestStep.cumPickedEfficiency : bestStep.cumEfficiency)?.toFixed(2) ?? "-"}` : ""}</span></summary>
      <p class="pkg-hint">구간 효율은 그 단계만, 누적 효율은 1단계부터 그 단계까지 모두 했을 때입니다.</p>
      <div class="pkg-summary">
        ${total ? `<span>전체(${stepup.steps.length}단계) 효율 <b>${total.cumEfficiency.toFixed(2)}</b> <small class="${total.cumEfficiency >= 1 ? "good" : "bad"}">${percent(total.cumEfficiency)}</small></span><span>총 비용 <b>${fmt(total.cumCost, 2)} ${unit}</b></span>` : `<span>전체 효율을 계산할 수 없습니다 (가치를 모르는 아이템이 있습니다)</span>`}
        ${bestStep && stepup.steps.length > 1 ? `<span>가장 효율적인 지점 <b>${bestStep.index}단계까지</b> (누적 ${bestStep.cumEfficiency.toFixed(2)})</span>` : ""}
      </div>
      <div class="table-wrap"><table class="pkg-table"><thead><tr><th>단계</th><th class="left">받는 것 (구매 횟수 반영)</th><th title="보너스를 빼고 패키지 1개만 샀을 때">패키지 1개만<br>(보너스 제외)</th><th>구간 효율<br>(보너스 포함)</th><th>누적 비용</th><th>누적 효율</th></tr></thead><tbody>${rows}</tbody></table></div>
    </details>`;
  }).join("");

  app.innerHTML = `
    <section class="panel pkg-panel">
      <div class="pkg-head"><div><p class="section-kicker">PICK</p><h2>${picking ? "선택한 아이템 기준 추천" : "어떤 패키지가 좋을까"}</h2></div>
        <p class="pkg-hint">${picking ? "선택한 아이템의 가치만 계산합니다." : "필요한 아이템을 누르면 그 아이템 기준으로 다시 순위를 매깁니다."}</p></div>
      <div class="pkg-chips">${chips}${picking ? `<button type="button" class="pkg-chip clear" data-clear="1">선택 해제</button>` : ""}</div>
      ${result.ranked.length ? "" : `<div class="pkg-empty">${picking ? "선택한 아이템이 든 패키지가 없거나 기준 가치를 알 수 없습니다." : "비교할 수 있는 패키지가 없습니다. 기준 가치가 필요합니다."}</div>`}
      ${only ? `<div class="pkg-best only"><span>등록된 패키지가 하나라서 비교 없이 개당 가격만 계산합니다.</span></div>` : ""}
      ${result.currencies.length ? `<p class="pkg-note">재화 환산: ${result.currencies.map(coin => `${esc(coin.name)} 1개 = ${fmt(coin.rate, 3)} ${unit}`).join(" · ")} (가격에서 먼저 뺀 뒤 아이템 값을 계산합니다)</p>` : ""}
      ${result.rows.some(row => row.over) ? `<p class="pkg-note warn">재화 환산액이 가격 이상이라 계산할 수 없는 패키지: ${result.rows.filter(row => row.over).map(row => row.items.map(item => `${esc(item.name)} ${fmt(item.qty, 2)}개`).join(" + ")).join(" / ")} — 재화 환산값을 확인하세요.</p>` : ""}
      ${result.ranked.length ? `<div class="table-wrap"><table class="pkg-table"><thead><tr><th>순위</th><th class="left">구성</th><th>가격</th><th>효율</th></tr></thead><tbody>${rankRows}</tbody></table></div>` : ""}
      ${unrated.length && !picking ? `<p class="pkg-note">기준 가치를 알 수 없어 순위에서 뺀 패키지: ${unrated.map(row => row.items.map(item => `${esc(item.name)} ${fmt(item.qty, 2)}개`).join(" + ")).join(" / ")} (게임 재화가 들어 있다면 관리 사이트에서 환산값을 등록하세요)</p>` : ""}
    </section>
    <section class="panel pkg-panel">
      <div class="pkg-head"><div><p class="section-kicker">PER ITEM</p><h2>아이템 개당 가격</h2></div>
        <p class="pkg-hint">아이템별로 가장 싸게 사는 패키지입니다. * 표시는 여러 아이템이 든 패키지라 가치 비율로 가격을 나눈 값입니다.</p></div>
      <div class="table-wrap"><table class="pkg-table"><thead><tr><th class="left">아이템</th><th>최저 개당 가격</th><th class="left">가장 싼 구성</th><th class="left">패키지별 개당 가격 (싼 순)</th></tr></thead><tbody>${itemRows}</tbody></table></div>
    </section>
    ${result.stepups.length ? `<section class="pkg-stepups"><div class="pkg-head"><div><p class="section-kicker">STEP UP</p><h2>스텝업 (${result.stepups.length}개 · 최근 등록 순)</h2></div><p class="pkg-hint">지난 스텝업도 모두 보관됩니다. 누르면 펼쳐집니다.</p></div>${stepupHtml}</section>` : ""}
    <p class="pkg-foot">효율 = (아이템 수량 × 기준 개당 가치)의 합 ÷ 가격. 1보다 크면 기준보다 이득입니다. 기준 개당 가치는 각 아이템의 가장 싼 단가로 자동 계산하며, 관리 사이트에서 직접 정한 값이 있으면 그 값을 씁니다.${data.updatedAt ? ` · 마지막 수정 ${esc(stamp(data.updatedAt))}` : ""}</p>`;
}

app.addEventListener("click", event => {
  const pick = event.target.closest("[data-pick]");
  if (pick) {
    const name = pick.dataset.pick;
    state.selected = state.selected.includes(name) ? state.selected.filter(n => n !== name) : [...state.selected, name];
  } else if (event.target.closest("[data-clear]")) state.selected = [];
  else return;
  try { localStorage.setItem("cathero-package-selected", JSON.stringify(state.selected)); } catch { /* 무시 */ }
  render();
});

fetch("/api/packages", { headers: { Accept: "application/json" } })
  .then(response => response.ok ? response.json() : Promise.reject(new Error("불러오지 못했습니다.")))
  .then(data => { state.data = data; state.selected = state.selected.filter(name => !(data.hiddenItems || []).includes(name) && (data.packages || []).some(p => (p.items || []).some(i => String(i.name).trim() === name))); render(); })
  .catch(error => { state.error = error.message || "불러오지 못했습니다."; render(); });
