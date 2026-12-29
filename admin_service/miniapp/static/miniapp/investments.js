/* Investment UI. Decimal strings are presentation data, never JS money arithmetic. */
(function () {
  "use strict";
  const root = document.getElementById("investmentsApp");
  if (!root) return;
  const demo = Boolean(root.closest("[data-investments-demo]"));
  const capital = demo || Boolean(root.dataset.portfolioContext);
  const portfolioHeaders = root.dataset.portfolioContext
    ? { "X-Vydno-Portfolio": root.dataset.portfolioContext } : {};
  function checkPortfolio(response) {
    if (root.dataset.portfolioContext && [401, 403, 409].includes(response.status)) {
      if (window.vydnoModes?.resetProfile) window.vydnoModes.resetProfile();
      else window.location.reload();
      throw new Error("Доступ до портфеля змінився.");
    }
  }
  const $ = (id) => document.getElementById(id);
  const dialog = $("invDialog");
  const kinds = { buy: "Купівля", sell: "Продаж", dividend: "Дивіденди", interest: "Відсотки", deposit: "Поповнення", withdrawal: "Виведення", opening_cash: "Початкові гроші", opening_position: "Початкова позиція", fee: "Комісія", fx: "Обмін валюти", cash_transfer: "Переказ грошей", position_transfer: "Перенесення позиції", split: "Спліт", reverse_split: "Зворотний спліт", unsupported_corporate_action: "Інша корпоративна подія" };
  let data = { accounts: [], instruments: [], events: [], positions: [], cash: {}, warnings: [], prices: [] };
  let tab = "portfolio", limit = 50, loading = false, loaded = false;
  let prepared = null;
  let dialogGeneration = 0;
  let prepareGeneration = 0;
  let viewGeneration = 0;
  let exportGeneration = 0;
  dialog.addEventListener("close", () => { if (!dialog.open) invalidateDialog(); });
  dialog.addEventListener("cancel", event => {
    event.preventDefault();
    if (!document.getElementById('dashboardApp').inert) $('invClose').click();
  });
  let taxGeneration = 0;
  let stateGeneration = 0;
  let appendingJournal = false;
  let stateRequests = 0;
  let lastStateAttempt = null;
  let scopeNeedsRefresh = false;
  let reportTimer = null;
  let pickerCandidates = new Map();
  let pickerSelectionGeneration = 0;
  let pendingNewAsset = null;
  const tradeForms = new WeakMap();
  const tradeQuoteLoads = new WeakMap();
  const depositForms = new WeakMap();
  const esc = (value) => String(value == null ? "" : value).replace(/[&<>"']/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
  function amount(value, currency) {
    if (value == null) return "Потребує даних";
    const match = /^(-?)(\d+)(?:\.(\d+))?$/.exec(String(value));
    if (!match) return esc(value);
    let [, sign, integer, fraction = ""] = match;
    if (currency) {
      // Presentation only: round exact decimal strings, never a binary Number.
      // Source values and financial calculations remain unchanged on the server.
      let cents = BigInt(integer + (fraction + "00").slice(0, 2));
      if (fraction.length > 2 && fraction[2] >= "5") cents += 1n;
      const digits = String(cents).padStart(3, "0");
      integer = digits.slice(0, -2); fraction = digits.slice(-2);
      if (cents === 0n) sign = "";
    } else fraction = fraction.replace(/0+$/, "");
    return sign + integer.replace(/\B(?=(\d{3})+(?!\d))/g, " ") + (fraction ? "," + fraction : "") + (currency ? " " + esc(currency) : "");
  }
  const isZero = value => /^-?0(?:\.0*)?$/.test(String(value));
  function dateText(value) { const parts = String(value || "").split("-"); return parts.length === 3 ? `${parts[2]}.${parts[1]}.${parts[0]}` : "—"; }
  function localDay() { const d = new Date(); return [d.getFullYear(), String(d.getMonth() + 1).padStart(2, "0"), String(d.getDate()).padStart(2, "0")].join("-"); }
  function instrument(id) { return data.instruments.find(row => row.id === id) || { name: "Невідомий інструмент" }; }
  function ticker(id) { const row = instrument(id); return row.listings && row.listings[0] ? row.listings[0].ticker || row.name : row.name; }
  function normalizeSearch(value) { return String(value ?? "").normalize("NFKC").trim().replace(/\s+/g, " ").toLocaleLowerCase("uk"); }
  const cryptoBrokers = new Set(["binance", "binance spot", "kraken", "coinbase", "okx", "bybit", "trust wallet", "криптоактиви"]);
  const isCryptoBroker = broker => cryptoBrokers.has(normalizeSearch(broker));
  function matchesInstrument(row, query) {
    const listings = Array.isArray(row.listings) ? row.listings : [];
    return !query || [row.name, ...listings.map(entry => typeof entry === "string" ? entry : entry?.ticker || entry?.symbol)]
      .some(value => normalizeSearch(value).includes(query));
  }
  function presentationState(response) {
    if (!demo) return response;
    // Only the two provisioned canary seed identities have display aliases.
    // Never mutate the authenticated payload, IDs, ledger evidence or exports.
    const names = { "ДЕМО · Портфель 1": "Портфель 1", "ДЕМО · Портфель 2": "Портфель 2" };
    return { ...response, accounts: response.accounts.map(row =>
      row.broker === "DEMO USD" && Object.hasOwn(names, row.name)
        ? { ...row, name: names[row.name], broker: "Брокерський рахунок" } : row) };
  }
  function account(id) { return (data.accounts.find(row => row.id === id) || {}).name || "Рахунок"; }
  function notice(message, error) {
    const node = $("invStatus");
    node.setAttribute("role", error ? "alert" : "status");
    node.setAttribute("aria-live", error ? "assertive" : "polite");
    node.textContent = message; node.hidden = !message;
    node.dataset.level = error ? "error" : "info";
  }
  function cookie(name) { const item = document.cookie.split(";").map(v => v.trim()).find(v => v.startsWith(name + "=")); return item ? decodeURIComponent(item.slice(name.length + 1)) : ""; }
  async function request(url, payload) {
    if (payload !== undefined && root.dataset.portfolioReadOnly === "true") {
      throw new Error("Доступ лише для перегляду.");
    }
    let response, result;
    try {
      response = await fetch(url, { method: payload === undefined ? "GET" : "POST", credentials: "same-origin", cache: "no-store", headers: { ...portfolioHeaders, "Accept": "application/json", ...(payload === undefined ? {} : { "Content-Type": "application/json", "X-CSRFToken": cookie("csrftoken") }) }, ...(payload === undefined ? {} : { body: JSON.stringify(payload) }) });
      checkPortfolio(response);
      result = await response.json();
    } catch (_) { throw new Error("Не вдалося оновити дані. Спробуйте ще раз."); }
    if (!response.ok) {
      const error = result.error || {};
      const fields = { quantity: "кількість", price: "ціну", amount: "суму", trade_date: "дату", settlement_date: "дату розрахунку", currency: "валюту" };
      const messages = {
        ...(capital ? {ambiguous_listing: 'Оберіть наявний інструмент або уточніть тікер.'} : {}),
        ...(capital ? {oversell: 'Недостатньо активу на дату операції. Перевірте кількість.', listing_conflict: 'Цей лістинг уже існує з іншими реквізитами. Перевірте актив.'} : {}),
        invalid_draft: "Підтвердження застаріло. Перевірте операцію ще раз.",
        stale_revision: "Дані змінилися. Оновіть сторінку й перевірте операцію ще раз.",
        revision_conflict: "Дані змінилися. Оновіть сторінку й перевірте операцію ще раз.",
        insufficient_position: "Недостатньо активу для цієї операції. Перевірте кількість.",
        insufficient_cash: "Недостатньо коштів. Перевірте залишок у брокера у валюті списання на дату операції.",
        ambiguous_order: "Є інші операції за цю дату без підтвердженого порядку. Звірте послідовність із випискою брокера.",
        inconsistent_funding: "Суми, курс і комісія не сходяться. Звірте їх із випискою.",
        missing_funding_fx: "Вкажіть фактичний курс переказу між валютами.",
        binance_unavailable: "Ціни поки не оновилися. Спробуйте ще раз пізніше."
      };
      if (response.status === 400 && url === root.dataset.importUrl && error.code === "invalid_date") {
        throw new Error("У файлі є некоректна дата. Використайте формат ISO: РРРР-ММ-ДД (наприклад, 2025-03-04).");
      }
      if (capital && error.code === 'insufficient_cash') {
        throw Object.assign(new Error(messages.insufficient_cash), {code:error.code, shortfall:error.shortfall, currency:error.currency, date:error.date});
      }
      if (response.status === 400 && fields[error.field]) throw new Error(`Перевірте ${fields[error.field]}.`);
      throw new Error(messages[error.code] || "Не вдалося виконати дію. Спробуйте ще раз.");
    }
    if (response.status === 202 && result.pending_rate) throw new Error("Операцію ще не збережено. Спробуйте ще раз пізніше.");
    if (root.dataset.portfolioContext && url === root.dataset.commitUrl && result.confirmed) {
      window.dispatchEvent(new Event('vydno:portfolio-committed'));
    }
    return result;
  }
  function stateUrl(extra = {}) {
    const query = new URLSearchParams({ page: "1", page_size: "50", account_id: $("invAccountFilter").value, year: $("invYearFilter").value, kind: $("invKindFilter").value, search: $("invSearch").value.trim(), ...extra });
    const periods = capital && window.VydnoPeriods;
    const journal = periods && periods.periodStates.get('operations');
    if (journal && journal.period !== 'all') {
      const {start,end} = periods.periodBounds(journal.period,periods.today(),journal.custom);
      query.set('from',start); query.set('to',end);
    }
    return root.dataset.stateUrl + "?" + query.toString();
  }
  async function refreshEvents(append = false, foreground = true) {
    if (append && appendingJournal) return;
    const generation = ++stateGeneration;
    const journal = $("invOperations");
    if (foreground && !scopeNeedsRefresh && loaded) readLoading.start(journal, 'rows', append ? 'Завантажуємо наступні операції…' : 'Завантажуємо операції…', !append);
    const page = append && data.event_page ? data.event_page.page + 1 : 1;
    if (append) appendingJournal = true;
    let response;
    stateRequests += 1;
    lastStateAttempt = Date.now();
    try {
      response = await request(stateUrl({ page: String(page) }));
    } catch (error) {
      if (generation === stateGeneration && foreground && !scopeNeedsRefresh && loaded) renderEvents();
      throw error;
    } finally {
      stateRequests -= 1;
      if (generation === stateGeneration && !scopeNeedsRefresh) readLoading.end(journal);
      if (append) appendingJournal = false;
    }
    if (generation !== stateGeneration) return;
    if (append && response.revision !== data.revision) return load();
    const previous = data;
    const scopeChanged = previous.scope && (previous.scope.type !== response.scope?.type ||
      previous.scope.family_id !== response.scope?.family_id);
    if (scopeChanged) {
      invalidateTax();
      closeDialog();
    }
    data = presentationState(response);
    if (append && !scopeChanged) {
      data.events = response.events.concat(previous.events);
      data.replay.events = { ...previous.replay.events, ...response.replay.events };
    }
    limit = data.events.length || 50;
    render();
    if (scopeNeedsRefresh) {
      scopeNeedsRefresh = false;
      root.removeAttribute("data-inv-checking-scope");
    }
  }
  // A marker can outlive the visible journal page. Keep one detail tied to
  // its exact snapshot, never append it to the filtered journal or its totals.
  const detailByState = new WeakMap();
  function eventById(id) {
    const detail = detailByState.get(data);
    return data.events.find(row => row.id === id) || data.funding_events?.find(row => row.id === id) ||
      (detail?.row.id === id ? detail.row : undefined);
  }
  function replayedEvent(row) {
    const detail = detailByState.get(data);
    return data.replay?.events?.[row.id] || (detail?.row.id === row.id ? detail.computed : row);
  }
  function invalidateTax() {
    taxGeneration += 1;
    const result = $("invTaxResult");
    if (result) result.innerHTML = "";
  }
  const readLoading = window.PwaLoading || (window.PwaLoading = {
    markup: (shape = 'rows', label = 'Завантажуємо дані…') => `<div class="pwa-skeleton pwa-skeleton--${shape}" role="status"><span class="pwa-loading-copy">${label}</span><div aria-hidden="true">${Array.from({length: shape === 'quote' ? 2 : 4}, (_, i) => `<span class="pwa-skeleton-line pwa-skeleton-line--${i}"></span>`).join('')}</div></div>`,
    start(node, shape, label, replace = true) { if (!node) return; node.setAttribute('aria-busy', 'true'); if (replace) node.innerHTML = this.markup(shape, label); else if (!node.querySelector(':scope > .pwa-skeleton')) node.insertAdjacentHTML('beforeend', this.markup(shape, label)); },
    end(node) { if (!node) return; node.removeAttribute('aria-busy'); node.querySelectorAll(':scope > .pwa-skeleton').forEach(item => item.remove()); }
  });
  function portfolioLoading() {
    root.dispatchEvent(new Event('vydno:portfolio-clearing'));
    // Move shared controls out before clearing protected projection markup.
    const toolbar = root.querySelector('.inv-toolbar');
    if (toolbar && toolbar.parentElement !== root) root.prepend(toolbar);
    root.querySelectorAll('#invPortfolio, #invPortfolioDetails, #invOperations, #invFunding').forEach(panel => readLoading.start(panel, panel.id === 'invPortfolio' ? 'dashboard' : 'rows', 'Перевіряємо доступ та завантажуємо портфель…'));
  }
  function finishPortfolioLoading(error) {
    root.querySelectorAll('#invPortfolio, #invPortfolioDetails, #invOperations, #invFunding').forEach(panel => {
      if (panel.querySelector(':scope > .pwa-skeleton')) {
        readLoading.end(panel);
        if (error) panel.innerHTML = empty('Дані не завантажено', 'Спробуйте оновити ще раз.', 'refresh', 'Повторити');
      }
      panel.removeAttribute('aria-busy');
    });
  }
  async function load() {
    if (loading) return;
    loading = true;
    if (!loaded || scopeNeedsRefresh) portfolioLoading();
    notice("");
    try {
      do {
        const pending = refreshEvents(false, false);
        const generation = stateGeneration;
        try {
          await pending;
          if (generation === stateGeneration) {
            loaded = true;
            notice("");
            finishPortfolioLoading();
            return;
          }
        } catch (error) {
          if (generation === stateGeneration) {
            finishPortfolioLoading(error);
            notice(error.message, true);
            return;
          }
        }
        // A scope invalidation owns the new placeholder. Recheck it as soon as
        // this stale read settles, instead of leaving a blank panel until the timer.
      } while (scopeNeedsRefresh && lastStateAttempt === null && visibleInvestmentApp());
    } finally { loading = false; }
  }
  function options(rows, label, blank) { return (blank === undefined ? "" : `<option value="">${esc(blank)}</option>`) + rows.map(row => `<option value="${esc(row.id)}">${esc(label(row))}</option>`).join(""); }
  function setOptions(id, html) { const node = $(id), selected = node.value; node.innerHTML = html; node.value = selected; }
  function empty(title, text, action, caption) { return `<div class="inv-empty"><h2>${esc(title)}</h2><p>${esc(text)}</p>${action ? `<button type="button" class="primary-btn" data-inv-action="${esc(action)}">${esc(caption)}</button>` : ""}</div>`; }
  function rowsHTML(rows) { return `<dl class="inv-breakdown">${rows.map(([key, value]) => `<div><dt>${esc(key)}</dt><dd>${value}</dd></div>`).join("")}</dl>`; }
  function rawDetails(value, title) {
    const details = JSON.stringify(value, (key, item) => ["warnings", "errors", "error", "traceback", "stack"].includes(key) ? undefined : item, 2);
    return `<details><summary>${esc(title || "Первинні дані та розрахунок")}</summary><pre>${esc(details)}</pre></details>`;
  }
  function warningCopy(w) {
    const copy = {
      fee_excluded_from_tax_cost: ["Комісії потребують податкової перевірки", "Комісії враховано у фінансовому результаті, але не додано автоматично до податкових витрат. Для цього потрібна перевірка документів і застосовних правил."],
      missing_rate: ["Розрахунок податків неповний", "Підсумок ще не готовий до використання в декларації."],
      unconfirmed_rate_override: ["Підтвердьте ручний курс", "Курс введено вручну, але ще не підтверджено. Перевірте дату, валюту та джерело."],
      unknown_opening_basis: ["Потрібна первинна собівартість", "Початкова позиція не має документально підтвердженої вартості придбання. Доповніть дані лота."],
      unknown_source_country: ["Уточніть країну джерела виплати", "Перевірте країну за документами брокера. Країна фонду чи біржі сама по собі її не підтверджує."],
      unsupported_distribution: ["Перевірте вид дивідендної виплати", "Цю виплату не підтверджено як звичайний грошовий дивіденд. Потрібна окрема класифікація за документами."],
      unsupported_corporate_action: ["Корпоративна подія потребує перевірки", "Для цієї події потрібно окремо перевірити собівартість і податкові наслідки."],
      partial_cash_history: ["Залишок грошей не підтверджено", "Введена історія неповна, а розрахований залишок від’ємний. Звірте початковий залишок і пропущені операції з випискою брокера."],
      residency_unconfirmed: ["Підтвердьте податкове резидентство", "Укажіть і підтвердьте резидентство за вибраний податковий рік."],
      history_unconfirmed: ["Перевірте повноту історії", "Додайте всі особисті брокерські рахунки, операції та первинну собівартість, потрібні для розрахунку."],
      unsupported_year: ["Правила для цього року не підтверджено", "Розрахунок потребує окремої перевірки податкових правил за вибраний рік."]
    };
    return copy[w.code] || ["Розрахунок податків потребує уточнення", w.message || "Перевірте дані перед використанням результату в декларації."];
  }
  function warningsHTML(warnings) {
    return (warnings || []).map(w => {
      const [title, message] = warningCopy(w);
      return `<aside class="inv-warning"><strong>${esc(title)}</strong><p>${esc(message)}</p></aside>`;
    }).join("");
  }
  function render() {
    // Shared controls must survive replacement of the mobile page containers.
    const toolbar=root.querySelector(".inv-toolbar");
    if(toolbar && toolbar.parentElement!==root) root.prepend(toolbar);
    const scope = data.scope && data.scope.type;
    const scopeLabel = $("invScopeLabel");
    const scopeText = scope === "family" ? "Сімейний простір" : scope === "personal" ? "" : "Простір не підтверджено";
    if (scopeLabel.textContent !== scopeText) scopeLabel.textContent = scopeText;
    scopeLabel.hidden = !scopeText;
    const allAccounts = scope === "family" ? "Усі сімейні рахунки" : scope === "personal" ? "Усі мої рахунки" : "Усі рахунки";
    setOptions("invAccountFilter", options(data.accounts, row => row.name, allAccounts));
    const years = data.event_years || [...new Set(data.events.map(row => row.trade_date.slice(0, 4)))].sort().reverse();
    setOptions("invYearFilter", '<option value="">Усі роки</option>' + years.map(year => `<option>${esc(year)}</option>`).join(""));
    // Once the mobile renderer has taken ownership, do not discard its search,
    // focus or open disclosure state before delivering the updated projection.
    if (!root.classList.contains("vydno-mobile")) renderPortfolio();
    renderEvents(); $("invAddBtn").hidden = tab === "tax";
    const loadPeriod = capital ? async ({start, end}) => {
      const origin = data;
      const result = await request(stateUrl({pnl_from: start, pnl_to: end}));
      if (origin !== data || result.revision !== origin.revision || result.scope?.type !== origin.scope?.type ||
          result.scope?.family_id !== origin.scope?.family_id) return null;
      const window = result.dashboard_periods?.windows?.custom;
      return window?.start === start && window.end === end ? window : null;
    } : null;
    const ports = capital ? {
      kinds, localDay, dateText, refreshEvents, action, showEvent, showPosition,
      closeDialog, openDialog, notice, eventById, warningsHTML, warningCopy,
      replayedEvent,
      async loadYear(year, page, salePage, current) {
        const snapshot = data, generation = stateGeneration, view = viewGeneration;
        const account = $("invAccountFilter").value;
        const params = new URLSearchParams({capital_year:'1', account_id:account, year,
          page:String(page), page_size:'50', sale_page:String(salePage)});
        const result = await request(root.dataset.stateUrl + '?' + params);
        if (!current() || snapshot !== data || generation !== stateGeneration || view !== viewGeneration ||
            scopeNeedsRefresh || account !== $("invAccountFilter").value || result.revision !== data.revision ||
            result.scope?.type !== data.scope?.type || result.scope?.family_id !== data.scope?.family_id ||
            result.annual?.year !== year || result.event_page?.page !== page || result.annual.sale_page !== salePage) return null;
        return {summary:result.annual, events:result.events.map(row => result.replay.events[row.id] || row),
          more:result.event_page.has_more};
      },
      exportYear(year, current) {
        if (!current() || !/^\d{4}$/.test(year)) return;
        return exportFile({current, elements:{format:{value:'csv'}, delivery:{value:'download'},
          account_id:{value:$("invAccountFilter").value || 'all'}, year:{value:year}}});
      },
      async loadEvent(id, current) {
        const generation = stateGeneration, view = viewGeneration, snapshot = data;
        const account = $("invAccountFilter").value;
        const params = new URLSearchParams({page:'1', page_size:'1', account_id:account, event_id:id});
        const response = await request(root.dataset.stateUrl + '?' + params);
        const row = response.events?.[0], computed = response.replay?.events?.[id];
        if (!current() || data !== snapshot || generation !== stateGeneration || view !== viewGeneration ||
            scopeNeedsRefresh || account !== $("invAccountFilter").value || response.revision !== data.revision ||
            response.scope?.type !== data.scope?.type || response.scope?.family_id !== data.scope?.family_id ||
            !computed || row?.id !== id || (account && row.account_id !== account &&
              !(['cash_transfer', 'position_transfer'].includes(row.kind) && row.destination_account_id === account))) return false;
        detailByState.set(snapshot, {row, computed});
        return true;
      },
      positionTrade(row, kind) {
        if (!quickTrade?.position) { addChosenAsset(row.account_id, row.instrument_id); return; }
        quickTrade.position(row.account_id, row.instrument_id, row.currency, kind);
      },
      add: () => needsFirstAccount() ? accountForm('buy') :
        quickTrade ? quickTrade.add($("invAccountFilter").value) : addWorkspace(),
      edit(id) { const row = eventById(id); if (row) eventForm(row); },
      positionPrice(row) {
        if (scopeNeedsRefresh || !root.classList.contains('is-active')) return;
        const item = data.instruments.find(i => i.id === row.instrument_id);
        if (!item || !row.currency) return;
        const currency = esc(row.currency), id = esc(item.id);
        openDialog('Оновити ціну', `<form id="invCommandForm" class="inv-form quick-trade" data-action="price">
          <input type="hidden" name="instrument_id" value="${id}"><input type="hidden" name="currency" value="${currency}">
          <div class="panelbody"><div class="stack">
            <div class="row">${window.AssetLogos.render(item,{size:36})}<div class="grow"><h3>${esc(ticker(item.id))}</h3><small>${esc(item.name)} · ${currency}</small></div></div>
            <label class="field"><span>Поточна ціна, ${currency}</span><input name="price" inputmode="decimal" value="${esc(row.price ?? '')}" required></label>
            <details class="quick-extra"><summary>Додатково</summary>
              ${field('date','Дата оцінки',localDay(),'type="date" required')}${field('source','Джерело / пояснення','manual','required')}
            </details></div></div>
          <div class="actions"><div id="invFormError" class="err" role="alert" hidden></div>
            <button type="submit" class="btn wide big">Зберегти</button></div></form>`);
        const form = $('invCommandForm');
        form.oninput = () => { form.dataset.userEdited = 'true'; };
        form.addEventListener('invalid', e => { const details = e.target.closest('details'); if (details) details.open = true; }, true);
      },
      async remove(id) {
        const row = eventById(id);
        if (!row || scopeNeedsRefresh || !root.classList.contains("is-active")) return;
        // CAPITAL's sheet is not invDialog. Use the same guarded prepare/confirm
        // flow and return destination as deletion from the detailed record.
        openDialog("Видалити операцію?", '<p role="status">Перевіряємо зміни…</p>');
        try {
          await preview({action:"event_delete", data:row, event_id:id, expected_event_revision:row.revision});
        } catch (error) {
          if (dialog.open) openDialog("Не вдалося перевірити видалення", `<p role="alert">${esc(error.message)}</p>`);
        }
      },
      async lots(key, page) {
        const result = await request(stateUrl({position:key, lot_page:String(page)}));
        if (result.revision !== data.revision) throw Error('Оновіть історію.');
        return {rows:result.replay.lots, page:result.lot_page};
      },
      session(item, instrumentId, currency) {
        const listings=(item?.listings || []).filter(li=>li?.currency===currency && li.ticker && ['yahoo','binance'].includes(String(li.exchange).toLowerCase()));
        const loadSession=capital && listings.length===1 ? async()=>{
          const symbol=listings[0].ticker,provider=listings[0].exchange.toLowerCase();
          const query=new URLSearchParams({provider,symbol,currency,instrument_id:instrumentId,interval:'5m'});
          const reply=await request('/app/api/investments/trade-close/?'+query);
          return reply?.symbol===symbol && reply.currency===currency && reply.source===provider ? reply.points : [];
        } : null;
        return loadSession;
      },
    } : null;
    root.dispatchEvent(new CustomEvent("vydno:investment-state", { detail: { data, amount, esc, normalizeSearch, matchesInstrument, isCryptoBroker, loadPeriod, ports } }));
    if (tab === "tax") refreshReportJobs();
  }
  function renderDashboard() {
    const filter = $("invAccountFilter").value;
    const rows = (data.valuations || []).filter(row => (!filter || row.account_id === filter) && !isZero(row.quantity));
    const colors = ["#205c49", "#477d68", "#709985", "#426b7b", "#a38a56", "#dce4de"];
    const negate = value => String(value).startsWith("-") ? String(value).slice(1) : "-" + value;
    // Decimal arithmetic stays exact. Only bounded display ratios become Numbers for SVG geometry.
    const ratio = (value, total) => {
      const parts = [String(value), String(total)].map(v => v.split("."));
      const scale = Math.max(...parts.map(p => (p[1] || "").length));
      const units = parts.map(([integer, fraction = ""]) => BigInt(integer + fraction.padEnd(scale, "0")));
      if (units[1] <= 0n) return 0;
      const scaled = units[0] * 100000000n;
      const magnitude = scaled < 0n ? -scaled : scaled;
      return Number(((magnitude + units[1] / 2n) / units[1]) * (scaled < 0n ? -1n : 1n)) / 1000000;
    };
    const cashRows = (data.cash_valuations || []).filter(row => !filter || row.account_id === filter);
    const unknownCash = (data.cash_unknown_accounts || []).filter(id => !filter || id === filter);
    const included = rows.filter(row => row.market_value_usd != null);
    const cashTotal = cashRows.reduce((sum, row) => row.market_value_usd == null ? sum : decimalAdd(sum, row.market_value_usd), "0");
    const total = included.reduce((sum, row) => decimalAdd(sum, row.market_value_usd), cashTotal);
    const byAsset = new Map();
    included.forEach(row => {
      const previous = byAsset.get(row.instrument_id);
      byAsset.set(row.instrument_id, { id: row.instrument_id, value: decimalAdd(previous ? previous.value : "0", row.market_value_usd) });
    });
    const assets = [...byAsset.values()].sort((a, b) => {
      const difference = decimalAdd(b.value, negate(a.value));
      return isZero(difference) ? 0 : difference.startsWith("-") ? -1 : 1;
    });
    const otherAssets = assets.slice(5);
    const otherTotal = otherAssets.reduce((sum, asset) => decimalAdd(sum, asset.value), "0");
    const missing = rows.filter(row => row.market_value_usd == null);
    const missingCash = cashRows.filter(row => row.usd_exclusion && row.usd_exclusion !== "unknown_cash");
    const partial = missing.length || missingCash.length || unknownCash.length;
    const sectors = [...assets.slice(0, 5), ...(otherAssets.length ? [{id: "__other__", value: otherTotal}] : []), {id: "__cash__", value: cashTotal}];
    const labelFor = asset => asset.id === "__cash__" ? "Гроші" : asset.id === "__other__" ? "Інші" : ticker(asset.id);
    const smallHoldings = otherAssets.length ? `<section class="inv-small-holdings" aria-label="Інші інвестиції"><h3>Інші інвестиції</h3><ul>${otherAssets.map(asset => `<li class="inv-small-holding" data-asset-id="${esc(asset.id)}"><strong>${esc(ticker(asset.id))}</strong><span>${amount(asset.value, "USD")}</span><span>${ratio(asset.value, total).toFixed(1)}%</span></li>`).join("")}</ul></section>` : "";
    const height = 320, cx = 160, cy = 160, radius = 120;
    let angle = -Math.PI / 2;
    const slices = sectors.map((asset, index) => {
      const share = ratio(asset.value, total), sweep = Math.max(0, share) * Math.PI / 50;
      const mid = angle + sweep / 2;
      const slice = {...asset, share, mid, color: asset.id === "__cash__" ? "#a8b7b4" : asset.id === "__other__" ? "#dce4de" : colors[index], start: angle, sweep};
      angle += sweep;
      return slice;
    });
    const ring = slices.map(slice => {
      const length = Math.max(0, slice.share) * 2 * Math.PI * radius / 100;
      return `<circle class="inv-master-sector" data-asset-id="${esc(slice.id)}" cx="${cx}" cy="${cy}" r="${radius}" fill="none" stroke="${slice.color}" stroke-width="44" stroke-dasharray="${Math.max(0, length - (length > 3 ? 2 : 0))} ${2 * Math.PI * radius}" transform="rotate(${slice.start * 180 / Math.PI} ${cx} ${cy})"><title>${esc(labelFor(slice))} · ${slice.share.toFixed(1)}% · ${amount(slice.value, "USD")}</title></circle>`;
    }).join("");
    // Direct percentages only where they fit; every sector remains keyed to the adjacent legend.
    const labels = slices.filter(slice => slice.share >= 5).map(slice => {
      const x = cx + Math.cos(slice.mid) * radius, y = cy + Math.sin(slice.mid) * radius;
      return `<text class="inv-ring-percent" x="${x}" y="${y}" dy=".35em" text-anchor="middle" fill="${slice.id === "__other__" || slice.id === "__cash__" ? "#304d40" : "#fff"}">${slice.share.toFixed(1)}%</text>`;
    }).join("");
    const legend = `<div class="inv-allocation-legend"><div class="inv-legend-heading"><span>Актив</span><span>Вартість / частка</span></div>${slices.map(slice => {
      const cashUnknown = slice.id === "__cash__" && (unknownCash.length || missingCash.length);
      const share = cashUnknown && isZero(cashTotal) ? "?" : slice.share.toFixed(1) + "%";
      return `<div class="inv-master-asset" data-asset-id="${esc(slice.id)}"><i style="background:${slice.color}" aria-hidden="true"></i><span class="inv-legend-name"><strong>${esc(labelFor(slice))}</strong>${slice.id === "__other__" ? `<small>${otherAssets.length} активів · нижче</small>` : slice.id === "__cash__" ? `<small>${cashUnknown ? "Залишок не підтверджено" : "Вільні кошти у брокера"}</small>` : ""}</span><span class="inv-legend-numbers"><strong>${cashUnknown && isZero(cashTotal) ? "Не підтверджено" : amount(slice.value, "USD")}</strong><span class="inv-master-label" aria-label="${esc(labelFor(slice))} · ${share}">${share}</span></span></div>`;
    }).join("")}</div>`;
    const fx = [...new Set([...rows, ...cashRows].map(row => row.currency))].filter(currency => currency !== "USD").map(currency => {
      const rate = (data.display_rates || {})[currency];
      return rate ? `${currency}/USD ${rate.rate} · ${rate.source} · ${rate.as_of}${rate.stale ? " · застарілий" : ""}` : `${currency}/USD: курс недоступний`;
    });
    const positive = !isZero(total);
    const hasKnownValue = included.length || cashRows.some(row => row.market_value_usd != null) || (data.accounts || []).some(row => (!filter || row.id === filter) && row.cash_mode === "complete");
    const chart = `<svg class="inv-master-chart" viewBox="0 0 320 ${height}" role="img" aria-label="Портфель USD: активи та вільні гроші"><title>Активи та вільні гроші у брокера · ${partial ? "неповна оцінка" : "повна оцінка"}</title><circle cx="${cx}" cy="${cy}" r="${radius}" fill="none" stroke="var(--inv-line)" stroke-width="44"/>${ring}<text class="inv-master-total" x="${cx}" y="${cy - 1}" text-anchor="middle">${hasKnownValue ? amount(total, "USD") : "Немає оцінки"}</text><text class="inv-master-money" x="${cx}" y="${cy + 22}" text-anchor="middle">${partial ? "Оцінена частина" : "Увесь портфель"}</text>${labels}</svg>`;
    $("invPortfolio").innerHTML = `<section class="inv-dashboard" aria-label="Огляд портфеля"><article class="inv-dashboard-card inv-master-card" data-dashboard-currency="USD"><header><span class="inv-dashboard-eyebrow">Структура портфеля</span><span class="inv-badge${partial ? " is-partial" : ""}">${partial ? "Неповна оцінка" : "USD"}</span></header><p class="inv-note">${assets.length} активів + вільні гроші · частки від ${partial ? "оціненої частини" : "усього портфеля"} у USD.${!positive && included.length ? " Нульова оцінка: частки не визначені (0%)." : ""}</p><div class="inv-allocation-layout">${chart}${legend}</div>${smallHoldings}${partial ? '<details class="inv-valuation-notice"><summary>Чому оцінка неповна?</summary>' : ""}${unknownCash.length ? `<aside class="inv-warning">Гроші у брокера не підтверджені: ${unknownCash.map(id => esc(account(id))).join(", ")}. Невідомий залишок — не нуль. Це не повний портфель.</aside>` : ""}${missingCash.length ? `<aside class="inv-warning">Гроші не включено: ${missingCash.map(row => esc(account(row.account_id)) + " · " + esc(row.currency) + " — немає курсу або підтвердженої оцінки").join(", ")}. Це не повний портфель.</aside>` : ""}${missing.length ? `<aside class="inv-warning">Не включено до USD-підсумку та часток: ${missing.map(row => `${esc(ticker(row.instrument_id))} (${row.usd_exclusion === "missing_fx" ? "немає курсу " + esc(row.currency) + "/USD" : "немає оцінки"})`).join(", ")}. Це не повний портфель.</aside>` : ""}${partial ? "</details>" : ""}${[...rows, ...cashRows].some(row => row.valuation_status === "stale" || (row.display_fx || {}).stale) ? '<p class="inv-note">Є застарілі ціни або курси; підсумок попередній.</p>' : ""}<details class="inv-master-fx"><summary>Курси та джерела · лише для відображення</summary>${fx.map(line => `<p class="inv-note">${esc(line)}</p>`).join("")}</details><details class="inv-native-details"><summary>Усі позиції · ${rows.length} · у валюті активу</summary><div class="inv-dashboard-assets">${rows.map(row => `<button type="button" class="inv-dashboard-asset" data-position="${esc(row.account_id)}|${esc(row.instrument_id)}|${esc(row.currency)}"><span><strong>${esc(ticker(row.instrument_id))}</strong><small>${amount(row.quantity)} · ${esc(account(row.account_id))}</small></span><span><strong>${row.market_value == null ? "Котирування недоступне" : amount(row.market_value, row.currency)}</strong><small>${row.market_value_usd == null ? "USD оцінка недоступна" : amount(row.market_value_usd, "USD")}</small></span></button>`).join("")}</div></details></article></section>`;
  }

  function renderPortfolio() {
    renderDashboard();
    if (!data.accounts.length) { $("invPortfolioDetails").innerHTML = empty("Перший брокерський рахунок", "Додайте брокера. Історію можна почати з першої купівлі або перенести позиції з документованою собівартістю.", "account", "Додати рахунок"); return; }
    const filter = $("invAccountFilter").value;
    const positions = (data.positions || []).filter(row => !filter || row.account_id === filter);
    const open = positions.filter(row => !isZero(row.quantity));
    let html = `<div class="inv-portfolio-grid"><article class="card inv-card inv-holdings"><div class="inv-section-title"><h2>Відкриті позиції</h2><span class="inv-badge">${open.length} позицій</span></div>`;
    html += open.length ? open.map(row => {
      const valuation = (data.valuations || []).find(value => value.account_id === row.account_id && value.instrument_id === row.instrument_id && value.currency === row.currency);
      const value = valuation && valuation.market_value;
      const price = valuation && valuation.price;
      const quoteNote = !valuation || value == null ? "Котирування недоступне" : valuation.valuation_status === "stale" ? "Остання відома ціна · застаріла" : "";
      const quoteTime = valuation && valuation.quote_as_of;
      return `<button type="button" class="inv-position" data-position="${esc(row.account_id)}|${esc(row.instrument_id)}|${esc(row.currency)}"><span class="inv-asset-name"><strong>${esc(ticker(row.instrument_id))}</strong><span>${esc(instrument(row.instrument_id).name)}</span><small>${esc(account(row.account_id))}</small></span><span class="inv-position-quantity"><small>Кількість</small><strong>${amount(row.quantity)} од.</strong></span><span class="inv-position-cost"><small>Собівартість</small><strong>${amount(row.cost_currency, row.currency)}</strong></span><span class="inv-position-market"><span>Ціна</span><strong>${price == null ? "—" : amount(price, row.currency)}</strong><span>Вартість</span><strong>${value == null ? "—" : amount(value, row.currency)}</strong>${quoteNote ? `<small>${esc(quoteNote)}</small>` : ""}${quoteTime ? `<small class="inv-quote-time">${esc(valuation.valuation_source)} · станом на <time datetime="${esc(quoteTime)}">${esc(new Date(quoteTime).toLocaleString("uk-UA"))}</time></small>` : ""}</span></button>`;
    }).join("") : '<p class="inv-note">Позицій ще немає. Додайте купівлю або початкову позицію.</p>';
    html += '</article><aside class="card inv-card inv-cash"><div class="inv-section-title"><h2>Гроші у брокера</h2></div><p class="inv-note">За введеними операціями. За неповної історії це не підтверджений баланс.</p>';
    const balances = Object.entries(data.cash || {}).filter(([id]) => !filter || id === filter);
    html += balances.length ? balances.map(([id, values]) => `<div class="inv-row-bottom">${esc(account(id))}</div>${rowsHTML(Object.entries(values).map(([currency, value]) => [currency, amount(value, currency)]))}`).join("") : '<p class="inv-note">Задайте початкові залишки або поповнення.</p>';
    html += '</aside></div>';
    html += `<details><summary>Закриті позиції (${positions.length - open.length})</summary>${positions.filter(row => isZero(row.quantity)).map(row => `<p>${esc(ticker(row.instrument_id))} · ${esc(account(row.account_id))}</p>`).join("")}</details>`;
    const target = $("invPortfolioDetails") || $("invPortfolio");
    target.innerHTML = html;
  }
  function eventAmount(row) { return amount(row.gross || row.amount || row.quantity || row.ratio, row.gross || row.amount ? row.currency : ""); }
  function profitHTML(row, currency) { return row.profit_native != null ? amount(row.profit_native, row.profit_currency || currency) : amount(row.profit_uah, "UAH"); }
  function eventList(rows) {
    let lastYear = "", html = "";
    for (const row of rows) {
      const year = row.trade_date.slice(0, 4);
      if (year !== lastYear) { if (lastYear) html += "</article>"; html += `<h3 class="inv-year">${esc(year)}</h3><article class="card inv-card">`; lastYear = year; }
      const computed = ((data.replay || {}).events || {})[row.id] || row;
      html += `<button type="button" class="inv-event" data-event="${esc(row.id)}"><div class="inv-row-top">${row.instrument_id ? window.AssetLogos.render(instrument(row.instrument_id),{size:34}) : ''}<strong>${esc(row.instrument_id ? ticker(row.instrument_id) : row.provider || account(row.account_id))}<span class="inv-kind">${esc(kinds[row.kind] || row.kind)}</span></strong><span class="inv-value">${eventAmount(computed)}</span></div><div class="inv-row-bottom">${dateText(row.trade_date)} · ${esc(account(row.account_id))}${row.quantity && row.price ? `<br>${amount(row.quantity)} × ${amount(row.price, row.currency)}` : ""}${row.kind === "sell" ? `<br>Результат операції: ${profitHTML(computed, row.currency)}` : ""}${computed.gross_uah != null ? `<br>${amount(computed.gross_uah, "UAH")}` : ""}</div></button>`;
    }
    return html + (lastYear ? "</article>" : empty("Журнал порожній", "Додайте операцію. Усі фінансові зміни спочатку проходять попередній перегляд і підтвердження."));
  }
  function matchesEventAccount(row, account) {
    return !account || row.account_id === account || (["cash_transfer", "position_transfer"].includes(row.kind) && row.destination_account_id === account);
  }
  function renderEvents() {
    const filter = $("invAccountFilter").value, year = $("invYearFilter").value, kind = $("invKindFilter").value, search = normalizeSearch($("invSearch").value);
    const periods=capital && window.VydnoPeriods;
    const periodState=periods && (periods.periodStates.get('operations') || {period:'all',custom:null});
    const bounds=periods?periods.periodBounds(periodState.period,periods.today(),periodState.custom):{start:null,end:null};
    const within=row=>(!bounds.start || row.trade_date.slice(0,10)>=bounds.start) && (!bounds.end || row.trade_date.slice(0,10)<=bounds.end);
    const rows = data.events.filter(row => within(row) && matchesEventAccount(row, filter) && (!year || row.trade_date.startsWith(year)) && (!search || matchesInstrument(instrument(row.instrument_id), search)) && (!kind || (kind === "transfer" ? ["cash_transfer", "position_transfer", "deposit", "withdrawal", "fx"].includes(row.kind) : row.kind === kind))).slice().reverse();
    $("invOperations").innerHTML = rows.length ? eventList(rows.slice(0, limit)) : empty("Нічого не знайдено", filter || year || kind || search ? "Змініть фільтри або пошуковий запит." : "Додайте першу операцію.");

    $("invMore").hidden = data.event_page ? !data.event_page.has_more : rows.length <= limit;
    const funding = (data.funding_events || data.events.filter(row => ["deposit", "withdrawal", "cash_transfer", "fx"].includes(row.kind) && matchesEventAccount(row, filter)).slice().reverse()).filter(within);
    $("invFunding").innerHTML = eventList(funding) + (funding.length >= 50 ? '<button type="button" class="ghost-action" id="invFundingMore">Усі перекази в журналі →</button>' : "");
    if(periods) {
      const apply=(period,custom)=>{
        const next={period,custom};
        periods.periodStates.set('operations',next);
        refreshEvents().catch(error=>{
          if(periods.periodStates.get('operations')!==next)return;
          periods.periodStates.set('operations',periodState);renderEvents();notice(error.message,true);
        });
      };
      for(const id of ['invOperations','invFunding']) {
        const host=document.createElement('section');host.className='investment-operation-period';
        host.innerHTML=periods.periodControls(periodState.period,'data-operation-period')+(periodState.period==='custom'?`<p class="inv-note">${bounds.start} — ${bounds.end}</p>`:'');
        $(id).prepend(host);
        host.querySelectorAll('[data-operation-period]').forEach(button=>button.onclick=()=>apply(button.dataset.operationPeriod,periodState.custom));
        periods.bindCalendar(host,periodState,apply);
      }
    }
  }
  function invalidateDialog() {
    dialogGeneration += 1;
    prepared = null;
    dialog.querySelector('[data-trade-back]')?.remove();
    dialog.querySelector('[data-capital-back]')?.remove();
  }
  function captureDialog() {
    const generation = dialogGeneration;
    return () => generation === dialogGeneration && dialog.open && !scopeNeedsRefresh && root.classList.contains("is-active");
  }
  function openDialog(title, html, titleMarkup) {
    invalidateDialog();
    const heading = $("invDialogTitle"), body = $("invDialogBody");
    if (titleMarkup) heading.innerHTML = titleMarkup;
    else heading.textContent = title;
    body.innerHTML = html;
    if (!dialog.open) {
      if (root.classList.contains("mobile-add-page") && !root.classList.contains("capital-ready")) dialog.show();
      else dialog.showModal();
    }
    dialog.scrollTop = 0;
    body.scrollTop = 0;
    if (root.classList.contains('mobile-add-page')) window.scrollTo({top:0,behavior:'instant'});
  }
  function closeDialog() { invalidateDialog(); if (dialog.open) dialog.close(); }
  function field(name, label, value, extra) { return `<label class="form-field"><span>${esc(label)}</span><input name="${esc(name)}" value="${esc(value || "")}" ${extra || ""}></label>`; }
  function select(name, label, html) { return `<label class="form-field"><span>${esc(label)}</span><select name="${esc(name)}" required>${html}</select></label>`; }
  const decimalAttrs = 'inputmode="decimal"';
  function normalizeDecimal(value) { return String(value).replace(/[\s\u00a0\u202f]/g, "").replace(/,/g, "."); }
  const popularAssets = () => ["BTCUSDT", "ETHUSDT", "BNBUSDT", "SOLUSDT", "XRPUSDT", "ADAUSDT", "DOGEUSDT"].map(symbol => ({ symbol, base_asset: symbol.slice(0, -4), quote_asset: "USDT", status: "TRADING" }));
  function resolveBinanceSelection(pair) { return { binance_symbol: pair.symbol, currency: pair.quote_asset, instrument_id: pair.instrument_id || "" }; }
  function decimalAdd(left, right) { const [ai, af = ""] = String(left).split("."), [bi, bf = ""] = String(right).split("."), scale = Math.max(af.length, bf.length), sum = BigInt(ai + af.padEnd(scale, "0")) + BigInt(bi + bf.padEnd(scale, "0")); let text = sum.toString(), negative = text[0] === "-"; if (negative) text = text.slice(1); text = text.padStart(scale + 1, "0"); if (scale) text = text.slice(0, -scale) + "." + text.slice(-scale); return (negative ? "-" : "") + text; }
  function currencyTotals(rows) { return rows.reduce((totals, row) => { totals[row.currency] = decimalAdd(totals[row.currency] || "0", row.amount); return totals; }, {}); }
  function tools() {
    openDialog("Керування інвестиціями", `<div class="inv-tools">${data.accounts.length ? '<button type="button" data-inv-action="event">Записати іншу операцію</button>' : ''}<button type="button" data-inv-action="account">Додати брокерський рахунок</button><button type="button" data-inv-action="instrument">Створити інструмент вручну</button><button type="button" data-inv-action="price">Вказати ціну активу</button><button type="button" data-inv-action="export">Експорт CSV / XLSX</button><button type="button" data-inv-action="import">Імпорт пакета<small>Перевірка перед записом</small></button><button type="button" data-inv-action="legacy">Старі інвестиційні рахунки</button><button type="button" data-inv-action="archive">Архівувати рахунок<small>Історія залишиться доступною</small></button></div>`);
  }
  function bindAccountBroker(form, preserveName = false) {
    const custom = form.elements.custom_broker.closest("label");
    const walletNote = form.querySelector('[data-manual-wallet-note]');
    const name = form.elements.name;
    let suggestedName = preserveName && form.elements.broker.value !== "custom" ? form.elements.broker.value : "";
    const sync = (updateName = true) => {
      const own = form.elements.broker.value === "custom";
      custom.hidden = !own;
      form.elements.custom_broker.disabled = !own;
      form.elements.custom_broker.required = own;
      if (walletNote) walletNote.hidden = form.elements.broker.value !== "Trust Wallet";
      const nextSuggestion = own ? "" : form.elements.broker.value;
      if (updateName && (!name.value.trim() || name.value === suggestedName)) name.value = nextSuggestion;
      suggestedName = nextSuggestion;
    };
    form.elements.broker.addEventListener("change", () => sync());
    sync(!preserveName);
  }
  const quickTrade = capital && window.VydnoTrade?.create({root, state:() => data, request, openDialog, captureDialog, esc,
    account, localDay, isCryptoBroker, openBrokerDeposit, tradeMoney, decimalAdd, warningsHTML, brokerCashText, chooseAccount:addWorkspace,
    openDividend(accountId, instrumentId, currency) {
      const instrument = data.instruments.find(item => item.id === instrumentId);
      if (!instrument || !data.accounts.some(row => row.id === accountId)) {
        notice('Спершу додайте актив до портфеля.', true);
        return;
      }
      eventForm(null, {kind:'dividend', account_id:accountId, instrument_id:instrumentId, currency});
      $("invDialogTitle").textContent = "Дивіденди";
      if (capitalActive()) capitalFlow($('invCommandForm'), 'dividend', accountId);
    },
    async saved(result, trade, isCurrent) {
      invalidateTax();
      await refreshEvents();
      if (!isCurrent()) return;
      const {account_id, currency, kind} = trade;
      const choices = data.instruments.filter(item => item.listings?.some(li => li.ticker === (trade.new_instrument?.ticker || trade.binance_symbol) && li.currency === currency));
      const id = trade.instrument_id || result.instrument_id || (choices.length === 1 ? choices[0].id : null);
      const key = [account_id, id, currency].join('|');
      const position = data.positions.find(row => row.account_id === account_id && row.instrument_id === id && row.currency === currency);
      if (!position && kind === 'buy') throw new Error('Оновіть позицію.');
      closeDialog();
      root.classList.remove('mobile-add-page');
      if (position) await showPosition(key);
      notice('Збережено.');
    }
  });
  function addWorkspace() {
    const accounts = data.accounts || [];
    const accountIcon = `<span class="inv-picker-icon" aria-hidden="true"><svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round"><rect x="3" y="7" width="18" height="13" rx="2"/><path d="M8 7V6a2 2 0 0 1 2-2h4a2 2 0 0 1 2 2v1M3 12h18m-10 0v2h2v-2"/></svg></span>`;
    const rows = accounts.map(row => `<button class="inv-picker-row" type="button" data-add-account="${esc(row.id)}">${accountIcon}<span><strong>${esc(row.name)}</strong>${row.broker && row.broker !== row.name ? `<small>${esc(row.broker)}</small>` : ''}</span></button>`);
    openDialog("Додати", `<section id="invAddWorkspace" class="inv-add-workspace"><h3>Брокерські рахунки</h3><div class="inv-picker-list">${rows.join("") || '<p class="inv-note">Додайте рахунок, щоб записати першу операцію.</p>'}</div><div class="inv-account-shortcuts"><button type="button" class="ghost-action" data-inv-action="account">Додати рахунок</button><button type="button" class="ghost-action" data-inv-action="manage">Керування</button></div></section>`);
  }
  function addAssetPicker(accountId) {
    pickerSelectionGeneration += 1;
    const accountRow = (data.accounts || []).find(row => row.id === accountId);
    if (!accountRow) return;
    const crypto = isCryptoBroker(accountRow.broker);
    const catalog = (data.instruments || []).filter(item => crypto ? item.asset_type === "crypto" : ["stock", "etf"].includes(item.asset_type));
    const row = item => `<button class="inv-picker-row" type="button" data-add-instrument="${esc(item.id)}" data-add-account="${esc(accountId)}">${window.AssetLogos.render(item,{size:36})}<span><strong>${esc(ticker(item.id))}</strong><small>${esc(item.name)}</small></span></button>`;
    openDialog("Додати актив", `<section id="invAssetPicker" data-account-id="${esc(accountId)}" class="inv-add-workspace"><button type="button" class="inv-back" data-add-back="accounts">← До рахунків</button><h3>${esc(accountRow.name)}</h3><label class="form-field inv-picker-search"><span>Пошук нового активу за тикером або назвою</span><span class="inv-picker-input"><svg width="18" height="18" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" aria-hidden="true"><circle cx="10.8" cy="10.8" r="6.3"/><path d="m16 16 4 4"/></svg><input id="invAddAssetSearch" type="search" placeholder="Наприклад, SPY або Apple" autocomplete="off" autocapitalize="off" spellcheck="false"></span></label><p id="invAddAssetStatus" class="inv-note" role="status"></p><div id="invAddAssetRows" class="inv-picker-list"></div><button type="button" class="ghost-action inv-picker-manual" data-inv-action="instrument">Створити актив вручну</button><div class="inv-account-money"><h4>Гроші рахунку</h4><div><button type="button" class="ghost-action" data-add-funding="deposit" data-add-account="${esc(accountId)}">Поповнити</button><button type="button" class="ghost-action" data-add-funding="withdrawal" data-add-account="${esc(accountId)}">Вивести</button><button type="button" class="ghost-action" data-add-funding="cash_transfer" data-add-account="${esc(accountId)}">Переказати</button></div></div></section>`);
    const search = $("invAddAssetSearch");
    const picker = $("invAssetPicker"), results = $("invAddAssetRows"), status = $("invAddAssetStatus");
    let timer, generation = 0;
    pickerCandidates = new Map();
    const draw = (suggestions = []) => {
      const query = normalizeSearch(search.value);
      const matches = catalog.filter(item => matchesInstrument(item, query));
      const existing = new Set((data.instruments || []).flatMap(item => (item.listings || []).map(listing => String(listing.ticker || "").toUpperCase())));
      pickerCandidates = new Map();
      const available = suggestions.filter(item => item && /^[A-Z0-9][A-Z0-9.=-]{0,14}$/.test(item.symbol) && !existing.has(item.symbol));
      const suggestionsHTML = available.map(item => {
        pickerCandidates.set(item.symbol, item);
        const symbol = item.source === "binance" ? `${item.base_asset}/${item.quote_asset}` : item.symbol;
        const type = item.source === "binance" ? "crypto" : item.asset_type;
        return `<button class="inv-picker-row" type="button" data-global-symbol="${esc(item.symbol)}"><span>${window.AssetLogos.render({ticker:item.source === "binance" ? item.base_asset : item.symbol,asset_type:type},{size:36})}</span><span><strong>${esc(symbol)}</strong><small>${esc(item.name || symbol)} · ${esc(item.source === "binance" ? "Binance Spot" : item.exchange || "Yahoo Finance")}</small></span></button>`;
      }).join("");
      results.innerHTML = (matches.length ? `<h4>У моїх активах</h4>${matches.map(row).join("")}` : "") +
        (suggestionsHTML ? `<h4>У каталозі · додати новий</h4>${suggestionsHTML}` : "");
      status.textContent = suggestionsHTML ? "Результати каталогу — запис з’явиться лише після підтвердження."
        : query ? matches.length ? "Шукаємо також у каталозі…" : "Шукаємо в каталозі…"
        : "Оберіть доданий актив або шукайте новий за назвою чи тикером.";
    };
    search.addEventListener("input", () => {
      pickerSelectionGeneration += 1;
      clearTimeout(timer);
      const current = ++generation;
      readLoading.end(results);
      draw();
      const query = search.value.trim();
      if (query.length < 2) return;
      timer = setTimeout(async () => {
        readLoading.start(results, 'rows', 'Шукаємо активи в каталозі…', false);
        try {
          let suggestions;
          if (crypto) {
            const response = await request(`${root.dataset.binanceSearchUrl}?q=${encodeURIComponent(query)}`);
            suggestions = (response.pairs || []).map(pair => ({...pair, name: pair.base_asset, source: "binance"}));
          } else {
            const response = await request(`${root.dataset.yahooSuggestUrl}?q=${encodeURIComponent(query)}`);
            suggestions = (response.matches || []).map(item => ({...item, source: "yahoo"}));
          }
          if (current !== generation || !picker.isConnected || scopeNeedsRefresh) return;
          draw(suggestions);
          if (!suggestions.length) status.textContent = "У каталозі нічого не знайдено. Можна створити актив вручну.";
        } catch (_) {
          if (current === generation && picker.isConnected) status.textContent = "Каталог тимчасово недоступний. Спробуйте пізніше або створіть актив вручну.";
        } finally {
          if (current === generation) readLoading.end(results);
        }
      }, 320);
    });
    draw();
  }
  const tradeListings = item => Array.isArray(item?.listings) ? item.listings.filter(row => row && typeof row === 'object') : [];
  function addChosenAsset(accountId, instrumentId) {
    const accountRow = (data.accounts || []).find(row => row.id === accountId);
    const item = (data.instruments || []).find(row => row.id === instrumentId);
    if (!accountRow || !item) return;
    const position = (data.positions || []).find(row => row.account_id === accountId && row.instrument_id === instrumentId && !isZero(row.quantity));
    const currency = position?.currency || tradeListings(item).find(row => row.currency)?.currency || "";
    const key = esc([accountId,instrumentId,currency].join("|"));
    const identity = tradeIdentity({instrumentId, currency});
    const value = (data.valuations || []).find(row => row.account_id === accountId && row.instrument_id === instrumentId && row.currency === currency);
    const history = data.asset_price_histories?.[`${instrumentId}|${currency}`];
    const last = history?.points?.at(-1);
    const price = value?.price ?? last?.price;
    const source = value?.price != null ? value.valuation_source : history?.provider;
    const quoteDate = value?.quote_as_of?.slice(0,10) || value?.valuation_date || last?.date;
    const market = ['yahoo','binance'].includes(source);
    const quoteCaption = market ? (source === 'yahoo' ? 'Yahoo Finance' : 'Binance') : 'Оцінка з обліку';
    openDialog('Актив', `<section id="invChosenAsset" class="inv-add-workspace inv-asset-sheet">
      <button type="button" class="inv-back" data-add-back="assets" data-add-account="${esc(accountId)}">← До активів</button>
      <div class="inv-asset-market">
        <header class="inv-trade-identity">${window.AssetLogos.render(item,{size:46})}<span><strong>${esc(identity.symbol)}</strong><small>${esc(item.name)}</small></span></header>
        <div class="inv-asset-price"><strong>${price == null ? 'Ціна недоступна' : marketSummary(price, currency)}</strong>
          ${price == null ? '' : `<small>${quoteCaption}${quoteDate ? ` · ${dateText(quoteDate)}` : ''}${value?.valuation_status === 'stale' ? ' · застаріла' : value?.price == null ? ' · останнє закриття' : ''}</small>`}</div>
        <section data-chosen-chart aria-label="Історія ціни"></section>
      </div>
      <div class="inv-asset-wallet"><span>${esc(accountRow.name)}</span><div><span>Позиція <strong>${position ? `${amount(position.quantity)} од.` : 'Не відкрито'}</strong></span><span>Готівка брокера <strong>${brokerCashText(accountId,currency)}</strong></span></div></div>
      <div class="inv-trade-options"><button type="button" class="inv-trade-buy" data-add-trade="${key}" data-trade-kind="buy">Купити</button>${position ? `<button type="button" class="inv-trade-sell" data-add-trade="${key}" data-trade-kind="sell">Продати</button>` : ""}</div>
      <div class="inv-asset-secondary">${depositButton('chosen',accountId,currency,instrumentId)}${position ? "" : `<button type="button" class="ghost-action" data-add-trade="${key}" data-trade-kind="opening_position">Внести початкову позицію</button>`}</div>
    </section>`);
    const chart = $('invChosenAsset').querySelector('[data-chosen-chart]');
    if (history?.points?.length > 1 && window.renderAssetPriceHistory) window.renderAssetPriceHistory(chart,{data,instrumentId,accountId,currency,amount:marketSummary,esc,initialPeriod:'30'});
    else chart.innerHTML = '<p class="inv-note" role="status">Історія ціни недоступна</p>';
  }
  function depositButton(origin, accountId, currency, instrumentId = '') {
    return `<button type="button" class="ghost-action inv-broker-fund" data-broker-deposit="${esc(origin)}" data-add-account="${esc(accountId)}" data-funding-currency="${esc(currency)}" data-funding-instrument="${esc(instrumentId)}">Поповнити брокера</button>`;
  }
  function brokerCashText(accountId,currency) {
    const broker = data.accounts.find(row => row.id === accountId);
    if (broker?.cash_mode !== 'complete') return 'Не підтверджено';
    const balances = data.cash;
    return !currency ? 'Вкажіть валюту' : !balances ? 'Не підтверджено' : marketSummary(balances[accountId]?.[currency] ?? '0',currency);
  }
  function marketSummary(value, currency) {
    if (!isZero(value) && Number(value) < 0.01) return tradePrice(value,currency);
    return amount(value,currency);
  }
  function snapshotForm(form) {
    const snapshot = form.cloneNode(true);
    const current = [...form.elements];
    [...snapshot.elements].forEach((control, index) => {
      const original = current[index];
      if (control.tagName === 'SELECT') [...control.options].forEach(option => option.toggleAttribute('selected', option.value === original.value));
      else if (control.tagName === 'TEXTAREA') control.textContent = original.value;
      else if (control.tagName === 'INPUT') {
        control.setAttribute('value', original.value);
        if (control.type === 'checkbox') control.toggleAttribute('checked', original.checked);
      }
    });
    snapshot.querySelector('[type="submit"]').disabled = false;
    return snapshot.outerHTML;
  }
  function restoreControls(form, html) {
    const snapshot = document.createElement('template'); snapshot.innerHTML = html;
    const oldForm = snapshot.content.querySelector('#invCommandForm');
    const controls = [...form.querySelectorAll('input,select,textarea')];
    oldForm?.querySelectorAll('input,select,textarea').forEach(old => {
      const target = controls.find(input => input.name === old.name && input.id === old.id);
      if (!target) return;
      if (old.type === 'checkbox') target.checked = old.checked;
      else target.value = old.value;
    });
    return oldForm;
  }
  function restoreTrade(trade, html, currency) {
    const snapshot = document.createElement('template'); snapshot.innerHTML = html;
    const previousCurrency = snapshot.content.querySelector('[name="currency"]')?.value;
    eventForm();
    const form = $('invCommandForm');
    composeTradeForm(form, {...trade, currency:currency || previousCurrency});
    const oldForm = restoreControls(form, html);
    form.querySelector('.inv-trade-fee-choice').open = Boolean(oldForm?.querySelector('.inv-trade-fee-choice')?.open);
    form.elements.fee_currency.dispatchEvent(new Event('input'));
    form.dispatchEvent(new Event('input', {bubbles:true}));
    return form;
  }
  const otherFundingCurrency = '__other__';
  const fundingCurrencyCode = /^[A-Z][A-Z0-9]{2,11}$/;
  function fundingCurrencyValue(fields, key) {
    const selected = fields[key].value;
    return selected === otherFundingCurrency ? fields[key + '_custom'].value.trim().toUpperCase() : selected;
  }
  function openBrokerDeposit(context, html) {
    const {accountId, currency, origin} = context;
    if (!data.accounts.some(row => row.id === accountId)) return;
    const defaultCurrency = fundingCurrencyCode.test(currency || '') ? currency : 'UAH';
    const codes = [...new Set([
      'UAH','USD','EUR','GBP','PLN','CHF','CZK','CAD','AUD','JPY','TRY','HUF','RON','SEK','NOK','DKK',
      'USDT','USDC','BTC','ETH', defaultCurrency, ...Object.keys(data.cash?.[accountId] || {}),
      ...(data.ledger_accounts || []).map(row => row.currency)
    ].filter(code => typeof code === 'string' && fundingCurrencyCode.test(code)))];
    const customCurrencyAttrs = 'pattern="[A-Za-z][A-Za-z0-9]{2,11}" autocapitalize="characters" maxlength="12" disabled';
    const currencyOptions = (values, selected, allowOther = true) => values.map(code =>
      `<option value="${esc(code)}"${code === selected ? ' selected' : ''}>${esc(code)}</option>`).join('') +
      (allowOther ? `<option value="${otherFundingCurrency}"${selected === otherFundingCurrency ? ' selected' : ''}>Інша валюта…</option>` : '');
    openDialog('Поповнити брокера', `<form id="invCommandForm" class="inv-form inv-funding-form" data-action="event">
      <button type="button" class="inv-back" data-broker-deposit-back>${origin === 'trade' ? '← До купівлі' : origin === 'chosen' ? '← До активу' : '← До рахунку'}</button>
      <div class="inv-funding-target"><span>Брокерський рахунок</span><strong>${esc(account(accountId))}</strong></div>
      ${select('source_account_id','Звідки надійшли гроші',options(data.ledger_accounts || [], row => row.name + ' · ' + row.currency,'Зовнішнє джерело'))}
      <div class="inv-funding-grid">
        ${field('source_amount','Фактично списано','',decimalAttrs + ' required')}
        ${select('source_currency','Валюта списання',currencyOptions(codes,defaultCurrency))}
      </div>
      <div data-funding-custom="source_currency" hidden>${field('source_currency_custom','Код валюти списання','',customCurrencyAttrs)}</div>
      <div class="inv-funding-grid">
        ${field('amount','Зараховано брокеру','',decimalAttrs + ' required')}
        ${select('currency','Валюта зарахування',currencyOptions(codes,defaultCurrency))}
      </div>
      <div data-funding-custom="currency" hidden>${field('currency_custom','Код валюти зарахування','',customCurrencyAttrs)}</div>
      <div class="inv-funding-grid" data-funding-fx hidden>
        ${field('fx_rate','Фактичний курс','',decimalAttrs)}
        ${field('source_fee','Комісія зі джерела','',decimalAttrs)}
        <p class="inv-note" data-funding-rate-unit></p>
      </div>
      <div class="inv-note" data-funding-difference hidden><p></p><label class="inv-check"><input type="checkbox" name="confirm_source_fee"><span>Підтверджую, що різниця — комісія переказу</span></label></div>
      ${field('trade_date','Дата зарахування',localDay(),'type="date" required')}
      <p class="inv-note">Записує вже виконаний переказ, а не надсилає гроші. Поповнення не є прибутком від інвестицій.</p>
      <div id="invFormError" class="inv-notice" role="alert" hidden></div><button class="primary-btn" type="submit">Перевірити поповнення</button>
    </form>`);
    const form = $('invCommandForm');
    depositForms.set(form, context);
    const fields = form.elements;
    fields.source_account_id.required = false;
    if (html) restoreControls(form, html);
    let feeSignature, boundCurrency = '', externalCurrency = fields.source_currency.value || defaultCurrency;
    // Only mirror an untouched external leg in the same currency. A statement
    // amount, linked source or FX transfer must never be inferred from a credit.
    let mirrored = false;
    if (capitalActive()) {
      if (!html && context.suggestedAmount && currency === defaultCurrency) fields.amount.value = context.suggestedAmount;
      capitalFlow(form, 'deposit', accountId);
      if (html) {
        const restored = document.createElement('template');
        restored.innerHTML = html;
        form.querySelector('.quick-extra').open = !!restored.content.querySelector('.quick-extra[open]');
        form.dataset.manualDebit = restored.content.querySelector('form')?.dataset.manualDebit || '';
        form.dataset.userEdited = 'true';
      }
      form.addEventListener('input', event => {
        if (event.target === fields.source_amount) form.dataset.manualDebit = 'true';
      });
    }
    const sync = () => {
      const selected = data.ledger_accounts?.find(row => String(row.id) === fields.source_account_id.value);
      const nextBoundCurrency = selected?.currency || '';
      if (!boundCurrency) externalCurrency = fields.source_currency.value || externalCurrency;
      if (nextBoundCurrency !== boundCurrency) {
        fields.source_currency.innerHTML = nextBoundCurrency
          ? currencyOptions([nextBoundCurrency], nextBoundCurrency, false)
          : currencyOptions(codes, externalCurrency);
        fields.source_currency.value = nextBoundCurrency || externalCurrency;
        boundCurrency = nextBoundCurrency;
      }
      for (const key of ['source_currency','currency']) {
        const custom = fields[key].value === otherFundingCurrency;
        form.querySelector(`[data-funding-custom="${key}"]`).hidden = !custom;
        fields[key + '_custom'].required = custom;
        fields[key + '_custom'].disabled = !custom;
      }
      const src = fundingCurrencyValue(fields,'source_currency'), dst = fundingCurrencyValue(fields,'currency');
      const validCodes = fundingCurrencyCode.test(src) && fundingCurrencyCode.test(dst);
      const fx = validCodes && src !== dst;
      if (form.dataset.capitalFlow && !form.dataset.manualDebit) {
        if (!selected && !fields.source_account_id.value && validCodes && !fx) {
          fields.source_amount.value = fields.amount.value;
          mirrored = true;
        } else if (mirrored) {
          fields.source_amount.value = '';
          mirrored = false;
        }
      }
      form.querySelector('[data-funding-fx]').hidden = !fx;
      fields.fx_rate.required = fx;
      form.querySelector('[data-funding-rate-unit]').textContent = fx ? `${src} за 1 ${dst}, як у виписці` : '';
      const left = normalizeDecimal(fields.source_amount.value), right = normalizeDecimal(fields.amount.value);
      const signature = `${fields.source_account_id.value}|${src}|${dst}|${left}|${right}`;
      if (feeSignature !== undefined && feeSignature !== signature) fields.confirm_source_fee.checked = false;
      feeSignature = signature;
      const difference = form.querySelector('[data-funding-difference]');
      difference.hidden = true;
      const validAmount = /^\d{1,24}(?:\.\d{1,24})?$/;
      if (validCodes && !fx && validAmount.test(left) && validAmount.test(right)) {
        const fee = decimalAdd(left,'-' + right);
        if (!isZero(fee) && !fee.startsWith('-')) {
          difference.querySelector('p').innerHTML = `Різниця: <strong>${tradeMoney(fee,src)}</strong>.`;
          difference.hidden = false;
        }
      }
      fields.confirm_source_fee.required = !difference.hidden;
      fields.confirm_source_fee.disabled = difference.hidden;
    };
    form.addEventListener('input', sync);
    form.addEventListener('change', sync);
    sync();
    if (html) form.dispatchEvent(new Event('input',{bubbles:true}));
  }
  function returnFromDeposit(context) {
    if (context.resumePurchase) return context.resumePurchase();
    if (context.trade && context.tradeHTML) restoreTrade(context.trade, context.tradeHTML);
    else if (context.origin === 'chosen') addChosenAsset(context.accountId,context.instrumentId);
    else addAssetPicker(context.accountId);
  }
  function depositCommand(form, context) {
    const v = form.elements;
    const source = fundingCurrencyValue(v,'source_currency'), currency = fundingCurrencyValue(v,'currency');
    if (![source,currency].every(code => fundingCurrencyCode.test(code))) throw new Error('Перевірте валюту списання й зарахування.');
    const debit = normalizeDecimal(v.source_amount.value), credit = normalizeDecimal(v.amount.value);
    if (![debit,credit].every(value => /^\d{1,24}(?:\.\d{1,24})?$/.test(value) && !isZero(value))) throw new Error('Вкажіть обидві фактичні суми більше нуля.');
    const different = source !== currency;
    const fee = different ? normalizeDecimal(v.source_fee.value) || '0' : decimalAdd(debit,'-' + credit);
    if (fee.startsWith('-')) throw new Error('В одній валюті зарахування не може перевищувати списання. Перевірте суми.');
    if (!/^\d{1,24}(?:\.\d{1,24})?$/.test(fee)) throw new Error('Вкажіть фактичну комісію або залиште поле порожнім.');
    if (!different && !isZero(fee) && !v.confirm_source_fee.checked) throw new Error('Підтвердіть комісію переказу або виправте суми.');
    const day = v.trade_date.value;
    return { action:'event', append_in_day:true, data:{
      kind:'deposit', account_id:context.accountId, currency, source_currency:source, trade_date:day,
      source_account_id:v.source_account_id.value || null, source_amount:debit, amount:credit,
      ...(different ? {fx_rate:normalizeDecimal(v.fx_rate.value)} : {}),
      fees:isZero(fee) ? [] : [{amount:fee,currency:source,paid_date:day,payer:'source',category:'funding'}]
    }};
  }
  function tradeIdentity({ instrumentId, pair, currency }) {
    const item = instrumentId ? instrument(instrumentId) : null;
    const listing = tradeListings(item).find(row => row.currency === currency);
    return { item, listing, symbol: pair ? `${pair.base_asset}/${pair.quote_asset}` : listing?.ticker || (instrumentId ? ticker(instrumentId) : ""), name: item?.name || pair?.name || pair?.base_asset || "" };
  }
  const tradePrice = (value, currency) => `${amount(value)} ${esc(currency)}`;
  function tradeMoney(value, currency) {
    // Don't flatten token debits or nonzero amounts below the display precision to zero.
    const fraction = String(value).split('.')[1]?.replace(/0+$/, '') || '';
    return fraction.length > 2 ? tradePrice(value, currency) : amount(value, currency);
  }
  function tradeAssetCard(form) {
    const context = tradeForms.get(form);
    const load = {};
    tradeQuoteLoads.set(form, load);
    const currency = form.elements.currency.value;
    const cash = form.querySelector('[data-trade-cash]');
    if (cash) cash.innerHTML = brokerCashText(context.accountId,currency);
    const topup = form.querySelector('[data-broker-deposit]');
    if (topup) topup.dataset.fundingCurrency = currency;
    const { item, listing, symbol, name } = tradeIdentity({ ...context, currency });
    const quoteLabel = form.querySelector('[data-trade-quote]');
    const card = quoteLabel.closest('.inv-trade-asset');
    const quoteTitle = card.querySelector('[data-trade-quote-title]');
    quoteTitle.textContent = 'Ринкова ціна';
    const latest = context.instrumentId && (data.valuations || []).find(row => row.instrument_id === context.instrumentId && row.currency === currency && row.price != null);
    const history = context.instrumentId && data.asset_price_histories?.[`${context.instrumentId}|${currency}`];
    const provider = context.pair ? 'binance' : String(listing?.exchange || '').toLowerCase();
    const position = (data.positions || []).find(row => row.account_id === context.accountId && row.instrument_id === context.instrumentId && row.currency === currency && !isZero(row.quantity));
    card.querySelector('[data-trade-identity]').innerHTML = `${window.AssetLogos.render(item || {ticker:context.pair?.base_asset,asset_type:'crypto'},{size:36})}<span><strong>${esc(symbol)}</strong>${name && name !== symbol ? `<small>${esc(name)}</small>` : ""}<small>${esc(account(context.accountId))}</small></span>`;
    card.querySelector('[data-trade-position]').innerHTML = position ? `У портфелі: <strong>${amount(position.quantity)} од.</strong>` : "";
    const valid = value => typeof value === "string" && /^\d+(?:\.\d+)?$/.test(value) && !isZero(value);
    const showQuote = (price, asOf, stale, source) => {
      readLoading.end(quoteLabel);
      const points = history?.points || [];
      const previous = points.at(-2), last = points.at(-1);
      const change = last && previous && !(history.gaps || []).some(gap => gap.after === previous.date && gap.before === last.date)
        ? (Number(last.price) / Number(previous.price) - 1) * 100 : NaN;
      const movement = Number.isFinite(change) ? `<small class="${change < 0 ? 'down' : change > 0 ? 'up' : ''}">Між закриттями: ${change !== 0 && Math.abs(change) < 0.001 ? (change < 0 ? '↓ &lt;0,001' : '↑ &lt;0,001') : new Intl.NumberFormat('uk-UA', {signDisplay:'exceptZero',maximumFractionDigits:3}).format(change)}%</small>` : "";
      quoteLabel.innerHTML = valid(price) ? `<strong>${tradePrice(price, currency)}</strong><small>${esc(source)}${asOf ? ` · ${dateText(asOf.slice(0,10))}` : ""}${stale ? " · застаріла" : ""}</small>${movement}` : '<small>Котирування недоступне</small>';
    };
    const point = history?.points?.at(-1);
    if (latest) {
      const source = /yahoo|binance/i.test(latest.valuation_source || latest.source || "");
      quoteTitle.textContent = source ? "Ринкова ціна" : "Остання оцінка";
      showQuote(latest.price, latest.quote_as_of || latest.valuation_date, latest.valuation_status === "stale", source ? (/binance/i.test(latest.valuation_source || latest.source) ? "Binance" : "Yahoo Finance") : "З обліку");
    } else if (point) {
      showQuote(point.price, point.date, true, "Останнє закриття");
    } else if (['binance', 'yahoo'].includes(provider) && (context.pair?.symbol || listing?.ticker)) {
      const binance = provider === 'binance';
      const url = binance ? root.dataset.binancePriceUrl : root.dataset.yahooPriceUrl;
      const ticker = context.pair?.symbol || listing.ticker;
      if (!url) { showQuote(null); return; }
      readLoading.start(quoteLabel, 'quote', 'Завантажуємо котирування…');
      const isCurrent = captureDialog();
      const stillSelected = () => form.isConnected && isCurrent() && tradeQuoteLoads.get(form) === load && form.elements.currency.value === currency;
      request(`${url}?symbol=${encodeURIComponent(ticker)}`).then(quote => {
        if (stillSelected()) showQuote(quote.symbol === ticker && (binance ? quote.quote_asset : quote.currency) === currency ? quote.price : null, quote.as_of, quote.stale, binance ? 'Binance' : 'Yahoo Finance');
      }, () => { if (stillSelected()) showQuote(null); });
    } else showQuote(null);
  }
  function composeTradeForm(form, context) {
    const { accountId, instrumentId, pair, kind } = context;
    tradeForms.set(form, context);
    form.dataset.contextual = "true";
    form.dataset.simpleTrade = "true";
    const fields = form.elements;
    fields.kind.value = kind;
    // Sync the generic form while quantity and price still belong to their kind groups.
    fields.kind.dispatchEvent(new Event('change'));
    fields.account_id.value = accountId;
    fields.instrument_id.value = instrumentId || "";
    fields.binance_symbol.value = pair?.symbol || "";
    fields.instrument_id.required = !pair;
    const listingRows = tradeListings(instrument(instrumentId));
    const heldRows = (data.positions || []).filter(row => row.account_id === accountId && row.instrument_id === instrumentId && !isZero(row.quantity));
    const currencies = [...new Set(pair ? [pair.quote_asset] : (kind === "sell" ? heldRows.map(row => row.currency) : listingRows.map(row => row.currency)).filter(code => /^[A-Z0-9]{2,12}$/.test(code || "")))];
    const preferred = currencies.includes(context.currency) || (!currencies.length && /^[A-Z][A-Z0-9]{2,11}$/.test(context.currency || '')) ? context.currency : currencies[0] || "";
    const currencyLabel = fields.currency.closest('label');
    if (currencies.length > 1) {
      fields.currency.outerHTML = `<select name="currency" required>${currencies.map(code => `<option value="${esc(code)}">${esc(code)}${listingRows.find(row => row.currency === code)?.ticker ? ` · ${esc(listingRows.find(row => row.currency === code).ticker)}` : ""}</option>`).join("")}</select>`;
    }
    fields.currency.value = preferred;
    fields.currency.readOnly = currencies.length === 1;
    fields.currency.placeholder = "Наприклад, USD";
    fields.currency.autocapitalize = "characters";
    currencyLabel.hidden = currencies.length === 1;
    fields.account_id.closest('label').hidden = true;
    fields.kind.closest('label').hidden = true;

    fields.settlement_date.closest('label').hidden = true;
    fields.fee_date.closest('label').hidden = true;
    const feeLabel = fields.fee_currency.closest('label');
    fields.fee_payer.hidden = true;
    fields.fee_currency.autocapitalize = "characters";
    fields.fee_currency.required = false;
    fields.fee_currency.removeAttribute('pattern'); // Validated when the disclosure is open.
    feeLabel.querySelector('span').textContent = "Валюта фактичного списання";
    const feeOptions = document.createElement('details');
    feeOptions.className = 'inv-trade-fee-choice';
    feeOptions.innerHTML = '<summary>Комісія в іншій валюті</summary><p>Лише якщо брокер списав її в іншій валюті або токені.</p>';
    feeLabel.before(feeOptions);
    feeOptions.append(feeLabel);
    fields.fee_amount.required = false;
    // Keep focus and reading order aligned with the form's two-column layout.
    const grid = fields.trade_date.closest('.inv-grid');

    const quantity = fields.quantity.closest('label');
    const price = fields.price.closest('label');
    const date = fields.trade_date.closest('label');
    const feeAmount = fields.fee_amount.closest('label');
    quantity.querySelector('span').textContent = 'Кількість';
    const pairs = document.createElement('div');
    pairs.className = 'inv-trade-fields';
    currencyLabel.after(pairs);
    pairs.append(quantity, price, date, feeAmount);
    pairs.after(feeOptions);
    grid.remove();

    const back = instrumentId ? `data-add-back="chosen" data-add-instrument="${esc(instrumentId)}"` : 'data-add-back="assets"';
    form.insertAdjacentHTML('afterbegin', `<button type="button" class="inv-back" ${back} data-add-account="${esc(accountId)}">${instrumentId ? "← До активу" : "← До активів"}</button><section class="inv-trade-asset" aria-label="Про актив"><div class="inv-trade-identity" data-trade-identity></div><div class="inv-trade-quote"><span data-trade-quote-title>${currencies.length ? "Ринкова ціна" : "Котирування"}</span><div data-trade-quote aria-live="polite"></div></div><small data-trade-position></small></section>`);
    form.querySelector('.inv-trade-asset').insertAdjacentHTML('afterend', `<div class="inv-trade-cash"><span>Готівка брокера за обліком<strong data-trade-cash></strong></span>${kind === 'buy' ? depositButton('trade',accountId,fields.currency.value,instrumentId) : ''}</div>`);
    const syncLabels = () => {
      const code = fields.currency.value;
      fields.price.closest('label').querySelector('span').textContent = code ? `Ціна за од. · ${code}` : "Ціна за одиницю";
      fields.fee_amount.closest('label').querySelector('span').textContent = "Комісія" + ((feeOptions.open ? fields.fee_currency.value : code) ? ` · ${feeOptions.open ? fields.fee_currency.value : code}` : "");
    };
    let previousCurrency = fields.currency.value;
    fields.currency.addEventListener('change', () => {
      fields.currency.value = fields.currency.value.trim().toUpperCase();
      if (previousCurrency && previousCurrency !== fields.currency.value) {
        fields.price.value = '';
        if (!feeOptions.open) fields.fee_amount.value = '';
      }
      previousCurrency = fields.currency.value;
      syncLabels();
      tradeAssetCard(form);
    });
    fields.fee_currency.value = "";
    fields.fee_currency.addEventListener('input', syncLabels);
    feeOptions.addEventListener('toggle', syncLabels);
    syncLabels();
    tradeAssetCard(form);
    $('invDialogTitle').textContent = kind === "buy" ? "Купівля" : "Продаж";
  }
  const capitalActive = () => capital && root.classList.contains('capital-ready');

  function capitalBack(form, kind, accountId) {
    const back = document.createElement('button');
    back.type = 'button';
    back.dataset.capitalBack = '';
    back.setAttribute('aria-label', 'Назад');
    back.innerHTML = '<svg width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="2" aria-hidden="true"><path d="m15 5-7 7 7 7"/></svg>';
    if (kind === 'deposit') back.dataset.brokerDepositBack = '';
    back.onclick = event => {
      event.stopPropagation();
      if (form.dataset.userEdited === 'true' && !window.confirm('Відкинути незбережені поля?')) return;
      if (kind === 'deposit') return returnFromDeposit(depositForms.get(form));
      if (kind !== 'account') return quickTrade.add(accountId, null, '', kind === 'dividend' ? 'dividend' : 'more');
      closeDialog();
      root.querySelector('vydno-capital')?.shadowRoot?.querySelector('[data-a="pick"]')?.click();
    };
    $('invDialogTitle').before(back);
    form.addEventListener('input', event => {
      if (event.target !== form) form.dataset.userEdited = 'true';
    });
    form.addEventListener('invalid', event => {
      for (let parent = event.target.parentElement; parent && parent !== form; parent = parent.parentElement) {
        if (parent.tagName === 'DETAILS') parent.open = true;
      }
    }, true);
  }

  // Keep the original controls, constraints, preview/commit and snapshot path.
  // Claim the form before the shared mobile observer can move its fee controls.
  function capitalFrame(form, kind, title, submitText) {
    form.dataset.mobileComposed = 'true';
    form.dataset.capitalFlow = kind;
    form.classList.add('quick-trade');
    $('invDialogTitle').textContent = title;
    const submit = form.querySelector('[type=submit]');
    const error = form.querySelector('#invFormError') || document.createElement('div');
    if (!error.id) {
      error.id = 'invFormError'; error.className = 'err'; error.hidden = true;
      error.setAttribute('role','alert');
    }
    submit.textContent = submitText;
    submit.className = 'btn wide big';
    const panel = document.createElement('div');
    panel.className = 'panelbody';
    panel.innerHTML = '<div class="stack"><details class="quick-extra"><summary>Додатково</summary><div class="stack"></div></details></div>';
    const more = panel.querySelector('details');
    const extra = more.querySelector('.stack');
    const actions = document.createElement('div');
    actions.className = 'actions';
    actions.append(error, submit);
    for (const label of form.querySelectorAll('label.form-field')) label.className = 'field';
    extra.append(...form.children);
    form.replaceChildren(panel, actions);
    return {more, extra, actions};
  }

  function capitalAccount(form) {
    const fields = form.elements;
    const {more, extra} = capitalFrame(form, 'account', 'Новий портфель', 'Створити');
    fields.name.closest('label').querySelector('span').textContent = 'Назва';
    fields.name.placeholder = 'Мій портфель';
    fields.broker.closest('label').querySelector('span').textContent = 'Рахунок';
    fields.broker.value = 'Interactive Brokers';
    more.before(fields.name.closest('label'), fields.broker.closest('label'),
      fields.custom_broker.closest('label'), form.querySelector('[data-manual-wallet-note]'));
    more.insertAdjacentHTML('beforebegin', '<label class="field"><span>Початковий баланс, USD</span><input name="opening_balance" inputmode="decimal" maxlength="49" placeholder="0,00"></label>');
    extra.querySelector('p:last-child').textContent = 'Початковий баланс враховуємо на сьогодні. Не дублюйте його поповненням. Позиції додавайте окремо.';
    capitalBack(form, 'account');
  }

  function capitalFlow(form, kind, accountId) {
    const deposit = kind === 'deposit', dividend = kind === 'dividend';
    const title = dividend ? 'Дивіденди' : deposit ? 'Поповнення' : 'Виведення';
    const label = dividend ? 'Зберегти дивіденди' : deposit ? 'Поповнити' : 'Вивести';
    const f = form.elements, cash = dividend ? f.gross : f.amount;
    const broker = data.accounts.find(row => row.id === accountId);
    form.querySelectorAll('.inv-back,.inv-context-summary,.inv-funding-target').forEach(node => node.remove());
    form.classList.remove('inv-funding-form');
    const {more, extra, actions} = capitalFrame(form, kind, title, label);
    if (!deposit) {
      f.kind.closest('label').hidden = true;
      f.account_id.closest('label').hidden = true;
      if (dividend) f.instrument_id.closest('label').hidden = true;
      f.fee_payer.hidden = false;
      f.fee_payer.insertAdjacentHTML('beforebegin','<label class="field"><span>Звідки списано комісію</span></label>');
      const payer = f.fee_payer;
      payer.previousElementSibling.append(payer);
      if (dividend) payer.closest('label').hidden = true;
      extra.append(f.note.closest('label'));
    }
    const identity = document.createElement('div');
    if (dividend) {
      const item = instrument(f.instrument_id.value);
      identity.className = 'split';
      identity.innerHTML = `<div class="row">${window.AssetLogos.render(item,{size:36})}<div class="grow"><h3>${esc(ticker(item.id))}</h3><small>${esc(item.name)}</small></div></div><button type="button" class="link">Змінити</button>`;
      identity.querySelector('button').onclick = () => dialog.querySelector('[data-capital-back]').click();
    } else {
      identity.innerHTML = `<h3>${esc(broker.broker || broker.name)}</h3>`;
    }
    const balance = document.createElement('div');
    balance.className = 'split sm muted';
    balance.innerHTML = `<span>${esc(broker.name)}</span><span data-available></span>`;
    const date = f.trade_date.closest('label'), amountField = cash.closest('label');
    date.querySelector('span').textContent = 'Дата';
    cash.placeholder = '0,00';
    more.before(identity, balance, date, amountField);
    const summary = document.createElement('div');
    summary.dataset.summary = '';
    summary.className = 'split quick-total';
    summary.setAttribute('role','status');
    summary.innerHTML = `<span class="muted">${kind === 'withdrawal' ? 'До сплати' : 'До отримання'}</span><h2></h2>`;
    actions.prepend(summary);
    const update = () => {
      const code = deposit ? fundingCurrencyValue(f,'currency') : f.currency.value;
      const valid = fundingCurrencyCode.test(code);
      amountField.querySelector('span').textContent = valid ? `Сума, ${code}` : 'Сума';
      const display = value => code === 'USD' ? value.replace(/^(.+?)(?:\s|&nbsp;)USD$/, '$$$1') : value;
      balance.lastElementChild.innerHTML = display(brokerCashText(accountId, valid ? code : ''));
      let net = normalizeDecimal(cash.value) || '0';
      const number = /^\d{1,24}(?:\.\d{1,24})?$/;
      let exact = valid && number.test(net);
      // Never invent an exchange rate or combine different denominations.
      for (const [value, currency, sign] of deposit ? [] : [
        [f.fee_amount.value, f.fee_currency.value, dividend ? '-' : ''],
        ...(dividend ? [[f.withheld.value, f.withheld_currency.value, '-']] : [])
      ]) {
        const cost = normalizeDecimal(value);
        if (!cost || isZero(cost)) continue;
        if (!number.test(cost) || currency !== code) exact = false;
        if (exact) net = decimalAdd(net, sign + cost);
      }
      summary.lastElementChild.innerHTML = exact && !net.startsWith('-') ? display(tradeMoney(net, code)) : 'Уточніть суми';
    };
    form.addEventListener('input', update);
    form.addEventListener('change', update);
    update();
    capitalBack(form, kind, accountId);
  }

  function needsFirstAccount() {
    return Boolean(root.dataset.portfolioContext) && data.accounts.length === 0;
  }
  function accountForm(continueWith = '') {
    const cashMode = capital
      ? select('cash_mode', 'Історія руху коштів', '<option value="incomplete">Неповна</option><option value="complete">Повна</option>') + '<p class="inv-note">За неповної історії залишки не підтверджені. За повної перевіряємо кошти перед кожною операцією.</p>'
      : select("cash_mode", "Повнота cash-історії", '<option value="incomplete">Неповна · залишки не підтверджені</option><option value="complete">Повна · перевіряти кошти до кожної операції</option>');
    openDialog("Новий рахунок", `<form id="invCommandForm" class="inv-form" data-action="account">${field("name", "Назва рахунку", "", 'required maxlength="180"')}${field("broker", "Брокер", "", 'maxlength="180"')}${select("linked_account_id", "Власний рахунок Vydno", options(data.ledger_accounts || [], item => item.name + " · " + item.currency, capital ? "Без зв’язку" : "Без зв’язку / зовнішня історія"))}${cashMode}<p class="inv-note">Після створення додайте початкові гроші та позиції окремими підтвердженими операціями. Система не створює кредит чи конвертацію автоматично.</p><button class="primary-btn" type="submit">Перевірити</button></form>`);
    const form = $("invCommandForm");
    form.elements.linked_account_id.required = false;
    const broker = form.elements.broker;
    broker.outerHTML = `<select name="broker" required><option value="Binance">Binance</option><option value="Kraken">Kraken</option><option value="Coinbase">Coinbase</option><option value="OKX">OKX</option><option value="Bybit">Bybit</option><option value="Trust Wallet">Trust Wallet · ручний гаманець</option><option value="Interactive Brokers">Interactive Brokers (IBKR)</option><option value="custom">Додати свого брокера</option></select>`;
    form.elements.broker.closest("label").insertAdjacentHTML("afterend", field("custom_broker", "Назва свого брокера", "", 'maxlength="180"'));
    form.querySelector(".inv-note").insertAdjacentHTML("beforebegin", '<p class="inv-note" data-manual-wallet-note hidden>Trust Wallet — лише ручний облік активів. Без підключення гаманця, ключів або виконання угод.</p>');
    if (capitalActive()) capitalAccount(form);
    if (continueWith) {
      form.dataset.continueWith = continueWith;
      form.elements.name.value = 'Мій портфель';
      form.querySelector('button[type="submit"]').textContent = 'Перевірити';
      const hint = document.createElement('p');
      hint.className = 'inv-note';
      hint.textContent = continueWith === 'import'
        ? 'Спочатку створіть портфель. Після підтвердження виберіть файл для імпорту.'
        : 'Спочатку створіть портфель. Після підтвердження виберіть перший актив.';
      form.prepend(hint);
    }
    bindAccountBroker(form, capitalActive());
  }
  function instrumentForm() {
    openDialog("Новий інструмент", `<form id="invCommandForm" class="inv-form" data-action="instrument">${field("name", "Повна назва", "", "required")}${select("asset_type", "Тип активу", '<option value="stock">Звичайна акція</option><option value="etf">ETF</option><option value="crypto">Криптоактив · ручний облік</option>')}${field("isin", "ISIN · якщо відомий", "", 'maxlength="12"')}${field("ticker", "Тикер лістингу", "", "required")}${field("mic", "Біржа / MIC", "", "")}${field("currency", "Валюта лістингу", "USD", 'required pattern="[A-Z0-9]{2,12}"')}${field("domicile", "Доміциль емітента / фонду · ISO країна", "", 'pattern="[A-Z]{2}"')}<p class="inv-note">Тикер не визначає ідентичність активу. Доміциль фонду не підтверджує країну джерела дивідендів або податковий кредит.</p><button class="primary-btn" type="submit">Перевірити</button></form>`);
    const form = $("invCommandForm");
    form.querySelector(".inv-note").insertAdjacentHTML("beforebegin", select("tax_classification", "Податкова класифікація · за документами", '<option value="ordinary-stock">Звичайна довга акція</option><option value="ordinary-etf">Звичайний довгий ETF · перевірено склад і режим</option><option value="etf-unreviewed">Потребує перевірки · не застосовувати типові ставки</option><option value="crypto-unreviewed">Криптоактив · податковий режим не перевірено</option>'));
    form.elements.asset_type.addEventListener("change", () => { form.elements.tax_classification.value = form.elements.asset_type.value === "crypto" ? "crypto-unreviewed" : form.elements.asset_type.value === "etf" ? "etf-unreviewed" : "ordinary-stock"; });
  }
  function priceForm() {
    if (!data.instruments.length) return instrumentForm();
    openDialog("Ручна ціна", `<form id="invCommandForm" class="inv-form" data-action="price">${select("instrument_id", "Інструмент", options(data.instruments, row => row.name))}${field("price", "Ціна одиниці", "", decimalAttrs + " required")}${field("currency", "Валюта", "USD", 'required pattern="[A-Z]{3}"')}${field("date", "Дата оцінки", localDay(), 'type="date" required')}${field("source", "Джерело / пояснення", "manual", "required")}<button class="primary-btn" type="submit">Перевірити</button></form>`);
  }
  function eventForm(existing, defaults = {}) {
    if (!data.accounts.length) return accountForm();
    const row = existing || defaults, defaultKind = row.kind || (tab === "funding" ? "deposit" : "buy");
    const accountOptions = options(data.accounts, item => item.name);
    openDialog(existing ? "Виправлення операції" : "Нова операція", `<form id="invCommandForm" class="inv-form" data-action="event" data-event-id="${esc(row.id || "")}" data-event-revision="${esc(row.revision || 1)}">
      ${select("kind", "Тип операції", Object.entries(kinds).map(([key, label]) => `<option value="${key}">${esc(label)}</option>`).join(""))}
      ${select("account_id", "Брокерський рахунок", accountOptions)}
      <div data-for-kinds="buy sell dividend opening_position position_transfer split reverse_split unsupported_corporate_action">${select("instrument_id", "Актив", options(data.instruments, item => item.name, "Оберіть актив"))}</div>
      <div class="inv-grid">${field("trade_date", "Дата", row.trade_date || localDay(), 'type="date" required')}</div>
      ${field("currency", "Валюта операції", row.currency || "USD", 'required pattern="[A-Z]{3}"')}
      <div data-for-kinds="buy sell opening_position position_transfer">${field("quantity", "Кількість · дробові частки дозволені", row.quantity, decimalAttrs + " required")}</div>
      <div data-for-kinds="buy sell">${field("price", "Ціна однієї одиниці", row.price, decimalAttrs + " required")}${field("settlement_date", "Дата розрахунку · якщо відома", row.settlement_date, 'type="date"')}</div>
      <div data-for-kinds="dividend">${field("gross", "Дивіденд gross", row.gross, decimalAttrs + " required")}${field("withheld", "Утримано за кордоном", row.withheld || "0", decimalAttrs + " required")}${field("withheld_currency", "Валюта утримання", row.withheld_currency || row.currency || "USD", 'required pattern="[A-Z]{3}"')}${field("withheld_date", "Дата утримання", row.withheld_date || row.trade_date || localDay(), 'type="date" required')}${field("source_country", "Країна джерела · ISO, якщо підтверджена", row.source_country, 'pattern="[A-Z]{2}"')}${field("actual_net", "Фактично отримано net · для звірки", row.actual_net, decimalAttrs)}<p class="inv-note">Іноземне утримання не зараховується в Україні автоматично. У цьому сценарії кредит не заявляється; документи та правові підстави потрібно перевірити окремо.</p></div>
      <div data-for-kinds="interest">${field("interest_gross", "Валові відсотки", row.gross, decimalAttrs + " required")}${field("interest_withheld", "Утримано за кордоном · введіть 0, якщо підтверджено", row.withheld, decimalAttrs + " required")}${field("interest_withheld_currency", "Валюта утримання", row.withheld_currency || row.currency || "USD", 'required pattern="[A-Z]{3}"')}${field("interest_withheld_date", "Дата утримання", row.withheld_date || row.trade_date || localDay(), 'type="date" required')}${field("interest_source_country", "Країна джерела · ISO", row.source_country, 'pattern="[A-Z]{2}"')}${field("source_document_id", "Номер / посилання на виписку", row.source_document_id, 'maxlength="180"')}<p class="inv-note">Іноземні відсотки — не дивіденди. Податкову ставку ще не верифіковано; утримання не зараховується автоматично.</p></div>
      <div data-for-kinds="deposit withdrawal opening_cash cash_transfer fx">${field("amount", "Сума брокера", row.amount, decimalAttrs + " required")}<p class="inv-note">Валюта операції вище — валюта брокера. Валюту джерела та фактичний курс вкажіть окремо.</p>${field("source_amount", "Фактично списано / зараховано з Vydno", row.source_amount, decimalAttrs)}${field("source_currency", "Валюта джерела", row.source_currency || "", 'pattern="[A-Z]{3}"')}${field("fx_rate", "Фактичний FX · source currency за 1 broker unit", row.fx_rate, decimalAttrs)}</div>
      <div data-for-kinds="deposit withdrawal">${field("provider", "Провайдер / банк", row.provider, "")}${select("source_account_id", "Рахунок Vydno · або зовнішнє джерело", options(data.ledger_accounts || [], item => item.name + " · " + item.currency, "Зовнішнє джерело / призначення"))}<p class="inv-note">Оберіть рахунок Vydno лише якщо потрібно пов’язати рух із загальним ledger. Зовнішнє поповнення не створює витрату чи дохід.</p></div>
      <div data-for-kinds="cash_transfer position_transfer">${select("destination_account_id", "Рахунок призначення", accountOptions)}</div>
      <div data-for-kinds="fx">${field("to_currency", "Валюта отримання", row.to_currency || "UAH", 'required pattern="[A-Z]{3}"')}${field("to_amount", "Фактично отримана сума", row.to_amount, decimalAttrs + " required")}</div>
      <div data-for-kinds="opening_position">${field("acquired_date", "Справжня дата придбання лота", row.acquired_date, 'type="date" required')}<label class="inv-check"><input name="cost_known" type="checkbox" ${row.cost_known ? "checked" : ""}><span>Маю підтверджену собівартість цього лота.</span></label>${field("cost", "Собівартість у валюті операції · включно з витратами", row.cost, decimalAttrs)}<p class="inv-note">Без собівартості кількість зберігається, але податковий результат залежних продажів буде неповним.</p></div>
      <div data-for-kinds="split reverse_split">${field("ratio", "Множник кількості · наприклад 2 або 0.5", row.ratio, decimalAttrs + " required")}</div>
      <div data-for-kinds="buy sell dividend deposit withdrawal cash_transfer fx fee position_transfer">${field("fee_amount", "Комісія сумою · 0 дозволено", row.fees && row.fees[0] ? row.fees[0].amount : "0", decimalAttrs + " required")}${field("fee_currency", "Валюта комісії", row.fees && row.fees[0] ? row.fees[0].currency : row.currency || "USD", 'required pattern="[A-Z]{3}"')}${field("fee_date", "Дата списання комісії", row.fees && row.fees[0] ? row.fees[0].paid_date : row.trade_date || localDay(), 'type="date" required')}<select name="fee_payer" hidden><option value="broker">З брокерського рахунку</option><option value="source">З рахунку-джерела</option></select></div>
      <input type="hidden" name="external_id" value="${esc(row.external_id)}"><input type="hidden" name="extra_fees" value="${esc(row.fees?.length > 1 ? JSON.stringify(row.fees.slice(1)) : "")}">
      <details><summary>Час у виписці брокера · необов’язково</summary>${field("broker_time", "Час брокера · з часовим поясом із виписки", row.broker_time, 'placeholder="2025-01-20T10:30:00+02:00"')}<p class="inv-note">Зберігається як у виписці, без перетворення часового поясу. Дата операції вище залишається окремою.</p></details>
      <label class="form-field"><span>Примітка</span><textarea name="note" rows="2">${esc(row.note || "")}</textarea></label>
      <div id="invFormError" class="inv-notice" role="alert" hidden></div><button class="primary-btn" type="submit">Перевірити перед збереженням</button></form>`);
    const form = $("invCommandForm"); form.elements.kind.value = defaultKind;
    const dividend = form.querySelector('[data-for-kinds="dividend"]');
    dividend.querySelector(".inv-note").textContent = "Утримання брокером не є автоматичним кредитом. Підтверджений кредит вимагає документів про сплачений податок, перевіреної угоди та окремого ліміту ПДФО; військовий збір не зменшується.";
    dividend.insertAdjacentHTML("beforeend", select("dividend_class", "Вид виплати за документами", '<option value="ordinary">Звичайний грошовий дивіденд</option><option value="special_distribution">Спеціальна виплата · перевірити</option><option value="return_of_capital">Повернення капіталу · перевірити</option><option value="unknown">Вид виплати невідомий</option>') + select("credit_status", "Іноземний податковий кредит", '<option value="not_claimed">Не заявляю</option><option value="pending">Документи перевіряються</option><option value="denied">Не відповідає умовам</option><option value="confirmed">Документи, угоду та ліміт перевірено</option>') + field("credit_document_id", "Посилання / номер підтвердного документа", row.credit_document_id, 'maxlength="180"') + field("credit_limit_uah", "Підтверджений ліміт кредиту саме на цей дохід, UAH", row.credit_limit_uah, decimalAttrs));
    form.elements.dividend_class.value = row.dividend_class || "ordinary";
    form.elements.credit_status.value = row.credit_status || "not_claimed";
    if (form.elements.fee_payer) form.elements.fee_payer.value = row.fees && row.fees[0] && row.fees[0].payer ? row.fees[0].payer : "broker";
    ["account_id", "instrument_id", "destination_account_id", "source_account_id"].forEach(name => { if (row[name]) form.elements[name].value = row[name]; });
    bindFundingFields(form);
    form.elements.kind.addEventListener("change", () => toggleEventFields(form));
    toggleEventFields(form);
    form.querySelectorAll('[pattern="[A-Z]{3}"]').forEach(input => input.pattern = "[A-Z0-9]{2,12}");
    bindBinanceSearch(form, row);
    if (existing && capital && root.classList.contains('capital-ready') && ['buy','sell'].includes(row.kind)) {
      capitalTradeEditor(form, row);
    }
  }
  function capitalTradeEditor(form, row) {
    // Move the actual bound controls. The same validator, canonical command,
    // revision check, preview and confirmation handle imported and manual trades.
    const f = form.elements, button = form.querySelector('[type=submit]'), error = $('invFormError');
    const body = document.createElement('div'), actions = document.createElement('div');
    form.classList.add('quick-trade');
    form.dataset.capitalEdit = 'true';
    // The legacy observer moves fee controls into a different form layout.
    form.dataset.mobileComposed = 'true';
    f.instrument_id.closest('label').style.cssText = '';
    $('invDialogTitle').textContent = 'Редагування';
    body.className = 'panelbody';
    body.innerHTML = `<div class="stack"><div data-edit-asset></div><div data-edit-account class="split sm muted"></div>
      <details class="quick-extra"><summary>Додатково</summary><div class="stack"></div></details></div>`;
    const stack = body.firstElementChild, more = stack.querySelector('details');
    const extras = more.querySelector('.stack');
    const quantity = f.quantity.closest('[data-for-kinds]'), date = f.trade_date.closest('label');
    const price = f.price.closest('label'), priceGroup = price.parentElement;
    const settlement = priceGroup.cloneNode(false);
    settlement.append(f.settlement_date.closest('label'));
    priceGroup.after(settlement);
    for (const label of [f.quantity.closest('label'), date, price]) label.className = 'field';
    f.quantity.closest('label').querySelector('span').textContent = 'Кількість';
    stack.insertBefore(quantity, more);
    stack.insertBefore(date, more);
    stack.insertBefore(priceGroup, more);
    actions.className = 'actions';
    actions.innerHTML = '<div data-summary role="status"></div>';
    button.className = 'btn wide big';
    button.textContent = 'Зберегти зміни';
    actions.append(error, button);
    extras.append(...form.children);
    form.replaceChildren(body, actions);
    function update() {
      const item = instrument(f.instrument_id.value), currency = f.currency.value;
      const listing = (item.listings || []).find(l => l?.currency === currency);
      const title = listing?.ticker || item.name;
      const trade = ['buy','sell'].includes(f.kind.value);
      const card = stack.querySelector('[data-edit-asset]');
      card.hidden = !trade || !f.instrument_id.value;
      card.innerHTML = `<div class="row">${window.AssetLogos.render(item,{size:36})}<div class="grow"><h3>${esc(title)}</h3><small>${esc(item.name)} · ${esc(listing?.mic || currency)}</small></div></div>`;
      stack.querySelector('[data-edit-account]').textContent = account(f.account_id.value);
      price.querySelector('span').textContent = 'Ціна за одиницю, ' + currency;
      const summary = actions.querySelector('[data-summary]');
      summary.replaceChildren();
      if (!trade) return;
      const principal = window.VydnoTrade.orderPrincipal(normalizeDecimal(f.quantity.value),normalizeDecimal(f.price.value));
      if (!principal) return;
      const buy = f.kind.value === 'buy';
      let total = principal;
      const foreign = [];
      for (const fee of [{amount:normalizeDecimal(f.fee_amount.value),currency:f.fee_currency.value}, ...(row.fees || []).slice(1)]) {
        if (!/^\d+(?:\.\d+)?$/.test(fee.amount)) return;
        if (isZero(fee.amount)) continue;
        if (fee.currency === currency) total = decimalAdd(total, buy ? fee.amount : '-'+fee.amount);
        else foreign.push(tradeMoney(fee.amount,fee.currency));
      }
      summary.innerHTML = `<div class="split"><span class="muted">${buy || total.startsWith('-') ? 'До сплати' : 'До отримання'}</span><h2>${tradeMoney(total.replace(/^-/,'') ,currency)}</h2></div>` +
        (foreign.length ? `<small>Комісія: ${foreign.join(' · ')}</small>` : '');
    }
    form.addEventListener('invalid', e => { if (extras.contains(e.target)) more.open = true; }, true);
    form.addEventListener('input', () => { form.dataset.userEdited = 'true'; update(); });
    form.addEventListener('change', update);
    update();
  }
  function bindBinanceSearch(form, row) {
    const target = form.elements.instrument_id;
    if (!target) return;
    target.closest("label").style.cssText = "position:absolute;left:-10000px;width:1px;height:1px;opacity:0;overflow:hidden";
    target.closest("label").insertAdjacentHTML("beforebegin", `<div id="invBinanceSearch"><label class="form-field"><span>Актив</span><input id="invBinanceQuery" autocomplete="off" placeholder="Пошук BTC, Ethereum або пари"></label><div id="invBinanceResults" class="inv-tools"></div><input type="hidden" name="binance_symbol" value="${esc(row.binance_symbol || "")}"></div>`);
    const toggle = () => { $("invBinanceSearch").hidden = !["buy", "sell", "opening_position", "position_transfer"].includes(form.elements.kind.value); };
    form.elements.kind.addEventListener("change", toggle); toggle();
    let timer, generation = 0;
    const query = $("invBinanceQuery"), status = { textContent: "" }, results = $("invBinanceResults");
    const renderPairs = pairs => { results.innerHTML = pairs.map(pair => `<button class="inv-picker-row" type="button" data-binance-symbol="${esc(pair.symbol)}" data-binance-quote="${esc(pair.quote_asset)}" data-binance-base="${esc(pair.base_asset)}">${window.AssetLogos.render({ticker:pair.base_asset,asset_type:'crypto'},{size:34})}<span><strong>${esc(pair.base_asset)}/${esc(pair.quote_asset)}</strong><small>${esc(pair.status || "TRADING")}</small></span></button>`).join("") || '<p class="inv-note">Пар не знайдено.</p>'; };
    renderPairs(popularAssets());
    query.addEventListener("input", () => {
      clearTimeout(timer); const current = ++generation;
      timer = setTimeout(async () => {
        if (!query.value.trim()) { results.innerHTML = ""; return; }
        status.textContent = "Шукаємо в каталозі Binance…";
        try {
          const response = await request(`${root.dataset.binanceSearchUrl}?q=${encodeURIComponent(query.value.trim())}`);
          if (current !== generation || !form.isConnected) return;
          const pairs = response.pairs || (response.instruments || []).flatMap(item => item.listings || []);
          status.textContent = `${response.total_pairs || pairs.length} пар · Оновлено: ${response.as_of || "потребує даних"}${response.stale ? " · кеш застарів" : ""}`;
          renderPairs(pairs);
        } catch (error) { if (current === generation) status.textContent = error.message; }
      }, 200);
    });
    results.addEventListener("click", event => {
      const button = event.target.closest("[data-binance-symbol]"); if (!button) return;
      form.elements.binance_symbol.value = button.dataset.binanceSymbol;
      target.required = false; target.value = "";
      form.elements.currency.value = button.dataset.binanceQuote;
      form.elements.fee_currency.value = button.dataset.binanceQuote;
      query.value = `${button.dataset.binanceBase}/${button.dataset.binanceQuote}`;
      status.textContent = `${query.value} · автоматична оцінка Binance · перед записом потрібне підтвердження`;
      results.innerHTML = "";
    });
    target.addEventListener("change", () => { form.elements.binance_symbol.value = ""; target.required = true; });
    form.elements.account_id.addEventListener("change", () => { results.innerHTML = ""; });
  }
  function bindFundingFields(form) {
    const source = form.elements.source_account_id, currency = form.elements.source_currency;
    if (!source || !currency) return;
    // Empty is an intentional external leg, not an invalid required selection.
    source.required = false;
    const syncSource = () => {
      const selected = (data.ledger_accounts || []).find(row => String(row.id) === source.value);
      currency.readOnly = Boolean(selected);
      if (selected) currency.value = selected.currency;
    };
    const syncFee = () => {
      if (form.elements.fee_payer.value === "source" && currency.value) {
        form.elements.fee_currency.value = currency.value;
      } else if (form.elements.currency.value) {
        form.elements.fee_currency.value = form.elements.currency.value;
      }
    };
    source.addEventListener("change", () => { syncSource(); syncFee(); });
    form.elements.fee_payer.addEventListener("change", syncFee);
    form.elements.currency.addEventListener("change", syncFee);
    syncSource();
  }
  function toggleEventFields(form) {
    const kind = form.elements.kind.value;
    form.querySelectorAll("[data-for-kinds]").forEach(node => { node.hidden = !node.dataset.forKinds.split(" ").includes(kind); node.querySelectorAll("input,select,textarea").forEach(input => { input.disabled = node.hidden; }); });
  }
  function commandFromForm(form) {
    const deposit = depositForms.get(form);
    if (deposit) return depositCommand(form,deposit);
    const action = form.dataset.action, values = Object.fromEntries(new FormData(form));
    form.querySelectorAll('[inputmode="decimal"]').forEach(input => {
      if (Object.prototype.hasOwnProperty.call(values, input.name)) values[input.name] = normalizeDecimal(values[input.name]);
    });
    if (action === "account") {
      if (values.linked_account_id === "") delete values.linked_account_id;
      if (values.broker === "custom") values.broker = String(values.custom_broker || "").trim();
      delete values.custom_broker;
      if (form.dataset.capitalFlow === 'account') {
        const opening = values.opening_balance;
        delete values.opening_balance;
        if (opening && !/^\d{1,24}(?:\.\d{1,24})?$/.test(opening)) throw new Error('Перевірте початковий баланс.');
        if (opening && !isZero(opening)) values.opening_cash = [{amount:opening, currency:'USD', date:localDay()}];
      }
    }
    if (action === "instrument") {
      const verified = form.dataset.contextProvider === 'yahoo' && pendingNewAsset?.symbol === values.ticker && pendingNewAsset.currency === values.currency;
      values.listings = [{ ticker: values.ticker, mic: values.mic || "", currency: values.currency, ...(verified ? {exchange:'yahoo'} : {}) }];
      values.tax_classification = values.tax_classification || (values.asset_type === "etf" ? "etf-unreviewed" : "ordinary-stock");
      delete values.ticker; delete values.mic; delete values.currency;
    }
    if (action === "event") {
      if (values.kind === "interest") {
        for (const key of ["gross", "withheld", "withheld_currency", "withheld_date", "source_country"]) {
          values[key] = values["interest_" + key];
          delete values["interest_" + key];
        }
        values.income_class = "foreign_interest";
      }
      values.fees = [];
      if (values.fee_amount && !isZero(values.fee_amount)) {
        const simple = tradeForms.has(form);
        const alternate = simple && form.querySelector('.inv-trade-fee-choice').open;
        const feeCurrency = alternate ? (values.fee_currency || '').trim().toUpperCase() : simple ? values.currency : values.fee_currency;
        if (alternate && !/^[A-Z0-9]{2,12}$/.test(feeCurrency)) throw new Error("Вкажіть валюту фактичного списання або закрийте поле іншої валюти.");
        const previousFee = form.dataset.eventId ? eventById(form.dataset.eventId)?.fees?.[0] : null;
        const payer = simple ? "broker" : values.fee_payer || "broker";
        // An unchanged implicit broker payer must remain implicit in imported evidence.
        const payerFields = previousFee && !Object.hasOwn(previousFee, "payer") && payer === "broker" ? {} : {payer};
        values.fees.push({ ...previousFee, amount: values.fee_amount, currency: feeCurrency, paid_date: simple ? values.trade_date : values.fee_date, ...payerFields, ...(simple ? {category:'broker'} : previousFee ? {} : {tax_deductible: true}) });
      }
      if (values.extra_fees) { const more = JSON.parse(values.extra_fees); if (!Array.isArray(more)) throw new Error("Додаткові комісії мають бути JSON-масивом."); values.fees.push(...more); }
      ["fee_amount", "fee_currency", "fee_date", "fee_payer", "extra_fees"].forEach(key => delete values[key]);
      if (values.kind === "opening_position") values.cost_known = form.elements.cost_known.checked;
      if (values.kind === "dividend" && values.credit_status === "confirmed" && (!values.credit_document_id || values.credit_limit_uah === "" || !values.source_country)) throw new Error("Для кредиту потрібні країна джерела, документ і перевірений ліміт саме цього доходу.");
      if (["deposit", "withdrawal"].includes(values.kind) && values.source_account_id === "") values.source_account_id = null;
      Object.keys(values).forEach(key => { if (values[key] === "") delete values[key]; });
    }
    const command = { action, data: values, ...(tradeForms.has(form) ? {append_in_day:true} : {}) };
    if (form.dataset.eventId) {
      const previous = eventById(form.dataset.eventId);
      if (action === "event" && previous?.kind === values.kind) {
        // The edit form represents only part of a canonical imported event. Preserve
        // unrepresented timing, ordering, FX snapshots and provenance, but never
        // resurrect a represented field deliberately cleared by the user.
        const metadata = Object.fromEntries(Object.entries(previous).filter(([key]) =>
          !["id", "revision"].includes(key) && !form.elements.namedItem(key)));
        command.data = {...metadata, ...values};
        if (capital) {
          // The API projects ownership from the row; it is not broker evidence.
          delete command.data.owner_user_id;
          if (!Object.hasOwn(previous, 'fees') && !command.data.fees.length) delete command.data.fees;
        }
        if (capital && previous.price_estimate && ['price','trade_date','instrument_id','currency'].some(key => previous[key] !== values[key])) delete command.data.price_estimate;
      }
      command.event_id = form.dataset.eventId;
      command.expected_event_revision = Number(form.dataset.eventRevision);
    }
    return command;
  }
  function importSummary(state, pack) {
    // Show the server's proposed changes, not the existing ledger or the raw CSV.
    const proposed = state.proposed_events;
    if (!Array.isArray(proposed)) throw new Error("Немає результату перевірки. Перевірте пакет ще раз.");
    const counts = [["Нових операцій", proposed.length]];
    if (pack.events?.length > proposed.length) counts.push(["Уже враховано", pack.events.length - proposed.length]);
    for (const [key, label] of [["accounts", "Рахунків"], ["instruments", "Інструментів"], ["prices", "Котирувань"], ["rates", "Курсів"]]) {
      if (pack[key]?.length) counts.push([`${label} у пакеті`, pack[key].length]);
    }
    const accounts = presentationState(state).accounts;
    const sample = proposed.slice(0, 3).map(row => {
      const asset = [...state.instruments, ...(pack.instruments || [])].find(item => item.id === row.instrument_id);
      const broker = [...accounts, ...(pack.accounts || [])].find(item => item.id === row.account_id);
      const result = state.replay?.events?.[row.id];
      const fees = result?.fees ?? row.fees ?? [];
      const fields = [["Операція", esc(kinds[row.kind] || "Інша операція")], ["Дата", esc(dateText(row.trade_date))],
        ["Рахунок", esc(broker?.name || account(row.account_id))]];
      if (row.instrument_id) fields.push(["Актив", esc(asset?.listings?.find(item => item.currency === row.currency)?.ticker || asset?.name || ticker(row.instrument_id))]);
      if (row.quantity != null) fields.push(["Кількість", amount(row.quantity)]);
      if (row.price != null) fields.push(["Ціна за одиницю", tradeMoney(row.price, row.currency)]);
      if (row.amount != null) fields.push(["Сума", tradeMoney(row.amount, row.currency)]);
      if (row.kind === 'dividend' || row.kind === 'interest') {
        fields.push(['До утримань', tradeMoney(result?.gross ?? row.gross, row.currency)]);
        const withheld = result?.withheld ?? row.withheld;
        if (withheld != null && !isZero(withheld)) {
          fields.push(['Утримано', tradeMoney(withheld, result?.withheld_currency ?? row.withheld_currency ?? row.currency)]);
        }
      }
      for (const fee of fees) fields.push(["Комісія", tradeMoney(fee.amount, fee.currency)]);
      if (row.kind === 'buy' && result?.gross != null && result.currency === row.currency) {
        // Other currencies remain separate movements; never convert or sum them here.
        const nativeFee = currencyTotals(fees)[row.currency] || '0';
        fields.push([`Списання у ${row.currency}`, tradeMoney(decimalAdd(result.gross, nativeFee), row.currency)]);
      }
      return rowsHTML(fields);
    });
    const warnings = new Map((state.warnings || []).map(item => [item.code, item]));
    const heading = proposed.length > sample.length ? "<p>Перші три нові операції:</p>" : "";
    return `<section data-import-review>${rowsHTML(counts)}${heading}${sample.join("")}${warningsHTML([...warnings.values()])}</section>`;
  }
  // Row positions refer to the parsed file, never to the sorted/deduplicated replay.
  function csvProposals(mapped, proposed) {
    const key = row => JSON.stringify([row.account_id, row.id || row.external_id, row.external_id || row.id]);
    const available = new Map(proposed.map(row => [key(row), row]));
    const matches = mapped.map(row => {
      const id = key(row), match = available.get(id);
      available.delete(id);
      return match;
    });
    if (available.size || matches.filter(Boolean).length !== proposed.length) {
      throw new Error('Не вдалося звірити операції з файлом. Повторіть перевірку.');
    }
    return matches;
  }

  function csvRow(row, asset, broker) {
    const symbol = asset?.listings?.find(item => item.currency === row.currency)?.ticker || asset?.name;
    const kind = Object.hasOwn(kinds, row.kind) ? kinds[row.kind] : 'Операція';
    const units = row.quantity == null ? '' : ` · ${amount(row.quantity)} од.`;
    const value = row.price ?? row.gross ?? row.amount ?? row.source_amount;
    const price = value == null ? '' : tradeMoney(value, row.currency || row.source_currency);
    return `<label class="inv-csv-row"><input type="checkbox" checked>
      ${asset ? `<span class="inv-csv-logo">${window.AssetLogos.render(asset, {size:24})}</span>` : ''}
      <span class="inv-csv-name"><b>${esc(symbol || kind)}</b><small>${symbol ? esc(kind) : esc(broker)}${units}</small>
      <small>${esc(dateText(row.trade_date))}${symbol ? ' · <span>' + esc(broker) + '</span>' : ''}</small></span>
      <span class="inv-csv-value">${price}<small>${row.price != null ? 'за одиницю' : ''}</small></span></label>`;
  }

  function csvReview(command, returnHTML) {
    const {package: pack, account_map, instrument_map} = command.data;
    const assets = new Map(data.instruments.map(item => [item.id, item]));
    const accounts = new Map(presentationState(data).accounts.map(item => [item.id, item.name]));
    const rows = pack.events.map(row => csvRow(row, assets.get(instrument_map[row.instrument_id]),
      accounts.get(account_map[row.account_id]) || 'Рахунок'));
    openDialog('Імпорт операцій', `<section data-import-review>
      <p class="inv-csv-info">Оберіть записи для додавання до портфеля.</p>
      ${rows.join('')}<div id="invCsvSummary" aria-live="polite"></div></section>
      <div id="invCommitError" class="inv-notice" role="alert" hidden></div>
      <div class="inv-actions"><button class="primary-btn" type="button" id="invConfirm" disabled>Імпортувати вибрані</button>
      <button class="ghost-action" type="button" id="invBack">Змінити зіставлення</button>
      <button class="ghost-action" type="button" id="invImportCancel">Скасувати</button></div>`);
    const current = captureDialog(), checks = [...dialog.querySelectorAll('.inv-csv-row input')];
    const confirm = $('invConfirm'), summary = $('invCsvSummary'), error = $('invCommitError');
    const cancel = $('invImportCancel'), back = $('invBack');
    cancel.addEventListener('click', closeDialog);
    back.addEventListener('click', () => openDialog('Зіставлення імпорту', returnHTML));

    async function refreshSelection() {
      if (!current()) return;
      const generation = ++prepareGeneration;
      prepared = null;
      confirm.disabled = true;
      error.hidden = true;
      const indexes = checks.flatMap((box, i) => box.checked && !box.disabled ? [i] : []);
      if (!indexes.length) {
        summary.textContent = checks.every(box => box.disabled) ? 'Немає нових операцій.' : 'Оберіть хоча б одну нову операцію.';
        confirm.textContent = 'Імпортувати вибрані';
        return;
      }
      const events = indexes.map(i => pack.events[i]);
      const selected = {action:'import', data:{...command.data, package:{...pack, events}}};
      summary.textContent = '';
      confirm.textContent = 'Перевіряємо вибрані…';
      const latest = () => current() && generation === prepareGeneration;
      try {
        const response = await request(root.dataset.prepareUrl, selected);
        if (!latest()) return;
        const {preview: state, command: mapped} = response.draft;
        const source = mapped.data.package.events;
        if (!response.draft_token || source.length !== indexes.length || !Array.isArray(state.proposed_events)) {
          throw new Error('Перевірте вибрані операції ще раз.');
        }
        const matches = csvProposals(source, state.proposed_events);
        matches.forEach((row, n) => {
          if (row) return;
          const box = checks[indexes[n]];
          box.checked = false;
          box.disabled = true;
          box.closest('label').querySelector('.inv-csv-value').textContent = 'Вже додано';
        });
        // Never retain a signed command containing a disabled duplicate.
        if (matches.some(row => !row)) return refreshSelection();
        const warnings = new Map((state.warnings || []).map(item => [item.code, item]));
        const counts = [['Нових операцій', matches.length]];
        const duplicates = checks.filter(box => box.disabled).length;
        if (duplicates) counts.push(['Уже враховано', duplicates]);
        summary.innerHTML = rowsHTML(counts) + warningsHTML([...warnings.values()]);
        matches.forEach((row, n) => {
          const result = state.replay?.events?.[row.id];
          const fees = result?.fees ?? row.fees ?? [];
          const value = checks[indexes[n]].closest('label').querySelector('.inv-csv-value');
          if (row.kind === 'buy' && result?.gross != null && result.currency === row.currency) {
            const debit = decimalAdd(result.gross, currencyTotals(fees)[row.currency] || '0');
            const sign = isZero(debit) ? '' : '−';
            value.innerHTML = `${sign}${tradeMoney(debit, row.currency)}<small>${tradeMoney(row.price, row.currency)} за од.</small>`;
          }
          const withheld = result?.withheld ?? row.withheld;
          const extras = fees.map(fee => `Комісія: ${tradeMoney(fee.amount, fee.currency)}`);
          if (withheld != null && !isZero(withheld)) extras.push(`Утримано: ${tradeMoney(withheld, result?.withheld_currency ?? row.withheld_currency ?? row.currency)}`);
          value.querySelector('[data-csv-extra]')?.remove();
          if (extras.length) value.insertAdjacentHTML('beforeend', `<small data-csv-extra>${extras.join('<br>')}</small>`);
        });
        prepared = {...response, originalCommand:selected, returnHTML, csv:true};
        confirm.textContent = `Імпортувати вибрані · ${matches.length}`;
        confirm.disabled = false;
      } catch (problem) {
        if (!latest()) return;
        confirm.textContent = 'Імпортувати вибрані';
        error.textContent = problem.message;
        error.hidden = false;
      }
    }
    dialog.querySelector('[data-import-review]').addEventListener('change', refreshSelection);
    return refreshSelection();
  }

  async function preview(command, returnHTML, csv = false) {
    if (scopeNeedsRefresh || !dialog.open || !root.classList.contains("is-active")) return;
    if (csv && capitalActive() && command.action === 'import') return csvReview(command, returnHTML);
    const generation = ++prepareGeneration;
    const dialogIsCurrent = captureDialog();
    const isCurrent = () => generation === prepareGeneration && dialogIsCurrent();
    const returnTitle = $("invDialogTitle").textContent;
    const originalHTML = returnHTML || $("invDialogBody").innerHTML;
    const continueWith = command.action === 'account' && $('invCommandForm')?.dataset.continueWith;
    let response;
    try { response = await request(root.dataset.prepareUrl, command); }
    catch (error) { if (isCurrent()) throw error; return; }
    if (!isCurrent()) return;
    const draft = response.draft, state = draft.preview || {}, cmd = draft.command || command;
    // The prepared replay keys the exact event as "preview" (or its existing ID).
    // Never infer a result from another trade on the same account and date.
    const resultId = String(cmd.event_id || "preview");
    const resulting = cmd.action === "event" && !cmd.delete ? ((state.replay || {}).events || {})[resultId] : null;
    const funding = resulting && resulting.funding;
    const selected = (data.ledger_accounts || []).find(row => String(row.id) === String(cmd.data.source_account_id));
    const sourceName = selected ? selected.name : (cmd.data.source_account_id == null ? "Зовнішнє джерело / призначення" : "Рахунок Vydno");
    const numbers = funding ? rowsHTML([
      [cmd.data.kind === "deposit" ? "Списання з джерела" : "Надходження на джерело", amount(funding.source_amount, funding.source_currency)],
      ["Джерело / призначення", esc(sourceName)],
      [cmd.data.kind === "deposit" ? "Надходження до брокера" : "Списання у брокера", amount(funding.broker_amount, funding.broker_currency)],
      ["Комісія, сплачена джерелом", amount(funding.source_fees, funding.source_currency)]
    ]) : (resulting ? rowsHTML([["Сума угоди", amount(resulting.gross, resulting.currency)], ...((cmd.data.fees || []).map(fee => ["Комісія", amount(fee.amount, fee.currency)])), ...(cmd.data.kind === "sell" ? [["Результат", profitHTML(resulting, resulting.currency)]] : [])]) : "");
    const summary = capital && cmd.action === "import" ? importSummary(state, cmd.data.package) : rowsHTML([
      ...(capital && cmd.action === 'account' ? [['Назва', esc(cmd.data.name)], ['Рахунок', esc(cmd.data.broker)],
        ...(cmd.data.opening_cash || []).map(row => ['Початковий баланс · ' + dateText(row.date), tradeMoney(row.amount, row.currency)])] : []),
      ...(cmd.action === 'legacy_link' ? [['Брокерський рахунок', esc(account(cmd.data.account_id))]] : []),
      ...(['account','legacy_link'].includes(cmd.action) && cmd.data.linked_account_id ? [
        ['Рахунок Vydno', esc(data.ledger_accounts.find(item => String(item.id) === String(cmd.data.linked_account_id))?.name || '—')]
      ] : []),
      ...(cmd.data.kind ? [["Операція", esc(kinds[cmd.data.kind] || cmd.data.kind)]] : []),
      ...(cmd.data.instrument_id ? [["Актив", esc(cmd.data.instrument_id.startsWith("binance:") ? cmd.data.instrument_id.slice(8) : ticker(cmd.data.instrument_id))]] : []),
      ...(cmd.data.trade_date ? [["Дата", dateText(cmd.data.trade_date)]] : []),
      ...(cmd.data.quantity ? [["Кількість", amount(cmd.data.quantity)]] : []),
      ...(cmd.data.price ? [[cmd.data.kind === "sell" ? "Ціна продажу" : "Ціна купівлі", amount(cmd.data.price, cmd.data.currency)]] : [])
    ]);
    const deleting = cmd.action === "event" && cmd.delete;
    const deleteWarning = deleting ? `<aside class="inv-warning" role="alert"><strong>Цей запис буде видалено</strong><p>Позиції, залишки грошей і залежні розрахунки перерахуються. Перевірте актив, брокера й дату перед підтвердженням.</p></aside>` : "";
    const form = $("invCommandForm");
    const trade = tradeForms.get(form), deposit = depositForms.get(form);
    if (deposit && funding) {
      const balance = resulting.cash_at_event?.[funding.broker_currency];
      const rate = funding.fx_rate ? [['Фактичний курс', `${amount(funding.fx_rate)} ${esc(funding.source_currency)} за 1 ${esc(funding.broker_currency)}`]] : [];
      openDialog('Перевірте поповнення', `<section class="inv-trade-review"><header class="inv-funding-target"><span>Брокерський рахунок</span><strong>${esc(account(deposit.accountId))}</strong></header><div class="inv-trade-total"><span>Зараховано брокеру</span><strong>${tradeMoney(funding.broker_amount,funding.broker_currency)}</strong>${balance ? `<small class="inv-cash-context">Залишок після операції: <b>${tradeMoney(balance.after,funding.broker_currency)}</b></small>` : ''}</div>${rowsHTML([['Звідки',esc(sourceName)],['Фактично списано',tradeMoney(funding.source_amount,funding.source_currency)],['Комісія переказу',tradeMoney(funding.source_fees,funding.source_currency)], ...rate, ['Дата зарахування',dateText(cmd.data.trade_date)]])}<div id="invCommitError" class="inv-notice" role="alert" hidden></div><div class="inv-trade-review-actions"><button class="ghost-action" type="button" id="invBack">Редагувати</button><button class="primary-btn" type="button" id="invConfirm">Зберегти поповнення</button></div></section>`);
    } else if (trade && resulting) {
      const {item, symbol, name} = tradeIdentity({...trade, currency:cmd.data.currency});
      const buy = cmd.data.kind === 'buy', currency = resulting.currency;
      const fees = currencyTotals(resulting.fees || []);
      const nativeFee = fees[currency] || '0';
      const total = decimalAdd(resulting.gross, buy || isZero(nativeFee) ? nativeFee : '-' + nativeFee);
      const otherFees = Object.entries(fees).filter(([code]) => code !== currency);
      const balance = resulting.cash_at_event?.[currency];
      const debit = buy || total.startsWith('-');
      const cashCaption = debit ? 'З готівки брокера' : 'У готівку брокера';
      const complete = data.accounts.find(row => row.id === cmd.data.account_id)?.cash_mode === 'complete';
      const cashContext = `<small class="inv-cash-context">${cashCaption}${balance ? ` · було ${tradeMoney(balance.before,currency)}` : ''}</small><small>${balance ? `Залишок після операції: <b>${tradeMoney(balance.after,currency)}</b>` : complete ? 'Залишок на дату операції недоступний.' : 'Залишок не підтверджено: історія готівки неповна.'}</small>`;
      const breakdown = [
        ['Дата', dateText(cmd.data.trade_date)], ['Кількість', amount(cmd.data.quantity)],
        ['Ціна за одиницю', tradePrice(cmd.data.price, currency)], ['Сума без комісії', tradeMoney(resulting.gross, currency)],
        ['Комісія', Object.entries(fees).map(([code, fee]) => tradeMoney(fee, code)).join('<br>') || amount('0', currency)],
        ...(!buy ? [['Результат продажу', profitHTML(resulting, currency)]] : [])
      ];
      openDialog(buy ? "Перевірте купівлю" : "Перевірте продаж", `<section class="inv-trade-review"><header class="inv-trade-identity">${window.AssetLogos.render(item || {ticker:trade.pair?.base_asset,asset_type:'crypto'},{size:42})}<span><strong>${esc(symbol)}</strong>${name !== symbol ? `<small>${esc(name)}</small>` : ''}<small>${esc(account(cmd.data.account_id))}</small></span></header><div class="inv-trade-total"><span>${debit ? 'До списання' : 'До зарахування'}</span><strong>${tradeMoney(total.startsWith('-') ? total.slice(1) : total, currency)}</strong>${cashContext}${otherFees.map(([code, fee]) => `<small>Окремо спишеться ${tradeMoney(fee, code)} комісії</small>`).join('')}</div>${rowsHTML(breakdown)}${cmd.data.note ? `<p class="inv-trade-review-note">${esc(cmd.data.note)}</p>` : ''}<div id="invCommitError" class="inv-notice" role="alert" hidden></div><div class="inv-trade-review-actions"><button class="ghost-action" type="button" id="invBack">Редагувати</button><button class="primary-btn" type="button" id="invConfirm">${buy ? 'Зберегти купівлю' : 'Зберегти продаж'}</button></div></section>`);
      $("invDialogTitle").tabIndex = -1;
      $("invDialogTitle").focus({preventScroll:true});
    } else {
      openDialog(deleting ? "Видалення помилкового запису" : "Перевірте та підтвердьте", `${deleteWarning}${summary}${numbers}<div id="invCommitError" class="inv-notice" role="alert" hidden></div><div class="inv-actions"><button class="${deleting ? "inv-danger" : "primary-btn"}" type="button" id="invConfirm">${deleting ? "Підтвердити видалення запису" : "Підтвердити збереження"}</button><button class="ghost-action" type="button" id="invBack">${deleting ? "Скасувати видалення" : "Редагувати"}</button></div>`);
    }
    prepared = { ...response, returnHTML: originalHTML, returnTitle, originalCommand: command, trade, deposit, continueWith };
    if (cmd.action === "import_undo") {
      const undo = state.undo || {};
      $("invDialogBody").insertAdjacentHTML("afterbegin", `<section class="inv-warning"><h3>Скасування записаного імпорту</h3><p>Операції та проведення цього пакета буде скасовано. Первинні рядки й аудит зберігаються; старі звіти та файли не змінюються.</p>${rowsHTML([["Операцій", undo.events], ["Нових рахунків пакета", undo.accounts], ["Нових інструментів пакета", undo.instruments], ["Котирувань пакета", undo.prices]])}</section>`);
      $("invConfirm").textContent = "Підтвердити скасування пакета";
    }
  }
  function positionPresentation(row) {
    const value=(data.valuations || []).find(v=>v.account_id===row.account_id && v.instrument_id===row.instrument_id && v.currency===row.currency);
    const basis=value?.cost_currency;
    const pnl=value?.market_value!=null && basis!=null && !value.cost_currency_excludes_foreign_fees
      ? decimalAdd(value.market_value,String(basis).startsWith('-')?String(basis).slice(1):'-'+basis) : null;
    return {value,pnl};
  }
  function portfolioShare(value) {
    const total=data.total_usd;
    if(value?.market_value_usd==null || data.portfolio_partial!==false || total==null)return '—';
    const toUnits=v=>{const [i,f='']=String(v).split('.');return BigInt(i+f.padEnd(24,'0').slice(0,24));};
    const divisor=toUnits(total);
    if(divisor<=0n)return '—';
    const ratio=toUnits(value.market_value_usd)*10000n/divisor;
    return String(ratio/100n)+','+String(ratio%100n).padStart(2,'0')+'%';
  }
  function showEvent(id) {
    const row = eventById(id); if (!row) return;
    const replayed = replayedEvent(row);
    const {value,pnl}=positionPresentation(row);
    const history=data.events.filter(e=>e.instrument_id===row.instrument_id && e.account_id===row.account_id && ['buy','sell'].includes(e.kind));
    openDialog(row.instrument_id?ticker(row.instrument_id):kinds[row.kind] || 'Операція', `${rowsHTML([
      ['Операція',esc(kinds[row.kind] || 'Операція')],['Дата',dateText(row.trade_date)],['Брокер',esc(account(row.account_id))],
      ...(capital && row.price ? [['Ціна за одиницю',tradeMoney(row.price,row.currency)]] : []),
      ...(capital && row.price_estimate ? [['Орієнтовно',(row.price_estimate.source === 'binance_daily_close' ? 'Binance' : 'Yahoo Finance')+' · '+esc(dateText(row.price_estimate.date))]] : []),
      ['Сума',eventAmount(replayed)],...(row.quantity?[['Кількість',amount(row.quantity)]]:[]),
      ...(row.instrument_id?[['Поточна вартість',amount(value?.market_value,value?.currency || row.currency)],['P&L позиції',amount(pnl,row.currency)],['Частка портфеля',portfolioShare(value)]]:[]),
      ...(row.kind==='sell'?[['P&L продажу',profitHTML(replayed,row.currency)]]:[])
    ])}${history.length?'<h3>Історія</h3>'+rowsHTML(history.map(e=>[esc(kinds[e.kind])+' · '+dateText(e.trade_date),amount(e.quantity)+' од.'])):''}${tab === "portfolio" || root.dataset.portfolioReadOnly === "true" ? '' : `<div class="inv-actions"><button type="button" class="ghost-action" data-edit-event="${esc(id)}">Виправити</button><button type="button" class="inv-danger" data-delete-event="${esc(id)}">Видалити помилковий запис</button></div><p class="inv-note">Видалення змінює позицію та розрахунки тільки після попереднього перегляду й підтвердження.</p>`}`);
  }
  async function showPosition(key) {
    const [accountId,instrumentId,currency]=key.split('|');
    const position=(data.positions || []).find(row=>row.account_id===accountId && row.instrument_id===instrumentId && row.currency===currency);
    if(!position)return;
    const {value,pnl}=positionPresentation(position);
    const item = instrument(instrumentId), symbol = ticker(instrumentId);
    const title = `<span class="inv-position-identity"><span aria-hidden="true">${window.AssetLogos.render(item,{size:38})}</span><span class="inv-position-identity-copy"><strong>${esc(symbol)}</strong>${item?.name && item.name !== symbol ? `<small>${esc(item.name)}</small>` : ''}</span></span>`;
    const pnlText = amount(pnl,currency);
    const pnlTone = pnl == null || pnlText === amount('0',currency) ? '' : String(pnl).startsWith('-') ? 'negative' : 'positive';
    const history=data.events.filter(e=>e.account_id===accountId && e.instrument_id===instrumentId && ['buy','sell','opening_position'].includes(e.kind)).reverse();
    const historyRows = history.map(e=>`<button type="button" class="ghost-action" data-event="${esc(e.id)}"><span><strong>${esc(kinds[e.kind])}</strong><small>${dateText(e.trade_date)}${e.kind==='opening_position' && e.acquired_date && e.acquired_date!==e.trade_date ? ` · Придбано ${dateText(e.acquired_date)}` : ''}</small></span>${e.quantity!=null ? `<span class="inv-position-history-qty">${amount(e.quantity)} од.</span>` : ''}<span class="inv-position-chevron" aria-hidden="true"></span></button>`).join('');
    openDialog(symbol,`<div class="inv-position-detail">
      <section class="inv-position-overview" aria-label="Підсумок позиції">
        <p class="inv-position-account">${esc(account(accountId))}</p>
        <dl class="inv-position-metrics">
          <div class="inv-position-total"><dt>${capital?'Поточна вартість позиції':'Вартість позиції'}</dt><dd>${amount(value?.market_value,currency)}</dd></div>
          <div><dt>${capital?'Поточний відкритий P&L':'Відкритий P&L'}</dt><dd data-tone="${pnlTone}">${pnlTone==='positive' ? '+' : ''}${pnlText}</dd></div>
          <div><dt>Кількість</dt><dd>${amount(position.quantity)} од.</dd></div>
        </dl>
      </section>
      <section id="assetPriceHistory" aria-live="polite"></section>
      <section id="invPositionLots" data-position-key="${esc(key)}" aria-label="Лоти позиції"><button type="button" class="ghost-action" data-load-lot-page="1">${capital?'Лоти':'Показати лоти'}</button><p class="inv-note" role="status" hidden></p></section>
      ${historyRows ? `<section class="inv-position-history"><h3>Записані операції</h3>${historyRows}</section>` : ''}
    </div>`,title);
    const listings=(item?.listings || []).filter(li=>li?.currency===currency && li.ticker && ['yahoo','binance'].includes(String(li.exchange).toLowerCase()));
    const loadSession=capital && listings.length===1 ? async()=>{
      const symbol=listings[0].ticker,provider=listings[0].exchange.toLowerCase();
      const query=new URLSearchParams({provider,symbol,currency,instrument_id:instrumentId,interval:'5m'});
      const reply=await request('/app/api/investments/trade-close/?'+query);
      return reply?.symbol===symbol && reply.currency===currency && reply.source===provider ? reply.points : [];
    } : null;
    window.renderAssetPriceHistory?.($('assetPriceHistory'),{data,instrumentId,accountId,currency,amount,esc,loadSession});
  }
  async function loadPositionLots(panel, lotPage) {
    if (panel.getAttribute("aria-busy") === "true") return;
    const position = panel.dataset.positionKey;
    const revision = data.revision;
    const currency = position.split("|")[2];
    const status = panel.querySelector('[role="status"]');
    const buttons = [...panel.querySelectorAll("button")];
    const current = () => panel.isConnected && dialog.open;
    buttons.forEach(button => { button.disabled = true; });
    status.hidden = true;
    readLoading.start(panel, 'rows', 'Завантажуємо лоти…', false);
    try {
      const result = await request(stateUrl({ position, lot_page: String(lotPage) }));
      if (!current()) return;
      if (result.revision !== revision || data.revision !== revision) {
        status.hidden = false;
        status.textContent = "Історія змінилася. Оновіть її та відкрийте позицію повторно.";
        return;
      }
      const page = result.lot_page;
      const lots = result.replay.lots;
      const rows = lots.map(lot => `<details><summary>${dateText(lot.acquired_date)} · ${amount(lot.quantity)} од.</summary>${rowsHTML([["Собівартість у валюті", amount(lot.cost_currency, currency)], ["Історична собівартість", amount(lot.cost_uah, "UAH")]])}</details>`).join("");
      const control = (number, name) => `<button type="button" class="ghost-action" data-load-lot-page="${number}">${name}</button>`;
      panel.innerHTML = `<h3 tabindex="-1">Відкриті лоти</h3>${rows || '<p class="inv-note">Відкритих лотів немає.</p>'}<p class="inv-note">Сторінка ${page.page} · усього лотів ${page.total}</p><div class="inv-actions">${page.page > 1 ? control(page.page - 1, "Попередні лоти") : ""}${page.has_more ? control(page.page + 1, "Наступні лоти") : ""}</div><p class="inv-note" role="status" hidden></p>`;
      panel.querySelector("h3").focus();
    } catch (_) {
      if (current()) {
        status.hidden = false;
        status.textContent = "Не вдалося завантажити лоти. Спробуйте ще раз.";
      }
    } finally {
      readLoading.end(panel);
      buttons.forEach(button => { button.disabled = false; });
    }
  }
  async function tax(form) {
    if (root.dataset.taxEnabled !== "true") return;
    invalidateTax();
    const generation = taxGeneration;
    const payload = { year: Number(form.elements.year.value), profile: { residency: form.elements.residency.checked ? "UA" : "unconfirmed" }, history_confirmed: form.elements.history_confirmed.checked };
    const response = await request(root.dataset.taxUrl, payload);
    if (generation !== taxGeneration) return;
    const result = response.calculation;
    $("invTaxResult").innerHTML = `<article class="card inv-card"><p class="eyebrow">${esc(result.year)}</p><h2>Оцінка зобов’язання</h2><div class="inv-hero-value">${amount(result.total_due, "UAH")}</div>${rowsHTML([["Результат продажів", amount(result.sales_result, "UAH")], ["База ПДФО", amount(result.taxable_base, "UAH")], ["ПДФО продажів", amount(result.pit, "UAH")], ["ВЗ продажів", amount(result.levy, "UAH")], ["Дивіденди", amount(result.dividend_gross, "UAH")], ["ПДФО дивідендів", amount(result.dividend_pit, "UAH")], ["ВЗ дивідендів", amount(result.dividend_levy, "UAH")], ["Утримано за кордоном", amount(result.foreign_withheld, "UAH")], ["Дозволений кредит", amount(result.foreign_credit, "UAH")], ["Перенесений збиток", amount(result.carry_loss_input, "UAH")], ["Збиток наступного року", amount(result.carry_loss_next, "UAH")]])}</article><button type="button" class="ghost-action" data-inv-action="documents">Документи</button>`;
  }
  function reportJobHTML(job) {
    const labels = { queued: "У черзі", running: "Формування", ready: "Готово", failed: "Не вдалося сформувати", cancelled: "Скасовано" };
    let html = `<p><strong>${esc(job.year)} · ${esc(labels[job.status] || job.status)}</strong></p><progress max="100" value="${esc(job.progress)}" aria-label="Готовність файлів"></progress><span> ${esc(job.progress)}%</span>`;
    if (job.download_url) {
      const target = new URL(job.download_url, location.href);
      if (target.origin !== location.origin) throw new Error("Неприпустима адреса файлу.");
      html += `<p><a class="primary-btn" href="${esc(target.pathname)}" download>Завантажити ZIP з проєктом та розрахунком</a></p>`;
    }
    if (job.error_code) html += '<p class="inv-note">Не вдалося підготувати файл. Спробуйте ще раз пізніше.</p>';
    return html;
  }
  async function refreshReportJobs() {
    clearTimeout(reportTimer);
    if (root.dataset.taxEnabled !== "true" || tab !== "tax" || !root.dataset.jobsUrl) return;
    try {
      const response = await request(root.dataset.jobsUrl);
      const jobs = response.jobs || [];
      $("invReportJobs").innerHTML = jobs.length ? `<article class="card inv-card"><h2>Файли та фонові завдання</h2><p class="inv-note">Можна закрити вікно або повернутися пізніше. Робота й захищені файли зберігаються у вашому обліковому записі.</p>${jobs.map(job => `<section data-report-job="${esc(job.job_id)}">${reportJobHTML(job)}</section>`).join("")}</article>` : "";
      const pending = $("invQueuedReportJob");
      if (pending) { const job = jobs.find(row => row.job_id === pending.dataset.jobId); if (job) pending.innerHTML = reportJobHTML(job); }
      if (jobs.some(job => ["queued", "running"].includes(job.status))) reportTimer = setTimeout(refreshReportJobs, 1000);
    } catch (error) {
      $("invReportJobs").textContent = "Не вдалося оновити завдання. Ваш збережений запит не втрачено. " + error.message;
      reportTimer = setTimeout(refreshReportJobs, 5000);
    }
  }
  root.addEventListener("vydno:investment-jobs", () => root.querySelector('[data-inv-tab="tax"]').click());
  window.addEventListener("pagehide", () => clearTimeout(reportTimer));
  function archiveForm() {
    openDialog("Архівування рахунку", `<form id="invCommandForm" class="inv-form" data-action="archive">${select("account_id", "Рахунок", options(data.accounts, item => item.name))}<p class="inv-note">Архівування не видаляє операції, документи та податкові результати. Позиції й cash потрібно спочатку коректно перенести або закрити.</p><button class="primary-btn" type="submit">Перевірити можливість архівування</button></form>`);
  }
  function legacyForm() {
    const accounts = data.legacy_accounts || [];
    openDialog("Старі ручні інвестиції", accounts.length ? `<form id="invCommandForm" class="inv-form" data-action="legacy_link">${select("account_id", "Брокерський рахунок", options(data.accounts, item => item.name))}${select("linked_account_id", "Існуючий ручний інвестиційний рахунок", options(accounts, item => item.name + " · " + amount(item.value, item.currency)))}<p class="inv-note">Зв’язування не вигадує позиції. Перевірте капітал до й після зміни; лоти та первинну собівартість потрібно перенести окремо.</p><button class="primary-btn" type="submit">Перевірити зв’язування</button></form>` : empty("Ручних рахунків немає", "Існуючі ручні інвестиції не конвертуються автоматично. Для кожного лота потрібні справжня дата і собівартість."));
  }
  function exportForm() {
    openDialog("Експорт інвестицій", `<form id="invExportForm" class="inv-form">${select("format", "Формат", '<option value="csv">CSV · повний пакет для перенесення</option><option value="xlsx">XLSX · повний пакет для перенесення</option>')}${select("account_id", "Рахунки", '<option value="all">Усі мої рахунки</option>' + options(data.accounts, row => row.name))}${select("year", "Період", '<option value="all">Уся історія</option>' + [...new Set(data.events.map(row => row.trade_date.slice(0, 4)))].sort().reverse().map(year => `<option>${esc(year)}</option>`).join(""))}${select("delivery", "Отримання", '<option value="download">Завантажити тут</option><option value="telegram">Надіслати в мій Telegram</option>')}<p class="inv-note">CSV ZIP і XLSX містять канонічні первинні значення, комісії, лоти та курси й підтримують повторний імпорт. Для повного перенесення виберіть усі рахунки та всю історію: фільтрований експорт може не містити всіх залежних операцій.</p><div id="invFormError" class="inv-notice" role="alert" hidden></div><button class="primary-btn" type="submit">Створити експорт</button></form>`);
    if (data.event_years) $("invExportForm").elements.year.innerHTML = '<option value="all">Уся історія</option>' + data.event_years.map(year => `<option>${esc(year)}</option>`).join("");
    const form = $("invExportForm");
    if (capital) form.elements.delivery.querySelector('[value="telegram"]').remove();
    if (root.dataset.portfolioContext) {
      const fields = form.elements;
      fields.account_id.value = $("invAccountFilter").value || "all";
      fields.format.options[0].textContent = "CSV · ZIP";
      fields.format.options[1].textContent = "XLSX";
      form.querySelector(".inv-note").textContent = "За фільтрами збережуться операції та пов’язані з ними рахунки й активи. Для перенесення всього портфеля вимкніть фільтри й оберіть усі рахунки за всю історію.";
      form.querySelector(".inv-note").insertAdjacentHTML("beforebegin",
        '<label><input type="checkbox" name="apply_journal" checked> Застосувати період, тип і пошук із журналу</label>');
      fields.year.value = $("invYearFilter").value || "all";
      fields.year.disabled = true;
      fields.apply_journal.addEventListener("change", () => {
        fields.year.disabled = fields.apply_journal.checked;
        fields.year.value = fields.apply_journal.checked ? ($("invYearFilter").value || "all") : "all";
      });
    }
  }
  function artifactResult(response, title) {
    const target = new URL(response.url, window.location.href);
    if (target.origin !== window.location.origin) throw new Error("Неприпустима адреса файлу.");
    openDialog(title, `<p class="inv-note">Файл створено для вашого облікового запису. Посилання захищене авторизацією та має обмежений строк дії; не передавайте його іншим.</p><a class="primary-btn" href="${esc(target.pathname)}" download="${esc(response.filename)}">Завантажити ${esc(response.filename)}</a>${response.telegram_sent ? '<p role="status">Надіслано у ваш Telegram.</p>' : ""}`);
  }
  async function exportFile(form) {
    if (scopeNeedsRefresh || !root.classList.contains("is-active")) return;
    // The journal's CSV action starts without a dialog. Capture both entry points.
    const generation = ++exportGeneration;
    const view = viewGeneration, dialogVersion = dialogGeneration, wasOpen = dialog.open;
    const isCurrent = () => generation === exportGeneration && view === viewGeneration &&
      dialogVersion === dialogGeneration && wasOpen === dialog.open &&
      !scopeNeedsRefresh && root.classList.contains("is-active") && (!form.current || form.current());
    const filters = {};
    if (form.elements.account_id.value !== "all") filters.account_ids = [form.elements.account_id.value];
    if (form.elements.year.value !== "all") filters.year = Number(form.elements.year.value);
    try {
      if (capital) {
        const format = form.elements.format.value;
        const url = new URL(root.dataset.exportUrl, window.location.href);
        if (url.origin !== window.location.origin) throw new Error("Неприпустима адреса файлу.");
        url.searchParams.set("format", format);
        for (const id of filters.account_ids || []) url.searchParams.append("account_ids", id);
        if (filters.year !== undefined) url.searchParams.set("year", filters.year);
        if (form.journal || form.elements.apply_journal?.checked) {
          const active = new URL(stateUrl(), location.href).searchParams;
          for (const key of ["from", "to", "search", "kind"]) {
            if (active.get(key)) url.searchParams.set(key, active.get(key));
          }
        }
        const response = await fetch(url, { headers: portfolioHeaders, credentials: "same-origin", cache: "no-store", redirect: "error" });
        checkPortfolio(response);
        const mime = format === "xlsx" ? "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet" : "application/zip";
        if (!response.ok || response.headers.get("Content-Type")?.split(";")[0] !== mime) {
          throw new Error("Не вдалося завантажити експорт.");
        }
        const blob = await response.blob();
        if (!isCurrent()) return;
        const href = URL.createObjectURL(blob);
        const link = document.createElement("a");
        link.href = href;
        link.download = format === "xlsx" ? "vydno-investments.xlsx" : "vydno-investments-csv.zip";
        document.body.append(link);
        link.click();
        link.remove();
        setTimeout(() => URL.revokeObjectURL(href), 1000);
        if (wasOpen) closeDialog();
        return;
      }
      const response = await request(root.dataset.exportUrl, { format: form.elements.format.value, delivery: form.elements.delivery.value, filters });
      if (isCurrent()) artifactResult(response, "Експорт готовий");
    } catch (error) {
      if (isCurrent()) throw error;
    }
  }
  const actions = { manage: tools, account: accountForm, instrument: instrumentForm, price: priceForm, archive: archiveForm, legacy: legacyForm, export: exportForm, event: () => eventForm() };
  function action(name) {
    if (name === 'import' && needsFirstAccount()) return accountForm('import');
    if (root.dataset.taxEnabled !== "true" && ["declaration", "documents"].includes(name)) return; if (actions[name]) actions[name](); else root.dispatchEvent(new CustomEvent("vydno:investment-tool", { detail: { name, data, openDialog, captureDialog, request, preview, amount, esc } })); }
  root.addEventListener("click", async event => {
    const node = event.target.closest("button"); if (!node) return;
    if (node.dataset.invAction === 'refresh') { await load(); return; }
    if (scopeNeedsRefresh && !node.dataset.invTab && node.id !== "invClose") return;
    try {
      if (node.dataset.mobileCsv) {
        await exportFile({journal:true,elements:{format:{value:"csv"},delivery:{value:"download"},account_id:{value:$("invAccountFilter").value || "all"},year:{value:"all"}}});
        return;
      }
      if (node.dataset.invTab) {
        if (tab !== node.dataset.invTab) viewGeneration += 1;
        tab = node.dataset.invTab;
        root.querySelectorAll("[data-inv-tab]").forEach(item => item.setAttribute("aria-pressed", String(item.dataset.invTab === tab)));
        root.querySelectorAll("[data-inv-panel]").forEach(item => { item.hidden = item.dataset.invPanel !== tab; });
        $("invAddBtn").hidden = tab === "tax";
        if (tab === "tax") await refreshReportJobs();
      }
      else if (node.id === "invToolsBtn") tools();
      else if (node.id === "invAddBtn") needsFirstAccount() ? accountForm('buy') : quickTrade ? quickTrade.add() : addWorkspace();
      else if (node.dataset.addBack === "accounts") addWorkspace();
      else if (node.dataset.addBack === "assets") {
        const form = node.closest("#invCommandForm");
        if (form?.dataset.userEdited === "true" && !window.confirm("Є незбережені поля. Повернутися до рахунку й відкинути введене?")) return;
        if (quickTrade) quickTrade.add(node.dataset.addAccount);
        else addAssetPicker(node.dataset.addAccount);
      }
      else if (node.dataset.addBack === "chosen") {
        const form = node.closest("#invCommandForm");
        if (form?.dataset.userEdited === "true" && !window.confirm("Є незбережені поля. Повернутися до активу й відкинути введене?")) return;
        addChosenAsset(node.dataset.addAccount, node.dataset.addInstrument);
      }
      else if (node.dataset.addInstrument) addChosenAsset(node.dataset.addAccount, node.dataset.addInstrument);
      else if (node.dataset.globalSymbol && node.closest("#invAssetPicker")) {
        const item = pickerCandidates.get(node.dataset.globalSymbol);
        const accountId = node.closest("#invAssetPicker").dataset.accountId;
        if (!item || !(data.accounts || []).some(row => row.id === accountId)) return;
        const isCurrent = captureDialog();
        const selectedGeneration = pickerSelectionGeneration;
        if (item.source === "binance") {
          if (!/^[A-Z0-9]{2,20}$/.test(item.symbol) || !/^[A-Z0-9]{2,12}$/.test(item.quote_asset)) return;
          eventForm();
          composeTradeForm($("invCommandForm"), {accountId, pair:item, currency:item.quote_asset, kind:"buy"});
        } else if (item.source === "yahoo") {
          node.disabled = true;
          try {
            const quote = await request(`${root.dataset.yahooPriceUrl}?symbol=${encodeURIComponent(item.symbol)}`);
            if (!isCurrent() || selectedGeneration !== pickerSelectionGeneration || pickerCandidates.get(item.symbol) !== item) return;
            if (quote.symbol !== item.symbol || !/^[A-Z]{3}$/.test(quote.currency || "")) throw new Error("Не вдалося перевірити валюту активу.");
            instrumentForm();
            const form = $("invCommandForm");
            form.dataset.contextual = "true";
            form.elements.name.value = item.name;
            form.elements.ticker.value = item.symbol;
            form.elements.asset_type.value = item.asset_type;
            form.elements.asset_type.dispatchEvent(new Event("change"));
            form.elements.currency.value = quote.currency;
            form.dataset.contextProvider = 'yahoo';
            form.insertAdjacentHTML("afterbegin", `<button type="button" class="inv-back" data-add-back="assets" data-add-account="${esc(accountId)}">← До активів</button><p class="inv-context-summary">${esc(account(accountId))}<br><strong>${esc(item.symbol)}</strong> · перевірте назву, тип і валюту перед збереженням. Податкові дані не визначаються за тикером.</p>`);
            pendingNewAsset = {accountId, symbol:item.symbol, currency:quote.currency};
          } catch (error) {
            if (isCurrent() && selectedGeneration === pickerSelectionGeneration && pickerCandidates.get(item.symbol) === item) $("invAddAssetStatus").textContent = "Не вдалося перевірити цей актив. Спробуйте пізніше або створіть вручну.";
          } finally { if (node.isConnected) node.disabled = false; }
        }
      }
      else if (node.hasAttribute('data-broker-deposit-back')) {
        const form = node.closest('form'), context = depositForms.get(form);
        if (!context || (form.dataset.userEdited === 'true' && !window.confirm('Відкинути незбережені поля поповнення?'))) return;
        returnFromDeposit(context);
      }
      else if (node.dataset.brokerDeposit || node.dataset.addFunding === 'deposit') {
        const accountId = node.dataset.addAccount;
        const origin = node.dataset.brokerDeposit || 'picker';
        const form = node.closest('form');
        const trade = form && tradeForms.get(form);
        const currencies = Object.keys(data.cash?.[accountId] || {});
        openBrokerDeposit({accountId, origin,
          currency:node.dataset.fundingCurrency || (currencies.length === 1 ? currencies[0] : ''),
          instrumentId:node.dataset.fundingInstrument,
          trade, tradeHTML:trade ? snapshotForm(form) : null});
      }
      else if (node.dataset.addFunding) {
        const accountId = node.dataset.addAccount;
        eventForm();
        const form = $("invCommandForm");
        form.dataset.contextual = "true";
        form.elements.kind.value = node.dataset.addFunding;
        form.elements.account_id.value = accountId;
        const accountCurrencies = Object.keys((data.cash || {})[accountId] || {});
        if (accountCurrencies.length === 1) form.elements.currency.value = accountCurrencies[0];
        form.elements.currency.dispatchEvent(new Event("change"));
        $("invDialogTitle").textContent = {deposit:"Поповнити рахунок",withdrawal:"Вивести кошти",cash_transfer:"Переказати між рахунками"}[node.dataset.addFunding];
        form.insertAdjacentHTML("afterbegin", `<button type="button" class="inv-back" data-add-back="assets" data-add-account="${esc(accountId)}">← До рахунку</button><p class="inv-context-summary">${esc(account(accountId))}<br><strong>Гроші рахунку</strong></p>`);
        form.elements.kind.dispatchEvent(new Event("change"));
        if (capitalActive() && node.dataset.addFunding === 'withdrawal') capitalFlow(form, 'withdrawal', accountId);
      }
      else if (node.dataset.addAccount && node.closest("#invAddWorkspace")) quickTrade ? quickTrade.add(node.dataset.addAccount) : addAssetPicker(node.dataset.addAccount);
      else if (node.id === "invClose") {
        const form = $("invDialog").querySelector("#invCommandForm, #invOwnAsset, .quick-picker, .quick-trade");
        if ((prepared || form?.dataset.userEdited === "true") && !window.confirm("Є незбережений запис. Закрити й відкинути введене?")) return;
        closeDialog();
      }
      else if (node.dataset.invAction === "instrument" && node.closest("#invAssetPicker")) {
        pendingNewAsset = null;
        const accountId = node.closest("#invAssetPicker").dataset.accountId;
        const accountRow = (data.accounts || []).find(row => row.id === accountId);
        const query = $("invAddAssetSearch").value.trim().toUpperCase();
        instrumentForm();
        const form = $("invCommandForm");
        if (/^[A-Z0-9][A-Z0-9.^=_/-]{0,14}$/.test(query)) form.elements.ticker.value = query;
        if (isCryptoBroker(accountRow?.broker)) {
          form.elements.asset_type.value = "crypto";
          form.elements.asset_type.dispatchEvent(new Event("change"));
          const currencies = Object.keys((data.cash || {})[accountId] || {});
          if (currencies.length === 1) form.elements.currency.value = currencies[0];
        }
      }
      else if (node.dataset.invAction === "refresh-valuation") {
        if (node.disabled || loading) return;
        node.disabled = true;
        loading = true;
        try {
          await refreshEvents();
          if (root.querySelector('[data-inv-panel="dashboard"]:not([hidden])')) root.querySelector('[data-inv-action="refresh-valuation"]')?.focus({preventScroll:true});
        } finally { loading = false; node.disabled = false; }
      }
      else if (node.dataset.invAction) action(node.dataset.invAction);
      else if (node.dataset.event) showEvent(node.dataset.event);
      else if (node.dataset.position) await showPosition(node.dataset.position);
      else if (node.dataset.loadLotPage && node.closest("#invPositionLots")) {
        await loadPositionLots(node.closest("#invPositionLots"), Number(node.dataset.loadLotPage));
      }
      else if (node.dataset.addTrade) {
        const [accountId, instrumentId, currency] = node.dataset.addTrade.split('|');
        eventForm();
        const form = $("invCommandForm");
        if (["buy", "sell"].includes(node.dataset.tradeKind)) {
          composeTradeForm(form, {accountId, instrumentId, currency, kind:node.dataset.tradeKind});
          return;
        }
        form.dataset.contextual = "true";
        form.elements.kind.value = node.dataset.tradeKind;
        form.elements.account_id.value = accountId;
        form.elements.instrument_id.value = instrumentId;
        form.elements.currency.value = currency;
        $("invDialogTitle").textContent = node.dataset.tradeKind === "buy" ? "Записати купівлю" : node.dataset.tradeKind === "sell" ? "Записати продаж" : "Внести початкову позицію";
        form.insertAdjacentHTML("afterbegin", `<button type="button" class="inv-back" data-add-back="chosen" data-add-account="${esc(accountId)}" data-add-instrument="${esc(instrumentId)}">← До активу</button><p class="inv-context-summary">${esc(account(accountId))}<br><strong>${esc(ticker(instrumentId))}</strong> · ${esc(instrument(instrumentId).name)} · ${esc(currency)}</p>`);
        form.elements.binance_symbol.value = "";
        form.elements.instrument_id.required = true;
        form.elements.kind.dispatchEvent(new Event("change"));
        const query = $("invBinanceQuery");
        if (query) query.value = ticker(instrumentId);
      }
      else if (node.dataset.editEvent) eventForm(eventById(node.dataset.editEvent));
      else if (node.dataset.deleteEvent) { const row = eventById(node.dataset.deleteEvent); await preview({ action: "event_delete", data: row, event_id: row.id, expected_event_revision: row.revision }); }
      else if (node.id === "invMore") await refreshEvents(true);
      else if (node.id === "invFundingMore") { $("invKindFilter").value = "transfer"; root.querySelector('[data-inv-tab="operations"]').click(); await refreshEvents(); }
      else if (node.id === "invBack" && prepared) {
        const saved = prepared; prepared = null;
        const cmd = saved.originalCommand;
        if (cmd?.action === "event_delete") {
          showEvent(cmd.event_id);
        } else if (saved.deposit) {
          openBrokerDeposit(saved.deposit, saved.returnHTML);
        } else if (saved.trade) {
          restoreTrade(saved.trade,saved.returnHTML,cmd.data.currency).elements.quantity.focus({preventScroll:true});
        } else if (cmd?.action === "event") {
          eventForm(cmd.event_id ? eventById(cmd.event_id) : null);
          const form = $("invCommandForm");
          const oldForm = restoreControls(form,saved.returnHTML);
          if (oldForm?.dataset.contextual === "true") {
            form.dataset.contextual = "true";
            for (const selector of [".inv-context-summary", "[data-add-back]"]) {
              const node = oldForm.querySelector(selector);
              if (node) form.prepend(node.cloneNode(true));
            }
          }
          if (form.elements.binance_symbol?.value) form.elements.instrument_id.required = false;
          // Restore the source's currency lock without replacing an existing imported fee denomination.
          const feeCurrency = form.elements.fee_currency.value;
          form.elements.source_account_id?.dispatchEvent(new Event("change"));
          form.elements.fee_currency.value = feeCurrency;
          form.elements.kind.dispatchEvent(new Event("change"));
          if (capitalActive() && ['withdrawal','dividend'].includes(oldForm?.dataset.capitalFlow)) {
            capitalFlow(form, oldForm.dataset.capitalFlow, form.elements.account_id.value);
            form.querySelector('.quick-extra').open = !!oldForm.querySelector('.quick-extra[open]');
            form.dataset.userEdited = 'true';
          }
          $("invDialogTitle").textContent = saved.returnTitle || "Повернення до полів";
          form.dispatchEvent(new Event("input", { bubbles: true }));
        } else {
          openDialog("Повернення до полів", saved.returnHTML);
          if (cmd?.action === "account") {
            const form = $('invCommandForm');
            bindAccountBroker(form, true);
            if (form.dataset.capitalFlow === 'account') {
              $('invDialogTitle').textContent = saved.returnTitle;
              capitalBack(form, 'account');
            }
          }
        }
      }
      else if (node.id === "invConfirm" && prepared) {
        const isCurrent = captureDialog();
        if (prepared.csv) {
          if (node.disabled) return;
          // An uncertain commit may only be retried with the same signed selection.
          dialog.querySelectorAll('.inv-csv-row input, #invBack, #invImportCancel').forEach(control => { control.disabled = true; });
        }
        const { deposit, continueWith } = prepared;
        const newAsset = pendingNewAsset && prepared.originalCommand?.action === "instrument" &&
          (prepared.originalCommand.data?.listings || []).some(row => row.ticker === pendingNewAsset.symbol && row.currency === pendingNewAsset.currency)
          ? pendingNewAsset : null;
        node.disabled = true;
        try {
          invalidateTax();
          await request(root.dataset.commitUrl, { draft_token: prepared.draft_token });
          if (!isCurrent()) return;
          // Read back the exact authenticated target; the POST response alone is not success.
          await refreshEvents();
          if (isCurrent()) {
            pendingNewAsset = null;
            const created = newAsset && (data.instruments || []).find(item => item.listings?.some(row => row.ticker === newAsset.symbol && row.currency === newAsset.currency));
            if (continueWith === 'buy' && data.accounts.length) quickTrade.add(data.accounts[0].id);
            else if (continueWith === 'import' && data.accounts.length) action('import');
            else if (deposit) returnFromDeposit(deposit);
            else if (created && (data.accounts || []).some(row => row.id === newAsset.accountId)) addChosenAsset(newAsset.accountId, created.id);
            else closeDialog();
            notice("Збережено.");
          }
        } catch (error) {
          const target = isCurrent() && $("invCommitError");
          if (target) { target.hidden = false; target.textContent = error.message + " Повторіть цей самий запит, якщо результат мережі був невизначений; не створюйте нову операцію."; }
        }
        finally { node.disabled = false; }
      }
    } catch (error) { notice(error.message, true); }
  });
  root.addEventListener("submit", async event => {
    const form = event.target;
    if (!["invCommandForm", "invTaxForm", "invExportForm"].includes(form.id)) return;
    event.preventDefault();
    if (scopeNeedsRefresh) return;
    const button = form.querySelector('[type="submit"]'); button.disabled = true;
    try {
      if (form.id === "invTaxForm") await tax(form);
      else if (form.id === "invExportForm") await exportFile(form);
      else {
        const isCurrent = captureDialog();
        try { await preview(commandFromForm(form), snapshotForm(form)); }
        catch (error) { if (isCurrent() && form.isConnected) throw error; }
      }
    } catch (error) { const target = $("invFormError"); if (target) { target.hidden = false; target.textContent = error.message; } else notice(error.message, true); }
    finally { button.disabled = false; }
  });
  ["invAccountFilter", "invYearFilter", "invKindFilter"].forEach(id => $(id).addEventListener("change", () => { refreshEvents().catch(error => notice(error.message, true)); }));
  let searchTimer;
  $("invSearch").addEventListener("input", () => { clearTimeout(searchTimer); searchTimer = setTimeout(() => refreshEvents().catch(error => notice(error.message, true)), 180); });
  const AUTO_REFRESH_MS = 60 * 60 * 1000;
  let autoRefreshTimer = null;
  let autoRefreshing = false;
  let wasInvestmentActive = root.classList.contains("is-active");
  function visibleInvestmentApp() {
    return document.visibilityState === "visible" && root.classList.contains("is-active");
  }
  async function checkAutoRefresh() {
    clearTimeout(autoRefreshTimer);
    if (!visibleInvestmentApp() || autoRefreshing) return;
    const due = lastStateAttempt === null || Date.now() - lastStateAttempt >= AUTO_REFRESH_MS;
    if (due && !loading && !stateRequests && !appendingJournal && (!dialog.open || scopeNeedsRefresh)) {
      // Record attempts, not only successes: outages cannot turn focus events into a retry storm.
      // A manual refresh remains immediate; automatic retries wait for the next hourly slot.
      lastStateAttempt = Date.now();
      autoRefreshing = true;
      try { await load(); } finally { autoRefreshing = false; }
    }
    if (visibleInvestmentApp()) {
      const remaining = lastStateAttempt === null ? 0 : AUTO_REFRESH_MS - (Date.now() - lastStateAttempt);
      autoRefreshTimer = setTimeout(checkAutoRefresh, remaining > 0 ? remaining : 60000);
    }
  }
  function refreshScopeBeforeShowing() {
    detailByState.delete(data);
    quickTrade?.reset?.();
    ++exportGeneration;
    clearTimeout(searchTimer);
    data = { accounts: [], instruments: [], events: [], positions: [], cash: {}, warnings: [], prices: [] };
    $("invSearch").value = "";
    $("invKindFilter").value = "";
    // Earlier state reads and confirmations must not restore the previous view.
    stateGeneration += 1;
    scopeNeedsRefresh = true;
    root.setAttribute("data-inv-checking-scope", "");
    portfolioLoading();
    $("invScopeLabel").textContent = "";
    $("invAccountFilter").innerHTML = '<option value="">Усі рахунки</option>';
    $("invAccountFilter").value = "";
    invalidateTax();
    closeDialog();
    $("invDialogTitle").textContent = "";
    $("invDialogBody").replaceChildren();
    const jobs = $("invReportJobs");
    if (jobs) jobs.replaceChildren();
    lastStateAttempt = null;
  }
  new MutationObserver(() => {
    const active = root.classList.contains("is-active");
    if (active !== wasInvestmentActive) viewGeneration += 1;
    if (active && !wasInvestmentActive && (data.scope || scopeNeedsRefresh)) refreshScopeBeforeShowing();
    wasInvestmentActive = active;
    checkAutoRefresh();
  }).observe(root, { attributes: true, attributeFilter: ["class"] });
  root.addEventListener("vydno:investment-scope-changed", () => {
    refreshScopeBeforeShowing();
    checkAutoRefresh();
  });
  window.addEventListener("focus", checkAutoRefresh);
  document.addEventListener("visibilitychange", checkAutoRefresh);
  dialog.addEventListener("close", checkAutoRefresh);
  checkAutoRefresh();
}());
