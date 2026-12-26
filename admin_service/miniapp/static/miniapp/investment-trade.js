/* Loaded by the authorized investment screen, never by the finance dashboard. */
(function () {
  'use strict';
  const normalized = text => String(text ?? '').normalize('NFKC').trim().toLocaleLowerCase('uk').replace(/\s+/g, ' ');
  const symbolKey = text => normalized(text).replace(/[.\-/:\s]/g, '');
  const selectionKey = row => JSON.stringify([normalized(row.provider), row.symbol || normalized(row.name), row.currency, row.mic || '', row.instrument_id || '']);
  function matchListing(item, listing, query) {
    const q = normalized(query);
    return !q || [item.name, item.isin, listing.symbol, ...(Array.isArray(item.aliases) ? item.aliases : [])]
      .some(v => normalized(v).includes(q)) || Boolean(symbolKey(q) && symbolKey(listing.symbol).includes(symbolKey(q)));
  }
  const positive = value => /^\d+(?:\.\d+)?$/.test(value) && /[1-9]/.test(value);
  const validCurrency = v => /^[A-Z][A-Z0-9]{1,11}$/.test(v || '');
  const day = v => /^\d{4}-\d\d-\d\d$/.test(v) && Number.isFinite(Date.parse(v)) && new Date(v).toISOString().slice(0,10) === v;
  // A blocked prepare has no replay. Display only the entered order, never
  // infer a shortfall, approval, or balance from client-side arithmetic.
  function orderPrincipal(quantity, price) {
    const values = [quantity, price];
    if (!values.every(v => /^\d{1,24}(?:\.\d{1,24})?$/.test(v) && positive(v))) return null;
    const scale = values.reduce((n, v) => n + (v.split('.')[1] || '').length, 0);
    const units = BigInt(quantity.replace('.', '')) * BigInt(price.replace('.', ''));
    const text = String(units).padStart(scale + 1, '0');
    return scale ? text.slice(0, -scale) + '.' + text.slice(-scale) : text;
  }
  // Match server HALF_UP at 24 decimal places; never debit the rounded product.
  function amountUnits(amount, price, places = 24) {
    if (!orderPrincipal(amount, price)) return '';
    const scale = value => (value.split('.')[1] || '').length;
    const n = BigInt(amount.replace('.', '')) * 10n ** BigInt(places + scale(price));
    const d = BigInt(price.replace('.', '')) * 10n ** BigInt(scale(amount));
    const text = String((n + d / 2n) / d).padStart(places + 1, '0');
    return (text.slice(0, -places) + '.' + text.slice(-places)).replace(/\.?0+$/, '');
  }
  // Round only the displayed minimum, never ledger amounts or crypto units.
  function fundingHint(value, currency) {
    if (!positive(value) || !['USD','EUR','UAH','GBP'].includes(currency)) return value;
    const [whole, fraction = ''] = String(value).split('.');
    const cents = BigInt(whole + fraction.padEnd(2, '0').slice(0, 2));
    const minimum = cents + (/[1-9]/.test(fraction.slice(2)) ? 1n : 0n);
    return `${minimum / 100n}.${String(minimum % 100n).padStart(2, '0')}`;
  }
  function validated(q, key) {
    if (q?.status === 'retry') return {status:'retry'};
    if (q?.symbol !== key.symbol || !q.source || q.currency !== key.currency || !positive(q.price) || !day(q.date)) return {status:'missing'};
    if (q.status === 'exact' && q.date === key.date || q.status === 'previous' && q.date < key.date) return q;
    return {status:'missing'};
  }
  // Only coalesce live requests in this dialog. Completed observations belong to the service cache.
  function quoteSession(fetchPrice, paint) {
    const flights = new Map();
    let generation = 0;
    return {
      invalidate() { generation++; },
      async load(key) {
        const serial = ++generation, id = selectionKey(key) + key.date;
        if (!flights.has(id)) {
          const flight = fetchPrice(key).then(q => validated(q, key)).catch(() => ({status:'retry'}));
          flights.set(id, flight);
          flight.finally(() => flights.delete(id));
        }
        const result = await flights.get(id);
        if (serial === generation) paint(result);
      }
    };
  }
  function create(ports) {
    const {root, state, request, openDialog, captureDialog, esc, account, localDay,
      isCryptoBroker, openBrokerDeposit, tradeMoney, decimalAdd, warningsHTML, saved} = ports;
    const urls = root.dataset;
    const icon = (key, size = 20) => window.CapitalIcons?.i(key,size) || '';
    const byId = id => document.getElementById(id);
    let activeAccount = '';
    function reset() { activeAccount = ''; }
    function add(id, draft, searchText = '', mode = draft?.kind || 'buy') {
      const data = state();
      const selected = id || byId('invAccountFilter')?.value || activeAccount;
      const broker = data.accounts.find(row => row.id === selected) || (data.accounts.length === 1 && data.accounts[0]);
      if (!broker) return ports.chooseAccount();
      activeAccount = broker.id;
      const crypto = isCryptoBroker(broker.broker);
      const accountChooser = data.accounts.length === 1 ? `<span>${esc(broker.name)}</span>` :
        `<label class="form-field"><span>Портфель</span><select data-portfolio>${data.accounts.map(a => `<option value="${esc(a.id)}" ${broker.id === a.id ? 'selected' : ''}>${esc(a.name)}</option>`).join('')}</select></label>`;
      openDialog('Додати операцію', `<section id="invAssetPicker" class="inv-add-workspace quick-picker panelbody" data-account-id="${esc(broker.id)}">
        <div class="tabs">${[['buy','Купівля'],['sell','Продаж'],['dividend','Дивіденди'],['more','Інше']].map(([key,label]) => `<button type="button" data-mode="${key}" class="${mode === key ? 'on' : ''}">${label}</button>`).join('')}</div>
        <div class="stack">${data.accounts.length > 1 ? accountChooser : ''}
        <label class="srch">${icon('find')}<input id="invAddAssetSearch" type="search" value="${esc(searchText)}" placeholder="Назва або тікер" autocomplete="off" maxlength="64"></label>
        <select data-side hidden><option value="buy">Купівля</option><option value="sell">Продаж</option><option value="dividend">Дивіденди</option></select>
        <div id="invAddAssetStatus" class="subhead" role="status"></div>
        <div id="invAddAssetRows"></div>
        <button type="button" data-manual class="link wide">${icon('plus')}Додати вручну</button>
        <div data-other ${mode === 'more' ? '' : 'hidden'}>
          ${['deposit','withdrawal','cash_transfer'].map((action,i) => `<button type="button" class="record" data-add-account="${esc(broker.id)}" data-add-funding="${action}"><span class="recicon">${icon(i ? 'cash':'plus')}</span><div class="grow"><b>${['Поповнити рахунок','Вивести гроші','Переказати гроші'][i]}</b></div>${icon('next',17)}</button>`).join('')}
          <button type="button" class="record" data-inv-action="import">${icon('file')}Імпорт виписки</button>
          <button type="button" class="record" data-own-asset>${icon('edit')}Власний актив</button>
          <button type="button" class="record" data-inv-action="event">Інша операція</button>
          <button type="button" class="record" data-inv-action="account">Додати рахунок</button>
          <button type="button" class="record" data-inv-action="manage">Керування</button>
        </div></div></section>`);
      const picker = byId('invAssetPicker'), input = byId('invAddAssetSearch'), status = byId('invAddAssetStatus');
      const results = byId('invAddAssetRows'), manual = picker.querySelector('[data-manual]'), side = picker.querySelector('[data-side]');
      const current = captureDialog();
      side.value = mode === 'more' ? 'buy' : mode;
      picker.querySelectorAll('[data-mode]').forEach(button => button.onclick = () => add(broker.id, draft, input.value, button.dataset.mode));
      picker.querySelector('[data-own-asset]').onclick = () => ownAsset(broker, draft, input.value, mode);
      picker.querySelector('[data-portfolio]')?.addEventListener('change', e => add(e.target.value, draft, input.value, mode));
      if (mode === 'more') {
        input.closest('label').hidden = true; status.hidden = true; results.hidden = true; manual.hidden = true; return;
      }
      if (draft) {
        picker.dataset.userEdited = 'true';
      }
      const recent = [...new Set(data.events.slice().reverse().filter(e => e.account_id === broker.id).map(e => e.instrument_id))];
      const items = data.instruments.filter(i => (crypto ? i.asset_type === 'crypto' : ['stock','etf'].includes(i.asset_type)) ||
        (i.listings || []).some(l => l?.exchange === 'manual'));
      const catalog = items.flatMap(item => {
        const rows = (item.listings || []).filter(r => r && typeof r === 'object');
        return (rows.length ? rows : [{}]).map(row => ({item, instrument_id:item.id, symbol:row.ticker || row.symbol || '',
          currency:row.currency || '', provider:normalized(row.exchange) || 'manual', mic:row.mic || '', name:item.name}));
      });
      const rank = row => recent.includes(row.instrument_id) ? recent.indexOf(row.instrument_id) : recent.length;
      catalog.sort((a,b) => rank(a) - rank(b));
      let generation = 0, timer;
      function choose(row) {
        const same = draft && draft.key === selectionKey(row);
        const values = same ? draft : draft ? {quantity:draft.quantity, amount:draft.amount, byAmount:draft.byAmount, trade_date:draft.trade_date,
          note:draft.note, changedFrom:draft.currency, broker_time:draft.broker_time} : {};
        if (side.value === 'dividend') return ports.openDividend ? ports.openDividend(broker.id,row.instrument_id,row.currency) : picker.querySelector('[data-inv-action=event]').click();
        trade(broker, row, side.value, values, input.value);
      }
      manual.onclick = () => side.value === 'buy' && root.classList.contains('capital-ready')
        ? ownAsset(broker, draft, input.value, mode)
        : choose({provider:'manual', symbol:'', currency:'', name:input.value.trim()});
      function paint(rows) {
        results.replaceChildren();
        for (const row of rows) {
          const button = document.createElement('button');
          button.type = 'button'; button.className = 'record inv-picker-row';
          if (row.instrument_id) button.dataset.addInstrument = row.instrument_id;
          else button.dataset.globalSymbol = row.symbol;
          const venue = [row.mic, row.currency].filter(Boolean).join(' · ');
          button.innerHTML = `${window.AssetLogos.render(row.item || {ticker:row.symbol,asset_type:row.asset_type},{size:36})}<div class="grow"><b>${esc(row.symbol || row.name)}</b><small>${esc(row.symbol && row.name || '')}</small></div><div class="right"><small>${esc(venue)}</small></div>`;
          button.onclick = async event => {
            event.stopPropagation();
            const serial = ++generation;
            clearTimeout(timer);
            if (row.provider !== 'yahoo' || row.instrument_id && row.currency) return choose(row);
            button.disabled = true;
            try {
              const info = await request(`${urls.yahooPriceUrl}?symbol=${encodeURIComponent(row.symbol)}`);
              if (current() && serial === generation && info.symbol === row.symbol && validCurrency(info.currency)) {
                return choose({...row,currency:info.currency});
              }
            } catch (_) { /* Never turn a failed verification into an assumed listing currency. */ }
            if (current() && serial === generation) {
              status.textContent = 'Не вдалося перевірити валюту. Повторіть пошук або додайте вручну.';
              manual.hidden = false; button.disabled = false;
            }
          };
          results.append(button);
        }
      }
      function search() {
        const serial = ++generation, query = input.value.trim(), selling = side.value === 'sell';
        clearTimeout(timer);
        const local = catalog.filter(li => matchListing(li.item,li,query) && (!selling || data.positions.some(pos =>
          pos.account_id === broker.id && pos.instrument_id === li.instrument_id && (!li.currency || li.currency === pos.currency) && positive(pos.quantity))));
        paint(local);
        manual.hidden = true;
        if (!query || selling || query.length < 2) {
          status.textContent = local.length ? (query ? 'Мої активи' : 'Активи портфеля') : selling ? 'Немає активів для продажу.' : 'Введіть назву або тікер.';
          manual.hidden = selling;
          return;
        }
        status.textContent = 'Шукаємо в каталозі…';
        timer = setTimeout(async () => {
          if (!current() || generation !== serial) return;
          try {
            const reply = await request(`${crypto ? urls.binanceSearchUrl : urls.yahooSuggestUrl}?q=${encodeURIComponent(query)}`);
            if (!current() || generation !== serial) return;
            const rows = crypto ? reply.pairs : reply.matches;
            if (!Array.isArray(rows)) throw Error();
            const found = rows.filter(r => r && /^[A-Z0-9][A-Z0-9.=-]{0,19}$/.test(r.symbol) && !catalog.some(li =>
              li.symbol === r.symbol && li.provider === (crypto ? 'binance' : 'yahoo') && (!r.currency || li.currency === r.currency) && (!li.mic || !r.exchange || li.mic === r.exchange)))
              .map(r => ({symbol:r.symbol, name:r.name || r.base_asset || r.symbol, asset_type:r.asset_type,
                provider:crypto ? 'binance' : 'yahoo', currency:r.quote_asset || r.currency || '', mic:crypto ? 'Binance' : r.exchange || '', isin:r.isin}));
            paint([...local, ...found]);
            manual.hidden = selling;
            status.textContent = local.length || found.length ? 'Результати пошуку' : 'Збігів немає.';
          } catch (_) {
            if (current() && serial === generation) {
              status.textContent = 'Каталог тимчасово недоступний. Спробуйте ще раз.';
              manual.hidden = false;
            }
          }
        }, 300);
      }
      input.oninput = search;
      side.onchange = search;
      search(); input.focus({preventScroll:true});
    }
    const manualTypes = '<option value="stock">Акція</option><option value="etf">ETF</option><option value="crypto">Криптовалюта</option><option value="other">Інше</option>';
    function backButton(onBack) {
      const previous = document.createElement('button');
      previous.type = 'button'; previous.dataset.tradeBack = '';
      previous.setAttribute('aria-label','Назад'); previous.innerHTML = icon('back',22);
      previous.onclick = onBack;
      byId('invDialogTitle').before(previous);
      return previous;
    }
    function ownAsset(broker, draft, query, mode) {
      const listing = {provider:'manual', symbol:'', currency:'', name:query.trim()};
      const same = draft?.key === selectionKey(listing);
      const held = same ? draft : {};
      openDialog('Власний актив', `<form id="invOwnAsset" class="inv-form quick-trade">
        <div class="panelbody"><div class="stack">
          <label class="field"><span>Назва активу</span><input name="name" maxlength="160" placeholder="Наприклад, нерухомість" value="${esc(held.name ?? listing.name)}"></label>
          <label class="field"><span>Коротка назва</span><input name="ticker" maxlength="12" placeholder="Наприклад, HOME" value="${esc(held.ticker || '')}"></label>
          <label class="field"><span>Тип</span><select name="asset_type">${manualTypes}</select></label>
          <label class="field"><span>Поточна ціна, ${esc(held.currency || 'USD')}</span><input name="price" inputmode="decimal" placeholder="0,00" value="${esc(held.price || '')}"></label>
          <div class="info">Ціну цього активу можна оновити вручну в картці позиції.</div>
          <div class="err" role="alert"></div>
        </div></div><div class="actions"><button type="submit" class="btn wide big">Продовжити</button></div></form>`);
      const form = byId('invOwnAsset'), f = form.elements, current = captureDialog();
      f.asset_type.value = held.asset_type || 'other';
      backButton(() => {
        if (!current() || !form.isConnected) return;
        if (form.dataset.userEdited && !window.confirm('Є незбережений запис. Відкинути введене й перейти?')) return;
        add(broker.id, draft, query, mode);
      });
      form.oninput = () => {
        form.dataset.userEdited = 'true';
        form.querySelector('[role=alert]').textContent = '';
      };
      form.onsubmit = event => {
        event.preventDefault(); event.stopPropagation();
        if (!current() || !form.isConnected) return;
        const name = f.namedItem('name').value.trim(), ticker = f.ticker.value.trim().toUpperCase();
        const price = f.price.value.trim(), error = form.querySelector('[role=alert]');
        const fail = message => {
          error.textContent = message;
          error.scrollIntoView({block:'nearest'});
        };
        if (!name || !/^[A-Z0-9][A-Z0-9.-]{0,11}$/.test(ticker) || !positive(price.replace(',','.')))
          return fail('Вкажіть назву, короткий код латиницею та ціну');
        if (state().instruments.some(i => (i.listings || []).some(l => normalized(l?.ticker || l?.symbol) === normalized(ticker))))
          return fail('Такий актив є у пошуку');
        const kept = same ? draft : {quantity:draft?.quantity, amount:draft?.amount, byAmount:draft?.byAmount, trade_date:draft?.trade_date, note:draft?.note};
        trade(broker, listing, 'buy', {...kept, name, ticker, asset_type:f.asset_type.value, price, estimate:null}, query);
      };
    }
    function trade(broker, listing, kind, draft, query) {
      const buy = kind === 'buy', manual = listing.provider === 'manual' && !listing.instrument_id;
      const input = (name, caption, value, attrs = '') => `<label class="field"><span>${esc(caption)}</span><input name="${name}" value="${esc(value)}" autocomplete="off" ${attrs}></label>`;
      const currency = listing.currency || draft.currency || '';
      let byAmount = buy && Boolean(draft.byAmount);
      let conversion = buy && draft.conversion;
      const dateInput = input('trade_date','Дата',draft.trade_date ?? localDay(),`type="date" max="${localDay()}" required`);
      const manualFields = manual ? `${input('name','Назва',draft.name || listing.name,'required maxlength="160"')}
        <label class="field"><span>Тип активу</span><select required name="asset_type"><option value="">Оберіть тип</option>${manualTypes}</select></label>
        ${input('ticker','Тікер · за наявності',draft.ticker || '','maxlength="15"')}` : '';
      openDialog(buy ? 'Купівля' : 'Продаж', `<form id="invCommandForm" data-action="event" data-simple-trade="true" class="inv-form quick-trade">
        <div class="panelbody"><div class="stack">
        <div class="split"><div class="row">${window.AssetLogos.render(listing.item || {ticker:listing.symbol},{size:36})}<div class="grow"><h3>${esc(listing.symbol || listing.name)}</h3><small>${esc(listing.name)}${currency ? ' · '+esc(currency) : ''}</small></div></div><button type="button" class="link" data-reselect>Змінити</button></div>
        <div class="split sm muted"><span>${esc(account(broker.id))}</span><span data-available></span></div>
        ${manualFields}
        ${listing.currency ? '' : input('currency','Валюта',currency,'required maxlength="12" placeholder="Код валюти" autocomplete="off"')}
        <span class="inv-note" data-changed hidden></span>
        ${buy ? `<div class="field buy-value">
          <div class="tabs" role="group" aria-label="Спосіб купівлі">
            <button type="button" data-mode="quantity">Кількість</button>
            <button type="button" data-mode="amount">Сума</button>
          </div>
          <input name="quantity" aria-label="Кількість" inputmode="decimal" autocomplete="off" placeholder="0" value="${esc(draft.quantity)}">
          <div class="buy-amount"><input name="amount" aria-label="Сума" inputmode="decimal" autocomplete="off" placeholder="0,00" value="${esc(draft.amount)}"><span data-unit></span></div>
        </div>` : input('quantity','Кількість',draft.quantity,'inputmode="decimal" placeholder="0" required') + dateInput}
        <div class="quick-price">${input('price','Ціна за одиницю',draft.price,'inputmode="decimal" placeholder="0,00" required aria-describedby="quickHint"')}<div id="quickHint" role="status"></div></div>
        ${buy ? dateInput : ''}
        <details class="quick-extra" ${draft.fee_amount || draft.note || draft.broker_time ? 'open' : ''}><summary>Додатково</summary><div class="stack">
          ${input('fee_amount','Комісія',draft.fee_amount ?? '','inputmode="decimal" placeholder="0,00"')}
          ${input('fee_currency','Валюта комісії',draft.fee_currency || currency,'maxlength="12"')}
          ${input('broker_time','Час із виписки',draft.broker_time,'placeholder="2026-12-03T10:30:00+02:00"')}
          <label class="field"><span>Примітка</span><textarea name="note" rows="2" placeholder="Необов’язково">${esc(draft.note)}</textarea></label>
        </div></details></div></div>
        <div class="actions"><div data-summary role="status"></div><div id="invFormError" class="err" role="alert" hidden></div>
        <button class="btn wide big" type="submit" disabled>${buy ? 'Зберегти покупку' : 'Зберегти продаж'}</button></div>
      </form>`);
      const form = byId('invCommandForm'), f = form.elements, hint = byId('quickHint'), error = byId('invFormError');
      const submit = form.querySelector('[type=submit]'), summary = form.querySelector('[data-summary]');
      const back = form.querySelector('[data-reselect]'), changed = form.querySelector('[data-changed]');
      const current = captureDialog(), live = () => current() && form.isConnected;
      if (manual) f.asset_type.value = draft.asset_type || '';
      // A late preview can shrink the scroll pane after the browser revealed the fee.
      // Move only that pane, never the page, focus or another field being edited.
      const extraFields = form.querySelector('.quick-extra');
      function revealFee() {
        if (!live() || !extraFields.open || !root.classList.contains('capital-ready')) return;
        const pane = form.querySelector('.panelbody');
        const clipped = f.fee_amount.getBoundingClientRect().bottom - pane.getBoundingClientRect().bottom;
        if (clipped > -8) pane.scrollTop += Math.ceil(clipped + 8);
      }
      extraFields.addEventListener('toggle', revealFee);
      const code = () => listing.currency || f.currency.value.trim().toUpperCase();
      const decimal = field => field.value.trim().replace(/[\s\u00a0\u202f]/g,'').replace(',', '.');
      const short = date => `${date.slice(8)}.${date.slice(5,7)}`;
      let estimate = draft.estimate, revision = 0, timer, ready, pending = false, confirmed, locked = false;
      const snapshot = () => ({...Object.fromEntries(new FormData(form)),kind, currency:code(),key:selectionKey(listing),estimate,byAmount,conversion});
      function paintMode() {
        for (const button of form.querySelectorAll('[data-mode]')) {
          const selected = (button.dataset.mode === 'amount') === byAmount;
          button.classList.toggle('on', selected);
          button.setAttribute('aria-pressed', String(selected));
        }
        f.quantity.hidden = byAmount;
        f.quantity.required = !byAmount;
        f.amount.parentElement.hidden = !byAmount;
        f.amount.required = byAmount;
      }
      if (buy) {
        paintMode();
        for (const button of form.querySelectorAll('[data-mode]')) button.onclick = () => {
          if (locked || byAmount === (button.dataset.mode === 'amount')) return;
          const price = decimal(f.price);
          // Preserve the exact originating side across repeated switches.
          if (!conversion && positive(price)) {
            const value = byAmount ? amountUnits(decimal(f.amount), price) : orderPrincipal(decimal(f.quantity), price);
            if (value) {
              (byAmount ? f.quantity : f.amount).value = value.replace('.', ',');
              conversion = {price, fromAmount:byAmount};
            }
          }
          byAmount = !byAmount;
          paintMode();
          schedule();
        };
      }
      back.onclick = () => {
        if (!locked && live()) add(broker.id, snapshot(), query);
      };
      const previous = backButton(back.onclick);
      function showAvailable() {
        const available = form.querySelector('[data-available]');
        if (buy) {
          available.innerHTML = ports.brokerCashText(broker.id,code());
          return;
        }
        const held = state().positions?.find(p => p.account_id === broker.id &&
          p.instrument_id === listing.instrument_id && p.currency === code());
        available.textContent = held ? `Є ${String(held.quantity).replace('.',',')} од.` : '—';
      }
      showAvailable();
      function button(parent, text, action) {
        const control = document.createElement('button');
        control.type = 'button'; control.textContent = text; control.className = 'link';
        control.onclick = action; parent.append(control);
      }
      function showEstimate(q) {
        const source = q.source === 'binance_daily_close' ? 'Binance' : 'Yahoo Finance';
        hint.textContent = `Орієнтовно · закриття ${short(q.date)} · ${source}`;
      }
      let suggestion;
      function offer(q) {
        const prefix = q.status === 'previous' ? 'Останнє закриття' : 'Орієнтовно · закриття';
        hint.textContent = `${prefix} ${short(q.date)} · `;
        const value = document.createElement('span');
        value.innerHTML = tradeMoney(q.price, code());
        hint.append(value);
        button(hint, 'Підставити', () => use(q));
      }
      function use(q) {
        if (!live() || locked) return;
        estimate = {date:q.date, source:q.source, symbol:q.symbol};
        f.price.value = String(q.price).replace('.',',');
        showEstimate(estimate);
        schedule();
      }
      const quotes = quoteSession(key => request(`/app/api/investments/trade-close/?${new URLSearchParams(key)}`), q => {
        if (!live() || locked) return;
        if (['previous','exact'].includes(q.status)) {
          suggestion = q;
          if (q.status === 'exact' && !f.price.value && !manualPrice) return use(q);
          offer(q);
        } else {
          hint.textContent = 'Немає ціни за цю дату. Введіть свою';
          if (q.status === 'retry') button(hint,'Повторити', lookup);
        }
      });
      let manualPrice = false;
      function lookup() {
        suggestion = null;
        manualPrice = false;
        quotes.invalidate();
        f.price.closest('label').querySelector('span').textContent = `Ціна за одиницю${code() ? ', '+code() : ''}`;
        if (!['yahoo','binance'].includes(listing.provider) || !listing.symbol) {
          hint.textContent = 'Ціна оновлюється вручну'; return;
        }
        const date = f.trade_date.value;
        if (!day(date) || date > localDay() || !validCurrency(code())) { hint.textContent = ''; return; }
        hint.textContent = 'Шукаємо ціну закриття…';
        quotes.load({symbol:listing.symbol, provider:listing.provider, currency:code(), date,
          ...(listing.instrument_id ? {instrument_id:listing.instrument_id} : {})});
      }
      function command() {
        const price = decimal(f.price), fee = decimal(f.fee_amount) || '0';
        const useAmount = conversion ? conversion.fromAmount : byAmount;
        const amount = useAmount && decimal(f.amount);
        const quantity = useAmount ? amountUnits(amount, price) : decimal(f.quantity);
        if (useAmount && amount && price && !positive(quantity)) throw Error('Перевірте суму та ціну за одиницю.');
        const feeCurrency = f.fee_currency.value.trim().toUpperCase() || code();
        if (!quantity || !price || !f.trade_date.value || !code()) return;
        if (!day(f.trade_date.value) || f.trade_date.value > localDay()) throw Error('Перевірте дату операції.');
        if (!positive(quantity) || !positive(price)) throw Error('Кількість і ціна мають бути більшими за нуль.');
        if (!validCurrency(code()) || !validCurrency(feeCurrency) || !/^\d+(?:\.\d+)?$/.test(fee)) throw Error('Перевірте валюту та комісію.');
        const data = {kind, account_id:broker.id, quantity, price, trade_date:f.trade_date.value, currency:code(), fees:[]};
        if (useAmount) data.buy_amount = amount;
        if (positive(fee)) data.fees.push({amount:fee,currency:feeCurrency,paid_date:data.trade_date,payer:'broker',category:'broker'});
        if (f.note.value.trim()) data.note = f.note.value.trim();
        if (f.broker_time.value.trim()) data.broker_time = f.broker_time.value.trim();
        if (estimate) data.price_estimate = estimate;
        if (listing.instrument_id) data.instrument_id = listing.instrument_id;
        else if (listing.provider === 'binance') data.binance_symbol = listing.symbol;
        else {
          const name = manual ? f.name.value.trim() : listing.name;
          const ticker = manual ? f.ticker.value.trim().toUpperCase() : listing.symbol;
          const asset_type = manual ? f.asset_type.value : listing.asset_type;
          if (!name || (!manual && !ticker) || !asset_type) throw Error('Перевірте назву й тип активу.');
          data.new_instrument = {name, asset_type, ticker, currency:code(), exchange:listing.provider};
          if (listing.isin) data.new_instrument.isin = listing.isin;
        }
        return {action:'event',append_in_day:true,data};
      }
      function showTotal(cmd, gross, fees, warnings) {
        const extra = [];
        let total = String(gross);
        for (const fee of fees) {
          if (fee.currency === cmd.data.currency) total = decimalAdd(total, buy ? fee.amount : '-'+fee.amount);
          else extra.push(tradeMoney(fee.amount, fee.currency));
        }
        const info = [...fees.map(v => `Комісія ${tradeMoney(v.amount,v.currency)}`),
          esc(cmd.data.broker_time),esc(cmd.data.note)].filter(Boolean);
        const units = cmd.data.quantity;
        const rounded = cmd.data.buy_amount ? amountUnits(cmd.data.buy_amount, cmd.data.price, 8) : units;
        const quantityText = rounded !== units && positive(rounded) ? '≈ ' + rounded : units;
        summary.innerHTML = (info.length ? `<small>${info.join(' · ')}</small>` : '') +
          (byAmount ? `<div class="split" data-units><span class="muted">Кількість</span><strong>${esc(quantityText.replace('.', ','))}</strong></div>` : '') +
          `<div class="split quick-total"><span class="muted">${buy || total.startsWith('-') ? 'До сплати' : 'До отримання'}</span><h2>${tradeMoney(total.replace(/^-/,'') ,cmd.data.currency)}</h2></div>` +
          (extra.length ? `<small>Окремо до сплати: ${extra.join(', ')}</small>` : '') + warningsHTML(warnings);
        if (document.activeElement === f.fee_amount || document.activeElement === extraFields.querySelector('summary')) {
          revealFee();
        }
      }
      function fail(message) { error.hidden = false; error.textContent = message; }
      function schedule() {
        if (locked || !live()) return;
        const seq = ++revision;
        clearTimeout(timer); ready = null; submit.disabled = true; error.hidden = true;
        summary.replaceChildren();
        if (buy) form.querySelector('[data-unit]').textContent = code();
        if (conversion && decimal(f.price) !== conversion.price && positive(decimal(f.price))) conversion = null;
        let cmd;
        try { cmd = command(); } catch (e) { fail(e.message); return; }
        if (!cmd) {
          summary.innerHTML = `<div class="split quick-total"><span class="muted">${buy ? 'До сплати' : 'До отримання'}</span><h2>—</h2></div>`;
          return;
        }
        const principal = cmd.data.buy_amount || orderPrincipal(cmd.data.quantity,cmd.data.price);
        if (buy && principal) showTotal(cmd, principal, cmd.data.fees, []);
        else summary.textContent = 'Перевіряємо суму…';
        timer = setTimeout(async () => {
          if (!live() || seq !== revision) return;
          try {
            const response = await request(urls.prepareUrl,cmd);
            if (!live() || seq !== revision) return;
            const view = response.draft?.preview, replay = view?.replay?.events?.preview;
            if (!response.draft_token || !positive(replay?.gross) || replay.currency !== cmd.data.currency) throw Error('Не вдалося перевірити суму.');
            const warnings = [...new Map((view.warnings || []).map(w => [w.code,w])).values()];
            showTotal(cmd, replay.gross, replay.fees || cmd.data.fees, warnings);
            ready = {cmd, token:response.draft_token, exception:warnings.some(w => ['partial_cash_history','unconfirmed_rate_override','unsupported_corporate_action'].includes(w.code))};
            submit.disabled = false;
          } catch (e) {
            if (!live() || seq !== revision) return;
            summary.replaceChildren(); fail(e.message);
            if (e.code === 'insufficient_cash') {
              if (principal) showTotal(cmd, principal, cmd.data.fees, []);
              const shortfallCurrency = validCurrency(e.currency) ? e.currency : code();
              if (positive(e.shortfall)) {
                const amount = fundingHint(e.shortfall,shortfallCurrency);
                error.textContent = `Не вистачає ${tradeMoney(amount,shortfallCurrency)}${day(e.date) ? ' на '+short(e.date) : ''}.`;
              }
              button(error,'Поповнити', () => {
                const values = snapshot();
                openBrokerDeposit({accountId:broker.id, origin:'trade', currency:shortfallCurrency,
                  suggestedAmount:positive(e.shortfall) ? fundingHint(e.shortfall,shortfallCurrency) : '',
                  resumePurchase:() => trade(broker,listing,kind,values,query)});
              });
            } else button(error,'Повторити',schedule);
          }
        }, 220);
      }
      form.oninput = e => {
        if (locked) return;
        form.dataset.userEdited = 'true';
        if (buy && (e.target === f.amount || e.target === f.quantity)) {
          conversion = null;
          const field = e.target;
          const clean = field.value.match(/^\s*(\d*(?:[.,]\d*)?)\s*(?:\p{Sc}|[A-Za-z]+)?\s*$/u)?.[1] ?? '';
          if (clean !== field.value) field.value = clean;
          (byAmount ? f.quantity : f.amount).value = '';
        }
        if (e.target === f.price) {
          manualPrice = true;
          estimate = null;
          if (suggestion) offer(suggestion);
        } else if (e.target === f.trade_date || e.target === f.currency) {
          if (estimate || e.target === f.currency) f.price.value = '';
          estimate = null; showAvailable(); lookup();
        }
        schedule();
      };
      form.onsubmit = async e => {
        e.preventDefault(); e.stopPropagation();
        if (!live() || pending || !ready) return;
        if (!locked) {
          try { if (JSON.stringify(command()) !== JSON.stringify(ready.cmd)) return schedule(); }
          catch (_) { return schedule(); }
          if (ready.exception && !window.confirm('Є застереження. Підтверджуєте запис операції?')) return;
          locked = true; previous.disabled = true; quotes.invalidate();
          for (const el of form.elements) el.disabled = true;
        }
        pending = true; submit.disabled = true; error.hidden = true;
        try {
          if (!confirmed) confirmed = await request(urls.commitUrl,{draft_token:ready.token});
          if (!confirmed?.confirmed) throw Error();
          if (live()) await saved(confirmed, ready.cmd.data, live);
        } catch (_) {
          if (!live()) return;
          fail(confirmed?.confirmed ? 'Збережено. Не вдалося оновити позицію.' : 'Результат не підтверджено. Повторіть той самий запит, не створюйте нову операцію.');
          submit.textContent = confirmed?.confirmed ? 'Оновити позицію' : 'Повторити запит';
          submit.disabled = false;
        } finally { pending = false; }
      };
      if (draft.changedFrom && draft.changedFrom !== code()) {
        changed.hidden = false; changed.textContent = `Валюта змінилася: ${draft.changedFrom} → ${code() || 'уточніть валюту'}. Перевірте ціну та комісію.`;
      }
      if (estimate) {
        showEstimate(estimate);
        f.price.closest('label').querySelector('span').textContent += ', '+code();
      } else lookup();
      if (draft.quantity || draft.amount || draft.price) form.dataset.userEdited = 'true';
      schedule();
    }
    // Position cards must pass the exact currency to avoid selecting another listing.
    function position(accountId, instrumentId, currency, kind = 'buy') {
      if (!['buy','sell'].includes(kind)) throw Error('Невідома операція.');
      const data = state(), broker = data.accounts.find(row => row.id === accountId);
      const item = data.instruments.find(row => row.id === instrumentId);
      if (!broker || !item) return ports.chooseAccount();
      const listing = (item.listings || []).find(row => row.currency === currency);
      return trade(broker, {item,instrument_id:item.id,name:item.name,
        symbol:listing?.ticker || listing?.symbol || '', currency,
        provider:normalized(listing?.exchange) || 'manual',mic:listing?.mic || ''},kind,{},'');
    }
    return {add,reset,position};
  }
  const api = {selectionKey, matchListing, quoteSession, orderPrincipal, fundingHint, create};
  if (typeof module !== 'undefined') module.exports = api;
  else window.VydnoTrade = api;
})();
