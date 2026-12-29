/* Presentation adapted from the user-authorized vydno-capital-mobile-final-fixed.html.
 * All state/financial writes remain in investments.js and its prepare/commit services.
 * No prototype seed, localStorage portfolio, generated price history or tax formulas. */
(function () {
  'use strict';
  const parts = value => { const [whole, fraction = ''] = String(value).split('.'); return [BigInt(whole + fraction), fraction.length]; };
  const decimal = (value, scale) => { const negative = value < 0n; let text = (negative ? -value : value).toString().padStart(scale + 1, '0'); return (negative ? '-' : '') + (scale ? text.slice(0, -scale) + '.' + text.slice(-scale) : text); };
  function sum(values) { const parsed = values.map(parts), scale = Math.max(0, ...parsed.map(p => p[1])); return decimal(parsed.reduce((total, [value, n]) => total + value * 10n ** BigInt(scale - n), 0n), scale); }
  function multiply(a, b) { const x = parts(a), y = parts(b); return decimal(x[0] * y[0], x[1] + y[1]); }
  function subtract(a, b) { return sum([a, String(b).startsWith('-') ? String(b).slice(1) : '-' + b]); }
  function percentage(change, baseline) {
    const [p,ps]=parts(change), [b,bs]=parts(baseline);
    const denominator=b*10n**BigInt(ps);
    return b>0n ? decimal((p*10n**BigInt(bs)*10000n + (p<0n?-1n:1n)*(denominator/2n))/denominator,2) : null;
  }
  const isDecimal = value => value != null && /^-?\d+(?:\.\d+)?$/.test(String(value));
  function positionPerformance(row) {
    if (row.cost_currency_excludes_foreign_fees || !isDecimal(row.cost_currency) || !isDecimal(row.market_value)) {
      return {pnl:null,percent:null,tone:'unavailable'};
    }
    const pnl=subtract(row.market_value,row.cost_currency), [sign]=parts(pnl);
    return {pnl,percent:percentage(pnl,row.cost_currency),tone:sign>0n?'positive':sign<0n?'negative':'neutral'};
  }
  const dayStamp = day => /^\d{4}-\d{2}-\d{2}$/.test(day ?? '') ? Date.parse(day+'T00:00:00Z') : NaN;
  function positionDirection(row, history, asOf) {
    if (history?.status!=='available' || history.currency!==row.currency || !Array.isArray(history.points) || history.points.length<2) return null;
    const [before,last]=history.points.slice(-2), age=dayStamp(asOf)-dayStamp(last.date), gap=dayStamp(last.date)-dayStamp(before.date);
    const limit=(history.max_gap_days || (history.provider==='binance'?1:4))*86400000;
    if (!(gap>0 && gap<=limit && age>=0 && age<=limit) || !isDecimal(before.price) || !isDecimal(last.price) || parts(before.price)[0]<=0n || parts(last.price)[0]<=0n) return null;
    const change=subtract(last.price,before.price), [sign]=parts(change);
    return {tone:sign>0n?'up':sign<0n?'down':'flat',percent:percentage(change,before.price),from:before.date,to:last.date};
  }
  const PERIODS = [['1','1Д','1 день'],['7','1Т','1 тиждень'],['30','1М','1 місяць'],['90','3М','3 місяці'],['365','1Р','1 рік'],['all','Увесь час','Увесь час']];
  const LEGACY_PERIODS = [['1','1 д.','1 день'],['7','1 тиж.','1 тиждень'],['30','1 міс.','1 місяць'],['90','3 міс.','3 місяці'],['all','Увесь час','Увесь час']];
  function firstPurchaseDay(trades, end, position) {
    let first=null;
    for (const trade of trades) {
      if (trade.kind!=='buy' || typeof trade.trade_date!=='string') continue;
      if (position && (trade.account_id!==position.account_id ||
          trade.instrument_id!==position.instrument_id || trade.currency!==position.currency)) continue;
      const day=trade.trade_date.slice(0,10), time=dayStamp(day);
      if (day<=end && (!first || day<first) && Number.isFinite(time) && new Date(time).toISOString().slice(0,10)===day) first=day;
    }
    return first;
  }
  function periodBounds(period, end, custom) {
    const valid = day => Number.isFinite(dayStamp(day)) && new Date(dayStamp(day)).toISOString().slice(0,10)===day;
    if (!valid(end)) throw new RangeError('Невідома дата');
    if (period==='custom') {
      if (!valid(custom?.start) || !valid(custom?.end) || custom.start>custom.end || custom.end>end) throw new RangeError('Перевірте дати: від має бути не пізніше до, без майбутніх дат.');
      return {...custom};
    }
    if (period==='all') return {start:null,end};
    const date=new Date(dayStamp(end));
    if (['30','90','365'].includes(period)) {
      const day=date.getUTCDate(); date.setUTCDate(1);
      date.setUTCMonth(date.getUTCMonth()-({'30':1,'90':3,'365':12}[period]));
      date.setUTCDate(Math.min(day,new Date(Date.UTC(date.getUTCFullYear(),date.getUTCMonth()+1,0)).getUTCDate()));
    } else date.setUTCDate(date.getUTCDate()-(Number(period)-1));
    return {start:date.toISOString().slice(0,10),end};
  }
  function nativePriceRange(values) {
    const low=Math.min(...values),high=Math.max(...values);
    const padding=Math.max((high-low)*.12,Math.abs(high)*.01,Number.MIN_VALUE);
    return {bottom:Math.max(low>0?low*.01:0,low-padding),top:high+padding};
  }
  const positionId = r => [r.account_id,r.instrument_id,r.currency].join('|');
  const positive = value => isDecimal(value) && parts(value)[0] > 0n;
  function chartPoints(history, filter) {
    const all=history?.points ?? [];
    const first=all.findIndex(p=>[...(p.positions || []),...(p.cash_valuations || [])].some(r=>(!filter || r.account_id===filter) && Number(r.quantity??r.market_value)!==0));
    return first < 0 ? [] : all.slice(first);
  }
  function dashboardPosition(row, history, periods, period, end, firstChartDate, intraday, privatePeriods=false) {
    if (period==='1') {
      const unknown={row:{...row,cost_currency:null,cost_currency_excludes_foreign_fees:false},move:null};
      // Availability certifies complete USD history with no within-window ledger
      // changes. Daily closes and acquisition cost cannot certify this baseline.
      const baseline=intraday?.position_baselines?.[positionId(row)];
      if (intraday?.status!=='available' || intraday.currency!=='USD' || intraday.stale
          || row.currency!=='USD' || !baseline || !positive(baseline.baseline_market_value_usd)
          || !positive(row.price) || !positive(row.quantity) || !isDecimal(row.market_value)
          || !isDecimal(row.market_value_usd) || row.valuation_status==='stale' || row.quote_status==='stale') return unknown;
      if (parts(subtract(multiply(row.quantity,row.price),row.market_value))[0]!==0n
          || parts(subtract(row.market_value,row.market_value_usd))[0]!==0n) return unknown;
      const start=Date.parse(intraday.start), finish=Date.parse(intraday.end);
      const first=Date.parse(baseline.first_quote_as_of), last=Date.parse(baseline.last_quote_as_of), quote=Date.parse(row.quote_as_of);
      if (![start,finish,first,last,quote].every(Number.isFinite) || start>=finish || first>last || last>finish || quote>finish) return unknown;
      const basis=baseline.baseline_market_value_usd;
      if (baseline.status==='carried_market_closed') {
        // A certified unchanged Friday close can yield zero P&L, but is not a
        // measured intraday price move. Any different quote/value stays unknown.
        if (first!==last || last>start || finish-last>4*86400000 || quote!==last
            || parts(subtract(row.market_value,basis))[0]!==0n) return unknown;
        return {row:{...row,cost_currency:basis,cost_currency_excludes_foreign_fees:false},move:null};
      }
      if (baseline.status!=='moving' || Math.abs(first-start)>300000 || finish-last>600000
          || quote<last || quote-last>300000 || finish-quote>600000) return unknown;
      const change=subtract(row.market_value,basis), [sign]=parts(change);
      return {row:{...row,cost_currency:basis,cost_currency_excludes_foreign_fees:false},
        move:{tone:sign>0n?'up':sign<0n?'down':'flat',percent:percentage(change,basis),from:baseline.first_quote_as_of,to:row.quote_as_of}};
    }
    const window=periods?.windows?.[privatePeriods && period==='7'?'7_calendar':period];
    const start=window?.start, split=periods?.split_dates?.[row.instrument_id];
    const quoteDate=(row.valuation_date || row.quote_as_of)?.slice(0,10);
    const limit=(history?.max_gap_days || (history?.provider==='binance'?1:4))*86400000;
    const quoteAge=dayStamp(end)-dayStamp(quoteDate);
    const priced=quoteAge>=0 && quoteAge<=limit && positive(row.price) && isDecimal(row.market_value);
    const points=history?.status==='available' && history.currency===row.currency ? history.points : [];
    const before=period==='all'
      ? (firstChartDate && points.find(p=>p.date>=firstChartDate && p.date<=quoteDate))
      : (start && points.findLast(p=>p.date<=start));
    const comparisonStart=period==='all'?firstChartDate:start;
    const comparable=before && before.date<=quoteDate && positive(before.price) && !(split && split>before.date && split<=quoteDate)
      && Math.abs(dayStamp(comparisonStart)-dayStamp(before.date))<=limit;
    let move=null;
    if (priced && comparable) {
      const change=subtract(row.price,before.price), [sign]=parts(change);
      move={tone:sign>0n?'up':sign<0n?'down':'flat',percent:percentage(change,before.price),from:before.date,to:quoteDate,
        startAfterRange:before.date>comparisonStart};
    }
    if (period==='all') return {row, move};
    const bucket=window?.positions?.[positionId(row)];
    let basis=null;
    if (priced && start && quoteDate>=start && isDecimal(bucket?.new_cost) && isDecimal(bucket.opening_quantity)) {
      basis=parts(bucket.opening_quantity)[0]===0n ? bucket.new_cost
        : comparable ? sum([multiply(bucket.opening_quantity,before.price),bucket.new_cost]) : null;
    }
    return {row:{...row,cost_currency:basis,cost_currency_excludes_foreign_fees:false},move};
  }
  function customDashboardPositions(period, range, histories, filter, rates) {
    const result=new Map();
    if (!period || period.start!==range.start || period.end!==range.end) return result;
    for (const [key,lot] of Object.entries(period.positions)) {
      const [account_id,instrument_id,currency]=key.split('|');
      if ((filter && filter!==account_id) || !positive(lot.quantity)) continue;
      const history=histories?.[instrument_id+'|'+currency];
      // Exact date marks only: never silently move a custom endpoint over a gap.
      const points=history?.status==='available' && history.currency===currency
        ? history.points.filter(p=>p.date===range.start || p.date===range.end) : [];
      const price=points.find(p=>p.date===range.end)?.price;
      const value=positive(price)?multiply(lot.quantity,price):null;
      const fx=currency==='USD'?'1':rates?.[currency]?.rate;
      const row={account_id,instrument_id,currency,price,quantity:lot.quantity,valuation_date:range.end,
        market_value:value,market_value_usd:value!==null && positive(fx)?multiply(value,fx):null};
      const periods={windows:{custom:period},split_dates:period.split_dates};
      result.set(key,dashboardPosition(row,{...history,points},periods,'custom',range.end));
    }
    return result;
  }
  function historyPaths(values, x, y, floor, breakBefore=()=>false) {
    const runs=[];
    let run=null;
    values.forEach((value,i)=>{
      if (!Number.isFinite(value)) {run=null;return;}
      if (!run || breakBefore(i)) {run=[];runs.push(run);}
      run.push([x(i).toFixed(2),y(value).toFixed(2)]);
    });
    const segment=run=>run.map(([x,y],i)=>`${i?'L':'M'}${x} ${y}`).join(' ');
    return {line:runs.map(segment).join(' '),fill:runs.filter(run=>run.length>1).map(run=>`${segment(run)} L${run.at(-1)[0]} ${floor} L${run[0][0]} ${floor} Z`).join(' ')};
  }
  function ledgerMetrics(events) {
    const aggregate=(kind,key)=>{const rows=events.filter(r=>r.kind===kind);return rows.some(r=>(r.profit_currency || r.currency)!=='USD' || r[key]==null) ? null : sum(rows.map(r=>r[key]));};
    return {realized:aggregate('sell','profit_native'),dividends:aggregate('dividend','gross')};
  }
  function eventMoney(row, replay) {
    const computed = replay?.events?.[row.id] || row;
    return [computed.gross ?? computed.amount ?? null, computed.currency || row.currency];
  }
  function freshness(row, rates) {
    if (row.market_value_usd == null) return 'Оцінка недоступна · не нуль';
    const fx = row.currency !== 'USD' ? rates?.[row.currency] : null;
    return [(row.valuation_status === 'stale' ? 'Остання відома ціна · застаріла' : 'Котирування'), row.quote_as_of || 'час котирування невідомий', fx ? `FX ${fx.as_of || 'час невідомий'}${fx.stale ? ' · застарілий' : ''}` : row.currency !== 'USD' ? 'FX недоступний' : ''].filter(Boolean).join(' · ');
  }
  function openPositionMetrics(rows, rates) {
    // Current display FX is not the historical/tax cost basis.
    if(rows.some(r=>r.cost_currency==null || r.cost_currency_excludes_foreign_fees || (r.currency!=='USD' && !rates?.[r.currency]?.rate)))return {basis:null,pnl:null,percent:null};
    const basis=sum(rows.map(r=>multiply(r.cost_currency,r.currency==='USD'?'1':rates[r.currency].rate)));
    if(rows.some(r=>r.market_value_usd==null))return {basis,pnl:null,percent:null};
    const pnl=subtract(sum(rows.map(r=>r.market_value_usd)),basis);
    return {basis,pnl,percent:percentage(pnl,basis)};
  }
  function portfolioValue(positions, cash, filter) {
    const rows=[...positions,...cash].filter(r=>!filter || r.account_id===filter);
    return rows.some(r=>r.market_value_usd==null)?null:sum(rows.map(r=>r.market_value_usd));
  }
  function dashboardHistorySeries(history, periods, period, filter, intraday) {
    if (period==='1') {
      // Only timestamped, account-level intraday valuations qualify here. A
      // daily close carried over a weekend must never masquerade as 24h data.
      const unavailable='Для 1 дня немає внутрішньоденних котирувань.';
      if (intraday?.status!=='available' || !Array.isArray(intraday.points)) return {series:[],reason:unavailable};
      const start=Date.parse(intraday.start), end=Date.parse(intraday.end);
      if (!Number.isFinite(start) || !Number.isFinite(end) || start>=end) return {series:[],reason:unavailable};
      const seen=new Set();
      const series=[];
      for (const point of intraday.points) {
        const stamp=Date.parse(point.time);
        if (!Number.isFinite(stamp) || stamp<start || stamp>end || seen.has(stamp)) return {series:[],reason:unavailable};
        seen.add(stamp);
        const rows=Array.isArray(point.account_valuations) ? point.account_valuations : [];
        const selected=filter ? rows.filter(row=>row.account_id===filter) : rows;
        series.push({date:point.time,value:selected.length && selected.every(row=>isDecimal(row.market_value_usd))
          ? sum(selected.map(row=>row.market_value_usd)) : null,
          ...(point.gap_before ? {breakBefore:true} : {})});
      }
      series.sort((a,b)=>a.date.localeCompare(b.date));
      return {series,reason:unavailable};
    }
    const start=periods?.windows?.[period]?.start, end=periods?.windows?.[period]?.end;
    return {series:chartPoints(history,filter).filter(p=>(!start || p.date>=start) && (!end || p.date<=end)).map(p=>({
      date:p.date,value:portfolioValue(p.positions || [],p.cash_valuations || [],filter),
    })),reason:null};
  }
  function knownUsd(rows, incomplete=false) {
    const known=rows.map(row=>row.market_value_usd).filter(value=>value!=null);
    return known.length || (!rows.length && !incomplete) ? sum(known) : null;
  }
  function nativePositionValue(row, amount) {
    return row.market_value==null?'Немає оцінки':amount(row.market_value,row.currency);
  }
  function positionQuantity(value, type) {
    if (!isDecimal(value)) return {short:'—',exact:'—',rounded:false};
    const [whole,fraction='']=String(value).split('.');
    const digits=fraction.replace(/0+$/,'');
    const label=(w,f)=>w.replace(/\B(?=(\d{3})+(?!\d))/g,' ')+(f?','+f:'');
    const exact=label(whole,digits), scale=type==='crypto'?4:3;
    if(digits.length<=scale)return {short:exact,exact,rounded:false};
    const negative=whole.startsWith('-');
    const units=BigInt(whole.replace('-','')+digits.slice(0,scale))+(digits[scale]>='5'?1n:0n);
    if(units===0n)return {short:exact,exact,rounded:false};
    const [w,f]=decimal(negative?-units:units,scale).split('.');
    return {short:label(w,f.replace(/0+$/,'')),exact,rounded:true};
  }
  if (typeof module !== 'undefined') module.exports = {firstPurchaseDay,periodBounds,nativePriceRange,sum, multiply, subtract, eventMoney, freshness, ledgerMetrics, openPositionMetrics, portfolioValue, dashboardHistorySeries, positionPerformance, positionDirection, dashboardPosition, customDashboardPositions, historyPaths, positionQuantity};
  if (typeof document === 'undefined') return;
  const root = document.getElementById('investmentsApp');
  if (!root) return;
  const canary=Boolean(root.closest('[data-investments-capital],[data-investments-demo]'));
  if (canary) window.CapitalMetrics = Object.freeze({sum, subtract, multiply, percentage, isDecimal, positionPerformance, positionDirection, periodBounds, firstPurchaseDay, nativePriceRange, dashboardPosition, customDashboardPositions, dashboardHistorySeries, chartPoints, historyPaths, positionQuantity, openPositionMetrics, portfolioValue, eventMoney, knownUsd, freshness});
  const periodStates=new Map();
  const today=()=>current?.data.portfolio_history?.end || new Date().toLocaleDateString('en-CA');
  function periodControls(period, attribute, periods=PERIODS) {
    return `<div class="history-periods" role="group" aria-label="Період">${periods.map(([v,label,name])=>`<button type="button" ${attribute}="${v}" aria-label="${name}" aria-pressed="${period===v}">${label}</button>`).join('')}<button type="button" data-calendar aria-label="Свій період" aria-pressed="${period==='custom'}">Календар</button></div>`;
  }
  function bindCalendar(node, state, apply) {
    node.querySelector('[data-calendar]')?.addEventListener('click',()=>{
      const dialog=document.createElement('dialog');dialog.className='investment-period-dialog';
      const bounds=state.custom || {start:today(),end:today()};
      dialog.innerHTML=`<form><h3>Свій період</h3><label>Від<input name="from" type="date" required max="${today()}" value="${bounds.start}"></label><label>До<input name="to" type="date" required max="${today()}" value="${bounds.end}"></label><p role="alert"></p><div class="inv-actions"><button type="submit">Застосувати</button><button type="button" data-cancel>Скасувати</button><button type="button" data-reset>Скинути</button></div></form>`;
      document.body.append(dialog);dialog.showModal();
      dialog.addEventListener('close',()=>dialog.remove());
      dialog.querySelector('[data-cancel]').onclick=()=>dialog.close();
      dialog.querySelector('[data-reset]').onclick=()=>{dialog.close();apply('all',null);};
      dialog.querySelector('form').onsubmit=e=>{
        e.preventDefault();
        try {const custom=periodBounds('custom',today(),{start:dialog.querySelector('[name=from]').value,end:dialog.querySelector('[name=to]').value});dialog.close();apply('custom',custom);}
        catch(error){dialog.querySelector('[role=alert]').textContent=error.message;}
      };
    });
  }
  window.VydnoPeriods={periodBounds,periodControls,bindCalendar,periodStates,today};
  let current;
  let brokerDefaultsSet = false;
  const expandedBrokers=new Set(), expandedAccounts=new Set(), expandedAssets=new Set();
  const colors = ['#205c49','#477d68','#709985','#426b7b','#a38a56','#dce4de','#a8b7b4'];
  const chevron = '<svg width="14" height="14" viewBox="0 0 24 24" fill="none" stroke="currentColor"><path d="m9 5 7 7-7 7"/></svg>';
  const disclosure = '<svg class="broker-disclosure" width="16" height="16" viewBox="0 0 20 20" fill="none" stroke="currentColor" stroke-width="1.5" stroke-linecap="round" aria-hidden="true"><path d="M5 10h10"/><path class="broker-disclosure-vertical" d="M10 5v10"/></svg>';
  const plural = new Intl.PluralRules('uk');
  const countLabel = (n, words) => `${n} ${words[plural.select(n)] || words.many}`;

  const quoteCount = n => countLabel(n,{one:'котирування',few:'котирування',many:'котирувань'});
  const positionCount = n => countLabel(n,{one:'позиція',few:'позиції',many:'позицій'});
  const accountCount = n => countLabel(n,{one:'рахунок',few:'рахунки',many:'рахунків'});
  const metric = (label, value, hint, tone = '') => `<div class="metric"><div class="label">${label}</div><div class="value ${tone}">${value}</div><div class="hint">${hint}</div></div>`;
  function chart() {
    return `<div class="chart-card"><section id="mobileHistory" aria-label="Історія вартості портфеля">
      <p class="portfolio-area-heading">Вартість у часі <span>USD</span></p>
      <p class="portfolio-area-scale-note">Поповнення й виведення змінюють графік, але не відкритий P&amp;L.</p>
      <div class="portfolio-area-frame" hidden>
        <div class="portfolio-area-canvas" aria-hidden="true"></div>
        <div class="portfolio-area-gap-cursor" hidden aria-hidden="true"></div>
        <div class="portfolio-area-scrub" tabindex="0" role="slider" aria-label="Дата оцінки портфеля" aria-orientation="horizontal" aria-valuemin="0"></div>
        <output class="portfolio-area-readout" aria-live="off" hidden><span></span><strong></strong></output>
        <div class="portfolio-event-timeline" role="group" aria-label="Хронологія купівель і продажів" hidden></div>
      </div>
      <p class="portfolio-area-legend" aria-label="Позначки операцій" hidden><span><i class="portfolio-legend-tick buy" aria-hidden="true"></i>Купівля</span><span><i class="portfolio-legend-tick sell" aria-hidden="true"></i>Продаж</span></p>
      <p class="portfolio-area-empty" role="status" hidden></p>
      <button type="button" class="chart-unplotted-trades" aria-haspopup="dialog" aria-controls="portfolioTradeSheet" hidden></button>

      ${canary?periodControls(historyPeriod,'data-history-period'):`<div class="portfolio-area-ranges" role="group" aria-label="Період дашборда">${LEGACY_PERIODS.map(([v,label,name])=>`<button type="button" data-history-period="${v}" aria-label="${name}" aria-pressed="${historyPeriod===v}"><span>${label}</span></button>`).join('')}</div>`}
      <dialog id="portfolioTradeSheet" class="portfolio-trade-sheet" aria-labelledby="portfolioTradeTitle">
        <header><strong id="portfolioTradeTitle"></strong><button type="button" data-close-trade-details autofocus>Закрити</button></header>
        <div class="history-trades-detail" role="region" aria-label="Список операцій" tabindex="0"></div>
      </dialog>
    </section></div>`;
  }
  const dashboard = document.getElementById('invPortfolio');
  let historyArea;
  function disposeHistory() {historyArea?.destroy();historyArea=null;}
  function layoutDashboard() {
    const headline = dashboard?.querySelector('.dashboard-headline');
    if (!headline?.clientWidth) return;
    const measure = el => {
      if (!el) return 0;
      const probe = el.cloneNode(true);
      Object.assign(probe.style,{position:'absolute',visibility:'hidden',width:'max-content',maxWidth:'none',whiteSpace:'nowrap'});
      el.after(probe);
      const width = probe.getBoundingClientRect().width;
      probe.remove();
      return width;
    };
    const cash = dashboard.querySelector('.portfolio-cash-summary');
    cash.classList.toggle('dashboard-cash-stack', [...cash.querySelectorAll('.dashboard-money-value')].some(el => measure(el) > (cash.clientWidth - 16) / 2));
  }
  if (dashboard && typeof ResizeObserver !== 'undefined') new ResizeObserver(layoutDashboard).observe(dashboard);
  let historyPeriod = 'all';
  let historyCustom=null;
  let renderDashboardMetrics = () => {};
  function animateHistory(node) {
    if (window.matchMedia('(prefers-reduced-motion: reduce)').matches) return;
    node.querySelector('.history-plot')?.animate?.([{opacity:.4},{opacity:1}], {
      duration:230,easing:'cubic-bezier(.22,.66,.3,1)'
    });
  }
  function bindHistoryScrub(svg, selectAt) {
    let pointer;
    svg.addEventListener('pointerdown', event => {
      if (!event.isPrimary || event.button !== 0 || event.target.closest('[data-asset-trade]')) return;
      pointer = {id:event.pointerId,x:event.clientX,y:event.clientY,active:event.pointerType!=='touch'};
      selectAt(event);
    });
    svg.addEventListener('pointermove', event => {
      if (!pointer || event.pointerId !== pointer.id) return;
      if (!pointer.active) {
        const x = Math.abs(event.clientX-pointer.x), y = Math.abs(event.clientY-pointer.y);
        if (y>=7 && y>x) { pointer=undefined; return; }
        if (x<7 || x<y) return;
        pointer.active=true;
        svg.setPointerCapture?.(event.pointerId);
      }
      selectAt(event);
    });
    for (const name of ['pointerup','pointercancel','pointerleave','lostpointercapture']) {
      svg.addEventListener(name,event => {
        if (pointer?.id===event.pointerId && (name!=='pointerleave' || !svg.hasPointerCapture?.(event.pointerId))) pointer=undefined;
      });
    }
  }
  const tradeDay = event => event.trade_date.slice(0,10);
  const tradeKind = event => event.kind==='buy' ? 'Купівля' : 'Продаж';
  const chartTradeDate = day => day.split('-').reverse().join('.');
  const unplottedTrades = () => '<details class="chart-unplotted-trades" hidden><summary></summary><div class="history-trades-detail"></div></details>';

  function describeTrades(data, amount, esc, events, label, showPositionLink) {
    const instruments = new Map(data.instruments.map(item=>[item.id,item]));
    const accounts = new Map(data.accounts.map(item=>[item.id,item]));
    const positions = new Map((data.positions || []).filter(row=>positive(row.quantity)).map(row=>[positionId(row),row]));
    const valuations = new Map((data.valuations || []).map(row=>[positionId(row),row]));
    const header = label ? `<header><strong>${esc(label)}</strong><button type="button" data-close-trade-details>Закрити</button></header>` : '';
    return header + events.map(event=>{
      const item = instruments.get(event.instrument_id), account = accounts.get(event.account_id);
      const ticker = item?.listings?.[0]?.ticker || item?.name || 'Актив';
      const name = item?.name && item.name!==ticker ? ` · ${item.name}` : '';
      const key = positionId(event), position = positions.get(key), valuation = valuations.get(key);
      const price = event.price==null?'Ціна угоди невідома':`${canary?'<span class="investment-quantity-group">':''}${amount(event.quantity)} од.${canary?'</span>':''} × ${amount(event.price,event.currency)}`;
      const gross = isDecimal(event.price) && isDecimal(event.quantity) ? amount(multiply(event.quantity,event.price),event.currency) : null;
      const live = position ? `У портфелі: ${canary?'<span class="investment-quantity-group">':''}${amount(position.quantity)} од.${canary?'</span>':''}${valuation?.market_value!=null?` · ${amount(valuation.market_value,valuation.currency)}`:''}` : 'Відкритої позиції немає';
      return `<article data-chart-trade-id="${esc(event.id)}"><b>${esc(ticker+name)}</b><small>${esc(tradeKind(event)+' · '+chartTradeDate(tradeDay(event))+' · '+(account?.name || 'Рахунок'))}</small><span>${price}${gross==null?'':` · ${gross} без комісій`}</span><small>${live}</small>${showPositionLink&&position?`<button type="button" data-position="${esc(key)}">Деталі позиції</button>`:''}</article>`;
    }).join('');
  }

  function bindPortfolioHistory() {
    const node=dashboard.querySelector('#mobileHistory');
    if (!window.createVydnoPortfolioArea) {
      const status=node.querySelector('.portfolio-area-empty');
      status.hidden=false;
      status.textContent='Графік недоступний. Оновіть сторінку.';
      return;
    }
    const area=window.createVydnoPortfolioArea(node);
    historyArea=area;
    const {data,amount,esc}=current;
    const filter=document.getElementById('invAccountFilter').value;
    const points=chartPoints(data.portfolio_history,filter);
    const operations=(data.chart_trades ?? data.events).filter(event=>['buy','sell'].includes(event.kind) && (!filter || event.account_id===filter));

    const buttons=[...node.querySelectorAll('[data-history-period]')];
    if(canary) bindCalendar(node,{custom:historyCustom},(period,custom)=>{
      historyPeriod=period;historyCustom=custom;
      // Recreate controls and chart together; metric state uses the same period.
      render(current);
    });
    const draw=()=>{
      const bounds=canary?periodBounds(historyPeriod,today(),historyCustom):null;
      const start=bounds?.start || data.dashboard_periods?.windows?.[historyPeriod]?.start;
      const rangeStart=start || data.portfolio_history?.start || points[0]?.date;
      const rangeEnd=bounds?.end || data.portfolio_history?.end || points.at(-1)?.date;
      // Date-only ledger events cannot be placed at a real intraday timestamp.
      // The backend exposes a chart only when there are no such in-window writes.
      const intradayAvailable=historyPeriod==='1' && data.portfolio_intraday?.status==='available';
      const visibleTrades=intradayAvailable ? [] : operations.filter(event=>(!rangeStart || tradeDay(event)>=rangeStart) && (!rangeEnd || tradeDay(event)<=rangeEnd));
      const periods=bounds?{...data.dashboard_periods,windows:{...data.dashboard_periods?.windows,[historyPeriod]:{...data.dashboard_periods?.windows?.[historyPeriod],...bounds}}}:data.dashboard_periods;
      const {series,reason}=dashboardHistorySeries(data.portfolio_history,periods,historyPeriod,filter,data.portfolio_intraday);
      node.querySelector('.dashboard-period-dates')?.remove();
      if(historyPeriod==='custom') node.insertAdjacentHTML('beforeend',`<p class="inv-note dashboard-period-dates">${rangeStart} — ${rangeEnd}</p>`);
      const dates=new Set(series.map(p=>p.date));
      // A trade can exist without a valuation. Keep its day on the axis, never invent a mark.
      for (const day of new Set(visibleTrades.map(tradeDay))) if (!dates.has(day)) series.push({date:day,value:null});
      series.sort((a,b)=>a.date.localeCompare(b.date));
      area.update(series,amount,visibleTrades,events=>describeTrades(data,amount,esc,events,null,true),{emptyMessage:reason,period:historyPeriod});
    };
    buttons.forEach(button=>button.addEventListener('click',()=>{
      if (historyPeriod===button.dataset.historyPeriod) return;
      historyPeriod=button.dataset.historyPeriod;
      buttons.forEach(item=>item.setAttribute('aria-pressed',String(item===button)));
      if (canary) node.querySelector('[data-calendar]')?.setAttribute('aria-pressed','false');
      renderDashboardMetrics();
      draw();
    }));
    draw();
  }
  function historyGradient(id) {
    return `<linearGradient id="${id}" x1="0" y1="0" x2="0" y2="1" gradientUnits="objectBoundingBox"><stop offset="0" stop-color="currentColor" stop-opacity=".19"/><stop offset="1" stop-color="currentColor" stop-opacity=".015"/></linearGradient>`;
  }
  // Histories arrive in the authorized bootstrap. Rendering is synchronous:
  // no in-flight A response can overwrite a later B selection.
  window.renderAssetPriceHistory = function (node, {data, instrumentId, accountId, currency, amount, esc, loadSession, initialPeriod='all'}) {
    const history=data.asset_price_histories?.[instrumentId+'|'+currency];
    const instrument=data.instruments.find(row=>row.id===instrumentId);
    const trades=(data.chart_trades || []).filter(e=>e.account_id===accountId && e.instrument_id===instrumentId && e.currency===currency && ['buy','sell'].includes(e.kind));
    const stamp=d=>Date.parse(d?.includes('T')?d:d+'T00:00:00Z');
    const markerLayer='<div class="chart-trade-layer asset-trade-markers" role="group" aria-label="Купівлі й продажі позиції"></div>';
    const tradeDetail='<div class="history-trades-detail" hidden></div>';
    const stateKey=['asset',accountId,instrumentId,currency].join('|');
    const state=canary?(periodStates.get(stateKey) || {period:initialPeriod,custom:null}):{period:initialPeriod};
    let period=state.period, session, generation=0;
    function draw() {
      const seq=++generation;
      const intraday=canary && period==='1' && session?.length>0;
      const original=history?.points || [];
      const days=[...original.map(p=>p.date),...trades.map(tradeDay)].sort();
      const end=days.at(-1);
      const asOf=canary && today();
      const purchase=canary && node.id==='assetPriceHistory' && firstPurchaseDay(trades,asOf);
      if (period==='purchase' && !purchase) period='all';
      const periods=purchase?[...PERIODS,['purchase','З моменту купівлі','З моменту купівлі']]:PERIODS;
      const bounds=period==='purchase'?{start:purchase,end:asOf}:canary?periodBounds(period,asOf,state.custom):{start:period==='all' || !end?days[0]:new Date(stamp(end)-Number(period)*86400000).toISOString().slice(0,10),end};
      const cutoff=bounds.start || days[0];
      const available=original.filter(p=>(!cutoff || p.date>=cutoff) && p.date<=bounds.end);
      const points=intraday?session:canary && period==='1'?original.filter(p=>p.date<=bounds.end).slice(-1):available;
      const operationStart=canary && period==='1' && points.length?points[0].date.slice(0,10):cutoff;
      const operationEnd=canary && period==='1' && points.length?points.at(-1).date.slice(0,10):bounds.end;
      const operations=trades.filter(e=>(!operationStart || tradeDay(e)>=operationStart) && tradeDay(e)<=operationEnd);
      if(canary) {
        state.period=period;periodStates.set(stateKey,state);
        const rows=node.closest('.inv-position-detail')?.querySelectorAll('.inv-position-history [data-event]');
        rows?.forEach(row=>{row.hidden=!operations.some(e=>e.id===row.dataset.event);});
      }
      const samples = new Map(points.map(point=>[point.date,point]));
      const missing = operations.filter(event=>!samples.has(tradeDay(event)));
      const fixedRange=canary && (period==='custom' || period==='purchase');
      const first=stamp(fixedRange?bounds.start:period==='all'?days[0]:[points[0]?.date,...operations.map(tradeDay)].filter(Boolean).sort()[0]);
      const last=stamp(fixedRange?bounds.end:canary && period==='1'?points.at(-1)?.date:end);
      const title='Ціна '+(history?.ticker || instrument?.listings?.[0]?.ticker || instrument?.name || 'актива');
      const controls=`<div class="history-periods" role="group" aria-label="Період ціни активу">${[['30','1 міс.'],['90','3 міс.'],['all','Увесь час']].map(([v,label])=>`<button type="button" data-asset-period="${v}" aria-pressed="${period===v}">${label}</button>`).join('')}</div>`;
      node.innerHTML=`<div class="asset-chart-head"><h3>Історія ціни <span>${esc(currency)}</span></h3>${canary?periodControls(period,'data-asset-period',periods):controls}</div>`;
      if(canary) {
        bindCalendar(node,state,(value,custom)=>{period=value;state.custom=custom;draw();});
        if(period==='custom') node.insertAdjacentHTML('beforeend',`<p class="inv-note">${bounds.start} — ${bounds.end}</p>`);
        if(period==='1' && loadSession && session===undefined) {
          node.insertAdjacentHTML('beforeend','<p role="status">Завантажуємо ціни сесії…</p>');
          loadSession().catch(()=>[]).then(bars=>{
            if(seq!==generation || !node.isConnected || !node.querySelector('[data-asset-period="1"][aria-pressed="true"]')) return;
            session=(bars || []).filter(p=>Number.isFinite(Date.parse(p.time)) && positive(p.price)).map(p=>({date:p.time,price:p.price}));
            draw();
          });
        } else if(intraday) {
          node.insertAdjacentHTML('beforeend','<p class="inv-note">Закриття кожні 5 хв · UTC. Угоди без точного часу — у списку.</p>');
        } else if(period==='1') {
          const previous=original.filter(p=>p.date<points[0]?.date).at(-1);
          const change=previous && points[0]?subtract(points[0].price,previous.price):null;
          node.insertAdjacentHTML('beforeend',`<p class="inv-note">Доступні лише денні ціни${points[0]?' · '+points[0].date:''}${change!=null?' · Зміна до попереднього закриття: '+esc(amount(change,currency)):''}</p>`);
        }
      }
      node.querySelectorAll('[data-asset-period]').forEach(b=>b.addEventListener('click',()=>{
        period=b.dataset.assetPeriod;session=undefined;draw();animateHistory(node);
        node.querySelector(`[data-asset-period="${period}"]`)?.focus({preventScroll:true});
      }));
      const step=intraday?300000:86400000;
      const x=d=>58+(stamp(d)-first)*290/Math.max(step,last-first);
      function addUnplottedTrades() {
        if (!missing.length) return;
        node.insertAdjacentHTML('beforeend', unplottedTrades());
        const list = node.querySelector('.chart-unplotted-trades');
        list.querySelector('summary').textContent = `Угоди без котирування (${missing.length})`;
        list.querySelector('.history-trades-detail').innerHTML = describeTrades(data,amount,esc,missing,null,false);
        list.hidden = false;
      }
      function bindTrades(y, selectDate) {
        if (!operations.length || !window.renderVydnoTradeMarkers) return;
        const layer=node.querySelector('.asset-trade-markers'), detail=node.querySelector(':scope > .history-trades-detail');
        const clear=restoreFocus=>{
          const active=layer.querySelector('[aria-expanded="true"]');
          active?.setAttribute('aria-expanded','false');detail.hidden=true;
          if(restoreFocus)active?.focus({preventScroll:true});
        };
        // The layer fills the SVG viewport (same aspect ratio as the viewBox).
        window.renderVydnoTradeMarkers(layer,operations,day=>{
          const sample = samples.get(day);
          return sample ? {x:x(day),y:y(Number(sample.price))} : null;
        },{
          attribute:'data-asset-trade',detail,width:360,height:184,
          show:({events,day,label})=>{
            selectDate(samples.get(day));
            detail.innerHTML=describeTrades(data,amount,esc,events,label,false);detail.hidden=false;
          },
        });
        detail.addEventListener('click',event=>{if(event.target.closest('[data-close-trade-details]'))clear(true);});
        for(const element of [layer,detail])element.addEventListener('keydown',event=>{
          if(event.key==='Escape' && !detail.hidden){event.preventDefault();event.stopPropagation();clear(true);}
        });
        return clear;
      }
      if(!points.length){
        node.insertAdjacentHTML('beforeend','<p role="status">За цей період немає котирувань</p>');
        addUnplottedTrades();
        return;
      }
      const values=points.map(p=>Number(p.price)),low=Math.min(...values),high=Math.max(...values);
      // Native asset prices use their observed range; portfolio value keeps zero.
      // Axis bounds are never synthesized observations.
      const {bottom,top}=canary?nativePriceRange(values):{bottom:0,top:high+Math.max((high-low)*.12,high*.01,0.000001)};
      const y=v=>149-(v-bottom)*124/(top-bottom);
      const date=d=>intraday?new Date(stamp(d)).toISOString().slice(11,16):new Date(stamp(d)).toLocaleDateString('uk-UA',{day:'2-digit',month:'2-digit',year:'2-digit',timeZone:'UTC'});
      const maxGapDays=history?.max_gap_days || (history?.provider==='binance'?1:4);
      const breaks=(a,b)=>stamp(b.date)-stamp(a.date)>(intraday?step:step*maxGapDays);
      const inGap=target=>points.some((p,i)=>i && breaks(points[i-1],p) && target>stamp(points[i-1].date)+.5*step && target<stamp(p.date)-.5*step);
      const paths=historyPaths(values,i=>x(points[i].date),y,149,i=>i>0&&breaks(points[i-1],points[i]));
      if(points.some((p,i)=>i && breaks(points[i-1],p)))node.insertAdjacentHTML('beforeend','<p class="asset-history-gap" role="status">Є пропуски даних</p>');
      const axisFirst=new Date(first).toISOString().slice(0,intraday?24:10);
      const axisEnd=new Date(last).toISOString().slice(0,intraday?24:10);
      node.insertAdjacentHTML('beforeend',`<div class="history-plot asset-price-plot"><svg class="portfolio-history" viewBox="0 0 360 184" tabindex="0" role="group" aria-label="${esc(title+' · '+currency)}"><defs>${historyGradient('asset-history-wash')}</defs><g class="history-axis"><text x="2" y="13">${esc(currency)}</text>${[top,(top+bottom)/2,bottom].map(v=>`<line x1="58" x2="348" y1="${y(v)}" y2="${y(v)}"/><text x="50" y="${y(v)+4}" text-anchor="end">${v.toLocaleString('uk-UA',{maximumSignificantDigits:5,notation:high>=100000?'compact':'standard'})}</text>`).join('')}<text x="58" y="180">${date(axisFirst)}</text>${first!==last?`<text x="348" y="180" text-anchor="end">${date(axisEnd)}</text>`:''}</g><path class="history-area" d="${paths.fill}" fill="url(#asset-history-wash)"/><path class="history-line" d="${paths.line}"/><line class="history-cursor" y1="25" y2="149" visibility="hidden"/><circle class="history-marker" r="3.5"/></svg>${markerLayer}</div><output class="history-readout" aria-live="polite"></output>${tradeDetail}`);
      const output=node.querySelector('output');
      const svg=node.querySelector('svg'), marker=svg.querySelector('.history-marker'),cursor=svg.querySelector('.history-cursor');
      output.insertAdjacentHTML('afterend', `<p id="assetHistorySamples" class="history-samples" ${canary?'hidden':''}>${quoteCount(points.length)}</p>`);
      svg.setAttribute('aria-describedby','assetHistorySamples');
      let selected=points.length-1;
      const select=(p,interactive=true)=>{
        selected=points.indexOf(p); const at=x(p.date);
        output.innerHTML=`<span>${intraday?esc(p.date.slice(0,10))+' '+date(p.date)+' UTC':date(p.date)}</span><strong>${esc(amount(p.price,currency))}</strong>`;
        marker.setAttribute('cx',at);marker.setAttribute('cy',y(Number(p.price)));marker.removeAttribute('visibility');
        cursor.setAttribute('x1',at);cursor.setAttribute('x2',at);cursor.setAttribute('visibility',interactive?'visible':'hidden');
      };
      select(points.at(-1),false);
      const clearTrades=bindTrades(y,select);
      addUnplottedTrades();
      bindHistoryScrub(svg,e=>{
        const matrix=svg.getScreenCTM();if(!matrix)return;
        const at=new DOMPoint(e.clientX,e.clientY).matrixTransform(matrix.inverse()).x;
        const target=first+Math.max(0,Math.min(1,(at-58)/290))*(last-first);
        clearTrades?.(false);
        if(target<stamp(points[0].date)-.5*step || target>stamp(points.at(-1).date)+.5*step || inGap(target)){output.textContent='Історія ціни недоступна';marker.setAttribute('visibility','hidden');cursor.setAttribute('visibility','hidden');return;}
        select(points.reduce((best,p)=>Math.abs(stamp(p.date)-target)<Math.abs(stamp(best.date)-target)?p:best));
      });
      svg.addEventListener('keydown',e=>{
        if(e.target!==svg)return;
        const keys={ArrowLeft:selected-1,ArrowRight:selected+1,Home:0,End:points.length-1};
        if(Object.hasOwn(keys,e.key)){e.preventDefault();clearTrades?.(false);select(points[Math.max(0,Math.min(points.length-1,keys[e.key]))]);}
      });
    }
    draw();
  };
  function render({data, amount, esc, normalizeSearch, matchesInstrument, isCryptoBroker, loadPeriod}) {
    current = {data, amount, esc, normalizeSearch, matchesInstrument, isCryptoBroker, loadPeriod};
    root.classList.add('vydno-mobile');
    const filter = document.getElementById('invAccountFilter').value;
    const rows = (data.valuations || []).filter(r => (!filter || r.account_id === filter) && Number(r.quantity) !== 0);
    const accounts = data.accounts.filter(r => !filter || r.id === filter);
    const inst = id => data.instruments.find(r=>r.id===id) || {name:'Невідомий актив'};
    const ticker = id => { const a=inst(id); return a.listings?.[0]?.ticker || a.name; };
    const acct = id => data.accounts.find(r=>r.id===id)?.name || 'Рахунок';
    const cryptoGroup = 'Криптоактиви';
    const brokerGroup = a => isCryptoBroker(a.broker) ? cryptoGroup : a.broker || a.name || 'Брокер';
    const accountName = a => isCryptoBroker(a.broker) && normalizeSearch(a.broker)!==normalizeSearch(cryptoGroup)
      && normalizeSearch(a.broker)!==normalizeSearch(a.name) ? `${a.name} · ${a.broker}` : a.name;
    const cash=(data.cash_valuations || []).filter(row=>!filter || row.account_id===filter);
    const partial = rows.some(r=>r.market_value_usd==null);
    const unknownCash=(data.cash_unknown_accounts || []).some(id=>!filter || id===filter);
    const partialCash=unknownCash || cash.some(row=>row.market_value_usd==null);
    const portfolioTotal=knownUsd([...rows,...cash],partialCash);
    const assetsTotal=knownUsd(rows);
    const cashTotal=knownUsd(cash,partialCash);
    const performance=openPositionMetrics(rows,data.display_rates);
    const {pnl,basis}=performance;
    const pnlText = pnl==null ? '—' : amount(pnl,'USD');
    const tone = pnl!=null && !pnl.startsWith('-') ? 'green' : '';
    const heading = (title,subtitle) => `<div class="page-title-row"><div>${subtitle ? `<span class="eyebrow">${subtitle}</span>` : ''}<h1 class="page-title">${title}</h1></div><div class="portfolio-heading-tools"><span class="pill">Активи: ${rows.length}</span></div></div>`;

    const percentLabel = value => new Intl.NumberFormat('uk-UA', {style:'percent', maximumFractionDigits:2, signDisplay:'exceptZero'}).format(Number(value)/100);
    const performanceTone=pnl=>pnl==null?'unavailable':Number(pnl)<0?'negative':Number(pnl)>0?'positive':'neutral';
    const firstChartDate=chartPoints(data.portfolio_history,filter)[0]?.date;
    let historicalWindow=null;
    let periodPending=canary && historyPeriod==='custom' && Boolean(loadPeriod);
    const dashboardPositions=()=>canary && historyPeriod==='custom'
      ? customDashboardPositions(historicalWindow,historyCustom,data.asset_price_histories,filter,data.display_rates)
      : new Map(rows.map(r=>[positionId(r),dashboardPosition(r,
      data.asset_price_histories?.[r.instrument_id+'|'+r.currency],data.dashboard_periods,historyPeriod,data.portfolio_history?.end,firstChartDate,data.portfolio_intraday,canary)]));
    const staleRates=[...new Set([...rows,...cash].map(r=>r.currency))].filter(currency=>currency!=='USD'
      && data.display_rates?.[currency]?.stale && positive(data.display_rates[currency].rate));
    const rateDate=currency=>{
      const day=data.display_rates[currency].as_of?.slice(0,10);
      return Number.isFinite(dayStamp(day))?day.split('-').reverse().join('.'):'дата невідома';
    };
    const dashboardPnl=positions=>{
      const custom=canary && historyPeriod==='custom';
      if(!rows.length && !custom)return '';
      const {pnl,percent}=positions.size ? openPositionMetrics([...positions.values()].map(value=>value.row),data.display_rates) : {pnl:null,percent:null};
      const period=((canary?PERIODS:LEGACY_PERIODS).find(([value])=>value===historyPeriod)?.[2] || 'Свій період').toLowerCase();
      const explanation=`Період: ${period}. Лише відкриті лоти, без продажів і дивідендів. Перерахунок у USD за останнім відомим курсом.`;
      const amountLabel=pnl==null?(custom && periodPending?'Рахуємо…':'—'):(staleRates.length?'≈ ':'')+(Number(pnl)>0?'+':'')+amount(pnl,'USD');
      const label=custom?'Відкритий P&L за період':'Відкритий P&L';
      return `<div class="dashboard-pnl ${performanceTone(pnl)}" data-pnl-value="${esc(pnl??'')}" title="${esc(explanation)}" aria-live="polite"><span>${label}</span><div><strong>${amountLabel}</strong>${percent==null?'':`<span class="pnl-percent">${percentLabel(percent)}</span>`}</div></div>`;
    };
    const initialPeriodPositions=dashboardPositions();
    const staleQuote=rows.some(r=>r.valuation_status==='stale' || r.quote_status==='stale');
    const excluded=[...rows,...cash].filter(r=>r.market_value_usd==null);
    const missingFx=[...new Set(excluded.filter(r=>r.usd_exclusion==='missing_fx').map(r=>`${r.currency}/USD`))];
    const quoteWarning=[missingFx.length?`Немає курсу ${missingFx.join(', ')}`:'',
      excluded.some(r=>r.usd_exclusion==='missing_price')?'Не всі активи мають ринкову ціну':'',
      excluded.some(r=>!['missing_fx','missing_price','unknown_cash'].includes(r.usd_exclusion))?'Частину вартості не враховано':'',
      staleQuote?'Є застарілі котирування':'',
      !excluded.length && !staleQuote && rows.some(r=>!Number.isFinite(Date.parse(r.quote_as_of)))?'Не всі ціни мають час котирування':''].filter(Boolean).join('. ');
    const dashMoney=(value,digitClass='')=>`<span class="dashboard-money-value ${digitClass}">${amount(value,'USD').replace(/\sUSD$/,'')}</span> <span class="dashboard-money-unit">USD</span>`;
    const assetValue=r=>r.market_value_usd!=null?dashMoney(r.market_value_usd):nativePositionValue(r,amount);
    const refresh='<button class="dashboard-refresh" type="button" data-inv-action="refresh-valuation" aria-label="Оновити оцінку" title="Оновити оцінку"><svg width="17" height="17" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.7" stroke-linecap="round" stroke-linejoin="round" aria-hidden="true"><path d="M20 11a8 8 0 1 0-2.45 5.76M20 4v7h-7"/></svg></button>';
    const hero = `<div class="hero dashboard-value">
      <div class="dashboard-headline">
        <h1 class="portfolio-total-label">${partial || partialCash?'Відома вартість портфеля':'Вартість портфеля'}${canary?' зараз':''}</h1>
        <div class="hero-number">${portfolioTotal==null?'Немає оцінки':dashMoney(portfolioTotal,'dashboard-number-digits')}</div>
        ${rows.length?refresh:''}
      </div>
      <dl class="portfolio-cash-summary"><div><dt>${partial?'Оцінені активи':'Активи'}</dt><dd>${assetsTotal==null?'—':dashMoney(assetsTotal)}</dd></div><div><dt>${partialCash?'Відомі вільні кошти':'Вільні кошти'}</dt><dd>${cashTotal==null?'—':dashMoney(cashTotal)}</dd></div></dl>
      ${unknownCash?'<p class="portfolio-cash-warning">Початкові залишки неповні</p>':''}
      ${quoteWarning?`<p class="dashboard-quote-status">${esc(quoteWarning)}</p>`:''}
      ${staleRates.length?`<p class="dashboard-quote-status dashboard-fx-status">Перераховано за останнім відомим курсом: ${esc(staleRates.map(currency=>`${currency}/USD · ${rateDate(currency)}`).join('; '))}</p>`:''}
      ${dashboardPnl(initialPeriodPositions)}
    </div>`;
    // The journal page is not a complete ledger. Don't derive lifetime totals from it.
    const metrics = `<div class="metric-grid">${metric('Собівартість',basis==null?'—':amount(basis,'USD'),'')}${metric('Результат відкритих позицій',pnlText,'',tone)}</div>`;
    const positionKey = r => esc(positionId(r));
    const presentation = (r, periodPosition) => {
      const performance=positionPerformance(periodPosition?.row ?? r);
      const move=periodPosition ? periodPosition.move : positionDirection(r,data.asset_price_histories?.[r.instrument_id+'|'+r.currency],data.portfolio_history?.end);
      const unavailableReason=periodPosition && historyPeriod!=='all'?'Недостатньо даних для P&L за цей період'
        : r.cost_currency_excludes_foreign_fees || r.cost_currency==null?'Неповна собівартість':'Немає оцінки в валюті позиції';
      const estimated=r.valuation_status==='stale' || r.quote_status==='stale';
      const value=performance.pnl==null?'—':`${performance.tone==='positive'?'+':''}${amount(performance.pnl,r.currency)}`;
      const percent=performance.percent==null?'':` <span class="position-pnl-percent">${esc(percentLabel(performance.percent))}</span>`;
      const pnl=`<span class="position-pnl" data-position-pnl="${performance.tone}" data-pnl-value="${esc(performance.pnl??'')}" title="${esc(performance.pnl==null?unavailableReason:estimated?'Відкритий P&L за останньою відомою оцінкою':'Відкритий P&L у валюті позиції')}"><small>P&L${estimated&&performance.pnl!=null?' ≈':''}</small> <strong>${esc(value)}</strong>${percent}</span>`;
      const shortStart=move?.startAfterRange?' з '+move.from.split('-').slice(1).reverse().join('.'):'';
      const motion=move?`<span class="position-move" data-move-tone="${move.tone}" data-price-change="${esc(move.percent)}" title="${esc(`Зміна ціни: ${move.from} — ${move.to}`)}">${esc(percentLabel(move.percent)+shortStart)}</span>`
        : periodPosition?'<span class="position-move" title="Недостатньо даних для зміни ціни за цей період">—</span>':'';
      return {pnl,motion,direction:move?.tone || 'unknown'};
    };
    const assetRow = r => {
      const {pnl,motion,direction}=presentation(r);
      const asset=inst(r.instrument_id), qty=positionQuantity(r.quantity,asset.asset_type);
      const units=`${qty.rounded?'≈ ':''}${esc(qty.short)} од. · ${esc(r.currency)}`;
      const quantity=`<span class="subamount" data-exact-quantity="${esc(r.quantity)}" title="${esc('Точна кількість: '+qty.exact+' од.')}">${units}</span>`;
      return `<details class="mobile-asset-fold" data-position-key="${positionKey(r)}" data-position-direction="${direction}" ${expandedAssets.has(positionId(r))?'open':''}><summary>${window.AssetLogos.render(asset,{size:34})}<span class="asset-info"><strong>${esc(ticker(r.instrument_id))}</strong><span class="small">${esc(asset.name)}</span><span class="asset-meta">${quantity}${motion}</span></span><span class="asset-amount"><strong>${r.market_value_usd!=null?amount(r.market_value_usd,'USD'):assetValue(r)}</strong>${pnl}</span></summary><div class="mobile-asset-open"><div>Рахунок: ${esc(acct(r.account_id))}</div><div>Кількість: ${esc(qty.exact)} од.</div><div>Ціна: ${r.price==null?'Немає оцінки':amount(r.price,r.currency)}<small class="asset-quote-note">${esc(freshness(r,data.display_rates))}</small></div><div>Собівартість: ${r.cost_currency_excludes_foreign_fees?'Неповна':r.cost_currency==null?'Невідома':amount(r.cost_currency,r.currency)}</div><button type="button" class="ghost-action" data-position="${positionKey(r)}">Деталі та графік</button></div></details>`;
    };
    const ranked = [...rows].sort((a,b)=>Number(b.market_value_usd || 0)-Number(a.market_value_usd || 0));
    const events = data.events.filter(r=>!filter || r.account_id===filter || r.destination_account_id===filter).slice().sort((a,b)=>b.trade_date.localeCompare(a.trade_date)).slice(0,4);
    const kinds = {buy:'Купівля',sell:'Продаж',dividend:'Дивіденд',deposit:'Поповнення',withdrawal:'Виведення',cash_transfer:'Переказ'};
    const recent = events.map(r=>`<button type="button" class="activity-row mobile-activity" data-event="${esc(r.id)}">${r.instrument_id?window.AssetLogos.render(inst(r.instrument_id),{size:34}):'<span class="activity-icon">↔</span>'}<span class="activity-main"><strong>${esc(r.instrument_id?ticker(r.instrument_id):acct(r.account_id))}</strong><span>${esc(kinds[r.kind] || r.kind)} · ${esc(r.trade_date)}</span></span><span class="activity-money"><strong>${eventMoney(r,data.replay)[0] == null ? 'Сума недоступна' : amount(...eventMoney(r,data.replay))}</strong><small>${esc(acct(r.account_id))}</small></span>${chevron}</button>`).join('');
    const barRows=[...rows].sort((a,b)=>a.market_value_usd==null?b.market_value_usd==null?0:1:b.market_value_usd==null?-1:Number(b.market_value_usd)-Number(a.market_value_usd));
    const previewLimit=5;
    const assetItems=(items,positions)=>items.map(r=>{
      const name=inst(r.instrument_id).name, symbol=ticker(r.instrument_id);
      const missing=canary && historyPeriod==='custom' ? {row:{cost_currency:null},move:null} : null;
      const {pnl,motion,direction}=presentation(r,positions.get(positionId(r)) || missing), descriptionId=`dashboard-position-${positionKey(r)}`;
      const priceMove = motion.replace(/(<span class="position-move"[^>]*>)/, '$1<span class="position-price-label">Ціна </span>');
      return `<li data-asset-bar="${positionKey(r)}" data-position-direction="${direction}" data-value-usd="${r.market_value_usd==null?'':esc(r.market_value_usd)}">
        <button type="button" class="asset-bar-button" data-position="${positionKey(r)}" aria-label="${esc('Деталі позиції '+symbol)}" aria-describedby="${descriptionId}">
          <span class="asset-bar-label">${window.AssetLogos.render(inst(r.instrument_id),{size:36})}<span class="dashboard-asset-name"><strong>${esc(symbol)}</strong>${name!==symbol?`<small>${esc(name)}</small>`:''}${priceMove}</span><span class="dashboard-asset-value" id="${descriptionId}"><span>${assetValue(r)}</span>${pnl}</span>${chevron}</span>
        </button>
      </li>`;
    }).join('');
    const assetBars=(positions,moreOpen)=>`<section class="card dashboard-assets" aria-labelledby="dashboardAssetsTitle">
      <div class="dashboard-positions-head"><h2 id="dashboardAssetsTitle" class="card-title">Позиції (${barRows.length})</h2></div>
      ${barRows.length?`<ul class="asset-bars">${assetItems(barRows.slice(0,previewLimit),positions)}</ul>`:'<div class="empty">Активів немає</div>'}
      ${barRows.length>previewLimit?`<details class="dashboard-assets-more" ${moreOpen?'open':''}><summary><span class="show-more">Інші позиції (${barRows.length-previewLimit})</span><span class="show-less">Згорнути список</span></summary><ul class="asset-bars">${assetItems(barRows.slice(previewLimit),positions)}</ul></details>`:''}
    </section>`;
    const moreOpen=dashboard.querySelector('.dashboard-assets-more')?.open;
    disposeHistory();
    dashboard.innerHTML = `<div class="page"><section class="card dashboard-composition">${hero}${chart()}</section>${assetBars(initialPeriodPositions,moreOpen)}</div>`;
    renderDashboardMetrics=()=>{
      const positions=dashboardPositions(), pnl=dashboard.querySelector('.dashboard-pnl');
      if(pnl)pnl.outerHTML=dashboardPnl(positions);
      else dashboard.querySelector('.dashboard-value').insertAdjacentHTML('beforeend',dashboardPnl(positions));
      dashboard.querySelector('.dashboard-assets').outerHTML=assetBars(positions,dashboard.querySelector('.dashboard-assets-more')?.open);
    };
    if (periodPending) {
      const owner=current, range=historyCustom;
      loadPeriod(range).catch(()=>null).then(result=>{
        if (current!==owner || historyPeriod!=='custom' || historyCustom!==range) return;
        historicalWindow=result;
        periodPending=false;
        renderDashboardMetrics();
        if (!result) dashboard.querySelector('.dashboard-pnl')?.insertAdjacentHTML('beforeend',
          '<small>Не вдалося оновити. Виберіть період ще раз.</small>');
      });
    }
    const details = document.getElementById('invPortfolioDetails');
    const previousSearch=details.querySelector('#mobileAssetSearch');
    const restoreSearchFocus=previousSearch!=null && previousSearch===document.activeElement;
    const previousSort=details.querySelector('#mobileSort')?.value;
    details.innerHTML = `<div class="page">${heading('Портфель','')}${metrics}<div class="section-heading"><h2>Активи та рахунки</h2></div><div class="card tight"><div class="list-controls"><div class="tabs-line"><button type="button" data-mobile-view="assets" class="active">Активи</button><button type="button" data-mobile-view="accounts">Рахунки</button></div><select class="select-soft" id="mobileSort" aria-label="Сортування активів"><option value="value">За вартістю</option><option value="name">За назвою</option></select></div><label class="mobile-asset-search"><span>Знайти свій актив</span><input id="mobileAssetSearch" type="search" placeholder="Тикер, назва або брокер" autocomplete="off"></label><div id="mobileAssetCount" class="inv-note" role="status"></div><div id="mobileAssets"></div><div id="mobileAccounts" hidden>${accounts.map(a=>{const accountRows=rows.filter(r=>r.account_id===a.id);return `<button type="button" class="account-row" data-mobile-account="${esc(a.id)}"><span class="account-icon">▤</span><span class="account-info"><strong>${esc(a.name)}</strong><span>${accountRows.length} позицій</span></span><span class="account-amount"><strong>${accountRows.some(r=>r.market_value_usd==null)?'Немає повної оцінки':amount(sum(accountRows.map(r=>r.market_value_usd)),'USD')}</strong></span>${chevron}</button>`;}).join('')}</div><div class="mobile-portfolio-actions"><button type="button" class="ghost-action" data-inv-action="instrument">Новий інструмент</button><button type="button" class="ghost-action" data-inv-action="event">Записати купівлю</button></div></div><div class="section-heading"><h2>Останні операції</h2></div><div class="card tight">${recent || '<div class="empty">Операцій немає</div>'}</div></div>`;
    const searchLabel=details.querySelector('.mobile-asset-search');
    searchLabel.querySelector('span').textContent='Пошук у портфелі';
    searchLabel.querySelector('input').placeholder='Тикер або назва';
    details.querySelector('.metric-grid').before(searchLabel);
    details.querySelector('.card.tight').after(details.querySelector('.metric-grid'));
    details.querySelector('.tabs-line').remove();
    details.querySelector('.section-heading h2').textContent='Позиції за брокерами';
    details.querySelector('#mobileAccounts').remove();
    details.querySelector('.mobile-portfolio-actions').remove();
    bindPortfolioHistory();
    layoutDashboard();
    const assetSearch=document.getElementById('mobileAssetSearch');
    const assetSort=document.getElementById('mobileSort');
    if (previousSearch) assetSearch.value=previousSearch.value;
    if (previousSort) assetSort.value=previousSort;
    details.querySelector('.section-heading').append(assetSort);
    details.querySelector('.list-controls').remove();
    const drawAssets=()=>{
      const query=normalizeSearch(assetSearch.value);
      const matchingAccounts = new Set(accounts.filter(a=>normalizeSearch(accountName(a)).includes(query)).map(a=>a.id));
      const matches=ranked.filter(r=>matchesInstrument(inst(r.instrument_id),query) || matchingAccounts.has(r.account_id));
      const sorted=assetSort.value==='name'?[...matches].sort((a,b)=>ticker(a.instrument_id).localeCompare(ticker(b.instrument_id),'uk')):matches;
      const groups=new Map();
      accounts.forEach(a=>{const group=brokerGroup(a);if(!groups.has(group))groups.set(group,[]);groups.get(group).push(a);});
      if(!brokerDefaultsSet && ranked.length){
        const primary=accounts.find(a=>a.id===ranked[0].account_id);
        if(primary){expandedBrokers.add(brokerGroup(primary));expandedAccounts.add(primary.id);brokerDefaultsSet=true;}
      }
      const positionsByAccount=new Map();
      for(const row of sorted){if(!positionsByAccount.has(row.account_id))positionsByAccount.set(row.account_id,[]);positionsByAccount.get(row.account_id).push(row);}
      const accountBlock=a=>{
        const positions=positionsByAccount.get(a.id) || [];
        const content=positions.map(assetRow).join('') || '<p class="inv-note">Активів у цьому рахунку немає.</p>';
        const label=esc(accountName(a));
        return groups.get(brokerGroup(a)).length>1?`<details class="mobile-account-fold" data-account-key="${esc(a.id)}" ${query&&positions.length||expandedAccounts.has(a.id)?'open':''}><summary><strong>${label}</strong><small>${positionCount(positions.length)}</small>${disclosure}</summary>${content}</details>`:`<div class="mobile-account-single"><span>${label}</span>${content}</div>`;
      };
      const visibleGroups=[...groups].map(([broker,brokerAccounts])=>[broker,query?brokerAccounts.filter(a=>positionsByAccount.has(a.id)):brokerAccounts]).filter(([,brokerAccounts])=>brokerAccounts.length);
      const brokerBlock=([broker,brokerAccounts])=>{
        const brokerPositions=brokerAccounts.flatMap(a=>positionsByAccount.get(a.id) || []);
        const value=knownUsd(brokerPositions);
        const incomplete=brokerPositions.some(r=>r.market_value_usd==null);
        return `<details data-broker="${esc(broker)}" class="mobile-broker-fold" ${query||expandedBrokers.has(broker)?'open':''}><summary><span class="broker-name"><strong>${esc(broker)}</strong><small>${accountCount(brokerAccounts.length)} · ${positionCount(brokerPositions.length)}${!query && incomplete?' · Неповна оцінка':''}</small></span>${!query&&brokerPositions.length?`<span class="broker-value">${value==null?'—':amount(value,'USD')}</span>`:'<span></span>'}${disclosure}</summary><div class="mobile-broker-content">${brokerAccounts.map(accountBlock).join('')}</div></details>`;
      };
      document.getElementById('mobileAssets').innerHTML=visibleGroups.length?`<div id="mobileBrokers">${visibleGroups.map(brokerBlock).join('')}</div>`:query?'<div class="empty">Нічого не знайдено. Спробуйте інший тикер або назву.</div>':'<div class="empty">Поки немає брокерських рахунків</div>';
      document.getElementById('mobileAssetCount').textContent=query?`Знайдено ${sorted.length} із ${ranked.length} позицій`:'';
    };
    assetSearch.addEventListener('input',drawAssets);
    assetSort.addEventListener('change',drawAssets);
    drawAssets();
    if (restoreSearchFocus && !details.hidden) {
      assetSearch.focus({preventScroll:true});
      if (previousSearch.selectionStart!=null) assetSearch.setSelectionRange(previousSearch.selectionStart,previousSearch.selectionEnd);
    }
  }
  function renderTaxSummary() {
    if(!current || !document.getElementById('invTaxForm'))return;
    const {data,amount,esc}=current, tax=root.querySelector('[data-inv-panel="tax"]');
    let target=document.getElementById('mobileTaxSummary');
    if(!target){target=document.createElement('div');target.id='mobileTaxSummary';tax.querySelector('.page-title-row').after(target);}
    const year=document.getElementById('invTaxForm').elements.year.value;
    const events=data.events.map(r=>({...r,...data.replay?.events?.[r.id]})).filter(r=>r.trade_date?.startsWith(year)&&['sell','dividend'].includes(r.kind));
    const totals=ledgerMetrics(events);
    const money=value=>value==null ? 'Немає зведення USD' : amount(value,'USD');
    target.innerHTML=`<div class="metric-grid">${metric('Результат продажів',money(totals.realized),'')}${metric('Дивіденди',money(totals.dividends),'')}</div><div class="section-heading"><h2>Податкові події</h2></div><div class="card tight">${events.map(r=>`<button type="button" class="activity-row" data-event="${esc(r.id)}"><span>${esc(data.instruments.find(i=>i.id===r.instrument_id)?.name || r.kind)}<small class="subline">${esc(r.trade_date)} · ${r.kind==='sell'?'Продаж':'Дивіденд'}</small></span><strong>${r.kind==='sell' ? r.profit_native==null?'Немає результату':amount(r.profit_native,r.profit_currency || r.currency) : amount(r.gross,r.currency)}</strong></button>`).join('') || '<div class="empty">За вибраний рік подій немає</div>'}</div>`;

  }
  function placeAccountControls() {
    if(root.classList.contains('mobile-add-page')) return;
    const panel=[...root.querySelectorAll('[data-inv-panel]')].find(p=>!p.hidden);
    const title=panel?.querySelector('.page-title-row'), toolbar=root.querySelector('.inv-toolbar');
    if(panel?.dataset.invPanel==='portfolio' && document.getElementById('invAccountFilter').value){
      const accountFilter=document.getElementById('invAccountFilter'); accountFilter.value=''; accountFilter.dispatchEvent(new Event('change'));
    }
    if(toolbar)toolbar.hidden=panel?.dataset.invPanel!=='operations';
    if(title && toolbar && !toolbar.hidden && title.nextElementSibling!==toolbar)title.after(toolbar);
  }
  root.addEventListener('click',()=>queueMicrotask(placeAccountControls));
  function layoutPages() {
    const operations=root.querySelector('[data-inv-panel="operations"]');
    if(!operations.querySelector('.page-title')) {
      operations.classList.add('page');
      operations.insertAdjacentHTML('afterbegin','<div class="page-title-row"><h1 class="page-title">Операції</h1><button type="button" class="btn secondary small" data-mobile-csv="true">Експорт CSV</button></div>');
      const search=document.getElementById('invSearch');search.placeholder='Тикер або назва активу';search.closest('label').classList.add('searchbox');
      search.setAttribute('aria-label','Тикер або назва активу');
      const filters=operations.querySelector('.inv-filterbar');
      filters.before(search.closest('label'));
      if(!operations.querySelector('#invOperationsHeading')) {
        const heading=document.createElement('div');heading.className='inv-journal-heading';
        heading.innerHTML='<h2 id="invOperationsHeading">Історія операцій</h2>';
        const funding=operations.querySelector('#invOpenFunding');funding.textContent='Рух коштів';heading.append(funding);
        operations.querySelector('#invOperations').before(heading);
        operations.querySelector('#invOperations').setAttribute('aria-labelledby','invOperationsHeading');
      }
      search.closest('label').querySelector('span').innerHTML='<svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" stroke-width="1.8" aria-hidden="true"><circle cx="10.5" cy="10.5" r="6.5"/><path d="m16 16 4 4"/></svg>';
    }
    const tax=root.querySelector('[data-inv-panel="tax"]');
    if(document.getElementById('invTaxForm') && !tax.querySelector('.page-title')) {
      tax.classList.add('page');
      tax.insertAdjacentHTML('afterbegin','<div class="page-title-row"><h1 class="page-title">Податки</h1></div>');
      const form=document.getElementById('invTaxForm'), year=form.elements.year;
      const currentYear=new Date().getFullYear();
      year.innerHTML=[currentYear,currentYear-1].map(y=>`<option value="${y}">${y} · ${y===currentYear?'поточний':'завершений'}</option>`).join('');
      year.value=String(currentYear);
      year.classList.add('select-soft');year.setAttribute('form','invTaxForm');year.setAttribute('aria-label','Податковий рік');
      const label=year.closest('label');tax.querySelector('.page-title-row').append(year);label.remove();
      const workflow=document.createElement('section');workflow.id='mobileTaxWorkflow';workflow.className='card';
      form.before(workflow);workflow.append(form,tax.querySelector('.inv-tax-output'));
    }
  }
  root.addEventListener('vydno:investment-state',event=>{render(event.detail);layoutPages();renderTaxSummary();placeAccountControls();});
  root.addEventListener('vydno:portfolio-clearing',()=>{
    disposeHistory();
    if(canary) {
      historyPeriod='all';historyCustom=null;periodStates.clear();
      document.querySelectorAll('.investment-period-dialog').forEach(dialog=>dialog.close());
    }
  });
  document.getElementById('invTaxForm')?.elements.year.addEventListener('change',renderTaxSummary);
  root.addEventListener('toggle',event=>{
    const node=event.target;if(!(node instanceof HTMLElement))return;
    if(node.closest('#mobileAssets') && document.getElementById('mobileAssetSearch')?.value.trim())return;
    const pair=node.dataset.broker!=null?[expandedBrokers,node.dataset.broker]:node.dataset.accountKey!=null?[expandedAccounts,node.dataset.accountKey]:node.dataset.positionKey!=null?[expandedAssets,node.dataset.positionKey]:null;
    if(pair){if(node.open)pair[0].add(pair[1]);else pair[0].delete(pair[1]);}
  },true);
  root.addEventListener('click',event=>{
    const view=event.target.closest('[data-mobile-view]');
    if(view){ document.getElementById('mobileAssets').hidden=view.dataset.mobileView!=='assets'; document.getElementById('mobileAccounts').hidden=view.dataset.mobileView!=='accounts'; root.querySelectorAll('[data-mobile-view]').forEach(b=>b.classList.toggle('active',b===view)); }
    const account=event.target.closest('[data-mobile-account]');
    if(account){ const filter=document.getElementById('invAccountFilter');filter.value=account.dataset.mobileAccount;filter.dispatchEvent(new Event('change')); }
  });
  // Native form remains authoritative; the six prototype action tiles select its real kind.
  const dialog=document.getElementById('invDialog');
  const closeButton=document.getElementById('invClose');
  if (!canary) {
    closeButton.textContent='Закрити';
    closeButton.classList.replace('icon-btn','ghost-action');
  }
  dialog.addEventListener('close',()=>{root.classList.remove('mobile-add-page');});
  new MutationObserver(()=>{
    const form=document.getElementById('invCommandForm');
    if(!form?.elements.kind || form.dataset.mobileComposed)return;
    form.dataset.mobileComposed='true';
    if(form.dataset.simpleTrade==='true')return;
    form.classList.add('mobile-event-form');
    const kindLabel=form.elements.kind.closest('label');
    const advanced=document.createElement('details');advanced.className='mobile-other-kind';advanced.innerHTML='<summary>Тип операції</summary>';
    advanced.hidden=form.dataset.contextual==='true';
    kindLabel.before(advanced);advanced.append(kindLabel);
    // Keep the original inputs and kind-aware wrappers: listeners and disabled semantics survive.
    ['quantity','price'].forEach(name=>{const label=form.elements[name].closest('label');label.classList.add('mobile-half');label.querySelector('span').textContent=name==='quantity'?'Кількість':'Ціна за одиницю';});
    const extra=document.createElement('details');extra.className='mobile-event-extra';extra.innerHTML='<summary>Валюта, комісія та розрахунок</summary>';
    form.querySelector('[type="submit"]').before(extra);
    ['currency','settlement_date','fee_amount','fee_currency','fee_date','fee_payer'].forEach(name=>{const input=form.elements[name];if(!input)return;const label=input.closest('label');const owner=input.closest('[data-for-kinds]');const holder=document.createElement('div');if(owner)holder.dataset.forKinds=owner.dataset.forKinds;holder.append(label||input);extra.append(holder);});
    if(form.dataset.contextual==='true' && ['deposit','withdrawal','cash_transfer','fx'].includes(form.elements.kind.value)) {
      const currencyLabel=form.elements.currency.closest('label');
      const amountLabel=form.elements.amount.closest('label');
      if(currencyLabel && amountLabel){amountLabel.before(currencyLabel);currencyLabel.classList.add('mobile-funding-currency');}
    }
    const payer=form.elements.fee_payer;if(payer){if(!payer.closest('label')){const label=document.createElement('label');label.className='form-field';label.innerHTML='<span>Звідки списано комісію</span>';payer.before(label);label.append(payer);}payer.hidden=false;}
    form.addEventListener('invalid',event=>{if(extra.contains(event.target))extra.open=true;},true);
    const query=document.getElementById('invBinanceSearch');
    if(query){const search=document.createElement('details');search.className='mobile-pair-search';search.innerHTML='<summary>Знайти іншу криптопару Binance</summary>';query.before(search);search.append(query);}
    const instrument=form.elements.instrument_id.closest('label');instrument.style.cssText='';
    const syncAsset=()=>{if(form.elements.binance_symbol.value)instrument.querySelector('span').textContent='Актив · або виберіть інструмент';};
    form.addEventListener('click',syncAsset);
    const date=form.elements.trade_date.closest('label'),note=form.elements.note.closest('label');
    date.classList.add('mobile-date');note.classList.add('mobile-note');
    const fee=form.elements.fee_amount.closest('div');fee.classList.add('mobile-primary-fee');form.insertBefore(fee,extra);
    const types=[['buy','Купівля'],['sell','Продаж'],['opening_position','Початкова позиція'],['dividend','Дивіденд'],['deposit','Поповнення'],['withdrawal','Виведення'],['cash_transfer','Переказ']];
    const title=document.createElement('h2');title.className='mobile-form-title';title.textContent=types.find(([value])=>value===form.elements.kind.value)?.[1]||'Операція';form.prepend(title);
    form.elements.kind.addEventListener('change',()=>{title.textContent=types.find(([value])=>value===form.elements.kind.value)?.[1]||'Операція';});
  }).observe(dialog,{childList:true,subtree:true});
}());
