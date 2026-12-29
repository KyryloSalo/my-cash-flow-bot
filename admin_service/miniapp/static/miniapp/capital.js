/* CAPITAL presentation for the protected investment screen. Only consume state
 * delivered by investments.js; all financial changes stay on its preview path. */
(function () {
  'use strict';
  const root = document.getElementById('investmentsApp');
  if (!root?.closest('[data-investments-capital],[data-investments-demo]') || !window.CapitalMetrics) return;
  const readOnly = root.dataset.portfolioReadOnly === 'true';
  const writes = new Set(['add','create','manage','import','buy','sell','price','edit','delete','remove','deposit','withdrawal','refresh']);
  const M = window.CapitalMetrics;
  const styleURL = new URL(document.currentScript.src);
  styleURL.pathname = styleURL.pathname.replace(/capital\.js$/, 'capital.css');
  const host = document.createElement('vydno-capital');
  const dom = host.attachShadow({mode:'open'});
  const link = document.createElement('link');
  link.rel = 'stylesheet'; link.href = styleURL.href;
  const main = document.createElement('div'), overlay = document.createElement('div');
  main.id = 'root'; overlay.id = 'modal';
  dom.append(link, main, overlay);
  const byId = id => document.getElementById(id);
  const dialog = byId('invDialog');
  const query = sel => dom.querySelector(sel);
  let state, ports, esc, amount, chartOptions, mounted, sheetChart, view, cycle = 0, styled = false;
  const defaults = () => ({page:'home', section:0, alloc:0, order:0, category:-1, privacy:false,
    search:'', journal:'', type:'', stack:[], home:'30', asset:'30', ops:'all', dates:{}, markers:true,
    assetRanges:new Map()});
  view = defaults();
  const periodCodes = ['1','7','30','90','365','all'];
  const positionKey = row => [row.account_id,row.instrument_id,row.currency].join('|');
  const accountId = () => byId('invAccountFilter').value;
  const inAccount = row => !accountId() || row.account_id === accountId();
  const accounts = () => state.accounts.filter(row => !accountId() || row.id === accountId());
  const accountName = () => accounts().length === 1 ? accounts()[0].name : state.accounts.length ? 'Усі мої рахунки' : 'Мої портфелі';
  const instrument = id => state.instruments.find(r=>r.id===id) || {name:'Невідомий інструмент'};
  const ticker = row => {
    const item = instrument(row.instrument_id);
    const listings = (item.listings || []).filter(l=>l.currency === row.currency);
    return (listings.length === 1 && listings[0].ticker) || item.name;
  };
  const shown = value => view.privacy ? '••••' : value;
  // Quoted units can have more significant digits than a cash balance.
  const preciseQuote = value => M.isDecimal(value) && /\.\d{2}\d*[1-9]/.test(String(value));
  const quoteAmount = (value,currency) => preciseQuote(value)
    ? M.positionQuantity(value).exact+' '+currency : amount(value,currency);
  const toMoney = (value, currency='USD', signed=false, quote=false) => {
    if (!M.isDecimal(value)) return '—';
    const neg = String(value).startsWith('-');
    const symbol = currency === 'USD' ? '$' : '';
    const abs = String(value).replace(/^-/,'');
    const prefix = neg ? '−' : signed && /[1-9]/.test(abs) ? '+' : '';
    // Intl accepts exact decimal strings. Never turn the input amount into a JS float.
    const text = quote && preciseQuote(abs) ? M.positionQuantity(abs).exact
      : new Intl.NumberFormat('uk-UA', {minimumFractionDigits:2, maximumFractionDigits:2}).format(abs);
    return shown(esc(prefix + symbol + text + (symbol ? '' : ' '+currency)));
  };
  const pct = value => !M.isDecimal(value) ? '—' : shown(esc((!String(value).startsWith('-') && /[1-9]/.test(value) ? '+' : '') + String(value).replace('.',',').replace('-','−')+'%'));
  const tone = n => !M.isDecimal(n) || !/[1-9]/.test(n) ? '' : String(n).startsWith('-') ? 'down' : 'up';
  const num = n => M.isDecimal(n) ? esc(String(n).replace('.',',')) : '—';
  const day = () => state.portfolio_history?.end || ports.localDay();
  const bounds = name => M.periodBounds(view[name], day(), view.dates[name]);
  const date = value => esc(ports.dateText(value));
  const icons={home:'M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z',wallet:'M20 8H5a2 2 0 0 1 0-4h13v4 M3 6v12a2 2 0 0 0 2 2h15V8 M20 12h-5v4h5',ops:'M4 7h16l-4-4 M20 17H4l4 4',tax:'M5 21V3l3 2 4-2 4 2 3-2v18l-3-2-4 2-4-2z M9 15l6-6 M9 9h.1 M15 15h.1',plus:'M12 5v14 M5 12h14',down:'m6 9 6 6 6-6',next:'m9 6 6 6-6 6',back:'m15 6-6 6 6 6',close:'M6 6l12 12 M6 18 18 6',eye:'M2 12Q12-4 22 12Q12 28 2 12Z M15 12a3 3 0 1 0-6 0 3 3 0 1 0 6 0',hide:'M3 3l18 18 M9 5Q16 3 22 12L19 16 M5 7L2 12Q8 21 16 18',cal:'M4 5h16v16H4z M4 10h16 M8 3v4 M16 3v4 M8 14h2 M14 14h2 M8 17h2',find:'M18 10A8 8 0 1 1 2 10a8 8 0 0 1 16 0 M16 16l5 5',pie:'M10 3a9 9 0 1 0 11 11H10z M14 2v8h8a9 9 0 0 0-8-8z',sort:'M4 6h16 M6 12h12 M9 18h6',tick:'M4 12l5 5L20 6',file:'M4 3h10l6 6v12H4z M14 3v6h6 M8 13h8 M8 17h6',edit:'m4 16 12-12 4 4L8 20l-5 1z M14 6l4 4',restore:'M3 10a9 9 0 1 1 2 8 M3 4v6h6',trend:'M2 17l7-7 4 4 8-9 M15 5h6v6',cash:'M2 5h20v14H2z M15 12a3 3 0 1 0-6 0 3 3 0 1 0 6 0 M6 12h.1M18 12h.1',gear:'M4 7h9m4 0h3M4 17h3m4 0h9 M17 7a2 2 0 1 0-4 0 2 2 0 1 0 4 0M11 17a2 2 0 1 0-4 0 2 2 0 1 0 4 0',download:'M12 3v12m-5-5 5 5 5-5 M4 16v5h16v-5',more:'M5 12h.2M12 12h.2M19 12h.2'};
  function i(k,n=20){return '<svg width="'+n+'" height="'+n+'" viewBox="0 0 24 24" fill="none" stroke="currentColor" stroke-width="1.85" stroke-linejoin="round" stroke-linecap="round" aria-hidden="true"><path d="'+icons[k]+'"/></svg>'};
  function renderIdentity() {
    const source = document.querySelector('.topbar .brand');
    const target = query('header .brand');
    if (source) target.replaceChildren(...Array.from(source.children, node => node.cloneNode(true)));
    const modes = byId('appModeSwitch');
    if (!modes?.classList.contains('mode-switch') || modes.hidden) return;
    const group = query('header .capital-modes');
    for (const mode of modes.children) {
      const active = mode.dataset.appMode === 'investments';
      const button = document.createElement('button');
      button.type = 'button';
      button.textContent = mode.textContent;
      button.setAttribute('aria-pressed', String(active));
      if (!active) button.dataset.a = 'finance';
      group.append(button);
    }
  }
  function B(a,t,c='',l=''){
    if (readOnly && writes.has(a.split(':')[0])) return '';
    return '<button class="'+c+'" data-a="'+esc(a)+'" '+(l?'aria-label="'+esc(l)+'" title="'+esc(l)+'"':'')+'>'+t+'</button>'};
  const I=(a,k,l,c='icon')=>B(a,i(k),c,l),tag=t=>'<span class="tag">'+t+'</span>',gap='<div class="gap"></div>',line='<div class="line"></div>',kv=(k,v)=>'<div class="kv"><span>'+k+'</span><b>'+v+'</b></div>',info=s=>'<div class="info">'+s+'</div>',empty=s=>'<div class="empty">'+s+'</div>';
  const types=['Акції','ETF','Криптовалюта','Гроші','Інше'],colors=['#086653','#46cc9b','#8b94ef','#f2b665','#58b1d6','#e57f74','#92b868','#b58fc6'];
  const logos={MSFT:'<svg viewBox="0 0 21 21"><path fill="#f35325" d="M0 0h10v10H0z"/><path fill="#81bc06" d="M11 0h10v10H11z"/><path fill="#05a6f0" d="M0 11h10v10H0z"/><path fill="#ffba08" d="M11 11h10v10H11z"/></svg>',AAPL:'<svg viewBox="0 0 24 24"><path fill="#16211f" d="M17.4 0c.3 2-1.7 5-4.6 5.2C12.5 3 14.7.4 17.4 0M21 7c-4.6 3-3.2 8 .6 9.6-.7 2.7-3.4 7-5.6 7-1.5 0-2.1-1-4.1-1s-2.8 1-4.2 1C4 23.6.5 15.5 1.7 10.5 2.8 5.7 6.4 4.8 8.5 5.4c4.6 1.8 4 .5 7.3-.1 2-.4 3.9.2 5.2 1.7"/></svg>',BTC:'<b style="font-size:26px;transform:rotate(13deg);color:white">₿</b>','CSPX.L':'<b style="letter-spacing:-1px;font-size:19px;color:#fff">iS</b>',NVDA:'<svg viewBox="0 0 30 24"><path fill="#76b900" d="M12 0h18v24H12v-4C6 19 2 15 0 11 2 7 7 4 12 4zm0 6Q6 7 2 11q4 6 10 7v-3q-3-1-5-4 2-3 5-3zM12 4v2q6-1 11 5-5 6-11 4v3q9 2 16-7Q21 3 12 4M12 8v6l4-4 3 3q0-5-7-5"/></svg>'};
  const periods=['1Д','1Т','1М','3М','1Р','Увесь час'];
  const names={home:'Огляд',wallet:'Портфель',ops:'Операції',tax:'Податки'};
  // Preserve only a neutral destination when returning from Finance, never its data.
  let returnPage='home';
  function stats(a){return '<div class="stats">'+a.map(([t,v,c])=>'<div class="card"><span class="muted sm">'+t+'</span><b class="'+(c||'')+'">'+v+'</b></div>').join('')+'</div>'};
  function fieldSearch(id,s,ph='Назва або тікер'){return '<label class="srch">'+i('find')+'<input autocomplete="off" type="search" id="'+id+'" placeholder="'+ph+'" value="'+esc(s)+'"></label>'};
  const filters=(a,l,v)=>'<div class="filters">'+l.map(([k,t])=>B(a+':'+k,t,'filter '+(v==k?'on':''))).join('')+'</div>';
  function menu(a,icon,t,sub='',end=i('next',17)){return B(a,'<span class="recicon">'+i(icon)+'</span><div class="grow"><b>'+t+'</b>'+(sub?'<small>'+sub+'</small>':'')+'</div>'+end,'record')};

  window.CapitalIcons = Object.freeze({i});
  function logo(key, big=false) {
    const color = new Map([['BTC','#ff9615'],['CSPX.L','#151d1c'],['ETH','#e4e7fc']]).get(key) || 'white';
    const glyph = Object.hasOwn(logos,key) ? logos[key] : esc(String(key).slice(0,2));
    return `<span class="logo ${big?'large':''}" style="background:${color}">${glyph}</span>`;
  }
  function ranges(key, purchase) {
    const source = key==='funding' ? 'ops' : key;
    const name = view[source];
    const row = periods.map((label,index)=> B(`range:${key}:${index}`,label,
      (periodCodes[index]===name?'on ':'')+(index===5?'long':''))).join('');
    const range = view.dates[source];
    const since=purchase ? B('purchase','З моменту купівлі',name==='purchase'?'on':'') : '';
    const dates=name==='purchase' && purchase
      ? `<div class="purchase-dates" role="status">${date(purchase.start)} — ${date(purchase.end)}</div>` : '';
    return `<div class="ranges${purchase?' with-purchase':''}">${row}${since}${I('calendar:'+key,'cal','Свій період','cal '+(name==='custom'?'on':''))}</div>` + dates +
      (name==='custom' && range ? B('calendar:'+key,i('cal',16)+date(range.start)+' — '+date(range.end),'link wide'):'');
  }
  function tabs(mobile=false) {
    return Object.entries(names).map(([key,title],index)=>(mobile && index===2 ? B('add',i('plus',28),'add','Додати операцію'):'')+
      B('page:'+key,(mobile?i(key,22):'')+title,view.page===key?'on':'')).join('');
  }
  function model() {
    const rows = (state.valuations || []).filter(r=>inAccount(r) && M.isDecimal(r.quantity) && /[1-9]/.test(r.quantity));
    const cash = (state.cash_valuations || []).filter(inAccount);
    const unknown = (state.cash_unknown_accounts || []).some(id=>!accountId() || id===accountId());
    const partial = unknown || [...rows,...cash].some(r=>!M.isDecimal(r.market_value_usd));
    const total = M.knownUsd([...rows,...cash], partial);
    const money = M.knownUsd(cash,unknown);
    const holds = rows.map(row=>{
      const item=instrument(row.instrument_id), key=positionKey(row);
      const tag = {stock:0,equity:0,etf:1,crypto:2,cryptocurrency:2}[String(item.asset_type).toLowerCase()];
      const performance = M.positionPerformance(row);
      const move = M.positionDirection(row,state.asset_price_histories?.[row.instrument_id+'|'+row.currency],day());
      return {key,row,name:item.name,ticker:ticker(row),type:Number.isInteger(tag)?tag:4,performance,move,
        usd:row.market_value_usd, usdProfit:M.openPositionMetrics([row],state.display_rates).pnl};
    });
    return {holds, money,total, partial, open:M.openPositionMetrics(rows,state.display_rates).pnl};
  }
  let periodRequest=0, customWindow=null, loadPeriod;
  async function refreshPeriod() {
    const seq=++periodRequest, origin=state, range=view.dates.home, account=accountId();
    customWindow=null;
    if (view.home!=='custom' || !range || !loadPeriod) return;
    const result=await loadPeriod(range).catch(()=>null);
    if (seq!==periodRequest || !live() || origin!==state || account!==accountId() ||
        view.home!=='custom' || view.dates.home!==range) return;
    customWindow=result;
    // A response can land between pointerdown and click. Keep the chart and
    // its controls mounted; only the open P&L depends on the fetched lots.
    const summary=view.page==='home' && main.querySelector('.hero .delta');
    if (summary) {
      const metrics=openMetrics();
      summary.innerHTML=deltaFields('home',metrics?.pnl,metrics?.percent,'USD');
    }
  }
  function openMetrics() {
    const id=accountId(), rates=state.display_rates, histories=state.asset_price_histories;
    if (view.home==='custom') {
      const positions=M.customDashboardPositions(customWindow,view.dates.home,histories,id,rates);
      return positions.size ? M.openPositionMetrics([...positions.values()].map(p=>p.row),rates) : null;
    }
    const start=M.chartPoints(state.portfolio_history,id)[0]?.date;
    const rows=(state.valuations||[]).filter(inAccount).map(row=>M.dashboardPosition(row,
      histories?.[row.instrument_id+'|'+row.currency],state.dashboard_periods,view.home,
      day(),start,state.portfolio_intraday,true).row);
    return rows.length ? M.openPositionMetrics(rows,rates) : null;
  }
  function deltaFields(key,delta,change,currency,caption) {
    const label = caption || {'1':'за день','7':'за тиждень','30':'за місяць','90':'за 3 місяці','365':'за рік',all:'за увесь час',custom:'за період'}[view[key]];
    return `<span class="gain ${tone(delta)}">${pct(change)}</span><span class="amount ${tone(delta)}">${toMoney(delta,currency,true,key==='asset')}</span><span class="muted">${label}</span>`;
  }
  function history(key, holding, value, purchase) {
    const row=holding?.row;
    // Use the chart's bounded date window, but keep the preset separate from the calendar.
    const since=view[key]==='purchase' && purchase;
    const options = {data:state,accountId:row?.account_id || accountId(),instrumentId:row?.instrument_id || '',
      currency:row?.currency || 'USD', period:since?'custom':view[key], custom:since || view.dates[key], markers:view.markers,
      amount:row ? quoteAmount : amount, onEvent:id=>openRecord(id), loadSession:row ? ports.session(instrument(row.instrument_id),row.instrument_id,row.currency) : null};
    chartOptions=options;
    if (row && options.period==='1') {
      return '<div class="number">—</div><div class="row delta" aria-live="polite" hidden></div>'+
        '<div class="chart" aria-label="Ціна активу"></div>'+ranges(key,purchase);
    }
    const series = window.CapitalChart?.points(options) || [];
    const points = since ? series.filter(p=>M.isDecimal(p.value)) : series;
    const first = points[0]?.value, last = points.at(-1)?.value;
    // The curve includes cash flows. Deposits and withdrawals are never profit.
    const open = row ? null : openMetrics();
    const delta = row ? (points.length>1 && M.isDecimal(first) && M.isDecimal(last) ? M.subtract(last,first) : null) : open?.pnl;
    const change = row && delta!=null ? M.percentage(delta,first) : open?.percent;
    const explanation=row?'Зміна ціни':'Відкритий P&L без продажів і дивідендів, за останнім відомим курсом';
    // The headline and freshness refer to the current quote. Daily closes can lag it.
    let caption;
    if (since && delta!=null) {
      const from=points[0].date, to=points.at(-1).date;
      caption=from===since.start && to===since.end ? 'зміна ціни' : `зміна ціни за ${date(from)} — ${date(to)}`;
    }
    const detail = delta==null && row ? '' : `<div class="row delta" title="${explanation}" aria-live="polite">${deltaFields(key,delta,change,options.currency,caption)}</div>`;
    const display = view[key]==='custom' ? (points.at(-1)?.date===options.custom.end ? last : null) : value;
    return `<div class="number">${toMoney(display,options.currency,false,!!row)}</div>${detail}<div class="chart" aria-label="${row?'Ціна активу':'Зміна вартості, включно з рухом грошей'}"></div>${ranges(key,purchase)}`;
  }
  function draw(area) {
    const el=area.querySelector('.chart');
    if (!el || view.privacy) return;
    if (!window.CapitalChart) { el.textContent='Графік недоступний'; return; }
    const options=chartOptions;
    if (options.instrumentId && options.period==='1') {
      const price=area.querySelector('.number'), detail=area.querySelector('.delta');
      options.onDay=({latest,baseline,intraday})=>{
        if (!live() || view.privacy || !el.isConnected || state!==options.data) return;
        const value=latest?.value;
        price.innerHTML=toMoney(value,options.currency,false,true);
        const delta=M.isDecimal(value) && M.isDecimal(baseline)?M.subtract(value,baseline):null;
        const stamp=latest?date(latest.date.slice(0,10))+(intraday?' UTC':''):'';
        detail.hidden=!latest;
        detail.innerHTML=delta===null?stamp:deltaFields('asset',delta,M.percentage(delta,baseline),options.currency,stamp);
      };
    }
    return window.CapitalChart.mount(el,options);
  }
  function breakdown(m,mobile=false) {
    let offset=0, cir='', legend='';
    const entries = view.alloc ? m.holds.map(h=>[h.ticker,h.usd,'asset:'+h.key]) : types.flatMap((title,idx)=>{
      const valued=m.holds.filter(h=>h.type===idx && M.isDecimal(h.usd));
      return valued.length ? [[title,M.sum(valued.map(h=>h.usd)),'category:'+idx]] : [];
    });
    entries.push(['Гроші',m.money,'broker']);
    const positive = entries.filter(([,amount])=>tone(amount)==='up');
    if (tone(m.total)==='up' && !entries.some(([,n])=>tone(n)==='down')) {
      for (const [idx,[title,value,action]] of positive.entries()) {
        const share=M.percentage(value,m.total), f=Number(share);
        const color=colors[view.alloc?idx%colors.length:types.indexOf(title)];
        const sep=positive.length>1?Math.min(f*.25,.85):0;
        cir+=`<circle data-a="${esc(action)}" cx="60" cy="60" r="48" pathLength="100" stroke-width="15" fill="none" stroke="${color}" stroke-dasharray="${f-sep} ${100-f+sep}" stroke-dashoffset="${-offset}"/>`;
        offset+=f;
        legend+=B(action,`<i style="background:${color}"></i><span>${esc(title)}</span><span class="muted">${toMoney(value)}</span><b>${shown(num(share))}%</b>`,'legend');
      }
    }
    const heading = B('alloc',(view.alloc?'За активами':'За типом')+i('down',16),'subbtn');
    const n=m.holds.length;
    return `<div class="split" style="margin-top:${mobile?12:0}px"><h2>${mobile?'Розподіл':'Структура'}</h2>${heading}</div>`+
      (legend?`<div class="donut"><svg viewBox="0 0 120 120">${cir}</svg><div><b>${n}</b><small>${n===1?'актив':n>1&&n<5?'активи':'активів'}</small></div></div>`+legend:empty(n?'Розподіл недоступний':'Портфель поки порожній'));
  }
  function trend(h) {
    const {row}=h;
    const history=state.asset_price_histories?.[row.instrument_id+'|'+row.currency];
    const range=M.periodBounds('7',day());
    const values=history?.status==='available' && history.currency===row.currency ? (history.points||[]).filter(p=>p.date>=range.start&&p.date<=range.end) : [];
    if (values.length<2 || values.some(p=>!M.isDecimal(p.price)||p.gap_before)) return '<span></span>';
    const prices=values.map(p=>Number(p.price)), low=Math.min(...prices), span=Math.max(...prices)-low;
    const path=prices.map((v,n)=>`${n?'L':'M'}${n*87/(prices.length-1)} ${span?26-(v-low)*24/span:14}`).join(' ');
    return `<svg class="spark" viewBox="0 0 88 28" aria-label="За тиждень"><path d="${path}" fill="none" stroke="${h.move?.tone==='down'?'#c24642':'#007c5e'}" stroke-width="2"/></svg>`;
  }
  function table(rows) {
    const items=rows.map(h=>{
      const {row,move,performance}=h, change=move?.percent, profit=performance.pnl;
      const qty=M.positionQuantity(row.quantity,instrument(row.instrument_id).asset_type);
      return B('asset:'+h.key,`<div class="row">${logo(h.ticker)}<div class="grow"><b>${esc(h.ticker)}</b><small class="truncate">${esc(h.name)}</small></div></div>${trend(h)}<span class="desk">${toMoney(row.price,row.currency)}</span><span class="desk ${tone(change)}">${pct(change)}</span><div><b>${toMoney(h.usd)}</b><small class="desktop">${shown(esc(qty.short))} од.</small><small class="mobile ${tone(change)}">${pct(change)}</small></div><div class="desk ${tone(profit)}">${toMoney(profit,row.currency,true)}<small class="${tone(profit)}">${pct(performance.percent)}</small></div>`,'asset');
    }).join('');
    return '<div class="tableheader"><span>Актив</span><span>За тиждень</span><span>Ціна</span><span>За день</span><span>Вартість</span><span>Прибуток</span></div><div>'+
      (items||empty('Активів немає<br>'+B('add',root.dataset.portfolioContext?'Додати перший актив':'Додати актив','btn light')+
        (root.dataset.portfolioContext?'<br>'+B('import','Імпортувати операції','link'):'')))+'</div>';
  }
  function home(m) {
    if (root.dataset.portfolioContext && !readOnly && !m.holds.length && !state.accounts.length) {
      return '<section class="first-asset card"><span class="first-mark" aria-hidden="true">'+i('wallet',28)+'</span>'+
        '<h2>Ваш перший портфель</h2><p>Додайте актив вручну або завантажте виписку брокера.</p>'+
        B('add','Додати перший актив','btn')+B('import','Імпортувати операції','link')+'</section>';
    }
    const toggle = [0,1].map(n=>B('section:'+n,n?'Структура':'Активи',view.section===n?'':'muted')).join('');
    return `<div class="dashboard"><div class="card hero"><div class="row label">Вартість портфеля${I('hide',view.privacy?'hide':'eye','Видимість балансу')}</div>${history('home',null,m.total)}</div><div class="card desktop">${breakdown(m)}</div></div><div class="holdings card"><div class="split"><h2 class="desktop">Мої активи</h2><div class="mobile row">${toggle}</div>${B('page:wallet','У портфель','link')}</div><div class="${view.section?'desktop':''}">${table(m.holds)}</div>${view.section?'<div class="mobile" style="display:block">'+breakdown(m,true)+'</div>':''}</div>`;
  }
  function walletRows(m) {
    const rows=m.holds.filter(h=>(view.category<0 || view.category===h.type) &&
      `${h.ticker} ${h.name} ${instrument(h.row.instrument_id).isin || ''}`.toLocaleLowerCase('uk').includes(view.search.toLocaleLowerCase('uk')));
    const field=view.order===1?'usdProfit':'usd';
    rows.sort((a,b)=>view.order===2?a.ticker.localeCompare(b.ticker,'uk'):
      a[field]==null?(b[field]==null?0:1):b[field]==null?-1:Math.sign(Number(M.subtract(b[field],a[field]))));
    return table(rows);
  }
  function wallet(m) {
    const title = accounts().length===1 ? accounts()[0].broker || accountName() : accountName();
    const money = (state.cash_valuations||[]).filter(inAccount);
    const native = [...new Set(money.map(x=>x.currency))].join(', ');
    return stats([['Вартість портфеля',toMoney(m.total)],['Відкритий прибуток',toMoney(m.open,'USD',true),tone(m.open)],['Вільні гроші',toMoney(m.money)]])+gap+
      `<div class="card"><div class="split"><div class="row"><div class="recicon">${i('wallet')}</div><div><b>${esc(title)}</b><small>${native?'Рахунок у '+esc(native):esc(accountName())}</small></div></div>${B('broker','Керувати','link')}</div></div>`+
      `<div class="holdings card"><div class="split"><h2>Активи</h2>${B('sort',i('sort',17)+['За вартістю','За прибутком','За назвою'][view.order],'subbtn')}</div>`+
      filters('cat',[[-1,'Усі'],[0,types[0]],[1,'ETF'],[2,'Крипто'],...(m.holds.some(h=>h.type===4)?[[4,'Інше']]:[])],view.category)+fieldSearch('walletSearch',view.search)+
      `<div id="wlist">${walletRows(m)}</div></div>`+gap+'<div class="card">'+menu('pick','wallet','Мої портфелі',state.accounts.length+' у списку')+menu('import','file','Імпорт угод','Завантажити виписку')+'</div>';
  }
  function record(row) {
    const [gross,currency]=M.eventMoney(row,state.replay);
    const value=gross ?? (M.isDecimal(row.quantity) && M.isDecimal(row.price) && ['buy','sell'].includes(row.kind)
      ? M.multiply(row.quantity,row.price) : null);
    const identity=row.instrument_id?ticker(row):'';
    const debit=['buy','withdrawal','fee'].includes(row.kind);
    const credit=['sell','deposit','dividend','interest'].includes(row.kind);
    const signed=debit && M.isDecimal(value) && !String(value).startsWith('-') ? '-'+value : value;
    return B('focusop:'+row.id,(identity?logo(identity):'<span class="recicon">'+i('wallet')+'</span>')+
      `<div class="grow"><b>${esc(ports.kinds[row.kind] || row.kind)}${identity?' · '+esc(identity):''}</b><small>${date(row.trade_date)}</small></div><div class="right"><b class="${credit?'up':''}">${toMoney(signed,currency,credit)}</b>${row.quantity?'<small>'+shown(esc(M.positionQuantity(row.quantity).exact))+' од.</small>':''}</div>`,'record');
  }
  const records = rows => rows.slice().sort((a,b)=>b.trade_date.localeCompare(a.trade_date)).map(record).join('') || empty('Операцій немає');
  function operations() {
    const scope=bounds('ops');
    const rows=state.events.filter(row=>(!view.type || view.type===row.kind) && (!scope.start || row.trade_date>=scope.start) && row.trade_date<=scope.end);
    const more=state.event_page?.has_more?B('more','Показати ще','link wide'):'';
    return '<div class="details"><div class="card">'+fieldSearch('opSearch',view.journal,'Тікер або тип операції')+gap+ranges('ops')+
      filters('optype',[['','Усі'],...['buy','sell','dividend','deposit','withdrawal'].map(k=>[k,ports.kinds[k]])],view.type)+
      '<div id="oplist">'+records(rows)+more+'</div></div><div class="card"><h2>Дані портфеля</h2>'+gap+
      menu('import','file','Імпорт операцій','Виписка брокера')+menu('export','download','Завантажити CSV','За вибраним рахунком')+
      menu('exportForm','file','Експорт CSV / XLSX')+menu('funding','cash','Рух коштів')+menu('manage','wallet','Керування інвестиціями')+'</div></div>';
  }
  // Annual activity is a separate read projection, never a tax job or a journal filter.
  let annual=null;
  function reportYears() {
    const now=ports.localDay().slice(0,4);
    return [...new Set([now,String(Number(now)-1),...(state.event_years || [])])]
      .filter(y=>/^\d{4}$/.test(y)).sort();
  }
  function currentReport(report) {
    return !!report && annual===report && view.page==='tax' && report.state===state &&
      report.account===accountId() && report.year===view.year;
  }
  async function fetchYear(report, next='') {
    if (report.pending || !currentReport(report)) return;
    report.pending=true;
    const page=report.page+(next==='history'?1:0), salePage=report.salePage+(next==='sales'?1:0);
    const current=()=>currentReport(report) && live();
    try {
      const result=await ports.loadYear(report.year,page,salePage,current);
      if (!currentReport(report)) return;
      if (!result) throw new Error();
      const sales=next==='sales' ? report.summary.sales.concat(result.summary.sales) :
        next==='history' ? report.summary.sales : result.summary.sales;
      const events=next==='history' ? report.events.concat(result.events) :
        next==='sales' ? report.events : result.events;
      Object.assign(report,{page,salePage,events,more:result.more,summary:{...result.summary,sales},error:false});
    } catch (_) {
      report.error=true;
    } finally {
      report.pending=false;
      if (currentReport(report)) {
        // A tab can be pressed while the report is in flight. Keep both
        // navigation bars and the year controls attached until click.
        const body = main.querySelector('[data-year-body]');
        if (body) body.innerHTML = annualBody(report);
        const panel=view.stack.at(-1);
        if (panel?.name==='fifo') {
          panel.scroll=overlay.querySelector('.panelbody')?.scrollTop || 0;
          renderPanel();
        }
      }
    }
  }
  function totalsByUnit(entries,signed=false) {
    return Object.entries(entries).map(([unit,value])=>
      value===null ? '— '+esc(unit) : toMoney(value,unit,signed)).join('<br>') || '—';
  }
  function taxes() {
    const years=reportYears();
    if(!years.includes(view.year)) view.year=ports.localDay().slice(0,4);
    if(!currentReport(annual)) {
      annual={state,account:accountId(),year:view.year,page:1,salePage:1};
      fetchYear(annual);
    }
    const header='<div class="split"><h2>Річний звіт</h2>'+filters('year',years.map(y=>[y,y]),view.year)+'</div>';
    return header+'<div data-year-body>'+annualBody(annual)+'</div>';
  }
  function annualBody(report) {
    const description=info('Скоро: розрахунок податку та декларація. Тут показано результати операцій за рік, а не суму податку.');
    const summary=report.summary;
    if (!summary) return '<div class="details"><div class="card"><h2>Операції</h2>'+description+
      (report.error?B('retryYear','Повторити завантаження','btn wide'):'<p role="status">Завантажуємо…</p>')+'</div></div>';
    const incomplete=Object.values({...summary.gains}).includes(null) || Object.values(summary.dividends).includes(null);
    const gains=Object.values(summary.gains);
    return stats([['Результат продажів · FIFO',totalsByUnit(summary.gains,true),gains.length===1?tone(gains[0]):''],
      ['Дивіденди',totalsByUnit(summary.dividends)],['Продажі',shown(summary.count)]])+
      '<div class="details"><div class="card"><h2>Операції за '+report.year+' рік</h2>'+gap+records(report.events)+
      (report.more?B('yearMore','Показати ще','link wide'):'')+'</div><div class="card stack"><h3>Розрахунок</h3>'+description+
      (incomplete?info('Неповні дані: невідома собівартість або комісії в іншій валюті. Результат не дорівнює нулю.'):'')+
      (report.error?info('Не вдалося оновити звіт. Повторіть спробу.'):'')+
      menu('fifo','file','Собівартість за FIFO','Розбір кожного продажу')+
      B('taxexport',i('download')+'Завантажити операції CSV','btn light wide')+'</div></div>';
  }
  function fifo() {
    if (!currentReport(annual) || !annual.summary) return info('Оновіть річний звіт.');
    const summary=annual.summary;
    return info('Першими списуються найдавніші покупки. Комісії враховані у вартості угод.')+gap+
      (summary.sales.map(row=>'<h3>'+esc(ticker(row))+' · '+date(row.trade_date)+'</h3>'+
        kv('Продаж після комісії',toMoney(row.net,row.currency))+kv('Собівартість',toMoney(row.cost,row.currency))+
        kv('Результат',toMoney(row.profit,row.currency,true))+
        (row.profit===null?info('Бракує даних для результату у валюті угоди. Не вважайте його нульовим.'):'')+line
      ).join('') || empty('У цьому році немає продажів'))+
      (annual.error?info('Не вдалося завантажити наступну сторінку.'):'')+
      (summary.has_more?B('saleMore','Показати ще','link wide'):'');
  }
  function render() {
    if (!state || !styled) return;
    mounted?.(); mounted=null;
    const m=model(), page=view.page;
    const header = B('page:home','vydno.capital','brand','Vydno')+'<nav class="nav">'+tabs()+'</nav><div class="controls">'+
      B('add',i('plus')+'Додати','btn')+B('settings',i('gear'),'avatar','Налаштування')+'</div>';
    const pick = B('pick','<span class="desktop">'+i('wallet',17)+'</span><span class="truncate">'+esc(accountName())+'</span>'+i('down',16),'switch');
    const title=(page==='home'?'<h1 class="desktop">Інвестиції</h1>':'<h1>'+names[page]+'</h1>')+pick+
      (page==='home'?I('hide',view.privacy?'hide':'eye','Видимість балансу','icon mobile'):'');
    const warnings=[state.scope?.type==='family'?'Сімейний портфель':null,
      readOnly?'Доступ лише для перегляду.':null,
      m.partial?'Часткова оцінка: бракує історії або курсу.':null,
      m.holds.some(h=>h.row.valuation_status==='stale')?'Застарілі котирування':null,
      ...(state.warnings || []).filter(w=>page!=='home' || w.code!=='missing_rate').map(w=>ports.warningCopy(w)[0])].filter(Boolean);
    const warning=warnings.length ? `<div role="status" class="notice">${esc([...new Set(warnings)].join(' · '))}</div>`:'';
    const focus = dom.activeElement, pos = focus?.selectionStart;
    const content = {home,wallet,ops:operations,tax:taxes}[page](m);
    main.innerHTML=`<header><div class="container top">${header}</div><div class="container"><div class="capital-modes" role="group" aria-label="Режим застосунку"></div></div></header><main class="container"><div class="head ${page}">${title}</div>${warning}${content}</main><footer>${tabs(true)}</footer>`;
    renderIdentity();
    root.classList.add('capital-ready');
    host.toggleAttribute('data-hidden', view.privacy);
    if (focus?.id==='opSearch') { const input=query('#opSearch'); input?.focus({preventScroll:true}); input?.setSelectionRange(pos,pos); }
    if (page==='home') mounted=draw(main);
    updateButtons();
  }
  function updateButtons() {
    dom.querySelectorAll('.ranges button,.filters button').forEach(b=>b.setAttribute('aria-pressed',String(b.classList.contains('on'))));
    dom.querySelectorAll('nav button.on,footer button.on').forEach(b=>b.setAttribute('aria-current','page'));
  }
  function openRecord(id) {
    push('focusop',id);
  }
  function sheet(title,body,action='',full=false) {
    return `<section class="panel ${full?'full':''}" role="dialog" tabindex="-1" aria-modal="true" aria-label="${esc(title)}"><div class="panelhead">${view.stack.length>1?I('back','back','Назад'):'<span></span>'}<h2>${esc(title)}</h2>${I('close','close','Закрити')}</div><div class="panelbody">${body}</div>${action?'<div class="actions">'+action+'</div>':''}</section>`;
  }
  const primary=(key,text)=>B(key,text,'btn wide big');
  const holding=key=>model().holds.find(h=>h.key===key);
  function asset(h) {
    const {row,ticker:key,performance}=h, total=model().total;
    // Recompute on every render: a correction or a refresh can change the first buy.
    const end=day(), start=M.firstPurchaseDay(state.chart_trades || [],end,row);
    const purchase=start ? {start,end} : null;
    if (view.asset==='purchase' && !purchase) view.asset='all';
    const scope=view.asset==='purchase' ? purchase : bounds('asset');
    const events=new Map(state.events.map(e=>[e.id,e]));
    for (const trade of state.chart_trades || []) if (!events.has(trade.id)) events.set(trade.id,trade);
    const trades=[...events.values()].filter(e=>e.instrument_id===row.instrument_id && e.account_id===row.account_id && e.currency===row.currency && (!scope.start||e.trade_date>=scope.start) && e.trade_date<=scope.end);
    const quantity=M.positionQuantity(row.quantity,instrument(row.instrument_id).asset_type);
    const ratio=total && M.isDecimal(h.usd) && !model().partial?M.percentage(h.usd,total):null;
    const body=`<div class="split"><div class="row">${logo(key,true)}<div class="grow"><h3>${esc(key)}</h3><small>${esc(h.name)} · ${esc(row.currency)}</small></div></div>${tag(types[h.type])}</div>`+gap+
      history('asset',h,row.price,purchase)+'<div class="split">'+B('markers',i(view.markers?'tick':'plus',16)+'Угоди на графіку','link')+
      `<span class="muted tiny">${esc(M.freshness(row,state.display_rates))}</span></div>`+line+'<h2>Моя позиція</h2>'+gap+
      kv('Поточна вартість',toMoney(row.market_value,row.currency))+kv('Кількість',shown(esc(quantity.exact))+' од.')+
      kv('Собівартість',toMoney(row.cost_currency,row.currency))+kv('Відкритий прибуток',`<span class="${tone(performance.pnl)}">${toMoney(performance.pnl,row.currency,true)} · ${pct(performance.percent)}</span>`)+
      kv('Частка портфеля',ratio==null?'—':shown(num(ratio)+'%'))+menu('lots:'+h.key,'wallet','Лоти')+
      menu('detail:'+h.key,'file','Деталі позиції та історія')+menu('price','edit','Оновити ціну')+line+'<h3>Операції за період</h3>'+records(trades);
    return sheet('Актив',body,'<div class="row">'+B('sell:'+h.key,'Продати','btn light big')+B('buy:'+h.key,'Купити','btn big')+'</div>',true);
  }
  function renderPanel() {
    sheetChart?.(); sheetChart=null;
    const item=view.stack.at(-1);
    main.inert=!!item;
    main.classList.toggle('dialog-open',!!item);
    host.toggleAttribute('data-modal',!!item);
    if (!item) {overlay.replaceChildren();return;}
    const {name,key}=item;
    let html;
    switch (name) {
      case 'settings': html=sheet('Налаштування','<h3>Валюта огляду</h3>'+gap+info('Оцінка портфеля у USD. Угоди — у валюті лістингу.')+line+
        menu('hide',view.privacy?'hide':'eye',view.privacy?'Показати суми':'Приховати суми')+menu('pick','wallet','Мої портфелі')+
        menu('finance','home','Фінанси')+menu('profile','gear','Профіль і налаштування')+menu('manage','edit','Керування інвестиціями')+menu('refresh','tick','Оновити оцінку'));break;
      case 'pick': html=sheet('Мої портфелі',(state.accounts.length>1?menu('select:','wallet','Усі мої рахунки','',!accountId()?i('tick'):''):'')+
        state.accounts.map(a=>menu('select:'+a.id,'wallet',esc(a.name),esc(a.broker),a.id===accountId()||state.accounts.length===1?i('tick'):'')).join(''),primary('create','Створити портфель'));break;
      case 'alloc': case 'sort': {
        const group=name==='alloc';
        html=sheet(group?'Структура':'Сортування',(group?['За типом','За активами']:['За вартістю','За прибутком','За назвою']).map((t,j)=>menu(name+'set:'+j,group?'pie':'sort',t,'',j===(group?view.alloc:view.order)?i('tick'):'')).join(''));break;
      }
      case 'broker':html=sheet('Рахунок брокера','<h3>'+esc(accountName())+'</h3>'+gap+'<small>Вільні гроші</small><div class="number">'+toMoney(model().money)+'</div>'+
        (state.cash_valuations||[]).filter(inAccount).map(c=>kv(esc(c.currency),toMoney(c.market_value,c.currency))).join('')+line+
        menu('deposit','plus','Поповнити рахунок')+menu('withdrawal','cash','Вивести гроші')+menu('funding','ops','Рух коштів')+menu('manage','edit','Керування та інтеграції'));break;
      case 'funding': {
        // The server scopes funding and journal rows together, including incoming transfers.
        const {start,end}=bounds('ops');
        const rows=(state.funding_events||[]).filter(row=>(!start || row.trade_date>=start) && row.trade_date<=end);
        html=sheet('Рух коштів',info('Поповнення й виведення коштів не є доходом.')+gap+
          ranges('funding')+records(rows)+(rows.length>=50?B('journalAll','Усі операції за період','link wide'):''),primary('manage','Керування'));
        break;
      }
      case 'calendar': {
        const range=view.dates[key==='funding'?'ops':key] || M.periodBounds('30',day());
        const field=(id,label)=>`<label class="field"><span>${label}</span><input id="${id}" type="date" value="${esc(range[id])}" max="${esc(day())}"></label>`;
        html=sheet('Свій період','<div class="stack">'+field('start','Від')+field('end','До')+'<div id="err" class="err" role="alert"></div>'+B('clearRange:'+key,'Скинути період','link')+'</div>',
          '<div class="row">'+B('back','Скасувати','btn gray big')+B('dates:'+key,'Застосувати','btn big')+'</div>');break;
      }
      case 'asset': {const row=holding(key); html=row?asset(row):sheet('Актив',empty('Оновіть позицію'));break;}
      case 'lots': {
        const h=holding(key);
        html=sheet('Лоти · '+(h?.ticker || ''),'<div role="status">Завантажуємо лоти…</div>');
        const serial=++cycle;
        ports.lots(key,item.number||1).then(({rows,page})=>{
          if (serial!==cycle||item!==view.stack.at(-1)) return;
          const content=rows.map(lot=>`<div class="record"><div class="grow"><b>${shown(esc(M.positionQuantity(lot.quantity).exact))} од.</b><small>${date(lot.acquired_date)}</small></div><div class="right"><b>${toMoney(lot.cost_currency,h.row.currency)}</b><small>${toMoney(lot.cost_uah,'UAH')}</small></div></div>`).join('');
          overlay.querySelector('.panelbody').innerHTML=(content||empty('Відкритих лотів немає.'))+
            (page.page>1?B('lotpage:'+(page.page-1),'Попередня','link'):'')+(page.has_more?B('lotpage:'+(page.page+1),'Наступна','link'):'');
        }).catch(()=>{if(serial===cycle && item===view.stack.at(-1)) overlay.querySelector('.panelbody').innerHTML=info('Оновіть позицію та спробуйте ще раз.');}); break;
      }
      case 'focusop': {
        const row=ports.eventById(key);
        if (!row) {
          html=sheet('Операція','<div role="status">Завантажуємо операцію…</div>');
          const serial=++cycle;
          const current=()=>live() && serial===cycle && item===view.stack.at(-1);
          ports.loadEvent(key,current).catch(()=>false).then(loaded=>{
            if (!current()) return;
            if (loaded) renderPanel();
            else overlay.querySelector('.panelbody').innerHTML=info('Не вдалося відкрити операцію. Оновіть журнал.');
          });
          break;
        }
        const replay=ports.replayedEvent(row), [gross,unit]=M.eventMoney(replay);
        const fees=row.fees||[], trade=['buy','sell'].includes(row.kind);
        const amount=trade && M.isDecimal(gross) ? M.sum([row.kind==='buy'?'-'+gross:gross,
          ...fees.filter(f=>f.currency===unit && M.isDecimal(f.amount)).map(f=>M.subtract('0',f.amount))]) : gross;
        const identity=row.instrument_id ? `<div class="row">${logo(ticker(row),true)}<div class="grow"><h3>${esc(ticker(row))}</h3><small>${esc(instrument(row.instrument_id).name)} · ${esc(row.currency)}</small></div></div>`
          : '<h3>'+esc(state.accounts.find(a=>a.id===row.account_id)?.name || accountName())+'</h3>';
        html=sheet(ports.kinds[row.kind]||'Операція',identity+gap+
          '<div class="number">'+toMoney(amount,unit,trade)+'</div>'+gap+kv('Дата',date(row.trade_date))+
          (row.quantity?kv('Кількість',shown(esc(M.positionQuantity(row.quantity).exact))):'')+
          (row.price?kv('Ціна',toMoney(row.price,row.currency,false,true)):'')+
          (fees.length?fees.map(f=>kv('Комісія',toMoney(f.amount,f.currency))).join(''):trade?kv('Комісія',toMoney('0',unit)):'')+
          (row.kind==='sell'?kv('Результат FIFO',toMoney(replay.profit_native,unit,true)):'')+
          (row.note?kv('Примітка',esc(row.note)):'')+menu('raw:'+key,'file','Усі реквізити'),
          '<div class="row">'+B('delete:'+key,'Видалити','btn gray big')+B('edit:'+key,'Змінити','btn big')+'</div>');break;
      }
      case 'delete':html=sheet('Видалити операцію?',info('Залишки, лоти та підсумки портфеля буде перераховано. Перевірте зміни перед підтвердженням.'),B('remove:'+key,'Перевірити видалення','btn wide big'));break;
      case 'fifo':html=sheet('Результат продажів',fifo());break;
      default:return;
    }
    overlay.innerHTML=html;
    overlay.querySelector('.panel').focus({preventScroll:true});
    if (name==='asset') sheetChart=draw(overlay);
    overlay.querySelector('.panelbody').scrollTop=item.scroll || 0;
    updateButtons();
  }
  function live() {return !!state && root.classList.contains('is-active') && !root.hasAttribute('data-inv-checking-scope');}
  function push(name,key='') {
    const status=byId('invStatus');
    if (status?.dataset.level==='info' && status.textContent==='Збережено.') ports.notice('');
    if (view.stack.length) view.stack.at(-1).scroll=overlay.querySelector('.panelbody')?.scrollTop || 0;
    const item={name,key};
    if (name==='asset') {
      const saved=view.assetRanges.get(key);
      view.asset=saved?.period || '30';
      if (saved?.dates) view.dates.asset=saved.dates;
      else delete view.dates.asset;
      item.scroll=saved?.scroll || 0;
      view.markers=true;
    }
    view.stack.push(item);
    if (view.stack.length===1) historyEntry();
    renderPanel();
  }
  // A single neutral history entry; never persist actor, position or event keys in history.
  function historyEntry() {
    if (!window.history.state?.capitalPanel) window.history.pushState({capitalPanel:true},'',location.href);
  }
  function close(all=false,system=false) {
    if (!view.stack.length) return;
    // The key includes account, instrument and native currency. Never persist it
    // beyond the current protected view or read the scroll of a nested sheet.
    const top=view.stack.at(-1);
    const assetPanel=all?view.stack.find(item=>item.name==='asset'):top;
    if (assetPanel?.name==='asset') {
      const scroll=top===assetPanel?overlay.querySelector('.panelbody')?.scrollTop:assetPanel.scroll;
      view.assetRanges.set(assetPanel.key,{period:view.asset, dates:view.dates.asset, scroll});
    }
    if (all) view.stack=[]; else view.stack.pop();
    renderPanel();
    if (!view.stack.length && !system && window.history.state?.capitalPanel) window.history.back();
  }
  function bridge(name,values={}) {
    const button=document.createElement('button');
    button.type='button';button.hidden=true;Object.assign(button.dataset,values);
    if (name) button.dataset.invAction=name;
    root.append(button);
    try {button.click();} finally {button.remove();}
  }
  let timer;
  async function journal() {
    clearTimeout(timer);
    const select=byId('invKindFilter');
    if (view.type && ![...select.options].some(o=>o.value===view.type)) select.add(new Option(ports.kinds[view.type],view.type));
    select.value=view.type; byId('invSearch').value=view.journal;
    window.VydnoPeriods.periodStates.set('operations',{period:view.ops,custom:view.dates.ops});
    await ports.refreshEvents();
  }
  async function setPeriod(key,period,dates) {
    if (key==='funding') key='ops';
    if (!['home','asset','ops'].includes(key)) return;
    view[key]=period;
    if (dates) view.dates[key]=dates;
    else delete view.dates[key];
    if (key==='ops') return journal();
    if (key==='asset') return renderPanel();
    const pending=refreshPeriod();
    render();
    await pending;
  }
  async function dispatch(action) {
    const [name,key='',index]=action.split(':');
    if (readOnly && writes.has(name)) return;
    if (view.page==='ops' && (name==='export' || name==='exportForm') &&
        byId('invSearch').value!==view.journal) await journal();
    switch(name) {
      case 'close':return close(true);
      case 'back':return close();
      case 'page':case 'category': {
        const page=name==='category'?'wallet':key;
        if (!Object.hasOwn(names,page)) return;
        returnPage=page;
        if(page!=='tax') annual=null;
        view.page=page;view.category=name==='category'?Number(key):-1;view.search='';view.section=0;
        const tab={home:'dashboard',ops:'operations',wallet:'portfolio',tax:'tax'}[page];
        root.querySelector(`.inv-tabs [data-inv-tab="${tab}"]`).click();
        host.scrollTop=0;render();return;
      }
      case 'settings':case 'pick':case 'broker':case 'alloc':case 'sort':case 'asset':case 'lots':case 'calendar':case 'delete':case 'fifo':case 'funding':return push(name,key);
      case 'section':view.section=Number(key);break;
      case 'cat':view.category=Number(key);break;
      case 'hide':view.privacy=!view.privacy;close(true);break;
      case 'allocset':view.alloc=Number(key);close();break;
      case 'sortset':view.order=Number(key);close();break;
      case 'select': {
        if (key && !state.accounts.some(a=>a.id===key)) return;
        const old=accountId(); close(true);byId('invAccountFilter').value=key;
        if (old!==key) view.assetRanges.clear();
        try {await ports.refreshEvents();} catch (e) {byId('invAccountFilter').value=old;throw e;}return;
      }
      case 'finance':case 'profile':close(true);byId('appModeSwitch').querySelector('[data-app-mode="finance"]').click();if(name==='profile') byId('settingsBtn').click();return;
      case 'add':return ports.add();
      case 'import':close(true);return ports.action('import');
      case 'buy':case 'sell': {
        const h=holding(key);if (!h)return;
        close(true);return ports.positionTrade(h.row,name);
      }
      case 'refresh':close(true);return bridge('refresh-valuation');
      case 'price': {
        const current=view.stack.at(-1);
        if (current?.name!=='asset') return;
        const h=holding(current.key);
        if (!h) return;
        close(true);return ports.positionPrice(h.row);
      }
      case 'manage':case 'create':case 'exportForm':close(true);return ports.action(({create:'account',exportForm:'export'})[name]||name);
      case 'deposit':case 'withdrawal': {
        const options=accounts();
        if(options.length!==1)return push('pick');
        close(true);return bridge('',{addFunding:name,addAccount:options[0].id});
      }
      case 'year':if(!reportYears().includes(key))return;view.year=key;break;
      case 'retryYear':annual=null;break;
      case 'yearMore':case 'saleMore':
        if(currentReport(annual))return fetchYear(annual,name==='yearMore'?'history':'sales');
        return;
      case 'taxexport': {
        const report=annual;
        if(currentReport(report))return ports.exportYear(report.year,()=>currentReport(report) && live());
        return;
      }
      case 'export':return bridge('',{mobileCsv:'1'});
      case 'raw':close(true);return ports.showEvent(key);
      case 'detail':close(true);return ports.showPosition(key);
      case 'edit':close(true);return ports.edit(key);
      case 'remove':close(true);return ports.remove(key);
      case 'focusop':return openRecord(key);
      case 'markers':view.markers=!view.markers;return renderPanel();
      case 'lotpage':view.stack.at(-1).number=Number(key);return renderPanel();
      case 'more':return ports.refreshEvents(true);
      case 'journalAll':
        close(true);view.type='';view.journal='';byId('invYearFilter').value='';
        await dispatch('page:ops');return journal();
      case 'optype':view.type=key;return journal();
      case 'purchase':return setPeriod('asset','purchase');
      case 'range':return setPeriod(key,periodCodes[Number(index)]);
      case 'clearRange':close();return setPeriod(key,key==='ops'||key==='funding'?'all':'30');
      case 'dates': {
        const range={start:query('#start').value,end:query('#end').value};
        try {M.periodBounds('custom',day(),range);} catch(e) {query('#err').textContent=e.message;return;}
        close();return setPeriod(key,'custom',range);
      }
      default:return;
    }
    render();
  }
  function failed(){if(live())ports.notice('Не вдалося виконати дію. Спробуйте ще раз.',true);}
  dom.addEventListener('click', e=>{
    if (!live() || dialog.open) return;
    if(e.target===overlay){close();return;}
    const action=e.target.closest('[data-a]')?.dataset.a;
    if(action) dispatch(action).catch(failed);
  });
  dom.addEventListener('input', e=>{
    if (!live())return;
    if(e.target.id==='walletSearch') {view.search=e.target.value;query('#wlist').innerHTML=walletRows(model());}
    if(e.target.id==='opSearch') {view.journal=e.target.value;clearTimeout(timer);timer=setTimeout(()=>{if(live())journal().catch(failed);},240);}
  });
  dom.addEventListener('keydown',e=>{
    if (!view.stack.length)return;
    if(e.key==='Escape'){e.preventDefault();close();}
    if(e.key==='Tab') {
      const fields=[...overlay.querySelectorAll('button:not(:disabled),input,select,summary')].filter(el=>el.getClientRects().length);
      const to=e.shiftKey?fields.at(-1):fields[0];
      if(dom.activeElement===(e.shiftKey?fields[0]:fields.at(-1))) {e.preventDefault();to?.focus();}
    }
  });
  window.addEventListener('popstate',()=>{
    if(live() && view.stack.length) {close(false,true);if(view.stack.length)historyEntry();}
  });
  function resize() {
    if(!state || !window.visualViewport)return;
    const {height,offsetTop}=window.visualViewport;
    for (const node of [dialog,overlay]) {
      node.style.setProperty('--capital-height',height+'px');node.style.setProperty('--capital-offset',offsetTop+'px');
    }
  }
  window.visualViewport?.addEventListener('resize',resize);
  window.visualViewport?.addEventListener('scroll',resize);
  link.onload=()=>{styled=true;render();};
  link.onerror=()=>{root.classList.remove('capital-ready');host.remove();};
  root.addEventListener('vydno:investment-state',e=>{
    if(!e.detail.ports || !root.closest('[data-investments-capital],[data-investments-demo]'))return;
    if (!state) view.page=returnPage;
    ({data:state,ports,esc,amount,loadPeriod}=e.detail);
    refreshPeriod();
    if (!host.isConnected)root.append(host);
    resize();render();
    if(view.stack.length)renderPanel();
  });
  function clear() {
    ++cycle; clearTimeout(timer); mounted?.();sheetChart?.();mounted=sheetChart=null;
    ++periodRequest;customWindow=loadPeriod=null;
    annual=state=ports=chartOptions=null;view=defaults();main.replaceChildren();overlay.replaceChildren();
    main.inert=false;main.classList.remove('dialog-open');host.removeAttribute('data-modal');host.removeAttribute('data-hidden');
    host.scrollTop=0;root.classList.remove('capital-ready');host.remove();
    window.VydnoPeriods?.periodStates.clear();
  }
  root.addEventListener('vydno:investment-scope-changed',()=>{returnPage='home';clear();});
  root.addEventListener('vydno:portfolio-clearing',clear);
  new MutationObserver(()=>{if(!root.classList.contains('is-active') && state)clear();}).observe(root,{attributes:true,attributeFilter:['class']});
}());
