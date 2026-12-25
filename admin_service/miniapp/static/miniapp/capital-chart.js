/* Real CAPITAL history. Financial totals remain in CapitalMetrics.
 * points(options) => [{date: source ISO date/time, value: exact decimal string|null,
 *                      breakBefore?:true}]. Never downsampled or interpolated.
 * Requires CapitalMetrics.{dashboardHistorySeries,subtract} and
 * VydnoPeriods.{periodBounds,today}. Source break flags are retained.
 * points() is synchronous: 1Д asset returns the last actual daily close;
 * mount() can additionally render loadSession() => [{time,price,gap_before?}].
 * Portfolio values are USD (as certified by the existing history contract).
 * Asset values are native listing prices, not position value or portfolio return.
 * mount(.chart, options) returns an idempotent cleanup function; remount for changes.
 */
(function () {
  'use strict';
  const stamp = date => Date.parse(date?.includes('T') ? date : date + 'T00:00:00Z');
  const decimal = value => value != null && /^-?\d+(?:\.\d+)?$/.test(String(value));
  const metrics = () => window.CapitalMetrics;
  function bounds(o) {
    const end = o.data.portfolio_history?.end || window.VydnoPeriods.today();
    return window.VydnoPeriods.periodBounds(o.period || 'all', end, o.custom);
  }
  function points(o, dayCount=1) {
    const range = bounds(o), data = o.data;
    if (o.instrumentId) {
      const h = data.asset_price_histories?.[o.instrumentId + '|' + o.currency];
      if (h?.status !== 'available' || h.currency !== o.currency) return [];
      let rows = h.points || [];
      if (o.period === '1') rows = rows.filter(p => p.date <= range.end).slice(-dayCount);
      else rows = rows.filter(p => (!range.start || p.date >= range.start) && p.date <= range.end);
      return rows.map(p => ({date:p.date, value:decimal(p.price) ? String(p.price) : null,
        ...(p.gap_before || p.breakBefore ? {breakBefore:true} : {})}));
    }
    if (o.currency && o.currency !== 'USD') return [];
    const periods = {windows:{[o.period || 'all']:range}};
    return metrics().dashboardHistorySeries(data.portfolio_history, periods, o.period || 'all', o.accountId || '', data.portfolio_intraday).series
      .map(p => ({date:p.date, value:decimal(p.value) ? String(p.value) : null,
        ...(p.breakBefore || (o.period!=='1' && data.portfolio_history?.points?.find(source=>source.date===p.date)?.gap_before) ? {breakBefore:true} : {})}));
  }
  // Number conversion is confined to SVG geometry, never headline money.
  function project(rows, width, height, maxGapDays = 4, range, absolute = false) {
    const right = width < 480 ? 0 : 63, w = Math.max(7, width-right-6), h = Math.max(40,height-33);
    let low=Infinity, high=-Infinity;
    rows.forEach(p=>{const v=decimal(p.value)?Number(p.value):NaN;if(Number.isFinite(v)){low=Math.min(low,v);high=Math.max(high,v);}});
    if(absolute && Number.isFinite(low)){low=Math.min(0,low);high=Math.max(0,high);}
    const padding=Number.isFinite(low)?Math.max((high-low)*.12,Math.abs(high)*.01,1e-12):1;
    const bottom=Number.isFinite(low)?low-padding:0, top=Number.isFinite(high)?high+padding:1;
    const times=rows.map(p=>stamp(p.date)).filter(Number.isFinite);
    const start=range?.start?stamp(range.start):times[0], end=range?.end?stamp(range.end):times.at(-1);
    const x=date=>end>start?3+(w-3)*(stamp(date)-start)/(end-start):w/2;
    const y=value=>h-7-(h-24)*(Number(value)-bottom)/(top-bottom);
    const runs=[], samples=[]; let run=null, previous;
    rows.forEach(p=>{
      const valid=decimal(p.value)&&Number.isFinite(Number(p.value))&&Number.isFinite(stamp(p.date));
      const sample={...p,x:x(p.date),y:valid?y(p.value):null};samples.push(sample);
      if(!valid){run=null;previous=null;return;}
      if(!run || p.breakBefore || (previous && stamp(p.date)-stamp(previous.date)>maxGapDays*86400000)){run=[];runs.push(run);}
      run.push(sample);previous=p;
    });
    return {samples,runs,width:w,height:h,bottom,top,x,y};
  }
  let sequence=0;
  const mounted=new WeakMap();
  function mount(element, options) {
    mounted.get(element)?.();
    const doc=element.ownerDocument, o=options, range=bounds(o);
    let active=true, session=null, loading=Boolean(o.instrumentId && o.period==='1' && o.loadSession), selected=0;
    const previous={tabindex:element.getAttribute('tabindex'),role:element.getAttribute('role'),'aria-label':element.getAttribute('aria-label')};
    element.setAttribute('tabindex','0');element.setAttribute('role','group');
    element.setAttribute('aria-label','Історія вартості. Стрілки — перегляд значень; Home та End — межі.');
    const make=(tag,attrs={},text,svg=false)=>{
      const n=svg?doc.createElementNS('http://www.w3.org/2000/svg',tag):doc.createElement(tag);
      Object.entries(attrs).forEach(([k,v])=>n.setAttribute(k,String(v)));
      if(text!==undefined)n.textContent=String(text);return n;
    };
    const host=make('div',{class:'trade-plot'});
    const image=make('svg',{width:'100%',height:'100%',fill:'#71827e','font-size':'12',role:'group'},undefined,true);
    image.style.display='block';image.style.overflow='visible';
    const tip=make('div',{class:'tip',role:'status','aria-live':'polite'});
    Object.assign(tip.style,{display:'none',maxWidth:'100%',boxSizing:'border-box',pointerEvents:'none',overflowWrap:'anywhere'});
    const note=make('div',{role:'status'});Object.assign(note.style,{position:'absolute',left:'3px',top:'0',fontSize:'12px',color:'#71827e',maxWidth:'100%'});
    const trades=make('details',{class:'trade-list'});
    const summary=make('summary',{},'Угоди');summary.style.cursor='pointer';trades.append(summary);
    host.append(image,tip,note);element.replaceChildren(host,trades);
    let selection=[];
    let geometry, rows=[], known=[];
    const tradeDay=e=>String(e.trade_date || '').slice(0,10);
    const history=o.data.asset_price_histories?.[o.instrumentId+'|'+o.currency];
    let operations=(o.data.chart_trades || o.data.events || []).filter(e=>['buy','sell'].includes(e.kind)
      && (!o.accountId || e.account_id===o.accountId) && (!o.instrumentId || (e.instrument_id===o.instrumentId && e.currency===o.currency))
      && Number.isFinite(stamp(tradeDay(e))) && (o.instrumentId && o.period==='1' || !range.start || tradeDay(e)>=range.start) && tradeDay(e)<=range.end);
    function describe(point) {return point.date+' · '+(point.value===null?'Немає оцінки':o.amount(point.value,o.instrumentId?o.currency:'USD'));}
    function show(index) {
      if(!rows.length || !geometry)return;
      selected=Math.max(0,Math.min(rows.length-1,index));
      const point=geometry.samples[selected];
      tip.textContent=describe(point);tip.style.display='block';
      tip.style.left=Math.max(0,Math.min(element.clientWidth-tip.offsetWidth,point.x-tip.offsetWidth/2))+'px';
      tip.style.top='0px';
    }
    const hide=()=>{tip.style.display='none';};
    // Touch emits pointerleave on release, not just when moving off the chart.
    const leave=e=>{if(e.pointerType!=='touch')hide();};
    const pointer=e=>{
      if(trades.contains(e.target) || (e.target!==element && e.target.closest('g[role=button]'))){hide();return;}
      if(!geometry || !rows.length)return;
      const x=e.clientX-element.getBoundingClientRect().left;
      // A nearest close is not a quote for an unobserved interval. Preserve
      // exact-source keyboard navigation, but disclose provider gaps on scrub.
      const left=geometry.samples.filter(p=>p.x<=x).at(-1), right=geometry.samples.find(p=>p.x>=x);
      const gap=session?.length?10/1440:(history?.max_gap_days || (history?.provider==='binance'?1:4));
      if(left && right && left!==right && (left.y===null || right.y===null || right.breakBefore || stamp(right.date)-stamp(left.date)>gap*86400000)){
        tip.textContent=left.date+' — '+right.date+' · Ціна недоступна';tip.style.display='block';
        tip.style.left=Math.max(0,Math.min(element.clientWidth-tip.offsetWidth,x-tip.offsetWidth/2))+'px';tip.style.top='0px';return;
      }
      let nearest=0;
      geometry.samples.forEach((p,i)=>{if(Math.abs(p.x-x)<Math.abs(geometry.samples[nearest].x-x))nearest=i;});
      show(nearest);
    };
    const keyboard=e=>{
      const keys=['ArrowLeft','ArrowRight','Home','End','Escape'];
      if(!keys.includes(e.key) || (e.target && e.target!==element))return;
      e.preventDefault();
      if(e.key==='Escape')hide();else show(e.key==='Home'?0:e.key==='End'?rows.length-1:selected+(e.key==='ArrowRight'?1:-1));
    };
    function draw() {
      if(!active)return;
      hide();
      const oneDay=o.instrumentId && o.period==='1';
      // A previous close is a comparison value, never another plotted 1D bar.
      const source=session || points(o,oneDay?2:1);
      rows=oneDay && !session?source.slice(-1):source;
      if (oneDay && !loading) {
        const latest=rows.at(-1);
        o.onDay?.({latest, baseline:source.length>1?source[0].value:null, intraday:!!session});
      }
      const intraday=Boolean(session?.length);
      const visibleOperations=o.instrumentId && o.period==='1' && rows.length
        ? operations.filter(e=>tradeDay(e)>=rows[0].date.slice(0,10) && tradeDay(e)<=rows.at(-1).date.slice(0,10)) : operations.filter(e=>!range.start || tradeDay(e)>=range.start);
      const width=element.clientWidth,height=host.clientHeight;
      if(!width || !height)return;
      const gap=intraday?10/1440:(history?.max_gap_days || (history?.provider==='binance'?1:4));
      geometry=project(rows,width,height,gap,o.period==='custom'?range:undefined,!o.instrumentId);
      known=geometry.samples.filter(p=>p.y!==null);
      image.replaceChildren();image.setAttribute('viewBox',`0 0 ${width} ${height}`);
      image.setAttribute('aria-label',known.length?'Історія: '+describe(known[0])+' — '+describe(known.at(-1)):'За цей період немає котирувань');
      note.textContent=loading?'Завантажуємо ціни сесії…':!known.length?'За цей період немає котирувань':o.instrumentId && o.period==='1' && !intraday?'Доступні лише денні ціни · '+rows[0].date:'';

      const color=known.length>1 && metrics().subtract(known.at(-1).value,known[0].value).startsWith('-')?'#d65350':'#00966d';
      const id='capital-history-'+(++sequence),defs=make('defs',{},undefined,true),gradient=make('linearGradient',{id,x1:'0',y1:'0',x2:'0',y2:'1'},undefined,true);
      gradient.append(make('stop',{'stop-color':color,'stop-opacity':'.19'},undefined,true),make('stop',{offset:'1','stop-color':color,'stop-opacity':'0'},undefined,true));defs.append(gradient);image.append(defs);
      for(let j=0;j<=3;j++){
        const y=geometry.height-7-(geometry.height-24)*j/3;
        image.append(make('path',{d:`M3 ${y}H${geometry.width}`,stroke:'#dfe7e4','stroke-dasharray':'4 5'},undefined,true));
      }
      // Labels are source observations, not newly calculated monetary ticks.
      if(width>=480 && known.length){
        const labels=new Set();
        for(let j=0;j<=3;j++){
          const target=geometry.height-7-(geometry.height-24)*j/3;
          const nearest=known.reduce((best,p)=>Math.abs(p.y-target)<Math.abs(best.y-target)?p:best);
          if(labels.has(nearest.value))continue;labels.add(nearest.value);
          image.append(make('text',{x:width,y:nearest.y+4,'text-anchor':'end'},o.amount(nearest.value,o.instrumentId?o.currency:'USD'),true));
        }
      }
      geometry.runs.forEach(run=>{
        const d=run.map((p,i)=>`${i?'L':'M'}${p.x.toFixed(2)} ${p.y.toFixed(2)}`).join(' ');
        if(run.length>1){
          image.append(make('path',{d:d+` L${run.at(-1).x} ${geometry.height+5} L${run[0].x} ${geometry.height+5} Z`,fill:`url(#${id})`},undefined,true));
          image.append(make('path',{d,stroke:color,'stroke-width':'2.45',fill:'none','stroke-linecap':'round','stroke-linejoin':'round'},undefined,true));
        } else image.append(make('circle',{cx:run[0].x,cy:run[0].y,r:'4.4',fill:color,stroke:'white','stroke-width':'1.6'},undefined,true));
      });
      if(known.length>1){const last=known.at(-1);image.append(make('circle',{cx:last.x,cy:last.y,r:'7',fill:color,opacity:'.16'},undefined,true),make('circle',{cx:last.x,cy:last.y,r:'4.4',fill:color,stroke:'white','stroke-width':'1.6'},undefined,true));}
      const ticks=width<480?3:5, used=new Set();
      for(let j=0;j<=ticks && rows.length;j++){
        const index=Math.round((rows.length-1)*j/ticks);if(used.has(index))continue;used.add(index);
        const p=geometry.samples[index];
        image.append(make('text',{x:p.x,y:height-5,'text-anchor':j===0?'start':j===ticks?'end':'middle'},p.date.includes('T')?p.date.slice(11,16)+' UTC':p.date.slice(8,10)+'.'+p.date.slice(5,7),true));
      }
      trades.replaceChildren(summary);trades.hidden=!visibleOperations.length;
      const buttons=new Map();
      visibleOperations.forEach(e=>{
        const exact=!intraday && geometry.samples.find(p=>p.date===tradeDay(e) && p.y!==null);
        const label=(e.kind==='buy'?'Купівля':'Продаж')+' · '+tradeDay(e)+(intraday?' · Без точного часу на графіку':exact?'':' · Без котирування')+(e.quantity!=null?' · '+e.quantity+'\u00a0од.':'');
        const b=make('button',{type:'button',class:e.kind,'aria-label':label});
        const separator=()=>make('span',{hidden:''},' · ');
        const [side,date,...rest]=label.split(' · ');
        b.append(make('strong',{},side),separator(),make('time',{},date));
        const quantity=e.quantity!=null?rest.pop():null;
        if(rest.length)b.append(separator(),make('small',{},rest.join(' · ')));
        if(quantity)b.append(separator(),make('span',{class:'units'},quantity));
        b.addEventListener('click',()=>o.onEvent?.(e.id));buttons.set(e,b);
      });
      function list(events){
        selection=events.filter(e=>buttons.has(e));
        summary.textContent=`Угоди (${buttons.size})`;
        const rest=visibleOperations.filter(e=>!selection.includes(e));
        const rows=make('div',{class:'trade-rows'});
        for(const e of selection)rows.append(buttons.get(e));
        if(selection.length && rest.length)rows.append(make('small',{},'Інші угоди за період'));
        for(const e of rest)rows.append(buttons.get(e));
        trades.replaceChildren(summary,rows);
      }
      list(selection);
      if(o.markers){
        const groups=[];
        visibleOperations.forEach(e=>{
          const p=!intraday && geometry.samples.find(p=>p.date===tradeDay(e) && p.y!==null);if(!p)return;
          let g=groups.find(g=>Math.abs(g.point.x-p.x)<44);
          if(!g){g={point:p,events:[]};groups.push(g);}g.events.push(e);
        });
        groups.forEach(g=>{
          const plus=g.events.every(e=>e.kind==='buy'),minus=g.events.every(e=>e.kind==='sell');
          const marker=make('g',{role:'button',tabindex:'0','aria-label':'Угоди: '+g.events.length+' · '+g.events.map(tradeDay).join(',')},undefined,true);
          const reveal=()=>{
            hide();list(g.events);trades.open=true;
            buttons.get(g.events[0]).focus({preventScroll:true});
            trades.scrollIntoView({block:'nearest'});
          };
          marker.addEventListener('click',reveal);marker.addEventListener('keydown',e=>{if(['Enter',' '].includes(e.key)){e.preventDefault();reveal();}});
          marker.style.cursor='pointer';
          // A separate lane preserves the actual line; same-date trades cluster
          // without suppressing any operation from the accessible list.
          const lane=geometry.height+8, x=Math.max(13,Math.min(width-13,g.point.x));
          const ink=plus?'#08755a':minus?'#b23c36':'#324e66';
          marker.append(make('rect',{x:Math.max(0,x-20),y:lane-21,width:Math.min(40,width-x+20),height:40,fill:'transparent'},undefined,true),
            make('circle',{cx:x,cy:lane,r:10,fill:ink,stroke:'white','stroke-width':1},undefined,true),
            make('text',{x,y:lane+4,'text-anchor':'middle','font-size':12,'font-weight':700,fill:'white'},g.events.length>1?g.events.length:plus?'↑':'↓',true));
          image.append(marker);
        });
      }
    }
    element.addEventListener('pointermove',pointer);element.addEventListener('pointerdown',pointer);
    element.addEventListener('pointerleave',leave);element.addEventListener('keydown',keyboard);
    const observer=window.ResizeObserver?new window.ResizeObserver(draw):null;
    if(observer)observer.observe(host);else window.addEventListener('resize',draw);
    const cleanup=()=>{
      if(!active)return;active=false;observer?.disconnect();window.removeEventListener('resize',draw);
      element.removeEventListener('pointermove',pointer);element.removeEventListener('pointerdown',pointer);element.removeEventListener('pointerleave',leave);element.removeEventListener('keydown',keyboard);
      Object.entries(previous).forEach(([key,value])=>value===null?element.removeAttribute(key):element.setAttribute(key,value));
      element.replaceChildren();mounted.delete(element);
    };
    mounted.set(element,cleanup);draw();
    if(loading)Promise.resolve().then(()=>o.loadSession()).then(bars=>{
      if(!active)return;
      const seen=new Set();
      const valid=Array.isArray(bars) && bars.every(p=>Number.isFinite(stamp(p.time)) && decimal(p.price) && !seen.has(p.time) && seen.add(p.time));
      session=valid?bars.map(p=>({date:p.time,value:String(p.price),...(p.gap_before?{breakBefore:true}:{})})).sort((a,b)=>stamp(a.date)-stamp(b.date)):null;
      if(!session?.length)session=null;
      loading=false;draw();
    }).catch(()=>{if(active){loading=false;draw();}});
    return cleanup;
  }
  window.CapitalChart = {points,project,mount};
})();