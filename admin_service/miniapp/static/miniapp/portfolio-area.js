/* TradingView renders geometry; the readout always uses the original valuation. */
(function () {
  'use strict';
  const dayLabel = new Intl.DateTimeFormat('uk-UA', {day:'2-digit',month:'2-digit',year:'2-digit',timeZone:'UTC'});
  const axisDay = new Intl.DateTimeFormat('uk-UA', {day:'2-digit',month:'2-digit',timeZone:'UTC'});
  const axisMonth = new Intl.DateTimeFormat('uk-UA', {month:'short',timeZone:'UTC'});
  const intradayLabel = new Intl.DateTimeFormat('uk-UA', {day:'2-digit',month:'2-digit',hour:'2-digit',minute:'2-digit'});
  const axisTime = new Intl.DateTimeFormat('uk-UA', {hour:'2-digit',minute:'2-digit'});
  const axisMoney = new Intl.NumberFormat('uk-UA', {maximumFractionDigits:2});
  const axisSmallMoney = new Intl.NumberFormat('uk-UA', {maximumFractionDigits:8});
  const formatAxisMoney = value => (value !== 0 && Math.abs(value) < .005 ? axisSmallMoney : axisMoney).format(value);
  const tradeLabel = {buy:'Купівля',sell:'Продаж'};
  const tradeDate = day => dayLabel.format(new Date(day+'T00:00:00Z'));
  function chartTimestamp(date) {
    if (typeof date !== 'string') return null;
    const daily = /^\d{4}-\d{2}-\d{2}$/.test(date);
    const instant = /^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})$/.test(date);
    if (!daily && !instant) return null;
    const milliseconds=Date.parse(daily ? date+'T00:00:00Z' : date);
    return Number.isFinite(milliseconds) ? Math.floor(milliseconds/1000) : null;
  }

  // Compare actual CSS-pixel positions after the chart fits the selected range.
  // Bound each cluster to its first day so a long chain of near days cannot
  // turn the entire chart into one marker. That first day is a real sample.
  const PORTFOLIO_TAP_SIZE = 44;
  function clusterPortfolioTrades(orderedPoints) {
    const clusters = [];
    for (const point of orderedPoints) {
      let cluster = clusters.at(-1);
      if (!cluster || point.x - cluster.x >= PORTFOLIO_TAP_SIZE) {
        cluster = {...point,events:[]};
        clusters.push(cluster);
      }
      cluster.end = point.day;
      for (const event of point.events) cluster.events.push(event);
    }
    return clusters;
  }

  function tradeDays(trades) {
    const byDay = new Map();
    for (const event of trades) {
      const day = event.trade_date.slice(0,10);
      if (!byDay.has(day)) byDay.set(day,[]);
      byDay.get(day).push(event);
    }
    return byDay;
  }

  function tradeHits({clientX:x,clientY:y}, targets) {
    const contains = box => x>=box.left && x<=box.right && y>=box.top && y<=box.bottom;
    const marks = targets.map(target => {
      const box = target.dot.getBoundingClientRect();
      const distance = Math.hypot(x-(box.left+box.right)/2,y-(box.top+box.bottom)/2);
      return {target,box,distance};
    });
    const painted = marks.filter(mark=>contains(mark.box));
    // Visible marks take precedence over a neighboring invisible hit area.
    const padded = painted.length ? painted : marks.filter(mark=>contains(mark.target.button.getBoundingClientRect()));
    const first = padded.reduce((nearest,mark)=>!nearest || mark.distance<nearest.distance ? mark : nearest,null);
    if (!first) return [];
    const selected = new Set(painted.length ? painted : padded.filter(mark=>mark.distance-first.distance<=2));
    // A split marker is still one dot on the curve. Offer same-kind dates
    // whose full dots overlap, even when the pointer lands on the exposed edge.
    const center = ({target,box}) => {
      const half = box.height < box.width ? (box.width-box.height)/2 : 0;
      return {x:(box.left+box.right)/2,y:(box.top+box.bottom)/2+(target.button.dataset.kind==='buy'?half:-half)};
    };
    const anchor = center(first);
    for (const mark of marks) {
      if (mark.target.button.dataset.kind!==first.target.button.dataset.kind) continue;
      const at = center(mark);
      if (Math.hypot(anchor.x-at.x,anchor.y-at.y)<(first.box.width+mark.box.width)/2) selected.add(mark);
    }
    return marks.filter(mark=>selected.has(mark)).map(mark=>mark.target);
  }

  // Use the actual sample for each day; buy and sell share a split dot only
  // when they occurred on that same day.
  function renderTradeMarkers(layer, trades, coordinate, {attribute, detail, onChoose, show, width = layer.clientWidth, height = layer.clientHeight}) {
    if (!width || !height) return;
    const active = layer.contains(document.activeElement) ? document.activeElement : null;
    const expanded = layer.querySelector('[aria-expanded="true"]');
    const matches = (button, previous) => button.dataset.tradeDate===previous?.dataset.tradeDate && button.dataset.kind===previous?.dataset.kind;
    const groups = [...tradeDays(trades)].sort(([a],[b])=>a.localeCompare(b)).flatMap(([day,events]) => {
      const point = coordinate(day);
      return point && Number.isFinite(point.x) && Number.isFinite(point.y) ? [{...point,day,events}] : [];
    });
    const targets = [];
    const setExpanded = button => {
      layer.querySelector('[aria-expanded="true"]')?.setAttribute('aria-expanded','false');
      button?.setAttribute('aria-expanded','true');
    };
    function open(target, focusDetails = false) {
      // The chart may have recomputed marker coordinates while the chooser was open.
      const button = [...layer.querySelectorAll('.chart-trade-marker')].find(b=>matches(b,target.button));
      setExpanded(button);
      show(target);
      if (focusDetails) detail.querySelector('[data-close-trade-details]')?.focus();
    }
    function choose(target, hits) {
      setExpanded(target.button);
      onChoose?.();
      const header = document.createElement('header');
      const title = document.createElement('strong');
      title.textContent = 'Оберіть угоду';
      const close = document.createElement('button');
      close.type = 'button';
      close.textContent = 'Закрити';
      close.setAttribute('data-close-trade-details','');
      header.append(title,close);
      const options = document.createElement('div');
      options.className = 'chart-trade-choices';
      for (const hit of hits) {
        const button = document.createElement('button');
        button.type = 'button';
        button.dataset.chartTradeChoice = hit.button.dataset.kind;
        button.textContent = hit.label;
        button.addEventListener('click',()=>open(hit,true));
        options.append(button);
      }
      detail.replaceChildren(header,options);
      detail.hidden = false;
      options.firstElementChild.focus();
    }
    const anchors = groups.map(({x,y,events:group,day}) => {
      const anchor = document.createElement('div');
      anchor.className = 'chart-trade-anchor';
      anchor.style.left = `${x/width*100}%`;
      anchor.style.top = `${y/height*100}%`;

      const kinds = ['buy','sell'].filter(kind => group.some(row => row.kind===kind));
      if (kinds.length===2) anchor.classList.add('chart-trade-split');
      for (const kind of kinds) {
        const events = group.filter(row=>row.kind===kind);
        const button = document.createElement('button');
        const label = `${tradeLabel[kind]} · ${tradeDate(day)} · ${events.length} оп.`;
        button.type = 'button';
        button.className = 'chart-trade-marker';
        button.setAttribute(attribute,kind);
        button.dataset.kind = kind;
        button.dataset.tradeDate = day;
        button.dataset.tradeCount = events.length;

        button.setAttribute('aria-label',label);
        button.setAttribute('aria-expanded',String(matches(button,expanded)));
        const dot = document.createElement('span');
        dot.className = 'trade-dot';
        dot.setAttribute('aria-hidden','true');
        button.append(dot);
        const target = {events,day,label,button,dot};
        targets.push(target);
        button.addEventListener('click',event => {
          // Keyboard / assistive activation has already identified a specific button.
          const hits = event.detail ? tradeHits(event,targets) : [];
          if (new Set(hits.map(hit=>hit.day)).size>1) choose(target,hits);
          else open(hits.includes(target) ? target : hits[0] || target);
        });
        anchor.append(button);
      }
      return anchor;
    });
    layer.replaceChildren(...anchors);
    if (active) [...layer.querySelectorAll('.chart-trade-marker')].find(b => matches(b,active))?.focus({preventScroll:true});
  }

  function seriesRuns(points) {
    // AreaSeries joins whitespace inside a series. Separate runs keep unknown
    // valuations blank, but share the same time and price scales.
    const runs = [];
    let run;
    for (const point of points) {
      if (point.value == null) {run = null;continue;}
      if (point.breakBefore) run = null;
      if (!run) {run = [];runs.push(run);}
      run.push({time:point.time,value:Number(point.value)});
    }
    if (runs.length) {
      const first = new Map(runs[0].map(p => [p.time,p]));
      // One series carries all missing timestamps; the other series only
      // need their own observations. Keep the time axis shared and sparse.
      runs[0] = points.flatMap(({time,value,breakBefore}) => first.has(time) ? [first.get(time)] : value == null || breakBefore ? [{time}] : []);
    }
    return runs;
  }

  function minimumPriceRange(known) {
    let min = Infinity, max = -Infinity;
    for (const point of known) {
      const value = Number(point.value);
      min = Math.min(min,value); max = Math.max(max,value);
    }
    // Autoscale meaningful moves to the pane; keep a 1% (at least one-cent)
    // span for nearly flat data. All gap segments use the same price range.
    const width = Math.max(.01,Math.max(Math.abs(min),Math.abs(max)) * .01);
    if (max-min >= width) return null;
    const padding = (width-(max-min))/2;
    return {minValue:min-padding,maxValue:max+padding};
  }

  function absolutePriceRange(known) {
    // Absolute portfolio value, not a return: include zero without inserting
    // a synthetic observation. Signed and empty-value portfolios remain bounded.
    let min = 0, max = 0;
    for (const point of known) {
      min = Math.min(min,Number(point.value));
      max = Math.max(max,Number(point.value));
    }
    return {minValue:min,maxValue:max || (min===0 ? .01 : 0)};
  }

  if (typeof module !== 'undefined') module.exports = {seriesRuns,clusterPortfolioTrades,minimumPriceRange,absolutePriceRange,chartTimestamp};
  if (typeof window === 'undefined') return;
  window.renderVydnoTradeMarkers = renderTradeMarkers;

  window.createVydnoPortfolioArea = function (node) {
    const host = node.querySelector('.portfolio-area-canvas');
    const scrub = node.querySelector('.portfolio-area-scrub');
    const cursor = node.querySelector('.portfolio-area-gap-cursor');
    const output = node.querySelector('output');

    const sheet = node.querySelector('.portfolio-trade-sheet');
    const sheetTitle = sheet.querySelector('#portfolioTradeTitle');
    const sheetBody = sheet.querySelector('.history-trades-detail');
    const timeline = node.querySelector('.portfolio-event-timeline');
    const legend = node.querySelector('.portfolio-area-legend');
    const frame = node.querySelector('.portfolio-area-frame');
    const status = node.querySelector('.portfolio-area-empty');
    const unplotted = node.querySelector('.chart-unplotted-trades');
    const styles = getComputedStyle(node);
    const color = token => styles.getPropertyValue(`--vydno-folio-${token}`).trim();
    const ink = color('action'), paper = color('paper');
    const lw = window.LightweightCharts;
    let chart, series = [], points = [], selected = -1, gesture, format, tradeDetails, intraday = false;
    let timelineFrame = 0, pointIndex = new Map(), byDay = new Map(), missing = [], sheetOrigin;
    const seriesByTime = new Map();
    const label = p => (intraday ? intradayLabel : dayLabel).format(new Date(p.time * 1000));
    const fit = () => {
      if (!points.length) return;
      // Keep a few pixels at the ends for the crosshair dot, even over a full year.
      const gutter = 8;
      const padding = gutter * points.length / Math.max(1,host.clientWidth-2*gutter);
      chart.timeScale().setVisibleLogicalRange({from:-.5-padding,to:points.length-.5+padding});
    };
    function init() {
      chart = lw.createChart(host, {
        layout:{background:{type:lw.ColorType.Solid,color:paper},textColor:color('muted'),fontSize:10,
          fontFamily:styles.getPropertyValue('--vydno-folio-font').trim(),attributionLogo:false},
        localization:{locale:'uk-UA'},
        grid:{vertLines:{visible:false},horzLines:{visible:false}},
        leftPriceScale:{visible:false},rightPriceScale:{visible:true,borderVisible:false,autoScale:true,scaleMargins:{top:.07,bottom:.07}},
        timeScale:{visible:true,borderVisible:false,timeVisible:intraday,minBarSpacing:.01,
          tickMarkFormatter:(time,kind)=>{
            const date = new Date(time*1000);
            if (intraday && (kind===lw.TickMarkType.Time || kind===lw.TickMarkType.TimeWithSeconds)) return axisTime.format(date);
            if (kind===lw.TickMarkType.Year) return String(date.getUTCFullYear());
            return (kind===lw.TickMarkType.Month ? axisMonth : axisDay).format(date).replace(/\.$/,'');
          }},handleScroll:false,handleScale:false,
        crosshair:{mode:lw.CrosshairMode.Normal,vertLine:{color:color('muted'),labelVisible:false,width:1,style:lw.LineStyle.Dashed},
          horzLine:{visible:false,labelVisible:false}},
      });
      chart.timeScale().subscribeVisibleLogicalRangeChange(queueTimeline);
      chart.timeScale().subscribeSizeChange(queueTimeline);
    }
    function clear(blur = false) {
      output.hidden = cursor.hidden = true;
      chart?.clearCrosshairPosition();
      if (blur) selected = -1;
    }
    function select(index) {
      if (!chart || !points.length) return;
      selected = Math.max(0,Math.min(index,points.length-1));
      const point = points[selected];
      const x = chart.timeScale().timeToCoordinate(point.time);
      if (x == null) return;
      const entry = seriesByTime.get(point.time);
      if (entry) chart.setCrosshairPosition(Number(point.value),point.time,entry);
      else chart.clearCrosshairPosition();
      cursor.hidden = !!entry;
      cursor.style.left = `${x}px`;
      const value = point.value == null ? 'Оцінка недоступна' : format(point.value,'USD');
      output.querySelector('span').textContent = label(point);
      output.querySelector('strong').textContent = value;
      output.hidden = false;
      const half = output.offsetWidth / 2;
      output.style.left = `${Math.max(half,Math.min(host.clientWidth-half,x))}px`;
      scrub.setAttribute('aria-valuenow',selected);
      const count = byDay.get(point.date)?.length || 0;
      scrub.setAttribute('aria-valuetext',`${label(point)}: ${value}${count ? `. Операції: ${count}. Enter — деталі` : ''}`);
    }
    function selectAt(event) {
      if (!chart) return;
      const {left} = host.getBoundingClientRect();
      const index = chart.timeScale().coordinateToLogical(event.clientX-left);
      if (index != null) select(Math.round(index));
    }
    frame.addEventListener('pointerdown', event => {
      if (!event.isPrimary || event.button !== 0 || event.target!==scrub) return;
      if (event.pointerType !== 'mouse') gesture = {id:event.pointerId,x:event.clientX,y:event.clientY,active:false};
      selectAt(event);
    });
    frame.addEventListener('pointermove', event => {
      if (event.pointerType === 'mouse') {
        if (event.target===scrub) selectAt(event);
        else clear();
        return;
      }
      if (gesture?.id !== event.pointerId) return;
      if (!gesture.active) {
        const dx = Math.abs(event.clientX-gesture.x), dy = Math.abs(event.clientY-gesture.y);
        if (dy>=7 && dy>dx) {gesture=null;clear();return;}
        if (dx<7 || dx<dy) return;
        gesture.active=true;
        frame.setPointerCapture?.(event.pointerId);
      }
      selectAt(event);
    });
    frame.addEventListener('pointerleave', event => {if (event.pointerType==='mouse' && !sheet.open) clear();});
    frame.addEventListener('pointerup', () => {gesture=null;});
    frame.addEventListener('pointercancel', () => {gesture=null;clear();});
    scrub.addEventListener('blur', () => clear());
    scrub.addEventListener('keydown', event => {
      if (event.key==='Escape') {clear(true);return;}
      const index = selected < 0 ? points.length-1 : selected;
      if (event.key==='Enter' || event.key===' ') {
        event.preventDefault();
        const day = points[index]?.date, events = byDay.get(day);
        if (events?.length) openSheet(events,`Операції · ${tradeDate(day)} (${events.length})`,{control:scrub});
        return;
      }
      const keys={ArrowLeft:index-1,ArrowRight:index+1,ArrowDown:index-1,ArrowUp:index+1,Home:0,End:points.length-1};
      if (!Object.hasOwn(keys,event.key)) return;
      event.preventDefault();select(keys[event.key]);
    });
    const markerAt = day => [...timeline.querySelectorAll('button')].find(button =>
      day && button.dataset.tradeDate <= day && day <= button.dataset.tradeEnd);
    function openSheet(events, title, origin) {
      sheetOrigin = origin;
      sheetTitle.textContent = title;
      sheetBody.innerHTML = tradeDetails(events);
      sheet.showModal();
      sheetBody.scrollTop = 0;
    }
    sheet.addEventListener('click', event => {
      if (event.target.closest('[data-position]')) {
        // Let the existing delegated position handler open its own modal.
        sheetOrigin = undefined;
        sheet.close();
      } else if (event.target.closest('[data-close-trade-details]') || event.target===sheet) {
        sheet.close();
      }
    });
    sheet.addEventListener('close', () => {
      if (sheet.open) return;
      const control = sheetOrigin?.control || markerAt(sheetOrigin?.day) || (sheetOrigin && scrub);
      sheetOrigin = undefined;
      control?.focus({preventScroll:true});
    });
    unplotted.addEventListener('click', () => {
      if (missing.length) openSheet(missing,`Операції за період (${missing.length})`,{control:unplotted});
    });
    function drawTimeline() {
      timelineFrame = 0;
      if (!chart || !timeline.clientWidth || !host.clientHeight) return;
      const timeScale = chart.timeScale(), width = timeline.clientWidth;
      frame.style.setProperty('--portfolio-axis-height',`${timeScale.height()}px`);
      if (!output.hidden) select(selected);
      const marks = [...byDay].flatMap(([day,events]) => {
        const point = points[pointIndex.get(day)];
        // The timeline needs only a date, not a portfolio valuation.
        const x = point && timeScale.timeToCoordinate(point.time);
        return Number.isFinite(x) ? [{x,day,events}] : [];
      }).sort((a,b)=>a.x-b.x);
      const focusedDay = timeline.contains(document.activeElement) && document.activeElement.dataset.tradeDate;
      const buttons = clusterPortfolioTrades(marks).map(({x,day,end,events}) => {
        const at = day===end ? tradeDate(day) : `${tradeDate(day)}–${tradeDate(end)}`;
        const buying = events.some(e=>e.kind==='buy');
        const selling = events.some(e=>e.kind==='sell');
        const type = buying && selling ? 'mixed' : selling ? 'sell' : 'buy';
        const title = `${tradeLabel[type] || 'Купівля і продаж'} · ${at} · ${events.length}\u00a0оп.`;
        const button = document.createElement('button');
        button.type = 'button';
        button.className = 'portfolio-trade-marker';
        button.dataset.portfolioTrade = type;
        button.dataset.tradeDate = day;
        button.dataset.tradeEnd = end;
        button.dataset.tradeCount = events.length;
        // Shift the hit area in from a viewport edge, never the dated tick.
        const half = PORTFOLIO_TAP_SIZE / 2;
        const left = Math.max(0,Math.min(width-PORTFOLIO_TAP_SIZE,x-half));
        Object.assign(button.style,{left:`${left}px`,width:`${PORTFOLIO_TAP_SIZE}px`});
        button.style.setProperty('--trade-x',`${x-left}px`);
        button.setAttribute('aria-label',title);
        button.setAttribute('aria-haspopup','dialog');
        button.setAttribute('aria-controls',sheet.id);
        button.title = title;
        const mark = document.createElement('span');
        mark.className = 'portfolio-event-tick';
        mark.setAttribute('aria-hidden','true');
        button.append(mark);
        button.addEventListener('click', () => {
          select(pointIndex.get(day));
          openSheet(events,title,{day});
        });
        return button;
      });
      timeline.replaceChildren(...buttons);
      legend.hidden = !buttons.length;
      if (focusedDay) markerAt(focusedDay)?.focus({preventScroll:true});
    }
    function queueTimeline() {
      if (!timelineFrame) timelineFrame = requestAnimationFrame(drawTimeline);
    }
    const resize = () => {
      if (!chart || !host.clientWidth || !host.clientHeight) return;
      chart.resize(host.clientWidth,host.clientHeight);
      fit();
      // TradingView applies the requested logical range on its next frame.
      queueTimeline();
    };
    const observer = new ResizeObserver(resize);
    observer.observe(host);
    return {
      update(rows, amount, operations, describe, {emptyMessage=null,period=null}={}) {
        sheetOrigin = undefined;
        if (sheet.open) sheet.close();
        clear(true);
        format = amount; byDay = tradeDays(operations); tradeDetails = describe;
        timeline.replaceChildren();
        legend.hidden = true;
        intraday = rows.some(row=>typeof row.date==='string' && row.date.includes('T'));
        points = rows.map(({date,value,breakBefore}) => ({date,value,breakBefore,time:chartTimestamp(date)})).filter(point=>point.time!=null);
        pointIndex = new Map(points.map((point,index) => [point.date,index]));
        const known = points.filter(p => p.value != null);
        const available = !!(known.length && lw);
        missing = available ? [] : operations;
        unplotted.hidden = !missing.length;
        unplotted.textContent = 'Переглянути операції за період';
        status.hidden = available;
        status.textContent = known.length ? 'Графік недоступний. Оновіть сторінку.' : (emptyMessage || 'Немає історичних котирувань');
        frame.hidden = !available;
        timeline.hidden = !available;
        scrub.hidden = !available;

        seriesByTime.clear();
        if (!available) {chart?.remove();chart=null;series=[];return;}
        if (!chart) init();
        chart.timeScale().applyOptions({timeVisible:intraday});
        for (const entry of series) chart.removeSeries(entry);
        series = [];
        const priceRange = period==='all' ? absolutePriceRange(known) : minimumPriceRange(known);
        for (const run of seriesRuns(points)) {
          const observed = run.filter(p => 'value' in p);
          const entry = chart.addSeries(lw.AreaSeries, {
            priceScaleId:'right',priceFormat:{type:'custom',minMove:.01,formatter:formatAxisMoney},
            lineColor:ink,lineWidth:2,lineType:lw.LineType.Simple,
            topColor:color('gain')+'16',bottomColor:color('gain')+'00',
            lastValueVisible:false,priceLineVisible:false,baseLineVisible:false,
            autoscaleInfoProvider: priceRange ? base => ({...base(),priceRange}) : undefined,
            pointMarkersVisible:observed.length===1,pointMarkersRadius:1,crosshairMarkerVisible:false,
          });
          entry.setData(run);
          for (const {time} of observed) seriesByTime.set(time,entry);
          series.push(entry);
        }
        const last = known.at(-1);
        scrub.setAttribute('aria-valuemax',points.length-1);
        scrub.setAttribute('aria-valuenow',points.indexOf(last));
        scrub.setAttribute('aria-valuetext',`${label(last)}: ${amount(last.value,'USD')}`);

        resize();
      },
      destroy() {
        sheetOrigin = undefined;
        if (sheet.open) sheet.close();
        observer.disconnect();cancelAnimationFrame(timelineFrame);chart?.remove();chart=null;series=[];seriesByTime.clear();
      },
    };
  };
})();
