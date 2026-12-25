const test = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const vm = require('node:vm');
const path = require('node:path');
const old = require('../admin_service/miniapp/static/miniapp/vydno-mobile.js');
class Node {
  constructor(tag,doc){this.tagName=tag;this.ownerDocument=doc;this.children=[];this.style={};this.attrs={};this.listeners={};this.clientWidth=320;this.clientHeight=200;this.isConnected=true;}
  append(...nodes){this.children.push(...nodes);}
  get textContent(){return this.children.length ? this.children.map(n=>n.textContent).join('') : this.text || '';}
  set textContent(value){this.text=value;this.children=[];}
  contains(node){return this===node || this.children.some(child=>child.contains(node));}
  focus(){this.focused=true;}
  scrollIntoView(){this.scrolled=true;}
  appendChild(node){this.append(node);return node;}
  replaceChildren(...nodes){this.children=[...nodes];}
  setAttribute(k,v){this.attrs[k]=String(v);}
  getAttribute(k){return this.attrs[k]??null;}
  removeAttribute(k){delete this.attrs[k];}
  addEventListener(k,v){this.listeners[k]=v;}
  removeEventListener(k){delete this.listeners[k];}
  getBoundingClientRect(){return {left:0,width:this.clientWidth,height:this.clientHeight};}
  remove(){this.removed=true;}
}
function load() {
  const window = {CapitalMetrics:old, VydnoPeriods:{periodBounds:old.periodBounds}};
  const document={createElement:tag=>new Node(tag,document),createElementNS:(_,tag)=>new Node(tag,document)};
  window.addEventListener=()=>{};window.removeEventListener=()=>{};
  const file = path.join(__dirname,'../admin_service/miniapp/static/miniapp/capital-chart.js');
  if (fs.existsSync(file)) vm.runInNewContext(fs.readFileSync(file,'utf8'),{window,document,console});
  if(window.CapitalChart)window.CapitalChart.document=document;
  return window.CapitalChart;
}
test('projects real source prices, keeps gaps and inclusive custom endpoints',()=>{
  const chart=load(); assert.ok(chart,'CapitalChart is available');
  const options={data:{portfolio_history:{end:'2026-12-21'},asset_price_histories:{'i|USD':{status:'available',currency:'USD',points:[{date:'2026-12-18',price:'10.0001'},{date:'2026-12-19',price:null},{date:'2026-12-21',price:'11.0001'}]}}},instrumentId:'i',currency:'USD',period:'custom',custom:{start:'2026-12-18',end:'2026-12-21'}};
  assert.deepEqual(JSON.parse(JSON.stringify(chart.points(options))),[{date:'2026-12-18',value:'10.0001'},{date:'2026-12-19',value:null},{date:'2026-12-21',value:'11.0001'}]);
});
test('geometry keeps all samples, separates unknowns and long gaps, handles zero and one',()=>{
  const chart=load(); assert.equal(typeof chart.project,'function');
  const rows=[{date:'2026-12-01',value:'100'},{date:'2026-12-02',value:null},{date:'2026-12-03',value:'100.01'},{date:'2026-12-20',value:'100.02'}];
  const p=chart.project(rows,320,200,4);
  assert.equal(p.samples.length,4); assert.equal(p.runs.length,3);
  assert.ok(p.bottom>90); assert.ok(p.top<110);
  assert.equal(chart.project([],320,200,4).runs.length,0);
  const zero=chart.project([{date:'2026-12-01',value:'0'}],320,200,4);
  assert.ok(Number.isFinite(zero.samples[0].y));
  assert.equal(zero.samples[0].x,zero.width/2);
  const many=Array.from({length:499},(_,i)=>({date:new Date(Date.UTC(2025,0,i+1)).toISOString().slice(0,10),value:'10'}));
  assert.equal(chart.project(many,320,200,4).samples.length,499);
});
function descendants(n){return [n,...n.children.flatMap(descendants)];}
test('fractional quantities keep their unit on unpriced and quoted trades',()=>{
  const chart=load(), el=new Node('div',chart.document);
  const trade={kind:'sell',instrument_id:'MSFT',currency:'USD',quantity:'2.2307137'};
  const data={portfolio_history:{end:'2026-12-04'},
    asset_price_histories:{'MSFT|USD':{status:'available',currency:'USD',points:[{date:'2026-12-04',price:'404.97'}]}},
    chart_trades:[{...trade,id:'a',trade_date:'2026-12-03'},
      {...trade,id:'b',kind:'buy',trade_date:'2026-12-04',quantity:'24.67577303'}]};
  const cleanup=chart.mount(el,{data,instrumentId:'MSFT',currency:'USD',period:'all',amount:(v,c)=>`${v} ${c}`});
  const buttons=descendants(el).filter(n=>n.tagName==='button');
  assert.equal(buttons.length,2);
  assert.match(buttons[0].textContent,/Без котирування · 2\.2307137\u00a0од\.$/);
  assert.match(buttons[1].textContent,/24\.67577303\u00a0од\.$/);
  for(const button of buttons) assert.equal(button.attrs['aria-label'],button.textContent);
  cleanup();
});
test('mount renders scoped real history, every trade including missing quote, safe labels and cleanup',()=>{
  const chart=load();assert.equal(typeof chart.mount,'function');
  const el=new Node('div',chart.document), selected=[];
  const o={data:{portfolio_history:{end:'2026-12-21'},asset_price_histories:{'i|USD':{status:'available',currency:'USD',points:[{date:'2026-12-20',price:'10'},{date:'2026-12-21',price:'11'}]}},chart_trades:[{id:'<x>',kind:'buy',trade_date:'2026-12-20',instrument_id:'i',account_id:'a',currency:'USD'},{id:'2',kind:'sell',trade_date:'2026-12-20',instrument_id:'i',account_id:'a',currency:'USD'},{id:'3',kind:'buy',trade_date:'2026-12-19',instrument_id:'i',account_id:'a',currency:'USD'}]},instrumentId:'i',accountId:'a',currency:'USD',period:'all',markers:true,amount:(v,c)=>`${v} ${c}`,onEvent:id=>selected.push(id)};
  const cleanup=chart.mount(el,o);
  const nodes=descendants(el), buttons=nodes.filter(n=>n.tagName==='button');
  assert.equal(buttons.length,3);
  buttons.forEach(b=>b.listeners.click());assert.deepEqual(selected,['<x>','2','3']);
  assert.ok(nodes.some(n=>n.tagName==='svg'));
  assert.ok(nodes.some(n=>n.attrs['aria-label']?.includes('2026-12-21')));
  assert.ok(el.listeners.keydown);el.listeners.keydown({key:'End',preventDefault(){}});
  cleanup();cleanup();assert.equal(el.children.length,0);assert.equal(el.listeners.keydown,undefined);
});
test('portfolio scale includes zero without adding observations; native negative prices stay bounded',()=>{
  const chart=load(), rows=[{date:'2026-12-20',value:'100'},{date:'2026-12-21',value:'101'}];
  const absolute=chart.project(rows,320,200,4,undefined,true);
  assert.ok(absolute.bottom<=0);assert.equal(absolute.samples.length,2);
  const negative=chart.project(rows.map(p=>({...p,value:'-10'})),320,200);
  assert.ok(negative.bottom < -10 && negative.top > -10);
});
test('one-day fallback keeps actual previous source date and its trades, never invents a curve',()=>{
  const chart=load(),el=new Node('div',chart.document);
  chart.mount(el,{data:{portfolio_history:{end:'2026-12-21'},asset_price_histories:{'i|USD':{status:'available',currency:'USD',points:[{date:'2026-12-18',price:'10'}]}},chart_trades:[{id:'1',kind:'buy',trade_date:'2026-12-18',account_id:'a',instrument_id:'i',currency:'USD'}]},instrumentId:'i',accountId:'a',currency:'USD',period:'1',amount:(v,c)=>v+' '+c});
  const nodes=descendants(el);assert.equal(nodes.filter(n=>n.tagName==='button').length,1);
  assert.ok(nodes.some(n=>String(n.textContent).includes('Доступні лише денні ціни · 2026-12-18')));
  assert.equal(nodes.filter(n=>n.tagName==='path' && n.attrs.stroke==='#00966d').length,0);
});
test('marker group remains exposed to assistive technology and does not cover the price line',()=>{
  const chart=load(),el=new Node('div',chart.document);
  chart.mount(el,{data:{portfolio_history:{end:'2026-12-21'},asset_price_histories:{'i|USD':{status:'available',currency:'USD',points:[{date:'2026-12-20',price:'10'},{date:'2026-12-21',price:'11'}]}},chart_trades:[{id:'1',kind:'buy',trade_date:'2026-12-20',account_id:'a',instrument_id:'i',currency:'USD'}]},instrumentId:'i',accountId:'a',currency:'USD',period:'all',markers:true,amount:(v,c)=>v+' '+c});
  const nodes=descendants(el),svg=nodes.find(n=>n.tagName==='svg'),marker=nodes.find(n=>n.tagName==='g'&&n.attrs.role==='button');
  assert.equal(svg.attrs.role,'group');
  const circle=marker.children.find(n=>n.tagName==='circle');
  assert.ok(Number(circle.attrs.cy)>167);
  marker.listeners.keydown({key:'Enter',preventDefault(){}});
  assert.equal(nodes.find(n=>n.tagName==='details').open,true);
});
test('portfolio uses existing exact cash-inclusive valuation, account filter and gaps',()=>{
  const chart=load();
  const options={data:{portfolio_history:{end:'2026-12-21',points:[{date:'2026-12-20',gap_before:true,positions:[{account_id:'a',quantity:'1',market_value_usd:'0.1'},{account_id:'b',quantity:'1',market_value_usd:'99'}],cash_valuations:[{account_id:'a',market_value_usd:'0.2'}]},{date:'2026-12-21',positions:[{account_id:'a',quantity:'1',market_value_usd:null}],cash_valuations:[]}]}},accountId:'a',currency:'USD',period:'all'};
  assert.deepEqual(JSON.parse(JSON.stringify(chart.points(options))),[{date:'2026-12-20',value:'0.3',breakBefore:true},{date:'2026-12-21',value:null}]);
  assert.equal(chart.points({...options,currency:'EUR'}).length,0);
});
test('late session response cannot overwrite a remounted chart',async()=>{
  const chart=load(),el=new Node('div',chart.document);let resolve;
  const options={data:{portfolio_history:{end:'2026-12-21'},asset_price_histories:{'i|USD':{status:'available',currency:'USD',points:[{date:'2026-12-21',price:'10'}]}}},instrumentId:'i',currency:'USD',period:'1',amount:(v,c)=>v+' '+c};
  chart.mount(el,{...options,loadSession:()=>new Promise(r=>resolve=r)});await Promise.resolve();
  const cleanup=chart.mount(el,{...options,period:'all'});const current=el.children[0];
  resolve([{time:'2026-12-21T14:00:00Z',price:'999'}]);await new Promise(setImmediate);
  assert.equal(el.children[0],current);assert.ok(!descendants(el).some(n=>String(n.attrs['aria-label']).includes('999')));
  cleanup();
});
test('desktop scale labels use exact source amounts; empty one-day history is explicit',()=>{
  const chart=load(),el=new Node('div',chart.document);el.clientWidth=800;
  const options={data:{portfolio_history:{end:'2026-12-21'},asset_price_histories:{'i|USD':{status:'available',currency:'USD',points:[{date:'2026-12-20',price:'100.000001'},{date:'2026-12-21',price:'101.000001'}]}}},instrumentId:'i',currency:'USD',period:'all',amount:(v,c)=>v+' '+c};
  chart.mount(el,options);
  assert.ok(descendants(el).some(n=>n.tagName==='text' && n.textContent==='101.000001 USD'));
  chart.mount(el,{...options,period:'1',data:{portfolio_history:{end:'2026-12-21'}}});
  assert.ok(descendants(el).some(n=>String(n.textContent).includes('За цей період немає котирувань')));
});
test('touch release keeps readout visible; mouse leave still hides it',()=>{
  const chart=load(),el=new Node('div',chart.document);
  chart.mount(el,{data:{portfolio_history:{end:'2026-12-21'},asset_price_histories:{'i|USD':{status:'available',currency:'USD',points:[{date:'2026-12-20',price:'100'},{date:'2026-12-21',price:'99'}]}}},instrumentId:'i',currency:'USD',period:'all',amount:(v,c)=>v+' '+c});
  const tip=descendants(el).find(n=>n.attrs.class==='tip');
  el.listeners.pointerdown({target:el,clientX:100,pointerType:'touch'});
  assert.equal(tip.style.display,'block');
  el.listeners.pointerleave({pointerType:'touch'});
  assert.equal(tip.style.display,'block');
  el.listeners.pointerleave({pointerType:'mouse'});
  assert.equal(tip.style.display,'none');
});
test('pointer inside an unobserved provider interval reports missing price, keyboard retains actual closes',()=>{
  const chart=load(),el=new Node('div',chart.document);
  chart.mount(el,{data:{portfolio_history:{end:'2026-12-21'},asset_price_histories:{'i|USD':{status:'available',currency:'USD',max_gap_days:4,points:[{date:'2026-12-01',price:'100'},{date:'2026-12-02',price:'99.5'},{date:'2026-12-20',price:'98'},{date:'2026-12-21',price:'97.5'}]}}},instrumentId:'i',currency:'USD',period:'all',amount:(v,c)=>v+' '+c});
  const tip=descendants(el).find(n=>n.attrs.class==='tip');
  el.listeners.pointerdown({target:el,clientX:160,pointerType:'touch'});
  assert.match(tip.textContent,/недоступна/);
  el.listeners.keydown({key:'End',preventDefault(){}});
  assert.match(tip.textContent,/2026-12-21 · 97.5 USD/);
});
test('real intraday bars preserve UTC timestamps and gaps, failure falls back to a single daily dot',async()=>{
  const chart=load(),el=new Node('div',chart.document);
  const options={data:{portfolio_history:{end:'2026-12-21'},asset_price_histories:{'i|USD':{status:'available',currency:'USD',points:[{date:'2026-12-18',price:'10'}]}}},instrumentId:'i',currency:'USD',period:'1',amount:(v,c)=>v+' '+c};
  chart.mount(el,{...options,loadSession:async()=>[{time:'2026-12-21T14:00:00Z',price:'10.123456'},{time:'2026-12-21T14:05:00Z',price:'11.123456',gap_before:true}]});
  await new Promise(setImmediate);
  assert.ok(descendants(el).some(n=>String(n.attrs['aria-label']).includes('2026-12-21T14:05:00Z · 11.123456 USD')));
  assert.equal(descendants(el).filter(n=>n.tagName==='path' && n.attrs.stroke==='#00966d').length,0);
  chart.mount(el,{...options,loadSession:async()=>{throw Error('offline');}});
  await new Promise(setImmediate);
  assert.ok(descendants(el).some(n=>String(n.textContent).includes('Доступні лише денні ціни · 2026-12-18')));
});