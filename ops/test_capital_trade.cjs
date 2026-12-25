const {test} = require('node:test');
const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const target = path.resolve(__dirname, '../admin_service/miniapp/static/miniapp/investment-trade.js');
const api = require(target);
const stop = new Error('render captured');
function render(method, ...args) {
  let html, title;
  global.document = {getElementById: () => ({value:'a'})};
  global.window = {CapitalIcons:{i:()=>'<svg></svg>'},AssetLogos:{render:()=>'<svg></svg>'}};
  const trade = api.create({root:{dataset:{}},state:()=>({accounts:[{id:'a',name:'Test',broker:'IBKR'}],instruments:[{id:'i',name:'Asset',asset_type:'etf',listings:[{ticker:'CSPX.L',currency:'USD',exchange:'yahoo'}]}],positions:[{account_id:'a',instrument_id:'i',currency:'USD',quantity:'2'}],events:[]}),esc:v=>String(v??'').replaceAll('&','&amp;').replaceAll('<','&lt;').replaceAll('"','&quot;'),account:()=> 'Test',localDay:()=> '2026-12-22',isCryptoBroker:()=>false,openDialog:(t,h)=>{title=t;html=h;throw stop;}});
  try { trade[method](...args); } catch(e) { if(e!==stop) throw e; }
  return {html,title};
}
test('add renders prototype search, operation tabs and manual entry',()=>{
  const {html,title}=render('add','a');
  assert.equal(title,'Додати операцію');
  assert.match(html,/class="tabs"/);
  assert.match(html,/class="srch"/);
  assert.match(html,/data-mode="dividend"/);
  assert.match(html,/data-mode="more"/);
  assert.match(html,/data-manual/);
});
test('position opens prototype form with separate scrolling body and actions',()=>{
  const {html,title}=render('position','a','i','USD','sell');
  assert.equal(title,'Продаж');
  assert.match(html,/class="panelbody"/);
  assert.match(html,/class="actions"/);
  assert.match(html,/name="quantity"/);
  assert.match(html,/name="trade_date"/);
  assert.match(html,/class="field"/);
});
test('blocked order shows exact principal without any rounding or floating point',()=>{
  assert.equal(api.orderPrincipal('10','780.00'),'7800.00');
  assert.equal(api.orderPrincipal('2.5','779.50'),'1948.750');
  assert.equal(api.orderPrincipal('0.00001','0.00003'),'0.0000000003');
  assert.equal(api.orderPrincipal('9007199254740993','3'),'27021597764222979');
  for(const invalid of ['-2','0','1e3','', '1'.repeat(25)]) assert.equal(api.orderPrincipal(invalid,'1'),null);
});
test('listing search supports aliases ISIN and punctuation',()=>{
  const item={name:'Asset',isin:'IE00B5BMR087',aliases:['S&P 500']};
  for(const query of ['cspxl','CSPX.L','IE00B5BMR087','s&p']) assert.equal(api.matchListing(item,{symbol:'CSPX.L'},query),true);
  assert.equal(api.matchListing(item,{symbol:'CSPX.L'},'unknown'),false);
});
test('quote sessions reject stale dates and wrong currency without fabricated prices',async()=>{
  const pending=[],paint=[];
  const session=api.quoteSession(key=>new Promise(resolve=>pending.push({key,resolve})),q=>paint.push(q));
  const key={provider:'yahoo',symbol:'CSPX.L',currency:'USD',date:'2026-12-22'};
  const old=session.load(key),fresh=session.load({...key,date:'2026-12-21'});
  pending[0].resolve({...key,status:'exact',source:'fixture',price:'10'});
  await old; assert.equal(paint.length,0);
  pending[1].resolve({...key,date:'2026-12-21',currency:'EUR',status:'exact',source:'fixture',price:'10'});
  await fresh; assert.deepEqual(paint,[{status:'missing'}]);
});
test('concurrent exact quote requests coalesce and failures remain retryable',async()=>{
  let count=0,resolve; const paint=[];
  const key={provider:'yahoo',symbol:'CSPX.L',currency:'USD',date:'2026-12-22'};
  const session=api.quoteSession(()=>{count++;return new Promise(r=>resolve=r);},q=>paint.push(q));
  const first=session.load(key),second=session.load(key);
  resolve({...key,status:'exact',source:'fixture',price:'12.34'});
  await Promise.all([first,second]); assert.equal(count,1); assert.equal(paint.length,1);
  const failure=api.quoteSession(async()=>{throw Error('offline');},q=>paint.push(q));
  await failure.load(key); assert.deepEqual(paint.at(-1),{status:'retry'});
});
test('entry layout scopes its scrolling form to the native capital dialog',()=>{
  const file=path.resolve(__dirname,'../admin_service/miniapp/static/miniapp/investment-entry.css');
  const css=fs.existsSync(file)?fs.readFileSync(file,'utf8'):'';
  assert.match(css,/#investmentsApp\.capital-ready #invDialog \.quick-trade\s*\{[^}]*display:\s*flex/);
  for(const selector of css.matchAll(/([^{}]+)\{/g)) assert.ok(selector[1].trim().startsWith('#investmentsApp.capital-ready #invDialog'));
});
