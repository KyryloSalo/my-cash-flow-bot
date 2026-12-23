const {test} = require('node:test');
const assert = require('node:assert/strict');
const {quoteSession, matchListing, selectionKey, fundingHint} = require('../admin_service/miniapp/static/miniapp/investment-trade.js');
test('minimum top-up rounds up only for supported cent units, never through Number', () => {
  assert.equal(fundingHint('1208.4077707853','USD'), '1208.41');
  assert.equal(fundingHint('0.00000001','EUR'), '0.01');
  assert.equal(fundingHint('1.2300','UAH'), '1.23');
  assert.equal(fundingHint('9999999999999999.99999','GBP'), '10000000000000000.00');
  assert.equal(fundingHint('0.00000001','BTC'), '0.00000001');
  assert.equal(fundingHint('3.099','USDT'), '3.099');
  assert.equal(fundingHint('75','USD'), '75.00');
});
const base = {symbol:'CSPX.L',provider:'yahoo',currency:'USD',date:'2026-12-03'};
const quote = {...base, status:'exact', source:'yahoo', price:'780.00'};

test('saved Binance listings use the provider route and preserve their identity',()=>{
  assert.equal(selectionKey({...base,provider:'Binance'}), selectionKey({...base,provider:'binance'}));
});

test('listing identity does not merge venues, currencies or symbols',()=>{
  for (const row of [{...base,mic:'XLON'},{...base,currency:'EUR'},{...base,symbol:'CSPX.AS'}]) {
    assert.notEqual(selectionKey(row), selectionKey(base));
  }
  const row = {name:'iShares Core S&P 500',isin:'IE00B5BMR087'};
  for(const term of ['cspx', 'CSPX-L','ie00b5bmr087','S&P 500']) assert.ok(matchListing(row,base,term));
});
test('A→B→C stale answers ignored, manual input invalidates late answers, requests coalesced', async()=>{
  const resolvers = [], updates=[];
  const session = quoteSession(()=>new Promise(resolve=>resolvers.push(resolve)), q=>updates.push(q));
  const a=session.load(base), b=session.load({...base,date:'2026-12-04'}), c=session.load(base);
  assert.equal(resolvers.length,2);
  resolvers[0](quote); await c;
  resolvers[1]({...quote,date:'2026-12-04',price:'700'}); await Promise.all([a,b]);
  assert.deepEqual(updates,[quote]);
  const d=session.load({...base,date:'2026-12-01'});session.invalidate();
  resolvers[2]({...quote,date:'2026-12-01'}); await d;
  assert.deepEqual(updates,[quote]);
});
test('wrong symbol, future, wrong unit, zero, adjacent exact date never offered',async()=>{
  for (const variant of [{symbol:'CSPX.AS'}, {date:'2026-12-04',status:'previous'}, {currency:'GBP'}, {price:'0'}, {date:'2026-12-02'}]) {
    let actual; await quoteSession(async()=>({...quote,...variant}), value=>{actual=value;}).load(base);
    assert.equal(actual.status,'missing');
  }
});
test('previous close requires explicit selection; transport failure is retryable',async()=>{
  let actual, n=0;
  const session=quoteSession(async()=>{if(!n++)throw Error('offline');return {...quote,date:'2026-12-02',status:'previous'};},value=>{actual=value;});
  await session.load(base);assert.equal(actual.status,'retry');
  await session.load(base);assert.equal(actual.status,'previous');
});
