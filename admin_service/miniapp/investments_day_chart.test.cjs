const assert = require('node:assert/strict');
const {test} = require('node:test');
const {dashboardHistorySeries,dashboardPosition,positionPerformance,openPositionMetrics,firstPurchaseDay} = require('./static/miniapp/vydno-mobile.js');
const {chartTimestamp,seriesRuns} = require('./static/miniapp/portfolio-area.js');

test('purchase range starts at the first buy, not a sale, later top-up or quote', () => {
  const buy = trade_date => ({kind:'buy',trade_date});
  const trades = [buy('2026-06-20'), {kind:'sell',trade_date:'2025-01-01'}, buy('2026-04-05')];
  assert.equal(firstPurchaseDay(trades,'2026-06-20'),'2026-04-05');
  assert.equal(firstPurchaseDay(trades,'2026-04-05'),'2026-04-05');
  assert.equal(firstPurchaseDay([buy('2026-02-30'),...trades],'2026-04-01'),null);
  assert.equal(firstPurchaseDay([],'2026-06-20'),null);
});

test('asset purchase range belongs to one account, instrument and currency and includes today', () => {
  const position = {account_id:'a',instrument_id:'stock',currency:'USD'};
  const buy = {...position,kind:'buy',trade_date:'2026-05-01'};
  const unrelated = [
    {...buy,account_id:'b'}, {...buy,instrument_id:'etf'}, {...buy,currency:'EUR'},
    {...buy,kind:'opening_position'}, {...buy,kind:'sell'}, {...buy,trade_date:null},
    {...buy,trade_date:'2026-02-30'}, {...buy,trade_date:'2026-06-21'},
  ];
  const end = '2026-06-20';
  assert.equal(firstPurchaseDay(unrelated,end,position),null);
  const today = {...buy,trade_date:end+'T09:00:00Z'};
  assert.equal(firstPurchaseDay([...unrelated,today],end,position),end);
  assert.equal(firstPurchaseDay([today,...unrelated,buy],end,position),buy.trade_date);
});

const history = {start:'2026-12-12',end:'2026-12-13',points:[
  {date:'2026-12-12',positions:[{account_id:'a',market_value_usd:'100'}],cash_valuations:[{account_id:'a',market_value_usd:'20'}]},
  {date:'2026-12-13',positions:[{account_id:'a',market_value_usd:'100'}],cash_valuations:[{account_id:'a',market_value_usd:'20'}]},
]};
const periods = {windows:{'1':{start:'2026-12-12'},'7':{start:'2026-12-06'}}};

test('1-day period never connects two carried daily closes as an intraday chart', () => {
  const {series,reason} = dashboardHistorySeries(history,periods,'1','a');
  assert.deepEqual(series,[]);
  assert.match(reason,/внутрішньоденн/i);
});

test('other periods preserve dated real portfolio valuations without inventing points', () => {
  const {series,reason} = dashboardHistorySeries(history,periods,'7','a');
  assert.deepEqual(series,[{date:'2026-12-12',value:'120'},{date:'2026-12-13',value:'120'}]);
  assert.equal(reason,null);
});

test('out-of-period Friday quote never reports 0% as a measured 1-day price change', () => {
  const row = {account_id:'a',instrument_id:'stock',currency:'USD',price:'100',market_value:'100',valuation_date:'2026-12-11'};
  const daily = {status:'available',currency:'USD',provider:'yahoo',points:[{date:'2026-12-10',price:'99'},{date:'2026-12-11',price:'100'}]};
  const result = dashboardPosition(row,daily,periods,'1','2026-12-13','2026-12-10');
  assert.equal(result.move,null);
  assert.equal(result.row.cost_currency,null);
});

test('a live crypto quote against a daily close is not a measured intraday move or P&L', () => {
  const row = {account_id:'a',instrument_id:'eth',currency:'USD',price:'102',market_value:'102',valuation_date:'2026-12-13'};
  const daily = {status:'available',currency:'USD',provider:'binance',points:[{date:'2026-12-11',price:'100'},{date:'2026-12-12',price:'101'}]};
  const periodsWithCost={windows:{'1':{start:'2026-12-12',positions:{'a|eth|USD':{new_cost:'0',opening_quantity:'1'}}}}};
  const result=dashboardPosition(row,daily,periodsWithCost,'1','2026-12-13','2026-12-11');
  assert.equal(result.move,null);
  assert.equal(result.row.cost_currency,null);
});

test('a real timestamped USD series uses per-account values and never daily carried closes', () => {
  const intraday={status:'available',start:'2026-12-12T12:00:00+00:00',end:'2026-12-13T12:00:00+00:00',points:[
    {time:'2026-12-13T11:00:00+00:00',account_valuations:[{account_id:'a',market_value_usd:'112.25'},{account_id:'b',market_value_usd:'44'}]},
    {time:'2026-12-13T11:05:00+00:00',account_valuations:[{account_id:'a',market_value_usd:'114.50'},{account_id:'b',market_value_usd:null}]},
  ]};
  assert.deepEqual(dashboardHistorySeries(history,periods,'1','a',intraday).series,[
    {date:'2026-12-13T11:00:00+00:00',value:'112.25'},
    {date:'2026-12-13T11:05:00+00:00',value:'114.50'},
  ]);
  assert.deepEqual(dashboardHistorySeries(history,periods,'1','',intraday).series,[
    {date:'2026-12-13T11:00:00+00:00',value:'156.25'},
    {date:'2026-12-13T11:05:00+00:00',value:null},
  ]);
});

function verifiedDay() {
  const row={account_id:'a',instrument_id:'eth',currency:'USD',quantity:'2',price:'101.99',market_value:'203.98',market_value_usd:'203.98',quote_as_of:'2026-12-13T11:59:00Z',valuation_status:'available',cost_currency:'10'};
  const intraday={status:'available',currency:'USD',start:'2026-12-12T12:00:00Z',end:'2026-12-13T12:00:00Z',position_baselines:{'a|eth|USD':{baseline_market_value_usd:'200',first_quote_as_of:'2026-12-12T12:00:00Z',last_quote_as_of:'2026-12-13T11:55:00Z',status:'moving'}}};
  return {row,intraday};
}
const dayPosition=(row,intraday)=>dashboardPosition(row,null,periods,'1','2026-12-13',null,intraday);

test('verified intraday crypto baseline drives exact +1.99% row and aggregate without mutation',()=>{
  const {row,intraday}=verifiedDay(), original=JSON.stringify({row,intraday});
  const result=dayPosition(row,intraday);
  assert.equal(result.move?.percent,'1.99');
  assert.equal(positionPerformance(result.row).pnl,'3.98');
  assert.deepEqual(openPositionMetrics([result.row],{}),{basis:'200',pnl:'3.98',percent:'1.99'});
  assert.equal(JSON.stringify({row,intraday}),original);
});

test('certified closed stock has zero P&L but never a measured price 0%',()=>{
  const {row,intraday}=verifiedDay();
  Object.assign(row,{price:'100',market_value:'200',market_value_usd:'200',quote_as_of:'2026-12-11T21:00:00Z'});
  Object.assign(intraday.position_baselines['a|eth|USD'],{status:'carried_market_closed',first_quote_as_of:row.quote_as_of,last_quote_as_of:row.quote_as_of});
  const result=dayPosition(row,intraday);
  assert.equal(result.move,null);
  assert.equal(positionPerformance(result.row).pnl,'0');
  for (const patch of [{price:'101',market_value:'202',market_value_usd:'202'},{quote_as_of:'2026-12-11T21:00:01Z'},{valuation_status:'stale'}]) {
    const unknown=dayPosition({...row,...patch},intraday);
    assert.equal(unknown.move,null);
    assert.equal(unknown.row.cost_currency,null);
    assert.equal(openPositionMetrics([unknown.row],{}).pnl,null);
  }
});

test('stale, incompatible, unknown and non-USD baselines keep row and aggregate unknown',()=>{
  const cases=[
    (r,i)=>{r.valuation_status='stale';},
    (r,i)=>{r.quote_status='stale';},
    (r,i)=>{r.quote_as_of='2026-12-13T11:40:00Z';},
    (r,i)=>{r.quote_as_of='2026-12-13T12:01:00Z';},
    (r,i)=>{r.quote_as_of=null;},
    (r,i)=>{r.market_value_usd=null;r.usd_exclusion='missing_fx';},
    (r,i)=>{r.currency='USDT';},
    (r,i)=>{i.status='unavailable';i.reason='intraday_cash_incomplete';},
    (r,i)=>{i.status='unavailable';i.reason='intraday_ledger_timestamp_required';},
    (r,i)=>{i.status='unavailable';i.reason='intraday_fx_required';},
    (r,i)=>{i.stale=true;},
    (r,i)=>{delete i.position_baselines['a|eth|USD'];},
    (r,i)=>{i.position_baselines['a|eth|USD'].status='unavailable';},
    (r,i)=>{i.position_baselines['a|eth|USD'].baseline_market_value_usd=null;},
    (r,i)=>{i.position_baselines['a|eth|USD'].last_quote_as_of='2026-12-13T11:30:00Z';},
  ];
  for (const change of cases) {
    const {row,intraday}=verifiedDay();change(row,intraday);
    const result=dayPosition(row,intraday);
    assert.equal(result.move,null,String(change));
    assert.equal(positionPerformance(result.row).pnl,null,String(change));
    assert.equal(openPositionMetrics([result.row],{}).pnl,null,String(change));
  }
});

test('one unknown account baseline poisons aggregate, not a valid other-account row',()=>{
  const {row,intraday}=verifiedDay();
  const good=dayPosition(row,intraday), unknown=dayPosition({...row,account_id:'b'},intraday);
  assert.equal(positionPerformance(good.row).pnl,'3.98');
  assert.equal(openPositionMetrics([good.row,unknown.row],{}).pnl,null);
});

test('switching 1D to 7D and back retains daily comparison and canonical acquisition basis',()=>{
  const {row,intraday}=verifiedDay();
  const daily={status:'available',currency:'USD',provider:'yahoo',points:[{date:'2026-12-06',price:'90'}]};
  const windows={windows:{'7':{start:'2026-12-06',positions:{'a|eth|USD':{new_cost:'0',opening_quantity:'2'}}}}};
  assert.equal(dayPosition(row,intraday).move.percent,'1.99');
  const week=dashboardPosition(row,daily,windows,'7','2026-12-13',null,intraday);
  assert.equal(week.move.percent,'13.32');
  assert.equal(positionPerformance(week.row).pnl,'23.98');
  assert.equal(dayPosition(row,intraday).move.percent,'1.99');
  assert.equal(row.cost_currency,'10');
});

test('chart timestamp parser keeps actual intraday time instead of appending UTC midnight', () => {
  assert.equal(chartTimestamp('2026-12-13T11:05:00+00:00'),Date.parse('2026-12-13T11:05:00Z')/1000);
  assert.equal(chartTimestamp('2026-12-13'),Date.parse('2026-12-13T00:00:00Z')/1000);
  assert.equal(chartTimestamp('not-a-price-time'),null);
});

test('a real market-session gap splits the area series rather than drawing a fake overnight line', () => {
  const input={status:'available',start:'2026-12-12T11:00:00Z',end:'2026-12-13T11:00:00Z',points:[
    {time:'2026-12-12T14:35:00Z',account_valuations:[{account_id:'a',market_value_usd:'100'}]},
    {time:'2026-12-12T14:40:00Z',account_valuations:[{account_id:'a',market_value_usd:'101'}]},
    {time:'2026-12-13T10:00:00Z',gap_before:true,account_valuations:[{account_id:'a',market_value_usd:'102'}]},
    {time:'2026-12-13T10:05:00Z',account_valuations:[{account_id:'a',market_value_usd:'103'}]},
  ]};
  const rows=dashboardHistorySeries(history,periods,'1','a',input).series;
  assert.equal(rows[2].breakBefore,true);
  const runs=seriesRuns(rows.map(row=>({time:chartTimestamp(row.date),value:row.value,breakBefore:row.breakBefore})));
  assert.equal(runs.length,2);
  assert.deepEqual(runs[0].filter(p=>p.value!=null).map(p=>p.value),[100,101]);
  assert.deepEqual(runs[1].map(p=>p.value),[102,103]);
});
