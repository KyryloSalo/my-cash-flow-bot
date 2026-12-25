const {test}=require('node:test');
const assert=require('node:assert/strict');
const ui=require('../admin_service/miniapp/static/miniapp/vydno-mobile.js');
test('custom dashboard values the end-date lots, never a newer price, adjacent date or another account',()=>{
 const positions={'a|i|USD':{quantity:'6',opening_quantity:'4',new_cost:'244'},'b|i|USD':{quantity:'1',opening_quantity:'1',new_cost:'0'}};
 const range={start:'2026-03-24',end:'2026-03-30'};
 const points=[{date:'2026-03-23',price:'50'},{date:range.start,price:'100'},{date:range.end,price:'120'},{date:'2026-03-31',price:'500'}];
 const marked=(changes={},bars=points)=>ui.customDashboardPositions({...range,positions,...changes},range,
   {'i|USD':{status:'available',currency:'USD',points:bars}},'a',{});
 const selected=marked();
 assert.equal(selected.size,1);
 const value=selected.get('a|i|USD');
 assert.equal(ui.positionPerformance(value.row).pnl,'76');
 assert.equal(value.move.percent,'20.00');
 assert.equal(marked({end:'2026-03-31'}).size,0);
 for(const result of [marked({},points.slice(2)),marked({},points.slice(0,2)),marked({split_dates:{i:'2026-03-27'}})]) {
   assert.equal(ui.positionPerformance(result.get('a|i|USD').row).pnl,null);
 }
});
test('dashboard seven-day basis uses the same six-day offset as the canary graph',()=>{
 const row={account_id:'a',instrument_id:'i',currency:'USD',market_value:'100',price:'100',valuation_date:'2026-12-21'};
 const bucket=x=>({start:x,positions:{'a|i|USD':{opening_quantity:'1',new_cost:'0'}}});
 const history={status:'available',currency:'USD',points:[{date:'2026-12-14',price:'50'},{date:'2026-12-15',price:'80'}]};
 const input={windows:{'7':bucket('2026-12-14'),'7_calendar':bucket('2026-12-15')}};
 assert.equal(ui.dashboardPosition(row,history,input,'7','2026-12-21',null,null,true).row.cost_currency,'80');
 assert.equal(ui.dashboardPosition(row,history,input,'7','2026-12-21',null,null,false).row.cost_currency,'50');
});
const {absolutePriceRange}=require('../admin_service/miniapp/static/miniapp/portfolio-area.js');
test('portfolio absolute valuation retains zero metadata without adding observations',()=>{
 const rows=[{date:'2026-12-01',value:'121000'},{date:'2026-12-02',value:'118000'}];
 const before=JSON.stringify(rows);
 assert.deepEqual(absolutePriceRange(rows),{minValue:0,maxValue:121000});
 assert.equal(JSON.stringify(rows),before);
});
test('calendar periods clamp leap days and count seven inclusive calendar days',()=>{
 assert.deepEqual(ui.periodBounds('7','2026-01-01'),{start:'2025-12-26',end:'2026-01-01'});
 assert.deepEqual(ui.periodBounds('30','2024-03-31'),{start:'2024-02-29',end:'2024-03-31'});
 assert.deepEqual(ui.periodBounds('365','2024-02-29'),{start:'2023-02-28',end:'2024-02-29'});
});
test('custom range preserves inclusive boundaries and rejects reversed or future dates',()=>{
 assert.deepEqual(ui.periodBounds('custom','2026-12-21',{start:'2026-12-05',end:'2026-12-05'}),{start:'2026-12-05',end:'2026-12-05'});
 assert.throws(()=>ui.periodBounds('custom','2026-12-21',{start:'2026-12-06',end:'2026-12-05'}));
 assert.throws(()=>ui.periodBounds('custom','2026-12-21',{start:'2026-12-21',end:'2026-12-22'}));
});
test('portfolio custom history excludes adjacent days without inventing values',()=>{
 const history={points:['2024-02-28','2024-02-29','2024-03-01'].map(date=>({date,positions:[{account_id:'a',quantity:'1',market_value_usd:'10'}]}))};
 assert.deepEqual(ui.dashboardHistorySeries(history,{windows:{custom:{start:'2024-02-29',end:'2024-02-29'}}},'custom','a').series,[{date:'2024-02-29',value:'10'}]);
});
test('native price range is positive, padded and finite for narrow flat single and micro series',()=>{
 for(const values of [[97.5,100],[100],[100,100],[1e-8,9.75e-9]]) {
  const r=ui.nativePriceRange(values); assert.ok(r.bottom>0);assert.ok(r.bottom<Math.min(...values));assert.ok(r.top>Math.max(...values));assert.ok(Number.isFinite(r.top-r.bottom));
 }
});
