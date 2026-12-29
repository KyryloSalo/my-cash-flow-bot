const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const { test } = require('node:test');
const source = fs.readFileSync(path.join(__dirname, 'static/miniapp/investments.js'), 'utf8');

test('visible shell and download errors use normal-user copy while secure demo routing stays', () => {
  const template = fs.readFileSync(path.join(__dirname, 'templates/miniapp/_investments.html'), 'utf8');
  assert.doesNotMatch(template, /Демонстраційний портфель/);
  assert.doesNotMatch(source, /Не вдалося завантажити демонстраційний експорт/);
  assert.match(source, /root.closest\("\[data-investments-demo\]"\)/);
  assert.match(source, /if \(capital\) \{/);
});

test('authenticated refresh shares aliases with UI renderers, retaining IDs and source evidence', async () => {
  const response = { revision: 1, accounts: [{ id: 'seed', name: 'ДЕМО · Портфель 1', broker: 'DEMO USD' }], events: [], replay: { events: {} } };
  const context = vm.createContext({
    demo: true, response, Date,
    $: () => ({}), request: async () => response, stateUrl: () => '/authenticated-state',
    readLoading: { end() {} }, invalidateTax() {}, closeDialog() {},
    render() { context.rendered = context.data; },
    stateGeneration: 0, stateRequests: 0, loaded: false, scopeNeedsRefresh: false,
    appendingJournal: false, data: { accounts: [], events: [] },
  });
  const projection = source.slice(source.indexOf('  function presentationState('), source.indexOf('  function account('));
  const refresh = source.slice(source.indexOf('  async function refreshEvents('), source.indexOf('  function eventById('));
  vm.runInContext(projection + refresh, context);
  await context.refreshEvents();
  assert.equal(context.rendered.accounts[0].name, 'Портфель 1');
  assert.equal(context.rendered.accounts[0].id, 'seed');
  assert.equal(context.rendered.events, response.events);
  assert.equal(response.accounts[0].name, 'ДЕМО · Портфель 1');
});

function project(response, demo) {
  const start = source.indexOf('  function presentationState(');
  const end = source.indexOf('  function account(', start);
  assert.ok(start >= 0 && end > start, 'authenticated state needs a canary-only presentation boundary');
  const context = vm.createContext({ demo, response });
  vm.runInContext(source.slice(start, end) + '\nresult = presentationState(response);', context);
  return context.result;
}

test('exact seeded canary accounts get natural names without changing canonical payload or money', () => {
  const response = { revision: 7, scope: { type: 'personal' }, accounts: [1, 2].map(slot => ({
    id: `account-${slot}`, name: `ДЕМО · Портфель ${slot}`, broker: 'DEMO USD', cash_mode: 'complete',
    opening_cash: [{ amount: '123.4567890123456789', currency: 'USD' }]
  })), events: [{ account_id: 'account-1', raw_source: { synthetic: true } }] };
  const before = JSON.stringify(response);
  const shown = project(response, true);
  assert.equal(shown.accounts[0].name, 'Портфель 1');
  assert.equal(shown.accounts[1].name, 'Портфель 2');
  assert.equal(shown.accounts[0].broker, 'Брокерський рахунок');
  assert.equal(shown.accounts[0].id, response.accounts[0].id);
  assert.equal(shown.accounts[0].opening_cash, response.accounts[0].opening_cash);
  assert.equal(shown.events, response.events);
  assert.equal(shown.scope, response.scope);
  assert.equal(JSON.stringify(response), before);
  assert.match(source, /data = presentationState\(response\);/, 'all renderers and dialogs receive the display projection');
});

test('normal users and non-seed account names are never rewritten', () => {
  const response = { accounts: [
    { id: 'a', name: 'ДЕМО · Портфель 1', broker: 'DEMO USD' },
    { id: 'b', name: 'ДЕМО · Портфель 3', broker: 'DEMO USD' },
    { id: 'c', name: 'My demo account', broker: 'DEMO USD' },
    { id: 'd', name: 'ДЕМО · Портфель 2', broker: 'My broker' }
  ] };
  assert.equal(project(response, false), response);
  const shown = project(response, true);
  for (const index of [1, 2, 3]) assert.equal(shown.accounts[index], response.accounts[index]);
});

test('import preview shows dividend, withholding and exact purchase debit before confirmation', () => {
  const section = (from, to) => {
    const start = source.indexOf(from), end = source.indexOf(to, start);
    assert.ok(start >= 0 && end > start, from);
    return source.slice(start, end);
  };
  const context = vm.createContext({
    demo: true, capital: true, kinds: { dividend: 'Дивіденди', buy: 'Купівля' }, warningsHTML: () => '',
  });
  vm.runInContext([
    section('  const esc =', '  function ticker('),
    section('  function presentationState(', '  function account('),
    section('  function decimalAdd(', '  function tools('),
    section('  const tradePrice =', '  function tradeAssetCard('),
    section('  function rowsHTML(', '\n'),
    section('  function importSummary(', '  async function preview('),
  ].join('\n'), context);
  const common = { account_id: 'a', trade_date: '2026-12-22', currency: 'USD' };
  const state = {
    accounts: [{ id: 'a', name: 'ДЕМО · Портфель 1', broker: 'DEMO USD' }],
    instruments: [{ id: 'm', name: 'MSFT' }, { id: 'p', name: 'AAPL' }],
    proposed_events: [
      { ...common, id: 'd', kind: 'dividend', instrument_id: 'm', gross: '12.30', withheld: '0.05', withheld_currency: 'EUR' },
      { ...common, id: 'b', kind: 'buy', instrument_id: 'p', quantity: '1', price: '240.00' },
    ],
    replay: { events: { b: { gross: '240.00', currency: 'USD', fees: [
      { amount: '0.50', currency: 'USD' }, { amount: '1.25', currency: 'EUR' },
    ] } } },
  };
  const before = JSON.stringify(state);
  const summary = context.importSummary(state, { events: [...state.proposed_events, { gross: '999.00' }] }).replaceAll('\u00a0', ' ');
  for (const detail of ['12,30 USD', '0,05 EUR', '240,50 USD', '0,50 USD', '1,25 EUR', 'Уже враховано']) {
    assert.ok(summary.includes(detail), detail);
  }
  assert.doesNotMatch(summary, /ДЕМО|999,00/);
  assert.equal(JSON.stringify(state), before);
});
