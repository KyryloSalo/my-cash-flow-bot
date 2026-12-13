const assert = require('node:assert/strict');
const fs = require('node:fs');
const path = require('node:path');
const vm = require('node:vm');
const { test } = require('node:test');

const html = fs.readFileSync(path.join(__dirname, 'templates/miniapp/index.html'), 'utf8');
const entry = '/app/investments/';

function dashboard() {
  const links = ['modeInvestmentsLink'].map(id => ({
    id, hidden: true,
    removeAttribute(name) { delete this[name]; },
    setAttribute(name, value) { this[name] = value; },
  }));
  const group = { id: 'appModeSwitch', hidden: true };
  const pending = [];
  const context = vm.createContext({
    document: {
      hidden: false,
      getElementById: id => id === 'dashboardApp' ? { hidden: false } : id === group.id ? group : links.find(link => link.id === id),
      querySelectorAll: () => [],
      addEventListener() {},
    },
    window: { scrollTo() {}, addEventListener() {} },
    sessionEstablished: true,
    dashboardEntryUrl: '/app/api/dashboard-entry',
    getJson: () => new Promise((resolve, reject) => pending.push({ resolve, reject })),
  });
  for (const [start, end] of [['showScreen', 'setupNavigation'], ['setInvestmentsEntry', 'loadLiveDashboard']]) {
    const from = html.indexOf(`      function ${start}(`);
    const to = html.indexOf(`      function ${end}(`, from);
    assert.ok(from >= 0 && to > from);
    vm.runInContext(html.slice(from, to), context);
  }
  function expectLinks(visible) {
    assert.equal(group.hidden, !visible, 'mode switch visibility');
    for (const link of links) {
      assert.equal(link.href, visible ? entry : undefined, link.id);
    }
  }
  return { context, pending, expectLinks };
}

test('Status discovers newly enabled mode switch and removes entry on denial', async () => {
  const { context, pending, expectLinks } = dashboard();
  const first = context.showScreen('status');
  assert.equal(pending.length, 1);
  pending[0].resolve({ investments_entry_url: entry });
  await first;
  expectLinks(true);
  const second = context.showScreen('status');
  pending[1].resolve({});
  await second;
  expectLinks(false);
});

test('stale grant cannot undo a later failed check or session reset', async () => {
  const { context, pending, expectLinks } = dashboard();
  context.setInvestmentsEntry(entry);
  expectLinks(true);
  const old = context.showScreen('status');
  const latest = context.showScreen('status');
  pending[1].reject(new Error('offline'));
  await latest;
  pending[0].resolve({ investments_entry_url: entry });
  await old;
  expectLinks(false);
  const beforeReset = context.showScreen('status');
  context.setInvestmentsEntry(null);
  pending[2].resolve({ investments_entry_url: entry });
  await beforeReset;
  expectLinks(false);
});

test('foreign and missing URLs never get clickable links', () => {
  const { context, expectLinks } = dashboard();
  for (const invalid of ['//example.org/app/investments/', '/app/investments/?user=1', undefined]) {
    context.setInvestmentsEntry(entry);
    context.setInvestmentsEntry(invalid);
    expectLinks(false);
  }
});
