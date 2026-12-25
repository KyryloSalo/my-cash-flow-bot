"""Public-mode import and note-only edit through the loopback investment PWA."""

import os
from pathlib import Path
from decimal import Decimal
from unittest.mock import patch
from concurrent.futures import ThreadPoolExecutor
from django.db import transaction, connection, connections
from playwright.sync_api import sync_playwright, expect
from investments import services
from investments.models import InvestmentAccount, Instrument, InvestmentEvent, ImportBatch, IdempotencyReceipt
from miniapp.acceptance_mode_navigation import CanaryModeBrowserAcceptance
from miniapp.acceptance_trade_paths import capital, navigate, add_trade, open_event


class TradeImportAcceptance(CanaryModeBrowserAcceptance):
    def test_csv(self):
        assert self.live_server_url.startswith(("http://localhost:", "http://127.0.0.1:"))
        folder = Path(os.environ["TRADE_CAPTURES"]) / "csv"
        folder.mkdir(exist_ok=True)
        owner = self.users[0]
        account = InvestmentAccount.objects.get(scope__is_demo=True, owner_user_id=owner.pk)
        account.cash_mode = "complete"
        account.opening_cash = [{"amount": "50000", "currency": "USD", "date": "2024-01-01"}]
        account.save()
        security = Instrument.objects.create(
            scope=account.scope,
            owner_user_id=owner.pk,
            name="Test ETF",
            asset_type="etf",
            listings=[dict(ticker="CSPX.L", exchange="yahoo", currency="USD", mic="")],
        )
        cookies = [self.session_cookie(owner) for _ in range(2)]

        def raw():
            try:
                with transaction.atomic():
                    with connection.cursor() as cur:
                        cur.execute("SET TRANSACTION READ ONLY")
                    return list(
                        InvestmentEvent.objects.filter(
                            scope_id=account.scope_id, deleted_at__isnull=True
                        ).values_list("payload", flat=True)
                    )
            finally:
                connections.close_all()

        csv = b"id,external_id,kind,account_id,instrument_id,trade_date,settlement_date,quantity,price,currency,sequence,note\r\nbuy-fixture-1,broker-fixture-1,buy,acc,fund,2026-12-03,2026-12-04,2.125,779.50,USD,1,statement\r\n"
        with (
            ThreadPoolExecutor(1) as worker,
            patch.object(services, "market_valuations", side_effect=lambda x: x),
            sync_playwright() as pw,
        ):
            browser = pw.chromium.launch(headless=True)
            try:
                ctx = browser.new_context(
                    is_mobile=True,
                    has_touch=True,
                    viewport={"width": 375, "height": 812},
                    service_workers="block",
                )
                ctx.add_cookies([cookies[0]])
                page = ctx.new_page()
                page.set_default_timeout(8000)
                loc = page.locator
                requests = []
                errors = []
                page.on("pageerror", lambda e: errors.append(e.name))
                page.on(
                    "request", lambda req: requests.append(1) if "trade-close/" in req.url else None
                )
                page.route(
                    "**/*",
                    lambda route: (
                        route.continue_()
                        if route.request.url.startswith(self.live_server_url + "/")
                        else route.abort()
                    ),
                )

                def load():
                    page.goto(self.live_server_url + "/app/?source=pwa", wait_until="networkidle")
                    loc("#modeInvestmentsLink").click()
                    expect(loc("[data-inv-nav=add]")).to_be_enabled()

                def state():
                    response = ctx.request.get(self.live_server_url + "/app/api/investments/state/")
                    self.assertEqual(response.status, 200)
                    return response.json()

                def snap(name):
                    page.screenshot(path=folder / (name + ".png"), animations="disabled")

                def db():
                    return worker.submit(raw).result(timeout=10)

                load()
                initial = state()
                self.assertEqual(db(), [])
                if capital(page):
                    navigate(page, 'operations')
                    snap("manage")
                    loc('vydno-capital [data-a="import"]').tap()
                else:
                    add_trade(page)
                    loc("#invAssetPicker details summary").click()
                    loc("#invAssetPicker [data-inv-action=manage]").click()
                    snap("manage")
                    loc("#invDialog [data-inv-action=import]").click()
                loc("#invImportForm [name=file]").set_input_files(
                    dict(name="fixture.csv", mimeType="text/csv", buffer=csv)
                )
                snap("import")
                loc("#invImportForm button[type=submit]").click()
                mapping = loc("#invImportMapForm")
                mapping.locator("[name=accounts_0]").select_option(str(account.pk))
                mapping.locator("[name=instruments_0]").select_option(str(security.pk))
                snap("mapping")
                mapping.locator("button[type=submit]").click()
                expect(loc("#invConfirm")).to_be_visible()
                snap("preview")
                review = loc("#invDialogBody")
                for detail in ("Нових операцій", "Купівля", "CSPX.L", "03.12.2026", "2,125", "779,50 USD"):
                    expect(review).to_contain_text(detail)
                expect(review.locator("[data-import-review] dd").first).to_have_text("1")
                loc("#invConfirm").tap(trial=True)
                self.assertEqual(db(), [])
                self.assertEqual(initial["revision"], state()["revision"])
                loc("#invConfirm").click()
                expect(loc("#invDialog")).not_to_be_visible()
                before = state()
                old = db()
                self.assertEqual(len(old), 1)
                self.assertEqual(len(before["instruments"]), 1)
                self.assertEqual(len(before["events"]), 1)
                self.assertEqual(Decimal(old[0]["price"]), Decimal("779.50"))
                self.assertEqual(old[0]["settlement_date"], "2026-12-04")
                self.assertIn("raw_source", old[0])
                self.assertEqual(
                    Decimal(before["cash"][str(account.pk)]["USD"]),
                    Decimal("50000") - Decimal("2.125") * Decimal("779.50"),
                )
                print(
                    "TRADE CSV single import, explicit mapping to existing, preview read-only, confirmed price, cash, raw source",
                    flush=True,
                )
                navigate(page, 'operations')
                open_event(page)
                loc("[data-edit-event]").click()
                edit = loc("#invCommandForm")
                self.assertEqual(
                    Decimal(edit.locator("[name=price]").input_value().replace(",", ".")),
                    Decimal("779.50"),
                )
                snap("edit-statement")
                note = edit.locator("[name=note]")
                if not note.is_visible():
                    note.locator("xpath=ancestor::details[1]").locator("summary").first.click()
                note.fill("statement checked")
                edit.locator("[type=submit]").click()
                expect(loc("#invConfirm")).to_be_visible()
                self.assertEqual(old, db())
                loc("#invConfirm").click()
                expect(loc("#invDialog")).not_to_be_visible()
                page.goto("about:blank")
                ctx.clear_cookies()
                ctx.add_cookies([cookies[1]])
                load()
                after = state()
                new = db()
                self.assertEqual(len(new), 1)
                self.assertEqual(new[0]["note"], "statement checked")
                self.assertEqual(new[0], {**old[0], "note": "statement checked"})
                for key in ("positions", "cash", "instruments"):
                    self.assertEqual(after[key], before[key])
                self.assertEqual(requests, [])
                self.assertEqual(errors, [])
                print(
                    "TRADE CSV re-entry: only note changed in PostgreSQL, same price, source, quantity, cash and position, zero close requests",
                    flush=True,
                )
                self.check_csv_selection(page, account, security, worker, state, db, snap)
                self.assertEqual(errors, [])
            except Exception:
                snap("failure")
                raise
            finally:
                browser.close()

    def check_csv_selection(self, page, account, security, worker, state, db, snap):
        header = b"id,external_id,kind,account_id,instrument_id,trade_date,quantity,price,currency,sequence,note\r\n"
        rows = [
            f'row-{n},broker-{n},buy,acc,fund,2026-12-05,1,{n}0.25,USD,{n},"item, {n}"\r\n'.encode()
            for n in range(1, 5)
        ]
        loc = page.locator
        confirm = loc('#invConfirm')
        choices = loc('[data-import-review] input[type=checkbox]')
        commits = []
        selections = []
        prepare_url, commit_url = loc('#investmentsApp').evaluate('''root =>
            [root.dataset.prepareUrl, root.dataset.commitUrl].map(path => new URL(path, document.baseURI).href)''')

        def observe(req):
            if req.method != 'POST':
                return
            if req.url == commit_url:
                commits.append(1)
            elif req.url == prepare_url:
                payload = req.post_data_json
                if payload.get('action') == 'import':
                    selections.append([row['id'] for row in payload['data']['package']['events']])

        page.on('request', observe)

        def counts():
            try:
                with transaction.atomic():
                    with connection.cursor() as cursor:
                        cursor.execute('SET TRANSACTION READ ONLY')
                    return tuple(model.objects.filter(scope_id=account.scope_id).count()
                                 for model in (InvestmentEvent, ImportBatch, IdempotencyReceipt))
            finally:
                connections.close_all()

        def ledger():
            current = state()
            return (current['revision'], current['cash'], current['positions'],
                    sorted(db(), key=lambda row: row['external_id']), worker.submit(counts).result(timeout=10))

        def inspect_file(content, name='selection.csv', mime='text/csv'):
            loc('vydno-capital [data-a="page:ops"]:visible').first.click()
            loc('vydno-capital [data-a="import"]').click()
            loc('#invImportForm [name=file]').set_input_files(
                dict(name=name, mimeType=mime, buffer=content))
            loc('#invImportForm button[type=submit]').click()

        def upload(records, *, package=None):
            if package is None:
                inspect_file(header + b''.join(records))
            else:
                inspect_file(package, 'statement.zip', 'application/zip')
            mapping = loc('#invImportMapForm')
            expect(mapping.locator('[type=submit]')).to_have_text('Вибрати операції')
            mapping.locator('[name=accounts_0]').select_option(str(account.pk))
            mapping.locator('[name=instruments_0]').select_option(str(security.pk))
            mapping.locator('[type=submit]').click()
            expect(loc('[data-import-review]')).to_be_visible()
            self.assertEqual(choices.count(), len(records), 'Every CSV operation needs a selectable row')

        original = ledger()
        inspect_file(header + rows[0] + rows[1].replace(b'2026-12-05', b'2026-02-30'))
        expect(loc('#invImportForm #invFormError')).to_be_visible()
        expect(confirm).to_have_count(0)
        loc('#invClose').click()
        self.assertEqual(ledger(), original)
        print('TRADE CSV invalid date in second row: no partial write or confirmation', flush=True)
        upload(rows)
        expect(confirm).to_be_enabled()
        for choice in choices.all():
            expect(choice).to_be_checked()
        snap('all-four')
        for choice in choices.all():
            choice.uncheck()
        expect(confirm).to_be_disabled()
        expect(loc('[data-import-review]')).to_contain_text('Оберіть хоча б одну')
        choices.last.check()
        expect(confirm).to_be_enabled()
        self.assertEqual(selections[-1], ['row-4'])
        self.assertEqual(ledger(), original)
        loc('#invImportCancel').click()
        expect(loc('#invDialog')).not_to_be_visible()
        self.assertEqual(ledger(), original)
        self.assertEqual(commits, [])
        print('TRADE CSV empty selection blocked; cancel: unchanged events, batches, receipts, revision, cash, positions', flush=True)

        page.set_viewport_size({'width': 320, 'height': 640})
        upload(rows)
        expect(confirm).to_be_enabled()
        choices.first.uncheck()
        choices.nth(2).uncheck()
        expect(confirm).to_be_enabled()
        expect(loc('[data-import-review] dd').first).to_have_text('2')
        self.assertEqual(selections[-1], ['row-2', 'row-4'])
        for index, debit in ((1, '−20,25 USD'), (3, '−40,25 USD')):
            expect(loc('.inv-csv-row').nth(index).locator('.inv-csv-value')).to_contain_text(debit)
        self.assertGreaterEqual(confirm.evaluate('el => el.getBoundingClientRect().height'), 52)
        self.assertEqual(ledger(), original)
        self.assertEqual(commits, [])
        self.assertTrue(loc('[data-import-review]').evaluate('el=>el.scrollWidth <= el.clientWidth'))
        snap('two-selected')
        # The list scrolls independently of the confirmation bar. Test the actual
        # end of the pane, rather than a nearest-pixel approximation to it.
        loc('[data-import-review]').evaluate('el => el.scrollTop = el.scrollHeight')
        warning = loc('#invCsvSummary .inv-warning').first
        warning.scroll_into_view_if_needed()
        expect(warning).to_be_in_viewport(ratio=1)
        expect(confirm).to_be_in_viewport(ratio=1)
        self.assertTrue(warning.evaluate('''el => {
            const box = el.getBoundingClientRect();
            const list = el.closest('[data-import-review]').getBoundingClientRect();
            const actions = document.getElementById('invConfirm').getBoundingClientRect();
            return box.top >= list.top && box.bottom + 4 <= Math.min(list.bottom, actions.top);
        }'''))
        snap('selection-warning')
        confirm.tap()
        expect(loc('#invDialog')).not_to_be_visible()
        saved = ledger()
        self.assertEqual(len(commits), 1)
        self.assertEqual(saved[0], original[0] + 1)
        self.assertEqual(saved[4], tuple(n + delta for n, delta in zip(original[4], (2, 1, 1))))
        for old in original[3]:
            self.assertIn(old, saved[3])
        added = [e for e in saved[3] if e not in original[3]]
        self.assertEqual([(e['external_id'], e['raw_source']['note']) for e in added],
                         [('broker-2', 'item, 2'), ('broker-4', 'item, 4')])

        def cash(snapshot):
            return Decimal(snapshot[1][str(account.pk)]['USD'])

        self.assertEqual(cash(original) - cash(saved), Decimal('60.50'))
        print('TRADE CSV explicit confirm: rows 2 and 4 only, cash -60.50 USD, +1 batch, +1 receipt', flush=True)

        page.set_viewport_size({'width': 1440, 'height': 900})
        upload(rows)
        expect(choices.nth(1)).to_be_disabled()
        expect(choices.last).to_be_disabled()
        expect(choices.first).to_be_checked()
        expect(choices.nth(2)).to_be_checked()
        expect(confirm).to_be_enabled()
        self.assertEqual(selections[-1], ['row-1', 'row-3'])
        snap('repeat')
        loc('#invImportCancel').click()
        upload([rows[1], rows[3]])
        expect(choices.first).to_be_disabled()
        expect(choices.last).to_be_disabled()
        expect(confirm).to_be_disabled()
        loc('#invImportCancel').click()
        self.assertEqual(ledger(), saved)
        self.assertEqual(len(commits), 1)
        print('TRADE CSV repeated file: existing rows disabled, all-duplicate cannot commit', flush=True)

        from investments.exchange import export_package
        common = dict(account_id='acc', instrument_id='fund', currency='USD', trade_date='2026-12-22')
        statement = [
            dict(common, id='div', kind='dividend', gross='12.30', withheld='0', source_country='US', sequence=1, fees=[]),
            dict(common, id='buy', kind='buy', quantity='1', price='240.00', sequence=2,
                 fees=[dict(amount='0.50', currency='USD')]),
        ]
        upload(statement, package=export_package({'events': statement}))
        expect(confirm).to_be_enabled()
        review = loc('[data-import-review]')
        for detail in ('12,30 USD', '240,00 USD', '0,50 USD', '240,50 USD'):
            expect(review).to_contain_text(detail)
        expect(review.locator('.inv-csv-value').last).to_contain_text('−240,50 USD')
        self.assertGreaterEqual(confirm.evaluate('el => el.getBoundingClientRect().height'), 52)
        snap('mapped-package')
        choices.first.uncheck()
        expect(confirm).to_be_enabled()
        loc('#invImportCancel').click()
        self.assertEqual(ledger(), saved)
        self.assertEqual(len(commits), 1)
        print('TRADE CSV event-only ZIP dividend, fee and debit checked; subset cancelled without writes', flush=True)
