"""Public-mode import and note-only edit through the loopback investment PWA."""

import os
from pathlib import Path
from decimal import Decimal
from unittest.mock import patch
from concurrent.futures import ThreadPoolExecutor
from django.db import transaction, connection, connections
from playwright.sync_api import sync_playwright, expect
from investments import services
from investments.models import InvestmentAccount, Instrument, InvestmentEvent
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
            except Exception:
                snap("failure")
                raise
            finally:
                browser.close()
