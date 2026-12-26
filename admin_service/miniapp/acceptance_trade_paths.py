"""Additional paths for the disposable trade journey. Never run against a public origin."""
from decimal import Decimal, ROUND_HALF_UP
import re
from playwright.sync_api import expect


def capital(page):
    return page.locator('vydno-capital').count() == 1


def navigate(page, tab):
    if capital(page):
        key = {'dashboard': 'home', 'portfolio': 'wallet', 'operations': 'ops'}.get(tab, tab)
        page.locator(f'vydno-capital footer [data-a="page:{key}"]').tap()
    else:
        page.locator(f'[data-inv-nav="{tab}"]').click()


def add_trade(page):
    if capital(page):
        page.locator('vydno-capital footer [data-a="add"]').tap()
    else:
        page.locator('[data-inv-nav=add]').click()


def open_position(page, instrument):
    page.locator(f'vydno-capital [data-a^="asset:"][data-a*="{instrument}"], [data-position*="{instrument}"]:visible').first.wait_for(state='visible')
    if capital(page):
        page.locator(f'vydno-capital [data-a^="asset:"][data-a*="{instrument}"]').first.tap()
        page.locator('vydno-capital [data-a^="detail:"]').tap()
    else:
        page.locator(f'[data-position*="{instrument}"]').first.click()


def open_event(page, identity=None):
    if capital(page):
        selector = '[data-a^="focusop:"]' if identity is None else f'[data-a="focusop:{identity}"]'
        page.locator('vydno-capital ' + selector).first.tap()
        page.locator('vydno-capital [data-a^="raw:"]').tap()
    else:
        selector = '[data-event]' if identity is None else f'[data-event="{identity}"]'
        page.locator('#invOperations ' + selector).first.click()


def geometry(page, folder, engine):
    form = page.locator('.quick-trade')
    for width, height, large in [(320, 650, False), (390, 362, False), (740, 360, False), (320, 568, True)]:
        page.set_viewport_size({'width': width, 'height': height})
        page.evaluate('large => document.documentElement.style.fontSize = large ? "125%" : ""', large)
        form.locator('[name=price]').focus()
        button = form.locator('[type=submit]')
        button.evaluate('el => el.scrollIntoView({block:"center",behavior:"instant"})')
        page.screenshot(path=folder / f'{engine}-{width}-{height}-confirm.png', animations='disabled')
        assert (page.locator('vydno-capital footer').evaluate('el => {const r=el.getBoundingClientRect(); return !r.width || !r.height || r.bottom<=0 || r.top>=innerHeight || getComputedStyle(el).visibility==="hidden" || document.elementFromPoint(r.x+r.width/2,Math.min(innerHeight-1,r.y+r.height/2))!==el.getRootNode().host;}') if capital(page) else page.locator('[data-inv-nav] span:visible').evaluate_all('''labels => labels.length >= 5 && labels.every(el => {
          const r = document.createRange(); r.selectNodeContents(el);
          const b = el.closest('button').getBoundingClientRect(), t = r.getBoundingClientRect();
          return r.getClientRects().length <= 1 && t.left >= b.left - 1 && t.right <= b.right + 1;
        })''')), (engine, width, 'broken dock label')
        assert button.evaluate('''el => {
          const r = el.getBoundingClientRect();
          return r.height >= 44 && r.bottom <= innerHeight && r.top >= 0 &&
            el.contains(document.elementFromPoint(r.x+r.width/2,r.y+r.height/2)) &&
            document.documentElement.scrollWidth <= innerWidth+1;
        }'''), (engine,width,height,'unreachable confirmation')
        fields = ('quantity', 'price', 'trade_date') if form.locator('.buy-value').count() else ('quantity', 'trade_date', 'price')
        bounds = [form.locator(f'[name={field}]').bounding_box() for field in fields]
        for a, b in zip(bounds, bounds[1:]):
            assert a['x'] >= 0 and a['x']+a['width'] <= width+1
            assert b['y']-a['y']-a['height'] >= 12
    page.evaluate('document.documentElement.style.fontSize=""')
    page.set_viewport_size({'width':390,'height':844})
    print('TRADE', engine, 'confirmation hit-tested: 320, compact height, landscape and larger text', flush=True)


def check_desktop_bottom(page, last_control, engine):
    page.set_viewport_size({'width': 1440, 'height': 1000})
    page.wait_for_function('() => innerWidth === 1440 && innerHeight === 1000 && document.fonts.status === "loaded"')
    gap, center = last_control.evaluate('''control => {
        const dialog = control.closest('dialog').getBoundingClientRect();
        return [dialog.bottom - control.getBoundingClientRect().bottom, dialog.top + dialog.bottom - innerHeight];
    }''')
    assert 0 <= gap <= 26 and abs(center) <= 1, (engine, 'desktop dialog bottom', gap, center)
    page.set_viewport_size({'width': 390, 'height': 844})


def check_fee_view(page, form, folder, engine):
    # The asynchronous preview grows the footer *after* the browser focuses the fee.
    # Check the initial view, without Playwright scrolling the input back into view.
    fee = form.locator('[name=fee_amount]')
    for width, height in ((360, 800), (390, 844), (320, 640)):
        page.set_viewport_size({'width': width, 'height': height})
        page.wait_for_function('w => innerWidth === w', arg=width)
        form.locator('summary').click()
        fee.fill('1')
        expect(form.locator('[data-summary]')).to_contain_text('Комісія 1,00 USD')
        expect(form.locator('[type=submit]')).to_be_enabled()
        page.evaluate('document.fonts.ready.then(() => new Promise(r => requestAnimationFrame(() => requestAnimationFrame(r))))')
        page.screenshot(path=folder/f'{engine}-fee-{width}.png', animations='disabled')
        visible = fee.evaluate('''input => {
            const box = input.getBoundingClientRect();
            const label = input.closest('label').getBoundingClientRect();
            const body = input.closest('.panelbody').getBoundingClientRect();
            const actions = input.form.querySelector('.actions').getBoundingClientRect();
            const hit = y => document.elementFromPoint(box.x + box.width/2, y) === input;
            return [label.top - body.top, Math.min(body.bottom, actions.top, innerHeight) - box.bottom,
                    hit(box.top + 2), hit(box.bottom - 2)];
        }''')
        top, bottom, hit_top, hit_bottom = visible
        assert top >= 0 and bottom >= 0 and hit_top and hit_bottom, (engine, width, 'fee clipped', visible)
        fee.fill('')
        form.locator('summary').click()
        expect(form.locator('[type=submit]')).to_be_enabled()
    page.set_viewport_size({'width': 390, 'height': 844})


def picker(page, folder, engine):
    loc = page.locator
    search = loc('#invAddAssetSearch')
    form = loc('.quick-trade')
    local = loc('[data-add-instrument]').filter(has_text='CSPX.L')
    search.fill('DUAL')
    matches = loc('[data-add-instrument]').filter(has_text='DUAL')
    expect(matches).to_have_count(2)
    expect(matches.filter(has_text='XETR')).to_contain_text('EUR')
    london = matches.filter(has_text='XLON')
    expect(london).to_contain_text('GBP')
    london.tap()
    expect(form).to_contain_text('GBP')
    form.locator('[data-reselect]').click()
    print('TRADE', engine, 'same ticker: two venues with EUR/GBP, explicit London selection', flush=True)
    for needle in ['iShares Core','CSPX L','IE00B5BMR087']:
        search.fill(needle)
        expect(local).to_have_count(1)
    search.fill('Unknown fixture')
    expect(loc('#invAddAssetStatus')).to_have_text('Збігів немає.')
    if capital(page):
        check_desktop_bottom(page, loc('[data-manual]'), engine)
    loc('[data-manual]').click()
    if capital(page):
        own = loc('#invOwnAsset')
        expect(loc('#invDialogTitle')).to_have_text('Власний актив')
        expect(own.locator('[name=name]')).to_have_value('Unknown fixture')
        expect(own.locator('[name=asset_type] option')).to_have_text(['Акція', 'ETF', 'Криптовалюта', 'Інше'])
        expect(own.locator('[name=asset_type]')).to_have_value('other')
        # Reference sheet, not the full-screen trade picker. Check the 800/801
        # breakpoint as well as the compact viewport and both ways back.
        dialog = loc('#invDialog')
        back = dialog.locator('[data-trade-back]')
        # Top edge of the approved empty sheet (including its empty alert row).
        for width, height, top in ((390, 844, 224), (320, 640, 38), (800, 1024, 425),
                                   (801, 1024, 203), (1440, 1000, 191)):
            page.set_viewport_size({'width': width, 'height': height})
            # At 800 → 801 the viewport can be desktop while the child controls
            # still have mobile metrics. Wait for the actual breakpoint, not a delay.
            page.wait_for_function('''([w,h]) => {
                const d=document.getElementById('invDialog');
                const head=d.querySelector('.inv-dialog-head');
                const actions=d.querySelector('#invOwnAsset .actions');
                const desktop=w>800;
                return innerWidth===w && innerHeight===h && document.fonts.status==='loaded' &&
                    matchMedia('(min-width:801px)').matches===desktop &&
                    getComputedStyle(head).minHeight===(desktop?'68px':'59px') &&
                    getComputedStyle(actions).paddingTop===(desktop?'15px':'12px');
            }''', arg=[width,height])
            page.evaluate('() => document.fonts.ready.then(() => new Promise(r => requestAnimationFrame(() => requestAnimationFrame(() => r(true)))))')
            box = dialog.bounding_box()
            assert box and abs(2*box['x']+box['width']-width) <= 2, (engine, width, box)
            assert abs(box['y']-top) <= 1, (engine, width, 'manual top', box['y'], top)
            if width <= 800:
                assert box['height'] <= height*.94+1 and abs(box['y']+box['height']-height) <= 1, (engine, width, 'manual bottom sheet', box)
                assert dialog.evaluate('d => getComputedStyle(d).borderTopLeftRadius') == '23px'
            else:
                assert abs(box['width']-500) <= 1 and abs(2*box['y']+box['height']-height) <= 2, (engine, width, box)
            expect(back).to_have_accessible_name('Назад')
            for control in (back, loc('#invClose'), own.locator('[type=submit]')):
                assert control.evaluate('''el => {
                    const b=el.getBoundingClientRect();
                    return b.top >= 0 && b.bottom <= innerHeight+1 && b.width >= 42 && b.height >= 42 &&
                      el.contains(document.elementFromPoint(b.x+b.width/2,b.y+b.height/2));
                }'''), (engine, width, 'unreachable manual control')
            assert own.locator('[type=submit]').evaluate('el => el.offsetHeight') >= 52
            page.screenshot(path=folder/f'{engine}-own-sheet-{width}.png', animations='disabled')
        page.set_viewport_size({'width': 390, 'height': 844})
        back.tap()
        expect(search).to_have_value('Unknown fixture')
        expect(loc('[data-mode=buy]')).to_have_class(re.compile(r'\bon\b'))
        expect(back).to_have_count(0)
        loc('[data-manual]').tap()
        expect(own.locator('[name=name]')).to_have_value('Unknown fixture')
        own.locator('[name=ticker]').fill('LOCAL')
        page.once('dialog', lambda d: d.dismiss())
        back.tap()
        expect(own.locator('[name=ticker]')).to_have_value('LOCAL')
        own.locator('[name=price]').fill('0')
        own.locator('[type=submit]').tap()
        expect(own.locator('[role=alert]')).to_be_visible()
        own.locator('[name=asset_type]').select_option('stock')
        own.locator('[name=price]').fill('4')
        expect(own.locator('[role=alert]')).to_be_empty()
        page.screenshot(path=folder/f'{engine}-own.png')
        own.locator('[type=submit]').tap()
        expect(form.locator('[name=asset_type]')).to_have_value('stock')
        expect(form.locator('[name=ticker]')).to_have_value('LOCAL')
        expect(form.locator('[name=price]')).to_have_value('4')
    expect(form.locator('[name=name]')).to_have_value('Unknown fixture')
    expect(form.locator('[name=currency]')).to_have_value('')
    expect(loc('#quickHint')).to_contain_text('вручну')
    form.locator('[name=asset_type]').select_option('stock')
    form.locator('[name=ticker]').fill('LOCAL')
    form.locator('[name=currency]').fill('USD')
    form.locator('[name=quantity]').fill('2,25')
    form.locator('[name=price]').fill('4')
    expect(loc('[data-summary]')).to_contain_text(re.compile(r'9,00\s*USD'))
    page.screenshot(path=folder/f'{engine}-manual.png')
    form.locator('[data-reselect]').click()
    expect(search).to_have_value('Unknown fixture')
    page.once('dialog',lambda d: d.dismiss())
    loc('#invClose').click()
    expect(search).to_be_visible()
    loc('[data-manual]').click()
    if capital(page):
        expect(own.locator('[name=price]')).to_have_value('4')
        own.locator('[type=submit]').tap()
    expect(form.locator('[name=price]')).to_have_value('4')
    form.locator('[data-reselect]').click()
    page.route('**/investments/yahoo/suggest/**',lambda r:r.abort(), times=1)
    search.fill('offline')
    expect(loc('#invAddAssetStatus')).to_contain_text('тимчасово недоступний')
    search.fill('CSPX.L')
    local.click()
    expect(form.locator('[name=price]')).to_have_value('')
    expect(form.locator('[name=quantity]')).to_have_value('2,25')
    form.locator('[name=trade_date]').fill('2026-12-03')
    expect(loc('#quickHint')).to_contain_text('Орієнтовно')
    form.locator('[name=price]').fill('800')
    form.locator('[name=trade_date]').fill('2026-12-04')
    expect(loc('#quickHint button')).to_be_visible()
    expect(form.locator('[name=price]')).to_have_value('800')
    if capital(page):
        # The restored price and its action must not read as one string.
        quote_gap = loc('#quickHint button').evaluate('''button => {
            const value = button.previousElementSibling.getBoundingClientRect();
            const action = button.getBoundingClientRect();
            return action.top >= value.bottom ? null : action.left - value.right;
        }''')
        check_desktop_bottom(page, form.locator('[type=submit]'), engine)
        check_fee_view(page, form, folder, engine)
    form.locator('[name=quantity]').fill('100')
    expect(loc('#invFormError')).to_contain_text(re.compile(r'Не вистачає .+USD'))
    if capital(page):
        expect(loc('[data-summary]')).to_contain_text(re.compile(r'80\s?000,00\s*USD'))
        expect(form.locator('[type=submit]')).to_be_disabled()
        expect(loc('[data-available]')).to_contain_text('USD')
        loc('.inv-dialog-head [data-trade-back]').tap()
        expect(search).to_have_value('CSPX.L')
        local.tap()
        expect(form.locator('[name=quantity]')).to_have_value('100')
        expect(form.locator('[name=price]')).to_have_value('800')
        expect(form.locator('[name=trade_date]')).to_have_value('2026-12-04')
        expect(loc('#invFormError')).to_contain_text(re.compile(r'Не вистачає .+USD'))
    loc('#invFormError button').click()
    if capital(page):
        expect(loc('.inv-dialog-head [data-trade-back]')).to_have_count(0)
        expect(loc('.inv-dialog-head [data-broker-deposit-back]')).to_be_visible()
        expect(form.locator('[name=amount]')).to_have_value(re.compile(r'^[0-9]+(?:[.,][0-9]+)?$'))
        expect(form.locator('[name=source_amount]')).to_have_value(form.locator('[name=amount]').input_value())
        expect(form.locator('[name=source_amount]')).not_to_be_visible()
        # Measure the closed, initial form before expanding any additional fields.
        page.set_viewport_size({'width': 1440, 'height': 1000})
        page.wait_for_function('''() => innerWidth === 1440 && innerHeight === 1000 &&
            getComputedStyle(document.querySelector('#invCommandForm .actions')).paddingTop === '15px' &&
            document.fonts.status === 'loaded' ''')
        offsets = form.locator('.actions').evaluate('''actions => {
            const box = actions.closest('dialog').getBoundingClientRect();
            const bottom = actions.getBoundingClientRect().bottom;
            return [box.bottom - bottom, box.top + box.bottom - innerHeight];
        }''')
        assert all(abs(delta) <= 1 for delta in offsets), (engine, 'funding footer, centering', offsets)
        assert quote_gap is None or quote_gap >= 4, (engine, 'quote action gap', quote_gap)
        page.set_viewport_size({'width': 390, 'height': 844})
        page.wait_for_function('''() => innerWidth === 390 &&
            getComputedStyle(document.querySelector('#invCommandForm .actions')).paddingTop === '12px' ''')
    page.screenshot(path=folder/f'{engine}-deposit.png')
    loc('[data-broker-deposit-back]').click()
    expect(form.locator('[name=quantity]')).to_have_value('100')
    expect(form.locator('[name=price]')).to_have_value('800')
    page.once('dialog',lambda d: d.accept())
    loc('#invClose').click()
    if capital(page):
        add_trade(page)
        loc('[data-mode=more]').tap()
        loc('[data-own-asset]').tap()
        expect(own).to_be_visible()
        back.tap()
        expect(loc('[data-mode=more]')).to_have_class(re.compile(r'\bon\b'))
        expect(loc('[data-own-asset]')).to_be_visible()
        expect(back).to_have_count(0)
        loc('[data-own-asset]').tap()
        expect(own).to_be_visible()
        print('TRADE', engine, 'manual sheet: back to search and more; hit targets at 320/390/800/801/1440', flush=True)
        own.locator('[name=name]').fill('Synthetic coin')
        own.locator('[name=ticker]').fill('qx01')
        own.locator('[name=asset_type]').select_option('crypto')
        own.locator('[name=price]').fill('0,000013')
        own.locator('[type=submit]').tap()
        expect(form.locator('[name=asset_type]')).to_have_value('crypto')
        expect(form.locator('[name=ticker]')).to_have_value('QX01')
        expect(form.locator('[name=price]')).to_have_value('0,000013')
        expect(loc('#quickHint')).to_contain_text('вручну')
        page.once('dialog',lambda d: d.accept())
        loc('#invClose').click()
    print('TRADE', engine, 'ISIN, manual, no matches, network, draft, priority, shortfall and return',flush=True)


def activity(page, state, acct, instrument, folder, engine):
    loc = page.locator
    before = state()
    def cash(data):
        return Decimal(data['cash'][acct]['USD'])
    def position(data):
        return next(p for p in data['positions'] if p['instrument_id']==instrument and p['account_id']==acct)
    add_trade(page)
    loc('[data-mode=sell]').tap() if capital(page) else loc('[data-side]').select_option('sell')
    loc('[data-add-instrument]').filter(has_text='CSPX.L').click()
    form = loc('.quick-trade')
    form.locator('[name=quantity]').fill('5000')
    form.locator('[name=trade_date]').fill('2026-12-08')
    form.locator('[name=price]').fill('810')
    expect(loc('#invFormError')).to_contain_text('Недостатньо активу')
    assert state()['revision']==before['revision']
    form.locator('[name=quantity]').fill('0,5')
    form.locator('summary').click()
    form.locator('[name=fee_amount]').fill('1')
    form.locator('summary').click()
    expect(loc('[data-summary]')).to_contain_text(re.compile(r'404,00\s*USD'))
    page.screenshot(path=folder/f'{engine}-sale.png')
    form.locator('[type=submit]').dblclick()
    expect(loc('.inv-position-detail')).to_be_visible()
    sold = state()
    assert cash(sold) == cash(before) + 404
    assert Decimal(position(sold)['quantity']) == Decimal(position(before)['quantity']) - Decimal('0.5')
    assert len(sold['events'])==len(before['events'])+1
    sale = next(e for e in sold['events'] if e['kind']=='sell' and e['instrument_id']==instrument)
    # Each browser adds a 10-unit lot costing 7796 and a 1-unit lot costing 781.
    # The first half-unit consumes exactly 389.80, including the buy fee.
    basis = Decimal(position(before)['cost_currency']) - Decimal('389.80')
    assert Decimal(position(sold)['cost_currency']) == basis
    realized = sold['replay']['events'][sale['id']]
    assert Decimal(realized['profit_native']) == Decimal('14.20')
    assert Decimal(realized['allocations'][0]['cost_currency']) == Decimal('389.80')
    open_profit = Decimal(position(sold)['quantity']) * Decimal('792.91') - basis

    expected_pnl = str(open_profit.quantize(Decimal('0.01'), rounding=ROUND_HALF_UP)).replace('.', ',')
    expect(loc('.inv-position-metrics [data-tone]')).to_contain_text(expected_pnl)
    loc('[data-load-lot-page]').first.click()
    expect(loc('#invPositionLots')).not_to_have_attribute('aria-busy','true')
    lots = loc('#invPositionLots details')
    expect(lots).to_have_count(sum(row['kind'] == 'buy' and row.get('instrument_id') == instrument for row in before['events']))
    lots.first.locator('summary').tap()
    expect(lots.first).to_contain_text('Собівартість у валюті')
    lots.first.evaluate('node => node.scrollIntoView({block:"center", behavior:"instant"})')
    page.screenshot(path=folder/f'{engine}-lots.png')
    loc('#invClose').click()
    navigate(page, 'operations')
    if capital(page):
        app = loc('vydno-capital')
        identity = sale['id']
        app.locator(f'[data-a="focusop:{identity}"]').first.tap()
        expect(app.locator('.panelbody')).to_contain_text('Результат FIFO')
        expect(app.locator('.panelbody')).to_contain_text('+$14,20')
        actions = app.locator('.panel .actions')
        expect(actions.locator('button')).to_have_text(['Видалити', 'Змінити'])
        page.screenshot(path=folder/f'{engine}-operation-details.png')
        actions.locator(f'[data-a="edit:{identity}"]').tap()
        editor = loc('#invCommandForm[data-capital-edit]')
        expect(editor.locator('.panelbody [name=price]')).to_be_visible()
        expect(editor.locator('.quick-extra > summary')).to_have_text('Додатково')
        expect(editor.locator('.actions [type=submit]')).to_be_in_viewport()
        editor.locator('.quick-extra > summary').tap()
        expect(editor.locator('[name=note]')).to_be_visible()
        expect(editor.locator('[name=fee_amount]')).to_be_visible()
        loc('#invClose').click()
        assert state()['revision'] == sold['revision']
        print('TRADE', engine, 'CAPITAL sticky operation actions, FIFO +14.20, editor cancel: no writes', flush=True)
    open_event(page, sale['id'])
    loc('[data-edit-event]').click()
    edit = loc('#invCommandForm')
    edit.locator('[name=price]').fill('812,50')
    page.screenshot(path=folder/f'{engine}-edit.png')
    edit.locator('[type=submit]').click()
    loc('#invConfirm').click()
    expect(loc('#invDialog')).not_to_be_visible()
    edited = state()
    assert cash(edited) == cash(before)+Decimal('405.25')
    assert Decimal(edited['replay']['events'][sale['id']]['profit_native']) == Decimal('15.45')
    assert Decimal(position(edited)['cost_currency']) == basis
    assert position(edited)['quantity'] == position(sold)['quantity']
    if capital(page):
        app = loc('vydno-capital')
        identity = sale['id']
        navigate(page, 'tax')
        expect(app.get_by_role('heading', name='Річний звіт')).to_be_visible()
        expect(app.locator('[data-a="year:2026"]')).to_have_attribute('aria-pressed', 'true')
        expect(app.locator('.stats')).to_contain_text('+$15,45')
        expect(app.locator(f'[data-a="focusop:{identity}"]')).to_be_visible()
        app.locator('[data-a="fifo"]').tap()
        detail = app.locator('.panelbody')
        for label, value in [('Продаж після комісії', '$405,25'), ('Собівартість', '$389,80'),
                             ('Результат', '+$15,45')]:
            expect(detail).to_contain_text(label)
            expect(detail).to_contain_text(value)
        page.screenshot(path=folder/f'{engine}-fifo.png')
        app.locator('[data-a="close"]').tap()
        app.locator('[data-a="year:2025"]').tap()
        expect(app.locator('[data-a="year:2025"]')).to_have_attribute('aria-pressed', 'true')
        expect(app.locator('.details')).to_contain_text('Операції за 2025 рік')
        expect(app.locator(f'[data-a="focusop:{identity}"]')).to_have_count(0)
        app.locator('[data-a="fifo"]').tap()
        expect(detail).to_contain_text('У цьому році немає продажів')
        app.locator('[data-a="close"]').tap()
        assert state()['revision'] == edited['revision']
        navigate(page, 'operations')
        print('TRADE', engine, 'year isolation, net 405.25, FIFO 389.80, gain 15.45, no writes', flush=True)
        app.locator(f'[data-a="focusop:{identity}"]').tap()
        app.locator(f'[data-a="delete:{identity}"]').tap()
        app.locator(f'[data-a="remove:{identity}"]').tap()
        expect(loc('#invDialog[open] #invConfirm')).to_be_visible()
        expect(loc('#invDialog .inv-warning')).to_contain_text('Цей запис буде видалено')
        loc('#invBack').tap()
        expect(loc(f'[data-delete-event="{identity}"]')).to_be_visible()
        loc('#invClose').tap()
        cancelled = state()
        assert cancelled['events'] == edited['events']
        assert cancelled['revision'] == edited['revision']
        assert cash(cancelled) == cash(edited)
        assert position(cancelled) == position(edited)
        print('TRADE', engine, 'CAPITAL delete preview and back: no writes', flush=True)
    open_event(page, sale['id'])
    loc('[data-delete-event]').click()
    loc('#invConfirm').click()
    expect(loc('#invDialog')).not_to_be_visible()
    restored=state()
    assert cash(restored)==cash(before)
    assert position(restored)==position(before)
    assert restored['events']==before['events']
    print('TRADE', engine, 'FIFO 389.80, realized 14.20 -> 15.45, open P&L', expected_pnl, 'restoration checked', flush=True)
    print('TRADE',engine,'oversell blocked; fractional sale double-click credited 404; edit 405.25; removal restored original position, cash and events',flush=True)
