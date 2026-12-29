"""Inline CAPITAL references. Creation is performed under the scope lock."""
import re
from uuid import UUID
from .money import DomainError, iso_date, decimal_value


def inline_spec(value):
    if not isinstance(value, dict) or set(value) - {'name', 'asset_type', 'ticker', 'currency', 'exchange', 'isin'}:
        raise DomainError('invalid_instrument', 'Перевірте дані інструмента.')
    for key, maximum in [('name', 200), ('ticker', 32), ('currency', 3), ('exchange', 10), ('isin', 12)]:
        text = value.get(key, '')
        if not isinstance(text, str) or len(text) > maximum or text != text.strip():
            raise DomainError('invalid_instrument', 'Перевірте дані інструмента.', field=key)
    venue = value.get('exchange')
    allowed = ('stock', 'etf', 'crypto', 'other') if venue == 'manual' else ('stock', 'etf')
    if not value.get('name') or value.get('asset_type') not in allowed or venue not in ('yahoo', 'manual'):
        raise DomainError('invalid_instrument', 'Оберіть тип і джерело інструмента.')
    if not re.fullmatch(r'[A-Z]{3}', value.get('currency', '')):
        raise DomainError('invalid_currency', 'Оберіть валюту лістингу.')
    if value.get('exchange') == 'yahoo':
        from miniapp.yahoo_quotes import validate_symbol
        try:
            if validate_symbol(value.get('ticker', '')) != value.get('ticker'):
                raise ValueError('ticker')
        except ValueError as exc:
            raise DomainError('invalid_symbol', 'Оберіть лістинг.') from exc
    if value.get('isin') and not re.fullmatch(r'[A-Z]{2}[A-Z0-9]{9}[0-9]', value['isin']):
        raise DomainError('invalid_isin', 'Перевірте ISIN.')
    return dict(value)


def existing_instrument(scope, spec):
    matches = []
    for instrument in scope.instruments.filter(voided_at__isnull=True):
        listings = instrument.listings if isinstance(instrument.listings, list) else []
        for listing in listings:
            if not isinstance(listing, dict):
                continue
            venue = str(listing.get('exchange', '')).lower()
            if (spec.get('ticker') and str(listing.get('ticker', '')).upper() == spec['ticker'].upper()
                    and listing.get('currency') == spec['currency'] and venue != spec['exchange']
                    and 'manual' in (venue, spec['exchange'])):
                raise DomainError('ambiguous_listing', 'Оберіть наявний інструмент або уточніть тікер.')
            if (str(listing.get('ticker', '')).upper() == spec.get('ticker', '').upper()
                    and listing.get('currency') == spec['currency']
                    and str(listing.get('exchange', '')).lower() == spec['exchange']
                    and (spec.get('ticker') or instrument.name.casefold() == spec['name'].casefold())):
                if instrument.asset_type != spec['asset_type'] or (spec.get('isin') and instrument.isin and spec['isin'] != instrument.isin):
                    raise DomainError('listing_conflict', 'Дані лістингу суперечливі.')
                matches.append(instrument)
                break
    if len(matches) > 1:
        raise DomainError('ambiguous_listing', 'Оберіть наявний інструмент.')
    return matches[0] if matches else None


def validate_private_fields(scope, command):
    data = command.get('data', {})
    if command.get('action') != 'event':
        return
    from .portfolio_context import real_selected
    enabled = scope.is_demo or real_selected()
    if ('new_instrument' in data or 'price_estimate' in data) and not enabled:
        raise DomainError('canary_only', 'Ця дія доступна лише в тестовому портфелі.')
    if not enabled:
        return
    if command.get('event_id'):
        try:
            UUID(str(command['event_id']))
        except ValueError as exc:
            raise DomainError('invalid_event', 'Оберіть операцію.') from exc
    listings = []
    if data.get('kind') in ('buy', 'sell') and not command.get('delete'):
        if data.get('instrument_id'):
            try:
                identifier = UUID(str(data['instrument_id']))
            except ValueError as exc:
                raise DomainError('invalid_instrument', 'Оберіть інструмент.') from exc
            instrument = scope.instruments.filter(pk=identifier, voided_at__isnull=True).first()
            listings = instrument.listings if instrument and isinstance(instrument.listings, list) else []
            currencies = [row['currency'] for row in listings if isinstance(row, dict) and row.get('currency')]
            if not command.get('event_id') and currencies and data.get('currency') not in currencies:
                raise DomainError('quote_currency_mismatch', 'Валюта операції має відповідати лістингу.')
        elif data.get('binance_symbol') and not data.get('instrument_id'):
            from .binance import resolve_symbol
            try:
                pair = resolve_symbol(data['binance_symbol'])
            except ValueError as exc:
                raise DomainError('invalid_binance_symbol', 'Оберіть пару Binance.') from exc
            if pair['quote_asset'] != data.get('currency'):
                raise DomainError('quote_currency_mismatch', 'Перевірте валюту пари.')
            listings = [{'ticker': pair['symbol'], 'currency': pair['quote_asset'], 'exchange': 'binance'}]
        for field in ('quantity', 'price'):
            if isinstance(data.get(field), str):
                data[field] = data[field].replace(',', '.')
    if 'new_instrument' in data:
        if (data.get('kind') != 'buy' or data.get('instrument_id') or data.get('binance_symbol')
                or command.get('event_id') or command.get('delete')):
            raise DomainError('invalid_instrument', 'Новий інструмент доступний лише для нової покупки.')
        spec = inline_spec(data['new_instrument'])
        if data.get('currency') != spec['currency']:
            raise DomainError('quote_currency_mismatch', 'Валюта операції має відповідати лістингу.')
    if command.get('event_id') and not command.get('delete'):
        previous = scope.events.filter(pk=command['event_id'], deleted_at__isnull=True).first()
        if previous is not None and any(data.get(k) != previous.payload.get(k) for k in ('price', 'trade_date', 'instrument_id', 'currency')):
            data.pop('price_estimate', None)
    estimate = data.get('price_estimate')
    if 'price_estimate' in data:
        if (data.get('kind') not in {'buy', 'sell'} or not isinstance(estimate, dict)
                or set(estimate) != {'source', 'date', 'symbol'}
                or estimate.get('source') not in ('yahoo_daily_close', 'binance_daily_close')):
            raise DomainError('invalid_estimate', 'Перевірте джерело оцінки.')
        if iso_date(estimate.get('date'), 'price_estimate.date') > iso_date(data.get('trade_date'), 'trade_date'):
            raise DomainError('invalid_estimate', 'Оцінка не може бути з майбутньої сесії.')
        symbol = estimate.get('symbol')
        if not isinstance(symbol, str) or not 1 <= len(symbol) <= 32:
            raise DomainError('invalid_estimate', 'Перевірте лістинг оцінки.')
        if data.get('new_instrument'):
            listings = [data['new_instrument']]

        provider = estimate['source'].split('_', 1)[0]
        if not any(isinstance(row, dict) and row.get('ticker') == symbol and
                   row.get('currency') == data.get('currency') and str(row.get('exchange', '')).lower() == provider for row in listings):
            raise DomainError('invalid_estimate', 'Оцінка має відповідати обраному лістингу.')
        decimal_value(data.get('price'), 'price', positive=True)