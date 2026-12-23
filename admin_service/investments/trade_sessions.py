"""Bounded verified NON-sessions, never a general exchange-calendar claim.

Sources checked 2026-12-21:
https://www.londonstockexchange.com/en/resources/markets-products/business-days
https://www.gov.uk/bank-holidays.json (England/Wales, recognized by LSE)
https://www.nyse.com/trade/hours-calendars
https://www.nasdaq.com/market-activity/stock-market-holiday-schedule
https://ir.theice.com/press/news-details/2024/NYSE-Group-Announces-2025-2026-and-2027-Holiday-and-Early-Closings-Calendar/default.aspx
Early-close days are sessions, deliberately NOT holidays. Unlisted closures or
years fail closed to manual input; do not infer holidays from missing bars.
"""
LSE_HOLIDAYS = frozenset('''2025-01-01 2025-04-18 2025-04-21 2025-05-05 2025-05-26 2025-08-25 2025-12-25 2025-12-26
2026-01-01 2026-04-03 2026-04-06 2026-05-04 2026-05-25 2026-08-31 2026-12-25 2026-12-28
2027-01-01 2027-03-26 2027-03-29 2027-05-03 2027-05-31 2027-08-30 2027-12-27 2027-12-28'''.split())
US_HOLIDAYS = frozenset('''2025-01-01 2025-01-20 2025-02-17 2025-04-18 2025-05-26 2025-06-19 2025-07-04 2025-09-01 2025-11-27 2025-12-25
2026-01-01 2026-01-19 2026-02-16 2026-04-03 2026-05-25 2026-06-19 2026-07-03 2026-09-07 2026-11-26 2026-12-25
2027-01-01 2027-01-18 2027-02-15 2027-03-26 2027-05-31 2027-06-18 2027-07-05 2027-09-06 2027-11-25 2027-12-24'''.split())
US_EXCHANGES = frozenset({'NYQ', 'NMS', 'NGM', 'NCM', 'PCX', 'ASE', 'BTS'})


def proven_non_session(day, metadata):
    if metadata.get('weekday_sessions') is not True:
        return False
    if day.weekday() >= 5:
        return True
    exchange = metadata.get('exchange')
    holidays = LSE_HOLIDAYS if exchange == 'LSE' else US_HOLIDAYS if exchange in US_EXCHANGES else ()
    return day.isoformat() in holidays