"""A filtered export must cover the whole private journal, not just the visible page."""
from django.test import SimpleTestCase

from investments.money import DomainError
from investments.views import _export_events


class ActiveJournalExport(SimpleTestCase):
    def test_filters_include_both_boundaries_and_all_matching_pages(self):
        base = dict(account_id='mine', instrument_id='a', kind='sell', trade_date='2026-01-01')
        events = [dict(base, id=i) for i in range(110)]
        events.append(dict(base, id=110, trade_date='2026-01-31'))
        ignored = [dict(base, **change) for change in [dict(account_id='other'),
                   dict(trade_date='2025-12-31'), dict(trade_date='2026-02-01'),
                   dict(kind='buy'), dict(instrument_id='b')]]
        data = {'accounts': [{'id': 'mine'}, {'id': 'other'}],
                'instruments': [{'id': 'a', 'name': 'Microsoft', 'listings': [{'ticker': 'MSFT'}]},
                                {'id': 'b', 'name': 'Other'}], 'events': events + ignored}
        query = {'from': '2026-01-01', 'to': '2026-01-31', 'kind': 'sell', 'search': ' MSft '}
        filters = {'account_ids': ['mine']}
        self.assertEqual(_export_events(data, filters, journal=query), events)
        self.assertEqual(len(_export_events(data, filters)), len(data['events']) - 1)
        with self.assertRaises(DomainError):
            _export_events(data, filters, journal={**query, 'to': '2025-01-01'})
        with self.assertRaises(DomainError):
            _export_events(data, {'account_ids': ['outside']}, journal=query)
