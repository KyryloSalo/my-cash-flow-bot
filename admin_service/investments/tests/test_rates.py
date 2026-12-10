import io
import json
import unittest
from decimal import Decimal
from urllib.error import HTTPError, URLError

from investments.rates import PendingRate, fetch_rate


class Response:
    def __init__(self, payload, status=200):
        self.payload = payload
        self.status = status

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def read(self):
        return self.payload

    def getcode(self):
        return self.status


class RatesTests(unittest.TestCase):
    def test_fetches_historical_rate_and_normalizes_units(self):
        body = json.dumps([{
            "exchangedate": "05.05.2022", "calcdate": "04.05.2022",
            "cc": "USD", "rate": 29.2549, "units": 1,
            "rate_per_unit": 29.2549,
        }]).encode()
        calls = []

        def opener(request, timeout):
            calls.append((request.full_url, timeout))
            return Response(body)

        result = fetch_rate("USD", "2022-05-05", opener=opener)

        self.assertEqual(result["value"], "29.2549")
        self.assertEqual(result["currency"], "USD")
        self.assertEqual(result["requested_date"], "2022-05-05")
        self.assertEqual(result["effective_date"], "2022-05-05")
        self.assertEqual(result["source"], "NBU")
        self.assertFalse(result["override"])
        self.assertEqual(len(calls), 1)
        self.assertIn("start=20220505", calls[0][0])
        self.assertIn("end=20220505", calls[0][0])

    def test_uah_is_exact_one_without_network(self):
        result = fetch_rate("UAH", "2022-05-05", opener=lambda *args: self.fail("network"))
        self.assertEqual(result["value"], "1")
        self.assertEqual(result["effective_date"], "2022-05-05")

    def test_usdt_is_not_treated_as_usd(self):
        with self.assertRaises(PendingRate):
            fetch_rate("USDT", "2022-05-05", opener=lambda *args: self.fail("network"))

    def test_http_failures_retry_then_raise_pending(self):
        attempts = []

        def opener(request, timeout):
            attempts.append(1)
            raise HTTPError(request.full_url, 500, "server", {}, io.BytesIO())

        with self.assertRaises(PendingRate) as caught:
            fetch_rate("USD", "2022-05-05", opener=opener)
        self.assertEqual(len(attempts), 3)
        self.assertEqual(caught.exception.reason, "http")

    def test_malformed_or_empty_response_is_pending(self):
        for body in (b"not-json", b"[]", b"{}"):
            with self.subTest(body=body):
                with self.assertRaises(PendingRate) as caught:
                    fetch_rate("USD", "2022-05-05", opener=lambda *args, body=body, **kwargs: Response(body))
                self.assertEqual(caught.exception.reason, "malformed")

    def test_mismatched_currency_or_date_is_pending(self):
        body = json.dumps([{
            "exchangedate": "05.05.2022", "cc": "EUR", "rate": 29.2549,
            "units": 1, "rate_per_unit": 29.2549,
        }]).encode()
        with self.assertRaises(PendingRate):
            fetch_rate("USD", "2022-05-05", opener=lambda *args, **kwargs: Response(body))

    def test_previous_effective_date_is_pending_for_exact_calendar_request(self):
        body = json.dumps([{
            "exchangedate": "04.05.2022", "cc": "USD", "rate": 29.2549,
            "units": 1, "rate_per_unit": 29.2549,
        }]).encode()
        with self.assertRaises(PendingRate):
            fetch_rate("USD", "2022-05-05", opener=lambda *args, **kwargs: Response(body))

    def test_decimal_boundary_does_not_use_binary_float(self):
        body = b'[{"exchangedate":"05.05.2022","cc":"USD","rate":0.1,"units":3}]'
        result = fetch_rate("USD", "2022-05-05", opener=lambda *args, **kwargs: Response(body))
        self.assertEqual(result["value"], "0.0333333333333333333333333333333333333333333333333333333333333")

    def test_weekend_and_year_boundary_require_the_requested_calendar_date(self):
        from datetime import date

        self.assertGreaterEqual(date.fromisoformat("2025-01-05").weekday(), 5)
        for requested, previous in (("2025-01-05", "2025-01-03"),
                                    ("2025-01-01", "2024-12-31")):
            for effective, accepted in ((requested, True), (previous, False)):
                with self.subTest(requested=requested, effective=effective):
                    body = json.dumps([{"exchangedate": effective, "calcdate": previous,
                                        "cc": "USD", "rate": "42.00", "units": 1}]).encode()
                    opener = lambda *args, **kwargs: Response(body)
                    if accepted:
                        result = fetch_rate("USD", requested, opener=opener)
                        self.assertEqual(result["requested_date"], requested)
                        self.assertEqual(result["effective_date"], requested)
                        self.assertEqual(result["value"], "42.00")
                    else:
                        with self.assertRaises(PendingRate):
                            fetch_rate("USD", requested, opener=opener)

    def test_later_retry_recovers_pending_without_replacing_requested_date(self):
        calls = []

        def failed(request, timeout):
            calls.append(request.full_url)
            raise URLError("synthetic unavailable rate source")

        with self.assertRaises(PendingRate):
            fetch_rate("USD", "2025-01-05", opener=failed)
        self.assertEqual(len(calls), 3)
        body = b'[{"exchangedate":"05.01.2025","cc":"USD","rate":42.0385,"units":1}]'
        recovered = fetch_rate("USD", "2025-01-05", opener=lambda *a, **k: Response(body))
        self.assertEqual(recovered["requested_date"], "2025-01-05")
        self.assertEqual(recovered["effective_date"], "2025-01-05")
        self.assertEqual(recovered["value"], "42.0385")


if __name__ == "__main__":
    unittest.main()
