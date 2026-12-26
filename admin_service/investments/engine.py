"""Deterministic, network/DB-free investment accounting replay.

Input events use stable instrument IDs, ISO date-only dates and explicit broker
sequences when order matters. FIFO is an accounting choice, not a legal claim.
All returned financial numbers are decimal strings; unavailable UAH is None.
"""
from collections import defaultdict
from collections.abc import Mapping
from copy import deepcopy
from decimal import Decimal, ROUND_HALF_UP, localcontext
import re

from .money import DomainError, ONE, PRECISION, ZERO, decimal_value, iso_date, optional_sum, wire
from .funding import fee_payer, funding_terms
from .tax import annual_tax


ENGINE_VERSION = "accounting-fifo-v1"


class _InsufficientCash(DomainError):
    shortfall: str
    currency: str
    date: str


_KINDS = frozenset({"buy", "sell", "interest", "dividend", "dividend_correction", "deposit", "withdrawal", "fee",
                    "opening_position", "opening_cash", "position_transfer", "cash_transfer",
                    "fx", "split", "reverse_split", "unsupported_corporate_action"})
_POSITION_KINDS = frozenset({"buy", "sell", "opening_position", "position_transfer"})
_DIRECT_FEES = frozenset({"broker", "exchange", "regulatory"})
_CURRENCY = re.compile(r"[A-Z][A-Z0-9]{2,11}\Z")
_COUNTRY = re.compile(r"[A-Z]{2}\Z")


def _identifier(value, field):
    if not isinstance(value, str) or not value.strip() or len(value) > 256:
        raise DomainError("invalid_identifier", f"{field}: a stable identifier is required.", field=field)
    return value


def _currency(value, field="currency"):
    if not isinstance(value, str) or not _CURRENCY.fullmatch(value):
        raise DomainError("invalid_currency", f"{field}: an explicit uppercase currency is required.", field=field)
    return value


def _sequence(value):
    if value is not None and (type(value) is not int or value < 0):
        raise DomainError("invalid_sequence", "Sequence must be a nonnegative integer, not a UUID.")
    return value


def _ordered_events(events):
    if not isinstance(events, (list, tuple)):
        raise DomainError("invalid_events", "Events must be an explicit ordered collection.")
    rows, identifiers = [], set()
    currencies = defaultdict(set)
    for original in events:
        if not isinstance(original, Mapping):
            raise DomainError("invalid_event", "Each event must be an object.")
        # Normalization edits only the row container. Processing copies nested
        # fees/lots before mutation; wire() detaches the returned JSON graph.
        row = dict(original)
        identifier = _identifier(row.get("id"), "id")
        if identifier in identifiers:
            raise DomainError("duplicate_event", "Duplicate event ID.", event_id=identifier)
        identifiers.add(identifier)
        if row.get("kind") not in _KINDS:
            raise DomainError("unsupported_event", "Unsupported event kind.", event_id=identifier)
        if "buy_amount" in row:
            if row["kind"] != "buy" or not isinstance(row["buy_amount"], str):
                raise DomainError("invalid_buy_amount", "Expected a decimal string on a buy.", field="buy_amount", event_id=identifier)
            amount = decimal_value(row["buy_amount"], "buy_amount", positive=True)
            price = decimal_value(row.get("price"), "price", positive=True)
            quantity = decimal_value(row.get("quantity"), "quantity", positive=True)
            # Extra precision prevents double rounding at the 24-place boundary.
            with localcontext() as context:
                context.prec = PRECISION * 3
                expected = (amount / price).quantize(Decimal("1e-24"), rounding=ROUND_HALF_UP)
            if quantity != expected:
                raise DomainError("invalid_buy_amount", "Quantity does not match amount and price.",
                                  field="buy_amount", event_id=identifier)
        _identifier(row.get("account_id"), "account_id")
        iso_date(row.get("trade_date"), "trade_date")
        row["sequence"] = _sequence(row.get("sequence"))
        row["currency"] = _currency(row.get("currency"))
        if row["kind"] in _POSITION_KINDS | {"split", "reverse_split"}:
            _identifier(row.get("instrument_id"), "instrument_id")
        if row["kind"] in _POSITION_KINDS:
            currencies[(row["account_id"], row["instrument_id"])].add(row["currency"])
        if row["kind"] in {"position_transfer", "cash_transfer"}:
            destination = _identifier(row.get("destination_account_id"), "destination_account_id")
            if destination == row["account_id"]:
                raise DomainError("invalid_transfer", "Source and destination must be different accounts.")
            if row.get("destination_currency", row["currency"]) != row["currency"]:
                raise DomainError("invalid_transfer", "Use an explicit FX event for a currency conversion.")
            if row.get("destination_owner_id", row.get("owner_id")) != row.get("owner_id"):
                raise DomainError("invalid_transfer", "An own-account transfer cannot change its owner.")
            if row["kind"] == "position_transfer":
                currencies[(destination, row["instrument_id"])].add(row["currency"])
        rows.append(row)

    # Resource-local checks avoid ordering unrelated accounts or instruments by ID.
    seen = defaultdict(set)
    for row in rows:
        resources = []
        if row["kind"] in _POSITION_KINDS:
            resources.append((row["account_id"], row["instrument_id"], row["currency"]))
            if row["kind"] == "position_transfer":
                resources.append((row["destination_account_id"], row["instrument_id"], row["currency"]))
        elif row["kind"] in {"split", "reverse_split"}:
            resources.extend((row["account_id"], row["instrument_id"], currency)
                             for currency in currencies[(row["account_id"], row["instrument_id"])])
        for resource in resources:
            orders = seen[(row["trade_date"], resource)]
            sequence = row["sequence"]
            if orders and (sequence is None or None in orders or sequence in orders):
                raise DomainError("ambiguous_order", "Specify the actual order of same-day position events.",
                                  event_id=row["id"])
            orders.add(sequence)
    return sorted(rows, key=lambda row: (row["trade_date"], row["sequence"] if row["sequence"] is not None else 0))


class _Replay:
    def __init__(self, events, rates, cash_mode, cash_modes=None):
        if not isinstance(cash_mode, str) or cash_mode not in {"partial", "complete"}:
            raise DomainError("invalid_cash_mode", "Cash mode must be partial or complete.")
        if cash_modes is not None:
            if not isinstance(cash_modes, Mapping) or any(
                not isinstance(account, str) or not account.strip()
                or not isinstance(mode, str) or mode not in {"partial", "complete"}
                for account, mode in cash_modes.items()
            ):
                raise DomainError("invalid_cash_mode", "Each account needs an explicit partial or complete cash mode.")
            cash_modes = dict(cash_modes)
        if not isinstance(rates, Mapping):
            raise DomainError("invalid_rates", "Historical FX snapshots must be an object.")
        self.rows = _ordered_events(events)
        self.rates = deepcopy(dict(rates))
        self.cash_mode = cash_mode
        self.cash_modes = cash_modes
        if cash_modes:
            modes = set(cash_modes.values())
            self.cash_mode = next(iter(modes)) if len(modes) == 1 else "mixed"
        self.events = {}
        self.pools = defaultdict(list)
        self.movements = []
        self.warnings = []
        self._warning_keys = set()
        self._current = None

    def warn(self, code, message, *, affects_tax=True, **details):
        identifier = self._current["id"]
        key = (identifier, code, tuple(sorted(details.items())))
        if key not in self._warning_keys:
            self._warning_keys.add(key)
            self.warnings.append({"code": code, "event_id": identifier, "message": message,
                                  "affects_tax": affects_tax, **details})

    def convert(self, amount, currency, day, *, affects_tax=True):
        iso_date(day, "rate_date")
        if not amount:
            return ZERO
        if currency == "UAH":
            return amount
        snapshot = self.rates.get(f"{day}|{currency}")
        if snapshot is None:
            self.warn("missing_rate", "Historical FX is pending; no current/zero rate was substituted.",
                      affects_tax=affects_tax, currency=currency, requested_date=day)
            return None
        if not isinstance(snapshot, Mapping):
            raise DomainError("invalid_rate", "An FX snapshot must be an object.")
        value = decimal_value(snapshot.get("value"), "rate.value", positive=True)
        requested = snapshot.get("requested_date")
        effective = snapshot.get("effective_date")
        iso_date(requested, "rate.requested_date")
        iso_date(effective, "rate.effective_date")
        if requested != day or (effective != day and snapshot.get("override") is not True):
            raise DomainError("invalid_rate", "The FX snapshot must match the requested historical date unless it is an explicit manual override.")
        reference = {"id": snapshot.get("id"), "currency": currency, "value": value,
                     "requested_date": requested, "effective_date": effective,
                     "source": snapshot.get("source"), "override": snapshot.get("override", False)}
        if reference not in self._current["rate_snapshots"]:
            self._current["rate_snapshots"].append(reference)
        if reference["override"] and snapshot.get("confirmed") is not True:
            self.warn("unconfirmed_rate_override", "The manual FX override has not been confirmed.",
                      affects_tax=affects_tax, currency=currency, requested_date=day)
        return amount * value

    def cash_mode_for(self, account):
        if self.cash_modes is None:
            return self.cash_mode
        if account not in self.cash_modes:
            raise DomainError("unknown_cash_account", "Cash history requires this account's explicit mode.", field="account_id")
        return self.cash_modes[account]

    def cash(self, account, currency, amount, *, day=None, sequence=None):
        day = day or self._current["trade_date"]
        if day == self._current["trade_date"] and sequence is None:
            sequence = self._current["sequence"]
        self.movements.append({"event_id": self._current["id"], "account_id": account,
                               "currency": currency, "amount": amount,
                               "date": day, "sequence": sequence})

    def fees(self, row):
        fees = row.get("fees", [])
        if not isinstance(fees, list):
            raise DomainError("invalid_fee", "Fees must be a list of separate currency movements.")
        normalized, currency_totals, capital_totals = [], defaultdict(lambda: ZERO), defaultdict(lambda: ZERO)
        all_uah, capital_uah = [], []
        for fee in fees:
            if not isinstance(fee, Mapping):
                raise DomainError("invalid_fee", "A fee must be an object.")
            amount = decimal_value(fee.get("amount"), "fee.amount")
            payer = fee_payer(row, fee)
            currency = _currency(fee.get("currency"), "fee.currency")
            day = fee.get("paid_date", row["trade_date"])
            iso_date(day, "fee.paid_date")
            sequence = _sequence(fee.get("sequence"))
            if type(fee.get("capitalizable", True)) is not bool:
                raise DomainError("invalid_fee", "The capitalizable flag must be a boolean.")
            direct = fee.get("category") in _DIRECT_FEES and fee.get("capitalizable", True)
            is_tax_event = row["kind"] in {"buy", "sell", "dividend"}
            uah = self.convert(amount, currency, day, affects_tax=is_tax_event and direct)
            normalized.append({**deepcopy(dict(fee)), "amount": amount, "currency": currency, "payer": payer,
                               "paid_date": day, "amount_uah": uah, "direct": direct})
            currency_totals[currency] += amount
            all_uah.append(uah)
            if direct:
                capital_totals[currency] += amount
                capital_uah.append(uah)
            if payer == "broker":
                self.cash(row["account_id"], currency, -amount, day=day,
                          sequence=sequence if day != row["trade_date"] else row["sequence"])
        row.update(fees=normalized, fee_uah=optional_sum(all_uah), direct_fee_uah=optional_sum(capital_uah))
        return currency_totals, capital_totals

    def consume(self, row, quantity):
        key = (row["account_id"], row["instrument_id"], row["currency"])
        pool = self.pools[key]
        if sum((lot["quantity"] for lot in pool), ZERO) < quantity:
            raise DomainError("oversell", "The requested quantity exceeds lots available on this date.",
                              event_id=row["id"])
        available = sorted((lot for lot in pool if lot["quantity"]),
                           key=lambda lot: (lot["acquired_date"], lot["acquired_sequence"] or 0))
        allocations = []
        needed = quantity
        for lot in available:
            if not needed:
                break
            take = min(needed, lot["quantity"])
            fraction = take / lot["quantity"]
            piece = {"buy_id": lot["buy_id"], "lot_id": lot["id"], "quantity": take,
                     "acquired_date": lot["acquired_date"], "acquired_sequence": lot["acquired_sequence"],
                     "origin_account_id": lot["origin_account_id"],
                     "rate_snapshots": deepcopy(lot["rate_snapshots"])}
            for field in ("cost_currency", "cost_uah", "principal_uah", "buy_fee_uah"):
                balance = lot[field]
                allocated = balance if take == lot["quantity"] or balance is None else balance * fraction
                piece[field] = allocated
                if balance is not None:
                    lot[field] -= allocated
            piece["fee_costs"] = {}
            for currency, balance in lot["fee_costs"].items():
                allocated = balance if take == lot["quantity"] else balance * fraction
                piece["fee_costs"][currency] = allocated
                lot["fee_costs"][currency] -= allocated
            lot["quantity"] -= take
            needed -= take
            allocations.append(piece)
        return allocations

    def position_event(self, row):
        kind = row["kind"]
        quantity = decimal_value(row.get("quantity"), "quantity", positive=True)
        row["quantity"] = quantity
        key = (row["account_id"], row["instrument_id"], row["currency"])
        if kind in {"buy", "opening_position"}:
            if kind == "buy":
                price = decimal_value(row.get("price"), "price", positive=True)
                gross = Decimal(row["buy_amount"]) if "buy_amount" in row else quantity * price
                _, capital_fees = self.fees(row)
                principal = self.convert(gross, row["currency"], row["trade_date"])
                row.update(price=price, gross=gross, gross_uah=principal)
                cost_currency = gross + capital_fees.get(row["currency"], ZERO)
                fee_uah = row["direct_fee_uah"]
                acquired = row["trade_date"]
                self.cash(row["account_id"], row["currency"], -gross)
            else:
                acquired = row.get("acquired_date")
                iso_date(acquired, "acquired_date")
                if acquired > row["trade_date"]:
                    raise DomainError("invalid_date", "Opening acquisition cannot be later than its entry date.")
                if type(row.get("cost_known")) is not bool:
                    raise DomainError("invalid_basis", "An opening position must declare whether its cost is known.")
                if row.get("fees"):
                    raise DomainError("invalid_basis", "Opening cost is inclusive; do not create historical cash fees again.")
                if row["cost_known"]:
                    cost_currency = decimal_value(row.get("cost"), "cost")
                    principal = self.convert(cost_currency, row["currency"], acquired)
                else:
                    cost_currency = principal = None
                    self.warn("unknown_opening_basis", "Opening position has no documented acquisition cost.")
                capital_fees, fee_uah = {}, ZERO
            lot = {"id": row["id"], "buy_id": row["id"], "account_id": row["account_id"],
                   "instrument_id": row["instrument_id"], "currency": row["currency"],
                   "acquired_date": acquired, "acquired_sequence": row["sequence"],
                   "origin_account_id": row["account_id"], "quantity": quantity,
                   "cost_currency": cost_currency, "principal_uah": principal, "buy_fee_uah": fee_uah,
                   "cost_uah": optional_sum([principal, fee_uah]), "fee_costs": dict(capital_fees),
                   "rate_snapshots": deepcopy(row["rate_snapshots"])}
            self.pools[key].append(lot)
            row["lot_id"] = lot["id"]
        else:
            allocations = self.consume(row, quantity)
            row["allocations"] = allocations
            row["cost_uah"] = optional_sum(piece["cost_uah"] for piece in allocations)
            row["principal_cost_uah"] = optional_sum(piece["principal_uah"] for piece in allocations)
            row["buy_fee_cost_uah"] = optional_sum(piece["buy_fee_uah"] for piece in allocations)
            if kind == "sell":
                price = decimal_value(row.get("price"), "price", positive=True)
                gross = quantity * price
                self.fees(row)
                gross_uah = self.convert(gross, row["currency"], row["trade_date"])
                net = None if gross_uah is None or row["fee_uah"] is None else gross_uah - row["fee_uah"]
                native_cost = optional_sum(piece.get("cost_currency") for piece in allocations)
                native_fees = sum((fee.get("amount", ZERO) for fee in row.get("fees", []) if fee.get("currency") == row["currency"]), ZERO)
                native_complete = native_cost is not None and all(fee.get("currency") == row["currency"] for fee in row.get("fees", []))
                row.update(price=price, gross=gross, gross_uah=gross_uah, net_uah=net,
                           profit_uah=None if net is None or row["cost_uah"] is None else net - row["cost_uah"],
                           profit_native=None if not native_complete else gross - native_fees - native_cost,
                           profit_currency=row["currency"] if native_complete else None)
                self.cash(row["account_id"], row["currency"], gross)
            else:
                self.fees(row)
                destination = (row["destination_account_id"], row["instrument_id"], row["currency"])
                for index, piece in enumerate(allocations):
                    self.pools[destination].append({**deepcopy(piece), "id": f"{piece['lot_id']}>{row['id']}:{index}",
                                                    "account_id": destination[0], "instrument_id": destination[1],
                                                    "currency": destination[2]})

    def process(self, row):
        self._current = row
        row["rate_snapshots"] = []
        kind, account, currency = row["kind"], row["account_id"], row["currency"]
        if kind in _POSITION_KINDS:
            self.position_event(row)
        elif kind in {"split", "reverse_split"}:
            ratio = decimal_value(row.get("ratio"), "ratio", positive=True)
            row["ratio"] = ratio
            for key, pool in self.pools.items():
                if key[:2] == (account, row["instrument_id"]):
                    for lot in pool:
                        lot["quantity"] *= ratio
        elif kind in {"interest", "dividend", "dividend_correction"}:
            if kind != "interest":
                _identifier(row.get("instrument_id"), "instrument_id")
            if kind == "dividend_correction":
                original_id = _identifier(row.get("original_event_id"), "original_event_id")
                original = self.events.get(original_id)
                if original is None or original.get("kind") not in {"dividend", "dividend_correction"}:
                    raise DomainError("invalid_correction", "A dividend correction must link to an earlier dividend event.", event_id=row["id"])
                gross = decimal_value(row.get("gross_delta"), "gross_delta", signed=True)
                withheld = decimal_value(row.get("withheld_delta", "0"), "withheld_delta", signed=True)
                row["original_event_id"] = original_id
            else:
                gross = decimal_value(row.get("gross"), "gross", positive=True)
                withheld = decimal_value(row.get("withheld") if kind == "interest" else row.get("withheld", "0"), "withheld")
            withheld_currency = _currency(row.get("withheld_currency", currency), "withheld_currency")
            if kind in {"interest", "dividend"} and currency == withheld_currency and withheld > gross:
                raise DomainError("invalid_withholding", "Withholding cannot exceed same-currency gross dividend.")
            self.fees(row)
            row.update(gross=gross, withheld=withheld, withheld_currency=withheld_currency,
                       gross_uah=self.convert(gross, currency, row["trade_date"]),
                       withheld_uah=self.convert(withheld, withheld_currency, row.get("withheld_date", row["trade_date"])))
            country = row.get("source_country")
            if not isinstance(country, str) or not _COUNTRY.fullmatch(country):
                self.warn("unknown_source_country", "Confirm the source country of this distribution.")
            if kind != "interest" and row.get("dividend_class", "ordinary") != "ordinary":
                self.warn("unsupported_distribution", "This distribution is not a classified ordinary dividend.")
            self.cash(account, currency, gross)
            self.cash(account, withheld_currency, -withheld, day=row.get("withheld_date", row["trade_date"]))
        elif kind in {"deposit", "withdrawal", "opening_cash", "cash_transfer", "fx"}:
            amount = decimal_value(row.get("amount"), "amount", positive=kind != "opening_cash")
            row["amount"] = amount
            self.fees(row)
            if kind in {"deposit", "withdrawal"}:
                row["funding"] = funding_terms(row)
            row["amount_uah"] = self.convert(amount, currency, row["trade_date"], affects_tax=False)
            sign = ONE if kind in {"deposit", "opening_cash"} else -ONE
            self.cash(account, currency, sign * amount)
            if kind == "cash_transfer":
                self.cash(row["destination_account_id"], currency, amount)
            elif kind == "fx":
                destination_currency = _currency(row.get("to_currency"), "to_currency")
                if destination_currency == currency:
                    raise DomainError("invalid_fx", "An FX event must identify two different currencies.")
                received = decimal_value(row.get("to_amount"), "to_amount", positive=True)
                row["to_amount"] = received
                self.cash(account, destination_currency, received)
        elif kind == "fee":
            self.fees(row)
        elif kind == "unsupported_corporate_action":
            self.warn("unsupported_corporate_action", "This corporate action requires an explicit basis/tax review.")
        self.events[row["id"]] = row

    def cash_result(self, cash_event_ids=None):
        # Fees settle on their own paid dates, not silently on the trade date.
        combined = {}
        for movement in self.movements:
            key = (movement["date"], movement["account_id"], movement["currency"], movement["event_id"])
            if key in combined:
                combined[key]["amount"] += movement["amount"]
            else:
                combined[key] = dict(movement)
        daily = defaultdict(list)
        for movement in combined.values():
            if self.cash_mode_for(movement["account_id"]) == "complete":
                daily[(movement["date"], movement["account_id"], movement["currency"])].append(movement)
        for movements in daily.values():
            orders = set()
            signs = {movement["amount"] > ZERO for movement in movements if movement["amount"]}
            if len(signs) < 2:
                continue
            for movement in movements:
                sequence = movement["sequence"]
                if orders and (sequence is None or None in orders or sequence in orders):
                    raise DomainError("ambiguous_order", "Specify the actual order of same-day cash movements.",
                                      event_id=movement["event_id"])
                orders.add(sequence)
        balances = defaultdict(lambda: defaultdict(lambda: ZERO))
        ordered = sorted(combined.values(), key=lambda item: (item["date"], item["sequence"] or 0))
        for index, movement in enumerate(ordered):
            account, currency = movement["account_id"], movement["currency"]
            before = balances[account][currency]
            balances[account][currency] += movement["amount"]
            if (cash_event_ids is not None and movement["event_id"] in cash_event_ids
                    and self.cash_mode_for(account) == "complete"
                    and account == self.events[movement["event_id"]]["account_id"]
                    and movement["date"] == self.events[movement["event_id"]]["trade_date"]):
                self.events[movement["event_id"]].setdefault("cash_at_event", {})[currency] = {
                    "before": before, "after": balances[account][currency]}

            if balances[account][currency] < ZERO:
                if self.cash_mode_for(account) == "complete":
                    error = _InsufficientCash("insufficient_cash", "Cash is insufficient in this account and currency on this date.",
                                        event_id=movement["event_id"])
                    # Preserve the first rejection and its funding deadline. A single
                    # deposit must also cover later debits in the same account and unit.
                    running = lowest = balances[account][currency]
                    for later in ordered[index + 1:]:
                        if later['account_id'] == account and later['currency'] == currency:
                            running += later['amount']
                            lowest = min(lowest, running)
                    error.shortfall = format(-lowest, 'f')
                    error.currency = currency
                    error.date = movement['date']
                    raise error
                self._current = self.events[movement["event_id"]]
                self.warn("partial_cash_history", "Partial-history cash is negative; this is not a verified broker balance.",
                          affects_tax=False, currency=currency, account_id=account)
        return dict(balances), ordered

    def position_result(self, *, include_audit=False):
        positions, lots = [], []
        for key in sorted(self.pools):
            pool = self.pools[key]
            if include_audit:
                lots.extend(deepcopy(pool))
            fee_costs = defaultdict(lambda: ZERO)
            for lot in pool:
                for currency, amount in lot["fee_costs"].items():
                    fee_costs[currency] += amount
            positions.append({"account_id": key[0], "instrument_id": key[1], "currency": key[2],
                              "quantity": sum((lot["quantity"] for lot in pool), ZERO),
                              "cost_currency": optional_sum(lot["cost_currency"] for lot in pool),
                              "cost_uah": optional_sum(lot["cost_uah"] for lot in pool),
                              "fee_costs": dict(fee_costs),
                              "cost_currency_excludes_foreign_fees": any(currency != key[2] and amount
                                                                         for currency, amount in fee_costs.items())})
        return positions, lots

    def result(self, *, include_audit=True, audit_event_ids=None, cash_event_ids=None):
        for row in self.rows:
            self.process(row)
        if cash_event_ids is not None:
            for event_id in cash_event_ids:
                if event_id in self.events:
                    self.events[event_id].pop("cash_at_event", None)
        cash, movements = self.cash_result(cash_event_ids)
        positions, lots = self.position_result(include_audit=include_audit)
        if include_audit:
            result = {"engine_version": ENGINE_VERSION, "cash_mode": self.cash_mode,
                      "events": self.events, "positions": positions, "lots": lots,
                      "cash": cash, "cash_movements": movements, "warnings": self.warnings}
        else:
            # All input rows and cash validation still run. This read projection
            # intentionally cannot be passed off as a complete accounting audit.
            result = {"engine_version": ENGINE_VERSION, "cash_mode": self.cash_mode,
                      "positions": positions, "cash": cash, "warnings": self.warnings,
                      "audit_included": False}
            if audit_event_ids is not None:
                result["events"] = {key: self.events[key] for key in audit_event_ids if key in self.events}
        if self.cash_modes is not None:
            result["cash_modes"] = self.cash_modes
        return wire(result)


def replay(events, rates, *, cash_mode="partial", cash_modes=None, include_audit=True, audit_event_ids=None, cash_event_ids=None):
    """Rebuild all positions and cash from immutable event/FX inputs.

    DomainError rejects invalid economics (including oversells). Unknown rates
    or acquisition basis preserve quantities and produce explicitly pending UAH.
    No input is mutated, and no network/DB/current-time dependency is consulted.
    """
    if type(include_audit) is not bool:
        raise DomainError("invalid_projection", "Choose an explicit full audit or compact read projection.")
    with localcontext() as context:
        context.prec = PRECISION
        return _Replay(events, rates, cash_mode, cash_modes).result(include_audit=include_audit, audit_event_ids=audit_event_ids, cash_event_ids=cash_event_ids)


def position_lots_on(events, rates, day):
    """A position-only cut of an authorized, validated ledger, not a cash replay."""
    with localcontext() as context:
        context.prec = PRECISION
        state = _Replay(events, rates, 'partial')
        for row in state.rows:
            if row['trade_date'] > day:
                break
            state.process(row)
        _, lots = state.position_result(include_audit=True)
        return wire(lots)


def daily_position_snapshots(events, rates, days, *, cash_modes=None):
    """Detached position-only cuts of an already fully validated cash ledger.

    Use the same FIFO processor and precision as replay, in one ordered pass.
    Cash validation/audit belongs to the caller's full replay; settlement dates
    must never be filtered using the position trade-date cutoffs.
    """
    state = _Replay(events, rates, "partial", cash_modes)
    index = 0
    for day in days:
        with localcontext() as context:
            context.prec = PRECISION
            while index < len(state.rows) and state.rows[index]["trade_date"] <= day:
                state.process(state.rows[index])
                index += 1
            positions, _ = state.position_result()
            snapshot = wire(positions)
        # Do not leave a Decimal context active across a generator suspension.
        yield snapshot
