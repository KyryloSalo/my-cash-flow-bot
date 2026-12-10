"""Native-currency journal plan. Broker cash is applied by replay, never twice."""
from decimal import localcontext

from .funding import fee_payer, funding_terms, funding_source_id
from .money import PRECISION, ZERO, decimal_value, iso_date, wire


def posting_plan(event, account, source_currency=None):
    with localcontext() as context:
        context.prec = PRECISION
        row = {**event.payload, "kind": event.kind}
        linked = (funding_source_id(row, account.linked_account_id)
                  if event.kind in {"deposit", "withdrawal"} else account.linked_account_id)
        day = str(event.trade_date)
        plans = []

        def add(key, kind, amount, currency, *, primary=None, effect=ZERO, date=day, **fields):
            if not amount:
                return
            iso_date(date, "posting.date")
            plans.append({"key": key, "type": kind, "amount": amount, "currency": currency,
                          "date": date, "primary_id": primary, "effect": effect, **fields})

        if event.kind in {"deposit", "withdrawal"}:
            terms = funding_terms(row, source_currency=source_currency)
            # Unlinked historical funding has no known Vydno source to mirror.
            if not linked:
                return []
            deposit = event.kind == "deposit"
            principal, amount = terms["principal"], terms["broker_amount"]
            currency = terms["source_currency"] if deposit else terms["broker_currency"]
            rate = terms["fx_rate"]
            if rate is not None and deposit:
                rate = 1 / rate
            add("transfer", "transfer", principal if deposit else amount, currency,
                primary=linked, effect=(-principal if deposit else principal) if linked else ZERO,
                flow_kind="transfer", from_account_id=linked if deposit else None,
                to_account_id=None if deposit else linked,
                to_amount=amount if deposit else principal,
                to_currency=terms["broker_currency"] if deposit else terms["source_currency"],
                fx_rate=rate,
                fx_rate_text=(f"1 {terms['broker_currency']} = {row['fx_rate']} {terms['source_currency']}"
                              if rate is not None else None),
                fx_rate_source="manual_funding" if rate is not None else None,
                comment="Переказ між власним рахунком і брокером",
                details=wire(terms))
        elif event.kind == "dividend":
            currency = row["currency"]
            add("dividend_gross", "income", decimal_value(row["gross"], "gross", positive=True), currency,
                flow_kind="normal", comment="Дивіденди на брокерському рахунку")
            withheld = decimal_value(row.get("withheld", "0"), "withheld")
            add("dividend_withheld", "expense", withheld, row.get("withheld_currency", currency),
                date=row.get("withheld_date", day), flow_kind="normal",
                comment="Утриманий іноземний податок із дивідендів")

        elif event.kind == "interest":
            currency = row["currency"]
            add("interest_gross", "income", decimal_value(row["gross"], "gross", positive=True), currency,
                flow_kind="normal", comment="Відсотковий дохід на брокерському рахунку")
            # Interest requires explicit known withholding, including confirmed zero.
            withheld = decimal_value(row.get("withheld"), "withheld")
            add("interest_withheld", "expense", withheld, row.get("withheld_currency", currency),
                date=row.get("withheld_date", day), flow_kind="normal",
                comment="Утриманий іноземний податок із відсотків")

        for index, fee in enumerate(row.get("fees", [])):
            amount = decimal_value(fee["amount"], "fee.amount")
            payer = fee_payer(row, fee)
            source_paid = payer == "source" and linked is not None
            add(f"fee:{index}", "expense", amount, fee["currency"],
                primary=linked if source_paid else None,
                effect=-amount if source_paid else ZERO,
                date=fee.get("paid_date", day), flow_kind="normal", comment="Інвестиційна комісія",
                details={"payer": payer, "category": fee.get("category"), "amount_exact": str(amount)})
        return plans
