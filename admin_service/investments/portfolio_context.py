"""Request-local CAPITAL features. Demo selection remains a separate capability."""
from contextlib import contextmanager
from contextvars import ContextVar

from .demo import demo_selected

_portfolio = ContextVar("real_portfolio", default=None)


@contextmanager
def real_portfolio(portfolio):
    if demo_selected():
        raise RuntimeError("Demo data cannot be used for a real portfolio")
    marker = _portfolio.set(portfolio)
    try:
        yield
    finally:
        _portfolio.reset(marker)


def real_selected():
    return _portfolio.get() is not None


def selected_portfolio():
    if not real_selected():
        raise RuntimeError("No real portfolio selected")
    return _portfolio.get()


def capital_selected():
    return real_selected() or demo_selected()
