"""Select a provisioned personal demo namespace for an already authorized actor.

The caller must authenticate and authorize the actor before entering. No request
parameter, session flag, username, or cookie selects an investment namespace.
"""
from contextlib import contextmanager
from contextvars import ContextVar

from .money import DomainError

# Store the exact scope ID as well as the owner, so replacing a scope mid-request
# cannot redirect a read or a financial confirmation to a different portfolio.
_selection = ContextVar("investment_demo_selection", default=None)


@contextmanager
def demo_context(actor_id):
    from .models import InvestmentScope

    actor_id = int(actor_id)
    scope_id = InvestmentScope.objects.filter(
        owner_user_id=actor_id, family_id__isnull=True, is_demo=True,
    ).values_list("pk", flat=True).first()
    token = _selection.set((actor_id, scope_id))
    try:
        yield scope_id is not None
    finally:
        _selection.reset(token)


def demo_selected():
    return _selection.get() is not None


def selected_scope_id(user_id, family_id):
    """None means ordinary mode; a missing demo raises rather than falling back."""
    selection = _selection.get()
    if selection is None:
        return None
    if selection[0] != int(user_id) or selection[1] is None or family_id is not None:
        raise DomainError("demo_scope_unavailable", "The requested demo portfolio is not available.")
    return selection[1]
