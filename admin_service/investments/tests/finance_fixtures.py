"""Synthetic unmanaged-schema bootstrap for real isolated PostgreSQL tests."""
import unittest
from django.db import connection
from accounts.models import Account
from common.test_helpers import ensure_runtime_finance_tables
from users.models import TelegramUser


def ensure_finance_schema():
    if connection.vendor != "postgresql":
        raise unittest.SkipTest("This acceptance requires real PostgreSQL.")
    if "users" not in connection.introspection.table_names():
        with connection.schema_editor() as editor:
            editor.create_model(TelegramUser)
    ensure_runtime_finance_tables()
    with connection.cursor() as cursor:
        present = {c.name for c in connection.introspection.get_table_description(cursor, "accounts")}
    with connection.schema_editor() as editor:
        for field in Account._meta.local_fields:
            if field.column not in present:
                editor.add_field(Account, field)
