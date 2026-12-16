import json
from pathlib import Path
from django.core.management.base import BaseCommand, CommandError
from django.db import transaction
from dashboard.ai_reconcile import reconcile_receipts


class Command(BaseCommand):
    help = 'Validate offline normalized provider receipts; --apply persists reconciliation.'

    def add_arguments(self, parser):
        parser.add_argument('file')
        parser.add_argument('--apply', action='store_true')

    def handle(self, *args, **options):
        try:
            path = Path(options['file'])
            if path.stat().st_size > 4 * 1024 * 1024:
                raise ValueError('Receipt file too large')
            receipts = json.loads(path.read_text(encoding='utf-8'))
            with transaction.atomic():
                changed = reconcile_receipts(receipts)
                if not options['apply']:
                    transaction.set_rollback(True)
        except (OSError, ValueError):
            raise CommandError('Receipt import rejected; no changes applied.') from None
        self.stdout.write(f"{'Applied' if options['apply'] else 'Dry-run'}: {changed} changed rows")
