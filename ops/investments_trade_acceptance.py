"""Investment purchase journey on disposable PostgreSQL/Redis and loopback PWA."""
import argparse
import os
from pathlib import Path
import subprocess
import sys


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--stage', choices=('before', 'all'), default='all')
    parser.add_argument('--evidence', type=Path, default=Path('.hermes/delivery') / os.getenv('HERMES_SESSION_ID', 'trade-local'))
    args = parser.parse_args()
    root = Path(__file__).resolve().parents[1]
    folder = args.evidence.resolve() / args.stage
    folder.mkdir(parents=True, exist_ok=True)
    env = {k: v for k, v in os.environ.items() if k not in ('PYTHONPATH', 'PYTHONHOME')}
    env.update(TRADE_STAGE=args.stage, TRADE_CAPTURES=str(folder), PYTHONUTF8='1', PYTHONUNBUFFERED='1')
    labels = ['miniapp.acceptance_trade.TradeAcceptance.test_journey']
    if args.stage == 'all':
        labels.append('miniapp.acceptance_trade.TradeAcceptance.test_trade_beyond_journal_page')
        labels.append('miniapp.acceptance_trade.TradeAcceptance.test_portfolio_choices')
        labels.append('miniapp.acceptance_trade_import.TradeImportAcceptance.test_csv')
    result = subprocess.run([sys.executable, '-I', '-B', 'ops/investments_postgres_acceptance.py', '--labels',
                             *labels], cwd=root, env=env,
                            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, encoding='utf8', errors='replace')
    for line in result.stdout.splitlines():
        if 'TRADE ' in line:
            print('TRADE', line.split('TRADE ', 1)[1])
        elif line.strip().startswith(('Ran ', 'OK', 'FAILED', 'ISOLATED_REDIS_CLEANUP', 'File ', 'AssertionError:', 'TypeError:', 'NameError:', 'AttributeError:', 'ERROR:', 'FAIL:', 'playwright.')) and not any(x in line.lower() for x in ('http', 'session', 'cookie', 'password', 'token', 'redis://')):
            print(line[:250])
    return result.returncode


if __name__ == '__main__':
    sys.exit(main())
