# Protected Vydno Investments activation

## Ordinary client portfolios

The application enables real portfolios when the service explicitly receives
`DOMAIN=vydno.capital` with Django debug off. The fallback domain alone does
not enable the feature. To disable it, set `INVESTMENTS_REAL_ENABLED=false`
in the admin service environment and restart the service, or use the standard
release rollback. Both preserve existing portfolios. The two-tester workflow
below only manages demo access. An ordinary launch opens the portfolio when
the new access check succeeds. Finance links, settings, billing and family
invitations keep their own destinations.

When enabled, the existing Investments entry and API serve the current PWA
profile, including for the two testers. Active accounts can confirm writes.
Grace accounts can only read. The server selects the personal or family scope.
Changing sessions, family, role or access invalidates the old view and its
forms. Tax profiles, background reports and stored report files stay closed.
No data copy, conversion of demo trades or balance backfill is needed.

Before promotion, check a new and a returning account, compare personal and
family balances, and verify the disabled state. To withdraw real access, turn
the real flag off through the same protected process. Check demo grants
separately, since the previous demo gate then applies again. Preserve both
ledgers and reconcile any confirmed writes.

Local acceptance uses isolated PostgreSQL fixtures, Chromium and WebKit.

```sh
python -I -B -X utf8 -u ops/monitor_ui_acceptance.py miniapp.test_real_portfolios miniapp.real_portfolio_browser
```

## Two personal demo grants

This operation manages two personal demo grants on the ordinary Vydno PWA. The workflow runs only from current `main`, requires protected `production` approval, and verifies the deployed SHA and running admin container. It does not replace the deploy flow, change legacy access or touch real accounts.

1. Release this change through the normal approved production deployment. Leave `INVESTMENTS_CANARY_ENABLED` off: that flag is reserved for the existing environment-configured cohort.
2. Set `VYDNO_BIMKAS2_TELEGRAM_ID` and `VYDNO_SALESSSALES_TELEGRAM_ID` in the GitHub `production` Environment to the independently verified numeric Telegram IDs. Do not put IDs in source, workflow inputs, public logs or chat. The operator requires a matching verified OIDC profile, eligible account policy and active OIDC session issued within 24 hours for each tester.
3. In **Operate protected Investments access for two testers**, use the full deployed SHA, action `status` and `investments-status-cohort`. `ready` means both identities and both demo packages passed read-only preflight. Do not guess IDs or switch on the configurable cohort if it reports `identity_not_verified`.
4. Select `activate`, confirm `investments-activate-cohort` and approve the protected run. Both demos and both grants are installed in one transaction, or none are. The host binds the same verified identities and seed under the deploy lock, then reads back `investments_status=active enabled=true`. Each demo has 400 synthetic trades, valued at $120,000 at the saved completed USD closes as of December 9, 2026, not at today's prices.
5. Verify both testers' **Статус → Інвестиції** journeys and verify an outsider stays on the legacy app with the protected API denied. Operator status is not evidence of a live tester's browser session.

For rollback, run `disable` with `investments-disable-cohort`. It removes only access grants, preserves both demo ledgers and needs neither IDs nor fresh login sessions. `INVESTMENTS_CANARY_ACTIVATION_DISABLED=true` is the emergency stop for all Investments canary access.
