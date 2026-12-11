# Protected Vydno Investments activation

This operation manages two personal demo grants on the ordinary Vydno PWA. The workflow runs only from current `main`, requires protected `production` approval, and verifies the deployed SHA and running admin container. It does not replace the deploy flow, change legacy access or touch real accounts.

1. Release this change through the normal approved production deployment. Leave `INVESTMENTS_CANARY_ENABLED` off: that flag is reserved for the existing environment-configured cohort.
2. Set `VYDNO_BIMKAS2_TELEGRAM_ID` and `VYDNO_SALESSSALES_TELEGRAM_ID` in the GitHub `production` Environment to the independently verified numeric Telegram IDs. Do not put IDs in source, workflow inputs, public logs or chat. The operator requires a matching verified OIDC profile, eligible account policy and active OIDC session issued within 24 hours for each tester.
3. In **Operate protected Investments access for two testers**, use the full deployed SHA, action `status` and `investments-status-cohort`. `ready` means both identities and both demo packages passed read-only preflight. Do not guess IDs or switch on the configurable cohort if it reports `identity_not_verified`.
4. Select `activate`, confirm `investments-activate-cohort` and approve the protected run. Both demos and both grants are installed in one transaction, or none are. The host binds the same verified identities and seed under the deploy lock, then reads back `investments_status=active enabled=true`. Each demo has 400 synthetic trades, valued at $120,000 at the saved completed USD closes as of December 9, 2026, not at today's prices.
5. Verify both testers' **Статус → Інвестиції** journeys and verify an outsider stays on the legacy app with the protected API denied. Operator status is not evidence of a live tester's browser session.

For rollback, run `disable` with `investments-disable-cohort`. It removes only access grants, preserves both demo ledgers and needs neither IDs nor fresh login sessions. `INVESTMENTS_CANARY_ACTIVATION_DISABLED=true` is the emergency stop for all Investments canary access.
