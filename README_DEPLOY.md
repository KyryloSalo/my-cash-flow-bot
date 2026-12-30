# Production deployment

Production is deployed from GitHub, not from a locally assembled `code_v0.zip`.

Canonical repository:

```text
https://github.com/KyryloSalo/my-cash-flow-bot
```

## Required release path

1. Merge reviewed changes into protected `main` through a pull request.
2. Wait for `.github/workflows/deploy.yml` to validate the exact 40-character commit SHA and publish `validated-<SHA>` artifacts.
3. Start `.github/workflows/production.yml` from `main` with:
   - `release_sha`: the current full `main` SHA;
   - `confirm`: `deploy-production`.
4. Approve the protected `production` Environment request.
5. Wait for the workflow to finish and verify its deployment evidence artifact.

The production Environment:

- accepts deployments only from `main`;
- requires reviewer approval;
- disables administrator bypass;
- stores deployment credentials and the backup encryption passphrase as GitHub secrets.

Do not copy secret values into commands, issues, pull requests, release notes, or this file.

## Safety guarantees

The production workflow fails closed unless all of the following are true:

- the requested SHA is the current protected `main` SHA;
- the matching push validation run succeeded;
- the release tag and validation-run identity match;
- release and image checksums pass;
- SSH uses the pinned host key from `ops/known_hosts.production`;
- an encrypted PostgreSQL backup is uploaded off-host and its receipt checksum is verified;
- the existing `ops/deploy.ps1` and `deploy_v0_on_vps.sh` rollout succeeds;
- database migration checks, Django deploy checks, container health, and readiness smoke checks pass;
- `/opt/my-cash-flow-bot/current-release` reads back the requested exact SHA.

Transfers remain transfers, financial writes retain their confirmation gate, and deployment does not change ledger semantics.

## Verification evidence

For each production run, retain and inspect:

- the successful validation run ID;
- the successful production run ID;
- `deployment-evidence/deployment.json`;
- `backup-evidence/backup-receipt.json`;
- the promoted `validated-<SHA>` GitHub Release;
- public HTTP readback for the site and Mini App.

A successful HTTP response alone is not deployment proof. The authoritative proof is the exact-SHA deployment artifact with `readback: passed`.

For the restricted synthetic billing validation workflow, security gates, kill switch, reset contract, and operator checklist, see `docs/PRODUCTION_CANARY_MODE.md`. That mode remains disabled unless its independent production configuration and per-user gates are all enabled.

## Rollback

Do not initiate rollback only because an external page probe fails. First inspect the failed GitHub Actions run and production evidence.

The hardened server rollout maintains release directories and the `current` symlink. Its rollback restores the previous application release without attempting a database downgrade. Any rollback is an incident action and requires an explicit decision after the failure reason is known.

## Manual emergency access

Direct archive upload, direct edits under `/opt/my-cash-flow-bot`, disabling SSH host verification, and bypassing backup/evidence checks are not normal release procedures.

Use manual server access only for an explicitly approved incident. Any emergency production hotfix must be ported back through a reviewed GitHub pull request before the next release so GitHub remains the source of truth.

## Current verified release

PATCH **0.51.2** — December 30, 2026 UTC. Historical buy and sell forms now request the longest available daily price history from Yahoo. On a confirmed non-trading day the form can suggest the preceding session with its actual date. Manual prices remain editable.

GitHub Actions validated `a8ef383e7b0d04df53e88150741ae6f6e099b2d4` in run `52828565459` and deployed it in production run `52831794602` on December 30, 2026 UTC. Deployment artifact `18274961463` identifies this revision. The workflow verified the encrypted off-host database backup (artifact `18274916366`) before maintenance.

The one-time cleanup removed 33 unused Docker tags and reclaimed 15,572,942,848 bytes before loading the new images. Available space on the application filesystem rose from 11.0% before deployment to 38.8% after staging cleanup. The 0.51.1 images remain available for recovery.

See [verification and recovery](docs/releases/0.51.2-yahoo-history.md).

## Previous verified release (0.51.1)

PATCH **0.51.1** — December 30, 2026 UTC. The approved teaching portfolio is available in the existing personal investment ledger. The release copied 400 synthetic trades across 10 instruments once, leaving the original demo intact. The copy has no link to a cash account. No broker orders or payments were submitted by the import.

The renewal and retry price remains 199 UAH per 30 days. This patch leaves payment history, renewal dates and opt-outs unchanged.

Production `fb6820a65cdedab54d9d6868df3f8d20131eeb8a` (PRs #140 and #141) on 2026-12-30 UTC. Validation `52750674665` and production `52753908025` succeeded. Deployment artifact `18243206294` recorded the revision. GitHub verified the encrypted off-host backup and its receipt for artifact `18242023592`.

See [verification and recovery](docs/releases/0.51.1-teaching-portfolio.md).

## Previous verified release (0.51.0)

MINOR **0.51.0** — December 29, 2026 UTC. Entitled clients start in their own Investments portfolio. Direct links keep their destinations and Finance remains available. Existing accounts, family roles, demo separation and transaction confirmation remain in force. A new client sets up and reviews an account in two screens, then can add an asset or import a statement.

Standard renewals cost 199 UAH every 30 days from the next scheduled charge. New card verification costs 1 UAH. Public and course trials remain 30 and 90 days. Partner trial conditions, already paid days, existing dates and disabled renewals are preserved. Recovery costs 199 UAH without a new trial. A replacement card does not enable automatic charges.

Production `bc5d475686d699ff77d07f5ff6076eca49a16f1f` (PR #138) on 2026-12-29 UTC. Validation `52530329478` and production `52533314619` succeeded. Deployment artifact `18151315144` confirmed the active revision. The encrypted backup receipt matched artifact `18148683574`.

See [release details](docs/releases/0.51.0-investments-home.md) for verification scope and rollback.

## Previous verified release (0.50.1)

PATCH **0.50.1** — December 27, 2026 UTC. The main «Актив» chart in private CAPITAL now includes the existing «З моменту купівлі» range alongside the standard periods and calendar. The range starts at the first purchase for the selected account, instrument and currency. Later purchases and sales keep that start date.

Production `1293993972a35fcf600c6f986b9a8d646bb85bbb` (PR #136), 2026-12-27 19:57:42 UTC. Validation `52160674407`, production `52162529988`, Promote and readback passed. See `docs/releases/0.50.1-primary-purchase.md`.

## Historical release 0.50.0

MINOR **0.50.0** — December 27, 2026 UTC. PR #134 adds «З моменту купівлі» to the private CAPITAL position price chart. No migration, financial writes or access changes.

Production `52143888655` deployed `661d7679f177bc35bfa760da3474a9fd8dbeeaf8` from validation `52142012350`. Deploy, Promote, verified off-host backup and readback passed. See `docs/releases/0.50.0-since-buy.md`.

## Historical release 0.49.0

MINOR **0.49.0** — December 26, 2026 UTC. PR #131 adds buying by amount to the two existing private CAPITAL demo profiles. No public rollout, reactivation or migration.

Production `51936745524` deployed `2514b99570e1f22009eefa1f26b3c52087d7b1df` from validation `51935100394`. Deploy, Promote, backup verification and readback passed. Public JS/CSS match the revision. Physical iPhone Safari and installed PWA acceptance is pending. See `docs/releases/0.49.0-capital-buy.md`.

## Previous verified release (historical)

MINOR **0.48.0**, deployed December 25, 2026 UTC. The Vydno.CAPITAL interface is restricted to the existing two personal demo profiles. This is not a general rollout.

Production run `51811921445` deployed `d2f4acba1ce5b75216986a2889752950aa94feb7` from validation `51809233623`. Deploy, Promote and exact-SHA readback passed. The encrypted backup matched its off-host receipt. The public PWA and shipped assets were verified, as were both sealed grants, distinct demo scopes and denial of anonymous state/export requests. The testers' own sessions and visual acceptance remain separate.

See `docs/releases/0.48.0-capital-canary.md` for evidence, access limits and rollback. Do not reactivate or reseed the cohort to update the UI. The guarded seven-file documentation manifest is not a deployment input.

### Historical release 0.47.0

Historical MINOR **0.47.0**, verified December 16, 2026 UTC.

PRs #119–#122 shipped runtime `51dcbf0cdd17a82cb100b36d775ced7bc5887c1c` to production. Exact-SHA validation `49839620914` and production run `49918161440` succeeded, including deploy and Promote. Deployment artifact `17055959359` records `readback=passed` at `2026-12-16T22:42:07.120578+00:00` (December 17 in UTC+03:00). Encrypted off-host backup artifact `17057555096` was verified: 2,205,968 bytes; server/off-host SHA256 `43481188e1e3055ff6a5db0fe29eaad109d6fe7c179b5c259f5ba2c08e973be7`.

MINOR 0.47.0 records the new owner-facing Vydno Control Center and operational monitoring, plus VPS telemetry activation, persisted owner dashboard verification, unprivileged cron isolation, historical backup verification and cron installation through stdin. It is not a broader investment-canary rollout. Financial writes retain confirmation; transfers are not expenses/income, cross-currency transfers require FX, and default base currency remains UAH.

Parent-verified operational evidence: eight healthy containers; public PWA shell HTTP 200 with `onboardingShell`; release public/startup probes reported zero failures. Fresh consecutive DB snapshots populated the owner VPS presenter with CPU, RAM, disk and uptime; Docker, PostgreSQL, Redis and queue checks were OK. Both Telegram smoke phases were worker-confirmed for one recipient with one attempt each. This is not recipient-side device or download verification.

Evidence limits: bot and continuous external PWA cards had no data. Authenticated production browser acceptance and production readiness were not verified; public/startup probe success is not a substitute. Physical phones, live quotes and production latency were not verified. Historical acceptance gaps remain unchanged. These are recorded parent results; this docs-only candidate does not rerun runtime checks. Runtime SHA, future docs PR head and future docs squash-merge SHA are separate identities; documentation merge does not redeploy runtime.

See `docs/releases/0.47.0-control-center-monitoring.md` and its guarded seven-file manifest. Apply only after independent review, required docs PR CI and merge, followed by successful exact docs main-push CI. Use a separate clean postmerge worktree whose HEAD, origin/main and live main agree and whose tree equals the reviewed candidate. Pin the manifest raw Git blob with `git cat-file blob <oid>`, not CRLF checkout bytes. Recheck all seven raw baselines and exclude editors/sync writers. Keep durable raw-byte backups and receipts outside auto-pruned scratch. Dry-run first; apply once only to a trusted quiescent filesystem. Per-file replacement is not a seven-file atomic transaction or power-loss-durable journal; a concurrent writer can win the final TOCTOU window. On failure classify baseline/result/foreign and preserve evidence; no blind retry or rollback. Independently reread seven result hashes, version, rendered Markdown and historical markers. No outer apply is authorized by this candidate.

### Historical release 0.46.3

Historical PATCH **0.46.3**, verified December 14, 2026 UTC.

PR #113 runtime `e49122a53b5afd19f6209a3d6d6d6d398965535f` deployed at `2026-12-14T15:21:19.545521+00:00`. Validation/publish `49315711162` and protected production `49318867965` passed, including deploy and Promote. Artifact `16772770151` records the exact deployed SHA and `readback=passed`; encrypted off-host backup `16768333719` was verified (2,138,800 encrypted bytes).

Visual-only PATCH for the existing private canary: grouped Ukrainian right-axis labels, compact chart/heading/note, visible buy/sell tick legend and mobile bottom-navigation clearance. Zero-anchored all-time value and true short zoom are unchanged. No new public feature, access expansion, API or financial logic change.

Parent-verified evidence: public `/app/` 200; `portfolio-area.js`, `vydno-mobile.js`, `vydno-folio.css` 200 and exact Git SHA256 matches; anonymous investments state 403. Local disposable PostgreSQL/Chromium authenticated PWA acceptance covered two synthetic allowlisted users with 10 positions each at widths 390/320, paired baseline/current screenshots, approximately 55 px last-row clearance, outsider 403 and unchanged financial model rows. Exact-main CI passed the same browser test. Vendored chart Chromium/WebKit at 390/320 and 90 Node tests passed. This docs candidate does not rerun those runtime checks.

Physical phones, authenticated production user sessions, live quotes and production latency remain unverified. Historical acceptance gaps remain unchanged. See `docs/releases/0.46.3-investment-mobile-visuals.md` and its guarded seven-file manifest. Apply outer documentation only after independent review, required PR/CI and merge; documentation merge SHA is not the deployed runtime SHA and requires no runtime redeploy.

### Historical release 0.46.2

Historical PATCH **0.46.2**, verified December 13, 2026 UTC.

PR #110 (chart) and PR #111 (load/cache/service worker) shipped runtime `b0743ac501fb8933c3a1a6427349e22f398ee833` to `production` at `2026-12-13T18:55:45.280263Z`. Exact-main validation `49133496889` and approved production workflow `49148186414` succeeded; deployment artifact `16691431720` recorded exact-SHA readback and promotion succeeded. Encrypted off-host backup artifact `16690674428` was verified.

First attempt `49135805925` timed out during SCP before installation; it was not a successful deployment and the previous runtime remained active. Only `49148186414` activated this release.

PATCH repairs the existing private investment canary; no broader rollout or new public product surface. Access remains limited to the two approved testers. Financial confirmation, transfers, subscriptions, payments and tax filing behavior are unchanged; canonical portfolio provenance remains synthetic.

The all-time USD historical value plot has a zero-inclusive right axis and visible caption, distinct from open-lot P&L. Short 1D zoom is labeled; missing observations are not fabricated. Conditional true 1D remains unavailable without valid observations/FX.

Backend construction performs one history replay and bounds quote-worker concurrency to 4. Private state uses zlib with at most 4 MiB stored / 8 MiB raw and a 30-second TTL; authorization/session isolation remains enforced. `missing_rate` responses are not cached. Django HTB gzip compresses state. Shared market-history freshness and quote freshness remain separate.

The service worker treats private HTML as network-only with neutral offline 503, while public static assets may be cached. This does not authorize caching private portfolio state as public data.

Local combined matrix: 239 backend/browser tests, 67 Node tests, 24 chart-vendor tests, 30 service-worker tests and 3 UI tests passed; local spec/quality and protected PR/main CI passed. A populated synthetic authenticated fixture with 10 positions, 400 trades and valid dated FX measured cold 3.62 s to warm 0.91 s; the original `missing_rate` fixture was not cached. These are local fixture timings, not production latency.

Parent-verified production evidence: exact server current-release and symlink matched b0743ac501fb8933c3a1a6427349e22f398ee833, six app containers were healthy, public `/app/` returned 200 with `no-store`, three chart JS/CSS blobs matched exact Git bytes, anonymous investments state returned 403, and release promotion succeeded. This documentation dry-run does not repeat production checks.

Physical phones, authenticated production user sessions, production latency and live market quotes were not verified. Local synthetic browser tests and public asset readback do not establish those outcomes. Historical acceptance gaps remain unchanged.

See `code/docs/releases/0.46.2-investment-chart-and-load.md`. Documentation-only synchronization requires reviewed PR/CI/merge and does not redeploy runtime.

### Historical release 0.46.1

Historical PATCH 0.46.1: PR #109 runtime `afa8885c917e3bfb17770ed12a7788191df27854` deployed at `2026-12-13T13:00:45.111171Z`; validation `49110677467`, successful production `49112152102`, deployment artifact `16675951271` and verified encrypted off-host backup. Visible demo wording was removed without changing synthetic provenance; true 1D is conditional or unavailable. Loading skeleton has a 2.8-second pulse cycle (not a fixed loading duration). Market-history caching and quote freshness remain separate. See `code/docs/releases/0.46.1-investment-ux-market-cache.md`.

### Historical release 0.45.6

As of November 19, 2026 UTC (November 20 UTC+03:00), production runtime is `6cf9edb1ef703e9f3623cf196e8e2ef7a8ea0cf4` (PR #93), recorded as PATCH `0.45.6`. Exact-main validation `44601512269` and human-approved production run `44603180478` passed, including immutable bundle verification, encrypted off-host backup, deployment/readback and release promotion. Deployment readback passed at `2026-11-19T23:21:34.215656+00:00`; promotion completed at `2026-11-19T23:21:50Z`. Separate public route readiness passed. The affected existing member resolves to `family_full` in PWA and bot without a personal card; PWA reports active with no payment recommendation/banner. Read-only probes forbade new network/provider calls and preserved financial row counts. Both changed source hashes matched exact Git bytes; all six app containers were healthy. See `docs/releases/0.45.6-family-subscription.md` for preserved expiry/revocation gates and verification boundaries, including the preexisting bot sponsor discrepancy follow-up. No production login impersonation, financial mutation or provider call was performed. The six-file canonical replacement manifest requires docs PR review/CI/merge before application. Historical unrelated acceptance gaps remain unchanged. This docs synchronization does not redeploy runtime.

### Historical release 0.45.5

As of November 15, 2026, production runtime is `2f0dcf3b048ff787372b1f9780f0c32bcbeeaef5` (PR #90), recorded as PATCH `0.45.5`. Exact-main validation `43748299136` and approved production run `43748971445` passed, including immutable bundle verification, encrypted off-host backup, deployment/readback and promotion at `2026-11-15T18:54:07.857943+00:00`. Separate public route readiness passed. See `docs/releases/0.45.5-credit-account-semantics.md` for credit semantics, preserved billing/financial invariants and verification boundaries. The six-file canonical replacement manifest requires docs PR review/CI/merge before application. Authenticated customer credit mutations and live payment/retry were not tested in production; prior acceptance gaps remain unchanged. This docs synchronization does not redeploy runtime.

### Historical release 0.45.4

As of November 15, 2026, production runtime is `00bbcce7f35ea0c5042915eb70daf5503dd82d29` (PR #89), documented as PATCH `0.45.4` after canonical documentation synchronization. Exact-main validation `43740158393` and approved production run `43740828643` passed, including encrypted off-host backup, deployment/readback and promotion at `2026-11-15T17:29:21.742598+00:00`.

See `docs/releases/0.45.4-billing-lifecycle-recovery.md` for scope, guarded read-only findings and limitations. Source/template hashes matched the exact runtime Git revision; all six app containers were healthy/running, and bounded beat/worker logs showed three reconciliation sends and three successful executions with no traceback. Live new payment/end-user retry and eligible-claim activation remain unverified. The companion seven-file canonical replacement manifest is pending review, CI and docs PR merge before application. This docs change does not deploy a new runtime or waive historical acceptance gaps.

### Historical release 0.45.1

As of October 23, 2026:

- version: `0.45.1` (registration administrator-notification PATCH);
- deployed runtime SHA: `b3e22861ec827bbfa885832b22189063317dbfcb`;
- exact-main validation run: `39951518916`;
- approved production run: `39954037678`;
- deployment readback: `passed` at `2026-10-23T12:37:02.622959+00:00`;
- release promotion and separate public readiness smoke: passed.

See `docs/releases/0.45.1-registration-admin-notifications.md` for scope and
acceptance limits. Real new-user production registration and recipient-side
Telegram delivery have not been verified. This documentation sync does not
change the deployed runtime SHA or require another production rollout.
