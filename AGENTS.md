# My Cash Flow Bot — Repository Rules

## Product and code

- The PWA is the primary product interface. Telegram provides identity, notifications, and result delivery; it is not a replacement for the PWA.
- The project is DB-first/Postgres. Historical Google Sheets-first documentation is not current architecture.
- Main bot entry path: `bot/app.py` -> `bot/bot_main.py`, unless current code proves otherwise.
- Inspect only the smallest relevant set of files. Do not scan generated folders, caches, virtual environments, staticfiles, local SQLite databases, old archives, or credentials.
- Never read or expose `.env`, `.env.*`, `*.pem`, `*.key`, tokens, passwords, connection strings, or recovery codes.

## Financial invariants

- Every financial write requires a confirmation step before the database mutation.
- Transfers are not expenses or income.
- Cross-currency transfers require an exchange rate.
- Base currency is UAH unless the user explicitly selects another currency.
- Do not add “start without categories” to onboarding.
- Prefer services and tests for financial logic; do not patch large handlers opportunistically.

## Local development — use the global Task Router result

No second classifier. Before skills, workers or Delivery, honor the current task mode. If no Router result is available use the conservative FULL procedure for implementation. Continue the same task with `status`, not a fresh start. Report a specific newly discovered risk and raise the mode **before** the affected edits. Financial context alone is not a risk. No mode overrides confirmation, privacy/tenant isolation, authorization, precision, secret protection, integration or release gates.

- **FAST:** make only the local edit and check the result directly (UI: inspect the rendered component). No local task, preflight, snapshot, evidence, review or readiness; no broad QA or delegation.
- **STANDARD:** `python delivery.py start --mode standard` once, then `preflight` before edits. Test the change and direct dependencies, including relevant browser scenarios. One final `snapshot`, unit + named acceptance logs, explicit links and `readiness`. Independent review/regression by risk (`--review-required`).
- **FULL:** `python delivery.py start --mode full`, initial preflight, plan dependencies, TDD where useful, extended tests/regression and scenario acceptance. Snapshot and preflight the final candidate if changed. Verify all evidence and independent requirements/code review before readiness. To upgrade STANDARD use `escalate --reason "…"`, not a new task.

For both formal modes use the real `--session-id`, full sanitized request, one `--requirement` per observable outcome, `--kind`, `--target` and exact `--acceptance-command`. Append clarifications. Record actual RED before bug fixes. Reassess after two failed attempts; after three methods isolate the blocker and continue independent work. Reuse valid evidence only for identical scope, candidate, route and environment. Verify logs, hashes, exits and links before claims. Keep `.hermes/delivery/` local and out of releases. See `docs/DELIVERY_WORKFLOW.md` only when needed.

Local work stops locally unless further stages were authorized. Integration always requires a separate branch, PR, required CI and review through protected main. Production additionally requires the validated exact SHA, Environment approval, verified DB backup/receipt, rollback readiness, deployment and revision plus behavior readback. Local readiness grants no release authority.

## Mandatory GitHub delivery contract

GitHub is the canonical control plane for every production-bound change. This is a project invariant and must be followed in every new task and chat.

1. Fetch the repository and compare the task/local work with current `origin/main` and the verified production SHA.
2. Branch from current `origin/main`. Preserve useful local work, but integrate it thematically; never merge a recovery snapshot wholesale.
3. Use Conventional Commits: `type(scope): description`.
4. Open a pull request. Required checks and review must pass before merge.
5. Merge only through protected `main`; do not force-push, rewrite history, or bypass branch protection.
6. Let `.github/workflows/deploy.yml` validate the exact full SHA and publish the immutable `validated-<SHA>` artifact.
7. Runtime changes reaching `main` are not automatically released. Start `.github/workflows/production.yml` manually for the current full `main` SHA and obtain `production` Environment approval.
8. Production promotion must use the validated exact-SHA artifact, pinned SSH host verification, encrypted off-host backup with a verified receipt, existing hardened rollout scripts, and exact-SHA readback.
9. Do not claim release success from HTTP status alone. Verify the GitHub run, deployment evidence, backup receipt, and production readback.
10. After a successful production deploy, bump `VERSION`, append `docs/RELEASE_NOTES.md`, and update affected canonical documentation through a follow-up PR. Never document a release that did not happen.

Documentation-only changes still use PR/CI but do not require a production redeploy unless they change the shipped artifact or runtime behavior.

Never deploy a local working tree, recovery branch, mutable archive, or unvalidated SHA directly to production. Direct server edits or archive uploads are emergency-only actions requiring explicit approval and must be ported back through a reviewed PR.

## Canonical deployment files

- `README_DEPLOY.md` — operator runbook.
- `.github/workflows/deploy.yml` — validation and immutable release artifact.
- `.github/workflows/production.yml` — approved exact-SHA production promotion.
- `ops/deploy.ps1` — hardened deployment entrypoint.
- `ops/known_hosts.production` — pinned SSH host keys.
- `ops/backup_database.sh` and `ops/backup_receipt.py` — encrypted backup and receipt verification.
- `deploy_v0_on_vps.sh` — server rollout, readiness, and rollback mechanism.

Do not weaken host verification, protected-branch checks, Environment approval, artifact/checksum validation, backup verification, or production readback to work around a failure.
