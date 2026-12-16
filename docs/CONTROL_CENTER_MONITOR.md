# Control Center: operator-side monitor evidence (r10)

This is an **unactivated operator template**, not evidence of production monitoring.
No deployment, Compose change, secret access or live probe is part of this change.
The application only reads aggregate JSON; it must never receive a Docker socket,
backup files, private receipts, credentials or raw logs.

## Data contract and truthful unknowns

`python ops/monitor_host.py --output <host-output-directory>/evidence.json`
produces one atomic JSON object, at most 64 KiB, compatible with
`admin_service/common/monitor_collect.py:evidence_checks`. Configure the runtime
`MONITOR_EVIDENCE_FILE` to the **container-visible** path of this same output.

- `cpu_percent`: one-second delta of Linux `/proc/stat`, user/system/IRQ/steal
  busy time; idle and iowait excluded, guest counters not double-counted.
- `ram_used_percent`: `(MemTotal - MemAvailable) / MemTotal` from `/proc/meminfo`.
- `disk_free_percent`: free bytes / total bytes on `--disk-path` (default `/`).
  Select the actual persistent data filesystem; root alone may miss a data volume.
- `backup_age_seconds`: elapsed time since a **validated** off-host backup receipt.
- `restore_age_seconds`: elapsed time since a checksum-bound, operator-attested
  successful isolated restore of that production backup, including invariants.
- `external_pwa_failures`: only a fresh independent HTTP monitor receipt.
- `public_startup_failures`: failed steps of the public startup check, not proof of login.
- `isolated_auth_failures`: outcome of a separate browser job on a disposable copy of the application, not a production write.
- `container_restarts`: optional Docker restart-policy counter delta, not the
  container's lifetime counter. See the measurement limitations below.

Unavailable, malformed, oversized, future-dated or unverified inputs omit their
metric; they never become healthy zero. Host failures are independent (bad CPU
counters do not discard valid disk measurements). Only allowlisted finite numbers
are exported, plus timestamps/window metadata. No receipt free text is copied.
Queue/payment measurements belong to their own application collectors.

`observed_at` is the **oldest observation included in the aggregate**, not the
last file write time. An external observation is accepted only when age is in
`[0, 180]` seconds and its original timestamp is retained as the global freshness
watermark. Re-running the host exporter therefore cannot rejuvenate a cached
external/journey receipt. This is deliberately conservative for consumers that
only support one global timestamp. An old backup/restore verification is different:
its freshly calculated **age** is the metric, not an assertion that it just ran.
File publication uses same-directory temporary files, fsync and atomic replace;
serialization/write failure leaves the previous evidence to expire normally.

## Independent input receipt schemas

Supply `--external /private-input/external.json`, `--journey /private-input/journey.json`
and `--authenticated /private-input/isolated.json`. Missing files mean unknown.
These receipts require a timezone-aware ISO-8601 `observed_at` and a nonnegative
integer count (booleans and floats rejected):

```json
{"source":"independent-http-monitor","observed_at":"<actual probe time with timezone>","external_pwa_failures":0}
```

```json
{"source":"independent-public-startup","observed_at":"<actual observation with timezone>","public_startup_failures":0}
```

```json
{"source":"independent-isolated-pwa","observed_at":"<actual completed run with timezone>","isolated_auth_failures":0}
```

`ops/monitor_external.py` produces the first two receipts when invoked on a genuinely
independent machine with `--url https://<public-host>/app/ --marker onboardingShell
--state <private-state> --evidence <external.json> --journey <journey.json>`.
Schedule non-overlapping public checks every 30 seconds. The journey checks the
public shell, install manifest, service worker and anonymous bootstrap denial.
Never pass the old `critical_journey_failures` receipt as proof of login. Old
receipts are ignored. Shell and startup have separate durable incident queues.

Run `python ops/monitor_external.py --isolated --state <separate-private-state>
--evidence <isolated.json>` independently, e.g. every 90 seconds without overlap,
on an approved isolated runner with the verified matching release source and test
dependencies, Playwright Chromium and a local disposable Docker engine with
`postgres:16-alpine` already present. No remote target is accepted. Deny external
egress for the test process; keep the runner off the application host. Never grant
production Docker access. This is a real browser login with synthetic signing
material on loopback, identity/access check, UI confirmation and PostgreSQL
readback on a fresh ledger with no payment rows. It does **not** prove live
authentication, Telegram, payment provider, OCR or installed-worker behavior.
A skipped, timed-out or incomplete job is a failed probe, not necessarily an
application outage. Monitor runner health and freshness separately, including
cleanup of run-owned resources after forced termination.

Each independent signal opens after two consecutive failed runs and recovers on
a passing run. Configure separate HTTPS `MONITOR_ALERT_WEBHOOK` and
`MONITOR_FALLBACK_WEBHOOK` receivers, with idempotency by `event_id`. The state
file is a private persistent outbox; never publish it or share it between modes.
Check pending notifications and receipt contents, not just CLI exit status.
The application can report the first failed journey step before independent paging.
Zero may be emitted only
after the configured complete scenario actually passes, never for an unrun,
skipped or incomplete scenario. Transfer receipts over an authenticated pinned
channel, preserve their timestamps, publish atomically, synchronize both clocks,
and restrict input writes to trusted operators. Merely setting `source` is not a
signature or proof of independence; trust comes from that isolated producer and
transport. This host exporter neither calls the PWA nor dispatches alerts.

## Backup validation

`--backup /private-input/backup.json` consumes the existing v1
`ops/backup_receipt.py` schema: `version`, safe `backup_filename`, matching
`server_backup_sha256` and `off_host_sha256`, `bytes`, `off_host_verified: true`,
nonempty `off_host_copy_id`, timezone-aware `verified_at`. The encrypted artifact
must remain adjacent to the receipt, non-symlink, and match its size and checksum.
The **existing verifier is called**, including its three-hour freshness gate.
The monitor omits receipts older than that gate; it does not silently weaken it.
The monitor's two-hour warning can still fire for a valid 2–3-hour-old receipt.
Future receipts are omitted even within the deployment verifier's clock allowance.

This is operator-attested off-host evidence, not independent retrieval from the
remote store, nor proof that arbitrary ciphertext can be decrypted. Never create a
receipt just because a backup command exited zero. Existing backup/deploy gates
remain unchanged. The existing verifier reads the complete encrypted artifact
into memory; size the host service's memory/time budget for the real artifact and
measure its cost before enabling a 30-second schedule. No backup is exposed to the
application. Retention must preserve the artifact associated with the last restore
proof as well as the currently fresh backup.

## Restore evidence validation

`--restore /private-input/restore.json` requires this v1 operator receipt:

```json
{
  "version": 1,
  "verified_at": "<actual successful restore verification time with timezone>",
  "backup_receipt_filename": "backup-for-restore.json",
  "restore_proof_filename": "restore-proof.json",
  "restore_proof_sha256": "<64 lowercase hex SHA-256 of exact proof bytes>"
}
```

Both named files must be adjacent, safe basenames and not symlinks. The backup
receipt is the unchanged existing v1 schema, referencing its retained encrypted
artifact. Its bytes/checksums/off-host attestation are revalidated using its own
historical verification time, not represented as a fresh backup today. Restore
verification cannot precede backup verification or occur in the future. The
checksum-bound proof must contain:

```json
{
  "version": 1,
  "scope": "production-backup",
  "verified_at": "<exact same timestamp string as restore receipt>",
  "backup_sha256": "<same encrypted artifact SHA-256 as backup receipt>",
  "isolated_restore": true,
  "restore_completed": true,
  "invariants_verified": true
}
```

The operator's restore workflow must produce that proof only after decrypting and
restoring the exact backup in an isolated target and checking agreed data
invariants. Hash binding checks integrity/correlation, **not** the truth of an
operator's assertion. The exporter never performs a restore. A synthetic-only
`ops/rehearse_backup.py` proof is deliberately **not** accepted as a production
backup restore; do not relabel it. A valid 31-day-old restore yields an age over
30 days (warning), not a freshly passing restore. Missing artifacts, changed
checksums, unsupported schema or incomplete invariant evidence yield unknown.

## Optional container restart evidence

Repeat `--container <explicit-name-or-full-ID>` (maximum 32) and supply
`--restart-state /var/lib/vydno-monitor/restart-state.json`. The CLI calls only:

```text
docker --host unix:///var/run/docker.sock inspect --type container --format '{{.Id}} {{.RestartCount}}' <explicit containers>
```

No full inspect payload, logs, shell interpolation, context/env discovery or
container credentials are requested. A five-second timeout or invalid/incomplete
inspection yields unknown and clears the counter baseline. State is host-only
mode 0600; only the summed delta and measured window reach application evidence.
A continuous baseline of at least five minutes is required. Gaps over 90 seconds,
clock rollback, corrupted history, replacement IDs or counter decreases reset it.
The boundary window is conservatively 300–390 seconds (normally about 300–330 at
the supplied cadence); `container_restart_window_seconds` records its actual
length. This may warn slightly longer than exactly five minutes. Docker's
`RestartCount` covers restart-policy restarts, **not every manual stop/start or
host reboot**. A zero is not proof that no process ever restarted. If exact event
coverage is required, add a separately reviewed durable lifecycle-event producer;
do not call this counter a complete lifecycle audit.

The supplied systemd template does not enable Docker access. If approved, override
its ExecStart to add the container/state flags and provision narrowly scoped host
access. Membership in `docker` is effectively host-root privilege; do not add the
application user to that group and do not mount the socket into the runtime app.
Prefer a reviewed host-only restricted helper if policy disallows this access.

## Operator hookup (not executed by this task)

1. Ship these scripts with a reviewed immutable release through the existing
   exact-SHA process. Adjust `/opt/vydno/current` and `/usr/bin/python3` in the
   template to the real operator-owned code/interpreter; require Python 3.10+.
2. Create non-login `vydno-monitor` user/group. Provision private
   `/var/lib/vydno-monitor-input` readable by that user, writable only by trusted
   receipt producers, and `/var/lib/vydno-monitor/output` writable by the exporter.
   Do not place plaintext dumps, secrets or credentials in the output directory.
3. Copy/review `ops/systemd/vydno-monitor-host.service` and `.timer` as operator
   units; inspect paths, disk filesystem, service account, backup size/cadence,
   input transport permissions and clock sync. The template blocks network access,
   runs without capabilities and limits writes to its state directory. Missing
   configured private input directory is a setup error, not a reason to weaken
   sandboxing. Validate units with `systemd-analyze verify` on the actual Linux
   target, then test a one-shot manually before enabling the timer.
4. In a separately reviewed runtime configuration, mount **only the output
   directory** read-only and set `MONITOR_EVIDENCE_FILE` to its container path.
   Mount the directory, not one JSON inode: atomic replacement must remain visible.
   Grant only traversal/read rights to the runtime identity. No Compose or
   deployment-flow edit is included here. Restart state and input trees stay out.
5. Activate the approved timer, confirm successive file readbacks from both host
   and application mount, and exercise fail/unknown/recovery scenarios. Watch
   service failures independently: an exporter on this server cannot page when
   the server itself disappears. Keep independent alerts/fallback transport.
6. Verify independent HTTP and complete synthetic journey receipts, real off-host
   backup verification and isolated production-backup restore proof separately.
   Missing integrations remain explicit unknowns, not release-ready green checks.

## Local verification / limits

For concurrent authenticated PWA and owner reads, run
`python ops/control_center_acceptance.py dashboard.load_control` with the admin
test environment, `psutil` (test only), local Docker and preloaded `postgres:16-alpine`
and `redis:7-alpine`. The runner owns disposable loopback services. No provider
or production session is required. Exercise both history depth (10,000 old
captures and 10,000 refunds) and cardinality (10,000 additional paid users,
half registered in the selected week). Check the all-user distribution and the
signup chart on cold and repeated requests. PostgreSQL groups by segment and
local day; only visible rows should instantiate payment/subscription models.
Compare 2 and 6 clients, 20 reads per client,
without and with an owner forcing a refresh every five visits. Require p95 ≤ 2 s
and overhead ≤ max(250 ms, half the baseline); all responses and telemetry must
match. Sample Python process RSS (growth ≤ 64 MiB per batch), PostgreSQL clients
(one per worker plus initial, ≤ 80% of limit, back to initial within one second),
lock waits and queue depth/age/retries (zero on isolated reads). These are local
regression budgets, not VPS capacity or proof of external alert delivery.

```text
python -m unittest ops.tests.test_monitor_host ops.tests.test_backup_receipt -v
```

Tests use local synthetic proc files/ciphertext/proofs and no Docker daemon,
production database, credentials, network or deployment. They exercise real CLI
publication, host formulas, receipt integrity/freshness, no text leakage, atomic
failure preservation, restart counter windows/reset behavior, and the actual
`evidence_checks` function body isolated from Django/DB with an injected clock.
This contract test is not full Django, systemd or production-mount acceptance.

Remaining rollout prerequisites: Linux unit validation/permissions, actual paths
and disk selection, reviewed runtime read-only mount and setting, verified
independent receipt transport/runner, authentic off-host receipt and production
restore evidence, Docker permission approval (if enabled), realistic verifier
capacity/cadence, exact-SHA release gates and final operator readback. Local green
tests do not activate any of them.
