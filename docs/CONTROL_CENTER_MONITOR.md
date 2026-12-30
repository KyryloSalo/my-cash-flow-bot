# Control Center: protected live host monitor activation

The release now wires host monitoring into the approved immutable deployment path.
**Local implementation is not proof of production activation.** No remote writes
or deployment were performed while implementing this change. Production must pass
the existing approval, exact-SHA, pinned SSH, checksum and backup gates.
The application only reads aggregate JSON; it must never receive a Docker socket,
backup files, private receipts, credentials or raw logs.

## Data contract and truthful unknowns

`python ops/monitor_host.py --output <host-output-directory>/evidence.json`
produces one atomic JSON object, at most 64 KiB, compatible with
`admin_service/common/monitor_collect.py:evidence_checks`. Configure the runtime
`MONITOR_EVIDENCE_FILE` to the **container-visible** path of this same output.

- `cpu_percent`: one-second delta of Linux `/proc/stat`, user/system/IRQ/steal
  busy time; idle and iowait excluded, guest counters not double-counted.
  `cpu_observed_at` is the host's timestamp for that measurement, separate from
  the oldest global `observed_at` watermark. One isolated value above 90% stays
  visible in snapshots/dashboard but does **not** send Telegram incident/recovery.
  Paging requires three consecutive fresh **distinct** high host observations,
  with each pair of stored snapshots and samples 45–90 seconds apart (roughly
  two minutes of observed high samples, not proof of uninterrupted saturation).
  A fresh normal sample recovers an open incident; missing/stale evidence cannot.
  Other monitoring signals retain their existing paging thresholds.
- `ram_used_percent`: `(MemTotal - MemAvailable) / MemTotal` from `/proc/meminfo`.
- `disk_free_percent`: free bytes / total bytes on `--disk-path` (default `/`).
  Select the actual persistent data filesystem; root alone may miss a data volume.
- `uptime_seconds`: Linux host `/proc/uptime` first field (not container age).
- `containers_running` / `containers_unhealthy`: bounded numeric status aggregates
  over the eight explicitly selected Compose runtime services. These are exporter
  metadata; only metrics allowlisted by the application collector persist.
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
into memory; measure the real artifact against the sandbox's 512 MiB / 15-second
budget before enabling a 30-second schedule. Exceeding that budget is a rollout
blocker, not permission to skip validation or enlarge privileges. No backup is exposed to the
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
`--restart-state /opt/my-cash-flow-bot/monitor/state/restart-state.json` for manual
host-only diagnostics. Protected cron instead forwards sanitized counters to the
isolated collector; it never mounts Docker access. The CLI calls only:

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

Cron runs a small trusted host wrapper as the existing deploy identity (UID 1000
on the target), which already has root-equivalent Docker access. It requests only
project-filtered service IDs, status/health, restart counts and the approved image
ID; it never requests full inspect payloads, logs, credentials or app environment.
The wrapper computes free-space percentage using `statvfs` on the fixed
`/opt/my-cash-flow-bot` path, so no host filesystem root/data directory is mounted.
Only validated numeric status/count data and the disk ratio pass over stdin.

The actual collector runs inside the already verified approved release admin image,
pinned to its immutable `sha256:` image ID with `--pull=never`. Activation first
checks its Python/stdlib capabilities as the deploy UID, without importing the app.
The sandbox has `--network=none`, `--cap-drop=ALL`, no-new-privileges, read-only
root filesystem, deploy UID/GID, 32 PID / 512 MiB / 0.25 CPU limits, and a cleared
environment. No Docker socket, host env files, credentials or full source tree is
mounted. Only the two verified collector/verifier source files, individual host
`/proc/stat`, `/proc/meminfo`, `/proc/uptime` files, and the dedicated receipt input
directory are read-only mounts. Input must contain only nonsecret receipts and
encrypted backup artifacts needed by the existing verifier, never keys or plaintext
backups. Separate `state/` and aggregate `output/` directories are the only writable
host mounts. CPU/RAM/uptime come from those host proc files, not cgroup utilization;
disk comes only from the fixed host path snapshot, not the sandbox overlay.
The wrapper removes its named sandbox on timeout/SIGTERM; the standalone isolated
collector additionally has a 15-second daemon-side deadline. Errors leave old
publication to expire, never manufacture healthy zeros. Docker/daemon failure or
forced SIGKILL can still delay cleanup; monitor Docker health and inspect stale
run-owned containers before recovery.

## Protected activation (not deployed by this task)

`deploy_v0_on_vps.sh` sources the checksum-verified `ops/activate_monitor.sh`
after artifact installation and backup verification. Before installing the rollback
trap or stopping any service, it verifies tools, safe writable paths and deploy-user
crontab read/install/readback. Permission failures are not interpreted as an empty
table. It requires no root, sudo, system units, user systemd or lingering.

State lives under `/opt/my-cash-flow-bot/monitor`: `input/` is mode 0700,
`project`, pinned `image`, and `state/restart-state.json` are private; only
`output/` is mounted into the app.
The deploy account owns these paths. Project configuration is a nonsecret name,
not an application env file. The disk target remains `/opt/my-cash-flow-bot`.

Activation preserves other crontab jobs and replaces only entries ending with the
reserved `# vydno-monitor-host` marker. Two per-minute entries run immediately
and after 30 seconds, with `flock -n` overlap exclusion and a 25-second timeout.
The command uses absolute tools and the protected `current` release symlink.
The installed table must equal a fresh `crontab -l` readback. No manual collector
run substitutes for scheduling: candidate evidence is cleared, and the release
gate must see two advancing **actual cron publications**. Missing/stopped cron,
unusable Docker, bad mounts or missing worker persistence fail that gate.

Rollback preserves unrelated jobs added since activation, restores the previous
managed entries, and verifies the resulting table. If managed entries have been
changed by an operator it refuses to overwrite them and reports intervention is
required. It waits for an in-flight collector lock before restoring the prior
project name and immutable collector image ID and clearing candidate evidence/history. Crontab has no atomic
compare-and-swap: operators must not edit the table during deployment. Legacy
root units are not modified or disabled; an existing privileged collector requires
separate operator migration, not an implicit privilege escalation.

The canonical **actual runtime** `compose.yml` mounts only
`/opt/my-cash-flow-bot/monitor/output:/run/vydno-monitor:ro` into **admin and worker**,
with `MONITOR_EVIDENCE_FILE=/run/vydno-monitor/evidence.json` in both. Mounting
the directory keeps atomic replacements visible. Inputs, restart history, backups
and Docker socket remain outside application mounts. The collector task executes
in worker, not admin.

Before committing `current-release`, `ops/monitor_readback.py` verifies exact-SHA
admin/worker image tags, configured paths, host/mount JSON equality in both
containers, complete fresh finite CPU/RAM/disk/uptime, all eight containers running
and none unhealthy, and a successive advancing host observation. It then waits
up to 150 seconds for a **new persisted MonitorSnapshot** created after the gate
started whose four numeric host metrics **and exact `cpu_observed_at` producer
measurement timestamp** match a sample read from the host. It
does not call `collect()` directly or enqueue a substitute task: normal beat and
worker must produce the row. A timeout or any activation/readback failure runs
the existing application rollback and restores prior managed cron entries,
clearing candidate evidence/restart history. The database is never auto-restored.

The production workflow additionally runs the existing read-only HTTP shell and
public startup probes from the independent GitHub runner and retains their JSON
receipts. Nonzero failures block promotion. This is a release-time independent
check, **not** continuous external paging or proof of live authentication. A
post-rollout public probe failure blocks promotion but is not an automatic remote
database/application rollback; inspect the workflow and restore through the
approved path. The receipts are not copied into the host input tree by this step.
For continuous dashboard signals and paging, provision the genuinely separate
30-second producer and pinned authenticated receipt transport described above.
Missing backup/restore/external/isolated integrations remain unknown.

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
This contract test is not full Django, real cron or production-mount acceptance.

Remaining rollout prerequisites: actual Linux cron/permissions and
Docker acceptance, disk selection, verified continuous independent receipt
transport/runner, authentic off-host backup and production restore evidence,
realistic verifier capacity/cadence, exact-SHA release gates and operator readback.
Opt in to real local Docker isolation acceptance with
`MONITOR_DOCKER_ACCEPTANCE=1 python -m unittest ops.tests.test_monitor_activation -v`
(preloaded `mcf-admin:local`; no pulls). It resolves the image to an immutable ID,
runs the actual collector using narrow mounts, checks publication, then attempts
forbidden filesystem writes and network access and checks UID/capabilities/NNP,
no socket and cleared environment. On Docker Desktop, host proc means the Linux
Docker VM, not Windows. The test supplies a marked synthetic disk/status snapshot;
it does not pretend to measure the Windows/VPS data volume or live inventory.
The Linux shell suite uses a file-backed crontab/Docker seam; it proves activation,
readback and guarded rollback logic, not a running cron daemon.

Local tests exercise formulas, receipt integrity, readback freshness, worker wiring,
archive policy, and unprivileged Linux activation/rollback with a file-backed crontab seam.
They do not prove a real cron daemon, production Docker inventory or app mounts. Run
`python -m unittest ops.tests.test_monitor_activation ops.tests.test_monitor_host
ops.tests.test_backup_receipt ops.tests.test_release_artifact -v` before release.
