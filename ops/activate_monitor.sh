#!/usr/bin/env bash
# Sourced only by the approved checksum-verified rollout; no sudo or env-file reads.
monitor_cron_read() {
    local status=0
    LC_ALL=C crontab -l > "$1" 2> "$1.error" || status=$?
    if (( status != 0 )); then
        # Only the documented empty-user case is safe to treat as an empty table.
        [[ $status == 1 ]] && grep -q '^no crontab for ' "$1.error" || return 1
        : > "$1"
    fi
    rm -f "$1.error"
}
monitor_cron_without_owned() {
    # The marker is reserved to this deployment. Never remove unrelated entries.
    grep -v '# vydno-monitor-host$' "$1" > "$2" || [[ $? == 1 ]]
}
monitor_prepare() {
    local tool path
    for tool in crontab flock python3 timeout docker; do command -v "$tool" >/dev/null || return 1; done
    MONITOR_PYTHON=$(command -v python3) || return 1
    [[ "$MONITOR_PYTHON" =~ ^/[A-Za-z0-9_./-]+$ && -x "$MONITOR_PYTHON" ]] || return 1
    [[ "$ROOT" =~ ^/[A-Za-z0-9_./-]+$ && "$CURRENT" == "$ROOT/current" ]] || return 1
    [[ "$PROJECT_NAME" =~ ^[A-Za-z0-9][A-Za-z0-9_.-]*$ ]] || return 1
    MONITOR_DIR="$ROOT/monitor"
    MONITOR_BACKUP="$BACKUP_DIR/monitor-cron"
    for path in "$MONITOR_DIR" "$MONITOR_DIR/output" "$MONITOR_DIR/input" "$MONITOR_DIR/project" "$MONITOR_DIR/image" "$MONITOR_DIR/state" "$MONITOR_DIR/state/restart-state.json" "$MONITOR_DIR/collector.lock"; do
        [[ ! -L "$path" ]] || return 1
    done
    install -d -m 0755 "$MONITOR_DIR" "$MONITOR_DIR/output" || return 1
    install -d -m 0700 "$MONITOR_DIR/input" "$MONITOR_DIR/state" "$MONITOR_BACKUP" || return 1
    [[ -w "$MONITOR_DIR/output" ]] || return 1
    monitor_cron_read "$MONITOR_BACKUP/before" || return 1
    # Prove this identity may install its own table before any service is stopped.
    # Some cron builds truncate long archive paths passed as filenames.
    crontab - < "$MONITOR_BACKUP/before" || return 1
    monitor_cron_read "$MONITOR_BACKUP/preflight-readback" || return 1
    cmp -s "$MONITOR_BACKUP/before" "$MONITOR_BACKUP/preflight-readback" || return 1
    [[ ! -f "$MONITOR_DIR/project" ]] || cp -p "$MONITOR_DIR/project" "$MONITOR_BACKUP/project"
    [[ ! -f "$MONITOR_DIR/image" ]] || cp -p "$MONITOR_DIR/image" "$MONITOR_BACKUP/image"
    MONITOR_PREPARED=1
}
monitor_activate() {
    local current="$MONITOR_BACKUP/current" next="$MONITOR_BACKUP/installed" image
    # The caller has loaded and verified this approved release image before activation.
    image=$(docker --host unix:///var/run/docker.sock image inspect "mcf-admin:$RELEASE_ID" --format '{{.Id}}') || return 1
    [[ "$image" =~ ^sha256:[0-9a-f]{64}$ && $(id -u) != 0 ]] || return 1
    docker --host unix:///var/run/docker.sock run --rm --pull=never --network=none --cap-drop=ALL --security-opt=no-new-privileges --read-only --user "$(id -u):$(id -g)" --entrypoint /usr/bin/env "$image" -i /usr/local/bin/python -I -c 'import argparse,datetime,hashlib,hmac,json,math,os,pathlib,shutil,subprocess,tempfile,time; assert os.getuid() != 0' || return 1
    monitor_cron_read "$current" || return 1
    monitor_cron_without_owned "$current" "$next" || return 1
    # Cron receives a clean environment; no application credentials are inherited.
    local command="/usr/bin/env -i PATH=/usr/bin:/bin HOME=/nonexistent /usr/bin/flock -n $MONITOR_DIR/collector.lock /usr/bin/timeout 25 $MONITOR_PYTHON $CURRENT/ops/monitor_runtime.py"
    printf '* * * * * %s >/dev/null 2>&1 # vydno-monitor-host\n' "$command" >> "$next"
    printf '* * * * * /bin/sleep 30; %s >/dev/null 2>&1 # vydno-monitor-host\n' "$command" >> "$next"
    # Guard rollback even if crontab reports failure after writing.
    MONITOR_PUBLISHED=1
    crontab - < "$next" || return 1
    monitor_cron_read "$MONITOR_BACKUP/readback" || return 1
    cmp -s "$next" "$MONITOR_BACKUP/readback" || return 1
    printf '%s\n' "$PROJECT_NAME" > "$MONITOR_DIR/project"
    chmod 0600 "$MONITOR_DIR/project" || return 1
    printf '%s\n' "$image" > "$MONITOR_DIR/image"
    chmod 0600 "$MONITOR_DIR/image" || return 1
    # No manual collection: the readback must observe actual cron publications.
    rm -f "$MONITOR_DIR/output/evidence.json" "$MONITOR_DIR/state/restart-state.json"
}
monitor_rollback() {
    [[ ${MONITOR_PREPARED:-0} == 1 && ${MONITOR_PUBLISHED:-0} == 1 ]] || return 0
    local current="$MONITOR_BACKUP/rollback-current" restored="$MONITOR_BACKUP/restored"
    monitor_cron_read "$current" || return 1
    # Do not clobber an operator's replacement of the managed entries.
    grep '# vydno-monitor-host$' "$current" > "$MONITOR_BACKUP/owned-now" || true
    grep '# vydno-monitor-host$' "$MONITOR_BACKUP/installed" > "$MONITOR_BACKUP/owned-installed" || true
    cmp -s "$MONITOR_BACKUP/owned-now" "$MONITOR_BACKUP/owned-installed" || return 1
    monitor_cron_without_owned "$current" "$restored" || return 1
    grep '# vydno-monitor-host$' "$MONITOR_BACKUP/before" >> "$restored" || true
    crontab - < "$restored" || return 1
    monitor_cron_read "$MONITOR_BACKUP/restored-readback" || return 1
    cmp -s "$restored" "$MONITOR_BACKUP/restored-readback" || return 1
    # Serialize against an in-flight collector before clearing candidate state.
    (
        flock -w 30 8 || exit 1
        if [[ -f "$MONITOR_BACKUP/project" ]]; then
            cp -p "$MONITOR_BACKUP/project" "$MONITOR_DIR/project"
        else
            rm -f "$MONITOR_DIR/project"
        fi
        if [[ -f "$MONITOR_BACKUP/image" ]]; then
            cp -p "$MONITOR_BACKUP/image" "$MONITOR_DIR/image"
        else
            rm -f "$MONITOR_DIR/image"
        fi
        rm -f "$MONITOR_DIR/output/evidence.json" "$MONITOR_DIR/state/restart-state.json"
    ) 8> "$MONITOR_DIR/collector.lock"
}
