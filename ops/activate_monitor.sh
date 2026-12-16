#!/usr/bin/env bash
# Sourced only by the already approved, checksum-verified server rollout.
# Functions deliberately do not read the application environment or any secret.
monitor_prepare() {
    [[ $EUID == 0 ]] || { printf '%s\n' 'Monitor activation requires root' >&2; return 1; }
    command -v systemctl >/dev/null
    command -v systemd-analyze >/dev/null
    local path unit
    for path in /var/lib/vydno-monitor /var/lib/vydno-monitor/output /var/lib/vydno-monitor-input; do
        [[ ! -L "$path" ]] || return 1
    done
    install -d -o root -g root -m 0755 /var/lib/vydno-monitor /var/lib/vydno-monitor/output
    install -d -o root -g root -m 0700 /var/lib/vydno-monitor-input
    MONITOR_BACKUP="$BACKUP_DIR/monitor-units"
    install -d -m 0700 "$MONITOR_BACKUP"
    systemctl is-enabled --quiet vydno-monitor-host.timer && touch "$MONITOR_BACKUP/enabled" || true
    systemctl is-active --quiet vydno-monitor-host.timer && touch "$MONITOR_BACKUP/active" || true
    for unit in vydno-monitor-host.service vydno-monitor-host.timer; do
        [[ ! -L /etc/systemd/system/$unit ]] || return 1
        if [[ -f /etc/systemd/system/$unit ]]; then
            cp -p "/etc/systemd/system/$unit" "$MONITOR_BACKUP/$unit"
        fi
    done
    if [[ -f /var/lib/vydno-monitor/project ]]; then
        cp -p /var/lib/vydno-monitor/project "$MONITOR_BACKUP/project"
    fi
    MONITOR_PREPARED=1
    printf '%s\n' "$PROJECT_NAME" > /var/lib/vydno-monitor/project
    chmod 0600 /var/lib/vydno-monitor/project
}
monitor_activate() {
    local unit
    if [[ -f "$MONITOR_BACKUP/vydno-monitor-host.timer" ]]; then systemctl stop vydno-monitor-host.timer; fi
    if [[ -f "$MONITOR_BACKUP/vydno-monitor-host.service" ]]; then systemctl stop vydno-monitor-host.service; fi
    for unit in vydno-monitor-host.service vydno-monitor-host.timer; do
        install -o root -g root -m 0644 "$CURRENT/ops/systemd/$unit" "/etc/systemd/system/$unit"
    done
    systemd-analyze verify /etc/systemd/system/vydno-monitor-host.service /etc/systemd/system/vydno-monitor-host.timer
    systemctl daemon-reload
    systemctl start vydno-monitor-host.service
    systemctl enable --now vydno-monitor-host.timer
    systemctl is-active --quiet vydno-monitor-host.timer
}
monitor_rollback() {
    [[ ${MONITOR_PREPARED:-0} == 1 ]] || return 0
    local unit
    systemctl disable --now vydno-monitor-host.timer || true
    systemctl stop vydno-monitor-host.service || true
    for unit in vydno-monitor-host.service vydno-monitor-host.timer; do
        if [[ -f "$MONITOR_BACKUP/$unit" ]]; then
            cp -p "$MONITOR_BACKUP/$unit" "/etc/systemd/system/$unit"
        else
            rm -f "/etc/systemd/system/$unit"
        fi
    done
    if [[ -f "$MONITOR_BACKUP/project" ]]; then
        cp -p "$MONITOR_BACKUP/project" /var/lib/vydno-monitor/project
    else
        rm -f /var/lib/vydno-monitor/project
    fi
    systemctl daemon-reload
    [[ ! -f "$MONITOR_BACKUP/enabled" ]] || systemctl enable vydno-monitor-host.timer
    [[ ! -f "$MONITOR_BACKUP/active" ]] || systemctl start vydno-monitor-host.timer
    # Never retain candidate health as if it described the restored release.
    rm -f /var/lib/vydno-monitor/output/evidence.json /var/lib/vydno-monitor/restart-state.json
}
