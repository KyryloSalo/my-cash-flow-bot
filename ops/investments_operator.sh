#!/usr/bin/env bash
# Fixed-purpose production operation. Never print IDs, identity bindings, DB rows or environment.
set -euo pipefail
sha=${1:-}
action=${2:-}
ids=${3:-}
seed=${4:-}
[[ "$sha" =~ ^[0-9a-f]{40}$ && "$action" =~ ^(status|activate|disable)$ && "$seed" =~ ^[0-9a-f]{64}$ ]] || exit 2
if [[ "$action" == disable ]]; then
  [[ "$ids" == 0 ]] || exit 2
else
  [[ "$ids" =~ ^[1-9][0-9]{0,18},[1-9][0-9]{0,18}$ && "${ids%,*}" != "${ids#*,}" ]] || exit 2
fi
root=/opt/my-cash-flow-bot
exec 9> "$root/.deploy.lock"
flock -n 9 || { printf 'Production runtime is busy\n' >&2; exit 2; }
IFS= read -r deployed < "$root/current-release"
[[ "$deployed" == "$sha" && "$(readlink -f "$root/current")" == "$root/releases/$sha" ]] || {
  printf 'Production release mismatch\n' >&2; exit 2;
}
admin=$(docker ps --filter label=com.docker.compose.project=my-cash-flow-bot \
  --filter label=com.docker.compose.service=admin --format '{{.ID}}')
[[ "$admin" =~ ^[0-9a-f]{12,64}$ ]] || { printf 'Admin runtime missing or ambiguous\n' >&2; exit 2; }
[[ "$(docker inspect --format '{{.State.Health.Status}} {{.Config.Image}}' "$admin")" == "healthy mcf-admin:$sha" ]] || {
  printf 'Admin runtime identity or health mismatch\n' >&2; exit 2;
}
operate() {
  docker exec "$admin" python manage.py investments_activation "$@" 2>/dev/null || {
    printf 'Investments operation refused; active access is not confirmed\n' >&2; return 2;
  }
}
status() {
  operate --action status --telegram-id "$ids" --seed-sha256 "$seed"
}
show_state() {
  python3 -c 'import json,sys; d=json.load(sys.stdin); expected=sys.argv[1]; state=d.get("status"); enabled=d.get("enabled"); states={"ready":(False,),"active":(True,),"identity_not_verified":(False,None),"disabled":(False,)}; ok=state in states and any(enabled is value for value in states[state]) and expected in ("any",state); sys.exit(2) if not ok else print("investments_status="+state+" enabled="+("unknown" if enabled is None else str(enabled).lower()))' "$1"
}
case "$action" in
  status) status | show_state any ;;
  activate)
    before=$(status)
    binding=$(printf '%s\n' "$before" | python3 -c 'import json,re,sys; d=json.load(sys.stdin); b=d.get("binding", ""); sys.exit("Both pinned accounts, ordinary tracked sessions and demos must pass preflight") if d.get("identity_verified") is not True or d.get("testers") != 2 or not re.fullmatch("[0-9a-f]{64}", b) else print(b)')
    operate --action activate --telegram-id "$ids" --seed-sha256 "$seed" --binding "$binding" >/dev/null
    status | show_state active
    ;;
  disable)
    operate --action disable >/dev/null
    operate --action status | show_state disabled
    ;;
esac
