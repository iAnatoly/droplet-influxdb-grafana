#!/usr/bin/env bash
# Idempotent helper for provisioning least-privilege InfluxDB v1 database,
# users, and one-way HTTPS replication for Hydrific Droplet between:
#   - edge host (home LAN InfluxDB 1.8)
#   - cloud host (remote InfluxDB 1.x + Grafana)
#
# Uses HTTP POST via `curl --config -` (stdin) so credentials and InfluxQL
# statements are never exposed in process arguments (`ps aux` / `/proc/cmdline`).
#
# Safety note for existing deployments already replicating other databases:
#   In `cloud` mode, if user `replicator` already exists, its password is left
#   untouched (unless UPDATE_REPLICATOR_PW=true) so existing subscriptions keep
#   working, and GRANT WRITE ON "droplet" TO "replicator" is applied.

set -euo pipefail

mode="${1:-}"
INFLUX_URL="${INFLUX_URL:-http://127.0.0.1:8086}"
INFLUX_ADMIN_USER="${INFLUX_ADMIN_USER:-admin}"
UPDATE_REPLICATOR_PW="${UPDATE_REPLICATOR_PW:-false}"

if [[ -z "${INFLUX_ADMIN_PW:-}" ]]; then
  echo "Set INFLUX_ADMIN_PW in your environment before running." >&2
  exit 1
fi

escape_influxql() {
  python3 -c 'import sys; s = sys.argv[1]; print(s.replace("\\", "\\\\").replace("'\''", "\\'\''"), end="")' "$1"
}

urlencode_component() {
  python3 -c 'import sys, urllib.parse; print(urllib.parse.quote(sys.argv[1], safe=""), end="")' "$1"
}

run_influxql() {
  local query="$1"
  local response
  response=$(
    curl -sS -f -X POST "${INFLUX_URL}/query" \
      --config - \
      --data-urlencode "q=${query}" <<EOF
user = "${INFLUX_ADMIN_USER}:${INFLUX_ADMIN_PW}"
EOF
  )
  if echo "$response" | grep -q '"error"'; then
    echo "InfluxDB query error: $response" >&2
    return 1
  fi
  printf '%s\n' "$response"
}

user_exists() {
  local username="$1"
  local existing
  existing="$(run_influxql 'SHOW USERS')"
  echo "$existing" | grep -q "\"${username}\""
}

ensure_user() {
  local username="$1"
  local password="$2"
  local escaped_pw
  escaped_pw="$(escape_influxql "$password")"

  if user_exists "$username"; then
    run_influxql "SET PASSWORD FOR \"${username}\" = '${escaped_pw}'" >/dev/null
  else
    run_influxql "CREATE USER \"${username}\" WITH PASSWORD '${escaped_pw}'" >/dev/null
  fi
}

case "$mode" in
  edge)
    : "${DROPLET_WRITE_PW:?Set DROPLET_WRITE_PW}"
    : "${DROPLET_READ_PW:?Set DROPLET_READ_PW}"
    : "${REPLICATOR_PW:?Set REPLICATOR_PW (must match existing cloud replicator password)}"
    : "${CLOUD_DOMAIN:?Set CLOUD_DOMAIN (e.g. metrics.example.com)}"

    run_influxql 'CREATE DATABASE "droplet"' >/dev/null
    ensure_user "droplet_write" "$DROPLET_WRITE_PW"
    run_influxql 'GRANT WRITE ON "droplet" TO "droplet_write"' >/dev/null
    ensure_user "droplet_read" "$DROPLET_READ_PW"
    run_influxql 'GRANT READ ON "droplet" TO "droplet_read"' >/dev/null

    # Optional: bound retention on edge storage if desired, e.g.:
    #   run_influxql 'ALTER RETENTION POLICY "autogen" ON "droplet" DURATION 730d REPLICATION 1 DEFAULT' >/dev/null

    subs="$(run_influxql 'SHOW SUBSCRIPTIONS')"
    if echo "$subs" | grep -q '"droplet"' && echo "$subs" | grep -q '"sub"'; then
      run_influxql 'DROP SUBSCRIPTION "sub" ON "droplet"."autogen"' >/dev/null
    fi

    encoded_rep_pw="$(urlencode_component "$REPLICATOR_PW")"
    sub_url="$(escape_influxql "https://replicator:${encoded_rep_pw}@${CLOUD_DOMAIN}:443")"
    run_influxql "CREATE SUBSCRIPTION \"sub\" ON \"droplet\".\"autogen\" DESTINATIONS ALL '${sub_url}'" >/dev/null
    echo "Edge InfluxDB database 'droplet', users, and subscription configured."
    ;;

  cloud)
    : "${GRAFANA_READ_PW:?Set GRAFANA_READ_PW}"

    run_influxql 'CREATE DATABASE "droplet"' >/dev/null

    if user_exists "replicator"; then
      if [[ "$UPDATE_REPLICATOR_PW" == "true" ]]; then
        : "${REPLICATOR_PW:?Set REPLICATOR_PW when UPDATE_REPLICATOR_PW=true}"
        ensure_user "replicator" "$REPLICATOR_PW"
      else
        echo "User 'replicator' already exists; preserving existing password."
      fi
    else
      : "${REPLICATOR_PW:?Set REPLICATOR_PW to create user 'replicator'}"
      ensure_user "replicator" "$REPLICATOR_PW"
    fi

    run_influxql 'GRANT WRITE ON "droplet" TO "replicator"' >/dev/null
    ensure_user "droplet_grafana" "$GRAFANA_READ_PW"
    run_influxql 'GRANT READ ON "droplet" TO "droplet_grafana"' >/dev/null
    echo "Cloud InfluxDB database 'droplet' and least-privilege users configured."
    ;;

  *)
    echo "Usage: INFLUX_ADMIN_PW=... $0 <edge|cloud>" >&2
    exit 1
    ;;
esac
