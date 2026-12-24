#!/usr/bin/env bash
# Writes nginx connection metrics for the node exporter's textfile collector.
# nginx logs one line each time a worker has no connection left; those requests
# fail before any upstream sees them, so nothing else on the host notices.
set -euo pipefail

error_log="${1:-/var/log/nginx/error.log}"
out="${2:-/var/lib/prometheus/node-exporter/bntpool_nginx.prom}"

# The count restarts with each day's log, which Prometheus treats as a counter reset.
exhausted="$(grep -c 'worker_connections are not enough' "${error_log}" || true)"
# Requests failed because every local port to the API was already in use.
api_ports_exhausted="$(grep -c 'connect() to 127.0.0.1:24783 failed (99:' "${error_log}" || true)"

connections="$(ss -Htn state established '( sport = :443 or sport = :80 )' | wc -l)"
api_connections="$(ss -Htn state established '( dport = :24783 )' | wc -l)"

tmp="$(mktemp "${out}.XXXXXX")"
trap 'rm -f "${tmp}"' EXIT
cat > "${tmp}" <<METRICS
# HELP bntpool_nginx_connections_exhausted_total Connections nginx failed because a worker had none left.
# TYPE bntpool_nginx_connections_exhausted_total counter
bntpool_nginx_connections_exhausted_total ${exhausted:-0}
# HELP bntpool_nginx_connections Established website and API client connections.
# TYPE bntpool_nginx_connections gauge
bntpool_nginx_connections ${connections}
# HELP bntpool_nginx_api_ports_exhausted_total Requests nginx failed because it had no local port left to reach the API.
# TYPE bntpool_nginx_api_ports_exhausted_total counter
bntpool_nginx_api_ports_exhausted_total ${api_ports_exhausted:-0}
# HELP bntpool_api_connections Established connections to the pool API waiting for or receiving a reply.
# TYPE bntpool_api_connections gauge
bntpool_api_connections ${api_connections}
METRICS
chmod 0644 "${tmp}"
mv "${tmp}" "${out}"
