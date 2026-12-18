#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'EOF'
Deploy blocknet-pool to the current primary pool host.

Usage:
  scripts/deploy_bntpool.sh [--skip-build] [--skip-ui-build] [--api-only] [--stratum-only] [--provision-monitoring] [--provision-recovery] [--deploy-cloudflare] [--monitor-only] [--recovery-only] [--restart-gateway] [--no-restart]

--no-restart uploads binaries and installs units without restarting any
service (used before migrate_bntpool_to_gateway.sh).

With the Stratum gateway enabled on the host (STRATUM_GATEWAY.md), a Stratum
deploy hands miners over to a new engine instance instead of restarting:
miners stay connected. The gateway itself is only restarted with
--restart-gateway, which disconnects every miner once.

Environment overrides:
  BNTPOOL_HOST             SSH host alias (default: bntpool)
  BNTPOOL_REMOTE_DIR       Remote pool directory (default: /opt/blocknet/blocknet-pool)
  BNTPOOL_API_SERVICE      Systemd API service name (default: blocknet-pool-api.service)
  BNTPOOL_STRATUM_SERVICE  Systemd Stratum service name (default: blocknet-pool-stratum.service)
  BNTPOOL_MONITOR_SERVICE  Systemd monitor service name (default: blocknet-pool-monitor.service)
  BNTPOOL_RECOVERY_SERVICE Systemd recovery service name (default: blocknet-pool-recoveryd.service)
  BNTPOOL_RECOVERY_SOCKET  Systemd recovery socket name (default: blocknet-pool-recoveryd.socket)
  BNTPOOL_ALLOW_RETIRED_HOST  Set to 1 to allow explicit deploys to oldpool / 5.161.113.120
  BNTPOOL_FORCE_RESTART    Set to 1 to force a restart even when binary hashes are unchanged
  BNTPOOL_REMOTE_BUILD     Set to 1 to build release binaries on the target host after source sync
  BNTPOOL_LOCAL_BUILD_IMAGE  Optional Docker image used for local builds
  BNTPOOL_SKIP_VERIFY      Set to 1 to skip post-deploy smoke verification
  DOCKER_DEFAULT_PLATFORM  Use linux/amd64 with BNTPOOL_LOCAL_BUILD_IMAGE when deploying from macOS
EOF
}

skip_build=0
skip_ui_build=0
api_only=0
stratum_only=0
provision_monitoring=0
provision_recovery=0
deploy_cloudflare=0
monitor_only=0
recovery_only=0
restart_gateway=0
no_restart=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --skip-build)
      skip_build=1
      shift
      ;;
    --skip-ui-build)
      skip_ui_build=1
      shift
      ;;
    --api-only)
      api_only=1
      shift
      ;;
    --stratum-only)
      stratum_only=1
      shift
      ;;
    --restart-gateway)
      restart_gateway=1
      shift
      ;;
    --no-restart)
      no_restart=1
      shift
      ;;
    --provision-monitoring)
      provision_monitoring=1
      shift
      ;;
    --provision-recovery)
      provision_recovery=1
      shift
      ;;
    --deploy-cloudflare)
      deploy_cloudflare=1
      shift
      ;;
    --recovery-only)
      recovery_only=1
      shift
      ;;
    --monitor-only)
      monitor_only=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "unknown argument: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

if (( api_only + stratum_only + monitor_only + recovery_only > 1 )); then
  echo "--api-only, --stratum-only, --monitor-only, and --recovery-only cannot be combined" >&2
  exit 1
fi

if [[ ("${api_only}" == "1" || "${stratum_only}" == "1" || "${recovery_only}" == "1") && ("${provision_monitoring}" == "1" || "${provision_recovery}" == "1" || "${deploy_cloudflare}" == "1") ]]; then
  echo "--api-only/--stratum-only/--recovery-only cannot be combined with provisioning or Cloudflare deploy flags" >&2
  exit 1
fi

if [[ "${skip_build}" == "1" && "${BNTPOOL_REMOTE_BUILD:-0}" == "1" ]]; then
  echo "BNTPOOL_REMOTE_BUILD=1 cannot be combined with --skip-build" >&2
  exit 1
fi

# Old service journals can contain credential-bearing Postgres URLs.
filter_logs="sed -E 's#postgres(ql)?://[^[:space:]]+#<redacted-postgres-url>#Ig'"

host="${BNTPOOL_HOST:-bntpool}"
remote_dir="${BNTPOOL_REMOTE_DIR:-/opt/blocknet/blocknet-pool}"
api_service="${BNTPOOL_API_SERVICE:-blocknet-pool-api.service}"
stratum_service="${BNTPOOL_STRATUM_SERVICE:-blocknet-pool-stratum.service}"
monitor_service="${BNTPOOL_MONITOR_SERVICE:-blocknet-pool-monitor.service}"
recovery_service="${BNTPOOL_RECOVERY_SERVICE:-blocknet-pool-recoveryd.service}"
recovery_socket="${BNTPOOL_RECOVERY_SOCKET:-blocknet-pool-recoveryd.socket}"
allow_retired_host="${BNTPOOL_ALLOW_RETIRED_HOST:-0}"
force_restart="${BNTPOOL_FORCE_RESTART:-0}"
remote_build="${BNTPOOL_REMOTE_BUILD:-0}"
local_build_image="${BNTPOOL_LOCAL_BUILD_IMAGE:-}"
skip_verify="${BNTPOOL_SKIP_VERIFY:-0}"
remote_api_bin="${remote_dir}/target/release/blocknet-pool-api"
remote_stratum_bin="${remote_dir}/target/release/blocknet-pool-stratum"
remote_gateway_bin="${remote_dir}/target/release/blocknet-pool-gateway"
gateway_service="blocknet-pool-gateway.service"
remote_monitor_bin="${remote_dir}/target/release/blocknet-pool-monitor"
remote_recovery_bin="${remote_dir}/target/release/blocknet-pool-recoveryd"
remote_deploy_info="${remote_dir}/deploy-info.txt"
remote_postgres_dropin="/etc/systemd/system/postgresql@.service.d/restart-blocknet-pool.conf"

script_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
repo_dir="$(cd "${script_dir}/.." && pwd)"
host_uid="$(id -u)"
host_gid="$(id -g)"
local_api_bin="${repo_dir}/target/release/blocknet-pool-api"
local_stratum_bin="${repo_dir}/target/release/blocknet-pool-stratum"
local_gateway_bin="${repo_dir}/target/release/blocknet-pool-gateway"
local_monitor_bin="${repo_dir}/target/release/blocknet-pool-monitor"
local_recovery_bin="${repo_dir}/target/release/blocknet-pool-recoveryd"
deploy_started_at="$(date -u +%Y-%m-%dT%H:%M:%SZ)"
source_revision="$(git -C "${repo_dir}" rev-parse HEAD)"
source_branch="$(git -C "${repo_dir}" rev-parse --abbrev-ref HEAD)"
source_describe="$(git -C "${repo_dir}" describe --tags --always HEAD 2>/dev/null || git -C "${repo_dir}" rev-parse --short HEAD)"
source_dirty="0"
if [[ -n "$(git -C "${repo_dir}" status --porcelain)" ]]; then
  source_dirty="1"
fi
# The service user (blocknet) shares a group with the deploy user and runs the
# binaries and units installed from this tree, some as root. Never leave any of
# it group- or world-writable, whatever the local filesystem's modes are.
source_rsync_args=(
  -rltz
  --delete
  --omit-dir-times
  --no-owner
  --no-group
  --chmod=go-w
)
binary_rsync_args=(
  -rtzp
  --omit-dir-times
  --no-owner
  --no-group
  --chmod=go-w
)

guard_retired_host() {
  case "$1" in
    oldpool|*5.161.113.120*)
      if [[ "${allow_retired_host}" != "1" ]]; then
        echo "refusing to target retired host '$1'; use bntpool for the primary host or set BNTPOOL_ALLOW_RETIRED_HOST=1 to override" >&2
        exit 1
      fi
      ;;
  esac
}

ensure_remote_write_access() {
  if ! ssh "${host}" "set -euo pipefail; mkdir -p '${remote_dir}' '${remote_dir}/target/release'; test -w '${remote_dir}' && test -w '${remote_dir}/target/release'"; then
    echo "remote deploy user cannot write to ${remote_dir} on ${host}; fix the host alias or primary-host permissions before deploying" >&2
    exit 1
  fi
}

guard_retired_host "${host}"
ensure_remote_write_access

deploy_api=1
deploy_stratum=1
deploy_monitor=1
deploy_recovery=1
if [[ "${api_only}" == "1" ]]; then
  deploy_stratum=0
  deploy_monitor=0
  deploy_recovery=0
elif [[ "${stratum_only}" == "1" ]]; then
  deploy_api=0
  deploy_monitor=0
  deploy_recovery=0
elif [[ "${recovery_only}" == "1" ]]; then
  deploy_api=0
  deploy_stratum=0
  deploy_monitor=0
elif [[ "${monitor_only}" == "1" ]]; then
  deploy_api=0
  deploy_stratum=0
  deploy_recovery=0
fi

if [[ "${provision_monitoring}" == "1" ]]; then
  echo "==> provisioning monitoring stack on ${host}"
  BNTPOOL_HOST="${host}" BNTPOOL_REMOTE_DIR="${remote_dir}" \
    bash "${repo_dir}/scripts/provision_bntpool_monitoring.sh"
fi

remote_hash() {
  local path="$1"
  ssh "${host}" "set -euo pipefail; if [[ -f '${path}' ]]; then sha256sum '${path}' | awk '{print \$1}'; else echo '__missing__'; fi"
}

wait_remote_service_active() {
  local service="$1"
  ssh "${host}" "set -euo pipefail; \
    for _ in \$(seq 1 45); do \
      state=\$(systemctl is-active '${service}' || true); \
      if [[ \"\${state}\" == 'active' ]]; then exit 0; fi; \
      sleep 1; \
    done; \
    sudo systemctl status '${service}' --no-pager -l | ${filter_logs} || true; \
    exit 1"
}

# Prints the active Stratum engine unit in gateway mode.
active_stratum_engine() {
  ssh "${host}" "for i in a b; do \
      if systemctl is-active --quiet blocknet-pool-stratum@\$i.service; then echo blocknet-pool-stratum@\$i.service; exit 0; fi; \
    done; echo 'no active Stratum engine' >&2; exit 1"
}

# Starts the inactive engine instance on the new binary; the gateway makes
# it primary, moves every miner to it and retires the old instance, which
# exits 0. Prints the new engine's unit. Never stops the old engine itself:
# if the handover stalls, both keep running and the deploy fails loudly.
handover_stratum_engine() {
  ssh "${host}" "set -euo pipefail; \
    old=''; for i in a b; do systemctl is-active --quiet blocknet-pool-stratum@\$i.service && old=\$i; done; \
    if [[ \$old == a ]]; then new=b; else new=a; fi; \
    echo \"==> starting blocknet-pool-stratum@\$new; the gateway hands miners over from \${old:-none}\" >&2; \
    sudo systemctl start blocknet-pool-stratum@\$new.service; \
    for _ in \$(seq 1 30); do systemctl is-active --quiet blocknet-pool-stratum@\$new.service && break; sleep 1; done; \
    systemctl is-active --quiet blocknet-pool-stratum@\$new.service || { echo \"blocknet-pool-stratum@\$new failed to start; miners stay on \$old\" >&2; sudo journalctl -u blocknet-pool-stratum@\$new.service --no-pager -n 40 | ${filter_logs} >&2; exit 1; }; \
    if [[ -n \$old ]]; then \
      for _ in \$(seq 1 900); do systemctl is-active --quiet blocknet-pool-stratum@\$old.service || break; sleep 1; done; \
      if systemctl is-active --quiet blocknet-pool-stratum@\$old.service; then \
        echo \"handover stalled: blocknet-pool-stratum@\$old still active after 15 min; both engines left running. Check the draining miner count and replay failures before intervening.\" >&2; \
        curl -s 127.0.0.1:24786/metrics >&2 || true; exit 1; \
      fi; \
      result=\$(systemctl show -p Result --value blocknet-pool-stratum@\$old.service); \
      echo \"==> blocknet-pool-stratum@\$old retired (result=\$result)\" >&2; \
      sudo systemctl disable --quiet blocknet-pool-stratum@\$old.service; \
    fi; \
    sudo systemctl enable --quiet blocknet-pool-stratum@\$new.service; \
    curl -s 127.0.0.1:24786/metrics | grep -E 'gateway_(miners|engines|migrations_total|replay_failures_total|busy_replies_total)' >&2 || true; \
    echo blocknet-pool-stratum@\$new.service"
}

remote_build_release() {
  local build_cmd
  build_cmd=""
  if [[ "${deploy_api}" == "1" ]]; then
    build_cmd+="cargo build --release -p blocknet-pool-api-app --bin blocknet-pool-api; "
  fi
  if [[ "${deploy_stratum}" == "1" ]]; then
    build_cmd+="cargo build --release -p blocknet-pool-stratum-app --bin blocknet-pool-stratum; "
    build_cmd+="cargo build --release -p blocknet-pool-gateway-app --bin blocknet-pool-gateway; "
  fi
  if [[ "${deploy_monitor}" == "1" ]]; then
    build_cmd+="cargo build --release -p blocknet-pool-monitor-app --bin blocknet-pool-monitor; "
  fi
  if [[ "${deploy_recovery}" == "1" ]]; then
    build_cmd+="cargo build --release -p blocknet-pool-recoveryd-app --bin blocknet-pool-recoveryd; "
  fi

  ssh "${host}" "set -euo pipefail; \
    if [[ -f \"\$HOME/.cargo/env\" ]]; then . \"\$HOME/.cargo/env\"; fi; \
    command -v cargo >/dev/null 2>&1 || { echo 'cargo is required on the remote host for BNTPOOL_REMOTE_BUILD=1' >&2; exit 1; }; \
    cd '${remote_dir}'; \
    ${build_cmd}"
}

verify_remote_binary() {
  local label="$1"
  local path="$2"
  ssh "${host}" "set -euo pipefail; \
    test -x '${path}'; \
    desc=\$(file -b '${path}'); \
    case \"\${desc}\" in \
      *'ELF 64-bit'*'x86-64'*) printf 'verified_binary\t%s\t%s\n' '${label}' \"\${desc}\" ;; \
      *) echo '${label} is not a Linux x86-64 executable: '\"\${desc}\" >&2; exit 1 ;; \
    esac"
}

verify_deploy_binaries() {
  if [[ "${deploy_api}" == "1" ]]; then
    verify_remote_binary "blocknet-pool-api" "${remote_api_bin}"
  fi
  if [[ "${deploy_stratum}" == "1" ]]; then
    verify_remote_binary "blocknet-pool-stratum" "${remote_stratum_bin}"
    verify_remote_binary "blocknet-pool-gateway" "${remote_gateway_bin}"
  fi
  if [[ "${deploy_monitor}" == "1" ]]; then
    verify_remote_binary "blocknet-pool-monitor" "${remote_monitor_bin}"
  fi
  if [[ "${deploy_recovery}" == "1" ]]; then
    verify_remote_binary "blocknet-pool-recoveryd" "${remote_recovery_bin}"
  fi
}

# A partial deploy cannot assign its revision to binaries it did not build.
# Carry a previous build forward only when its on-disk hash still matches.
write_binary_info() {
  local name="$1" hash="$2" selected="$3" previous="$4"
  local revision=unknown
  if [[ "$selected" == 1 && "$skip_build" == 0 ]]; then
    revision="$source_revision"
    if [[ "$source_dirty" == 1 ]]; then revision+="-dirty"; fi
  elif [[ "$hash" != __missing__ ]] && grep -Fxq "${name}_hash=$hash" <<<"$previous"; then
    local recorded
    recorded="$(sed -n "s/^${name}_revision=//p" <<<"$previous")"
    if [[ "$recorded" =~ ^[0-9a-f]{40}(-dirty)?$ ]]; then revision="$recorded"; fi
  fi
  echo "${name}_hash=$hash"
  echo "${name}_revision=$revision"
}

write_remote_deploy_info() {
  local tmp previous
  previous="$(ssh "$host" "if test -r '$remote_deploy_info'; then cat '$remote_deploy_info'; fi")"
  tmp="$(mktemp)"
  {
    echo "revision=${source_revision}"
    echo "branch=${source_branch}"
    echo "describe=${source_describe}"
    echo "dirty=${source_dirty}"
    echo "deployed_at=${deploy_started_at}"
    if [[ "${remote_build}" == "1" ]]; then
      echo "build_mode=remote"
    else
      echo "build_mode=local"
    fi
    write_binary_info api "$after_api_hash" "$deploy_api" "$previous"
    write_binary_info stratum "$after_stratum_hash" "$deploy_stratum" "$previous"
    write_binary_info gateway "$after_gateway_hash" "$deploy_stratum" "$previous"
    write_binary_info monitor "$after_monitor_hash" "$deploy_monitor" "$previous"
    write_binary_info recovery "$after_recovery_hash" "$deploy_recovery" "$previous"
  } >"${tmp}"
  scp "${tmp}" "${host}:${remote_deploy_info}"
  rm -f "${tmp}"
}

build_locally() {
  if [[ -n "${local_build_image}" ]]; then
    if ! command -v docker >/dev/null 2>&1; then
      echo "docker is required when BNTPOOL_LOCAL_BUILD_IMAGE is set" >&2
      exit 1
    fi
    local build_cmd
    build_cmd=""
    if [[ "${deploy_api}" == "1" ]]; then
      build_cmd+="cargo build --release -p blocknet-pool-api-app --bin blocknet-pool-api; "
    fi
    if [[ "${deploy_stratum}" == "1" ]]; then
      build_cmd+="cargo build --release -p blocknet-pool-stratum-app --bin blocknet-pool-stratum; "
      build_cmd+="cargo build --release -p blocknet-pool-gateway-app --bin blocknet-pool-gateway; "
    fi
    if [[ "${deploy_monitor}" == "1" ]]; then
      build_cmd+="cargo build --release -p blocknet-pool-monitor-app --bin blocknet-pool-monitor; "
    fi
    if [[ "${deploy_recovery}" == "1" ]]; then
      build_cmd+="cargo build --release -p blocknet-pool-recoveryd-app --bin blocknet-pool-recoveryd; "
    fi
    docker run --rm \
      -v "${repo_dir}:/work" \
      -w /work \
      -e HOST_UID="${host_uid}" \
      -e HOST_GID="${host_gid}" \
      "${local_build_image}" \
      bash -lc "set -euo pipefail; export PATH=/usr/local/cargo/bin:\$PATH; ${build_cmd}; chown -R \"${host_uid}:${host_gid}\" /work/target"
  else
    if [[ "$(uname -s)" != "Linux" ]]; then
      echo "refusing to build deploy binaries on non-Linux host without BNTPOOL_LOCAL_BUILD_IMAGE; set BNTPOOL_LOCAL_BUILD_IMAGE and DOCKER_DEFAULT_PLATFORM=linux/amd64 or build on Linux" >&2
      exit 1
    fi
    if [[ "${deploy_api}" == "1" ]]; then
      cargo build --release -p blocknet-pool-api-app --bin blocknet-pool-api
    fi
    if [[ "${deploy_stratum}" == "1" ]]; then
      cargo build --release -p blocknet-pool-stratum-app --bin blocknet-pool-stratum
      cargo build --release -p blocknet-pool-gateway-app --bin blocknet-pool-gateway
    fi
    if [[ "${deploy_monitor}" == "1" ]]; then
      cargo build --release -p blocknet-pool-monitor-app --bin blocknet-pool-monitor
    fi
    if [[ "${deploy_recovery}" == "1" ]]; then
      cargo build --release -p blocknet-pool-recoveryd-app --bin blocknet-pool-recoveryd
    fi
  fi
}

if [[ "${deploy_api}" == "1" && "${skip_ui_build}" -eq 0 ]]; then
  echo "==> building web ui bundle locally"
  if ! command -v npm >/dev/null 2>&1; then
    echo "npm is required to build frontend bundle (or run with --skip-ui-build)" >&2
    exit 1
  fi
  npm --prefix "${repo_dir}/frontend" ci
  npm --prefix "${repo_dir}/frontend" run build
fi

echo "==> syncing source to ${host}:${remote_dir}"
rsync "${source_rsync_args[@]}" \
  --exclude='.git' \
  --exclude='target' \
  --exclude='frontend/node_modules' \
  --exclude='frontend/dist' \
  --exclude='/deploy-info.txt' \
  --exclude='pool.db' \
  --exclude='data' \
  --exclude='.env' \
  --exclude='config.json' \
  --exclude='scripts/__pycache__/' \
  "${repo_dir}/" "${host}:${remote_dir}/"

if [[ "${remote_build}" == "1" && "${deploy_api}" == "1" ]]; then
  echo "==> syncing generated web ui bundle for remote API build"
  rsync "${source_rsync_args[@]}" \
    "${repo_dir}/frontend/dist/" "${host}:${remote_dir}/frontend/dist/"
fi

# Gateway mode: Stratum engines run as blocknet-pool-stratum@{a,b} behind
# blocknet-pool-gateway, which owns the miners' connections.
gateway_mode=0
if [[ "$(ssh "${host}" "systemctl is-enabled ${gateway_service} 2>/dev/null || true")" == "enabled" ]]; then
  gateway_mode=1
  echo "==> Stratum gateway enabled on ${host}: engines are handed over, not restarted"
fi

echo "==> reading current remote binary hashes"
before_api_hash="__skipped__"
before_stratum_hash="__skipped__"
before_gateway_hash="__skipped__"
before_monitor_hash="__skipped__"
before_recovery_hash="__skipped__"
if [[ "${deploy_api}" == "1" ]]; then
  before_api_hash="$(remote_hash "${remote_api_bin}")"
fi
if [[ "${deploy_stratum}" == "1" ]]; then
  before_stratum_hash="$(remote_hash "${remote_stratum_bin}")"
  before_gateway_hash="$(remote_hash "${remote_gateway_bin}")"
fi
if [[ "${deploy_monitor}" == "1" ]]; then
  before_monitor_hash="$(remote_hash "${remote_monitor_bin}")"
fi
if [[ "${deploy_recovery}" == "1" ]]; then
  before_recovery_hash="$(remote_hash "${remote_recovery_bin}")"
fi

if [[ "${skip_build}" -eq 0 ]]; then
  if [[ "${remote_build}" == "1" ]]; then
    echo "==> building release binaries on ${host}"
    remote_build_release
  else
    echo "==> building release binaries locally"
    build_locally
    echo "==> uploading locally built binaries to ${host}"
    ssh "${host}" "set -euo pipefail; mkdir -p '${remote_dir}/target/release'"
    rsync_args=( "${binary_rsync_args[@]}" )
    if [[ "${deploy_api}" == "1" ]]; then
      rsync_args+=( "${local_api_bin}" )
    fi
    if [[ "${deploy_stratum}" == "1" ]]; then
      rsync_args+=( "${local_stratum_bin}" "${local_gateway_bin}" )
    fi
    if [[ "${deploy_monitor}" == "1" ]]; then
      rsync_args+=( "${local_monitor_bin}" )
    fi
    if [[ "${deploy_recovery}" == "1" ]]; then
      rsync_args+=( "${local_recovery_bin}" )
    fi
    rsync "${rsync_args[@]}" "${host}:${remote_dir}/target/release/"
  fi

  chmod_cmd="set -euo pipefail; "
  if [[ "${deploy_api}" == "1" ]]; then
    chmod_cmd+="chmod 755 '${remote_api_bin}'; "
  fi
  if [[ "${deploy_stratum}" == "1" ]]; then
    chmod_cmd+="chmod 755 '${remote_stratum_bin}' '${remote_gateway_bin}'; "
  fi
  if [[ "${deploy_monitor}" == "1" ]]; then
    chmod_cmd+="chmod 755 '${remote_monitor_bin}'; "
  fi
  if [[ "${deploy_recovery}" == "1" ]]; then
    chmod_cmd+="chmod 755 '${remote_recovery_bin}'; "
  fi
  ssh "${host}" "${chmod_cmd}"
fi

echo "==> removing group/world write access from ${remote_dir}"
# data/ holds the Stratum found-block outbox and must stay service-writable.
ssh "${host}" "set -euo pipefail; \
  find '${remote_dir}' -path '${remote_dir}/data' -prune -o ! -type l -perm /022 -exec chmod go-w {} +; \
  if find '${remote_dir}' -path '${remote_dir}/data' -prune -o ! -type l ! -user \"\$(id -un)\" -print -quit | grep -q .; then \
    echo 'warning: files under ${remote_dir} are not owned by the deploy user; run: sudo chown -R \$(id -un):blocknet ${remote_dir} (excluding data/)' >&2; \
  fi"

echo "==> reading updated remote binary hashes"
after_api_hash="$(remote_hash "${remote_api_bin}")"
after_stratum_hash="$(remote_hash "${remote_stratum_bin}")"
after_gateway_hash="$(remote_hash "${remote_gateway_bin}")"
after_monitor_hash="$(remote_hash "${remote_monitor_bin}")"
after_recovery_hash="$(remote_hash "${remote_recovery_bin}")"

echo "==> verifying deployed binary architecture"
verify_deploy_binaries

echo "==> writing deploy metadata"
write_remote_deploy_info

echo "==> installing managed systemd assets"
systemd_cmd="set -euo pipefail; "
if [[ "${deploy_api}" == "1" ]]; then
  systemd_cmd+="sudo install -m 0644 '${remote_dir}/deploy/systemd/blocknet-pool-api.service' '/etc/systemd/system/${api_service}'; "
fi
if [[ "${deploy_stratum}" == "1" ]]; then
  if [[ "${gateway_mode}" == "1" ]]; then
    systemd_cmd+="sudo install -m 0644 '${remote_dir}/deploy/systemd/blocknet-pool-stratum@.service' '/etc/systemd/system/blocknet-pool-stratum@.service'; "
    systemd_cmd+="sudo install -m 0644 '${remote_dir}/deploy/systemd/blocknet-pool-gateway.service' '/etc/systemd/system/${gateway_service}'; "
    systemd_cmd+="sudo install -d -m 0755 /etc/needrestart/conf.d; "
    systemd_cmd+="sudo install -m 0644 '${remote_dir}/deploy/needrestart/blocknet-pool.conf' /etc/needrestart/conf.d/blocknet-pool.conf; "
  else
    systemd_cmd+="sudo install -m 0644 '${remote_dir}/deploy/systemd/blocknet-pool-stratum.service' '/etc/systemd/system/${stratum_service}'; "
  fi
fi
if [[ "${deploy_monitor}" == "1" ]]; then
  systemd_cmd+="sudo install -m 0644 '${remote_dir}/deploy/systemd/blocknet-pool-monitor.service' '/etc/systemd/system/${monitor_service}'; "
fi
if [[ "${deploy_recovery}" == "1" ]]; then
  systemd_cmd+="sudo install -m 0644 '${remote_dir}/deploy/systemd/blocknet-pool-recoveryd.service' '/etc/systemd/system/${recovery_service}'; "
  systemd_cmd+="sudo install -m 0644 '${remote_dir}/deploy/systemd/blocknet-pool-recoveryd.socket' '/etc/systemd/system/${recovery_socket}'; "
  # The daemon deploy and explicit recovery provisioning own blocknetd@.
fi
if [[ "${deploy_api}" == "1" && "${deploy_monitor}" == "1" ]]; then
  # Retire the old pool hook. All three services reconnect through PoolStore.
  systemd_cmd+="sudo rm -f '${remote_postgres_dropin}'; "
fi
systemd_cmd+="sudo systemctl daemon-reload; "
if [[ "${deploy_monitor}" == "1" ]]; then
  systemd_cmd+="sudo systemctl enable '${monitor_service}'; "
fi
if [[ "${deploy_recovery}" == "1" ]]; then
  systemd_cmd+="sudo systemctl enable '${recovery_socket}'; "
fi
ssh "${host}" "${systemd_cmd}"

if [[ "${provision_recovery}" == "1" ]]; then
  echo "==> provisioning recovery topology on ${host}"
  BNTPOOL_HOST="${host}" BNTPOOL_REMOTE_DIR="${remote_dir}" \
    bash "${repo_dir}/scripts/provision_bntpool_recovery.sh"
fi

restart_api=0
restart_stratum=0
restart_monitor=0
restart_recovery=0
if [[ "${deploy_api}" == "1" && ("${force_restart}" == "1" || "${before_api_hash}" != "${after_api_hash}") ]]; then
  restart_api=1
fi
if [[ "${deploy_stratum}" == "1" && ("${force_restart}" == "1" || "${before_stratum_hash}" != "${after_stratum_hash}") ]]; then
  restart_stratum=1
fi
if [[ "${deploy_monitor}" == "1" && ("${force_restart}" == "1" || "${before_monitor_hash}" != "${after_monitor_hash}") ]]; then
  restart_monitor=1
fi
if [[ "${deploy_recovery}" == "1" && ("${force_restart}" == "1" || "${before_recovery_hash}" != "${after_recovery_hash}" || "${provision_recovery}" == "1") ]]; then
  restart_recovery=1
fi
if [[ "${no_restart}" == "1" ]]; then
  echo "==> --no-restart: services keep running their current binaries"
  restart_api=0
  restart_stratum=0
  restart_monitor=0
  restart_recovery=0
  restart_gateway=0
fi

if [[ "${restart_api}" == "1" ]]; then
  echo "==> restarting ${api_service}"
  ssh "${host}" "set -euo pipefail; sudo systemctl restart '${api_service}'"
  wait_remote_service_active "${api_service}"
else
  echo "==> ${api_service} unchanged; leaving it running"
  wait_remote_service_active "${api_service}"
fi

if [[ "${gateway_mode}" == "1" ]]; then
  # --restart-gateway always restarts: an earlier deploy may already have
  # replaced the binary on disk while the gateway kept running the old one.
  if [[ "${deploy_stratum}" == "1" && "${restart_gateway}" == "1" ]]; then
    echo "==> restarting ${gateway_service} (disconnects every miner once)"
    ssh "${host}" "set -euo pipefail; sudo systemctl restart '${gateway_service}'"
    wait_remote_service_active "${gateway_service}"
  elif [[ "${deploy_stratum}" == "1" && "${before_gateway_hash}" != "${after_gateway_hash}" ]]; then
    echo "==> note: the gateway binary changed; it keeps running the previous build until a deploy with --restart-gateway"
  fi
  if [[ "${restart_stratum}" == "1" ]]; then
    stratum_service="$(handover_stratum_engine)"
  else
    stratum_service="$(active_stratum_engine)"
    echo "==> ${stratum_service} unchanged; leaving it running"
  fi
  wait_remote_service_active "${stratum_service}"
elif [[ "${restart_stratum}" == "1" ]]; then
  echo "==> restarting ${stratum_service}"
  ssh "${host}" "set -euo pipefail; sudo systemctl restart '${stratum_service}'"
  wait_remote_service_active "${stratum_service}"
else
  echo "==> ${stratum_service} unchanged; leaving it running"
  wait_remote_service_active "${stratum_service}"
fi

if [[ "${restart_monitor}" == "1" ]]; then
  echo "==> restarting ${monitor_service}"
  ssh "${host}" "set -euo pipefail; sudo systemctl restart '${monitor_service}'"
  wait_remote_service_active "${monitor_service}"
else
  echo "==> ${monitor_service} unchanged; leaving it running"
  wait_remote_service_active "${monitor_service}"
fi

if [[ "${restart_recovery}" == "1" ]]; then
  echo "==> restarting ${recovery_service}"
  ssh "${host}" "set -euo pipefail; sudo systemctl restart '${recovery_service}' || sudo systemctl start '${recovery_service}'"
  wait_remote_service_active "${recovery_service}"
else
  echo "==> ${recovery_service} unchanged; leaving it running"
  ssh "${host}" "set -euo pipefail; sudo systemctl is-active '${recovery_service}' >/dev/null 2>&1 || sudo systemctl is-active '${recovery_socket}'"
fi

echo "==> recent API service logs"
if [[ "${deploy_api}" == "0" ]]; then
  ssh "${host}" "set -euo pipefail; sudo systemctl is-active '${api_service}'"
else
  ssh "${host}" "set -euo pipefail; sudo journalctl -u '${api_service}' --no-pager -n 30 | ${filter_logs}"
fi

echo "==> recent Stratum service logs"
if [[ "${deploy_stratum}" == "0" ]]; then
  ssh "${host}" "set -euo pipefail; sudo systemctl is-active '${stratum_service}'"
else
  ssh "${host}" "set -euo pipefail; sudo journalctl -u '${stratum_service}' --no-pager -n 30 | ${filter_logs}"
fi

echo "==> recent Monitor service logs"
if [[ "${deploy_monitor}" == "0" ]]; then
  ssh "${host}" "set -euo pipefail; sudo systemctl is-active '${monitor_service}'"
else
  ssh "${host}" "set -euo pipefail; sudo journalctl -u '${monitor_service}' --no-pager -n 30 | ${filter_logs}"
fi

echo "==> recent Recovery service logs"
if [[ "${deploy_recovery}" == "0" ]]; then
  ssh "${host}" "set -euo pipefail; sudo systemctl is-active '${recovery_service}' >/dev/null 2>&1 || sudo systemctl is-active '${recovery_socket}'"
else
  ssh "${host}" "set -euo pipefail; sudo journalctl -u '${recovery_service}' --no-pager -n 30 | ${filter_logs} || true"
fi

if [[ "${skip_verify}" != "1" ]]; then
  echo "==> running post-deploy smoke verification"
  BNTPOOL_HOST="${host}" \
    BNTPOOL_REMOTE_DIR="${remote_dir}" \
    BNTPOOL_API_SERVICE="${api_service}" \
    BNTPOOL_STRATUM_SERVICE="${stratum_service}" \
    BNTPOOL_MONITOR_SERVICE="${monitor_service}" \
    BNTPOOL_RECOVERY_SERVICE="${recovery_service}" \
    BNTPOOL_RECOVERY_SOCKET="${recovery_socket}" \
    BNTPOOL_VERIFY_SINCE="${deploy_started_at}" \
    bash "${repo_dir}/scripts/verify_bntpool_deploy.sh"
fi

if [[ "${deploy_cloudflare}" == "1" ]]; then
  echo "==> deploying Cloudflare monitor worker"
  BNTPOOL_HOST="${host}" \
    bash "${repo_dir}/scripts/deploy_cloudflare_monitor_worker.sh"
fi
