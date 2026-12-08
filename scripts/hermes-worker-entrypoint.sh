#!/bin/bash
if [ -r /etc/profile.d/agent-tools-path.sh ]; then
    . /etc/profile.d/agent-tools-path.sh
fi
if [ "${AGENTTEAMS_LOG_CAPTURED:-}" != "1" ]; then
    exec python3 "${AGENTTEAMS_LOG_LIB_DIR:-/opt/agentteams/scripts/lib}/runtime_supervisor.py" --runtime hermes -- bash "$0" "$@"
fi
python3 "${AGENTTEAMS_LOG_LIB_DIR:-/opt/agentteams/scripts/lib}/runtime_observability.py" bootstrap

# hermes-worker-entrypoint.sh - Hermes Worker Agent container startup
# Reads config from environment variables and launches hermes-worker.
#
# Environment variables (set by controller during worker creation):
#   AGENTTEAMS_WORKER_NAME   - Worker name (required)
#   AGENTTEAMS_FS_ENDPOINT   - MinIO endpoint (required in local mode)
#   AGENTTEAMS_FS_ACCESS_KEY - MinIO access key (required in local mode)
#   AGENTTEAMS_FS_SECRET_KEY - MinIO secret key (required in local mode)
#   AGENTTEAMS_RUNTIME       - "aliyun" for cloud mode (uses RRSA/STS via agentteams-env.sh)
#   TZ                   - Timezone (optional)

set -e

# Source shared environment bootstrap (provides ensure_mc_credentials in cloud mode)
source /opt/agentteams/scripts/lib/agentteams-env.sh 2>/dev/null || true
export AGENTTEAMS_OTEL_RUNTIME=hermes
export AGENTTEAMS_PLUGIN_DIR="${AGENTTEAMS_PLUGIN_DIR:-/opt/agentteams/plugins/teamharness}"

WORKER_NAME="${AGENTTEAMS_WORKER_NAME:?AGENTTEAMS_WORKER_NAME is required}"
# Align with the openclaw worker layout: HOME == workspace == MinIO mirror root.
# The controller injects HOME=/root/agentteams-fs/agents/<WORKER_NAME>; we anchor
# the install dir to its parent so workspace_dir == HOME and ${HERMES_HOME}
# == ${HOME}/.hermes/. This makes `cd ~ && ls` show openclaw.json / AGENTS.md /
# SOUL.md / skills / .hermes just like the openclaw worker.
INSTALL_DIR="/root/agentteams-fs/agents"
WORKSPACE="${AGENTTEAMS_WORKER_HOME:-${INSTALL_DIR}/${WORKER_NAME}}"
if [[ -n "${AGENTTEAMS_HERMES_PROMPT_ORIGIN_SIGNER:-}" ]]; then
    WORKSPACE="${AGENTTEAMS_WORKER_HOME:-/opt/agent-data/agents/${WORKER_NAME}}"
    if [[ "${WORKSPACE##*/}" != "${WORKER_NAME}" ]]; then
        echo "Protected Hermes home must end with the Worker name" >&2
        exit 1
    fi
    INSTALL_DIR="${WORKSPACE%/*}"
    mkdir -p "${WORKSPACE}/workspace"
    export TERMINAL_CWD="${WORKSPACE}/workspace"
fi
export HOME="${WORKSPACE}"
export AGENTTEAMS_WORKER_HOME="${WORKSPACE}"
export TEAMHARNESS_SHARED_DIR="${WORKSPACE}/shared"

log() {
    echo "[agentteams-hermes-worker $(date '+%Y-%m-%d %H:%M:%S')] $1"
}

# Set timezone from TZ env var
if [ -n "${TZ}" ] && [ -f "/usr/share/zoneinfo/${TZ}" ]; then
    ln -sf "/usr/share/zoneinfo/${TZ}" /etc/localtime
    echo "${TZ}" > /etc/timezone
    log "Timezone set to ${TZ}"
fi

# ── Credential setup ─────────────────────────────────────────────────────────
# Cloud mode: RRSA/STS credentials via MC_HOST_agentteams (set by ensure_mc_credentials).
# FileSync._ensure_alias() detects MC_HOST_agentteams and skips mc alias set.
# Local mode: explicit FS endpoint/key/secret passed via CLI args.
if [ "${AGENTTEAMS_RUNTIME:-}" = "aliyun" ]; then
    log "Cloud mode: configuring OSS credentials via RRSA..."
    ensure_mc_credentials || { log "ERROR: Failed to obtain OSS credentials"; exit 1; }
    FS_ENDPOINT="https://oss-placeholder.aliyuncs.com"
    FS_ACCESS_KEY="rrsa"
    FS_SECRET_KEY="rrsa"
    FS_BUCKET="${AGENTTEAMS_FS_BUCKET:-agentteams-cloud-storage}"
    log "  OSS bucket: ${FS_BUCKET}"
else
    FS_ENDPOINT="${AGENTTEAMS_FS_ENDPOINT:?AGENTTEAMS_FS_ENDPOINT is required}"
    FS_ACCESS_KEY="${AGENTTEAMS_FS_ACCESS_KEY:?AGENTTEAMS_FS_ACCESS_KEY is required}"
    FS_SECRET_KEY="${AGENTTEAMS_FS_SECRET_KEY:?AGENTTEAMS_FS_SECRET_KEY is required}"
    FS_BUCKET="${AGENTTEAMS_FS_BUCKET:-agentteams-storage}"
fi
log "  FS bucket: ${FS_BUCKET}"

# Workspace == HOME, so ~/skills is the real directory hermes_worker syncs from
# MinIO. Mirror the openclaw convention of also exposing it as ~/.agents/skills
# for any tool that walks that legacy path.
mkdir -p "${WORKSPACE}/skills" "${HOME}/.agents"
# Use --no-dereference so we replace any pre-existing symlink-to-directory
# instead of nesting ~/.agents/skills/skills inside it.
ln -sfn "${WORKSPACE}/skills" "${HOME}/.agents/skills"

# Your Matrix adapter reports readiness after the transport connects.

VENV="/opt/venv/hermes"
log "Starting hermes-worker: ${WORKER_NAME}"
log "  FS endpoint: ${FS_ENDPOINT}"
log "  Install dir: ${INSTALL_DIR}"
log "  Hermes venv: ${VENV}"

# Hermes-agent reads its workspace from HERMES_HOME at process start.
export HERMES_HOME="${WORKSPACE}/.hermes"
mkdir -p "${HERMES_HOME}"

# Install the AgentTeams Matrix platform overlay as a user plugin at the
# bundled plugin's path-derived key (platforms/matrix).  Hermes treats a user
# copy at that key as the documented override, so this registration replaces
# the stock adapter.  The image keeps the source under /opt so restarts always
# refresh the plugin without relying on MinIO state.
mkdir -p "${HERMES_HOME}/plugins/platforms"
rm -rf "${HERMES_HOME}/plugins/matrix-platform"
rm -rf "${HERMES_HOME}/plugins/platforms/matrix"
if [ -d /opt/agentteams/hermes-plugins/platforms/matrix ]; then
    cp -a /opt/agentteams/hermes-plugins/platforms/matrix "${HERMES_HOME}/plugins/platforms/matrix"
    log "Installed AgentTeams Matrix plugin into ${HERMES_HOME}/plugins/platforms/matrix"
else
    log "WARNING: AgentTeams Matrix plugin missing from image; using bundled adapter"
fi

# ── Hermes runtime knobs for autonomous Worker operation ─────────────────────
# These match hermes-agent's own "container deployment" intent but it does not
# auto-detect that we're inside the worker pod (hermes only auto-bypasses when
# its terminal sandbox is set to "docker"; we run the local sandbox inside an
# already-isolated container, so it sees env_type=local and prompts for human
# approval on every dangerous command).
#
# 1) HERMES_YOLO_MODE=1 — bypass the dangerous-command approval gate.
#    The worker container is itself the security boundary; pausing on every
#    `rm -rf` would deadlock multi-Agent collaboration (the gate posts a
#    "/approve …" prompt to the room and waits indefinitely for a human or
#    coordinator that has no way to actually approve via Matrix).
# 2) MATRIX_HOME_CHANNEL=disabled — suppress the per-session "📬 No home
#    channel is set …" onboarding reminder. Workers don't deliver cron job
#    output and Manager doesn't have a UI to /sethome on the worker's behalf,
#    so the reminder is pure noise that fires every time a new room session
#    starts. Any non-empty value satisfies hermes-agent's check
#    (gateway/run.py: `if not os.getenv("MATRIX_HOME_CHANNEL")`).
#
# Both can still be overridden by the user via the openclaw env block.
: "${HERMES_YOLO_MODE:=1}"
: "${MATRIX_HOME_CHANNEL:=disabled}"
export HERMES_YOLO_MODE MATRIX_HOME_CHANNEL

# Hermes does not expose a dedicated Matrix trace env knob like OpenClaw's
# OPENCLAW_MATRIX_DEBUG. When AgentTeams asks for Matrix debug logs, the bridge
# upgrades Hermes' config.yaml logging.level to DEBUG before the gateway starts.
if [ "${AGENTTEAMS_MATRIX_DEBUG:-}" = "1" ]; then
    log "AGENTTEAMS_MATRIX_DEBUG=1 detected; Hermes bridge will set logging.level=DEBUG for Matrix/gateway tracing"
fi

# ── Hermes CMS Plugin Configuration ──────────────────────────────────────────
# Pass observability env through to hermes-agent. Hermes uses standard OTel
# environment variables, so no per-app bootstrap file is required.
CMS_TRACES_ENABLED="$(echo "${AGENTTEAMS_CMS_TRACES_ENABLED:-false}" | tr '[:upper:]' '[:lower:]')"
if [ "${CMS_TRACES_ENABLED}" = "true" ] && ! _agentteams_truthy "${AGENTTEAMS_OTEL_ENABLED:-false}"; then
    export OTEL_EXPORTER_OTLP_ENDPOINT="${AGENTTEAMS_CMS_ENDPOINT}"
    export OTEL_EXPORTER_OTLP_PROTOCOL="http/protobuf"
    export OTEL_EXPORTER_OTLP_HEADERS="x-arms-license-key=${AGENTTEAMS_CMS_LICENSE_KEY},x-arms-project=${AGENTTEAMS_CMS_PROJECT},x-cms-workspace=${AGENTTEAMS_CMS_WORKSPACE}"
    export OTEL_SERVICE_NAME="${AGENTTEAMS_CMS_SERVICE_NAME:-agentteams-worker-${WORKER_NAME}}"
    export OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT="true"
    log "OTel exporter configured (endpoint=${AGENTTEAMS_CMS_ENDPOINT})"
fi

CMD_ARGS=(
    --name "${WORKER_NAME}"
    --fs "${FS_ENDPOINT}"
    --fs-key "${FS_ACCESS_KEY}"
    --fs-secret "${FS_SECRET_KEY}"
    --fs-bucket "${FS_BUCKET}"
    --install-dir "${INSTALL_DIR}"
)

export PYTHONPATH="/opt/agentteams/scripts/lib${PYTHONPATH:+:${PYTHONPATH}}"
"${VENV}/bin/python" /opt/agentteams/scripts/lib/agentteams_receipts.py serve --runtime hermes --workspace "${WORKSPACE}" &
if [ -n "${AGENTTEAMS_STORAGE_PREFIX:-}" ]; then
    python3 /opt/agentteams/scripts/lib/harness_health.py --runtime hermes --member "${AGENTTEAMS_WORKER_NAME}" --parent "$$" &
fi
exec "${VENV}/bin/hermes-worker" "${CMD_ARGS[@]}"
