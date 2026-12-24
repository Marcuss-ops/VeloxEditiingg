#!/usr/bin/env bash
# scripts/operator/deploy-production.sh
# ─────────────────────────────────────────────────────────────────────────────
# Canonical production entrypoint (no Ansible — the legacy rollout was
# retired):
#
#   Master AppRole → OpenBao → short-lived token → KV v2 → runtime env
#   (deploy/openbao/scripts/resolve-master-env.sh) → local validator →
#   SSH convergence on the master host, or `--local` convergence when this
#   command is already running on the Master itself.
#
# The default is --check: it resolves the env locally, runs the canonical
# validator (deploy/validate-master-env.sh) and probes SSH — read-only,
# nothing is mutated. Mutating the master requires the explicit --apply flag.
#
# Safety: --apply refuses (fail-closed) if the CURRENT /etc/velox-server.env
# has keys the resolver would silently drop (es. VELOX_ALLOWED_WORKER_IPS,
# chiavi legacy) — the operator must either extend the resolver manifest or
# set VELOX_ALLOW_DROP_EXTRA_KEYS=1 to force. This prevents wiping
# operator-only settings on convergence.
#
# No secret is persisted on the operator machine: the rendered env lives in
# a transient mktemp file (0600) removed on exit. No GitHub/Ansible Vault is
# ever read or written.

set -Eeuo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
RESOLVER="$ROOT/deploy/openbao/scripts/resolve-master-env.sh"
VALIDATOR="$ROOT/deploy/validate-master-env.sh"
VALIDATOR_LIB="$ROOT/deploy/scripts/lib-validations.sh"

OPENBAO_ADDR="${OPENBAO_ADDR:-https://127.0.0.1:18200}"
OPENBAO_CA_FILE="${OPENBAO_CA_FILE:-$ROOT/.velox/openbao/tls/server.crt}"
OPENBAO_ROLE_ID_FILE="${OPENBAO_ROLE_ID_FILE:-$ROOT/.velox/openbao/approle/master/role-id}"
OPENBAO_SECRET_ID_FILE="${OPENBAO_SECRET_ID_FILE:-$ROOT/.velox/openbao/approle/master/secret-id}"
SSH_KEY="${VELOX_MASTER_SSH_KEY:-$HOME/.ssh/id_ed25519}"
SSH_USER="${VELOX_MASTER_SSH_USER:-pierone}"
MODE="check"
LOCAL_MODE=0

fail() { printf '[deploy-production] FATAL: %s\n' "$*" >&2; exit 1; }
log()  { printf '[deploy-production] %s\n' "$*"; }

usage() {
    sed -n '2,17p' "${BASH_SOURCE[0]}" | sed 's/^# \{0,1\}//'
    exit "${1:-0}"
}

while [[ $# -gt 0 ]]; do
    case "$1" in
        --check) MODE=check; shift ;;
        --apply) MODE=apply; shift ;;
        --local) LOCAL_MODE=1; shift ;;
        -h|--help) usage 0 ;;
        *) fail "unknown option: $1" ;;
    esac
done

[[ -x "$RESOLVER" ]]   || fail "resolver non trovato: $RESOLVER"
[[ -r "$VALIDATOR" ]]  || fail "validator non trovato: $VALIDATOR"
[[ -r "$VALIDATOR_LIB" ]] || fail "validator lib mancante: $VALIDATOR_LIB"
[[ -s "$OPENBAO_CA_FILE" ]] || fail "OpenBao CA mancante: $OPENBAO_CA_FILE"
[[ -s "$OPENBAO_ROLE_ID_FILE" ]] || fail "Master AppRole role-id mancante"
[[ -s "$OPENBAO_SECRET_ID_FILE" ]] || fail "Master AppRole secret-id mancante"
if [[ "$LOCAL_MODE" != 1 ]]; then
    [[ -r "$SSH_KEY" ]] || fail "chiave SSH master mancante: $SSH_KEY"
fi

: "${VELOX_MASTER_HOST:?impostare VELOX_MASTER_HOST}"
: "${VELOX_SERVER_IMAGE:?impostare VELOX_SERVER_IMAGE con digest sha256}"
: "${VELOX_VERSION:?impostare VELOX_VERSION}"
: "${VELOX_MASTER_PUBLIC_URL:?impostare VELOX_MASTER_PUBLIC_URL}"
: "${VELOX_GRPC_CONTROL_ENDPOINT:?impostare VELOX_GRPC_CONTROL_ENDPOINT}"
: "${VELOX_ALLOWED_WORKERS:?impostare VELOX_ALLOWED_WORKERS CSV}"
: "${VELOX_SOCIAL_API_URL:?impostare VELOX_SOCIAL_API_URL}"
: "${VELOX_SOCIAL_CALLBACK_BASE_URL:?impostare VELOX_SOCIAL_CALLBACK_BASE_URL}"
# These values are deliberately required at the production boundary.  The
# resolver has safe installation defaults for standalone installs, but using
# those defaults here can boot a perfectly valid server against the wrong
# SQLite database or without the Drive capability after a deploy.
: "${VELOX_RUNTIME_DIR:?impostare VELOX_RUNTIME_DIR (production path)}"
: "${VELOX_DATA_DIR:?impostare VELOX_DATA_DIR (production path)}"
: "${VELOX_DB_PATH:?impostare VELOX_DB_PATH (production path)}"
: "${VELOX_VIDEOS_DIR:?impostare VELOX_VIDEOS_DIR (production path)}"
: "${VELOX_SECRETS_DIR:?impostare VELOX_SECRETS_DIR (production path)}"
: "${VELOX_DRIVE_CLIENT_ID:?impostare VELOX_DRIVE_CLIENT_ID}"
: "${VELOX_DRIVE_CLIENT_SECRET:?impostare VELOX_DRIVE_CLIENT_SECRET}"
: "${VELOX_SMOKE_DRIVE_FOLDER_ID:?impostare VELOX_SMOKE_DRIVE_FOLDER_ID}"
: "${VELOX_SMOKE_ASSET_ID:?impostare VELOX_SMOKE_ASSET_ID}"
[[ "$VELOX_SERVER_IMAGE" == *'@sha256:'* ]] || fail "VELOX_SERVER_IMAGE deve essere un riferimento pinned @sha256"

# The Master runtime env is a complete materialization. Preserve the active
# blob-promotion mode on local deployments unless the operator explicitly
# overrides it; otherwise a routine release would silently reset enforce to
# the resolver's safe shadow default. Remote deployments must pass the mode
# explicitly in their deployment environment.
if [[ "$LOCAL_MODE" == 1 && -z "${VELOX_PROMOTE_MODE:-}" ]]; then
    VELOX_PROMOTE_MODE="$(sudo sed -n 's/^VELOX_PROMOTE_MODE=//p' /etc/velox-server.env | tail -n 1)" \
        || fail "impossibile leggere VELOX_PROMOTE_MODE dal Master"
fi
VELOX_PROMOTE_MODE="${VELOX_PROMOTE_MODE:-shadow}"
case "$VELOX_PROMOTE_MODE" in
    off|shadow|enforce) ;;
    *) fail "VELOX_PROMOTE_MODE deve essere off, shadow o enforce" ;;
esac
log "blob promotion mode=$VELOX_PROMOTE_MODE"

# Direct assembly is also an operator-controlled rollout gate. Preserve its
# active local value across a routine image deployment, just as above for blob
# promotion; otherwise the complete env materialization would silently drop
# the enforce setting.
if [[ "$LOCAL_MODE" == 1 && -z "${VELOX_CHUNKED_DIRECT_ASSEMBLY:-}" ]]; then
    VELOX_CHUNKED_DIRECT_ASSEMBLY="$(sudo sed -n 's/^VELOX_CHUNKED_DIRECT_ASSEMBLY=//p' /etc/velox-server.env | tail -n 1)" \
        || fail "impossibile leggere VELOX_CHUNKED_DIRECT_ASSEMBLY dal Master"
fi
VELOX_CHUNKED_DIRECT_ASSEMBLY="${VELOX_CHUNKED_DIRECT_ASSEMBLY:-enforce}"
case "$VELOX_CHUNKED_DIRECT_ASSEMBLY" in
    off|shadow|enforce) ;;
    *) fail "VELOX_CHUNKED_DIRECT_ASSEMBLY deve essere off, shadow o enforce" ;;
esac
log "chunked direct assembly mode=$VELOX_CHUNKED_DIRECT_ASSEMBLY"

# Input opzionali del resolver (TLS gate) — pass-through, mai obbligatori qui:
# il resolver applica lo stesso contratto di validate-master-env.sh.
export VELOX_ALLOWED_WORKER_IPS="${VELOX_ALLOWED_WORKER_IPS:-}"
export VELOX_SMOKE_ASSET_ID="${VELOX_SMOKE_ASSET_ID:-}"
export VELOX_GRPC_TLS_CERT_FILE="${VELOX_GRPC_TLS_CERT_FILE:-}"
export VELOX_GRPC_TLS_KEY_FILE="${VELOX_GRPC_TLS_KEY_FILE:-}"
export VELOX_GRPC_TLS_CA_FILE="${VELOX_GRPC_TLS_CA_FILE:-}"
export VELOX_GRPC_ALLOW_INSECURE_DEV="${VELOX_GRPC_ALLOW_INSECURE_DEV:-}"

ENV_TMP="$(mktemp)"
trap 'rm -f "$ENV_TMP" "$ENV_TMP.old-keys" "$ENV_TMP.new-keys" "$ENV_TMP.extra-keys"' EXIT
chmod 600 "$ENV_TMP"

log "resolve OpenBao → master env (mode=$MODE)"
OPENBAO_ADDR="$OPENBAO_ADDR" \
OPENBAO_CA_FILE="$OPENBAO_CA_FILE" \
OPENBAO_ROLE_ID_FILE="$OPENBAO_ROLE_ID_FILE" \
OPENBAO_SECRET_ID_FILE="$OPENBAO_SECRET_ID_FILE" \
OPENBAO_ENV_FILE="$ENV_TMP" \
VELOX_MASTER_PUBLIC_URL="$VELOX_MASTER_PUBLIC_URL" \
VELOX_GRPC_CONTROL_ENDPOINT="$VELOX_GRPC_CONTROL_ENDPOINT" \
VELOX_VERSION="$VELOX_VERSION" \
VELOX_SERVER_IMAGE="$VELOX_SERVER_IMAGE" \
VELOX_ALLOWED_WORKERS="$VELOX_ALLOWED_WORKERS" \
VELOX_ALLOWED_WORKER_IPS="$VELOX_ALLOWED_WORKER_IPS" \
VELOX_SMOKE_ASSET_ID="$VELOX_SMOKE_ASSET_ID" \
VELOX_SOCIAL_API_URL="$VELOX_SOCIAL_API_URL" \
VELOX_SOCIAL_CALLBACK_BASE_URL="$VELOX_SOCIAL_CALLBACK_BASE_URL" \
VELOX_PROMOTE_MODE="$VELOX_PROMOTE_MODE" \
VELOX_CHUNKED_DIRECT_ASSEMBLY="$VELOX_CHUNKED_DIRECT_ASSEMBLY" \
    bash "$RESOLVER" --require-all

log "validate env (locale, blocking)"
# Il validatore è tracciato non-eseguibile (0644): lo si invoca via `bash`,
# come fa deploy/install-server.sh. Sul master (dopo l'install con mode 0755)
# viene eseguito direttamente.
bash "$VALIDATOR" "$ENV_TMP"

SSH_ARGS=(-i "$SSH_KEY" -o BatchMode=yes -o ConnectTimeout=10)
TARGET="$SSH_USER@$VELOX_MASTER_HOST"

if [[ "$LOCAL_MODE" == 1 ]]; then
    HOST_ADDRS="$(ip -o -4 addr show scope global 2>/dev/null | awk '{split($4, a, "/"); print a[1]}')"
    HOST_ADDRS+=$'\n'"$(getent ahostsv4 "$VELOX_MASTER_HOST" 2>/dev/null | awk '{print $1}' | sort -u || true)"
    if ! grep -Fxq "$VELOX_MASTER_HOST" <<<"$HOST_ADDRS"; then
        fail "--local refused: VELOX_MASTER_HOST does not resolve to an address on this machine"
    fi

    if [[ "$MODE" == check ]]; then
        log "local check: VELOX_MASTER_HOST resolves to this machine; no SSH and no mutation"
        log "deploy production dry-run completed (mode=check, target=local)"
        exit 0
    fi

    sudo test -r /etc/velox-server.env || fail "--local apply requires readable /etc/velox-server.env (via sudo)"
    sudo grep -oE '^[A-Za-z_][A-Za-z0-9_]*=' /etc/velox-server.env | tr -d '=' | sort -u >"$ENV_TMP.old-keys"
    grep -oE '^[A-Za-z_][A-Za-z0-9_]*=' "$ENV_TMP" | tr -d '=' | sort -u >"$ENV_TMP.new-keys"
    comm -23 "$ENV_TMP.old-keys" "$ENV_TMP.new-keys" >"$ENV_TMP.extra-keys"
    if [[ -s "$ENV_TMP.extra-keys" ]]; then
        log "keys present only in current env (resolver would remove):"
        cat "$ENV_TMP.extra-keys"
        [[ "${VELOX_ALLOW_DROP_EXTRA_KEYS:-0}" == 1 ]] || fail "--local apply stopped before removing them; extend the resolver or set VELOX_ALLOW_DROP_EXTRA_KEYS=1"
    fi

    log "local apply: installing resolved env and restarting velox-server"
    sudo install -o root -g velox -m 0640 "$ENV_TMP" /etc/velox-server.env
    sudo mkdir -p /opt/velox/current/deploy/scripts
    sudo install -o root -m 0755 "$VALIDATOR" /opt/velox/current/deploy/validate-master-env.sh
    sudo install -o root -m 0755 "$VALIDATOR_LIB" /opt/velox/current/deploy/scripts/lib-validations.sh
    sudo /opt/velox/current/deploy/validate-master-env.sh /etc/velox-server.env
    sudo systemctl restart velox-server

    READY=0
    for _ in $(seq 1 30); do
        if systemctl is-active --quiet velox-server && curl -fsS --max-time 2 "http://127.0.0.1:${VELOX_MASTER_PORT:-8000}/health" >/dev/null; then
            READY=1
            break
        fi
        sleep 2
    done
    [[ "$READY" == 1 ]] || fail "local velox-server did not become healthy after restart"
    EXPECTED_COMMIT="${VELOX_EXPECTED_COMMIT:-$(git -C "$ROOT" rev-parse HEAD 2>/dev/null || true)}"
    bash "$ROOT/scripts/operator/verify-master-deploy.sh" "http://127.0.0.1:${VELOX_MASTER_PORT:-8000}" "$VELOX_VERSION" "$EXPECTED_COMMIT" \
        || fail "post-restart deploy verification failed"
    log "deploy production completed (mode=apply, target=local)"
    exit 0
fi

if [[ "$MODE" == check ]]; then
    log "check: env risolto e validato localmente; nessuna mutazione remota"
    if ssh "${SSH_ARGS[@]}" "$TARGET" 'true' >/dev/null 2>&1; then
        log "check: SSH verso $TARGET OK (probe read-only)"
    else
        fail "check: SSH verso $TARGET non raggiungibile"
    fi
    log "deploy production dry-run completato (mode=check)"
    exit 0
fi

log "apply: convergenza SSH verso $TARGET"
REMOTE_DIR="$(ssh "${SSH_ARGS[@]}" "$TARGET" 'mktemp -d /tmp/velox-deploy.XXXXXX')"
[[ -n "$REMOTE_DIR" ]] || fail "impossibile creare dir temporanea sul master"
trap 'ssh "${SSH_ARGS[@]}" "$TARGET" "rm -rf \"$REMOTE_DIR\"" >/dev/null 2>&1 || true; rm -f "$ENV_TMP"' EXIT

VERIFY_SCRIPT="$ROOT/scripts/operator/verify-master-deploy.sh"
[[ -r "$VERIFY_SCRIPT" ]] || fail "verify script mancante: $VERIFY_SCRIPT"
scp -q -i "$SSH_KEY" "$ENV_TMP" "$TARGET:$REMOTE_DIR/env"
scp -q -i "$SSH_KEY" "$VALIDATOR" "$VALIDATOR_LIB" "$VERIFY_SCRIPT" "$TARGET:$REMOTE_DIR/"

ALLOW_DROP="${VELOX_ALLOW_DROP_EXTRA_KEYS:-0}"
ssh "${SSH_ARGS[@]}" "$TARGET" "set -e
ALLOW_DROP='$ALLOW_DROP'
# Fail-closed: mai rimuovere silenziosamente chiavi che il resolver non
# materializza (es. VELOX_ALLOWED_WORKER_IPS, chiavi legacy).
if [[ -r /etc/velox-server.env ]]; then
  grep -oE '^[A-Za-z_][A-Za-z0-9_]*=' /etc/velox-server.env | tr -d '=' | sort -u > '$REMOTE_DIR/old-keys'
  grep -oE '^[A-Za-z_][A-Za-z0-9_]*=' '$REMOTE_DIR/env' | tr -d '=' | sort -u > '$REMOTE_DIR/new-keys'
  comm -23 '$REMOTE_DIR/old-keys' '$REMOTE_DIR/new-keys' > '$REMOTE_DIR/extra-keys'
  if [[ -s '$REMOTE_DIR/extra-keys' ]]; then
    echo '[deploy-production][remote] chiavi presenti SOLO nel vecchio env (il resolver le rimuoverebbe):'
    cat '$REMOTE_DIR/extra-keys'
    if [[ \"\$ALLOW_DROP\" != \"1\" ]]; then
      echo '[deploy-production][remote] FATAL: --apply interrotto prima di rimuoverle — estendi il manifest del resolver oppure setta VELOX_ALLOW_DROP_EXTRA_KEYS=1 per forzare' >&2
      exit 1
    fi
  fi
fi
sudo install -o root -g velox -m 0640 '$REMOTE_DIR/env' /etc/velox-server.env
sudo mkdir -p /opt/velox/current/deploy/scripts
sudo install -o root -m 0755 '$REMOTE_DIR/validate-master-env.sh' /opt/velox/current/deploy/validate-master-env.sh
sudo install -o root -m 0755 '$REMOTE_DIR/lib-validations.sh' /opt/velox/current/deploy/scripts/lib-validations.sh
sudo /opt/velox/current/deploy/validate-master-env.sh /etc/velox-server.env
sudo systemctl restart velox-server
OK=0
for _ in \$(seq 1 30); do
  if systemctl is-active --quiet velox-server; then OK=1; break; fi
  sleep 2
done
[[ \"\$OK\" == \"1\" ]] || { echo '[deploy-production][remote] FATAL: velox-server non attivo dopo il restart' >&2; exit 1; }
MASTER_PORT_RUNTIME=\$(sed -n 's/^VELOX_MASTER_PORT=//p' /etc/velox-server.env | tail -n 1)
bash '$REMOTE_DIR/verify-master-deploy.sh' \"http://127.0.0.1:\${MASTER_PORT_RUNTIME:-8000}\" '$VELOX_VERSION' '${VELOX_EXPECTED_COMMIT:-}'
rm -rf '$REMOTE_DIR'
echo '[deploy-production][remote] velox-server attivo e validato'"

log "deploy production completato (mode=apply)"
