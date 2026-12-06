#!/usr/bin/env bash
# Sourced payload and dry-run helpers for publishing_flow_smoke.sh.

build_targets_payload() {
TARGETS_URL="${MASTER_URL}/api/v1/social/channels?workspace_id=${PUBLISHING_WORKSPACE_ID}&platform=${PLATFORM}"
if [[ -n "${PLATFORM_ACCOUNT_ID:-}" ]]; then
  TARGETS_URL+="&platform_account_id=${PLATFORM_ACCOUNT_ID}"
fi
}

build_jobs_payload() {
JOBS_PAYLOAD=$(jq -nc \
  --arg idem "${IDEM_KEY}" \
  --arg ts "publishing_flow_smoke epoch=${EPOCH}" \
  --argjson ws "${PUBLISHING_WORKSPACE_ID}" \
  --arg platform "${PLATFORM}" \
  --arg channel "${CHANNEL_NAME}" \
  --arg contract "velox.instaedit.publish.v1" \
  --arg title "Velox Publishing Smoke (epoch=${EPOCH})" \
  --arg desc "Automated smoke script for cross-repo publishing flow." \
  '{
    idempotency_key: $idem,
    video_name: $ts,
    script_text: "Smoke script for publishing flow E2E.",
    scenes: [
      {
        text: "Smoke scene",
        duration_seconds: 3,
        clip: {url: "velox-asset://clips/pub-smoke.mp4", duration_ms: 3000},
        voiceover: {url: "velox-asset://voiceovers/pub-smoke.mp3", duration_ms: 3000}
      }
    ],
    publishing_targets: [
      {
        workspace_id: $ws,
        type: "channel",
        platform: $platform,
        channel_name: $channel
      }
    ],
    publication_metadata: {
      contract_version: $contract,
      title: $title,
      description: $desc,
      tags: ["velox-smoke", "e2e", "publishing"],
      privacy_status: "private",
      final_privacy: "public",
      require_thumbnail: true
    }
  }')
}

print_dry_run() {
  echo "[DRY] /api/v1/admin/m2m/keys POST would carry:" >&2
  echo "$ISSUE_REQ" >&2
  if [[ -n "$INSTAEDIT_BASE_URL" && -n "$INST_USER_TOKEN" ]]; then
    cat <<'DRYINNER' >&2
[DRY] /api/v1/integrations/velox/destinations GET would target:
[DRY]   ${INSTAEDIT_BASE_URL}/api/v1/integrations/velox/destinations?workspace_id=${PUBLISHING_WORKSPACE_ID}
[DRY]   Bearer: <USER-JWT, redacted>  (workspace-owner)
[DRY]   expected shape: { destinations: [ { external_destination_id, platform_account_id, status, ... } , ... ] }
[DRY]   step 1b captures: S_inst := [external_destination_id for each enabled active row]
DRYINNER
  else
    echo "[DRY] (skipped) /api/v1/integrations/velox/destinations GET - INSTAEDIT_BASE_URL or INSTAEDIT_VELOX_USER_TOKEN unset" >&2
    echo "[DRY]   cross-validation degrades to one-sided shape check (destination_id STARTSWITH instaedit_)" >&2
  fi
  echo "[DRY] GET /api/v1/social/channels?workspace_id=${PUBLISHING_WORKSPACE_ID}&platform=${PLATFORM} would use a workspace-bound M2M token" >&2
  echo "[DRY] step 2 captures a publishable channel and its opaque destination_id" >&2
  echo "[DRY] step 2 will assert (invariant S_velox is-subset S_inst):" >&2
  echo "[DRY]   - chosen target destination_id STARTSWITH instaedit_" >&2
  echo "[DRY]   - exit 10 on STARTSWITH failure OR chosen-target suffix not in S_inst" >&2
  echo "[DRY]   - WARN line surfaces S_velox-S_inst diff across ALL targets (not just chosen)" >&2
  echo "[DRY] jobs POST would carry publishing_targets[].channel_name and publication_metadata:" >&2
  jq -nc --arg idem "${IDEM_KEY}" --arg epoch "${EPOCH}" --argjson ws "${PUBLISHING_WORKSPACE_ID}" --arg platform "${PLATFORM}" --arg channel "<unique channel name>" --arg contract "velox.instaedit.publish.v1" \
    '{
      idempotency_key: $idem,
      video_name: ("publishing_flow_smoke epoch=" + $epoch),
      script_text: "Smoke script for publishing flow E2E.",
      scenes: [ { text: "Smoke scene", duration_seconds: 3, clip: {url: "velox-asset://clips/pub-smoke.mp4", duration_ms: 3000}, voiceover: {url: "velox-asset://voiceovers/pub-smoke.mp3", duration_ms: 3000} } ],
      publishing_targets: [
        {
          workspace_id: $ws,
          type: "channel",
          platform: $platform,
          channel_name: $channel
        }
      ],
      publication_metadata: {
        contract_version: $contract,
        title: ("Velox Publishing Smoke (epoch=" + $epoch + ")"),
        description: "Automated smoke script for cross-repo publishing flow.",
        tags: ["velox-smoke", "e2e", "publishing"],
        privacy_status: "private",
        final_privacy: "public",
        require_thumbnail: true
      }
    }' >&2
  echo "[DRY] no live HTTP calls done; exit 0" >&2
  return 0
}
