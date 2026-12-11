# Velox job publishing payload

Velox generates the video, resolves the selected destination through
InstaEdit, and orchestrates delivery. InstaEdit owns the channel catalog,
OAuth credentials, and provider upload/publish operations.

## Discover channels

Use a workspace-bound M2M key with both `jobs.submit` and
`social.channels.read` scopes:

```http
GET /api/v1/social/channels?workspace_id=42&platform=youtube
Authorization: Bearer <VELOX_M2M_TOKEN>
```

The endpoint returns the current InstaEdit catalog with Velox's opaque
destination IDs. It does not expose OAuth credentials.

```json
{
  "workspace_id": 42,
  "platform": "youtube",
  "channels": [
    {
      "destination_id": "instaedit_extdst_01JREADY",
      "platform_account_id": 123,
      "channel_name": "Wrestling Discovery",
      "status": "active",
      "can_publish": true,
      "capabilities": {
        "upload_video": true,
        "set_thumbnail": true,
        "publish": true,
        "schedule": true
      }
    }
  ]
}
```

The UI may show `channel_name`, but it should retain the associated
`destination_id` as the stable selection. A client that submits a channel name
must also send `platform`; Velox resolves the name against a fresh catalog and
returns `409 channel_name_ambiguous` if the name matches more than one channel.

## Submit one or more channels

`publishing_targets` accepts multiple channels or groups in one workspace.
Names are selector input only; the server resolves them before enqueue and
persists concrete destination IDs in the delivery plan.

```json
{
  "idempotency_key": "documentary-001",
  "compiled_render_plan_json": "<serialized CompiledRenderPlanV2>",
  "compiled_render_plan_sha256": "<64 lowercase hex chars for those exact bytes>",
  "publishing_targets": [
    {
      "workspace_id": 42,
      "type": "channel",
      "platform": "youtube",
      "channel_name": "Wrestling Discovery"
    },
    {
      "workspace_id": 42,
      "type": "channel",
      "platform": "youtube",
      "channel_name": "Documentari Italia"
    }
  ],
  "publication_metadata": {
    "title": "The new documentary",
    "description": "A journey through Italian history",
    "privacy_status": "private"
  }
}
```

Replace the two render-plan placeholders with the producer's compiled plan
and its SHA-256 before sending the request.

All targets in one request must belong to the M2M key's bound workspace.
Existing `publishing_target` and explicit `delivery_plan` callers remain
supported; do not combine selector fields with an explicit `delivery_plan`.
The current `/api/v1/jobs` contract also requires the producer-compiled V2
render plan (`compiled_render_plan_json` and its exact-byte SHA-256). Legacy
`scenes`, `manifest_ref`, raw `layers`, `overlays`, and
`visual_replacements` are not accepted as render inputs.

## Publish an MP4 that is already rendered

For a finished MP4, use `POST /api/v1/social/publish` instead of creating a
render job. This multipart endpoint accepts one MP4 and one or more channel or
group selectors, registers the file in the Master asset store, and submits an
independent delivery to InstaEdit for each resolved destination. It does not
dispatch the worker. The M2M key must be bound to `workspace_id` and have both
`jobs.submit` and `social.channels.read` scopes.

```bash
curl --fail-with-body -sS -X POST "$VELOX_MASTER_URL/api/v1/social/publish" \
  -H "Authorization: Bearer $VELOX_M2M_SECRET" \
  -F 'workspace_id=5' \
  -F 'idempotency_key=black-video-test-001' \
  -F 'publishing_targets=[{"workspace_id":5,"type":"channel","platform":"youtube","destination_id":"instaedit_extdst_001"},{"workspace_id":5,"type":"channel","platform":"youtube","destination_id":"instaedit_extdst_002"}]' \
  -F 'publication_metadata={"title":"Velox private upload test","description":"Five-second black test video","privacy_status":"private","language":"en"}' \
  -F 'file=@./black-5s.mp4;type=video/mp4'
```

The response lists each destination and its `social_delivery_id`. `202` means
at least one destination was accepted by InstaEdit; inspect `failed_count` and
the per-destination `status` before retrying. Reuse the same idempotency key
and the same file to resume safely: accepted destinations deduplicate, while
failed destinations can be retried. `privacy_status` defaults to `private`
when omitted and accepts `private`, `unlisted`, or `public`.
Set `publication_metadata.language` to the source language (for example,
`en`) so InstaEdit skips translation for channels using that same language.
When it is omitted, the source language is unknown and channel-language
translation may run; an identical-to-source translation is rejected and the
delivery retries while the uploaded video remains private.

InstaEdit downloads the registered MP4 from the Master using the existing
service token, then performs OAuth upload and publication. The Master never
receives OAuth credentials. Check private uploads and copyright results with
`GET /api/v1/social/channels/{destination_id}/videos?workspace_id=5`.

## Delivery lifecycle

Velox renders one artifact and creates one independent delivery per resolved
destination. The worker does not receive channel names or OAuth credentials.
Velox sends the artifact reference, external destination ID, metadata, and
callback URL to InstaEdit under the existing `velox.delivery.v1` contract.
InstaEdit resolves the destination, retrieves its own credentials, uploads,
and publishes according to the platform's capabilities. Job completion and
per-destination delivery status should be displayed separately. The job status
response `GET /api/v1/jobs/{job_id}` now includes a `deliveries` array when
delivery rows exist. M2M clients can also poll per-destination social delivery
results with `GET /api/v1/jobs/{job_id}/deliveries` using the same
workspace-bound `jobs.submit` token. Both include the stable Velox
`destination_id`, status, attempt/retry information, errors, and published
media ID/URL. Map `destination_id` to the channel name from discovery.
InstaEdit's workspace UI may use its JWT-protected
`GET /api/v1/instaedit/jobs/{job_id}/deliveries` BFF route instead.
