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

All targets in one request must belong to the M2M key's bound workspace.
Existing `publishing_target` and explicit `delivery_plan` callers remain
supported; do not combine selector fields with an explicit `delivery_plan`.

## Delivery lifecycle

Velox renders one artifact and creates one independent delivery per resolved
destination. The worker does not receive channel names or OAuth credentials.
Velox sends the artifact reference, external destination ID, metadata, and
callback URL to InstaEdit under the existing `velox.delivery.v1` contract.
InstaEdit resolves the destination, retrieves its own credentials, uploads,
and publishes according to the platform's capabilities. Job completion and
per-destination delivery status should be displayed separately. Poll the
render with `GET /api/v1/jobs/{job_id}` and poll delivery results with
`GET /api/v1/instaedit/jobs/{job_id}/deliveries`; report each delivery's
status, phase, retry details and published media URL independently.
