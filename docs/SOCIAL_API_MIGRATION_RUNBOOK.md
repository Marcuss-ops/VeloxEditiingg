# Velox → Social API Migration Runbook (Residuo 2 + Residuo 4 closure)

> **Audience:** SRE / on-call. **Scope:** All operator procedures on the
> Velox SQLite database and Socialclient wire-contract that arise
> following the YouTube → Social closure (PR-15.11 through PR-15.16,
> Migrations 090 → 093).
> **Owner:** Velox core platform. **Review cadence:** every
> PR-touching-deploy change touching `delivery_destinations`,
> `configuration_json`, `socialclient`, or `social_gateway`.

This runbook is the canonical operator map for the Velox → Social
closure. It covers three procedures that SRE on-call should be able
to run blindfolded:

* **§1 Back-filling `external_destination_id`** for
  `delivery_destinations` rows that pre-date Migration 091 + 092.
* **§2 Migrating legacy `configuration_json`** (which may carry
  pre-091 `platform` / `account_id` sub-keys) into the opaque
  post-closure model where platform-shaped intent lives at job-level
  `metadata`.
* **§3 Post-deploy audit** that catches residue on a live database,
  drift in the wire shape, and dispatch-time unmapped destinations.

Every SQL and bash snippet in this runbook is grounded in the
on-disk artifacts cited inline. Where line numbers are referenced
(e.g. `runner.go:499-500`), they match the source at the time of
this document's authoring — see §5 for the CHANGELOG / PR mapping.

---

## 0. Context — what closed and what is still operator-owned

The YouTube → Social closure removed OAuth, channel, token, quota,
publishing state, and platform-specific configuration FROM Velox and
delegated those concerns to the external Social API repository. From
the Velox-side schema and typed-shape side, this materialised as a
four-step migration chain:

| Migration | What it does | Forward-only? |
|---|---|---|
| `090_drop_youtube_domain.sql` (sqlite) / `023_drop_youtube_domain.sql` (postgres) | DROPs all 10 `youtube_*` tables + the 2 historical `youtube_*` columns on `calendar_events` | YES |
| `091_opaque_destination.sql` | DROPs `account_id` / `channel_id` / `language` from `delivery_destinations`; ADDs `social_destination_id TEXT` (nullable, fail-closed) | YES |
| `092_rename_social_to_external_destination_id.sql` | ADDs `external_destination_id TEXT`; `UPDATE SET external_destination_id = COALESCE(social_destination_id, '')`; DROPs `social_destination_id` | YES |
| `093_residuo4_closure_marker.sql` | Idempotent `json_insert` of `$.residuo4_closed_at` ISO-8601 string into `configuration_json` for every row whose JSON is well-formed | YES (idempotent) |

After Migration 091 + 092 land, a `delivery_destinations` row is
structurally defined by:

```text
destination_id, provider, external_destination_id (opaque),
folder_id, name, enabled, configuration_json,
created_at, updated_at
```

A row whose `external_destination_id` is empty / whitespace-only
**cannot dispatch** — the runner fails-closed with sentinel error
`ErrDestinationUnmapped` at `runner.go:499-500`, mapped to status
code `DESTINATION_UNMAPPED` at `runner.go:280-288`, persisted to
`job_deliveries.last_error_code` by `MarkDeliveryFailed`.

The opaque `external_destination_id` is resolved server-side by the
external Social API into (platform, account, channel, language,
credentials). Velox carries NO knowledge of those downstream fields.

---

## 0.1 Bootstrap order for `SOCIAL_API_*` env vars (procedure 0)

Operators bringing up a fresh Velox Master, or rebuilding after a
disaster, MUST configure the `SOCIAL_API_*` env vars on the master
in this exact order. Out-of-order bootstrap leaves the
`socialclient` package partially initialized and triggers the
negative-pinning tests in `DataServer/internal/socialclient/config_test.go`
on the very first request.

### 0.1.1 Variable inventory (canonical, post-Residuo-5)

The canonical contract — enforced by `socialclient.ConfigFromEnv()`
(`DataServer/internal/socialclient/config.go:104-108`) and locked by
`TestConfigFromEnv_HonorsCanonicalSocialAPIEnvs` — reads **only**
the following variables:

| Variable | Default | Purpose |
|---|---|---|
| `SOCIAL_API_URL` | (none — required) | Base URL of the external Social API (e.g. `https://instaedit.example.com`). Read at `config.go:104`. |
| `SOCIAL_API_TOKEN` | (none — required) | Bearer sent as `Authorization: Bearer <token>` on every Velox→Social call. Read at `config.go:105`. |
| `SOCIAL_API_TIMEOUT_MS` | `30000` | Per-request timeout (ms) for Velox→Social HTTP calls. Default 30s. |
| `SOCIAL_CALLBACK_BASE_URL` | (none — required) | Public base URL the Social API calls back to (e.g. `https://velox.example.com`). Used for webhook delivery. |

### 0.1.1 Configure the remote target

The YouTube account and its OAuth grant stay in InstaEdit. Velox stores only
an opaque destination reference; it does not store a channel ID, YouTube
credentials, or a second copy of the account.

On production, configure the resolver inputs before restarting the master:

```bash
VELOX_SOCIAL_API_URL=https://<private-instaedit-api>
VELOX_SOCIAL_CALLBACK_BASE_URL=https://<public-velox-host>
VELOX_SOCIAL_API_TIMEOUT_MS=30000
```

The OpenBao resolver writes these as `SOCIAL_API_URL`,
`SOCIAL_CALLBACK_BASE_URL`, and `SOCIAL_API_TIMEOUT_MS` in
`/etc/velox-server.env`. It reads the bearer secret from
`production/master/social-api-token` and writes it as `SOCIAL_API_TOKEN`.
That secret must match InstaEdit's server-side `VELOX_API_TOKEN`; it is
separate from both the YouTube OAuth secret and a customer's workspace API key.
The callback base is Velox's public HTTPS origin, reachable by InstaEdit. The API URL must use the private service route: the public InstaEdit Caddyfile blocks `/internal/*`, so do not point Velox at the public API origin for service-to-service delivery.

Once the account is connected to the InstaEdit workspace, create its Velox
destination there with `workspace_id` and `platform_account_id`. A customer
API key can do this with the `accounts` permission. For Velox consumers, use
the workspace-bound Master route `GET /api/v1/social/channels` with
`workspace_id` and `platform`; the M2M key needs `social.channels.read` and
`jobs.submit`. The response contains Velox `destination_id` values and
publishability state without OAuth credentials. Submit one or more targets
through `publishing_targets`; names are resolved against the live InstaEdit
catalog before enqueue.

For the InstaEdit job adapter, send the selected opaque destination and the
requested final YouTube visibility in publication metadata. `privacy` accepts
`public`, `unlisted`, or `private`; Velox maps it to `final_privacy` for
InstaEdit. The initial YouTube upload remains private until InstaEdit finishes
thumbnail and metadata processing. A per-channel override can be supplied as
`destinations[].metadata_override`:

```json
{
  "publications": [{
    "publication_id": "main",
    "output_ref": { "variant_id": "final" },
    "metadata": { "title": "Video", "privacy": "public" },
    "destinations": [{ "destination_id": "extdst_opaque_id" }]
  }]
}
```

Use the opaque destination ID returned by the InstaEdit catalog, never a
YouTube channel name or OAuth credential.

At delivery time, Velox posts the finished artifact and the opaque
`external_destination_id` to InstaEdit's `/internal/v1/deliveries` endpoint.
InstaEdit downloads the artifact, uploads it privately to the selected
channel, applies the thumbnail, and performs the requested final publish.
The existing transport and selection paths are implemented in
`DataServer/internal/socialclient`, `DataServer/internal/deliveries/providers/social_gateway.go`,
and `DataServer/internal/handlers/server/pipeline/publishing_target_selection.go`.

**No other `SOCIAL_*` variable is honored.** In particular, the
deprecated one-release-cycle aliases from PR-15.10
(`SOCIAL_GATEWAY_URL`, `SOCIAL_GATEWAY_API_KEY`,
`SOCIAL_GATEWAY_CALLBACK_BASE_URL`) are **dropped** at parse time;
see the negative-pinning test
`TestConfigFromEnv_DropsLegacySocialGatewayAliases` and the
operator-visible warning emitted by `DataServer/cmd/server/bootstrap_modules.go`
at every master boot.

### 0.1.2 Bootstrap order (mandatory)

```text
Step 1 — SOCIAL_API_URL
Step 2 — SOCIAL_API_TOKEN
Step 3 — SOCIAL_API_TIMEOUT_MS
Step 4 — SOCIAL_CALLBACK_BASE_URL
Step 5 — verify (see §0.1.3)
Step 6 — restart the master
```

1. **`SOCIAL_API_URL`** first. Without it, the `socialclient`
   `Config{BaseURL:""}` returns immediately on every call and the
   master boot logs `[BOOTSTRAP][SOCIALCLIENT] WARN: SOCIAL_API_URL
   is unset — Velox will skip Social delivery` (see
   `bootstrap_modules.go:211-217`). Setting the URL alone is
   necessary but not sufficient.

2. **`SOCIAL_API_TOKEN`** second. The token authenticates Velox to
   the Social API; the URL alone would be rejected with `401` on
   the very first probe. **Rotate via the OpenBao KV leaf
   `velox/production/master/social-api-token`** (see `SECURITY_RUNBOOK.md`
   §2.4 / §3.4); never hand-edit `/etc/velox-server.env` outside the
   resolver-driven deploy path (`resolve-master-env.sh`).

3. **`SOCIAL_API_TIMEOUT_MS`** third. Default 30s is the
   cross-repo-tested ceiling for chunked artifact delivery. Operators
   who lower this must verify the downstream timeout on the Social
   API side is strictly greater to avoid spurious `504` from
   intermediate proxies.

5. **`SOCIAL_CALLBACK_BASE_URL`** fifth. This is the public base URL
   the Social API calls back to. It MUST match the URL the Social
   API has configured in its `velox_callback_base_url` setting,
   otherwise webhook deliveries will be rejected with HTTP 403
   from the master.

6. **Verify** before restart (see §0.1.3).

7. **Restart the master** (`systemctl restart velox-server` or
   `velox-server systemd unit`). The env vars are read at process
   start; an in-place reload requires a full restart.

### 0.1.3 Pre-restart verification

Run `deploy/validate-master-env.sh` (see `deploy/validate-master-env.sh:251-271`)
to confirm every canonical variable is set, no `CHANGE_ME_*` placeholders
remain, and `SOCIAL_API_URL` parses as a valid `https://` URL:

```bash
sudo -u velox bash -c 'source /etc/velox-server.env && \
    /opt/velox/current/deploy/validate-master-env.sh'
```

**Expected output envelope:**

* `OK — SOCIAL_API_URL=https://instaedit.example.com` (or similar)
* `OK — SOCIAL_API_TOKEN is set (redacted)`
* `WARN` only when the URL is `http://` and the master is behind a
  VPN/front-door TLS terminator (acceptable in dev, never in prod).
* `FAIL` on a `CHANGE_ME_*` placeholder, missing value, malformed
  URL, or any of the deprecated `SOCIAL_GATEWAY_*` aliases still
  set.

If `FAIL`, the master will not boot cleanly. Re-edit
`/etc/velox-server.env` (preferably via the ansible-vault deploy
path) and re-run §0.1.3.

### 0.1.4 Post-restart invariant

After the master boots with all 5 canonical variables set, the
following must hold:

* `/var/log/velox/server.log` contains exactly one
  `[BOOTSTRAP][SOCIALCLIENT] OK: 5/5 canonical SOCIAL_API_* envs honored`
  line.
* `TestConfigFromEnv_HonorsCanonicalSocialAPIEnvs` and
  `TestConfigFromEnv_DropsLegacySocialGatewayAliases` continue to
  pass on `main` (CI gate `main-baseline.yml`).
* The deprecated `SOCIAL_GATEWAY_*` aliases are NOT present in
  `/etc/velox-server.env` (the warning from §0.1.1 must not appear).

If any of these invariants breaks, re-run §0.1.3 and re-roll the
master env vars.

---

## 0.2 Current destination contract and readiness

InstaEdit is the source of truth for channel accounts, workspace bindings,
OAuth state, groups and external destination IDs. Velox reads this catalog on
demand and keeps only its existing opaque destination mapping in its delivery
registry. OAuth tokens and refresh tokens never cross the service boundary.

The Master discovery route is:

```http
GET /api/v1/social/channels?workspace_id=42&platform=youtube
Authorization: Bearer <workspace-bound VELOX M2M key>
```

The M2M key must carry `jobs.submit` and `social.channels.read`, and its
`workspace_id` must equal the query and every target in a submitted request.
The response includes channel `destination_id`, display name, account and
channel IDs, `can_publish`, capabilities, and a block reason when available.
It also includes group IDs, names, member counts and publishability. It never
returns OAuth credentials or raw external destination IDs.

A channel is selectable only when InstaEdit reports its account active,
workspace binding enabled, linked destination enabled and required provider
capabilities available. A blocked channel can still appear so the client can
show whether it needs reconnection or operator action. The submit endpoint
re-resolves selections against a fresh catalog and rejects blocked channels;
a prior discovery response is not a permanent authorization grant.

## 0.3 Submit and monitor one or more destinations

A producer can submit multiple channel names in one render request. Names are
matched case-insensitively against the current workspace/platform catalog. A
missing name is rejected; a duplicate name returns HTTP 409
`channel_name_ambiguous`. A name match must still be publishable. The request
is bound to the workspace on its M2M key.

```json
{
  "idempotency_key": "documentary-001",
  "scenes": [{"text": "Introduction", "duration_seconds": 10}],
  "publishing_targets": [
    {"workspace_id": 42, "type": "channel", "platform": "youtube", "channel_name": "Wrestling Discovery"},
    {"workspace_id": 42, "type": "channel", "platform": "youtube", "channel_name": "Documentari Italia"}
  ],
  "publication_metadata": {
    "title": "The new documentary",
    "description": "A journey through Italian history",
    "privacy_status": "private"
  }
}
```

`publishing_targets` may also contain group selectors with `type: "group"`,
`platform`, and `group_id`. Do not combine selector fields with an explicit
`delivery_plan`. Velox resolves every selected channel/group to stable local
destination IDs before enqueue, removes names from downstream renderer
payloads, and creates independent deliveries from one rendered artifact.

Monitor render completion with `GET /api/v1/jobs/{job_id}`. Monitor each
publication through the job's delivery status endpoint and its per-delivery
state, phase, retry details, and published media URL when provided. Render
success alone does not mean every social destination has published. Upload
percentages are available only if the delivery provider exposes them; do not
infer a percentage from job progress.

For the current runnable request and response examples, see
[`publishing-job-payload.md`](publishing-job-payload.md). The cross-repo smoke
is `scripts/e2e/publishing_flow_smoke.sh`; it provisions a temporary
workspace-bound M2M key, discovers a ready channel, submits the new payload,
and polls the job and InstaEdit delivery when the configured test environment
allows it.

---

Procedures 1–3 (back-fill, configuration migration, post-deploy audit), the
quick reference, cross-references, operator gotchas, and the update protocol
continue in [SOCIAL_API_MIGRATION_RUNBOOK_PART2.md](SOCIAL_API_MIGRATION_RUNBOOK_PART2.md).
