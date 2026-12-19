# 05 — Controlled recovery for failed FINALIZE jobs

Priority: P1

Status: deployed on Master 51; bounded tracked recovery was used for the successful Garlasco 01 attempt v11.

## Required change

Add an operator-triggered, audited recovery operation for jobs failed with `RUNTIME_FINALIZE_FAILED` / `asset_not_registered`. Load the immutable original plan/request, verify its hash is unchanged, revalidate current asset identity/certificates/media facts, create a distinct recovery attempt, and reuse existing CAS objects. Requeue only required incomplete phases; do not mutate a terminal job row directly or duplicate delivery.

## Acceptance

- Recovery attempt links to original job and records actor, reason, plan hash, and evidence checks.
- Existing valid segment and audio CAS objects are reused.
- Invalid or changed plan is refused.
- Delivery idempotency is preserved and task/lease/event history remains coherent.

## Deployment evidence

The canary was recovered through the audited operator recovery path with a distinct request ID, reason, expected job revision, unchanged manifest, and persisted certified plan receipt. It completed as the original job and produced one successful Drive delivery. No manual SQLite update was performed.
