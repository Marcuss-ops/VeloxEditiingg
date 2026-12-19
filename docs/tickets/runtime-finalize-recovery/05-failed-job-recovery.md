# 05 — Controlled recovery for failed FINALIZE jobs

Priority: P1

## Required change

Add an operator-triggered, audited recovery operation for jobs failed with `RUNTIME_FINALIZE_FAILED` / `asset_not_registered`. Load the immutable original plan/request, verify its hash is unchanged, revalidate current asset identity/certificates/media facts, create a distinct recovery attempt, and reuse existing CAS objects. Requeue only required incomplete phases; do not mutate a terminal job row directly or duplicate delivery.

## Acceptance

- Recovery attempt links to original job and records actor, reason, plan hash, and evidence checks.
- Existing valid segment and audio CAS objects are reused.
- Invalid or changed plan is refused.
- Delivery idempotency is preserved and task/lease/event history remains coherent.
