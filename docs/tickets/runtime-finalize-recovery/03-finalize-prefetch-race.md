# 03 — Durable FINALIZE asset wait

Priority: P0 · Blocking

Status: deployed on Master 51 and exercised successfully by the Garlasco 01 recovery on 2026-12-19.

## Current defect

The durable FINALIZE queue retries network errors, but asset admission failures are terminal. Prefetch lifecycle evidence may arrive after FINALIZE has already failed.

## Required change

Persist the original FINALIZE request and the required-asset manifest before returning acceptance. Reuse the existing finalization queue with a durable `WAITING_ASSETS` state and bounded recheck schedule. Admission READY proceeds; PENDING stays waiting; REJECTED fails. Polling returns `finalization_status`, `missing_assets` with role/status, and `retryable`. Worker verification events wake the queue when possible; periodic reconciliation recovers missed events and restarts. Never sleep in HTTP handlers or wait for the full cache prefetch when only required evidence is missing.

## Acceptance

- READY assets finalize immediately.
- Verification arriving after 6s / 30s leads to success without premature job failure.
- A progressing slow transfer remains pending.
- Invalid identity/media fails terminally.
- Master restart resumes waiting; duplicate FINALIZE remains idempotent.
- Prefetch can start independently of the FINALIZE commit (no dependency cycle).

## Deployment evidence

Recovery attempt v11 remained pending while Worker 57 completed assembly and output validation, then finalized successfully. The job and task are `SUCCEEDED`; no HTTP handler sleep or manual job-state edit was used. See [ticket 06](06-garlasco01-regression-canary.md).
