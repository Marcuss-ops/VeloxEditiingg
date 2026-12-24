# LEAN-05 (P1) — Lease offers not accepted: 38% churn

**Priority:** P1
**Area:** Worker placement / lease lifecycle
**Status:** open

## 1. Evidence

Since 2026-12-23:
- `lease.offered` events: **5,056**
- `lease.accepted` events: **3,120**
- Acceptance rate: **61.7%** (38% of offers never become an accepted lease).

Where the events are emitted:
- `DataServer/internal/grpcserver/handler_placement.go:580` logs
  `lease.offered` after `safeSend(sess.sendCh, ...)`.
- `handler_placement.go:535` sets `leaseDeadline := time.Now().UTC().Add(30 *
  time.Minute)` before sending.
- `sess.pendingTaskOffer = tws; sess.pendingTaskOfferAt = offeredAt`
  (`:576-577`) tracks only ONE pending offer per session.
- Rejections/timeouts/stream drops release the lease
  (`handler_placement.go:541-568`) and return `nil`, with no
  `lease.offer_rejected` / `lease.offer_expired` event or metric, so the
  cause of the 38% is invisible.

## 2. Root cause (5 Whys)

1. Why is acceptance 62%? A large share of offers are dropped before
   acceptance (released on `sendCh` pressure, compiled-plan validation
   failure, or session replacement).
2. Why? Placement does not wait for an explicit worker response bound to
   the offer; it optimistically holds one pending offer and releases the
   lease on errors without recording why.
3. Why no reason recorded? Only `lease.offered` and `lease.accepted` are
   journaled; failure paths call `ReleaseLease` silently.
4. Why single pending offer? `workerSession` has one `pendingTaskOffer`
   field; concurrent offers overwrite it, losing the previous attempt.
5. Why not caught? `velox_queue_wait_ms` tracks waiting but not offer
   acceptance; no dashboard alerts on offer-acceptance ratio.

## 3. Structural fix

### 3.1 `DataServer/internal/grpcserver/handler_placement.go`

Record every terminal outcome of an offer with a reason and a metric:

```go
func (h *Handler) releaseOffer(ctx context.Context, sess *workerSession, tws *taskgraph.TaskWithSpec, leaseID, reason string) {
    if err := h.taskRepo.ReleaseLease(ctx, tws.ID, sess.workerID, leaseID); err != nil {
        logGRPCf(ctx, logging.LevelWarn, logging.CodeGRPCPlacementFailed, ...)
    }
    if h.dbStore != nil {
        _ = h.dbStore.LogJobEvent(tws.JobID, "lease.offer_released", map[string]any{
            "task_id": tws.ID, "lease_id": leaseID, "worker_id": sess.workerID,
            "reason": reason, "released_at": time.Now().UTC(),
        })
    }
    h.metrics.ObserveLeaseOffer(reason) // result="accepted" | "released"
}
```
Use reasons: `send_backpressure`, `compiled_plan_invalid`,
`payload_encode_failed`, `session_replaced`, `lease_expired`,
`worker_rejected`.

### 3.2 Offer timeout aligned to worker ack, not 30 minutes

The worker either accepts within seconds or the task should be offered to
another worker. Today `leaseDeadline` is 30 minutes even before acceptance
(`:535`). Introduce:
- `offerAckTimeout = 15 * time.Second` for the pending offer;
- `leaseTTL` stays the task lease TTL once accepted;
- a reaper in `handler_placement.go` (`reapPendingOffers`) scans sessions
  whose `pendingTaskOfferAt` is older than `offerAckTimeout`, releases the
  lease with `reason=lease_expired`, and signals placement.

Keep `leaseDeadline` in the proto as `now+leaseTTL` only after acceptance (or
provide both `offer_deadline` and `lease_deadline` fields in the proto;
prefer adding `offer_ack_deadline` — proto change requires regenerating
`proto/` via `scripts/gen-proto.sh`).

### 3.3 Worker stream accept/reject path

In the gRPC stream handler where `TaskAccept` is processed
(`DataServer/internal/grpcserver/handler_stream.go` or placement response
handler):
- verify the offered `lease_id` matches `sess.pendingTaskOffer` before
  accepting;
- on explicit rejection log `lease.offer_released` with
  `reason=worker_rejected` plus the worker message;
- clear `pendingTaskOffer` on accept/reject.

### 3.4 Metrics

`DataServer/internal/metrics/collector_scheduling.go`:
- `velox_lease_offers_total{result="accepted|released|expired"}`
- `velox_lease_offer_accept_ratio` (derived gauge or recording rule)
- `velox_lease_offer_latency_seconds` histogram (offer → accept).

### 3.5 Alert

Add a rule in `prometheus/rules/` (follow existing alert naming) when
accept ratio < 0.8 over 15 min.

## 4. Tests

- `handler_placement_test.go`: full session with backpressure → offer
  released with `reason=send_backpressure` event + metric, no 30-minute wait.
- Offer not accepted within 15s → lease released and re-offered to another
  worker; attempt count not increased.
- Accepted offer cancels the reaper timer.
- `lease.offer_released` contract test: every reason maps to an enum key.

## 5. Acceptance criteria

- [ ] Offer acceptance rate > 95% in steady state.
- [ ] Every non-accepted offer has a `lease.offer_released` event with reason.
- [ ] No job waits 30 minutes on an unanswered offer.
- [ ] `velox_lease_offers_total` exposes the ratio.

## 6. KPI

- Acceptance rate 62% → >95%.
- Queue wait p95 reduced (measure `velox_queue_wait_ms` before/after).
- Duplicated attempts from re-offer churn → 0.
