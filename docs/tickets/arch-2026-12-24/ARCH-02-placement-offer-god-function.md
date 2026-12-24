# ARCH-02 — `sendPushTaskOffer` monolitica e placement accoppiato alla persistenza

**Priorità**: P0 (42 commit, 706 righe)
**File**: `DataServer/internal/grpcserver/handler_placement.go:103-365`

## Evidenza

`sendPushTaskOffer` esegue in sequenza:
1. lock sessione + reconcile offerta stale (`:112-159`);
2. snapshot worker e capacity query (`:161-196`);
3. `ListReadyCandidates` + fencing pre-claim (`:186-213`);
4. snapshot prenotazioni future (`:215-225`);
5. loop di selezione con matcher, ownership prenotazione, warm affinity,
   preparation gate (`:235-290`);
6. claim atomico (`:295-320`);
7. fencing post-claim e release (`:330-346`);
8. `deliverClaimedTask` (`:360`).

Alcune responsabilità sono già state estratte (`laneCapacityExceeded`,
`logLeaseRelease`, `deliverClaimedTask`), ma il cuore resta monolitico e
mescola policy di selezione con I/O e lock di sessione.

## Root cause

- La sessione (`pendingTaskOffer`, `claimMu`) è usata direttamente nella
  funzione, quindi ogni step è difficile da testare senza gRPC handler.
- La selezione candidati include side effect (refresh futuro, gate DB) dentro
  il ciclo di matching.

## Soluzione strutturale (file per file)

### 1) Nuovo `internal/grpcserver/handler_placement_reconcile.go`

Estrarre la riconciliazione offerta stale:

```go
// reconcilePendingOffer restituisce keep=true se la sessione è ancora
// occupata da un'offerta valida e il chiamante deve interrompere il tick.
func (h *Handler) reconcilePendingOffer(ctx context.Context, sess *workerSession, workerID string) (keep bool)
```

Contiene esattamente il blocco `:112-159` (lettura `taskRepo.Get`,
promozione RUNNING, release stale, `logLeaseRelease`).

### 2) Nuovo `internal/grpcserver/handler_placement_select.go`

Estrarre selezione pura-ish:

```go
func (h *Handler) selectPlacementCandidate(
    ctx context.Context,
    snapshot placement.WorkerSnapshot,
    candidates []placement.TaskCandidate,
    reservations *[]taskgraph.FutureReservationWithPayload,
) (*placement.TaskCandidate, error)
```

Deve contenere il loop `:247-291` e usare una decisione esplicita:
`selectNextCandidate` + `candidateAllowed`. Ritorna `ErrNoCandidate` /
`ErrPlacementRetry` invece di fare return muti.

### 3) Nuovo `internal/grpcserver/handler_placement_offer_send.go`

Estrarre claim+fencing+delivery:

```go
func (h *Handler) claimAndOfferCandidate(ctx context.Context, workerID string, sess *workerSession, snapshot placement.WorkerSnapshot, candidate placement.TaskCandidate, startedAt time.Time)
```

Contiene `:295-360`; in caso di fencing fallito chiama sempre
`logLeaseRelease(..., "fencing_failed")` (oggi manca l'evento in questo ramo).

### 4) `handler_placement.go` ridotto a orchestrazione (~90 righe)

```go
func (h *Handler) sendPushTaskOffer(ctx context.Context, workerID string) {
    sess := h.getSession(workerID)
    if sess == nil || sess.capacityCooldownActive(time.Now().UTC()) { return }
    sess.claimMu.Lock(); defer sess.claimMu.Unlock()
    if h.reconcilePendingOffer(ctx, sess, workerID) { return }
    snapshot, candidates, ok := h.preparePlacementSnapshot(ctx, workerID, sess)
    if !ok { return }
    candidate, err := h.selectPlacementCandidate(ctx, snapshot, candidates, cachedReservations)
    if err != nil || candidate == nil { return }
    h.claimAndOfferCandidate(ctx, workerID, sess, snapshot, *candidate, time.Now())
}
```

### 5) Spostare `logLeaseRelease` e `laneCapacityExceeded`

In `handler_placement_reasons.go` (già in parte nel file) per tenere
`handler_placement.go` sotto le 250 righe.

## Test

- `handler_placement_reconcile_test.go`: offerta valida → keep=true;
  stale → release + evento `offer_stale_or_cancelled`; RUNNING stesso lease →
  clear senza release.
- `handler_placement_select_test.go`: matcher bloccato su primo candidato →
  secondo scelto; warm affinity defer; preparation gate blocked.
- `handler_placement_offer_send_test.go`: fencing post-claim fallito →
  `ReleaseLease` + evento `fencing_failed`.

## Criteri di accettazione

- `sendPushTaskOffer` ≤ 100 righe.
- Nessun accesso diretto a `sess.claimMu` fuori dall'orchestratore.
- Tutti i test `internal/grpcserver` verdi; eventi `lease.offer_released`
  invariati più il nuovo ramo fencing.

## KPI

- Righe `handler_placement.go`: 706 → < 300.
- Tempo di review per modifica al placement: ridotto separando policy
  (select) da I/O (offer).
