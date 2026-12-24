# ARCH-01 — `GetSubmittedJob` è una funzione monolitica di 437 righe

**Priorità**: P0 (hotspot nº1: 45 commit da giu 2026, 771 righe di file)
**File**: `DataServer/internal/handlers/server/pipeline/enqueue_persistence.go:41-514`

## Evidenza

- `GetSubmittedJob()` è un `gin.HandlerFunc` che contiene, in un unico corpo:
  1. validazione `:id` e identity M2M (`:52-71`);
  2. parsing e long-poll `wait` (`:72-97`);
  3. lookup forwarding (`:102-120`);
  4. lookup job + cast manuale di 8 campi (`:131-166`);
  5. enrichment artifact + Drive receipt (`:169-196`);
  6. enrichment attempt + worker runtime/timing (`:205-280`);
  7. read-model prefetch (`:282-283`);
  8. composizione risposta con ~35 campi (`:288-400`);
  9. projection finalize/runtime assets (`:392-477`);
  10. state snapshot/blocking (`:479-510`);
  11. output media receipt (`:314-329`).
- Complessità ciclomatica stimata > 45; nessuna parte è testabile
  isolatamente senza costruire un `gin.Context`.

## Root cause (5 Whys)

1. Perché 437 righe? Tutta la proiezione M2M è stata aggiunta incrementalmente
   nello stesso handler.
2. Perché incrementalmente? Non esiste un tipo `submittedJobProjection` che
   separi "raccolta dati" da "serializzazione".
3. Perché manca? Il file è nato come ownership di polling e ha assorbito
   enriched fields (LEAN, artifact, attempt, prefetch).
4. Perché nessun test isola i pezzi? Le funzioni sono closure su `h`/`c`.
5. Perché è pericoloso? Ogni nuovo campo tocca il file più caldo del repo,
   con rischio di regressione su contratti già funzionanti.

## Soluzione strutturale (file per file)

### 1) Nuovo file `internal/handlers/server/pipeline/enqueue_persistence_projection.go`

Definire un tipo di proiezione e funzioni pure:

```go
type submittedJobProjection struct {
    forwarding forwardingstore.CreatorForwarding
    job        map[string]interface{}
    attempt    *store.TaskAttemptSnapshot
    artifact   *store.ArtifactRecord
    // ... campi già oggi locali alla closure
}

func buildSubmittedJobProjection(ctx context.Context, h *Handlers, jobID, clientID string) (*submittedJobProjection, error)
func (p *submittedJobProjection) applyArtifact(store artifactReader, cfg *config.Config, ...)
func (p *submittedJobProjection) applyAttempt(snap *store.TaskAttemptSnapshot)
func (p *submittedJobProjection) applyFinalizeRuntime(payload map[string]interface{})
func (p *submittedJobProjection) toResponse() gin.H
```

Regole vincolanti:
- nessuna funzione di questo file tocca `gin.Context`: riceve `context.Context`
  e dati tipizzati;
- `toResponse()` è l'unico punto che costruisce `gin.H`;
- gli errori di enrichment best-effort restano degradati con
  `logM2MPollEnrichmentFailure`.

### 2) `enqueue_persistence.go` diventa orchestratore (~70 righe)

```go
func (h *Handlers) GetSubmittedJob() gin.HandlerFunc {
    return func(c *gin.Context) {
        jobID, clientID, ok := readSubmittedJobIdentity(c)
        if !ok { return }
        wait, err := parseSubmittedJobWait(c.Query("wait"))
        if err != nil { writeInvalidWait(c, err); return }
        if wait > 0 {
            if !h.handleSubmittedJobWait(c, jobID, clientID, wait) { return }
        }
        ctx, cancel := context.WithTimeout(c.Request.Context(), 500*time.Millisecond)
        defer cancel()
        proj, err := buildSubmittedJobProjection(ctx, h, jobID, clientID)
        if err != nil {
            writeSubmittedJobError(c, err)
            return
        }
        c.JSON(http.StatusOK, proj.toResponse())
    }
}
```

Estrarre in `enqueue_persistence_identity.go`:
`readSubmittedJobIdentity`, `writeInvalidWait`, `writeSubmittedJobError`,
`handleSubmittedJobWait`.

### 3) Spostare le proiezioni già esistenti

- `driveDeliveryReceipt` → `enqueue_persistence_artifact.go` (già funzione,
  solo spostamento).
- `submittedJobBlockingReason` → `enqueue_persistence_state.go` oppure
  eliminarla se ridondante con `ProjectStateSnapshot` (verificare con grep):
  attualmente è già usata solo in un punto ed è duplicata in `state_projection.go`.
- `m2mQueueMS`, `buildQueueTelemetry`, `nullableJobTimestamp` restano nei file
  attuali.

### 4) Eliminare il `//nolint:funlen` su `GetSubmittedJob`

Dopo lo split il linter non deve più aver bisogno della soppressione.

## Test

Nuovo file `enqueue_persistence_projection_test.go`:
- `TestBuildSubmittedJobProjection_StatusFallback`: forwarding presente,
  job row assente → status dal forwarding.
- `TestBuildSubmittedJobProjection_AttemptFailureFallback`: job FAILED senza
  attempt → `failure_code = JOB_FAILED`.
- `TestSubmittedJobProjection_RuntimeFinalizeMapping`: tabella per tutti i
  valori `runtimeFinalizeStatusKey`.
- `TestSubmittedJobProjection_NoStore`: store nil → 404/errore coerente.

I test esistenti HTTP restano invariati e devono passare senza modifiche
(regression gate end-to-end).

## Criteri di accettazione

- `GetSubmittedJob` ≤ 80 righe; nessuna funzione del package > 120 righe.
- `go test ./internal/handlers/server/pipeline/ -run TestSubmittedJob` verde.
- Diff puramente di spostamento: nessuna modifica ai campi JSON della risposta.

## KPI

- Righe del file principale: 771 → < 200.
- Numero di responsabilità per funzione: da 11 a 1 per handler.
