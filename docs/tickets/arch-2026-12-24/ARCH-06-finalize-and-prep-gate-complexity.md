# ARCH-06 — `processOne` (137 righe) e `ensurePrepared` (196 righe)

**Priorità**: P1 (complessità ciclomatica elevata)
**File**:
- `DataServer/internal/handlers/server/pipeline/runtime_finalize.go:240-385`
- `DataServer/internal/grpcserver/preparation_gate.go:378-560`

## Evidenza

`RuntimeFinalizationProcessor.processOne` gestisce in un unico flusso:
claim, decodifica richiesta, bindings, source certification, enrichment
piano, stock pool selection, generazione task di certificazione, patch
finalize, admission validation, wait for assets, plan receipt, commit.
Ogni step ritorna errori diversi e chiama `p.fail(...)` in ~12 punti.

`PreparationGate.ensurePrepared` mescola:
- lookup contract executor e validazione input;
- ricerca prenotazione su cache o store;
- fast path "nessun asset";
- creazione/refresh reservation con side effect futuro;
- refresh payload task;
- TTL, stato reservation, verifica evidenze.

## Root cause

- Il flusso finalize è una macchina a stati implicita senza stati nominati.
- Il gate di preparazione è una catena di early-return con side effect
  intrecciati alla decisione.

## Soluzione strutturale (file per file)

### A) `runtime_finalize.go`

Estrarre una pipeline di step nominati in `runtime_finalize_steps.go`:

```go
func (p *RuntimeFinalizationProcessor) loadFinalizeRequest(ctx context.Context, candidate taskgraph.RuntimeFinalizationCandidate) (*FinalizeJobRequest, string, error)
func (p *RuntimeFinalizationProcessor) applySourceCertification(ctx context.Context, candidate, req, planJSON, bindings) (plan string, patch map[string]interface{}, done bool, err error)
func (p *RuntimeFinalizationProcessor) prepareStockPool(ctx context.Context, candidate, req, planJSON, bindings) (plan string, bindings []Binding, snapshot interface{}, err error)
func (p *RuntimeFinalizationProcessor) buildAndValidatePatch(ctx context.Context, candidate, req, current, planJSON) (map[string]interface{}, error)
func (p *RuntimeFinalizationProcessor) commitOrWait(ctx context.Context, candidate, patch, req, current, planJSON) error
```

`processOne` diventa:

```go
func (p *RuntimeFinalizationProcessor) processOne(ctx context.Context, candidate taskgraph.RuntimeFinalizationCandidate) error {
    req, planJSON, err := p.loadFinalizeRequest(ctx, candidate)
    if err != nil { return p.fail(ctx, candidate, err) }
    planJSON, patch, done, err := p.applySourceCertification(ctx, candidate, req, planJSON)
    if err != nil { return p.fail(ctx, candidate, err) }
    if done { return nil }
    planJSON, bindings, snapshot, err := p.prepareStockPool(ctx, candidate, req, planJSON, req.RuntimeAssets)
    if err != nil { return p.fail(ctx, candidate, err) }
    patch, err = p.buildAndValidatePatch(ctx, candidate, req, current, planJSON)
    if err != nil { return p.fail(ctx, candidate, err) }
    return p.commitOrWait(ctx, candidate, patch, req, current, planJSON)
}
```

Nota: `current` va passato tra gli step invece di rileggerlo più volte.

### B) `preparation_gate.go`

Spezzare in tre funzioni in `preparation_gate_steps.go`:

1. `validateTaskContract(candidate) (requiresPrefetch bool, payload []byte, decision *PreparationDecision, err error)`
   — include lookup contract, decode, validate, bypass prefetch.
2. `resolveReservation(ctx, workerID, candidate, cached) (reservation, found, err)` —
   include `findReservation`, fast path no-assets, refresh e creazione.
3. `evaluateReservation(ctx, reservation, candidate) (PreparationDecision, error)` —
   include TTL, stato, verifica evidenze.

`ensurePrepared` ridotta a:

```go
func (pg *PreparationGate) ensurePrepared(...) (PreparationDecision, error) {
    if err := pg.checkArgs(workerID, candidate); err != nil { return PreparationWaiting, err }
    needs, livePayload, decision, err := pg.validateTaskContract(ctx, candidate)
    if err != nil || decision != nil { return deref(decision), err }
    res, found, err := pg.resolveReservation(ctx, workerID, candidate, cached, needs)
    if err != nil { return PreparationWaiting, err }
    if !found { return PreparationWaiting, nil }
    return pg.evaluateReservation(ctx, workerID, candidate, res)
}
```

## Test

- `runtime_finalize_steps_test.go`: per ogni step, tabella di errore e
  decisione; verificare che `p.fail` sia chiamato una sola volta.
- `preparation_gate_steps_test.go`: contract non registrato, bypass prefetch,
  no-assets, reservation scaduta, runtime_assets_pending.
- I test esistenti (`internal/handlers/server/pipeline`, `internal/grpcserver`)
  devono restare verdi senza adattamenti.

## Criteri di accettazione

- `processOne` ≤ 60 righe; `ensurePrepared` ≤ 70 righe.
- Nessuna funzione del file > 120 righe.
- Stesso comportamento verificato dai test esistenti.

## KPI

- Complessità ciclomatica stimata: `processOne` ~40 → < 15;
  `ensurePrepared` ~35 → < 12.
