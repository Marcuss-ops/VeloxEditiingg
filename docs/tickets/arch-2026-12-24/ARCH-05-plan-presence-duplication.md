# ARCH-05 — `compiledRenderPlanV2Present` duplicata e logica piano sparsa

**Priorità**: P1 (semantic duplication / SSOT violation)
**File**: `DataServer/internal/jobs/enqueue/normalize_core.go:81-89`

## Evidenza

- `compiledRenderPlanV2Present` è implementata dentro `enqueue` guardando due
  chiavi JSON (`PayloadKeyCompiledRenderPlanJSON`, `PayloadKeyCompiledRenderPlanSHA`).
- Altri punti del repository (contract, pipeline, store) verificano la presenza
  del piano con controlli propri (`_, hasJSON := ...` in
  `shared/contract/compiled_render_plan_v2_validation.go:220`).
- Rischio Semantic Drift: se il contratto aggiunge un campo opzionale o cambia
  la regola di presenza, `enqueue` e `contract` possono divergere.
- Esistono inoltre due entry point di normalizzazione:
  `normalizeSceneVideoPayload` (wrapper) e `normalizeSceneVideoPayloadContext`,
  con `NormalizeSceneVideoPayload` esportata in `canonical_normalizer.go`:
  tre nomi per un solo percorso.

## Root cause

- La regola di dominio "il payload contiene un piano V2 valido" appartiene al
  package `contract`, ma è stata reimplementata nel package `enqueue`.
- Gli wrapper nascono per esigenze di test e non sono stati consolidati.

## Soluzione strutturale (file per file)

### 1) Esportare la regola una volta in `shared/contract`

In `shared/contract/compiled_render_plan_v2_validation.go` aggiungere:

```go
// CompiledRenderPlanV2Present reports whether the raw payload declares the
// canonical compiled plan envelope. Single source of truth for every package.
func CompiledRenderPlanV2Present(raw map[string]interface{}) bool {
    if raw == nil { return false }
    _, hasJSON := raw[PayloadKeyCompiledRenderPlanJSON]
    _, hasSHA := raw[PayloadKeyCompiledRenderPlanSHA]
    return hasJSON || hasSHA
}
```

E, dove esiste `DecodeCompiledRenderPlanV2Payload`, riusare la stessa regola.

### 2) Eliminare la copia locale in `enqueue`

- `internal/jobs/enqueue/normalize_core.go`: rimuovere `compiledRenderPlanV2Present`
  e sostituire le chiamate con `contract.CompiledRenderPlanV2Present`.
- `internal/jobs/enqueue/enqueue_pipeline.go:23`: stessa sostituzione.

### 3) Consolidare i wrapper di normalizzazione

- `normalize_core.go`: rendere `normalizeSceneVideoPayloadContext` l'unica
  implementazione.
- Rimuovere il wrapper `normalizeSceneVideoPayload` se non usato da
  `enqueue_phases.go` (verificare con grep).
- `canonical_normalizer.go` resta l'unico export:
  ```go
  func NormalizeSceneVideoPayload(payload map[string]interface{}) (map[string]interface{}, error) {
      return normalizeSceneVideoPayloadContext(context.Background(), payload)
  }
  ```

### 4) Test di non-divergenza

Nuovo test in `shared/contract/compiled_render_plan_v2_presence_test.go`:

```go
func TestCompiledRenderPlanV2Present(t *testing.T) {
    // nil, empty, only json, only sha, both, unrelated key
}
```

E in `enqueue` un test che passa un payload con solo JSON e verifica che
l'errore sia lo stesso del contract (nessuna regola locale).

## Criteri di accettazione

- Esiste una sola definizione di "plan present" nel repository:
  `grep -rn "compiledRenderPlanV2Present" DataServer` → 0 risultati.
- `go test ./internal/jobs/enqueue/ ./shared/contract/` verde.
- Nessun wrapper morto: `go vet`/`staticcheck` puliti.

## KPI

- Definizioni duplicate: 2 → 1.
- Punti di validazione del piano: concentrati nel package `contract`.
