# ARCH-08 — Semaphores globali di processo non iniettabili

**Priorità**: P2 (stato globale condiviso, bassa frequenza di modifica)
**File**:
- `DataServer/internal/handlers/server/pipeline/status_longpoll.go:20`
- `DataServer/internal/handlers/server/pipeline/m2m_audit.go:27`

## Evidenza

```go
var statusWaiters = make(chan struct{}, 64)
var m2mRejectAuditSlots = make(chan struct{}, 32)
```

- I limiti sono costanti hard-coded, non configurabili né osservabili.
- Tutte le istanze di `Handlers` in test condividono lo stesso semaforo:
  test paralleli possono esaurire i 64 slot e produrre `status_waiter_limit`
  in modo non deterministico.
- `auditM2MReject` usa il semaforo globale senza un punto di iniezione per
  disabilitarlo nei test.

## Root cause

Le variabili sono state introdotte come guardia rapida senza passare dal
costruttore di `Handlers`.

## Soluzione strutturale (file per file)

### 1) Campi su `Handlers`

In `internal/handlers/server/pipeline/handlers.go`:

```go
type Handlers struct {
    // ...
    statusWaiterSlots  chan struct{}
    rejectAuditSlots   chan struct{}
}
```

Nel costruttore (dove viene creato `Handlers`, es. `NewHandlers`/wiring):

```go
h.statusWaiterSlots = make(chan struct{}, maxStatusWaiters)
h.rejectAuditSlots = make(chan struct{}, maxRejectAuditWrites)
```

### 2) Helper methods

`status_longpoll.go`:

```go
func (h *Handlers) acquireStatusWaiter() bool {
    if h == nil || h.statusWaiterSlots == nil { return false }
    select {
    case h.statusWaiterSlots <- struct{}{}:
        return true
    default:
        return false
    }
}
func (h *Handlers) releaseStatusWaiter() { <-h.statusWaiterSlots }
```

`m2m_audit.go`: stesso pattern per `rejectAuditSlots`, rendendo
`auditM2MReject` un metodo `func (h *Handlers) auditM2MReject(...)` oppure
passando il semaforo come parametro.

### 3) Configurabilità opzionale

Aggiungere in `config.Server` (o `config.Runtime`) i campi
`MaxStatusWaiters` e `MaxRejectAuditWrites` con default attuali (64/32) e
validazione `>= 1`. Il wiring del router li legge dalla config.

### 4) Test

- `status_longpoll_test.go`: due handler indipendenti non condividono il
  semaforo; saturazione → 429 deterministico.
- `m2m_audit_test.go`: saturazione del semaforo non blocca la risposta di
  autenticazione.

## Criteri di accettazione

- `grep -rn "var statusWaiters\|var m2mRejectAuditSlots"` → 0 risultati.
- Test pipeline stabili con `-count=10 -parallel`.
- Default di produzione invariato (64/32).

## KPI

- Variabili globali mutabili: 2 → 0.
- Test deterministici: nessun timeout da contesa di semaforo condiviso.
