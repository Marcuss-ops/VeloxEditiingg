# Architecture & Maintainability Audit — 2026-12-24

Audit read-only su `DataServer/` ispirato alla checklist di fragilità
architetturale, hotspot (churn × complessità), duplicazione semantica e
violazioni SSOT. Ogni ticket è fattuale (file, funzione, righe) e contiene
il piano di refactoring file-per-file con snippet, test e criteri di
accettazione.

## Indice

| ID | Problema | Priorità | File principali |
|----|----------|----------|------------------|
| [ARCH-01](ARCH-01-enqueue-persistence-god-function.md) | `GetSubmittedJob` è una funzione di 437 righe con 7 responsabilità | P0 | `internal/handlers/server/pipeline/enqueue_persistence.go` |
| [ARCH-02](ARCH-02-placement-offer-god-function.md) | `sendPushTaskOffer` 240 righe: selezione, fencing, claim, offerta | P0 | `internal/grpcserver/handler_placement.go` |
| [ARCH-03](ARCH-03-bootstrap-modules-shotgun-surgery.md) | `buildModules` 237 righe, composizione monolitica | P0 | `cmd/server/bootstrap_modules.go` |
| [ARCH-04](ARCH-04-direct-sql-boundary-leak.md) | SQL diretto in handler di dominio (pipeline) | P1 | `internal/handlers/server/pipeline/social_direct_publication_store.go` |
| [ARCH-05](ARCH-05-plan-presence-duplication.md) | `compiledRenderPlanV2Present` duplicato e logica piano sparsa | P1 | `internal/jobs/enqueue/normalize_core.go`, `shared/contract` |
| [ARCH-06](ARCH-06-finalize-and-prep-gate-complexity.md) | `processOne` 137 righe e `ensurePrepared` 196 righe | P1 | `runtime_finalize.go`, `preparation_gate.go` |
| [ARCH-07](ARCH-07-admin-assembly-recovery-monolith.md) | `ReconcileFailedAssemblyJob` 241 righe + transazione manuale | P1 | `internal/store/store_admin_assembly_recovery.go` |
| [ARCH-08](ARCH-08-global-semaphores.md) | Semaphores globali di processo non iniettabili | P2 | `status_longpoll.go`, `m2m_audit.go` |

## Metodo

- **Hotspot**: churn `git log --since=2026-06-01` × dimensione file.
- **Evidenza**: funzioni misurate con parser su `func` (righe reali).
- **Regola**: nessun ticket modifica il comportamento; ogni step mantiene
  il contratto HTTP/gRPC e i test esistenti verdi.
