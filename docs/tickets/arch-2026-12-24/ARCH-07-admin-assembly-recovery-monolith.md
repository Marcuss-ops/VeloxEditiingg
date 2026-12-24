# ARCH-07 — `ReconcileFailedAssemblyJob` monolitica e transazione manuale

**Priorità**: P1
**File**: `DataServer/internal/store/store_admin_assembly_recovery.go:56-334`

## Evidenza

La funzione (241 righe) esegue:
- normalizzazione richiesta (`:57-60`);
- apertura connessione e `BEGIN IMMEDIATE` manuale con `ROLLBACK` in defer
  (`:62-77`);
- replay idempotenza (`:78-86`);
- 8 query di validazione precondizioni (`:88-160`);
- validazione piano + emissione receipt (`:162-190`);
- confronto piano accettato (`:192-215`);
- `verifyRecoveryRequiredAssetManifest` (`:217+`);
- update stato + audit (oltre `:240`).

Rischi: dimenticare un `ROLLBACK`, difficile testare le singole regole,
duplicazione di transazioni manuali in altri file store.

## Root cause

La funzione è stata scritta come procedura unica perché il requisito di
atomicità era più semplice da garantire in linea. Non esiste un helper di
transazione condiviso né una separazione tra "eligibility" e "apply".

## Soluzione strutturale (file per file)

### 1) Helper transazionale riutilizzabile

Nuovo file `internal/store/sqlite_tx.go`:

```go
func withImmediateTx(ctx context.Context, db *sql.DB, fn func(*sql.Conn) error) (err error) {
    conn, err := db.Conn(ctx)
    if err != nil { return wrapDBInfrastructure("tx connection", err) }
    defer conn.Close()
    if _, err := conn.ExecContext(ctx, `BEGIN IMMEDIATE`); err != nil {
        return wrapDBInfrastructure("tx begin", err)
    }
    committed := false
    defer func() {
        if !committed {
            _, _ = conn.ExecContext(context.Background(), `ROLLBACK`)
        }
    }()
    if err := fn(conn); err != nil { return err }
    if _, err := conn.ExecContext(ctx, `COMMIT`); err != nil { return err }
    committed = true
    return nil
}
```

### 2) Estrarre le fasi in file `store_admin_assembly_recovery_steps.go`

- `validateAssemblyRecoveryEligibility(ctx, conn, request) (recoveryTarget, error)`
  — contiene tutte le query precondizione e ritorna una struct con
  `jobRevision`, `taskID`, `taskStatus`, `payloadJSON`, ecc.
- `validateAssemblyRecoveryPlan(ctx, conn, request, target) (planJSON, hash string, error)`
  — decodifica, valida, emette receipt, confronta piano accettato.
- `applyAssemblyRecovery(ctx, conn, request, target, planJSON, hash) (AdminAssemblyRecoveryResult, error)`
  — update tasks/jobs + audit + idempotenza.

### 3) Funzione pubblica ridotta

```go
func (s *SQLiteStore) ReconcileFailedAssemblyJob(ctx context.Context, request AdminAssemblyRecoveryRequest) (AdminAssemblyRecoveryResult, error) {
    request, err := normalizeAdminAssemblyRecoveryRequest(s, request)
    if err != nil { return AdminAssemblyRecoveryResult{}, err }
    var result AdminAssemblyRecoveryResult
    err = withImmediateTx(ctx, s.db, func(conn *sql.Conn) error {
        if prior, ok, err := replayAdminAssemblyRecovery(ctx, conn, eventID(request), request.JobID); err != nil {
            return err
        } else if ok {
            result = prior
            return nil
        }
        target, err := validateAssemblyRecoveryEligibility(ctx, conn, request)
        if err != nil { return err }
        planJSON, hash, err := validateAssemblyRecoveryPlan(ctx, conn, request, target)
        if err != nil { return err }
        result, err = applyAssemblyRecovery(ctx, conn, request, target, planJSON, hash)
        return err
    })
    return result, err
}
```

### 4) Migrare la funzione gemella

`verifyRecoveryRequiredAssetManifest` resta ma diventa chiamata da
`validateAssemblyRecoveryPlan`; nessun'altra funzione pubblica cambia firma.

## Test

- Test esistenti `store_admin_assembly_recovery_test.go` devono passare
  invariati.
- Nuovi test:
  - `TestWithImmediateTxRollsBackOnError`;
  - `TestReconcileFailedAssemblyJob_NotEligibleCases` tabellare per ogni
    precondizione (job status, revision, active tasks, siblings, attempts,
    receipt, manifest).

## Criteri di accettazione

- Funzione pubblica ≤ 40 righe; nessun `BEGIN IMMEDIATE` fuori da
  `sqlite_tx.go`.
- Comportamento identico (stessi errori sentinella).

## KPI

- Transazioni manuali duplicate: ridotte a un helper unico.
- Copertura delle precondizioni testabili singolarmente.
