# VX-09 | P1 — Riconciliazione missing asset e retention sicura

**Stato:** OPEN — remediation proposta, non implementata. **Baseline:** `6bee2829`. Scope e gate: [indice](00-INDEX.md).

## Evidenza
Report: probe missing=7, 843 QUARANTINED, 8362 DELETED. Questi sono conteggi, non prova che tutti siano errori o recuperabili. `internal/store/asset_storage_reconciliation.go` e `internal/assetreconcile` sono seam da riusare; VX-10 tratta accoppiamento SQL separatamente.
## Implementazione
1. In ambiente autorizzato acquisire snapshot consistente read-only del report reconcile e dei 7 ID con status, storage key, expected digest/size, locator, timestamp, riferimenti attivi a job/reservation/certificate. Distinguere registry READY ma blob missing, staging in-flight, tombstone DELETED legittimo, quarantine, orphan blob, stale metadata; verificare mount/storage availability prima di classificare massivamente.
2. Definire repair planner dry-run con typed reason e remediation per item. Per sorgente recuperabile scaricare su staging via resolver canonico, verificare digest/size, promuovere atomico e CAS record state; se bytes diversi registrare nuova identità (VX-03), non riscrivere SHA vecchia. Se irreparabile quarantine con reason, non rendere READY e non cancellare riferimenti.
3. Proteggere race con active references/pins/leases, grace period, lock/CAS e audit event idempotente. GC conserva tombstone/metadata secondo retention esplicita; nessuna purge dei 843/8362 in massa. Limitare scans/repair per tick con cursor/timeout, rate e storage budget. Fornire report per operator e metriche backlog/age.
4. Canary dry-run -> approvazione operatore -> repair di uno -> verifica hash e job di prova -> estensione batch limitata. Backup/test restore prima di migrazioni o operazioni irreversibili; rollback disabilita repair senza cancellare blob validi.
## Test/DoD
Fixture missing, corrupt, orphan, deleted legitimate, source stale, active pin, concurrent GC, mount outage, restart mid-repair. Ripetere reconcile due volte: idempotente e zero falsi READY. I 7 sono risolti o esplicitamente classificati con owner/next action; missing READY non spiegati=0 sul canary. Non dichiarare recupero senza esito live.
