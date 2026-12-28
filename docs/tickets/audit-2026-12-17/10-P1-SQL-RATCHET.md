# VX-10 | P1 — Riportare verde il ratchet SQL senza eccezioni nuove

**Stato:** OPEN — remediation proposta, non implementata. **Baseline:** `6bee2829`. Scope e gate: [indice](00-INDEX.md).

## Evidenza
Ticket remediation 10/12 registra make verify rosso: 2 violazioni assetreconcile_probe.go, 10 assetreconcile.go. `scripts/ci/ratchet-sql.sh` e check-architecture.sh vietano aumento SQL fuori internal/store. CI GitHub su HEAD risulta green nei workflow esaminati; non ho eseguito make verify, quindi riprodurre prima di assumere violazione ancora presente.
## Implementazione
1. Checkout pulito su HEAD, registrare go version e `bash scripts/ci/ratchet-sql.sh`, `make verify` con exit code, output e baseline. Se tutto verde chiudere con prova e verificare CI/locale parità.
2. Se confermato, inventariare query/exec/transaction nei due file, semantica errori, rows affected, isolation e ownership. Spostare SQL in repository tipizzato sotto internal/store, preferendo asset_storage_reconciliation.go e seam esistenti; dominio riceve interface typed e DTO, non *sql.DB/*sql.Tx.
3. Preservare atomicità multi-step usando unit-of-work/transaction boundary del repo, context cancellation e CAS; nessun SQL mascherato, baseline bump o skip. Aggiungere store integration tests e fake repo tests sul dominio, race per repair/GC (VX-09).
4. Eseguire ratchet e make verify, all Go vet/build/test; aggiungere enforcement CI equivalente se make verify non coperto dai workflow esistenti, spiegare differenze. Modifiche in commit separato con behavior parity.
## DoD
Zero nuove violazioni, riduzione delle 12 se ancora presenti; query semantics e migration compatibili, gate green con log. Se rimuove exported symbols eseguire scripts/ci/pre-removal-verify.sh secondo AGENTS.md. Rollback commit isolato se regressione, senza abbassare il ratchet.
