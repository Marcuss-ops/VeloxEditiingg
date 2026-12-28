# VX-12 | P2 — Completare evidenze enforce canary senza duplicare rollout

**Stato:** OPEN — remediation proposta, non implementata. **Baseline:** `6bee2829`. Scope e gate: [indice](00-INDEX.md).

## Evidenza
Ticket 2026-12-10-master-worker-remediation-todo.md ha enforce canary ancora aperto (1/3); report 17/12 descrive 3 rename success il 16/12, 0 fallback nella finestra 1–16/12 e Master/Worker healthy. Mancano correlazione job/artifact e journal puntuale; non spuntare checkbox sulla sola base del report.
## Implementazione
1. Operatore sul Master locale (no SSH verso se stesso): leggere /health /ready, versione/commit/digest, config effettiva enforce e worker identity/digest; acquisire finestra UTC precisa e journal filtrato (redatto). Non cambiare config né creare job senza autorizzazione.
2. Correlare almeno tre job reali SUCCEEDED post-cutover con artifact READY, size, integrity evidence, rename=success, delivery receipt se prevista e zero fallback per medesimo intervallo; escludere job contract invalidi e distinguere shadow. Verificare spazio/staging e nessun active job anomalo; record date/IDs/digests in ticket precedente, non in segreti.
3. Se evidenza sufficiente, aggiornare il ticket originale a 3/3 e linkare questo; altrimenti indicare missing evidence e ripetere canary autorizzato su workload rappresentativo (piccolo/grande). Fail criterion: artifact integrity failure, rename fallback inatteso, health regressione; stop e rollback a shadow tramite procedura canonica approvata. Nessun deploy per sola chiusura doc.
## DoD
Tre evidenze complete correlate, zero fallback, health/ready e worker sync confermati, ticket originale aggiornato con finestra e approvatore. Se mancanti lasciare aperto. Nightly smoke è invece già tracciato in audit-2026-12-16/01-P1-NIGHTLY-SMOKE.md: non duplicare; completare secret/endpoint configurati e smoke reale autenticato con autorizzazione.
