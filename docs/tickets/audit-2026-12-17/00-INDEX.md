# Audit strutturale VeloxEditiingg — 2026-12-17

**Stato:** ticket aperti, non fix. Snapshot GitHub `6bee2829c6cc43eb5bfa3df9701a3ce3c6fa653a` (main, 16 dicembre 2026). Scope esclusivo repository piccola Master/Worker; Producer 77 e repo storica esclusi. Analisi statica mirata, non audit esaustivo. Report operativo fornito dall'operatore: 117 successi / 13 falliti / 6 cancellati 7g, 7 asset / 4 certificazione / 2 range; 10% failed sui terminali non cancellati. Non ho accesso a DB/journal/checkout live né eseguito build/test/deploy; verificare baseline prima di implementare. Non attribuire tutti i fallimenti a una singola causa.

## Backlog
- [ ] [VX-01 | P0 — Gate canonico asset prima dell'ammissione](01-P0-ASSET-ADMISSION.md)
- [ ] [VX-02 | P0 — Prewarm persistente, idempotente e interrogabile](02-P0-PREWARM-READBACK.md)
- [ ] [VX-03 | P0 — Coerenza catalogo Drive, blob e certificato](03-P0-IMMUTABLE-SOURCE-IDENTITY.md)
- [ ] [VX-04 | P0 — Validazione range contro metadata autorevoli](04-P0-PLAN-RANGE.md)
- [ ] [VX-05 | P1 — Backpressure globale prewarm, non solo semaforo](05-P1-PREWARM-BACKPRESSURE.md)
- [ ] [VX-06 | P1 — Policy SSRF e autorizzazione locator nel prewarm](06-P1-PREWARM-URL-POLICY.md)
- [ ] [VX-07 | P1 — Lista job amministrativa paginata](07-P1-ADMIN-JOB-LIST.md)
- [ ] [VX-08 | P1 — Metriche failure e alerting a categorie](08-P1-FAILURE-OBSERVABILITY.md)
- [ ] [VX-09 | P1 — Riconciliazione missing asset e retention sicura](09-P1-ASSET-RECONCILIATION.md)
- [ ] [VX-10 | P1 — Riportare verde il ratchet SQL senza eccezioni nuove](10-P1-SQL-RATCHET.md)
- [ ] [VX-11 | P2 — Escludere transcript e prevenire commit accidentali](11-P2-SESSION-HYGIENE.md)
- [ ] [VX-12 | P2 — Completare evidenze enforce canary senza duplicare rollout](12-P2-PRODUCTION-CANARY.md)

## Ordine e dipendenze
- Prima riprodurre fixture VX-01/03/04 e baseline p95/intent. VX-04 con metadata autorevoli dipende da VX-01/03. VX-02 richiede integrazione VX-05/06 prima di esposizione enforce. VX-07/08 in parallelo per misurare il rollout.
- VX-09 e VX-10 condividono storage seam, coordinare per evitare doppie modifiche; VX-11 indipendente; VX-12 operatore, non cambio codice.
- Nightly smoke già aperto: [ticket esistente](../audit-2026-12-16/01-P1-NIGHTLY-SMOKE.md). Run fallito 16/12 su 761a7a33: https://github.com/Marcuss-ops/VeloxEditiingg/actions/runs/49819322706 ; HEAD 6bee2829 contiene fix preflight locale; non chiudere finché smoke reale verde. CI su HEAD https://github.com/Marcuss-ops/VeloxEditiingg/actions/runs/49838595399 success; non equivale a verifica live.
## Gate comune per chi implementa
1. Leggere AGENTS.md, ADR e ticket preesistenti; confermare snapshot, fare branch separato e fixture redatte. Non usare la repo storica. Non modificare Producer o prod da questo audit.
2. Test mirati + go vet/build/test -count=1 ./... in DataServer e worker-agent-go; shared se contratto cambia. make verify, race sui path concorrenti, OpenAPI/contract/capability/typed metrics guards; pre-removal script se applicabile. Annotare comandi, exit code e regressioni preesistenti; non dichiarare PASS senza run.
3. Migrazioni additive con test upgrade/rollback compatibile; build immagini firmate e deploy tramite procedure canoniche solo dopo autorizzazione, shadow e canary controllato. Monitorare health, digest, failure/rejections, queue, p95 e success per intent; rollback al comportamento precedente senza disabilitare integrità.
4. Chiudere solo dopo evidence commit/test/canary e handoff esterno se richiesto. Una riduzione FAILED da sola non prova meno fallimenti utente; misurare completion per intent e time-to-feedback. Target numerici nei ticket sono proposte da tarare, non SLA misurati.
