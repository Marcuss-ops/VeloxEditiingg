# VX-06 | P1 — Policy SSRF e autorizzazione locator nel prewarm

**Stato:** OPEN — remediation proposta, non implementata. **Baseline:** `6bee2829`. Scope e gate: [indice](00-INDEX.md).

## Evidenza e limite
`pipeline/asset_prewarm.go` e worker_claim_prewarm.go controllano scheme HTTPS e host non vuoto; worker registra locator e lo passa al downloader. Submit normale usa ValidateAllExternalURLs in pipeline/ssrf_url.go. Non ho dimostrato raggiungibilità di una rete privata: eventuali difese nel transport/bridge vanno tracciate. Il ticket riguarda parità fail-closed e test, non un exploit confermato.
## Implementazione
1. Mappare tutti i percorsi source_uri: API -> transport -> rememberSourceLocator -> downloader/cache -> bridge/redirect; censire policy esistenti, egress e ownership. Preferire locator Drive/asset registry autorizzato; chiarire se entrambi i locator sono permessi e quale è autorevole. Verificare scope, workspace e worker eligibility.
2. Riutilizzare la policy centralizzata URL dell'intake, senza seconda allowlist divergente; validare prima di dispatch, con context timeout. Rifiutare credenziali URL, schemi non HTTPS, host/porte non ammessi, risoluzioni IP non pubbliche e destinazioni riservate. Non affidarsi al solo parse. Worker/bridge valida al momento del dial e a ogni redirect, senza DNS TOCTOU; conservare TLS SNI e verifica certificato. Egress allowlist come difesa aggiuntiva; non disabilitare controlli per signed URL legittimi.
3. Non inserire URL raw nei log, metrics o status; redigere query/credentials. Limitare redirect, timeout, size e streaming bytes rispetto alla size dichiarata. Correlare eventi con request owner (VX-02).
## Test/DoD
Fixture locali e resolver finto per host ammesso, private/reserved, redirect disallowed, cambio DNS, URL con userinfo, malformed URL, size overrun; nessun contatto verso destinazioni vietate, nessun dispatch su input rigettato. Verificare Drive e HTTPS autorizzati ancora funzionanti. Se i controlli downstream già coprono tutti i casi, riusare test ed esplicitare policy senza duplicare codice. Nessuna prova su host di produzione; test isolati.
