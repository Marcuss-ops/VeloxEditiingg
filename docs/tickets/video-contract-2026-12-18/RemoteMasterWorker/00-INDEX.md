# Video contract — Producer 77 / Master 51 / Worker 57

Data: 2026-12-18  
Stato: audit locale del sorgente completato; nessun canary del Producer o
deploy di questa revisione ancora eseguito. Le immagini finali firmate sono
scaricate localmente: Master
`sha256:caa743d5d1c3bd194978db4908b5aa93899fe9c121b5be181575d45830b6e29e`
dal commit `25b15101` e Worker `v1.4.71`
`sha256:becc5217bf9bec34c9541f707e83e28d1a04cc3f0f33f7b8e30526f99ca36eac`
dallo stesso commit. Master 51 resta sul digest attivo precedente perché il
pin risiede in `/etc/velox-server.env` e non è stato modificato. Worker 57 è
connesso e health `HEALTHY`, ma la pianificazione resta `DRAINING`. Mancano
integrazione Producer 77, canary e prova post-deploy. La cache Worker sarà
riconciliata/ripulita soltanto dopo canary e verifica dei riferimenti, usando
il cleaner protetto del Worker.

## Obiettivo

Il Producer deve conoscere, prima del rendering, se le sorgenti e le finestre
richieste sono certificabili dal percorso stream-copy del Master/Worker. Il
Master deve firmare l'esatto piano che ha validato; il Worker deve verificare
quella prova, gli asset e il proprio output. Un esito positivo significa che
l'artefatto consegnato è lo stesso artefatto verificato.

Il flusso resta Producer 77 → Master 51 → Worker 57 → Google Drive. Il Producer
77 è un repository esterno e richiede un ticket d'integrazione separato.

## Evidenze nel codice locale

- Esiste `video.source.certify.v1`: il Worker verifica SHA-256 e dimensione,
  effettua un probe completo LibAV con conteggio frame decodificati e timestamp
  dei keyframe, rifiuta prove incomplete/incompatibili e riusa i risultati con
  chiave SHA + revisione. Il formato attuale è CFR/canonical-profile; VFR non
  viene accettato implicitamente.
- Il Master persiste i certificati per SHA-256 e revisione del profilo e li
  riusa durante FINALIZE. `POST /api/v1/assets/prewarm` può chiedere la
  certificazione video; il readback dello stato è già disponibile.
- `GET /api/v1/jobs/capabilities` espone protocollo v2 e un inventario
  strutturato dallo snapshot vivo; il certifier è incluso soltanto quando il
  worker, la sessione e l'executor sono effettivamente pronti.
- Nei handler Master configurati, un registry Worker mancante ora rifiuta i
  piani video con `VIDEO_SOURCE_CERTIFICATION_UNAVAILABLE`; l'assenza di una
  dipendenza di bootstrap non salta più il controllo della certificazione.
  Il preflight richiede anche un Worker live con l'executor di assembly; se
  manca, risponde `VIDEO_ASSEMBLY_UNAVAILABLE`.
- Il piano V2 è canonicalizzato, hashato e validato. Mantiene i campi temporali
  legacy e accetta in aggiunta `source_start_frame` + `source_frame_count`,
  vincolati al certificato CFR e ai microsecondi corrispondenti. L'adozione del
  nuovo wire da Producer 77 e l'enforcement obbligatorio restano aperti. Il
  controllo packet-copy richiede punti di accesso certificati e non tronca i
  segmenti.
- `POST /api/v1/jobs/validate` non crea job o task, ma il dry run attuale non
  verifica ancora il bundle completo certificati/capability/GOP/receipt.
- Il fast assembler esegue il probe indipendente e confronta l'output col
  piano prima della registrazione. Il helper rifiuta metadata muxer non
  verificati e riusa il risultato `ffprobe` senza ripetere il probe. Restano
  benchmark e prove di recovery/deploy dal vivo.
- Il receipt Ed25519 V1 è integrato in Master e Worker. La chiave privata è
  stata provisionata nel volume locale del Master e il relativo digest pubblico
  è stato registrato; la chiave pubblica non è ancora installata sul Worker 57
  perché il nuovo Master non è stato distribuito. Revoca individuale e prova
  live restano aperte.

## Ticket

| # | Ticket | Tema | Stato |
|---:|---|---|---|
| 1 | [Accesso e deploy](01-remote-access-deploy-recovery.md) | Accesso autorizzato, stato remoto e prova deploy | Aperto: deploy finale e prova autenticata assenti |
| 2 | [Certificazione preventiva](02-video-source-certification.md) | Obbligo Producer prima del rendering | Motore esistente; integrazione Producer e gate obbligatorio aperti |
| 3 | [Registro persistente](03-persistent-certificate-registry.md) | Identità immutabile e schema/versione della prova | Registro esistente; ownership, invalidazione e retention da pinzare |
| 4 | [Capability discovery](04-certified-capability-discovery.md) | Inventario versionato, vivo e azionabile | Implementato localmente; release e verifica live aperte |
| 5 | [Validatore frame](05-frame-window-validator.md) | Range `[start,end)`, limiti certi e GOP | Wire frame additivo verificato; migrazione Producer e enforcement obbligatorio aperti |
| 6 | [Dry run completo](06-side-effect-free-dry-run.md) | Stesso validatore del submit, senza effetti | Endpoint esistente; copertura completa di capability/receipt e Producer aperta |
| 7 | [Receipt firmato](07-signed-plan-validation-receipt.md) | Piano e prove firmati dal Master, verificati dal Worker | Codice e chiave Master pronti; provisioning Worker, revoca e prova live aperti |
| 8 | [Verifica output](08-worker-output-verification.md) | Probe indipendente prima di ASSEMBLED | Probe finale fail-closed implementato; rollout, misure e test restart aperti |
| 9 | [Canary Garlasco/Malanga](09-garlasco-malanga-canary.md) | Evidenza video reale end-to-end | Da eseguire dopo l'integrazione Producer |
| 10 | [Rollout e regressione](10-production-rollout-regression.md) | Distribuzione graduale, test negativi, rollback | Da eseguire sull'insieme dei componenti |

## Dipendenze con i ticket performance

Questi ticket completano, senza duplicarli, i contratti già tracciati in
[`perf-forensic-20261218/RemoteMasterWorker`](../../perf-forensic-20261218/RemoteMasterWorker/00-INDEX.md):

- capability discovery con M51-05;
- dry run e preflight con M51-06;
- certificazione asset, SHA e CAS con M51-02;
- range e identità sorgenti con M51-01/M51-03;
- output persistente e delivery verificata con M51-04/W57-01.

## Gate di chiusura

- Le verifiche negative precedono qualunque rendering e non mutano cache/job.
- Producer 77 non disabilita autenticazione e mantiene la stessa identità di
  piano su timeout/retry.
- Il Worker rifiuta receipt scaduti, revocati, alterati o con asset diversi.
- Output non passa ad `ASSEMBLED` prima del probe indipendente e del controllo
  dei risultati attesi.
- Garlasco 06 e Malanga 01 completano assembly e consegna Drive; soltanto allora
  i ticket canary/rollout possono essere chiusi.
- Il rilascio finale viene installato localmente sul Master 51 e via Fleet sul
  Worker 57; lo smoke quarantinato non viene aggirato.

