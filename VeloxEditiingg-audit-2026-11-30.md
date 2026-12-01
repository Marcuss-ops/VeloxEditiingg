# Audit tecnico e prestazionale — stato follow-up

Aggiornamento: 2026-12-01, fino al commit `95af0ac4`.
Ticket: [#44](https://github.com/Marcuss-ops/VeloxEditiingg/issues/44).

Questo report registra lo stato verificato dei follow-up e separa i fix
pubblicati dalle misure o verifiche ancora necessarie. “Parziale” significa
che il fix indicato è atterrato, ma il criterio originario non è ancora
soddisfatto per intero.

| Finding | Stato | Evidenza verificata | Passo residuo |
| --- | --- | --- | --- |
| F07 — fatti audit nell’outbox | **Chiuso** | `2939a426` rifiuta inserimenti dispatch dal writer generico; `c213830a` usa `outbox.InsertAuditTx` nella recovery; `4590c217` aggiunge la migrazione 186 che impedisce ai tre eventi audit-only di tornare PENDING/PROCESSING e richiede `processed_at` per PROCESSED. `go test ./internal/store/migrations ./internal/completion` passa. L’inventario corrente ha trovato producer runtime nei percorsi completion/artifacts e nessun altro INSERT SQL di produzione per questi eventi. | Nessuno per F07. La fault-injection mux E2E di F08 non è stata aggiunta: i test producer/reconciler e il vincolo DB coprono il rischio osservato; rivalutare solo se emerge un seam reale o un nuovo failure mode. |
| F08 — fault-injection mux | **Parziale / non giustificato** | F07 ha chiuso il difetto concreto di reinserimento in coda. Non è emerso un seam naturale per il test mux E2E. | Non introdurre seam artificiale. Riaprire se il test può attraversare il mux di produzione o se emerge un rischio residuo concreto. |
| F09 — identità profili/executor | **Parziale** | `da564b95` centralizza placement e retry dell’assembly su `contract.VideoAssemblyCopyExecutorID`, incluso il parametro SQL; gli ID persistiti non sono stati riscritti. | Completare l’inventario/pin di rollout e confermare la compatibilità dei mapping LibAV specifici. Owner: pipeline/worker. |
| F11 — risorse media | **Parziale** | `930e1c3b` rimuove il pending record dopo il successo. I benchmark in `docs/benchmarks/architecture-audit-2026-11-27.md` misurano il percorso copy-only e SQLite; non forniscono una misura rappresentativa di FD/memoria per tutti i workload media. | Misurare FD, memoria e tempi su workload rappresentativi prima di cambiare normalizzazione/lookup per-path. Owner: worker/media runtime. |
| F12 — copie/path per segmento | **Chiuso** | Il percorso `validateBindings` verifica ogni dichiarazione/asset una volta, poi controlla i riferimenti dei segmenti via mappa; `marshalCopyOnlyWire` materializza la mappa path una volta dai binding. Nessuna copia di file o ri-hash per segmento. `6656b12c` aggiunge il benchmark di validazione per 194 segmenti che riusano un prepared asset, coerente con la dimensione osservata nei render production: 157.914–162.556 µs/op, 480 B/op, 2 allocazioni/op (cinque run da 2 s). Il test package passa. | Nessuno; non cambiare layout/ownership per questo percorso senza un nuovo profilo che indichi un hotspot. |
| F13 — parsing JSON/envelope | **Parziale** | `b754784f` aggiunge decodifica `\\uXXXX` e surrogate UTF-8 nel parser nativo; i test controllano key/path Unicode, surrogate pair e rifiuto di surrogate isolati. `8f274f72` aggiunge `BenchmarkDecodeCompiledRenderPlanV2Payload`, che misura l’intero confine worker (hash envelope, strict decode, semantic e canonical validation): 36,2–39,0 µs/op, 11.183–11.186 B/op, 71 allocazioni/op su Haswell amd64, cinque run da 2 s. Non emerge un costo tale da giustificare un refactor senza prova di parse ripetuti per richiesta. | Completare la matrice di parità del parser C++ rispetto al JSON canonico prodotto dal worker Go, includendo duplicate key, escapes e tipi numerici. Owner: native bindings/worker. |
| F14 — envelope non-V2 | **Chiuso** | Il contratto condiviso tratta l’assenza di entrambi i campi V2 come payload legacy (`nil, nil`) e rifiuta envelope V2 parziali/malformati. `312a3b67` aggiunge test ai due consumer V2-only: asset resolution richiede un piano (tranne il contratto distinto source-certificate) e il copy executor rifiuta il payload legacy prima del rendering. Il parser native `parseRenderPlan` accetta V1 solo nel percorso legacy esplicito, separato dal `CompiledRenderPlanV2` copy-only. | Nessuno; mantenere distinti i due ingressi legacy V1 e V2. |
| F15 — allocazioni request/header | **Chiuso, nessun hotspot da ottimizzare** | `67306dcd` aggiunge `BenchmarkGetProtectedAssetsRequestHeaders`, che esercita il GET usato dal poller di produzione, con bearer token e `X-Worker-ID`, tramite `http.Client` reale e RoundTripper sintetico per escludere la latenza di rete. Cinque run da 2 s: 9,9–11,8 µs/op, 4.648 B/op, 55 allocazioni/op. Il percorso è polling periodico/data-plane, non per-frame; la misura non giustifica un refactor di URL/header. `go test ./pkg/api` passa. | Nessuno. Rivalutare solo se il profilo live attribuisce una quota materiale al poller o se la frequenza cambia. Owner: worker transport. |
| F16 — dispatch progress/control | **Parziale** | `b0267d2a` aggiunge deadline di 5 s, rimuove il mutex usato solo dal sender e separa i log di attesa slot/durata `stream.Send`; test worker/transport verdi secondo il ticket. | Misurare sotto carico e verificare rinnovi/reconnect. Owner: worker transport. |
| F17 — wiring AVFrame | **Chiuso, wiring produttivo confermato** | Con `VELOX_ENABLE_LIBAV`, `render_engine_timeline.cpp` seleziona `useNativeTranscode` per segmenti video che non richiedono il percorso editorial/FFmpeg; costruisce `FramePipelineConfig` e chiama `media::renderFrames` direttamente. Percorsi con audio, hold-last-frame, slow-zoom o senza LibAV restano su FFmpeg. `test_frame_pipeline.cpp` esercita decode, pool AVFrame, encode, trim, pool piccolo e fallimenti; `bash scripts/ci/check-mixed-render-gate.sh` passa con `-DVELOX_ENABLE_LIBAV=ON`. Il blocco sidecar `frame_pipeline` proietta le metriche nel worker. Non è emerso un wiring parallelo incoerente da rimuovere. | Nessuno; mantenere i due percorsi separati secondo i requisiti del segmento. Owner: native video engine. |
| F18 — ownership SQL media | **Parziale** | `90e14e46`, `683ba011`, `9d857d5e` spostano facet, letture e lista/ricerca nei metodi tipizzati dello store; `media_m2m.go` non esegue più SQL/`DB()`. `311addc4` rimuove il tipo concreto `*sql.Tx` dal contratto `DeliveryPlanResolver` a favore di `storecore.DBTX` e nasconde al handler il sentinel `sql.ErrNoRows` dietro `store.IsNoRows`. | Proseguire l’inventario dei bypass SQL e valutare ogni eccezione residua in base all’ownership reale, senza spostare query da package repository canonici per soddisfare soltanto il ratchet. Owner: store/data ownership. |
| F19 — registry e gate | **Chiuso** | Inventario runtime: `buildPersistence` crea una sola `outbox.ProductionRegistry`, conservata in `persistenceDeps` e passata da `buildAssets` al dispatcher; le factory di sottosistema vengono materializzate dalla stessa factory canonica. `buildWorkers` crea `workersreg.Registry` e la passa a update/lifecycle handlers; `buildModules` crea la resolver registry e la inietta in `AssetService`, poi crea la delivery registry e la passa al delivery runner. `TestBundleRebuildHandler_WiredIntoProductionRegistry` verifica in subprocess un handler della factory init-time nella registry di produzione. `go test ./cmd/server ./internal/handlers/remote/workers ./internal/outbox` e `go test ./internal/assets ./internal/deliveries ./internal/workers` passano sui consumer e sulle semantiche runtime; `scripts/ci/check-registry.sh` passa come controllo strutturale dei factory call, non come prova runtime. | Nessuno. Conservare sia il controllo strutturale sia i test runtime dei consumer. Owner: bootstrap/governance. |
| F20 — eccezioni/allowlist | **Parziale** | `d9fc1fcc` corregge `check-no-legacy-assets-cache.sh`: il gate scansiona il Git tree ed esclude solo path esatti; prima costruiva esclusioni inutilizzate e filtrava per basename. `311addc4` rigenera il baseline SQL dopo review: rimuove due file pipeline eliminati e una entry a zero, aggiorna i conteggi ridotti e registra `deliverystore/job_delivery_tx.go` come writer transazionale nel package repository. `ratchet-sql.sh` passa. | Completare l’inventario degli altri ratchet/allowlist e aggiungere razionale/owner per le eccezioni permanenti ancora distribuite. Owner: CI/governance + store owners. |
| F21 — architettura legacy | **Parziale** | I caller di `completion.NewReconcileSupervisor`, `Run` e `CompletionStore.ScanCompletionCandidates` risultano test-only; il bootstrap usa `reconcile.RunPeriodically` con `BuildReconciliationRegistry`. È però ancora referenziata la telemetria del vecchio supervisor in `alerts/spec-4-reconcile-deadline.yml` e `docs/metrics-catalog.md`. | Migrare alert/catalogo ai contatori del reconciler attivo; poi rivalutare rimozione e passare `scripts/ci/pre-removal-verify.sh`. Owner: reconciliation/observability. |

## Decisione

Il ticket di triage può essere chiuso con i residui tecnici esplicitamente
tracciati qui: F07, F12, F14, F15, F17 e F19 sono chiusi; F08 è parziale e
non giustificato senza un seam naturale o un nuovo rischio; F09, F11, F13,
F16, F18, F20 e F21 restano parziali con passo concreto e owner indicati.
La chiusura del ticket non dichiara completati questi follow-up parziali.
Il full-module gate è passato su `311addc4` (`go vet ./...`, `go build ./...`,
`go test -count=1 ./...`) e `scripts/ci/ratchet-sql.sh` passa; le verifiche
mirate successive sono annotate nelle righe interessate. Qualunque successiva
rimozione di helper o simboli esportati deve passare nuovamente il gate
full-module prima del push, come richiesto da `AGENTS.md`.

## Addendum — Producer ↔ Master ↔ Remote Worker (2026-12-01)

Verificato sul codice e sui test dopo i commit Master `d3e36e81` e `9fad4d91`
e i commit Producer `f4669ec1e` e `59d8fe457`. I ticket aperti sono stati
ricontrollati via GitHub il 2026-12-01; nessuna issue risulta creata oggi.

| Area | Stato | Evidenza | Criterio ancora necessario |
| --- | --- | --- | --- |
| Receipt/consegna Drive | **Parziale: codice integrato, deploy non configurato/certificato** | Il Master espone URL Drive, file ID, SHA-256, dimensione e `delivery_status` solo dopo delivery verificata. Il Producer invia `delivery_plan` con il solo `destination_id`, attende `delivery_status=SUCCEEDED` e salta download/upload del file finale quando la receipt è verificata. OAuth/credenziali restano nel servizio Drive del Master; non vanno nel payload. `VELOX_FINAL_JOB_DRIVE_DESTINATION_ID` è vuota per default e non è stata trovata nei file di deploy del Producer. | Registrare/configurare una destinazione Drive valida sul Master, valorizzare l'ID opaco nel deployment Producer e verificare live receipt, hash e zero byte MP4 scaricati/ricaricati. Nessun token Instagram/Google nel payload. |
| Queue telemetry/prefetch | **Fix sorgente pubblicato; evidenza produzione mancante** | `d3e36e81` limita la proiezione al FutureAssetPlan e task correnti, filtra progress storico, rende espliciti kind/state ignoti e separa dimensione da byte rete/cache/duplicati. `a6a8f898` normalizza alias `asset_id`/`asset_key`/SHA-256 anche quando il digest arriva solo dal progress, conserva i byte di trasferimenti duplicati e lega eventi/progressi al task del piano attivo anche prima che esista un attempt. Le regressioni coprono alias identiche, trasferimenti duplicati e contaminazione dal task precedente; la suite pipeline passa. | Confrontare i contatori con trace reali, verificare che i job terminali siano stabili e zero entry ambigue nei job multilingua. |
| CAS tra job/lingue | **Architettura predisposta; cache live non certificata** | Worker usa blob SHA-256 e `assetCacheDir` ricavata da cache/state/work dir; compose prevede mount persistente dello state. Nessun accesso Docker/SSH al worker 57 in questo follow-up, quindi mount effettivo, spazio, eviction e identità tra le 10 lingue non sono osservati. | Misurare cold/warm e asset invarianti su 2→5→10 lingue, con conteggi eviction e byte riutilizzati sul worker realmente deployato. |
| PREPARE/FINALIZE | **Codice presente; capability non certificata live** | Master annuncia `overlay_projection_finalize` solo con dipendenze wired e worker connesso compatibile; Producer controlla capability prima del PREPARE split. Il toggle Producer rimane opt-in. | Verificare capability live e testare reservation, prefetch anticipato, replay, timeout, restart e cancellazione prima di abilitare il toggle in produzione. |
| `worker_timing` | **Semantica null/zero corretta nel codice** | `d3e36e81` ha reso nullable la proiezione delle fasi principali. Il follow-up `b5b75343` corregge anche i campi derivati da colonne legacy `NOT NULL DEFAULT 0`: una riga di metriche senza eventi non basta più per affermare che download/mux/frame siano stati misurati; eventi a durata zero e packet-copy certificato restano zeri espliciti. La regressione esercita entrambi i casi; il package pipeline passa. Producer conserva la distinzione nella receipt. | Confrontare le fasi applicabili con trace live per copy-only, mixed e transcode; non dichiarare completezza telemetrica dal solo schema. |
| Remote cancellation | **Propagazione persistente implementata; E2E non certificata** | `9fad4d91` persiste il cancel e accoda `cancel_job` al worker dell'ultimo tentativo, con riconciliazione se il job è già terminalmente cancellato; test di store/worker passano. | Cancellare un render attivo live, osservare ACK/termination del subprocess, rilascio risorse e nessun task orfano dopo reconnect. |
| Stock/background | **Parziale: alias 01 recuperabile, plate 02–04/06 da ripristinare, E2E aperta** | Producer `01f4ba7c0` riprova un alias editoriale soltanto su 404 Drive tipizzato e soltanto con un altro asset registrato con lo stesso SHA atteso; la materializzazione canonica verifica ancora i byte e il resolver mantiene l'alias pubblico richiesto. I test audio mirati passano. La verifica metadata del Drive collegato ha restituito 404 per gli ID registrati di `01–04` e `06`; `05` è accessibile (titolo `Pale-Olive.mp4`, video/mp4, 3.105.669 byte), ma non ne sono stati scaricati i byte per verificare indipendentemente lo SHA. Il codice registra `01` e `05` con lo stesso SHA. | Fornire/restaurare riferimenti validi e contenuti con hash certificato per `02–04` e `06`; verificare il contenuto effettivo di `05`; testare keyframe/profilo/packet-copy e certificare output audio-video sui casi lunghi. `background.mode=none` resta una scelta esplicita, non un fallback silenzioso. |

### Stato issue GitHub

- [#42](https://github.com/Marcuss-ops/VeloxEditiingg/issues/42) è stato
  chiuso il 2026-12-01: `runtime_finalize.go` è 459 LOC; il test pipeline
  passa (43,7 s) e `scripts/ci/check-loc-thresholds.sh` passa. Il primo run LOC
  includeva un Markdown locale non tracciato, escluso temporaneamente e
  ripristinato intatto durante la verifica.
- [#40](https://github.com/Marcuss-ops/VeloxEditiingg/issues/40) resta aperto
  soltanto per l'evidenza HTTP status/`Content-Range` su sorgente immutabile;
  non è stata acquisita nuova evidenza di rete.
- [#37](https://github.com/Marcuss-ops/VeloxEditiingg/issues/37) resta aperto
  per benchmark di throughput, costo per video e confronto misurato storage/
  capacità; il codice aggiornato non sostituisce queste misure.
- [#8](https://github.com/Marcuss-ops/VeloxEditiingg/issues/8) è un workstream
  legacy generale e non è chiudibile sulla base di questo follow-up.

I test mirati Master e Producer per le modifiche sopra passano. `make
verify-fast` passa nel Producer; `make verify-main` e `make verify-agent`
restano limitati da failure preesistenti di ambiente/fixture non appartenenti
ai package modificati (media fixture mancante, `libcuda.so.1` e `mediasampler`).
Una richiesta HTTP GET di sola lettura al Master `51.91.11.36:8000` del
2026-12-01 ha restituito `403 public access forbidden` con indicazione che il
Master è raggiungibile solo dalla rete privata InstaEdit/VPN o da IP autorizzati;
non è stato tentato alcun bypass. Non sono stati eseguiti deployment, query al
worker, accessi VPN o benchmark 2→5→10; il goal tecnico rimane aperto fino alle
verifiche elencate e all’accesso autorizzato alla rete privata.
