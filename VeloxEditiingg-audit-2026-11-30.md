# Audit tecnico e prestazionale — stato follow-up

Aggiornamento: 2026-12-01, fino al commit `8f274f72`.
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
| F12 — copie/path per segmento | **Aperto, evidenza insufficiente** | Il ticket non registra un fix o una misura conclusiva. | Tracciare copie e risoluzioni per segmento su workload rappresentativo; cambiare ownership/layout solo con misura e test di correttezza. Owner: worker/data plane. |
| F13 — parsing JSON/envelope | **Parziale** | `b754784f` aggiunge decodifica `\\uXXXX` e surrogate UTF-8 nel parser nativo; i test controllano key/path Unicode, surrogate pair e rifiuto di surrogate isolati. `8f274f72` aggiunge `BenchmarkDecodeCompiledRenderPlanV2Payload`, che misura l’intero confine worker (hash envelope, strict decode, semantic e canonical validation): 36,2–39,0 µs/op, 11.183–11.186 B/op, 71 allocazioni/op su Haswell amd64, cinque run da 2 s. Non emerge un costo tale da giustificare un refactor senza prova di parse ripetuti per richiesta. | Completare la matrice di parità del parser C++ rispetto al JSON canonico prodotto dal worker Go, includendo duplicate key, escapes e tipi numerici. Owner: native bindings/worker. |
| F14 — envelope non-V2 | **Aperto, evidenza insufficiente** | Nessun aggiornamento conclusivo nel ticket. | Verificare e documentare il rifiuto o la compatibilità degli envelope non-V2 ai confini di ingresso. Owner: contract/native bindings. |
| F15 — allocazioni request/header | **Aperto, evidenza insufficiente** | Nessun benchmark o fix conclusivo registrato. | Profilare allocazioni su workload rappresentativo; intervenire solo su un hotspot misurato. Owner: worker transport. |
| F16 — dispatch progress/control | **Parziale** | `b0267d2a` aggiunge deadline di 5 s, rimuove il mutex usato solo dal sender e separa i log di attesa slot/durata `stream.Send`; test worker/transport verdi secondo il ticket. | Misurare sotto carico e verificare rinnovi/reconnect. Owner: worker transport. |
| F17 — wiring AVFrame | **Aperto** | Il ticket non contiene una conclusione sul wiring produttivo. | Tracciare dal bootstrap fino al renderer nativo il wiring AVFrame effettivamente usato e rimuovere/allineare solo percorsi dimostrabilmente incoerenti. Owner: native video engine. |
| F18 — ownership SQL media | **Parziale** | `90e14e46`, `683ba011`, `9d857d5e` spostano facet, letture e lista/ricerca nei metodi tipizzati dello store; `media_m2m.go` non esegue più SQL/`DB()`. `311addc4` rimuove il tipo concreto `*sql.Tx` dal contratto `DeliveryPlanResolver` a favore di `storecore.DBTX` e nasconde al handler il sentinel `sql.ErrNoRows` dietro `store.IsNoRows`. | Proseguire l’inventario dei bypass SQL e valutare ogni eccezione residua in base all’ownership reale, senza spostare query da package repository canonici per soddisfare soltanto il ratchet. Owner: store/data ownership. |
| F19 — registry e gate | **Aperto** | Il ticket non riporta verifica end-to-end di ogni consumer del registry canonico né del wiring realmente coperto dai gate. | Mappare consumer → registry iniettato e provare che i gate verificano il wiring effettivo. Owner: bootstrap/governance. |
| F20 — eccezioni/allowlist | **Parziale** | `d9fc1fcc` corregge `check-no-legacy-assets-cache.sh`: il gate scansiona il Git tree ed esclude solo path esatti; prima costruiva esclusioni inutilizzate e filtrava per basename. `311addc4` rigenera il baseline SQL dopo review: rimuove due file pipeline eliminati e una entry a zero, aggiorna i conteggi ridotti e registra `deliverystore/job_delivery_tx.go` come writer transazionale nel package repository. `ratchet-sql.sh` passa. | Completare l’inventario degli altri ratchet/allowlist e aggiungere razionale/owner per le eccezioni permanenti ancora distribuite. Owner: CI/governance + store owners. |
| F21 — architettura legacy | **Parziale** | I caller di `completion.NewReconcileSupervisor`, `Run` e `CompletionStore.ScanCompletionCandidates` risultano test-only; il bootstrap usa `reconcile.RunPeriodically` con `BuildReconciliationRegistry`. È però ancora referenziata la telemetria del vecchio supervisor in `alerts/spec-4-reconcile-deadline.yml` e `docs/metrics-catalog.md`. | Migrare alert/catalogo ai contatori del reconciler attivo; poi rivalutare rimozione e passare `scripts/ci/pre-removal-verify.sh`. Owner: reconciliation/observability. |

## Decisione

Il ticket resta aperto. F07 è chiuso; F08 è esplicitamente non giustificato al
momento; F09, F11, F13, F16, F18, F20 e F21 sono parziali; F12, F14, F15,
F17 e F19 richiedono ancora evidenza o lavoro. Il full-module gate è passato
su `311addc4` (`go vet ./...`, `go build ./...`, `go test -count=1 ./...`);
anche `scripts/ci/ratchet-sql.sh` passa. La chiusura del ticket richiede
di completare questi passi, aggiornare questa tabella con commit e risultati,
e poi eseguire il gate full-module prima di qualsiasi rimozione di helper o
simboli esportati.
