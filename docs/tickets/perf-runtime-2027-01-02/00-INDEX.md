# Piano performance VeloxEditing — 2027-01-02

Stato: 13 ticket aperti per implementazione, test e prova runtime. Unità di analisi: ultimi sette job v3/v4 del report operatore, più Garlasco e Totti come casi di confronto. Non è un audit live degli host; nessun deploy o cambio runtime eseguito.

## Baseline e rettifiche
- Remote queue: 173,4 min riportati, 24,8/job (CreatedAt→StartedAt, include possibile PREPARE/asset admission, non equivale automaticamente a capacity wait). Remote execution 23,6 min riportati.
- Local queue: 171,4 min dai valori arrotondati, 24,5 min/job. Localized phase: 171,8 min, 24,5 min/job; 160,1 esclude Malanga 11,7 min. Overlay sum 77,1 min (~11 min/job), audio in parallelo; NON sommare fasi sovrapposte.
- Prewarm offered-not-in-final manifest 237/237 (~3,04 GB dichiarati), non byte trasferiti verificati. Metriche di download/consumo da aggiungere. Handoff Garlasco 133–472s vs v3/v4 26–42s; confrontare stessi input.
- Quattro Azoulay falliscono dopo ~54 min di queue; Totti enqueues fallito con wrapper (causa sottostante non fornita). Garlasco soldi timing incoerente: indagare attempt/timing prima di includerlo nel benchmark.

## Ticket
| ID | Priorità | Specifica Markdown | Issue GitHub |
|---|---|---|---|
| PR27-01 | P0 | [Misurare la coda remota reale: PREPARE, FINALIZE, READY, lease e start](PR27-01-remote-queue-attribution.md) | [#64](https://github.com/Marcuss-ops/VeloxEditiingg/issues/64) |
| PR27-02 | P0 | [Applicare il limite longform atomicamente all’ammissione dei lease](PR27-02-master-atomic-lane.md) | [#63](https://github.com/Marcuss-ops/VeloxEditiingg/issues/63) |
| PR27-03 | P0 | [Eliminare starvation da finestra di 64 candidati e affinity/reservation](PR27-03-master-placement-starvation.md) | [#62](https://github.com/Marcuss-ops/VeloxEditiingg/issues/62) |
| PR27-04 | P0 | [Rifare prewarm: identità byte, receipt, budget e consumo verificato](PR27-04-prewarm-evidence-and-selection.md) | [#66](https://github.com/Marcuss-ops/VeloxEditiingg/issues/66) |
| PR27-05 | P0 | [Separare coda producer, lavoro GPU/CPU e attesa remota durevole](PR27-05-producer-local-queue.md) | [#65](https://github.com/Marcuss-ops/VeloxEditiingg/issues/65) |
| PR27-06 | P0 | [Preflight a prova di retry: rifiutare input impossibili prima di accodare/renderizzare](PR27-06-preflight-fail-fast.md) | [#67](https://github.com/Marcuss-ops/VeloxEditiingg/issues/67) |
| PR27-07 | P0 | [Cache deterministica dei segmenti: identità pixel, riuso cross-run e dedup distribuita](PR27-07-localized-render-cache.md) | [#68](https://github.com/Marcuss-ops/VeloxEditiingg/issues/68) |
| PR27-08 | P0 | [Ottimizzare il fresh render con profiling end-to-end e encode certificato](PR27-08-fresh-gpu-throughput.md) | [#69](https://github.com/Marcuss-ops/VeloxEditiingg/issues/69) |
| PR27-09 | P1 | [Rendere la cache overlay indipendente da commit non pertinenti e da occorrenze](PR27-09-overlay-cache.md) | [#70](https://github.com/Marcuss-ops/VeloxEditiingg/issues/70) |
| PR27-10 | P1 | [Rimuovere attese overlay artificiali e doppia preparazione, mantenendo fairness](PR27-10-overlay-admission.md) | [#72](https://github.com/Marcuss-ops/VeloxEditiingg/issues/72) |
| PR27-11 | P1 | [Ottimizzare AUDIO_COMPILE con cache a grana corretta e profiling Rust](PR27-11-audio-compile.md) | [#73](https://github.com/Marcuss-ops/VeloxEditiingg/issues/73) |
| PR27-12 | P1 | [Ridurre handoff e final assembly evitando trasferimenti/re-encode duplicati](PR27-12-handoff-finalization.md) | [#71](https://github.com/Marcuss-ops/VeloxEditiingg/issues/71) |
| PR27-13 | P0 | [Canary cross-repo e criteri oggettivi di chiusura performance](PR27-13-canary-and-kpi.md) | [#74](https://github.com/Marcuss-ops/VeloxEditiingg/issues/74) |

## Ordine di implementazione
1. PR27-01 (telemetria) e PR27-13 (benchmark harness/criteri) in parallelo; raccogliere baseline. PR27-06 fail-fast indipendente; riprodurre causa Totti.
2. PR27-02/03 (lane e placement), PR27-05 (producer admission e yield), PR27-04 (prewarm receipt/selection); coordinare capability e protocol ownership, nessun bypass asset evidence.
3. PR27-07/08 (cache e cold GPU), PR27-09/10 (overlay), PR27-11 audio; fissare i profili dalla baseline, test golden e benchmark.
4. PR27-12 (handoff/finalization) e PR27-13 canary finale: 287 asset, checksum, consegna; collegare a issue storiche #46, #40, #37, #8 e LEAN/SL/RJ. Non chiuderle automaticamente.

## Cosa non fare
Non alzare indiscriminatamente il cap, non disabilitare certificazione/prefetch required, non raggruppare asset con identità fisica diversa, non rendere cache hit finti, non rimuovere overlay/audio, non promettere 25 min/job senza eligible timing. Nessuna ottimizzazione è accettata se peggiora output o affidabilità.

## Snapshot analizzati
- [VeloxEditiingg@3ae92912a0fc](https://github.com/Marcuss-ops/VeloxEditiingg/tree/3ae92912a0fc16e4207ad217a7ba0de9b1972b7b)
- [PipelineGen@2dc461f19344](https://github.com/Marcuss-ops/PipelineGen/tree/2dc461f193443097b262fbf4aa5cf04b82b6cc7d)
- [RenderingGen@c9ed79c5299d](https://github.com/Marcuss-ops/RenderingGen/tree/c9ed79c5299df74645776f809fb8a230a9310b5a)
