# PR27-11 — Ottimizzare AUDIO_COMPILE con cache a grana corretta e profiling Rust

**Priorità:** P1 | **Stato:** OPEN — analisi statica completata, implementazione e verifica runtime da fare | **Data:** 2027-01-02

[Indice e dipendenze](00-INDEX.md)

## Evidenza
Malanga clip cache 3,2s ma overlay 11,5m e AUDIO_COMPILE 11,6m in parallelo; Totti v10 audio 3,4m al momento del report. Non si può attribuire a mix, loudness o AAC senza subphase. Il cache plan già esiste; non duplicarlo. Report non mostra miss reason o CPU I/O.
## Modifiche per file
- PipelineGen/internal/capabilities/scripts/runner_phase_audio.go:66+,277-320,329-400,400-430,444-457: misurare plan construction, resolve and materialize, validate, cache lookup/hydrate, Rust execute, verify, publish. Rilevare worker/cpu concurrency; check receipt prima di pubblicare (verificare ordine interno Put/validation e rendere publication gate esplicito se necessario). Con checkpoint esistente, reuse idempotente solo se exact plan digest e assets attestati; distinguere HIT_PLAN e HIT_ARTIFACT. No recompile su retry di final assembly.
- runner_audio_observability.go:48-79: esportare subphase prepare, loudness, mix, AAC, probe, hash, input bytes, decode count e cache hit, wall critical path; non sommare overlap. Correlare job attempt/render recipe, no jobID labels.
- PipelineGen/internal/capabilities/scripts/audio/final_audio_cache.go:141-172: plan digest include assets SHA, exact sample rates/cut windows, gain/pan/fades/ducking, voice/SFX/music selection, loudness target, mix version, output codec. Atomic publish dopo validation sha+duration/sample rate/channels; error/corrupt -> typed miss. Separare identity di upload run da audio recipe.
- internal/platform/media/rustexec/video_processor.go e sottoprocesso Rust invocato dal compile (identificare mapper/subcommand e relativa implementazione tramite comando tracciato, non inventare file Rust): introdurre trace spans e bounded parallel decode; cache intermedia solo se profiling mostra repeated decode/loudness. Key decode=(asset SHA,rate,channels,decoder version,trim), key loudness=(decoded SHA, window, filter/meter version). Non riciclare misure per gain/finestra non equivalenti. Se CPU contesa con encoder, riservare thread, cap e I/O staging asincrono. Una sola encode AAC finale dove compat e verificato; non saltare normalizzazione.
- runner_lifecycle.go: conserva audio manifest receipt tra handoff/resume; release CPU permit solo dopo processo concluso.
## Test
- [ ] Stessi input e plan -> warm cache; audio asset cambiato, timing/gain/SFX/typewriter, voice, loudness target -> miss; resume dopo upload error non ricompila.
- [ ] Cold vs warm e repeated audio sources, misurare subphase per job (Malanga fixture + Totti fixture). Golden sample length, channels, sync con video ± tolleranza frame dichiarata, LUFS/true peak e clipping, audible events timing; no perdita SFX.
- [ ] Crash/lost response, corrupted artifact, mixed requests, cancellation; un publish verificato e nessuna lettura partial file.
- [ ] Target warm <=30s se artifact locale verified e piano invariato; cold A/B target definito dalla subphase dominante; non promettere guadagni prima di profiling.
PR27-13 valida end-to-end. Nessun cambio qualità audio o libreria contenuti.

## Mappa dei percorsi nel codice
Producer: runner_phase_audio.go, runner_audio_observability.go e runner_lifecycle.go in internal/capabilities/scripts; audio/final_audio_cache.go sotto internal/capabilities/scripts; video_processor.go in internal/platform/media/rustexec. Implementazione del sottoprocesso Rust da verificare dal comando effettivo.

## Snapshot GitHub analizzati
- [VeloxEditiingg@3ae92912a0fc](https://github.com/Marcuss-ops/VeloxEditiingg/tree/3ae92912a0fc16e4207ad217a7ba0de9b1972b7b)
- [PipelineGen@2dc461f19344](https://github.com/Marcuss-ops/PipelineGen/tree/2dc461f193443097b262fbf4aa5cf04b82b6cc7d)
- [RenderingGen@c9ed79c5299d](https://github.com/Marcuss-ops/RenderingGen/tree/c9ed79c5299df74645776f809fb8a230a9310b5a)

Le linee sono riferimenti allo snapshot, possono spostarsi. Le correzioni sono proposte da implementare, non patch già testate. Dati job forniti dall'operatore; nessun accesso al DB live o ai server in questa sessione.
