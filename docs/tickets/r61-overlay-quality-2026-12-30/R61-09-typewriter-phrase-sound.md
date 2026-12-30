# R61-09 (P1) — Typewriter sound per frase/data: legare audio alla reveal timeline

**GitHub issue:** [57](https://github.com/Marcuss-ops/VeloxEditiingg/issues/57)
**Stato:** OPEN — analisi statica di main al 30/12/2026, implementazione e certificazione live ancora da fare.
**Ownership:** PipelineGen + RenderingGen (motion evidence) + BrainRust
**Epic:** R61 quality / overlay timeline V2. Il video di base bianco è intenzionale e non costituisce un difetto.

## Stato verificato, non difetto audio provato
Non è stato possibile ascoltare R61 nel contesto di audit: typewriter audio **non certificato**, non dichiarato assente. [PipelineGen/internal/capabilities/scripts/overlayproject/sfx_projection.go:73–172](https://github.com/Marcuss-ops/PipelineGen/blob/9ba9b6345fadd59b6279724ffdc2e1c7531f4a53/internal/capabilities/scripts/overlayproject/sfx_projection.go#L73-L172) sceglie policy/group/fixed/random e [PipelineGen/internal/capabilities/scripts/overlayproject/sfx_projection.go:438–474](https://github.com/Marcuss-ops/PipelineGen/blob/9ba9b6345fadd59b6279724ffdc2e1c7531f4a53/internal/capabilities/scripts/overlayproject/sfx_projection.go#L438-L474) proietta una finestra intera di phrase/segment, non una sequenza delle lettere. [RenderingGen/renderinggen/internal/overlay/motion.go:415–485](https://github.com/Marcuss-ops/RenderingGen/blob/ef57044e3e2446fc6df3f25b3b3079e76c690f73/renderinggen/internal/overlay/motion.go#L415-L485) è il lowering reale della reveal. Il SFX di typing deve seguire quella reveal, non un generico whoosh per tutta la frase.
## Modifica
1. RenderingGen `motion.go::fromTextMotionDefinitions` e `text_spec.go::resolveResolvedTextAnimation`: produrre read-only RevealSchedule (R61-08) con visual_id/chain leaf, clock, grapheme cluster frame o word frame, start/end, type writer mode e plan fingerprint. Trasferire come metadata del prepared plan senza mutare grafica dopo seal. PipelineGen deve ricevere o proiettare lo stesso schedule dal catalogo versionato e verificarne la parità; non eseguire un secondo algoritmo di reveal indipendente.
2. PipelineGen `internal/kernel/script/sfx_vocabulary.go`: estendere family tipizzata typing (se non già presente in catalogo attuale verificare registry/version); policy `typing_sound: off|auto|fixed`, gain, min cue gap, max ticks/sec; solo per motion con reveal tipo typewriter e SFX abilitati. Typed payload validation e cache hash incluse. Mantieni compat precedente per richieste senza nuova policy (off).
3. `overlayproject/sfx_projection.go::OverlayGroupSFXIntentsForPlan/phraseSFXCueWindows` e `sfx_projection_split.go`: espandere leaf anche mixed chains; proiettare typing cue dalla reveal schedule effettiva (cluster o word batching), considerare pause, niente cue per glifi invisibili, spazio timestamp; date/numbers stessa pipeline. Evitare jitter causato da conversione ms anticipata, frame→us→audio sample una volta.
4. `runner_phase_audio_sfx.go::extendAudioPlanWithOverlaySFX/overlaySFXLayer` e `capabilities/audio/overlay_sfx.go::AppendSFXLayers`: scegliere short typed asset/loop licenziato di durata compatibile, limitare simultaneità e ducking voce; tagliare esattamente all'ultimo reveal frame. In modalità fixed obbligatoria se asset mancante -> typed error, auto -> skip reason; mai fallback a whoosh non typing quando policy esplicita.
5. `finaljob/sfx_audibility_evidence.go` ([PipelineGen/internal/capabilities/scripts/finaljob/sfx_audibility_evidence.go:18–89](https://github.com/Marcuss-ops/PipelineGen/blob/9ba9b6345fadd59b6279724ffdc2e1c7531f4a53/internal/capabilities/scripts/finaljob/sfx_audibility_evidence.go#L18-L89)): generalizzare evidenza delle cue globali con stem/isolated render e onset correlation; RMS del mix con voce non prova presenza SFX.
```text
if !policy.enabled || !motion.typing: return []
for reveal in visible_reveals(schedule): 
    if reveal.frame - last >= minGapFrames:
        addCue(asset, frame_to_sample(reveal.frame), capped_duration)
assert everyCue in [firstReveal,lastReveal+tail] and ownerVisible
```
## Test/KPI
- Typewriter frase, date/numero, emoji/accenti, mixed chain, overlay reanchored, no source audio, typing=no, missing asset, SFX esplicito. Test frame rate e 48kHz; audio stem onset entro ±1 frame, zero cue dopo reveal o su motion non typing.
- `go test ./internal/capabilities/scripts/overlayproject ./internal/capabilities/audio ./internal/capabilities/scripts/finaljob -count=1`; cert isolated SFX e final mix voce intelligibile. Nessun doppio whoosh+tick non esplicitamente autorizzato; KPI p95 projection e 0 audio events orfani.

## Regola di chiusura
- [ ] Riprodurre il caso su fixture minimale, prima rossa e poi verde; allegare piano in ingresso/uscita, report decisioni e SHA del build.
- [ ] Verificare anche la versione integrata/submodule e la capability effettiva del worker, non soltanto il main del singolo repo.
- [ ] Test mirati, replay deterministico e canary R61/R62 con output reale; nessuna chiusura basata sul solo successo del render. Gli snippet sono proposte di implementazione, non patch già compilate.
