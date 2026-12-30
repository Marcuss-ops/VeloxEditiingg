# R61-10 (P1) — SFX overlays: YES/NO effettivo, vicinanza, catene e conflitti

**GitHub issue:** [58](https://github.com/Marcuss-ops/VeloxEditiingg/issues/58)
**Stato:** OPEN — analisi statica di main al 30/12/2026, implementazione e certificazione live ancora da fare.
**Ownership:** PipelineGen + RenderingGen
**Epic:** R61 quality / overlay timeline V2. Il video di base bianco è intenzionale e non costituisce un difetto.

## Evidenza codice
[PipelineGen/internal/capabilities/scripts/overlayproject/sfx_projection.go:73–191](https://github.com/Marcuss-ops/PipelineGen/blob/9ba9b6345fadd59b6279724ffdc2e1c7531f4a53/internal/capabilities/scripts/overlayproject/sfx_projection.go#L73-L191) supporta `OverlayGroupSFX`, default policy, legacy random image/phrase, fixed e transition. Le cue esplicite precedono la policy. [PipelineGen/internal/capabilities/scripts/overlayproject/sfx_projection.go:217–241](https://github.com/Marcuss-ops/PipelineGen/blob/9ba9b6345fadd59b6279724ffdc2e1c7531f4a53/internal/capabilities/scripts/overlayproject/sfx_projection.go#L217-L241) commenta «one generated cue per start frame» ma chiave reale è `AtMS`, non frame index: a 24 fps 1000ms e 1010ms possono essere lo stesso frame senza collassare. Non copre cue vicine con durata sovrapposta. Non si può affermare SFX mancanti in MP4 R61 senza audio/provenance.
## Modifica
1. `internal/kernel/script/sfx_vocabulary.go` + struttura payload `OverlayGroupSFX` già usata: contratto priorità esplicito. **Global disable** proposto se user richiede SFX overlays NO: nessuna cue overlay (nemmeno transition/pin; combinazione contraddittoria rejected 422 prima del job). Group mode none disabilita auto di quel gruppo, explicit pins solo se policy lo permette; definire default/legacy compatibility e test. Base clip audio/VO indipendente.
2. `overlayproject/sfx_projection.go::OverlayGroupSFXIntentsForPlan/collapseSimultaneousOverlaySFXCues`: input solo sealed leaves finali (R61-05), tutti i gruppi (date/number/event/image/phrase/chart/map/entities); no fallback su pool family esplicito non certificato, distinguere optional/fixed. Convertire `AtMS` in frame canonico (FPS rational) e audio sample, non collisione solo millisecondo.
3. `overlayproject/sfx_projection_split.go`: rispettare finestre chain/subsegment e transition actual (SFX onset quando overlay appare, non quando candidate originale partiva). Allocare occupancy [start,end), cooldown proposto 200–350ms, max simultaneous; precedence pin/transition > typing/visible auto, explicit conflicts segnalati invece di stacking muto. Evitare audio su overlay che il planner ha scartato.
4. `runner_phase_audio_sfx.go::resolveOverlaySFXCue/overlaySFXLayer` e `audio/overlay_sfx.go::AppendSFXLayers`: usare cue ID stabile (visual leaf + kind + ordinal), deterministico tra retry; clamp source/duration bounds, gain/fade e ducking; nessun errore mascherato da success se fixed obbligatorio. `finaljob/sfx_audibility_evidence.go` integra report incrociato isolated stem vs expected windows; test RenderingGen `semantic_sfx_test.go` con asset durata breve/assente.
```go
if globalPolicy == Off { return nil, validateNoExplicitOverlayCues(req) }
frame := canonicalClock.FrameAtUS(cue.OnsetUS)
if overlapsAudioReservation(frame, cue.DurationFrames) { chooseByPolicyOrReject() }
```
## Test/KPI
- 1000/1010ms @24 fps; cue vicine non stesso frame; global off, group none, auto/fixed, explicit+transition, mixed-chain con immagini e date; missing asset; retry hash stabile.
- `go test ./internal/capabilities/scripts/overlayproject ./internal/capabilities/scripts ./internal/capabilities/audio -run 'SFX|SoundEffect' -count=1`; RenderingGen semantic SFX test. Correlazione onset ±1 frame, 0 cue se NO, 0 collisioni involontarie, 100% required cue udibili (stem e mix). Collegato a PipelineGen #148 (clip light leak), ma questo riguarda overlay editoriali, non replica quel ticket.

## Regola di chiusura
- [ ] Riprodurre il caso su fixture minimale, prima rossa e poi verde; allegare piano in ingresso/uscita, report decisioni e SHA del build.
- [ ] Verificare anche la versione integrata/submodule e la capability effettiva del worker, non soltanto il main del singolo repo.
- [ ] Test mirati, replay deterministico e canary R61/R62 con output reale; nessuna chiusura basata sul solo successo del render. Gli snippet sono proposte di implementazione, non patch già compilate.
