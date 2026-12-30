# R61-07 (P0) — Image gate: watermark, qualità, provenienza e soggetto certificati

**GitHub issue:** [55](https://github.com/Marcuss-ops/VeloxEditiingg/issues/55)
**Stato:** OPEN — analisi statica di main al 30/12/2026, implementazione e certificazione live ancora da fare.
**Ownership:** PipelineGen + BrainRust + RenderingGen
**Epic:** R61 quality / overlay timeline V2. Il video di base bianco è intenzionale e non costituisce un difetto.

## Evidenza
00:08 watermark Alamy visibile; 03:20–03:28 e 06:30–06:34 volto troppo ingrandito/ritaglio, qualità bassa; copertina 00:44. [PipelineGen/internal/kernel/script/imagegate/imagegate.go:101–158](https://github.com/Marcuss-ops/PipelineGen/blob/9ba9b6345fadd59b6279724ffdc2e1c7531f4a53/internal/kernel/script/imagegate/imagegate.go#L101-L158) già rifiuta flag, motivi e domini noti (Alamy incluso), ma è predicato puro senza pixel. [PipelineGen/internal/capabilities/scripts/vidrush/image_semantic_gate.go:52–91](https://github.com/Marcuss-ops/PipelineGen/blob/9ba9b6345fadd59b6279724ffdc2e1c7531f4a53/internal/capabilities/scripts/vidrush/image_semantic_gate.go#L52-L91) normalizza e filtra; [PipelineGen/internal/kernel/script/imageverify/verify.go:31–88](https://github.com/Marcuss-ops/PipelineGen/blob/9ba9b6345fadd59b6279724ffdc2e1c7531f4a53/internal/kernel/script/imageverify/verify.go#L31-L88) verifica bytes; [PipelineGen/internal/capabilities/scripts/overlayplan/overlay_scene_images.go:103–137](https://github.com/Marcuss-ops/PipelineGen/blob/9ba9b6345fadd59b6279724ffdc2e1c7531f4a53/internal/capabilities/scripts/overlayplan/overlay_scene_images.go#L103-L137) ramo pinned controlla digest/path ma non richiama CandidateEligibleForSlot in quel ramo. Non è provato da quale ramo provenisse il frame R61. Cache/Drive/legacy o upstream release stantia restano ipotesi da discriminare.
## Modifica file per file
1. `internal/kernel/script/imageverify/verify.go::VerifyBytes` + `policy.go::AcceptsDimensions`: aggiungere verdict di watermark su bytes via OCR + classifier (versionato), quality/blurriness/effective upscale e identity/context; trattare unknown come non ammesso per asset pubblici; per pin esplicita licenza separata, non aggirare watermark. Ingest certifica SHA256, dimensioni, verdict policy/model/version e timestamp. Non rimuovere watermark.
2. `internal/kernel/script/imagegate/imagegate.go::CandidateEligibleForSlot/CandidateHasWatermark`: mantenere heuristic host come precheck; richiedere verdict attuale legato all'esatto digest, non solo semantic_status accepted; nessuna esenzione per cache/replay/Drive/pin. Usare registry/committer PG già esistenti, backfill lazy, no SQLite media.
3. `internal/capabilities/scripts/runner/pre_tts_image_gate.go::PreTTSImageGate`, `internal/capabilities/scripts/overlayplan/overlay_scene_images.go::SceneImageCandidates/SceneImageCandidateReady`, `overlay_audit_images.go::EnforceEntityImageGate`: una sola funzione di admission per ogni ramo; refusals typed (WATERMARK, UNKNOWN_VERDICT, LOW_QUALITY, SUBJECT_MISMATCH), pin required -> errore pre-render, optional -> alternativo verified oppure omit. Includere binding SHA e policy nel cache key.
4. BrainRust `planner/media.rs` verifica asset certificate al confine; wire `request/types.rs::VerifiedEntityAssetV2` versionato. RenderingGen `entity_image_fit.go::FitImageLayersToSizes` non deve compensare bassa risoluzione con upscaling arbitrario; verifica effective crop/resampling, attenzione conservativa per volto/archivio. Evitare identificazione automatica non verificata.
```go
if verdict.SHA256 != probedSHA || verdict.PolicyVersion != activePolicy ||
   verdict.HasWatermark || !verdict.QualityOK || !verdict.SourceOK {
    return RejectImageWithReason(...)
}
```
## Test/KPI
- URL alamy, mirror con nome neutro e watermark sui pixel, redirect/cache con bytes cambiati, pin, Drive, thumbnail, pHash duplicate, ritratto crop ecc.; watermark fixture sintetico autorizzato; caso licenza nota ma immagine preview watermark.
- `go test ./internal/kernel/script/imagegate ./internal/kernel/script/imageverify ./internal/capabilities/scripts/overlayplan ./internal/capabilities/scripts/vidrush -count=1`. Re-render solo overlay interessati; 0 watermark / unknown certificate in final plan, 100% bytes cert verificati; cache hit dei verdict e latency bounded. Allegare SHA/manifest del frame 00:08 e motivo effettivo.

## Regola di chiusura
- [ ] Riprodurre il caso su fixture minimale, prima rossa e poi verde; allegare piano in ingresso/uscita, report decisioni e SHA del build.
- [ ] Verificare anche la versione integrata/submodule e la capability effettiva del worker, non soltanto il main del singolo repo.
- [ ] Test mirati, replay deterministico e canary R61/R62 con output reale; nessuna chiusura basata sul solo successo del render. Gli snippet sono proposte di implementazione, non patch già compilate.
