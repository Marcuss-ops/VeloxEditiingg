# R61-11 (P0) — Mappe: identità geo, contesto gerarchico e city/polygon

**GitHub issue:** [61](https://github.com/Marcuss-ops/VeloxEditiingg/issues/61)
**Stato:** OPEN — analisi statica di main al 30/12/2026, implementazione e certificazione live ancora da fare.
**Ownership:** PipelineGen + BrainRust + RenderingGen + ChrononPlugin
**Epic:** R61 quality / overlay timeline V2. Il video di base bianco è intenzionale e non costituisce un difetto.

## Evidenza R61
03:10–03:18 Pavia selezionata nelle Filippine (Iloilo) anziché Pavia, Lombardia, Italia. 08:22–08:28 Roma associata alla superficie dell'Italia. 01:30 toponimi non localizzati coerentemente. Il codice non è privo di gate: [PipelineGen/internal/platform/geocoding/nominatim.go:388–446](https://github.com/Marcuss-ops/PipelineGen/blob/9ba9b6345fadd59b6279724ffdc2e1c7531f4a53/internal/platform/geocoding/nominatim.go#L388-L446) classifica e rifiuta ambiguità; [PipelineGen/internal/capabilities/scripts/geography/candidate_policy.go:130–210](https://github.com/Marcuss-ops/PipelineGen/blob/9ba9b6345fadd59b6279724ffdc2e1c7531f4a53/internal/capabilities/scripts/geography/candidate_policy.go#L130-L210) esegue scope e caching, poi adotta contesto; [PipelineGen/internal/capabilities/scripts/geography/enrichment.go:394–434](https://github.com/Marcuss-ops/PipelineGen/blob/9ba9b6345fadd59b6279724ffdc2e1c7531f4a53/internal/capabilities/scripts/geography/enrichment.go#L394-L434) accoda frame vuoto come last resort in scene multi-country, poi accetta la prima soluzione. Un fallback senza contesto può contraddire evidenza iniziale; non prova che sia stato il ramo R61 senza decision report.
## Fix
1. `geography/enrichment.go::sceneLookupFrames/geocodeWithSceneFrames`: costruire contesto per occurrence (country ISO, admin Region, source evidence, strength, scope, event_id), non unico contesto globale contaminato. Vincolo esplicito strong è hard; never retry empty dopo mismatch hard. Soft context concorrenti si ordinano per evidence; assenza reale di contesto -> ambiguity typed; mai usare country del primo risultato non verificato per promuovere gli altri.
2. `geography/candidate_policy.go::geocodeAnnotatedEntity`: se Geo già presente, riconvalidare compatibilità e policy version anziché return nil cieco su cache; verificare country code/admin type/region anche su cached result, richiedere place ID stabile + provenance; cache key include context hash + policy/provider/version. `platform/geocoding/nominatim.go::selectCandidate/contextCountryContradicts` e `candidate_selection.go`: filtro hard **prima** ranking, non accettare paese mancante quando richiesto. Se omonimo resta ambiguo, no map pin, fallback text "Pavia" oppure required->fail.
3. `capabilities/overlays/map_decision.go` + `planner_map_pins.go/map_territory.go` (file presenti): report entity→query→candidate IDs→rejections→selected scope/evidence; per city usare pin/city boundary, non polygon della nazione. Se manca geometria city usare pin, non paese. Country label può apparire separatamente.
4. RenderingGen `semantic_map.go::validateMapContract/validateMapPin` ([RenderingGen/renderinggen/internal/overlay/semantic_map.go:101–277](https://github.com/Marcuss-ops/RenderingGen/blob/ef57044e3e2446fc6df3f25b3b3079e76c690f73/renderinggen/internal/overlay/semantic_map.go#L101-L277)): contract place identity/scope per pin e polygon, reject scope mismatch città/paese; ChrononPlugin `plugins/maps/src/editorial_map_pack_overlays.cpp` file verificato presente: renderer consumatore geometry ID/scope, nessun geocoding secondario. Locale label e camera fit guidati dalla stessa identity.
```go
if evidence.HardCountry != "" && result.CountryCode != evidence.HardCountry {
    return ErrGeoContextMismatch // no unconstrained retry
}
if requestedScope == "city" && geometry.Scope != "city" { useCityPinOrReject() }
```
## Test/accettazione
- Mock Nominatim Pavia IT/PH con importance invertita e response order shuffle; Lombardia/Italia; Pavia senza contesto ambiguity; Roma città/club; multi-country reale; cached wrong hit; endpoint errors vs no result. `go test ./internal/platform/geocoding ./internal/capabilities/scripts/geography ./internal/capabilities/overlays -count=1`.
- Golden map Pavia IT / Roma pin + Italia separate, nessuna route inferita. 0 paese/region incompatibili o city-country polygon mismatch; 100% map decision trace evidence. Verify fixture screenshots con attribuzione e label locale; non penalizzare base bianca. Aggiornare cache policy, non purgare tutto indiscriminatamente.

## Regola di chiusura
- [ ] Riprodurre il caso su fixture minimale, prima rossa e poi verde; allegare piano in ingresso/uscita, report decisioni e SHA del build.
- [ ] Verificare anche la versione integrata/submodule e la capability effettiva del worker, non soltanto il main del singolo repo.
- [ ] Test mirati, replay deterministico e canary R61/R62 con output reale; nessuna chiusura basata sul solo successo del render. Gli snippet sono proposte di implementazione, non patch già compilate.
