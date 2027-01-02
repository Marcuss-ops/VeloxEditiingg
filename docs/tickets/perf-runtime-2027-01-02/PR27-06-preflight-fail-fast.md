# PR27-06 — Preflight a prova di retry: rifiutare input impossibili prima di accodare/renderizzare

**Priorità:** P0 | **Stato:** OPEN — analisi statica completata, implementazione e verifica runtime da fare | **Data:** 2027-01-02

[Indice e dipendenze](00-INDEX.md)

## Evidenza
Quattro run Azoulay attendono 54,3–54,7 min e falliscono quasi subito; Totti-Noemi 02/01 fallisce in 3,9 min con LOCALIZED_RENDER_ENQUEUE_FAILED su clip-01/yt_0V5zWwNjOd0_974_1012_v1. Il codice wrapper non identifica il root cause della clip. Recuperare error chain, plan ed eventuale response worker; non assumere source range.
## File e soluzione
- PipelineGen/internal/capabilities/script/handler_preflight.go, preflight_service.go:23, submission_gate.go, submission_service.go: condividere validatore puro e versionato tra /preflight e submit. Prima di persistere job validare schema, capability compatibile, asset espliciti, policy, source range se durata certificata, collisioni ID, output profile. Input permanente invalido -> 422 structured {code,stage,clip_id,field,expected,actual,retryable:false}; dipendenze temporaneamente indisponibili -> typed retryable/503 o deferred esplicito; non mascherare infra come 422. Non respingere media ancora da generare se dipende da TTS.
- handler_preflight_visual_coverage.go:36,133: una rappresentazione canonica degli intervalli (frame/razionale), check start>=0, end>start, end<=certified_source_duration, bound fps; no clamp silenzioso o rounding tollerante non specificato. Legare receipt a plan digest e revision source.
- internal/app/wiring/localizedrender/localized_render_request.go:48,419,427: validare effective source (dopo scelta/fallback), non solo input dichiarato. Receipt con SHA/size/profile/source window/frames/cert version. Invalidare se modifica asset/profile.
- runner_localized_render.go:29-36,62-123: seal wave prima di qualunque enqueue; reader assente non deve diventare implicit pass per job che richiede certificazione (compat gate esplicito). Acquisire tutti i receipt, restituire errori per clip; usare stessa verifica per fixed e normal. Evitare N roundtrip ripetuti con batch attestato, senza perdere verifica.
- runner_fixed_render.go:59-102 e runner_phase_voiceover_synthesis.go:336: spostare goroutine fanout dopo wave barrier; checkpoint noto solo dopo TTS effettivo dove necessario; no partial renders su input deterministico invalido. Timeout/cancel coerente.
- internal/capabilities/scripts/jobs/failure_class_rules.go:215-259,344: preservare causa typed sotto LOCALIZED_RENDER_ENQUEUE_FAILED, error_code/event job_failed/attempt; retry solo transient con budget, stop permanente. Quarantena asset secondo LEAN-09; niente fallback che altera video senza policy.
## Test obbligatori
- [ ] Range oltre fine, asset SHA changed, unsupported capability, invalid envelope: 422 prima di enqueue, zero GPU leases.
- [ ] Source duration non nota prima TTS: ammissione condizionata, wave valida dopo misura, zero enqueue se una clip invalida; fixed path incluso.
- [ ] Certifier timeout, worker temporaneamente down: typed retry, no perdita causa; retry permanente non ripetuto.
- [ ] Riprodurre Totti con payload e worker error reali, fix specifico dopo triage, rerun e MP4 checksum. Rerun almeno un Azoulay fallito; nessun claim se deterministico invalido. LEAN-02/03/09 evidence.
Non disabilitare controlli per guadagnare velocità.

## Mappa dei percorsi nel codice
Producer: handler_preflight*.go, preflight_service.go, submission_gate.go, submission_service.go in internal/capabilities/script; runner*.go in internal/capabilities/scripts; failure_class_rules.go in internal/capabilities/scripts/jobs; localized_render_request.go in internal/app/wiring/localizedrender.

## Snapshot GitHub analizzati
- [VeloxEditiingg@3ae92912a0fc](https://github.com/Marcuss-ops/VeloxEditiingg/tree/3ae92912a0fc16e4207ad217a7ba0de9b1972b7b)
- [PipelineGen@2dc461f19344](https://github.com/Marcuss-ops/PipelineGen/tree/2dc461f193443097b262fbf4aa5cf04b82b6cc7d)
- [RenderingGen@c9ed79c5299d](https://github.com/Marcuss-ops/RenderingGen/tree/c9ed79c5299df74645776f809fb8a230a9310b5a)

Le linee sono riferimenti allo snapshot, possono spostarsi. Le correzioni sono proposte da implementare, non patch già testate. Dati job forniti dall'operatore; nessun accesso al DB live o ai server in questa sessione.
