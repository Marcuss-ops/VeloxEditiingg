# R61 — Overlay editorial quality: 13 ticket, audit 30/12/2026

**Obiettivo:** correzione strutturale e certificazione del piano editoriale prima della GPU, senza ricreare sistemi già presenti. Questa cartella contiene ticket tecnici (non implementazioni); tutti OPEN.

## Baseline verificata
- R61: Maria De Filippi - R61.mp4, 10:32.688, 1920x1080, 24 fps. Audit visivo precedente su 317 frame ogni 2 s. Fondo bianco intenzionale. Non ascoltata la traccia audio; le verifiche di SFX/typewriter e sincronizzazione restano gare di certificazione, non difetti audio provati.
- VeloxEditing `8cf5b15c7acf325e4c59e2405976bff80fcb689e`: `refactored/` gitlink `15accc3d51f455626b8532889b3be9a02786be46`; BrainRust gitlink `5f82597c4e6aa3bebdc5968b5532e553b9ef184d`.
- Main letti: PipelineGen `9ba9b6345fadd59b6279724ffdc2e1c7531f4a53`, BrainRust `f1185650da82ec6e753eeb1f943a0a4b3a3bbe59`, RenderingGen `ef57044e3e2446fc6df3f25b3b3079e76c690f73`. BrainRust main ha già portrait scope per scena: non certifica dedup episodio. RenderingGen gitlink uguale al main. I repository integrati e quello sorgente non vanno confusi con i binari correnti; nessun SSH, job manifest originale o log live verificato.
- Ticket project canonico: `Marcuss-ops/VeloxEditiingg` come da VeloxEditing/AGENTS.md. I file e i link di riga indicano codice ispezionato su main, le proposte di nuovi moduli/tipi sono esplicitamente tali.

## Backlog
| Ticket | Priorità | Issue | Ownership | Obiettivo |
|---|---|---|---|---|
| [R61-01](R61-01-date-event-binding.md) | P0 | [#49](https://github.com/Marcuss-ops/VeloxEditiingg/issues/49) | BrainRust + PipelineGen + RenderingGen | Date: ancoraggio a occorrenza ed evento, non al solo anno |
| [R61-02](R61-02-numeric-facts-and-charts.md) | P1 | [#50](https://github.com/Marcuss-ops/VeloxEditiingg/issues/50) | BrainRust + PipelineGen + RenderingGen | Numeri e grafici: unità, relazione e leggibilità |
| [R61-03](R61-03-multiple-events.md) | P0 | [#52](https://github.com/Marcuss-ops/VeloxEditiingg/issues/52) | BrainRust + PipelineGen | Eventi multipli: mantenere identità, partecipanti, luogo e cronologia |
| [R61-04](R61-04-phrases-editorial-gate.md) | P0 | [#54](https://github.com/Marcuss-ops/VeloxEditiingg/issues/54) | BrainRust + PipelineGen + RenderingGen | Frasi: bloccare istruzioni editoriali, frammenti e testo non visualizzabile |
| [R61-05](R61-05-overlay-conflict-scheduler.md) | P0 | [#51](https://github.com/Marcuss-ops/VeloxEditiingg/issues/51) | BrainRust (planner SSOT) + PipelineGen (validazione) + RenderingGen (layout) | Scheduler unico: sovrapposizione, overlay vicini e corsie semantiche |
| [R61-06](R61-06-image-lane-proximity.md) | P1 | [#53](https://github.com/Marcuss-ops/VeloxEditiingg/issues/53) | PipelineGen + BrainRust | Image lane: retrieval per finestra semantica, proximity e dedup globale |
| [R61-07](R61-07-image-verdict-watermark.md) | P0 | [#55](https://github.com/Marcuss-ops/VeloxEditiingg/issues/55) | PipelineGen + BrainRust + RenderingGen | Image gate: watermark, qualità, provenienza e soggetto certificati |
| [R61-08](R61-08-typewriter-date-data.md) | P1 | [#56](https://github.com/Marcuss-ops/VeloxEditiingg/issues/56) | BrainRust + PipelineGen + RenderingGen + ChrononTemplate/ChrononMotion3D | Typewriter date/data: selezione famiglia, timing effettivo e certificazione |
| [R61-09](R61-09-typewriter-phrase-sound.md) | P1 | [#57](https://github.com/Marcuss-ops/VeloxEditiingg/issues/57) | PipelineGen + RenderingGen (motion evidence) + BrainRust | Typewriter sound per frase/data: legare audio alla reveal timeline |
| [R61-10](R61-10-overlay-sfx-policy.md) | P1 | [#58](https://github.com/Marcuss-ops/VeloxEditiingg/issues/58) | PipelineGen + RenderingGen | SFX overlays: YES/NO effettivo, vicinanza, catene e conflitti |
| [R61-11](R61-11-geo-disambiguation.md) | P0 | [#61](https://github.com/Marcuss-ops/VeloxEditiingg/issues/61) | PipelineGen + BrainRust + RenderingGen + ChrononPlugin | Mappe: identità geo, contesto gerarchico e city/polygon |
| [R61-12](R61-12-geometry-text-highlights.md) | P1 | [#59](https://github.com/Marcuss-ops/VeloxEditiingg/issues/59) | RenderingGen + PipelineGen + ChrononTemplate/ChrononMotion3D | Layout: marker su glifi, foto/cornici/caption fit, contrasto e semantica effetti |
| [R61-13](R61-13-quality-gate-integrated-replay.md) | P0 | [#60](https://github.com/Marcuss-ops/VeloxEditiingg/issues/60) | VeloxEditing orchestrazione + PipelineGen + BrainRust + RenderingGen + Master VeloxEditiingg | Certificazione end-to-end: plan QA, pixel/audio, release e regressione R61 |

## Stato per area
| Area | Presente (staticamente) | Da completare |
|---|---|---|
| Date/Numbers | NumericLane, date/metric pool, duration floor, exact directives, attachment per frase | ID occurrence/evento, unità/labels, scheduling unico |
| Eventi multipli | EventFrame ed estrazione/merge | merge conservativo, timeline e propagazione identità |
| Phrases | source phrase supplement, motion policies, reanchor | meta/editorial policy e leggibilità; richiamo all'ultimo schedule |
| Sovrapposizioni | admission, coalescing, correttivi Go | un solo scheduler, conflict matrix, near gap e verifica finale |
| Immagini | scene image lane, pHash per lista, watermark domain gate, per-scene portrait scope | proximity retrieval, dedup episodico, certificato pixel anche su pin/cache/Drive |
| Typewriter date/data | date_motion_family + numeric motions e cadence test | reveal schedule canonica, selector e goldens frame/audio |
| Sound typewriter | SFX per phrase/chain | typing-specific cue su reveal effettiva, policy off/auto/fixed |
| SFX overlays YES/NO | group/default/legacy policy, fixed cue, transition, collapse AtMS | global policy esplicita, frame clock/cooldown, audio stem proof |

## Sequenza di lavoro proposta (dipendenze)
1. In parallelo R61-03 eventi, R61-04 phrase policy, R61-07 image gate, R61-11 geografia. Iniziare fixture di R61-13 subito, non alla fine.
2. R61-01 e R61-02 (dipendono dal fact/event ID di R61-03). R61-05 è la barriera di scheduling; definire subito la matrice di conflitto coordinandola con R61-01/02.
3. R61-06 proximity image lane usa R61-05 e R61-07; R61-12 geometria/contrasto può avanzare separatamente.
4. R61-08 typewriter reveal (dipende da scheduling/date); R61-09 segue R61-08; R61-10 policy generale audio con clock comune, condividere il contract con R61-09.
5. R61-13 release integrata, replay, canary e certificazione. Non rilasciare claim di chiusura dal solo SUCCEEDED.

## Criteri comuni
- Nessuna nuova SSOT duplicata, nessun bypass per pin/cached/legacy, nessuna fallback silenziosa. PipelineGen rispetta PostgreSQL+pgvector media SSOT e AssetCommitter.
- Rifiuto required prima del render, optional omit con reason. Log a cardinalità controllata; artifact per job con IDs. Segment cert brevi e deterministic replay prima del full render, conservare timeline base bianca.
- Non presentare snippets come patch compilate. In ciascun ticket raccogliere regressione rossa, verde, fixture, commit, test e prova runtime. Audio R61 da ascoltare e misurare separatamente.
