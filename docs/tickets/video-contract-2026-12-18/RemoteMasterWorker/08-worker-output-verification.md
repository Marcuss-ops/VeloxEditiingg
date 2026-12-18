# VC-08 — Verificare l'output prima di dichiarare ASSEMBLED

Priorità: P0 · Worker 57 + Master 51  
Stato: il fast packet-copy path richiede ora un probe indipendente con frame
decodificati, confronto al piano, verifica tracce/profilo/durata e registra
`VERIFIED_OUTPUT` con il tempo di probe. Restano rollout, benchmark e test di
recovery end-to-end.

## Evidenza

`artifactFromFile` calcola SHA-256 e size. Se il caller passa metadata nativi,
salta il probe indipendente; il fast assembler può quindi consegnare sulla base
dei contatori del muxer senza contare i frame decodificabili dal file finale.
Il publisher ha già un probe ffprobe con `-count_frames`; va usato nel gate
finale, non solo come enrichment opzionale.

## Implementazione

1. Verificare l'output prima della registrazione come artifact assembly; il
   risultato è distinto da un semplice exit code FFmpeg.
2. Dopo assembly verificare file regolare e size/hash, decodificabilità,
   stream video/audio attesi, `nb_read_frames`, durata, frame rate/timebase,
   dimensioni, codec/extradata e timeline.
3. Confrontare frame count con il piano canonicale, includendo overlay,
   transizioni e sovrapposizioni; il confronto non usa soltanto durata × FPS.
4. Errori producono `OUTPUT_VALIDATION_FAILED`; non dichiarare upload/delivery
   o SUCCEEDED.
5. Persistenza outbox conserva output valido e verification receipt; retry
   delivery riprende dallo stesso hash senza rifare assembly.
6. Misurare costo probe separatamente ed esporre durata/failure metric.

## Verifica e accettazione

- FFmpeg exit 0 con output troncato/corrotto o tracce mancanti non è accettato.
- Frame count/durata/codec diversi dal piano rifiutati.
- Output valido passa a `ASSEMBLED`; Worker libera slot solo dopo output
  persistito e verificato.
- Test restart fra assembly, verifica e delivery non duplica output né upload.
- Benchmark rappresentativo quantifica overhead probe rispetto al muxer.

