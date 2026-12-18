# VC-08 — Verificare l'output prima di dichiarare ASSEMBLED

Priorità: P0 · Worker 57 + Master 51  
Stato: SHA-256/size e metadata muxer esistono; verifica indipendente completa
non è obbligatoria nel fast packet-copy path.

## Evidenza

`artifactFromFile` calcola SHA-256 e size. Se il caller passa metadata nativi,
salta il probe indipendente; il fast assembler può quindi consegnare sulla base
dei contatori del muxer senza contare i frame decodificabili dal file finale.
Il publisher ha già un probe ffprobe con `-count_frames`; va usato nel gate
finale, non solo come enrichment opzionale.

## Implementazione

1. Aggiungere uno stato `VERIFYING_OUTPUT` tra assembly e `ASSEMBLED`.
2. Dopo assembly verificare file regolare e size/hash, decodificabilità,
   stream video/audio attesi, `nb_read_frames`, durata, frame rate/timebase,
   dimensioni, codec/extradata e timeline.
3. Confrontare frame count con il piano canonicale, includendo overlay,
   transizioni e sovrapposizioni; il confronto non usa soltanto durata × FPS.
4. Errori producono `FAILED_OUTPUT_VALIDATION` non retryable finché il piano
   non cambia; non dichiarare upload/delivery o SUCCEEDED.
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

