# VC-08 — Verificare l'output prima di dichiarare ASSEMBLED

Priorità: P0 · Worker 57 + Master 51  
Stato: il fast packet-copy path richiede un probe indipendente con frame
decodificati, confronto al piano, verifica tracce/profilo/durata e registra
`VERIFIED_OUTPUT` con il tempo di probe. La registrazione dell'artefatto ora
rifiuta metadata muxer non verificati e riusa soltanto l'evidenza `ffprobe`
prodotta dal gate. Restano rollout, benchmark e test di recovery end-to-end.

## Evidenza

Il fast assembler chiama `verifyFinalVideoOutput` prima di `artifactFromFile`:
il primo esegue il probe indipendente e confronta i frame decodificati e il
profilo col piano. Il helper di registrazione riusa questo risultato per non
eseguire un secondo probe completo. È stato chiuso anche il bypass difensivo:
metadata del muxer senza `Probe=ffprobe` e `ProbeStatus=VERIFIED_OUTPUT` vengono
rifiutati, così un nuovo caller non può trasformarli in prova dell'output.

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
- Metadata muxer senza esito indipendente non può saltare il probe; metadata
  verificati possono essere riusati senza un secondo probe.
- Frame count/durata/codec diversi dal piano rifiutati.
- Output valido passa a `ASSEMBLED`; Worker libera slot solo dopo output
  persistito e verificato.
- Test restart fra assembly, verifica e delivery non duplica output né upload.
- Benchmark rappresentativo quantifica overhead probe rispetto al muxer.

