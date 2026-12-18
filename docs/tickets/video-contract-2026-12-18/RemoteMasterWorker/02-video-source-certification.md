# VC-02 — Rendere obbligatoria la certificazione preventiva delle sorgenti

Priorità: P0 · Producer 77 + Master 51 + Worker 57  
Stato: il certifier esiste; gate Producer pre-render non verificato.

## Evidenza

`video.source.certify.v1` verifica sul Worker una sorgente completa, SHA-256,
size, stream H.264, CFR, timestamp origin, frame count esatto e keyframe. I
risultati sono riusati per SHA e revisione del profilo. Il Master registra la
prova persistente; prewarm può chiedere `certify_video` e il readback distingue
accettazione dalla conclusione. Questo è già il percorso corretto da riusare,
non un secondo certifier per episodio.

## Implementazione

1. Producer 77 invia gli asset definitivi con SHA-256 e size e richiede il
   prewarm/certify durante il rendering o prima di creare il piano finale.
2. Il Producer attende il readback `ready` con certificato che corrisponde a
   SHA, size, profilo e revisione. Una richiesta accodata non è certificazione.
3. Il submit finale rifiuta una sorgente video senza certificato corrente,
   salvo i flussi deferred previsti esplicitamente dal contratto PREPARE/
   FINALIZE. L'errore indica asset e segmenti coinvolti.
4. Probe fallito o metadata incompleti non generano una prova. Le sorgenti VFR
   restano rifiutate finché non esiste una timeline VFR supportata.
5. Il probe resta legato a hash immutabile e versione/revisione del certifier;
   un nuovo contenuto richiede nuova certificazione.

## Verifica e accettazione

- Asset riutilizzato: un solo probe completo, poi riuso persistente per SHA.
- File cambiato mantenendo lo stesso Drive ID: il nuovo SHA non riusa la prova.
- Probe incompleto/VFR: errore permanente e diagnostico prima del rendering.
- Timeout del prewarm: readback/retry idempotente senza duplicare job o probe.
- Nessuna modifica alle autenticazioni Producer/Master.

## Dipendenze e rilascio

Richiede integrazione nel repository Producer 77, fuori da questa repo. Master
enforce solo dopo il rollout coordinato, mantenendo PREPARE/FINALIZE deferred.

