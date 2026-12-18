# VC-03 — Registro persistente dei certificati video

Priorità: P0 · Master 51  
Stato: storage per SHA/revisione esistente; test di migrazione/retention e
provenienza del certifier da consolidare.

## Evidenza

Il Master persiste `VideoSourceCertificateV1` tramite registry indicizzato da
SHA-256 e preparation revision. La validazione rifiuta hash/size/profilo,
frame count, durata, extradata o keyframe incoerenti; inserimenti concorrenti
con prove diverse sono rifiutati. La cache probe Worker è anch'essa ancorata a
SHA e versione del formato persistito.

## Implementazione

1. Pin di schema versione, SHA sorgente, size, revisione profilo/certifier,
   CFR/timing policy, frame count esatto, timebase e indice keyframe.
2. Registrazione atomica e immutabile; solo un'espansione esplicita di campi
   non conflittuali è permessa. Una prova preesistente non può essere
   sovrascritta da output concorrente differente.
3. Invalidare logicamente le prove quando cambia schema/profilo/certifier;
   non cancellare prove ancora referenziate da receipt/job attivi.
4. Migrazioni forward-only e fixture legacy che dimostrino apertura del DB e
   lettura delle prove precedenti senza reinterpretare metadata mancanti.
5. Esporre conteggi/età/versione registry tramite endpoint admin/metriche già
   esistenti, senza interrogazione diretta SQLite da operatori.

## Verifica e accettazione

- Gara concorrente stessa prova converge; prova conflittuale fallisce chiusa.
- SHA diverso, size diverso, revisione scaduta o JSON corrotto non è riusato.
- Test migration upgrade e retention non cancellano certificati referenziati.
- La risoluzione ripetuta non lancia un altro probe completo.

