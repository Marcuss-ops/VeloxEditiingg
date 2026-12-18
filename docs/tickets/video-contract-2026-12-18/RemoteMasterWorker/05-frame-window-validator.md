# VC-05 — Validazione esatta delle finestre video e dei limiti GOP

Priorità: P0 · Master 51 + Producer 77 + Worker 57  
Stato: il gate packet-copy verifica ora che la finestra CFR abbia il conteggio
frame esatto e termini su un keyframe certificato o alla fine del file. Il wire
V2 accetta anche `source_start_frame` + `source_frame_count` e li lega al
certificato e ai campi temporali legacy; il Producer non li invia ancora e la
modalità obbligatoria attende la migrazione coordinata.

## Evidenza

Il piano V2 lega segmenti ad asset/hash, coordinate frame della timeline e
`frame_count`. Le finestre sorgente possono dichiarare anche l'intervallo
esplicito `[source_start_frame, source_start_frame + source_frame_count)`;
Master e Worker lo verificano contro certificato CFR, hash, conteggio frame e
microsecondi compatibili. Il validatore usa il limite di durata derivato dalla
certificazione esatta, e il gate packet-copy richiede confini certificati e
closed GOP. Restano migrazione del Producer, obbligo del nuovo wire e
diagnostica `WINDOW_PAST_SOURCE` uniforme.

## Implementazione

1. Definire nel contratto una sola rappresentazione canonica delle finestre:
   coordinate frame incluse/escluse con rate razionale certificato; conversioni
   da microsecondi devono essere esatte e non ambigue.
2. Validare `0 <= start < end <= certified_frame_count`; non correggere né
   troncare finestre invalide.
3. Emettere errore strutturato non retryable con asset, segmenti, frame richiesti,
   frame disponibili e overflow. Il Producer può correggere solo il segmento.
4. Separare range valido da compatibilità stream-copy: ogni taglio deve
   coincidere con access point indipendenti attestati; altrimenti preparare
   frammenti esatti prima del packet mux o rifiutare. Il gate Worker/shared ora
   controlla esatta corrispondenza frame e confine GOP finale.
5. Applicare lo stesso validatore al submit, dry run e lato Worker; completare
   la migrazione del Producer al wire frame esplicito e la diagnostica stabile.

## Verifica e accettazione

- Fixture per start 0, end uguale a frame count, end +1, end==start, negative,
  overflow e rate frazionario.
- Il singolo frame finale valido è accettato; quello oltre il limite è rifiutato.
- Taglio interno GOP senza preparazione esatta non avvia FFmpeg assembly.
- Nessun clamp/troncamento automatico e nessun `SUCCEEDED` editoriale falso.

