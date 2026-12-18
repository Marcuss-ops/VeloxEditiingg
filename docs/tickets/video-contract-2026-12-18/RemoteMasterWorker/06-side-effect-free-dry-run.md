# VC-06 — Dry run video completo senza effetti collaterali

Priorità: P0 · Master 51 + Producer 77  
Stato: `/api/v1/jobs/validate` e dry-run submit esistono; semantica video
completa non ancora provata.

## Evidenza

Il Master ha validazione senza job/render/download e il dry run sul submit
restituisce un riepilogo del payload. Non è ancora dimostrato che entrambi
eseguano lo stesso validatore certificati + capability + GOP + receipt del
submit finale; lo schema `dry_run` non simula il piano remoto completo.

## Implementazione

1. Estrarre una funzione pura `ValidateRemoteVideoPlan` usata da submit e dry
   run. Essa valida schema, piano canonicale/hash, identità SHA/size, certificati
   correnti, finestre, codec/GOP e capability del worker idoneo.
2. La modalità dry run legge solo registry/snapshot; non crea job, prenotazioni,
   lease, outbox, download, prewarm, task o processi FFmpeg.
3. Se manca un certificato, restituire un errore dedicato e istruzioni per la
   richiesta di certificazione separata; niente certificazione implicita.
4. Restituire tutti gli errori con asset/segment id e campo, in una risposta
   machine-readable, senza mascherarli come warnings.
5. In caso positivo emettere un receipt breve-lived secondo VC-07, senza
   prenotare worker né consumare slot.

## Verifica e accettazione

- Snapshot completo di righe/contatori prima e dopo dry run valido/invalido:
  nessuna differenza; filesystem/cache e worker invariati.
- Submit e dry run producono lo stesso risultato di validità per lo stesso
  manifest e snapshot.
- Piano alterato dopo il dry run non conserva validità o receipt.
- Batch intake usa lo stesso validatore puro per ogni item.

