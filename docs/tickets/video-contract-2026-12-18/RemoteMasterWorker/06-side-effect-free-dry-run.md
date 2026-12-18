# VC-06 — Dry run video completo senza effetti collaterali

Priorità: P0 · Master 51 + Producer 77  
Stato: `/api/v1/jobs/validate` ora passa dallo stesso `submitJobCore` del
submit con `DryRun=true`. Producer 77, snapshot completo dei side effect e
prova con receipt/certificati live restano aperti. Il gate Master ora rifiuta
anche quando manca un Worker live con l'executor di assembly richiesto.

## Evidenza

Entrambe le route usano la catena canonica del submit: risoluzione read-only,
validazione asset e certificati, capability, finestre/GOP, receipt, URL/SSRF,
quota e preflight di pubblicazione. Gli URL `source_uri`/`url` nelle runtime
assets vengono validati anche sul submit sincrono e sul dry run. Test mirati
confermano rifiuto identico di un URL loopback e assenza di righe job/task/
forwarding sui percorsi di dry run. Manca una prova completa di ogni tabella,
registry/cache e receipt positivo con snapshot Worker live. In produzione, la
capability di certificazione e quella di assembly sono controllate separatamente
prima di ammettere il piano.

## Implementazione

1. Il submit e il dry run usano `submitJobCore` e gli stessi validatori di piano.
   La modalità dry run legge solo registry/snapshot; non crea job, prenotazioni,
   lease, outbox, download, prewarm, task o processi FFmpeg.
2. Entrambi i percorsi controllano anche gli URL delle runtime assets con la
   policy SSRF esistente, prima di ogni scrittura. Il submit normale riutilizza
   gli stessi binding già validati.
3. Se manca un certificato, restituire un errore dedicato e istruzioni per la
   richiesta di certificazione separata; niente certificazione implicita.
   Registry Worker assente o capability di certificazione/assembly non pronta
   restituiscono 503 retryable, senza accettare il job.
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

