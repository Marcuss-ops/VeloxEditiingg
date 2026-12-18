# VC-07 — Receipt firmato del piano validato

Priorità: P0 · Master 51 + Worker 57  
Stato: Ed25519 receipt V1 integrato nel submit/FINALIZE del Master e verificato
dal Worker prima dell'assembly. La chiave privata è stata provisionata nel
volume persistente locale del Master e la chiave pubblica è disponibile per
Fleet; non è ancora installata sul Worker 57 perché il Master aggiornato non è
in esecuzione. Restano revoca individuale, prova live e rotazione verificata.

## Obiettivo e contratto

Il Master deve firmare il piano canonicale e le prove verificate. Il receipt
contiene schema/versione, plan SHA-256, validator version, asset SHA/size e
certificate digest, policy codec, issuance/expiry, nonce/revocation id e
firma. La firma usa Ed25519: chiave privata Master in OpenBao; chiave pubblica
verificata/pinnata sul Worker. Non riusare la HMAC del callback artifact come
chiave condivisa Worker.

## Implementazione

1. Definire canonical JSON byte-stable e fixture golden; includere ogni campo
   che può cambiare il rendering, le finestre e la consegna.
2. Firmare solo dopo esito positivo del validatore VC-06. Il receipt attuale è
   breve-lived; completare audience vincolata al Master/Worker pool e revoca
   individuale per piano/certificato.
3. Passare il receipt nel TaskOffer; il Worker verifica firma, scadenza,
   revoca, protocollo, hash del piano e tutte le SHA/size effettive prima di
   acquisire risorse o eseguire il renderer.
4. Il bootstrap Worker rifiuta configurazione mancante/malformata in
   produzione; completare provisioning della chiave pubblica tramite la
   configurazione Fleet protetta e piano di rotazione.
5. Il Master ricontrolla il receipt al finalize e rifiuta piani modificati o
   prove che non corrispondono più al registry.

## Verifica e accettazione

- Alterazione singola di piano, asset, certificato, scadenza o profilo invalida
  il receipt.
- Firma errata, chiave sconosciuta, receipt scaduto/revocato e protocollo futuro
  rifiutati prima di FFmpeg.
- Retry dello stesso submit mantiene plan identity/receipt idempotenti entro la
  validità; piano corretto richiede nuovo hash e nuova validazione.
- Rotazione chiavi sovrapposta e rollback verificati prima dell'enforce.

