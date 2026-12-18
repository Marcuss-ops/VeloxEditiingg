# VC-10 — Rollout graduale e regressione di produzione

Priorità: P1 · Producer 77 + Master 51 + Worker 57  
Stato: immagini Master e Worker firmate (`v1.4.71` Worker) e scaricate in
locale, non installate. Rollout finale sospeso finché il Master non può essere
aggiornato rispettando il vincolo no-sudo, Producer 77 non integra il preflight
e i P0 non sono verificati end-to-end.

## Ordine

1. Backup coerente di DB e configurazioni tramite procedure supportate.
2. Migrazioni additive compatibili con versione precedente.
3. Worker 57 con certifier, receipt verification e output validation; readiness
   rossa se una dipendenza richiesta è mancante.
4. Master 51 con registry, validatore, signer e capability API.
5. Producer 77 adotta discovery, cert/readback, dry-run, receipt e retry
   idempotenti.
6. Canary Garlasco 06 e Malanga 01; enforce inizialmente sul perimetro canary.
7. Estensione controllata a traffico restante, osservando rejection e overhead.

## Regressioni negative obbligatorie

- finestra un frame oltre sorgente;
- asset sostituito dopo certificazione;
- piano alterato dopo dry-run;
- capability persa per worker non raggiungibile;
- retry PREPARE dopo timeout senza job duplicati;
- receipt scaduto/alterato/revocato;
- output corrotto dopo FFmpeg exit 0;
- restart Worker dopo assembly e upload Drive interrotto.

## Rollback

Disabilitare l'enforce soltanto tramite una configurazione esplicita e
versionata, preservando la validazione già compatibile. Rollback immagine per
digest firmato; non rimuovere certificati, receipt audit o output in consegna.
Il worker rimane drenato quando readiness/smoke non è verificato.

## Chiusura

Allegare digest firmati e installati, backup/migration proof, health/ready,
capability autenticata, esiti dei test negativi e i due receipt canary. Un run
CI verde o un'immagine pubblicata non costituiscono prova di rollout.

