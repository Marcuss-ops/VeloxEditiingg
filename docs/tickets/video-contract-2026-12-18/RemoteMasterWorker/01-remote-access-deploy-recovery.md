# VC-01 — Accesso autorizzato e prova di deploy

Priorità: P0 · Master 51 + Worker 57  
Stato: aperto; installazione finale e verifica post-deploy non eseguite.

## Evidenza

Il Master 51 è questo host e il percorso canonico è
`scripts/operator/deploy-production.sh --local`: non richiede SSH al Master.
Il Worker 57 è raggiungibile da FleetController con identità mTLS immutabile
`host_57_129_132_133`; update e stato possono essere controllati attraverso
Fleet. `fleetctl inspect` riporta digest, versione, heartbeat, readiness e
operazioni. Lo stato attuale visto nel report operativo era `DRAINING` a causa
dell'asset smoke in quarantena. Le immagini `v1.4.70` sono firmate ma non
installate; i due canary non sono provati.

## Implementazione

1. Conservare il deploy locale Master; verificare il resolver e l'env effettivo
   prima di installare, mantenendo impostazioni operatore come la retention.
2. Aggiornare Worker 57 via FleetController usando il digest immutabile; non
   modificare `worker_id` e non usare SSH se Fleet può eseguire l'operazione.
3. Dopo ciascun deploy autenticare `/health`, `/ready`, capability e digest
   effettivo. Registrare versione, commit, configurazione enforce e timestamp.
4. Se Fleet non consente una diagnostica richiesta, usare SSH soltanto per la
   lettura o la specifica manutenzione autorizzata del Worker; mai SSH al 51.
5. Se l'asset smoke rimane `QUARANTINED`, documentare la causa e ripristinarlo
   attraverso la riconciliazione verificata; non cancellare la quarantena o
   riattivare il Worker per bypassarla.

## Verifica e accettazione

- Il Master riporta digest esatto, modalità enforce e readiness autenticata.
- Il Worker è `in_sync` sul digest atteso, con sessione attiva e readiness
  leggibile; l'ID mTLS non cambia.
- Deploy ripetuto e rollback sono verificati con un digest già firmato.
- Viene conservata una prova post-deploy non contenente segreti.

## Rollout e rollback

Master local-only con backup canonico previsto dallo script. Worker via Fleet.
Se readiness fallisce, rollback al digest firmato precedente e nessuna
riattivazione finché smoke e capability non risultano corretti.

