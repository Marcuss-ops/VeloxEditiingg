# VC-01 — Accesso autorizzato e prova di deploy

Priorità: P0 · Master 51 + Worker 57  
Stato: aperto; installazione finale e verifica post-deploy non eseguite.

## Evidenza

Il Master 51 è questo host e il percorso canonico è
`scripts/operator/deploy-production.sh --local`: non richiede SSH al Master,
ma la convergenza aggiorna l'env root-owned e il servizio locale. L'utente ha
escluso `sudo`, quindi il pin attivo in `/etc/velox-server.env` è rimasto
immutato. L'immagine Master firmata e scaricata localmente è
`ghcr.io/marcuss-ops/velox-server@sha256:caa743d5d1c3bd194978db4908b5aa93899fe9c121b5be181575d45830b6e29e`
(commit `25b15101`).

Il Worker 57 è raggiungibile da FleetController con identità mTLS immutabile
`host_57_129_132_133`; il nuovo Worker firmato e scaricato localmente è
`ghcr.io/marcuss-ops/velox-worker@sha256:becc5217bf9bec34c9541f707e83e28d1a04cc3f0f33f7b8e30526f99ca36eac`
(v1.4.71). L'ultimo inspect lo riporta connesso e `HEALTHY`, zero slot attivi,
ma schedulato `DRAINING`; digest/versione non sono restituiti dall'inspect
attuale. Il Worker nuovo non è installato perché la sua chiave pubblica di
trust del receipt deve prima essere provisionata dal Master aggiornato. I due
canary non sono provati.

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

