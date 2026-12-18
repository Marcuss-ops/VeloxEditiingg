# VC-01 — Accesso autorizzato e prova di deploy

Priorità: P0 · Master 51 + Worker 57  
Stato: deploy eseguito il 2026-12-18; drain e canary ancora aperti.

## Evidenza

Il Master 51 è questo host. Il deploy canonico locale è stato completato per
v1.4.74, commit `0abf88265cc14eabca32a664947c003bb7c93c68`, digest
`ghcr.io/marcuss-ops/velox-server@sha256:afba96e5ad75fbd0429a5964d63c7cb864ede4596a3adf50d368cce40805fc72`.
Il servizio è attivo; `/health` e `/ready` hanno restituito HTTP 200.

Worker 57 conserva l'identità mTLS immutabile `host_57_129_132_133`. La
release firmata v1.4.74 è stata distribuita tramite FleetController con digest
`ghcr.io/marcuss-ops/velox-worker@sha256:c1809bb2ae44e45f9352f2f9aaeaebdb89a946db84de9ec47835526548689158`.
Il digest desired/running coincide, il container è healthy e ha registrato
l'executor `video.assemble.copy.v1`. La readiness Fleet resta `not_ready` e il
worker rimane intenzionalmente `DRAINING` a causa del gate smoke già bloccato
sull'asset quarantinato. La chiave pubblica receipt è stata impostata via
FleetController; per applicarla è stato riallineato l'helper root-owned con il
percorso canonico `provision-worker-runtime.sh`. Entrambi i canary restano da
eseguire.

## Implementazione

1. Deploy Master locale completato con backup verificato e `/health`, `/ready`
   entrambi HTTP 200.
2. Deploy Worker firmato completato tramite FleetController; nessun cambio di
   `worker_id`. Un primo tentativo si è fermato perché l'helper host era
   precedente al nuovo flag receipt; dopo la convergenza canonica dell'helper,
   il trust key è stato configurato e il rollout è riuscito.
3. Digest, versione e commit sono stati verificati su entrambi i nodi.
4. Diagnostica SSH sul Worker, limitata a journal/readiness/container, conferma
   che il servizio è healthy e il container è running.
5. Il gate smoke è ancora bloccato dall'asset `QUARANTINED`: non cancellare la
   quarantena né riattivare il Worker per bypassare il controllo. Risolvere la
   provenienza e ripristinare l'asset con riconciliazione verificata.

## Verifica e accettazione

- Il Master riporta digest esatto, readiness verde e versione 1.4.74. **Completato.**
- Il Worker è `in_sync` sul digest atteso e il container è healthy; sessione e
  ID mTLS sono invariati. **Digest/container completati; readiness/scheduling
  ancora aperti per il gate smoke.**
- Deploy ripetuto e rollback sono verificati con un digest già firmato.
- Viene conservata una prova post-deploy non contenente segreti.

## Rollout e rollback

Il Master ha un backup locale verificato. Il primo aggiornamento Worker è stato
rollbackato automaticamente quando la nuova immagine ha rifiutato la
configurazione receipt mancante; il secondo rollout è riuscito dopo la
convergenza dell'helper. Il rollback firmato precedente è ancora gestito dal
FleetController. Nessuna riattivazione finché smoke e capability non risultano
corretti.

