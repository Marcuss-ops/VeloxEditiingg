# Ripristinare smoke autenticato /api/v1/jobs

Stato: OPEN — remediation non implementata
Priorità: P1
SHA auditato: `21e98d24c607d4491f2289c7539876c23790a0bb`
Fonte: https://github.com/Marcuss-ops/VeloxEditiingg/actions/runs/49670845098

## Evidenza e impatto
Nightly fallisce prima di chiamare API: FATAL VELOX_ADMIN_TOKEN not present in the production Environment; VELOX_MASTER_URL nei log https://velox.example.com, da verificare se placeholder. Non dimostra outage del servizio.

## Procedura
1. Aprire Settings > Environments > production, verificare accesso del workflow e configurazione del secret VELOX_ADMIN_TOKEN con scope minimo richiesto dallo smoke. Non incollare token in repo, issue o log; ruotare se esposto.
2. Verificare variabile VELOX_MASTER_URL contro endpoint TLS ufficiale di produzione; rifiutare placeholder, schema non HTTPS e URL non autorizzato nel preflight. Non cambiare endpoint sulla base di supposizioni.
3. Controllare .github/workflows/nightly-jobs-smoke.yml e Makefile jobs-smoke; confermare environment, binding secrets/vars e tool make/curl/jq. Conservare fail-closed su token mancante.
4. Eseguire workflow_dispatch se previsto o prossimo run autorizzato. Testare prima staging, poi smoke read-only produzione con token dedicato; se il target effettua mutazioni, usare fixture isolate e cleanup esplicito.
5. Verificare HTTP status, schema e invarianti dei job; distinguere 401/403, DNS/TLS, timeout e contratto. Registrare solo dati redatti, SHA e run. Aggiungere fixture negative per token assente/placeholder senza contattare produzione.

## Definition of done
- [ ] Due smoke consecutivi verdi; nessun secret in log; endpoint reale confermato e test di contratto effettivamente eseguito.
- [ ] Allegare SHA, comandi e log; aggiornare stato soltanto con evidenza.

## Rollback
Revert con nuovo commit in caso di regressione; non riscrivere main né disabilitare gate.
