# Ripristinare smoke autenticato /api/v1/jobs

Stato: BLOCKED_EXTERNAL — preflight fail-closed e fixture negative implementati e verificati il 2026-12-16; smoke reale bloccato da secret/endpoint di produzione non disponibili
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

## Esito locale 2026-12-16
- [x] `scripts/api/jobs_smoke.sh --preflight`: valida prerequisiti, `VELOX_ADMIN_TOKEN` (env o TOKEN_FILE, senza stamparlo), URL master. Rifiuta token mancante, URL assente in modalita produzione (`VELOX_SMOKE_REQUIRE_HTTPS=1`), placeholder (`velox.example.com`, `*.example.com`, `example.org`, `example.net`, `*.example`, `*.invalid`, `placeholder`), schema non http/https, HTTP in produzione, credenziali in URL, query/fragment, porta non numerica, loopback in produzione, host non presente in `VELOX_ALLOWED_MASTER_HOSTS`. Il preflight non chiama la rete e stampa solo target/destinazione.
- [x] `.github/workflows/nightly-jobs-smoke.yml`: rimosso default placeholder `https://velox.example.com`; `VELOX_MASTER_URL` preso solo da `vars.VELOX_MASTER_URL`; aggiunti `VELOX_SMOKE_REQUIRE_HTTPS=1` e `VELOX_ALLOWED_MASTER_HOSTS` opzionale; step fixture negative prima dello smoke; chiamata `--preflight` prima di `make jobs-smoke`; resta fail-closed su token mancante.
- [x] `tests/smoke/jobs_smoke_preflight_test.sh`: 8 casi locali (preflight valido senza rete e senza leak token; token mancante; placeholder; HTTP in produzione; URL mancante in produzione; host non autorizzato; credenziali in URL; schema non http) -> tutti PASS.
- [x] `bash -n scripts/api/jobs_smoke.sh` OK; YAML `nightly-jobs-smoke.yml` e `shellcheck.yml` validi con `yaml.safe_load`; nuovo script aggiunto alla lista shellcheck.
- [x] Limiti dichiarati: `VELOX_ADMIN_TOKEN` e `VELOX_MASTER_URL` reali di produzione non sono disponibili in locale; workflow_dispatch, smoke staging e produzione non eseguiti; i due smoke consecutivi verdi della DoD non sono quindi verificati; endpoint TLS reale e allowlist `VELOX_ALLOWED_MASTER_HOSTS` da confermare in Settings > Environments > production / Repository variables; invarianti di contratto e cleanup non testati contro servizio live.

## Rollback
Revert con nuovo commit in caso di regressione; non riscrivere main né disabilitare gate.
