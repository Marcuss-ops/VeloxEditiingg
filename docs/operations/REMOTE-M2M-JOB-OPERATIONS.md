# Velox — Collegamento Master/Client per job M2M

## Stato verificato

Il Creator operativo è la macchina:

```
pierone@77.93.152.122
```

Il servizio PipelineGen/Creator è attivo come `pipelinegen.service` e ascolta su:

```
http://77.93.152.122:8000
```

Verifiche completate:

- `GET /health` risponde `200`;
- `GET /ready` risponde `200`;
- `POST /api/v1/jobs` senza credenziali risponde `401`;
- il Creator può inviare il payload completato al render master;
- il render master può assegnare il task a un subworker.

Job di prova verificato:

```
job_1788115346956711063_5794794c
```

Risultato:

```
status: SUCCEEDED
render attesi: 5
render riusciti: 5
render falliti: 0
output: UPLOADED
```

Il test è stato inviato dalla macchina remota stessa e seguito fino alla fine senza intervento manuale.

> Nota: il payload aveva `assemble_final: false`. Ha verificato submit, autenticazione, coda, rendering, documentazione e upload dei 5 clip singoli. Non ha prodotto un unico video finale assemblato.

Il successivo job da 40 clip (`job_1788116640302762695_f27a4b0d`) è terminato con successo, ma fu eseguito prima della correzione del routing: `RENDERINGGEN_QUEUE_URL` era vuoto e il render finale venne eseguito localmente dal Master. Quel job non è una certificazione del routing verso worker.

Il routing è stato corretto il 30 agosto 2026. Ora è configurato:

```text
RENDERINGGEN_QUEUE_URL=http://51.91.11.36:8000
```

Il `77` crea e trasferisce clip, audio e scene. Il `51.91.11.36` è il render master/orchestrator: riceve il Creator push, prepara il task e lo assegna ai subworker video registrati al `51`. Il `77` non deve assemblare né renderizzare il video finale.

## Architettura

```
Creator / PipelineGen — 77.93.152.122
          |
          | Creator push
          v
Render master/orchestrator: 51.91.11.36:8000
          |
          | gRPC task placement + asset prefetch
          v
Subworker video del render master
          |
          v
Google Drive / Social Editor
```

Il Creator deve conoscere soltanto:

```
VELOX_MASTER_URL
VELOX_CLIENT_ID
VELOX_M2M_SECRET
```

Non deve ricevere token amministrativi, credenziali Drive, certificati worker o dettagli interni del codec.

## Credenziali M2M

Sul Master è stato creato il client:

```
computer-editor-77-01
```

La configurazione privata è salvata sul Master in:

```
/home/pierone/computer-editor-77-01.env
```

Il file contiene il secret M2M e non deve essere committato, pubblicato o incluso nei log. Per trasferirlo a un altro computer usare un canale sicuro e poi impostare permessi `600`.

Contenuto atteso, con secret omesso:

```bash
VELOX_MASTER_URL=http://77.93.152.122:8000
VELOX_CLIENT_ID=computer-editor-77-01
VELOX_M2M_SECRET=<secret-privato>
```

Il client M2M di polling dispone dello scope:

```
jobs.submit
```

Lo stesso scope consente di scaricare l'output del job proprietario da
`GET /api/v1/jobs/{job_id}/artifact` e di interrogare gli header con `HEAD`.
Il Master supporta `Range`/`If-Range` e restituisce digest SHA-256, ETag e
dimensione; il client deve verificare l'hash prima di riutilizzare o pubblicare
il file.

## Invio di un job

Il contratto canonico attualmente attivo per `POST /api/v1/jobs` è
`SubmitJobRequest`: il client invia i campi tipizzati direttamente nel body.
Il producer deve inviare il `CompiledRenderPlanV2` completo nei due campi top-level
`compiled_render_plan_json` e `compiled_render_plan_sha256`. Il Master conserva
quei byte e li valida. I piani con `stock_pool` (folder Drive, selezione
`shuffle` e segmenti `stock_pool_slot`) vengono espansi dal Master e instradati
al percorso copy-only `video.assemble.copy.v1`. Prima del FINALIZE, il Master
richiede tramite `video.source.certify.v1` una probe read-only dei byte completi
di ogni sorgente video senza certificazione valida, non solo dei file Drive.
Il worker risolve le sorgenti nella propria cache e assembla in packet-copy;
non vengono creati task di preparazione o frammenti
MP4 intermedi. I vecchi ID prepare/slice sono solo leggibili nello storico e
non sono più pubblicizzati dal worker. Se i file del pool hanno profili o
parametri H.264 incompatibili, il job fallisce senza ricodifica.

Per usare il pool con stream copy, il folder deve essere omogeneo rispetto al
profilo del piano, inclusi livello H.264, timebase e codec extradata (SPS/PPS).
Non basta che i file siano tutti MP4 o H.264: per esempio, un pool con livelli
4.0 e 4.1 non è concatenabile secondo il profilo `VELOX_ASSEMBLY_READY_V1`.
I piani senza `stock_pool` mantengono il percorso copy per asset già certificati.
Il Master non compila un piano alternativo e non deduce il profilo dal flag del
worker.

Esempio:

```bash
set -a
. /path/to/computer-editor-77-01.env
set +a

IDEMPOTENCY_KEY="matt-damon-5-$(date -u +%Y%m%dT%H%M%SZ)"
PLAN_JSON=/path/to/compiled-render-plan-v2.json
PLAN_SHA256="$(sha256sum "$PLAN_JSON" | awk '{print $1}')"

jq -n \
  --rawfile plan "$PLAN_JSON" \
  --arg plan_sha256 "$PLAN_SHA256" \
  --arg job_type "scene.composite.v1" \
  --arg video_name "Matt Damon — fMP4 verification" \
  --arg script_text "Producer-owned compiled render plan" \
  --arg idem "$IDEMPOTENCY_KEY" \
  '{
    job_type: $job_type,
    video_name: $video_name,
    script_text: $script_text,
    compiled_render_plan_json: $plan,
    compiled_render_plan_sha256: $plan_sha256,
    delivery_plan: [{destination_id: "local-fallback"}],
    idempotency_key: $idem
  }' > /tmp/velox-job.json

curl --fail-with-body -sS \
  -X POST "$VELOX_MASTER_URL/api/v1/jobs" \
  -H "Authorization: Bearer $VELOX_M2M_SECRET" \
  -H "Content-Type: application/json" \
  -H "X-Request-ID: $VELOX_CLIENT_ID-$IDEMPOTENCY_KEY" \
  --data-binary @/tmp/velox-job.json
```

La risposta accettata è `HTTP 202` e contiene il `job_id`.

## Polling autonomo

Per leggere lo stato:

```bash
JOB_ID="job_xxx"

curl --fail-with-body -sS \
  "$VELOX_MASTER_URL/api/v1/jobs/$JOB_ID" \
  -H "Authorization: Bearer $VELOX_M2M_SECRET" \
  -H "Accept: application/json" | jq .
```

Il client termina il polling quando `status` è:

```
SUCCEEDED  -> completato
FAILED     -> errore
CANCELLED  -> annullato
```

Per `PENDING` e `RUNNING` deve attendere e riprovare. Un intervallo iniziale di 5 secondi è sufficiente; aumentarlo gradualmente fino a 30 secondi per job lunghi.

Esempio:

```bash
while true; do
  response=$(curl --fail-with-body -sS \
    "$VELOX_MASTER_URL/api/v1/jobs/$JOB_ID" \
    -H "Authorization: Bearer $VELOX_M2M_SECRET") || exit 1

  status=$(printf '%s' "$response" | jq -r '.status // .job.status // "UNKNOWN"')
  printf 'job=%s status=%s\n' "$JOB_ID" "$status"

  case "$status" in
    SUCCEEDED) printf '%s\n' "$response" | jq .; break ;;
    FAILED|CANCELLED) printf '%s\n' "$response" | jq . >&2; exit 1 ;;
    PENDING|RUNNING) sleep 5 ;;
    *) printf '%s\n' "$response" >&2; exit 1 ;;
  esac
done
```

## Idempotenza e retry

Una richiesta ripetuta deve usare la stessa `idempotency_key`. Questo consente al client di riprovare se la connessione cade dopo l'invio senza creare intenzionalmente una seconda lavorazione.

Regole:

1. Generare una chiave una sola volta per ogni job logico.
2. Salvare la chiave insieme al job locale del client.
3. Riutilizzare la stessa chiave per ogni retry della stessa richiesta.
4. Generare una nuova chiave soltanto per un nuovo job.

Non mettere secret o token dentro `idempotency_key`, `X-Request-ID`, titolo, payload o log.

## Payload video e profilo 24 fps

Per il flusso futuro di assemblaggio si raccomanda un profilo canonico unico:

```
video-copy-1080p24-v1
```

Il profilo deve definire almeno:

```
H.264 / AVC
1920x1080
yuv420p
24 fps CFR
progressive
AAC-LC
48 kHz stereo
MP4 faststart
```

Per l’output fMP4 il producer deve selezionare esplicitamente il profilo nel
piano compilato:

```json
{
  "output": {
    "profile_id": "velox-h264-fmp4-stream-v1"
  }
}
```

`VELOX_FMP4_STREAM_PROFILE=1` sul worker è soltanto il gate di ammissione: non
trasforma automaticamente i job legacy e non sostituisce
`output.profile_id`. Il producer deve quindi inviare un
`CompiledRenderPlanV2` completo con quel valore; il Master non deve inferire
il layout dal flag del worker. Il profilo fMP4 mantiene sugli asset sorgente
la stream identity `VELOX_ASSEMBLY_READY_V1` e cambia soltanto il layout del
mux finale.

Prima di usare `copy_only=true`, tutti i clip devono avere la stessa firma media, compresi codec, profilo, risoluzione, pixel format, frame rate, timebase, extradata, audio e layout canale. Il percorso copy-only non normalizza e non ricodifica i clip: se manca la certificazione, il Master fa ispezionare i byte originali al worker prima del dispatch dell'assembly. Se la firma non coincide, la certificazione fallisce e il job si ferma prima del render. La diagnosi include gli ID dei segmenti coinvolti, asset, SHA e firma H.264 attesa/rilevata. Il worker mantiene inoltre il controllo fail-closed nell'assembler; non tenta una ricodifica.

Il producer può inviare la certificazione dei clip già pronti. Il Master verifica il piano e il worker verifica i byte sorgente; se una firma non corrisponde, il job viene rifiutato con il motivo e non parte alcuna normalizzazione o ricodifica.

## Rollout del gate fMP4 sui worker già installati

`deploy/runtime/worker.env.example` è un template di primo insediamento:
valorizza gli host nuovi, ma modificarlo nel repository NON aggiorna i worker
che stanno già girando. Su un worker già installato il gate si apre e si chiude
soltanto attraverso l'operazione di configurazione tracciata (mai editando a
mano `/etc/velox-worker/worker.env`, vietato da
`docs/operations/worker-rollout-paths.md` §5):

```bash
scripts/fleetctl worker-config set <worker_id> \
  --fmp4-stream-profile 1 "rollout fMP4 final-mux"
```

L'helper root-owned `velox-worker-set-config` riscrive solo i knob richiesti
(gli altri restano invariati), riavvia il servizio canonico, attende
`/health/ready` e ripristina il file se la readiness non torna. L'operazione
finisce nel ledger `fleet_operations`.

Dopo l'applicazione va verificato lo stato **effettivo** sul worker, perché il
container vede il file env solo come era al momento della sua creazione:

```bash
scripts/ops/verify-fmp4-rollout.sh --fleet
scripts/ops/verify-fmp4-rollout.sh --worker <worker_id> <host> <ssh_user> --json
```

Esiti per worker: `READY` (gate live nel file e nel container), `DISABLED`
(gate chiuso, rollout non eseguito), `MISCONFIGURED` (drift file↔container, o
valore non riconosciuto: il gate Go tratta i valori ignoti come disabilitati,
quindi solo questo controllo lo segnala). Exit code: `0` tutti READY, `1`
almeno un worker non READY, `2` errore d'uso o SSH.

## Verifica end-to-end del job fMP4 (producer reale)

L'accettazione finale della migrazione richiede un job proveniente dal normale
percorso del producer, non dal canary, e tre prove:

```bash
set -a; . /path/to/computer-editor-77-01.env; set +a
export VELOX_ADMIN_TOKEN='<token-operatore-per-la-verifica>'

scripts/ops/verify-fmp4-producer-job.sh --plan /path/to/compiled-render-plan-v2.json
```

Controlli:

| # | Controllo | Come viene provato |
|---|-----------|--------------------|
| A | `output.profile_id=velox-h264-fmp4-stream-v1` | pre-flight sul piano inviato: il gate del worker non seleziona mai il profilo |
| B | `artifact.safe_offset_bytes > 0` prima della fine render | polling di `/api/v1/admin/jobs/<id>` mentre il job è `RUNNING`, con `artifact.finalized != 1` |
| C | il file finale contiene `moof` | download dell'artifact pubblicato e ricerca della box `moof` |

Exit code: `0` PASS, `1` FAIL, `2` precondizione, `3` INCONCLUSIVO (prova non
osservabile: token admin assente o job già terminale all'avvio del polling).
Un esito `3` non è un PASS: `--allow-artifact-only` rende esplicita la rinuncia
al controllo B (`PASS-WAIVED`).

## Lavoro noto rimandato

- **Artifact scratch su file-backed storage**: lo staging dell'artifact finale
  è ancora su file (RAM tmpfs solo entro il budget); la variante interamente
  in memoria/`io_uring` resta lavoro successivo e non è coperto da questi test.
- **Inventario worker**: `verify-fmp4-rollout.sh --fleet` usa la lista host
  statica di `scripts/ops/runtime-cert.sh`; l'inventario autoritativo resta la
  tabella `WorkerNodeRegistry` (consultabile via `scripts/fleetctl status`).

## Destinazione Drive

La cartella di destinazione indicata per il progetto è:

```
1TiCjzIgYaHA-0tZAs6H4zykHqUOYWs7q
```

La sottocartella del test è:

```
matt-damon-5-clips-docs-true
```

Per il video finale da 5 clip, il payload deve impostare esplicitamente `assemble_final: true` e indicare il nome della sottocartella finale. Il test precedente non lo ha fatto.

## Riavvio e manutenzione

La configurazione di rete persistente del servizio è nel drop-in systemd:

```
/etc/systemd/system/pipelinegen.service.d/network.conf
```

Il servizio è configurato per ascoltare su tutte le interfacce, con M2M abilitato e con la coda RenderingGen attiva. Dopo una modifica alla configurazione o al binario:

```bash
sudo systemctl daemon-reload
sudo systemctl restart pipelinegen.service
sudo systemctl is-active pipelinegen.service
curl -fsS http://127.0.0.1:8000/health
```

Per il normale invio dei job non serve riavviare il servizio. Non riavviare durante un rendering attivo senza prima verificare lo stato dei job.

## Verifica rapida dal client

```bash
set -a; . /path/to/computer-editor-77-01.env; set +a

curl --fail-with-body -sS "$VELOX_MASTER_URL/health" | jq .

curl -sS -o /dev/null -w '%{http_code}\n' \
  -X POST "$VELOX_MASTER_URL/api/v1/jobs" \
  -H 'Content-Type: application/json' \
  --data '{}'
```

Il primo comando deve rispondere con stato healthy. Il secondo deve rispondere `401`: conferma che l'endpoint è raggiungibile e protetto.

## Checklist di accettazione

- [x] Creator raggiungibile su `77.93.152.122:8000`.
- [x] Render master raggiungibile su `51.91.11.36:8000`.
- [x] Health e readiness verificati.
- [x] M2M abilitato sul servizio persistente.
- [x] Client `computer-editor-77-01` creato.
- [x] Secret non esposto nei log o nel repository.
- [x] Submit M2M verificato con risposta `202`.
- [x] Creator push dal `77` accettato dal render master `51`.
- [ ] Gate fMP4 (`VELOX_FMP4_STREAM_PROFILE=1`) live su ogni worker —
      verifica: `scripts/ops/verify-fmp4-rollout.sh --fleet` (exit 0).
- [ ] Job fMP4 da producer reale con le tre prove (A/B/C) — verifica:
      `scripts/ops/verify-fmp4-producer-job.sh --plan <plan.json>` (exit 0).
- [x] Task assegnato a un subworker del `51`.
- [x] Prefetch verificato sul subworker: 5 download, 10 cache hit.
- [ ] Job assemblato finale verificato con `pipeline_id: clips.v1` sull'immagine aggiornata.
- [ ] Receipt finale con artifact Drive verificato.
- [ ] Trasporto HTTPS o VPN/Tailscale configurato al posto dell'HTTP pubblico.

## Sicurezza

La password SSH/sudo usata durante il setup è stata condivisa nella conversazione. Deve essere cambiata appena possibile. Anche il secret M2M va ruotato se viene accidentalmente esposto o inserito in un log.
