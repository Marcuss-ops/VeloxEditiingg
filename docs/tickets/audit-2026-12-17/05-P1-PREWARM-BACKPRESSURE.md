# VX-05 | P1 — Backpressure globale prewarm, non solo semaforo

**Stato:** OPEN — remediation proposta, non implementata. **Baseline:** `6bee2829`. Scope e gate: [indice](00-INDEX.md).

## Evidenza statica
`RemoteCodex/native/worker-agent-go/internal/worker/worker_claim_prewarm.go` handleAssetPrewarmMessage avvia go runAssetPrewarmPool per ogni richiesta; ogni pool crea goroutine e canale, il semaforo globale limita a due item attivi ma non il numero di richieste/goroutine in attesa. Timeout 20 minuti parte solo dopo semaforo. Handler HTTP consente 500 asset/richiesta; non è provato un incidente live o assenza di ogni quota esterna.
## Implementazione
1. Verificare middleware rate limit e dispatcher capacity; misurare goroutine, pending request/items/bytes e latenza foreground sotto burst. Separare queue wait deadline da transfer deadline.
2. Master impone limiti per owner e worker su requests/items/bytes outstanding, rate e TTL; proporre configurabili 4 request e 500 item/worker iniziali da validare sotto load. Rifiutare admission prima del dispatch con 429 + Retry-After (503 worker offline); integrare stato VX-02. Non accumulare outbox senza cap.
3. Worker sostituisce pool-per-request con scheduler bounded per sessione e max due speculative workers, queue bounded, fairness tra request/client, dedup per identity quando sicuro; cancel esplicito, no goroutine per item in coda, cleanup su disconnect. Conservare promotion foreground e coalescing downloader; evitare deadlock semaforo/cert singleflight.
4. Metriche bounded queue depth, rejected reason, active, wait, timeout, cache hit; niente request ID label. Backpressure e stati terminali leggibili. Test compatibilità old master/worker e drain.
## Test/DoD
Stress 100 richieste x 500 item con downloader finto lento, disconnect, concurrent foreground same SHA, cancellation e replay; active <=2, pending entro cap, goroutine/memory ritornano al baseline, nessun starvation, status per tutti gli accettati. `go test -race` sui package worker/downloader pertinenti. Canary con prewarm limitato e confronto p95 render/queue; rollback riduce/disabilita speculative dispatch, non foreground.
