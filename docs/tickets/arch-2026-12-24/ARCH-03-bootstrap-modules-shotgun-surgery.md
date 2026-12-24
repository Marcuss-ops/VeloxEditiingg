# ARCH-03 — `buildModules` è un monolite di composizione (237 righe)

**Priorità**: P0 (40 commit, 618 righe)
**File**: `DataServer/cmd/server/bootstrap_modules.go:382-618`

## Evidenza

`buildModules` costruisce e registra in sequenza:
- Drive module (`:390-396`);
- voiceover asset service e resolver (`:398-414`);
- enqueuer + delivery plan resolver + social validator (`:416-452`);
- health/workers/asset/anvil/remote engine modules (`:454-540`);
- delivery runner, drive relay, forwarding runner (`:540-600`);
- popolamento `moduleDeps` (`:600-618`).

Ogni modifica a un sottosistema (social, delivery, asset) obbliga a toccare
lo stesso file: shotgun surgery.

## Root cause

Non esistono funzioni costruttrici per sottosistema; il composition root
condivide variabili locali (`p`, `t`, `w`, `a`) e genera dipendenze incrociate.

## Soluzione strutturale (file per file)

### 1) Nuovi constructor file

- `cmd/server/bootstrap_assets.go`:
  ```go
  type assetComposition struct {
      Service *voiceoverassets.AssetService
      Store   *store.SQLiteAssetRepository
  }
  func buildAssetComposition(cfg *config.Config, p *persistenceDeps, driveSvc voiceoverassets.DriveDownloader) (*assetComposition, error)
  ```
- `cmd/server/bootstrap_enqueuer.go`:
  ```go
  func buildEnqueuer(cfg *config.Config, p *persistenceDeps, j *jobsDeps, t *taskDeps, assets *assetComposition) (*enqueue.Enqueuer, error)
  ```
  Deve includere la validazione social e il warning alias ritirati (spostare il
  loop `cfg.Compatibility.RetiredSocialAliases` qui).
- `cmd/server/bootstrap_delivery.go`:
  ```go
  func buildDeliveryPipeline(cfg *config.Config, p *persistenceDeps, assets *assetComposition, enq *enqueue.Enqueuer) (*deliveryComposition, error)
  ```
- `cmd/server/bootstrap_modules_register.go`:
  ```go
  func registerServerModules(cfg *config.Config, auth gin.HandlerFunc, p *persistenceDeps, w *workerDeps, assets *assetComposition, enq *enqueue.Enqueuer, d *deliveryComposition) (*moduleDeps, error)
  ```

### 2) `buildModules` finale (~35 righe)

```go
func buildModules(cfg *config.Config, p *persistenceDeps, j *jobsDeps, w *workerDeps, a *assetDeps, t *taskDeps) (*moduleDeps, error) {
    driveMod, err := app.NewDriveModule(cfg, p.SQLite)
    if err != nil { return nil, fmt.Errorf("bootstrap: drive module: %w", err) }
    assets, err := buildAssetComposition(cfg, p, driveMod.Service())
    if err != nil { return nil, err }
    enq, err := buildEnqueuer(cfg, p, j, t, assets)
    if err != nil { return nil, err }
    delivery, err := buildDeliveryPipeline(cfg, p, assets, enq)
    if err != nil { return nil, err }
    deps, err := registerServerModules(cfg, api.AdminAuthMiddleware(cfg), p, w, assets, enq, delivery)
    if err != nil { return nil, err }
    deps.Drive = driveMod
    return deps, nil
}
```

### 3) Contratto di errore uniforme

Ogni costruttore deve avvolgere gli errori con il proprio prefisso
(`bootstrap: asset composition: %w`) così i test di startup possono
asserire la fase fallita.

## Test

- `bootstrap_modules_test.go` (nuovo o esistente): test tabellare per
  fallimento Drive, asset, enqueuer; verifica messaggio di fase.
- Test smoke: `go test ./cmd/server/` verde.
- `scripts/ci/check-capability-contract.sh` deve restare verde (nessun
  simbolo fail-open introdotto).

## Criteri di accettazione

- `buildModules` ≤ 50 righe.
- Ogni nuovo costruttore ≤ 100 righe.
- Nessun cambiamento di wiring osservabile (stessi moduli registrati).

## KPI

- Righe file: 618 → < 300.
- Tempo per aggiungere un modulo al boot: da modifica multi-sezione nello
  stesso file a un nuovo costruttore isolato.
