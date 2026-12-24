# ARCH-04 — SQL diretto nel layer di dominio (pipeline)

**Priorità**: P1
**File principale**: `DataServer/internal/handlers/server/pipeline/social_direct_publication_store.go`

## Evidenza

- `persistDirectPublication` (`:41-66`), `updateDirectPublication`
  (`:68-87`) e `getDirectPublication` (`:89-113`) eseguono SQL su
  `h.store.DB()` direttamente dentro il package `pipeline` (handler HTTP).
- Query duplicate sul confine: `INSERT ... ON CONFLICT DO NOTHING` seguita da
  `SELECT request_hash` per l'idempotenza (due round-trip non transazionali).
- Nel repository ci sono 91 chiamate SQL fuori da `internal/store/`. La
  maggior parte vive in package persistenza dedicati (`internal/m2mkeys`,
  `internal/artifactsstore`, `internal/forwardingstore`, `internal/deliverystore`,
  `internal/smokerunstore`) e sono confini legittimi. I casi da sanare sono
  i package di dominio: `pipeline`, `stalereconcile`, `invariants` (read-only
  audit accettabile) e `cmd/worker/recover_existing_commit.go`.

## Root cause

- Non esiste un'interface `DirectPublicationRepository`; lo store centrale
  viene usato come handle `DB()`.
- La regola di idempotenza (request hash univoco per workspace+key) è espressa
  in SQL dentro un handler.

## Soluzione strutturale (file per file)

### 1) Definire il contratto nel dominio

Nuovo file `internal/pipelinepublication/repository.go` (oppure dentro
`internal/store` come interfaccia):

```go
type DirectPublicationRecord struct {
    PublicationID string
    WorkspaceID   int64
    IdempotencyKey string
    RequestHash   string
    ResponseJSON  []byte
}

type DirectPublicationRepository interface {
    InsertIdempotent(ctx context.Context, rec DirectPublicationRecord) (storedHash string, err error)
    UpdateResponse(ctx context.Context, publicationID string, responseJSON []byte) error
    GetByPublicationID(ctx context.Context, workspaceID int64, publicationID string) (*DirectPublicationRecord, error)
}
```

Errori sentinella: `ErrDirectPublicationConflict`, `ErrDirectPublicationNotFound`.

### 2) Implementazione SQLite in `internal/store/store_direct_publications.go`

```go
type SQLiteDirectPublicationRepository struct{ store *SQLiteStore }

func (r *SQLiteDirectPublicationRepository) InsertIdempotent(ctx context.Context, rec DirectPublicationRecord) (string, error) {
    tx, err := r.store.db.BeginTx(ctx, nil)
    if err != nil { return "", err }
    defer tx.Rollback()
    if _, err := tx.ExecContext(ctx, `INSERT INTO direct_social_publications
        (publication_id, workspace_id, idempotency_key, request_hash, response_json, created_at, updated_at)
        VALUES (?,?,?,?,?,?,?) ON CONFLICT(workspace_id, idempotency_key) DO NOTHING`, ...); err != nil { return "", err }
    var stored string
    if err := tx.QueryRowContext(ctx, `SELECT request_hash FROM direct_social_publications WHERE workspace_id=? AND idempotency_key=?`, rec.WorkspaceID, rec.IdempotencyKey).Scan(&stored); err != nil { return "", err }
    if err := tx.Commit(); err != nil { return "", err }
    if stored != rec.RequestHash { return "", ErrDirectPublicationConflict }
    return stored, nil
}
```

Nota: il `tx` rende la coppia INSERT+SELECT atomica; oggi non lo è.

### 3) Handler sottile

`social_direct_publication_store.go` mantiene solo:
```go
func (h *Handlers) directPublicationRepo() DirectPublicationRepository
```
Le funzioni `persistDirectPublication` e `updateDirectPublication` chiamano
solo l'interfaccia; l'handler `DirectSocialPublication` usa il repository.

### 4) Guardrail CI

Nuovo script `scripts/ci/check-store-boundary.sh`:

- allowlist: `internal/store/`, `internal/*store/`, `internal/invariants/`,
  `internal/stalereconcile/`, `cmd/worker/recover_existing_commit.go` (da
  sanare in seguito), `internal/db*`;
- fallisce se `internal/handlers/**` contiene `DB().ExecContext`,
  `DB().QueryContext`, `DB().QueryRowContext`.

Wiring: aggiungere il job in `.github/workflows` o richiamarlo da
`scripts/ci/pre-removal-verify.sh`.

## Test

- `internal/store/store_direct_publications_test.go`:
  - insert nuovo → hash persistito;
  - insert stessa key stesso hash → ritorna hash, nessun duplicato;
  - insert stessa key hash diverso → `ErrDirectPublicationConflict`;
  - update su publication inesistente → `ErrDirectPublicationNotFound`.
- `pipeline` handler test: il mock repository verifica che handler non tocchi
  più `h.store.DB()`.

## Criteri di accettazione

- `internal/handlers/**` con zero chiamate SQL dirette.
- `scripts/ci/check-store-boundary.sh` verde e fallisce su un test negativo.
- `persistDirectPublication` non usa più due chiamate separate.

## KPI

- Chiamate SQL in package di dominio: 3 → 0 in `pipeline`.
- Round-trip per idempotenza: 2 non atomici → 1 transazione.
