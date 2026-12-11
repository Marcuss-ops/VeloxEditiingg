// Package assetreconcile owns the asset-storage reconciler for the assets
// registry. It compares READY assets registered with
// storage_provider='local' against the physical files their storage_key
// points at, and (with an explicit apply) retires diverged rows so the
// planner stops selecting blobs that no longer exist.
//
// Drift is classified by recoverability, not by table:
//
//   - Ephemeral artifacts (video segments and prepared windows) are derived
//     data. The pipeline regenerates them from the certified plan, so a
//     missing physical file is terminal: the row is retired with
//     status='DELETED' and deleted_at set.
//   - Externally sourced assets (Drive, HTTPS, creator uploads, files) can
//     be re-materialized from their source of record. A missing local file
//     is not terminal: the row is QUARANTINED so reuse is blocked
//     (fail-closed) while the record stays visible for re-materialization.
//
// The live assets schema CHECK constraint admits only STAGING, READY,
// QUARANTINED and DELETED, so the ticket's EXPIRED/PURGED and
// REMOTE_ONLY/DEFERRED states are mapped onto those persisted values; the
// operator-facing report keeps the ticket categories.
package assetreconcile

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"time"

	"velox-server/internal/audittrail"
	"velox-server/internal/platform/clock"
	"velox-server/internal/store"
)

// Persisted asset states admitted by the assets CHECK constraint.
const (
	StatusReady       = "READY"
	StatusQuarantined = "QUARANTINED"
	StatusDeleted     = "DELETED"
)

// Category is the stable operator-facing classification of a finding.
type Category string

const (
	// EphemeralMissingFile — derived data (video segment / prepared
	// window) whose physical file is gone. Retired as DELETED.
	EphemeralMissingFile Category = "ephemeral_missing_file"
	// ExternalMissingFile — externally sourced asset whose local copy is
	// gone. Re-materializable from its source of record, so QUARANTINED
	// instead of deleted.
	ExternalMissingFile Category = "external_missing_file"
	// SizeMismatch — the file exists but no longer matches size_bytes.
	SizeMismatch Category = "size_mismatch"
	// PathOutsideRoot — storage_key does not resolve inside the assets
	// directory. Never purged; always quarantined.
	PathOutsideRoot Category = "path_outside_root"
)

// Finding is a single READY/local asset whose physical file is missing,
// mutated, or outside the asset directory.
type Finding struct {
	AssetID           string    `json:"asset_id"`
	Kind              string    `json:"kind"`
	StorageKey        string    `json:"storage_key"`
	SizeBytes         int64     `json:"size_bytes"`
	ObservedSizeBytes int64     `json:"observed_size_bytes,omitempty"`
	SourceTypes       []string  `json:"source_types,omitempty"`
	Category          Category  `json:"category"`
	Ephemeral         bool      `json:"ephemeral"`
	OldStatus         string    `json:"old_status"`
	ProposedStatus    string    `json:"proposed_status"`
	Reason            string    `json:"reason"`
	ObservedAt        time.Time `json:"observed_at"`
}

// Report is the JSON document emitted by dry-run and apply.
type Report struct {
	GeneratedAt string         `json:"generated_at"`
	Mode        string         `json:"mode"`
	AssetsDir   string         `json:"assets_dir"`
	Scanned     int            `json:"scanned"`
	Summary     map[string]int `json:"summary"`
	Findings    []Finding      `json:"findings"`
	Applied     []Finding      `json:"applied,omitempty"`
	Skipped     int            `json:"skipped,omitempty"`
}

// ScanResult is the read-only scan output: the number of READY/local rows
// inspected plus the findings that diverged.
type ScanResult struct {
	Inspected int
	Findings  []Finding
}

// Reconciler compares READY/local asset rows with the physical files they
// reference. It only depends on database/sql, audittrail and clock so the
// assets registry stays free of this maintenance concern.
type Reconciler struct {
	repo      AssetStorageRepository
	assetsDir string
	clock     clock.Clock
}

// AssetStorageRepository is the existing store boundary used by the
// reconciler. It keeps filesystem inspection here and all SQL ownership in
// internal/store.
type AssetStorageRepository interface {
	CountReadyLocalAssets(context.Context) (int, error)
	ListReadyLocalAssetRows(context.Context, string, string, int, bool) ([]store.AssetStorageRow, error)
	ReconcileLocalAsset(context.Context, store.AssetStorageReconciliation) (bool, error)
}

const pageSize = 500

// New builds a Reconciler pinned to the canonical asset directory. A nil
// clock falls back to the system clock; a nil database or empty directory
// is a hard configuration error.
func New(repo AssetStorageRepository, assetsDir string, c clock.Clock) (*Reconciler, error) {
	if repo == nil {
		return nil, errors.New("assetreconcile: nil store repository")
	}
	dir := strings.TrimSpace(assetsDir)
	if dir == "" {
		return nil, errors.New("assetreconcile: empty assets directory")
	}
	if c == nil {
		c = clock.System{}
	}
	return &Reconciler{repo: repo, assetsDir: filepath.Clean(dir), clock: c}, nil
}

// AssetsDir returns the canonical directory this reconciler verifies.
func (r *Reconciler) AssetsDir() string { return r.assetsDir }

// CanonicalAssetsDir derives <storage>/assets from the runtime storage
// directory (VELOX_STORAGE_DIR, default <data>/storage).
func CanonicalAssetsDir(storageDir string) string {
	dir := strings.TrimSpace(storageDir)
	if dir == "" {
		return ""
	}
	return filepath.Join(dir, "assets")
}

// ephemeralSourceTypes are the source types the pipeline regenerates from
// the certified plan. A row with any other source type is treated as
// externally sourced and quarantined instead of purged.
var ephemeralSourceTypes = map[string]struct{}{
	"video_segment":           {},
	"video.prepare.window.v1": {},
}

// ephemeralKinds cover rows whose sources were never recorded.
var ephemeralKinds = map[string]struct{}{
	"video_segment":           {},
	"prepared_video_fragment": {},
}

type assetRow = store.AssetStorageRow

func (r *Reconciler) fetchPage(ctx context.Context, afterCreated, afterID string) ([]assetRow, error) {
	rows, err := r.repo.ListReadyLocalAssetRows(ctx, afterCreated, afterID, pageSize, false)
	if err != nil {
		return nil, fmt.Errorf("assetreconcile: list ready local assets: %w", err)
	}
	return rows, nil
}

// Scan is SELECT-only plus read-only filesystem stats. It never writes the
// database and never mutates the storage directory.
func (r *Reconciler) Scan(ctx context.Context, limit int) (ScanResult, error) {
	if limit <= 0 {
		limit = 5000
	}
	result := ScanResult{Findings: make([]Finding, 0)}
	afterCreated, afterID := "", ""
	for {
		page, err := r.fetchPage(ctx, afterCreated, afterID)
		if err != nil {
			return result, err
		}
		if len(page) == 0 {
			return result, nil
		}
		for _, row := range page {
			result.Inspected++
			if finding, ok := r.inspect(row); ok {
				result.Findings = append(result.Findings, finding)
				if len(result.Findings) >= limit {
					return result, nil
				}
			}
		}
		last := page[len(page)-1]
		afterCreated, afterID = last.CreatedAt, last.AssetID
		if len(page) < pageSize {
			return result, nil
		}
	}
}

func (r *Reconciler) inspect(row assetRow) (Finding, bool) {
	now := r.clock.Now().UTC()
	sources := splitSources(row.SourceTypes)
	finding := Finding{
		AssetID:        row.AssetID,
		Kind:           row.Kind,
		StorageKey:     row.StorageKey,
		SizeBytes:      row.SizeBytes,
		SourceTypes:    sources,
		Ephemeral:      isEphemeral(row.Kind, sources),
		OldStatus:      StatusReady,
		ProposedStatus: StatusQuarantined,
		ObservedAt:     now,
	}
	if finding.Ephemeral {
		finding.ProposedStatus = StatusDeleted
	}

	if contained, err := r.withinAssetsDir(row.StorageKey); err != nil || !contained {
		// A key outside the asset directory can never be purged: the row
		// might reference a live file owned by another store, so the safe
		// terminal state is quarantine.
		finding.Category = PathOutsideRoot
		finding.Ephemeral = false
		finding.ProposedStatus = StatusQuarantined
		finding.Reason = "storage_key does not resolve inside the asset directory"
		if err != nil {
			finding.Reason = "storage_key does not resolve inside the asset directory: " + err.Error()
		}
		return finding, true
	}

	info, statErr := os.Stat(row.StorageKey)
	if statErr != nil {
		if finding.Ephemeral {
			finding.Category = EphemeralMissingFile
		} else {
			finding.Category = ExternalMissingFile
		}
		finding.Reason = "storage_key has no physical file: " + statReason(statErr)
		return finding, true
	}
	if !info.Mode().IsRegular() {
		if finding.Ephemeral {
			finding.Category = EphemeralMissingFile
		} else {
			finding.Category = ExternalMissingFile
		}
		finding.Reason = "storage_key is not a regular file"
		return finding, true
	}

	finding.ObservedSizeBytes = info.Size()
	if row.SizeBytes > 0 && info.Size() != row.SizeBytes {
		finding.Category = SizeMismatch
		finding.Reason = fmt.Sprintf("size_bytes=%d but the file is %d bytes", row.SizeBytes, info.Size())
		return finding, true
	}
	return Finding{}, false
}

func (r *Reconciler) withinAssetsDir(key string) (bool, error) {
	clean := filepath.Clean(strings.TrimSpace(key))
	if clean == "" || clean == "." {
		return false, nil
	}
	rel, err := filepath.Rel(r.assetsDir, clean)
	if err != nil {
		return false, err
	}
	if rel == "." || rel == ".." || filepath.IsAbs(rel) ||
		strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
		return false, nil
	}
	return true, nil
}

// Reconcile runs the scan and, when apply is true, retires every finding
// with a CAS transition and one append-only audit row per asset. Apply is
// idempotent: a replay finds the row already terminal and skips it.
func (r *Reconciler) Reconcile(ctx context.Context, limit int, apply bool, actor string) (Report, error) {
	actor = strings.TrimSpace(actor)
	if actor == "" {
		actor = "velox-admin"
	}
	scan, err := r.Scan(ctx, limit)
	if err != nil {
		return Report{}, err
	}
	report := Report{
		GeneratedAt: r.clock.Now().UTC().Format(time.RFC3339Nano),
		Mode:        "dry-run",
		AssetsDir:   r.assetsDir,
		Scanned:     scan.Inspected,
		Summary:     summarize(scan.Findings),
		Findings:    scan.Findings,
	}
	if !apply {
		return report, nil
	}
	report.Mode = "apply"
	for _, finding := range scan.Findings {
		changed, applyErr := r.applyFinding(ctx, finding, actor)
		if applyErr != nil {
			return report, fmt.Errorf("apply %s/%s: %w", finding.Category, finding.AssetID, applyErr)
		}
		if changed {
			report.Applied = append(report.Applied, finding)
		} else {
			report.Skipped++
		}
	}
	return report, nil
}

func (r *Reconciler) applyFinding(ctx context.Context, f Finding, actor string) (bool, error) {
	now := r.clock.Now().UTC()
	nowStr := now.Format(time.RFC3339Nano)
	metadata, err := json.Marshal(map[string]any{
		"category":        f.Category,
		"reason":          f.Reason,
		"kind":            f.Kind,
		"storage_key":     f.StorageKey,
		"size_bytes":      f.SizeBytes,
		"observed_size":   f.ObservedSizeBytes,
		"source_types":    f.SourceTypes,
		"ephemeral":       f.Ephemeral,
		"old_status":      f.OldStatus,
		"proposed_status": f.ProposedStatus,
		"observed_at":     f.ObservedAt.UTC().Format(time.RFC3339Nano),
	})
	if err != nil {
		return false, err
	}
	digest := sha256.Sum256([]byte(string(f.Category) + ":" + f.AssetID + ":" + f.StorageKey + ":" + f.OldStatus))
	return r.repo.ReconcileLocalAsset(ctx, store.AssetStorageReconciliation{
		AssetID: f.AssetID, StorageKey: f.StorageKey, ProposedStatus: f.ProposedStatus,
		OccurredAt: nowStr, ActorID: actor,
		EventID:    "asset-storage-reconcile-" + hex.EncodeToString(digest[:16]),
		BeforeHash: hashText(f.OldStatus), AfterHash: hashText(f.ProposedStatus),
		MetadataJSON: audittrail.RedactMetadata(string(metadata)),
	})
}

func summarize(findings []Finding) map[string]int {
	summary := map[string]int{
		string(EphemeralMissingFile): 0,
		string(ExternalMissingFile):  0,
		string(SizeMismatch):         0,
		string(PathOutsideRoot):      0,
	}
	for _, finding := range findings {
		summary[string(finding.Category)]++
	}
	return summary
}

func splitSources(raw string) []string {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	parts := strings.Split(trimmed, ",")
	out := make([]string, 0, len(parts))
	for _, part := range parts {
		if value := strings.TrimSpace(part); value != "" {
			out = append(out, value)
		}
	}
	return out
}

// isEphemeral returns true only when every recorded source type is
// regenerable. A row with no recorded source falls back to its kind; an
// unknown mixture stays externally sourced so apply quarantines instead of
// deleting it.
func isEphemeral(kind string, sources []string) bool {
	if len(sources) == 0 {
		_, ok := ephemeralKinds[strings.TrimSpace(kind)]
		return ok
	}
	for _, source := range sources {
		if _, ok := ephemeralSourceTypes[source]; !ok {
			return false
		}
	}
	return true
}

func statReason(err error) string {
	if errors.Is(err, fs.ErrNotExist) {
		return "no such file"
	}
	return err.Error()
}

func hashText(value string) string {
	sum := sha256.Sum256([]byte(value))
	return hex.EncodeToString(sum[:])
}
