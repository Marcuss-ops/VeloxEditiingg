// Package audit owns data-layer integrity auditing for the Velox server.
//
// DataLayerAuditor performs read-only structural checks over the configured
// data directory and SQLite path: duplicate sources of truth, naming
// consistency, primary-file presence, and basic database availability. Its
// result is a startup/CI diagnostic, not a durable operator event.
//
// Keep this package independent from audittrail: it must not write
// audit_events, model actors/resources/actions, redact event metadata, or
// treat log lines as evidence. A caller that needs both checks and durable
// operator history must invoke the two bounded contexts explicitly.
package audit

import (
	"database/sql"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"

	_ "github.com/mattn/go-sqlite3"
)

// DataLayerAuditResult contains the result of a data layer audit.
type DataLayerAuditResult struct {
	Passed    bool
	Errors    []string
	Warnings  []string
	Info      []string
	DataDir   string
	CheckedAt string
}

// DataLayerAuditor validates data layer structure.
type DataLayerAuditor struct {
	dataDir    string
	secretsDir string
	dbPath     string
}

// NewDataLayerAuditor creates a new data layer auditor.
//
// dbPath is a variadic argument maintained for backwards compatibility
// against code paths that pre-date the multi-module audit surface
// (legacy tests, the bootstrap.go audit hook). When omitted, dbPath is
// treated as an empty string — checkPrimaryFiles / checkDatabase will
// skip DB-specific checks gracefully instead of failing on the call
// site. Production callers should pass cfg.Database.DBPath explicitly.
func NewDataLayerAuditor(dataDir, secretsDir string, dbPath ...string) *DataLayerAuditor {
	dbp := ""
	if len(dbPath) > 0 {
		dbp = dbPath[0]
	}
	return &DataLayerAuditor{
		dataDir:    dataDir,
		secretsDir: secretsDir,
		dbPath:     dbp,
	}
}

// Audit performs a complete data layer audit.
func (a *DataLayerAuditor) Audit() *DataLayerAuditResult {
	result := &DataLayerAuditResult{
		Passed:   true,
		Info:     make([]string, 0),
		Errors:   make([]string, 0),
		Warnings: make([]string, 0),
		DataDir:  a.dataDir,
	}

	// Check for duplicate source of truth (directory naming inconsistencies)
	a.checkDuplicateSources(result)

	// Check for inconsistent naming
	a.checkNamingConsistency(result)

	// Check primary files exist
	a.checkPrimaryFiles(result)

	// Check database integrity
	a.checkDatabase(result)

	result.Passed = len(result.Errors) == 0
	return result
}

// checkDuplicateSources detects multiple sources of truth for the same domain.
func (a *DataLayerAuditor) checkDuplicateSources(result *DataLayerAuditResult) {
	// Drive Credentials: should only have lowercase credentials/
	credsLower := filepath.Join(a.dataDir, "drive", "credentials")
	credsUpper := filepath.Join(a.dataDir, "drive", "Credentials")

	if a.dirExists(credsLower) && a.dirExists(credsUpper) {
		result.Errors = append(result.Errors, "Drive has duplicate credentials: credentials/ AND Credentials/")
	}

	// Workers configuration: should live only in the database
	workersPath := filepath.Join(a.dataDir, "workers.json")
	if a.fileExists(workersPath) {
		result.Warnings = append(result.Warnings, "workers.json exists as file: prefer database-backed worker registry")
	}
}

// checkNamingConsistency verifies consistent naming conventions.
func (a *DataLayerAuditor) checkNamingConsistency(result *DataLayerAuditResult) {
	// Check for mixed case directories
	driveDir := filepath.Join(a.dataDir, "drive")
	if a.dirExists(driveDir) {
		entries, err := os.ReadDir(driveDir)
		if err == nil {
			hasLower := false
			hasUpper := false
			for _, e := range entries {
				if e.IsDir() {
					if strings.ToLower(e.Name()) == "credentials" {
						if e.Name() == "credentials" {
							hasLower = true
						}
						if e.Name() == "Credentials" {
							hasUpper = true
						}
					}
				}
			}
			if hasLower && hasUpper {
				result.Errors = append(result.Errors, "Inconsistent directory naming: both 'credentials' and 'Credentials' exist")
			}
		}
	}
}

// checkPrimaryFiles verifies that primary source of truth files exist.
func (a *DataLayerAuditor) checkPrimaryFiles(result *DataLayerAuditResult) {
	// Verify the configured DB path exists
	if a.dbPath != "" {
		if !a.fileExists(a.dbPath) {
			result.Errors = append(result.Errors, fmt.Sprintf("Database not found at VELOX_DB_PATH: %s", a.dbPath))
		} else {
			result.Info = append(result.Info, fmt.Sprintf("Database OK: %s", a.dbPath))
		}
	}

	primaryFiles := []struct {
		path     string
		required bool
	}{
		{"bundle/manifest_v2.json", false}, // Optional (generated)
	}

	for _, pf := range primaryFiles {
		path := filepath.Join(a.dataDir, pf.path)
		if !a.fileExists(path) {
			if pf.required {
				result.Errors = append(result.Errors, fmt.Sprintf("Missing primary file: %s", pf.path))
			} else {
				result.Warnings = append(result.Warnings, fmt.Sprintf("Missing optional file: %s", pf.path))
			}
		} else {
			result.Info = append(result.Info, fmt.Sprintf("Primary file OK: %s", pf.path))
		}
	}

	// No domain-specific token directories are checked here anymore.
	// OAuth secrets live in the Social service; Velox only keeps
	// generic delivery destinations.
}

// checkDatabase verifies SQLite database integrity.
func (a *DataLayerAuditor) checkDatabase(result *DataLayerAuditResult) {
	// Database existence is checked via the configured path in checkPrimaryFiles.
	// No additional duplicate checks needed since VELOX_DB_PATH is the single source of truth.
	if a.dbPath == "" {
		result.Warnings = append(result.Warnings, "VELOX_DB_PATH not configured")
		return
	}

	info, err := os.Stat(a.dbPath)
	if err != nil {
		result.Warnings = append(result.Warnings, fmt.Sprintf("Database not accessible: %s (%v)", a.dbPath, err))
		return
	}
	result.Info = append(result.Info, fmt.Sprintf("Database size: %d bytes", info.Size()))
	a.checkReadyAssetFiles(result)
}

// checkReadyAssetFiles detects READY/local asset rows whose durable file is
// absent. This is diagnostic only: source references have different recovery
// policies, so startup must never delete files or rewrite asset status here.
func (a *DataLayerAuditor) checkReadyAssetFiles(result *DataLayerAuditResult) {
	absPath, err := filepath.Abs(filepath.Clean(a.dbPath))
	if err != nil {
		result.Warnings = append(result.Warnings, "Asset storage integrity check skipped: invalid database path")
		return
	}
	dsn := (&url.URL{Scheme: "file", Path: filepath.ToSlash(absPath), RawQuery: "mode=ro"}).String() + "&_busy_timeout=5000"
	db, err := sql.Open("sqlite3", dsn)
	if err != nil {
		result.Warnings = append(result.Warnings, "Asset storage integrity check skipped: database could not be opened read-only")
		return
	}
	defer db.Close()

	var tableCount int
	if err := db.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name='assets'`).Scan(&tableCount); err != nil || tableCount == 0 {
		// Fresh installs are audited before the composition root applies schema
		// migrations; absence of the table at this point is expected.
		return
	}
	rows, err := db.Query(`SELECT asset_id, COALESCE(storage_key,'') FROM assets WHERE status='READY' AND storage_provider='local'`)
	if err != nil {
		result.Warnings = append(result.Warnings, "Asset storage integrity check skipped: asset catalog could not be read")
		return
	}
	defer rows.Close()
	missing := 0
	samples := make([]string, 0, 5)
	for rows.Next() {
		var assetID, storageKey string
		if err := rows.Scan(&assetID, &storageKey); err != nil {
			result.Warnings = append(result.Warnings, "Asset storage integrity check incomplete: catalog row could not be scanned")
			return
		}
		path := strings.TrimSpace(storageKey)
		if path == "" {
			missing++
		} else {
			if !filepath.IsAbs(path) {
				path = filepath.Join(a.dataDir, "storage", path)
			}
			if _, statErr := os.Stat(path); statErr == nil {
				continue
			}
			missing++
		}
		if len(samples) < cap(samples) {
			samples = append(samples, assetID)
		}
	}
	if err := rows.Err(); err != nil {
		result.Warnings = append(result.Warnings, "Asset storage integrity check incomplete: catalog iteration failed")
		return
	}
	if missing == 0 {
		result.Info = append(result.Info, "READY/local asset storage integrity: all catalog files present")
		return
	}
	result.Warnings = append(result.Warnings, fmt.Sprintf(
		"READY/local asset storage integrity: %d catalog files missing (sample asset IDs: %s); rows were left unchanged",
		missing, strings.Join(samples, ",")))
}

// fileExists checks if a file exists.
func (a *DataLayerAuditor) fileExists(path string) bool {
	info, err := os.Stat(path)
	if err != nil {
		return false
	}
	return !info.IsDir()
}

// dirExists checks if a directory exists.
func (a *DataLayerAuditor) dirExists(path string) bool {
	info, err := os.Stat(path)
	if err != nil {
		return false
	}
	return info.IsDir()
}

// FailOnError returns an error if audit fails, nil otherwise.
func (r *DataLayerAuditResult) FailOnError() error {
	if !r.Passed {
		var sb strings.Builder
		sb.WriteString("DATA LAYER AUDIT FAILED\n")
		for _, e := range r.Errors {
			sb.WriteString(fmt.Sprintf("  ERROR: %s\n", e))
		}
		for _, w := range r.Warnings {
			sb.WriteString(fmt.Sprintf("  WARNING: %s\n", w))
		}
		return fmt.Errorf("%s", sb.String())
	}
	return nil
}

// String returns a human-readable audit report.
func (r *DataLayerAuditResult) String() string {
	var sb strings.Builder
	if r.Passed {
		sb.WriteString("[OK] Data Layer Audit PASSED\n")
	} else {
		sb.WriteString("[ERROR] Data Layer Audit FAILED\n")
	}

	sb.WriteString(fmt.Sprintf("DataDir: %s\n", r.DataDir))

	if len(r.Errors) > 0 {
		sb.WriteString(fmt.Sprintf("Errors: %d\n", len(r.Errors)))
		for _, e := range r.Errors {
			sb.WriteString(fmt.Sprintf("  - %s\n", e))
		}
	}

	if len(r.Warnings) > 0 {
		sb.WriteString(fmt.Sprintf("Warnings: %d\n", len(r.Warnings)))
		for _, w := range r.Warnings {
			sb.WriteString(fmt.Sprintf("  - %s\n", w))
		}
	}

	if len(r.Info) > 0 {
		sb.WriteString(fmt.Sprintf("Info: %d items\n", len(r.Info)))
	}

	return sb.String()
}
