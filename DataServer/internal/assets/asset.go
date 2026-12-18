package assets

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"strings"

	"velox-shared/assetref"
)

var ErrExpectedSHA256Mismatch = errors.New("source SHA-256 mismatch")

// Asset statuses.
const (
	AssetStatusReady       = "READY"
	AssetStatusQuarantined = "QUARANTINED"
	AssetStatusDeleted     = "DELETED"
)

// AssetRoles are the canonical roles a job can bind to an asset.
const (
	// KindFinalAudio identifies an already-mixed AAC master that the native
	// packet-copy assembler muxes with FINAL_AUDIO_COPY.
	KindFinalAudio = "final_audio"

	RoleVoiceover   = "voiceover"
	RoleSceneImage  = "scene_image"
	RoleProjectFile = "project_file"
)

// Asset is the canonical domain record for a content-addressed asset.
type Asset struct {
	AssetID         string `json:"asset_id"`
	Kind            string `json:"kind"`
	Status          string `json:"status"`
	SHA256          string `json:"sha256"`
	MimeType        string `json:"mime_type,omitempty"`
	SizeBytes       int64  `json:"size_bytes"`
	StorageProvider string `json:"storage_provider"`
	StorageKey      string `json:"storage_key"`
	MetadataJSON    string `json:"metadata_json,omitempty"`
	CreatedAt       string `json:"created_at"`
	VerifiedAt      string `json:"verified_at,omitempty"`
	DeletedAt       string `json:"deleted_at,omitempty"`
}

// AssetSource tracks where an asset was resolved from.
type AssetSource struct {
	SourceID        string `json:"source_id"`
	AssetID         string `json:"asset_id"`
	SourceType      string `json:"source_type"`
	SourceReference string `json:"source_reference"`
	SourceAccountID string `json:"source_account_id,omitempty"`
	MetadataJSON    string `json:"metadata_json,omitempty"`
	CreatedAt       string `json:"created_at"`
}

// JobAsset binds an asset to a job with a role and ordinal.
type JobAsset struct {
	JobID     string `json:"job_id"`
	AssetID   string `json:"asset_id"`
	Role      string `json:"role"`
	Ordinal   int    `json:"ordinal"`
	Required  bool   `json:"required"`
	CreatedAt string `json:"created_at"`
}

// ResolveAssetCommand carries the inputs for ResolveAndRegister.
type ResolveAssetCommand struct {
	Kind         string // voiceover, scene_image, music, etc.
	Reference    string // original source reference (URL, path, velox-asset://)
	SourceType   string // override source type classification
	MetadataJSON string // optional extra metadata
	// ExpectedSHA256 binds a deferred source refresh to the digest certified
	// by the submitting plan. Empty preserves the generic ingestion contract.
	ExpectedSHA256 string
	// ExpectedSizeBytes binds a streamed upload to its declared immutable size.
	// Zero keeps the existing resolver-ingestion behavior.
	ExpectedSizeBytes int64
	// UnboundedSize is reserved for the authenticated direct-publish MP4
	// upload path. It disables only the byte ceiling for this registered
	// asset; path, MIME, MP4, and media-probe checks still apply.
	UnboundedSize bool

	// PreRegistrationValidation runs against the staged, security-validated
	// file before it can be deduplicated or inserted. It is intentionally an
	// internal callback seam for contracts such as final_audio that require
	// media metadata validation before a READY registry row is created.
	PreRegistrationValidation func(ctx context.Context, path, mimeType string, sizeBytes int64) (*MediaMetadata, error)
}

// Reference returns the canonical velox-asset:// URI for this asset.
func (a *Asset) Reference() string {
	if a == nil || strings.TrimSpace(a.AssetID) == "" {
		return ""
	}
	return assetref.SchemeVeloxAsset + "://" + a.AssetID
}

// IsTerminal reports whether this asset has finished its lifecycle.
func (a *Asset) IsTerminal() bool {
	switch a.Status {
	case AssetStatusQuarantined, AssetStatusDeleted:
		return true
	}
	return false
}

// ComputeSHA256 reads r fully and returns the hex-encoded SHA-256 hash.
func ComputeSHA256(r io.Reader) (string, error) {
	h := sha256.New()
	n, err := io.Copy(h, r)
	if err != nil {
		return "", fmt.Errorf("compute sha256: %w", err)
	}
	if n == 0 {
		return "", fmt.Errorf("compute sha256: empty input")
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// AssetRecord is the storage projection of an assets row.
type AssetRecord struct {
	AssetID         string
	Kind            string
	Status          string
	SHA256          string
	MimeType        string
	SizeBytes       int64
	StorageProvider string
	StorageKey      string
	MetadataJSON    string
	CreatedAt       string
	VerifiedAt      string
	DeletedAt       string
}

// AssetSourceRecord is the storage projection of an asset_sources row.
type AssetSourceRecord struct {
	SourceID        string
	AssetID         string
	SourceType      string
	SourceReference string
	SourceAccountID string
	MetadataJSON    string
	CreatedAt       string
}
