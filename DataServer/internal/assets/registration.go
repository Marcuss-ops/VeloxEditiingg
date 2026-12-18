package assets

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"velox-server/internal/identity"
	"velox-server/internal/inputsecurity"

	"velox-shared/iopool"
)

// registration.go owns the asset-registration pipeline: the unique
// ResolveAndRegister method that resolves a reference, content-addresses
// the bytes, deduplicates by SHA-256, stores via BlobStore, and registers
// in the DB. The media-extension helper lives in media_extension.go;
// the per-asset-role collectors/applicators live in rewrite_voiceover.go
// and rewrite_scene_images.go.

// ResolveAndRegister resolves a reference (or a trusted internal reader),
// content-addresses the bytes, deduplicates by SHA-256, stores via BlobStore,
// and registers in the DB.
//
//nolint:funlen // Staging, verification, promotion, and registration share one cleanup lifecycle.
func (s *AssetService) ResolveAndRegister(ctx context.Context, cmd ResolveAssetCommand) (*Asset, error) {
	if s == nil || s.repo == nil {
		return nil, fmt.Errorf("asset service unavailable")
	}
	reference := strings.TrimSpace(cmd.Reference)
	if reference == "" {
		return nil, fmt.Errorf("empty reference")
	}
	// 1. Resolve via resolver registry → Source, unless an internal caller
	// provided a bounded direct reader (for example an authenticated CAS PUT).
	var source *Source
	var err error
	if cmd.UnboundedSize {
		source, err = s.registry.ResolveLocalFileWithoutSizeLimit(ctx, reference)
	} else {
		source, err = s.registry.ResolveByInference(ctx, reference)
	}
	if err != nil {
		return nil, fmt.Errorf("resolve %s: %w", reference, err)
	}
	if source == nil || source.Reader == nil {
		return nil, fmt.Errorf("resolver returned no reader for %s", reference)
	}
	return s.registerResolvedSource(ctx, cmd, source)
}

// RegisterReader streams bytes from an authenticated upload directly into the
// canonical CAS staging file. It shares the same validation, checksum,
// deduplication, atomic promotion, and registry path as resolver ingestion.
func (s *AssetService) RegisterReader(ctx context.Context, cmd ResolveAssetCommand, reader io.ReadCloser, mimeType string) (*Asset, error) {
	if reader == nil {
		return nil, fmt.Errorf("nil asset reader")
	}
	return s.registerResolvedSource(ctx, cmd, &Source{
		Reader: reader, MIMEType: strings.TrimSpace(mimeType), SourceType: strings.TrimSpace(cmd.SourceType),
	})
}

//nolint:funlen // Staging, verification, promotion, and registration share one cleanup lifecycle.
func (s *AssetService) registerResolvedSource(ctx context.Context, cmd ResolveAssetCommand, source *Source) (*Asset, error) {
	if s == nil || s.repo == nil {
		if source != nil && source.Reader != nil {
			_ = source.Reader.Close()
		}
		return nil, fmt.Errorf("asset service unavailable")
	}
	reference := strings.TrimSpace(cmd.Reference)
	if reference == "" {
		if source != nil && source.Reader != nil {
			_ = source.Reader.Close()
		}
		return nil, fmt.Errorf("empty reference")
	}
	kind := strings.TrimSpace(cmd.Kind)
	if kind == "" {
		if source != nil && source.Reader != nil {
			_ = source.Reader.Close()
		}
		return nil, fmt.Errorf("empty kind")
	}
	expectedSHA256 := strings.ToLower(strings.TrimSpace(cmd.ExpectedSHA256))
	if expectedSHA256 != "" {
		if len(expectedSHA256) != sha256.Size*2 {
			_ = source.Reader.Close()
			return nil, fmt.Errorf("expected SHA-256 must be 64 hexadecimal characters")
		}
		if _, decodeErr := hex.DecodeString(expectedSHA256); decodeErr != nil {
			_ = source.Reader.Close()
			return nil, fmt.Errorf("expected SHA-256 must be 64 hexadecimal characters")
		}
	}
	if source == nil || source.Reader == nil {
		return nil, fmt.Errorf("resolver returned no reader for %s", reference)
	}
	defer source.Reader.Close()

	// 2. Stage bytes to temp file while computing SHA-256
	ext := extensionFromName(source.MIMEType)
	stagingPath, err := s.blobStore.StagingPath("assets", "pending", ext)
	if err != nil {
		return nil, fmt.Errorf("staging path: %w", err)
	}

	stagingFile, err := s.blobStore.OpenStagedWrite(stagingPath)
	if err != nil {
		return nil, fmt.Errorf("create staging file: %w", err)
	}

	hasher := sha256.New()
	tee := io.TeeReader(source.Reader, hasher)
	maxBytes := int64(0)
	if s.security != nil {
		maxBytes = s.security.Policy().MaxBytes
	}
	if !cmd.UnboundedSize && maxBytes <= 0 {
		maxBytes = 256 * 1024 * 1024
	}
	// A4-3: pooled 1 MiB copy buffer (velox-shared/iopool) — asset staging
	// streams hundreds of MB per registration; a fresh buffer per call
	// churns GC under concurrent intake.
	pooled := iopool.Get()
	defer iopool.Put(pooled)
	reader := io.Reader(tee)
	if !cmd.UnboundedSize {
		reader = io.LimitReader(tee, maxBytes+1)
	}
	sizeBytes, err := io.CopyBuffer(stagingFile, reader, pooled[:])
	if err != nil {
		_ = stagingFile.Close()
		_ = s.blobStore.RemoveStaging(stagingPath)
		return nil, fmt.Errorf("stage bytes: %w", err)
	}
	if err := stagingFile.Sync(); err != nil {
		_ = stagingFile.Close()
		_ = s.blobStore.RemoveStaging(stagingPath)
		return nil, fmt.Errorf("sync staging: %w", err)
	}
	_ = stagingFile.Close()

	if sizeBytes == 0 {
		_ = s.blobStore.RemoveStaging(stagingPath)
		return nil, fmt.Errorf("empty asset from %s", reference)
	}
	if cmd.ExpectedSizeBytes > 0 && sizeBytes != cmd.ExpectedSizeBytes {
		_ = s.blobStore.RemoveStaging(stagingPath)
		return nil, fmt.Errorf("asset size mismatch: expected %d bytes, got %d", cmd.ExpectedSizeBytes, sizeBytes)
	}
	if !cmd.UnboundedSize && sizeBytes > maxBytes {
		securityErr := inputsecurity.NewError(inputsecurity.NormalizeKind(cmd.Kind), inputsecurity.ErrDownloadTooLarge, "asset exceeds the input byte limit", nil)
		if s.security != nil {
			_ = s.security.Quarantine(stagingPath, inputsecurity.NormalizeKind(cmd.Kind), inputsecurity.ErrDownloadTooLarge, securityErr.Error())
		} else {
			_ = s.blobStore.RemoveStaging(stagingPath)
		}
		return nil, securityErr
	}
	if s.security == nil {
		_ = s.blobStore.RemoveStaging(stagingPath)
		return nil, fmt.Errorf("input security validator unavailable")
	}
	var validation inputsecurity.Validation
	var validationErr error
	if cmd.UnboundedSize {
		validation, validationErr = s.security.ValidateFileWithoutSizeLimit(ctx, stagingPath, inputsecurity.NormalizeKind(cmd.Kind), source.MIMEType)
	} else {
		validation, validationErr = s.security.ValidateFile(ctx, stagingPath, inputsecurity.NormalizeKind(cmd.Kind), source.MIMEType)
	}
	if validationErr != nil {
		if quarantineErr := s.security.Quarantine(stagingPath, inputsecurity.NormalizeKind(cmd.Kind), inputsecurity.CodeOf(validationErr), validationErr.Error()); quarantineErr != nil {
			return nil, fmt.Errorf("validate asset: %w; quarantine: %w", validationErr, quarantineErr)
		}
		return nil, validationErr
	}
	sha256hex := hex.EncodeToString(hasher.Sum(nil))
	if expectedSHA256 != "" && sha256hex != expectedSHA256 {
		_ = s.blobStore.RemoveStaging(stagingPath)
		return nil, fmt.Errorf("%w: expected %s, got %s", ErrExpectedSHA256Mismatch, expectedSHA256, sha256hex)
	}

	// 3. Contract-specific preflight runs while the bytes are still staged.
	// This is before dedup and INSERT so a malformed final_audio can never
	// become a READY registry row and only fail later at the consumer gate.
	var preflightMetadata *MediaMetadata
	if cmd.PreRegistrationValidation != nil {
		var preflightErr error
		preflightMetadata, preflightErr = cmd.PreRegistrationValidation(ctx, stagingPath, validation.MIMEType, sizeBytes)
		if preflightErr != nil {
			_ = s.blobStore.RemoveStaging(stagingPath)
			return nil, fmt.Errorf("pre-registration validation: %w", preflightErr)
		}
		if preflightMetadata == nil {
			_ = s.blobStore.RemoveStaging(stagingPath)
			return nil, fmt.Errorf("pre-registration validation: metadata result is required")
		}
		// A contract that returns verified metadata must be persisted through
		// the atomic repository surface. Refuse before promotion when the
		// configured repository cannot provide it; never leave a READY row
		// that the final-audio consumer will reject later.
		if _, ok := s.repo.(VerifiedAssetRepository); !ok {
			_ = s.blobStore.RemoveStaging(stagingPath)
			return nil, fmt.Errorf("pre-registration validation: repository lacks atomic verified-asset support")
		}
	}

	// 4. Dedup by immutable content identity. A READY row whose local blob
	// vanished can be restored only from the verified bytes staged above;
	// quarantined and deleted rows are never silently reopened.
	existing, lookupErr := s.repo.GetBySHA256(ctx, sha256hex)
	if lookupErr != nil {
		_ = s.blobStore.RemoveStaging(stagingPath)
		return nil, fmt.Errorf("lookup asset by SHA-256: %w", lookupErr)
	}
	if existing != nil {
		if existing.Status != AssetStatusReady || existing.StorageProvider != "local" || existing.SizeBytes != sizeBytes || !strings.EqualFold(existing.SHA256, sha256hex) || !strings.EqualFold(existing.Kind, kind) {
			_ = s.blobStore.RemoveStaging(stagingPath)
			return nil, fmt.Errorf("asset identity exists in non-repairable state")
		}
		blobReader, canInspect := s.blobStore.(interface {
			ReadFinal(string) (*os.File, error)
		})
		if !canInspect || registeredBlobPresent(blobReader, existing.StorageKey, existing.SizeBytes) {
			_ = s.blobStore.RemoveStaging(stagingPath)
			return s.recordDeduplicatedSource(ctx, existing, source, cmd, reference)
		}
		restorer, ok := s.repo.(MissingReadyBlobRestorer)
		if !ok {
			_ = s.blobStore.RemoveStaging(stagingPath)
			return nil, fmt.Errorf("asset repository cannot safely restore a missing READY blob")
		}
		finalPath := s.blobStore.FinalPath("assets", existing.AssetID, ext)
		storageKey, promoteErr := s.blobStore.PromoteToFinal(stagingPath, finalPath)
		if promoteErr != nil {
			return nil, fmt.Errorf("promote restored asset blob: %w", promoteErr)
		}
		now := s.clock.Now().UTC().Format(time.RFC3339)
		changed, restoreErr := restorer.RestoreMissingReadyBlob(ctx, existing.AssetID, sha256hex, sizeBytes, existing.StorageKey, storageKey, validation.MIMEType, now)
		if restoreErr != nil || !changed {
			if remover, ok := s.blobStore.(FinalBlobRemover); ok {
				_ = remover.RemoveFinal(storageKey)
			}
			if restoreErr != nil {
				return nil, fmt.Errorf("restore missing READY asset blob: %w", restoreErr)
			}
			return nil, fmt.Errorf("restore missing READY asset blob: registry identity changed")
		}
		existing.StorageKey = storageKey
		existing.MimeType = validation.MIMEType
		existing.VerifiedAt = now
		s.persistMediaMetadata(ctx, existing.AssetID, finalPath, validation.MIMEType)
		return s.recordDeduplicatedSource(ctx, existing, source, cmd, reference)
	}

	// 5. Promote to final storage
	assetID := sha256hex
	finalPath := s.blobStore.FinalPath("assets", assetID, ext)
	storageKey, err := s.blobStore.PromoteToFinal(stagingPath, finalPath)
	if err != nil {
		return nil, fmt.Errorf("promote to final: %w", err)
	}

	// 6. Insert asset record
	now := s.clock.Now().UTC().Format(time.RFC3339)
	assetRecord := AssetRecord{
		AssetID:         assetID,
		Kind:            kind,
		Status:          AssetStatusReady,
		SHA256:          sha256hex,
		MimeType:        validation.MIMEType,
		SizeBytes:       sizeBytes,
		StorageProvider: "local",
		StorageKey:      storageKey,
		MetadataJSON:    cmd.MetadataJSON,
		CreatedAt:       now,
		VerifiedAt:      now,
	}
	if preflightMetadata != nil {
		verifiedRepo := s.repo.(VerifiedAssetRepository)
		metadataRecord, metadataErr := s.mediaMetadataRecord(assetID, preflightMetadata)
		if metadataErr != nil {
			return nil, fmt.Errorf("build verified media metadata: %w", metadataErr)
		}
		sourceID, sourceErr := identity.NewHex128()
		if sourceErr != nil {
			if remover, ok := s.blobStore.(FinalBlobRemover); ok {
				_ = remover.RemoveFinal(storageKey)
			}
			return nil, fmt.Errorf("generate source ID: %w", sourceErr)
		}
		sourceType := strings.TrimSpace(cmd.SourceType)
		if sourceType == "" {
			sourceType = source.SourceType
		}
		sourceRecord := AssetSourceRecord{
			SourceID:        sourceID,
			AssetID:         assetID,
			SourceType:      sourceType,
			SourceReference: reference,
			MetadataJSON:    cmd.MetadataJSON,
			CreatedAt:       now,
		}
		if err := verifiedRepo.InsertWithMediaMetadataAndSource(ctx, assetRecord, metadataRecord, sourceRecord); err != nil {
			if remover, ok := s.blobStore.(FinalBlobRemover); ok {
				_ = remover.RemoveFinal(storageKey)
			}
			return nil, fmt.Errorf("insert verified asset: %w", err)
		}
	} else {
		if err := s.repo.Insert(ctx, assetRecord); err != nil {
			return nil, fmt.Errorf("insert asset: %w", err)
		}

		// 7. Persist canonical media metadata (Fase C1): run the one-time
		// probe on the promoted final blob and store the verified result.
		// Best-effort for generic assets; contract-specific paths return
		// metadata above only after the atomic verified insert succeeds.
		s.persistMediaMetadata(ctx, assetID, finalPath, validation.MIMEType)
	}

	// 8. Insert source record for generic registrations. The final_audio
	// path inserted its source in the same transaction as asset+metadata.
	if preflightMetadata == nil {
		sourceID, err := identity.NewHex128()
		if err != nil {
			return nil, fmt.Errorf("generate source ID: %w", err)
		}
		sourceType := strings.TrimSpace(cmd.SourceType)
		if sourceType == "" {
			sourceType = source.SourceType
		}
		sourceRecord := AssetSourceRecord{
			SourceID:        sourceID,
			AssetID:         assetID,
			SourceType:      sourceType,
			SourceReference: reference,
			MetadataJSON:    cmd.MetadataJSON,
			CreatedAt:       now,
		}
		if err := s.repo.InsertSource(ctx, sourceRecord); err != nil {
			return nil, fmt.Errorf("insert source: %w", err)
		}
	}

	return &Asset{
		AssetID:         assetID,
		Kind:            kind,
		Status:          AssetStatusReady,
		SHA256:          sha256hex,
		MimeType:        validation.MIMEType,
		SizeBytes:       sizeBytes,
		StorageProvider: "local",
		StorageKey:      storageKey,
		MetadataJSON:    cmd.MetadataJSON,
		CreatedAt:       now,
		VerifiedAt:      now,
	}, nil
}

func (s *AssetService) recordDeduplicatedSource(ctx context.Context, existing *AssetRecord, source *Source, cmd ResolveAssetCommand, reference string) (*Asset, error) {
	sourceID, err := identity.NewHex128()
	if err != nil {
		return nil, fmt.Errorf("generate source ID: %w", err)
	}
	sourceType := strings.TrimSpace(cmd.SourceType)
	if sourceType == "" && source != nil {
		sourceType = source.SourceType
	}
	if err := s.repo.InsertSource(ctx, AssetSourceRecord{
		SourceID: sourceID, AssetID: existing.AssetID, SourceType: sourceType,
		SourceReference: reference, MetadataJSON: cmd.MetadataJSON,
		CreatedAt: s.clock.Now().UTC().Format(time.RFC3339),
	}); err != nil {
		return nil, fmt.Errorf("insert deduplicated source: %w", err)
	}
	return s.recordToAsset(existing), nil
}
