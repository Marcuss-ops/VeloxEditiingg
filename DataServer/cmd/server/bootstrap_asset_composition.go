package main

import (
	voiceoverassets "velox-server/internal/assets"
	"velox-server/internal/config"
	"velox-server/internal/platform/clock"
	"velox-server/internal/store"
)

type assetComposition struct {
	Service *voiceoverassets.AssetService
	Repo    *store.SQLiteAssetRepository
}

func buildAssetComposition(cfg *config.Config, p *persistenceDeps, driveSvc voiceoverassets.DriveDownloader) *assetComposition {
	voiceoverStore := voiceoverassets.NewStore(cfg.Runtime.DataDir, cfg.Runtime.MaxVoiceoverBytes, []string{cfg.Runtime.DataDir})
	voiceoverStore.SetRewriteDevBypass(cfg.Runtime.AssetRewriteDevBypass)
	typedResolvers := voiceoverassets.NewTypedResolversFromStore(voiceoverStore, driveSvc, nil)
	assetRegistry := voiceoverassets.NewResolverRegistry(typedResolvers...)
	assetRepo := store.NewSQLiteAssetRepository(p.SQLite)
	assetSvc := voiceoverassets.NewAssetService(assetRepo, p.BlobStore, assetRegistry, clock.System{})
	return &assetComposition{Service: assetSvc, Repo: assetRepo}
}
