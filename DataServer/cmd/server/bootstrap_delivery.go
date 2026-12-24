package main

import (
	"context"
	"fmt"
	"path/filepath"
	"time"

	"velox-server/internal/app"
	"velox-server/internal/artifactsstore"
	"velox-server/internal/config"
	"velox-server/internal/credentials"
	"velox-server/internal/deliveries"
	deliveryProviders "velox-server/internal/deliveries/providers"
	"velox-server/internal/deliverystore"
	"velox-server/internal/logging"
	"velox-server/internal/socialclient"
	"velox-server/internal/store"
)

type deliveryComposition struct {
	Runner     *deliveries.DeliveryRunner
	DriveRelay *deliveryProviders.DriveStreamRelay
}

func buildDeliveryComposition(cfg *config.Config, p *persistenceDeps, driveMod *app.DriveModule, socialClientCfg socialclient.Config) (*deliveryComposition, error) {
	d := &deliveryComposition{}
	deliveryReg := deliveries.NewRegistry()
	var driveProvider *deliveryProviders.DriveProvider
	if driveMod != nil {
		driveProvider = deliveryProviders.NewDriveProvider(driveMod.Service(), p.BlobStore)
		deliveryReg.Register(driveProvider)
		logServerf(context.Background(), logging.LevelInfo, logging.CodeServerBootstrap, "[BOOTSTRAP] Delivery provider registered: drive")
	}
	if err := p.SQLite.Delivery().InsertDeliveryDestination(&deliverystore.DeliveryDestination{
		DestinationID: "local-fallback",
		Provider:      "local_export",
		Name:          "Local fallback export",
		Enabled:       true,
	}); err != nil {
		return nil, fmt.Errorf("bootstrap: ensure local fallback destination: %w", err)
	}
	localExportRoot := filepath.Join(cfg.Runtime.StorageDir, "local-deliveries")
	deliveryReg.Register(deliveryProviders.NewLocalExportProvider(localExportRoot, p.BlobStore))
	logServerf(context.Background(), logging.LevelInfo, logging.CodeServerBootstrap, "[BOOTSTRAP] Delivery provider registered: local_export root=%s", localExportRoot)
	socialGatewayProvider := deliveryProviders.NewSocialGatewayProvider(socialClientCfg)
	deliveryReg.Register(socialGatewayProvider)
	deliveryReg.RegisterLegacyPhaseProvider(socialGatewayProvider)
	logServerf(context.Background(), logging.LevelInfo, logging.CodeServerBootstrap, "[BOOTSTRAP] Delivery provider registered: %s (%s)", socialGatewayProvider.Name(), socialClientCfg)
	if err := deliveryReg.ValidateCredentialContracts(); err != nil {
		return nil, fmt.Errorf("delivery provider credential contract: %w", err)
	}
	if driveMod != nil && driveMod.Service() != nil {
		relay, err := deliveryProviders.NewDriveStreamRelay(store.NewDeliveryRelaySessionStore(p.SQLite.DB()), artifactsstore.NewSQLiteUploadRepository(p.SQLite.DB()), p.BlobStore, driveMod.Service(), 8*1024*1024)
		if err != nil {
			logServerf(context.Background(), logging.LevelWarn, logging.CodeServerBootstrapWarn, "[BOOTSTRAP] Drive stream relay unavailable; delivery runner will use verified artifact uploads: %v", err)
		} else {
			d.DriveRelay = relay
			if driveProvider != nil {
				driveProvider.WithRelayEvidenceReader(relay)
				logServerf(context.Background(), logging.LevelInfo, logging.CodeServerBootstrap, "[BOOTSTRAP] Drive stream relay enabled (master-side resumable upload)")
			}
		}
	}
	if cfg.Runtime.DeliveryDisabled {
		logServerf(context.Background(), logging.LevelWarn, logging.CodeServerBootstrapWarn, "[BOOTSTRAP] DeliveryRunner disabled by VELOX_DELIVERY_DISABLED")
		return d, nil
	}
	deliveryConfig := deliveries.DefaultRunnerConfig()
	if cfg.Runtime.DeliveryConcurrency > 0 {
		deliveryConfig.Concurrency = cfg.Runtime.DeliveryConcurrency
		if deliveryConfig.ClaimBatch < deliveryConfig.Concurrency {
			deliveryConfig.ClaimBatch = deliveryConfig.Concurrency
		}
	}
	d.Runner = deliveries.NewDeliveryRunner(
		deliveryConfig,
		deliveryReg,
		p.SQLite.Delivery(),
		p.SQLite,
		fmt.Sprintf("delivery-runner-%d", time.Now().UnixNano()),
	)
	if keys, keyErr := credentials.LoadKeyring(cfg.Runtime.Credentials); keyErr == nil {
		if vault, vaultErr := credentials.NewVault(p.SQLite, keys); vaultErr == nil {
			d.Runner.WithCredentialVault(vault)
			logServerf(context.Background(), logging.LevelInfo, logging.CodeServerBootstrap, "[BOOTSTRAP] Delivery credential vault enabled")
		}
	} else {
		logServerf(context.Background(), logging.LevelWarn, logging.CodeServerBootstrapWarn, "[BOOTSTRAP] Delivery credential vault unavailable: %v", keyErr)
	}
	return d, nil
}
