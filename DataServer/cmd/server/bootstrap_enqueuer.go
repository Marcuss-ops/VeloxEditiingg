package main

import (
	"context"
	"fmt"

	"velox-server/internal/config"
	"velox-server/internal/deliveries"
	"velox-server/internal/jobs/enqueue"
	"velox-server/internal/logging"
	"velox-server/internal/socialclient"
)

func buildEnqueuer(cfg *config.Config, p *persistenceDeps, j *jobsDeps, t *taskDeps, assets *assetComposition) (*enqueue.Enqueuer, socialclient.Config, error) {
	// Delivery routing is explicit: there is no global destination fallback.
	t.AtomicCreator.WithDeliveryPlanPolicy(true)
	planResolver := deliveries.NewSQLiteDeliveryPlanResolver(p.SQLite.DB())
	planAdapter := &deliveryPlanResolverAdapter{inner: planResolver}
	enqueuer := enqueue.NewEnqueuer(t.AtomicCreator, j.Repository, assets.Service, planAdapter)
	for _, alias := range cfg.Compatibility.RetiredSocialAliases {
		logServerf(context.Background(), logging.LevelWarn, logging.CodeServerBootstrapWarn, "[BOOTSTRAP][SOCIALCLIENT] WARN legacy alias env detected: %s is RETIRED (PR-15.10) and NOT honored — rename to %s.", alias.Env, alias.Canonical)
	}
	socialClientCfg := socialclient.ConfigFromRuntime(cfg.Runtime.Social)
	if err := socialClientCfg.Validate(); err != nil {
		logServerf(context.Background(), logging.LevelWarn, logging.CodeServerBootstrapWarn, "[BOOTSTRAP] socialclient config invalid: %v — provider will refuse deliveries until fixed", err)
	}
	socialClient := socialclient.New(socialClientCfg)
	enqueuer.WithSocialValidator(socialClient)
	logServerf(context.Background(), logging.LevelInfo, logging.CodeServerBootstrap, "[BOOTSTRAP] Enqueuer wired with social destination validator (%s)", socialClientCfg)
	if enqueuer == nil {
		return nil, socialClientCfg, fmt.Errorf("bootstrap: enqueuer construction failed")
	}
	return enqueuer, socialClientCfg, nil
}
