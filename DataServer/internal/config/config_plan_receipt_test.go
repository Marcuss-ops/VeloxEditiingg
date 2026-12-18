package config

import "testing"

func TestPlanReceiptSignerDefaultsUsePersistedMasterSecretDirectory(t *testing.T) {
	t.Setenv("VELOX_PLAN_RECEIPT_SIGNING_KEY_FILE", "")
	t.Setenv("VELOX_PLAN_RECEIPT_KEY_ID", "")
	cfg := loadRuntimeConfig("", RawConfigFromEnv())
	if cfg.PlanReceiptSigningKeyFile != "/opt/velox/current/.velox/secrets/video-plan-receipt-ed25519.key" {
		t.Fatalf("default signing key path = %q", cfg.PlanReceiptSigningKeyFile)
	}
	if cfg.PlanReceiptKeyID != "master-video-v1" {
		t.Fatalf("default signing key id = %q", cfg.PlanReceiptKeyID)
	}
}
