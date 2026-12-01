package pipeline

import (
	"testing"

	"velox-server/internal/store"
)

func TestPrefetchAssetStatesDoesNotCallFailedAssetReady(t *testing.T) {
	events := []store.JobEvent{
		{Event: "prefetch.asset_ready", RawJSON: `{"asset_key":"legacy","error_reason":"asset not found"}`},
		{Event: "prefetch.asset_failed", RawJSON: `{"asset_key":"current","error_reason":"asset not found"}`},
		{Event: "prefetch.asset_ready", RawJSON: `{"asset_key":"healthy","cache_hit":true}`},
	}

	states := prefetchAssetStates(events)
	for key, want := range map[string]string{
		"legacy":  "FAILED",
		"current": "FAILED",
		"healthy": "READY",
	} {
		if got := states[key]; got != want {
			t.Errorf("state for %q = %q, want %q", key, got, want)
		}
	}
}

func TestTerminalJobStatusUsesCanonicalJobLifecycle(t *testing.T) {
	for _, status := range []string{"SUCCEEDED", "FAILED", "CANCELLED", " canceled ", "REJECTED"} {
		if !terminalJobStatus(status) {
			t.Errorf("terminalJobStatus(%q) = false, want true", status)
		}
	}
	for _, status := range []string{"PENDING", "RUNNING", "AWAITING_ARTIFACT", "unknown"} {
		if terminalJobStatus(status) {
			t.Errorf("terminalJobStatus(%q) = true, want false", status)
		}
	}
}
