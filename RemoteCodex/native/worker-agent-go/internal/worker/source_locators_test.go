package worker

import (
	"context"
	"testing"
)

func TestRememberRuntimeAssetLocator(t *testing.T) {
	const locator = "https://77.93.152.122/objects/hash?expires=1&sig=opaque"
	w := &Worker{}
	w.rememberRuntimeAssetLocator(map[string]interface{}{
		"asset_id":   "final-fragment-1",
		"url":        "velox-asset://final-fragment-1",
		"source_uri": locator,
	})
	if got := w.sourceLocator("final-fragment-1"); got != locator {
		t.Fatalf("source locator = %q, want runtime HTTPS source_uri", got)
	}
}

// TestAssetSourceURIPrefersTaskContext pins the ticket-26 precedence: the locator
// carried by the V2 task wins over the worker-wide prefetch map, which may be
// empty or belong to an older plan.
func TestAssetSourceURIPrefersTaskContext(t *testing.T) {
	const (
		prefetch = "https://77.93.152.122/objects/from-prefetch"
		task     = "https://77.93.152.122/objects/from-task"
	)
	w := &Worker{}
	w.rememberSourceLocator("asset-1", prefetch)
	ctx := withAssetSourceURI(context.Background(), task)
	if got := w.assetSourceURI(ctx, "asset-1"); got != task {
		t.Fatalf("assetSourceURI(task ctx) = %q, want the task locator", got)
	}
	if got := w.assetSourceURI(context.Background(), "asset-1"); got != prefetch {
		t.Fatalf("assetSourceURI(legacy ctx) = %q, want the prefetch fallback", got)
	}
}
