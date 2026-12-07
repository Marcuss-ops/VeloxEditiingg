package worker

import (
	"context"
	"net/url"
	"strings"

	"velox-shared/assetref"
)

// rememberSourceLocator records the direct provider locator delivered by a
// trusted FutureAssetPlan. It contains no credentials and never performs I/O.
func (w *Worker) rememberSourceLocator(assetID, sourceURI string) {
	if w == nil || strings.TrimSpace(assetID) == "" || strings.TrimSpace(sourceURI) == "" {
		return
	}
	if isDeferredDriveSourceURI(sourceURI) {
		// Google Drive URLs require the Master-held credential. Never retain
		// them as unauthenticated direct worker sources.
		return
	}
	w.sourceLocatorMu.Lock()
	defer w.sourceLocatorMu.Unlock()
	if w.sourceLocators == nil {
		w.sourceLocators = make(map[string]string)
	}
	w.sourceLocators[strings.TrimSpace(assetID)] = strings.TrimSpace(sourceURI)
}

func isDeferredDriveSourceURI(raw string) bool {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return false
	}
	ref, err := assetref.Parse(raw)
	if err == nil && ref.IsDeferredDrive() {
		return true
	}
	_, err = assetref.ParseDriveFileID(raw)
	return err == nil
}

func (w *Worker) sourceLocator(assetID string) string {
	if w == nil {
		return ""
	}
	w.sourceLocatorMu.RLock()
	defer w.sourceLocatorMu.RUnlock()
	return w.sourceLocators[strings.TrimSpace(assetID)]
}

// assetSourceURIContextKey pins the transport locator of ONE asset resolution.
// The compiled V2 plan already carries the Producer-authorized source_uri for
// every runtime asset; keeping it on the resolution context makes the task
// self-sufficient and keeps concurrent assets isolated. The worker-wide
// w.sourceLocators map stays a compatibility fallback for legacy payloads and
// prefetch, never the correctness path for a V2 asset.
type assetSourceURIContextKey struct{}

func withAssetSourceURI(ctx context.Context, sourceURI string) context.Context {
	sourceURI = strings.TrimSpace(sourceURI)
	if sourceURI == "" {
		return ctx
	}
	return context.WithValue(ctx, assetSourceURIContextKey{}, sourceURI)
}

// workerDirectSourceAllowed reports whether the worker may fetch this locator
// itself. The same policy as the transferer applies (HTTPS, port 443, exact
// host allowlist) and deferred Drive locators stay on the authenticated Master
// bridge because the worker does not hold the Drive credential.
func workerDirectSourceAllowed(sourceURI string) bool {
	sourceURI = strings.TrimSpace(sourceURI)
	if sourceURI == "" || isDeferredDriveSourceURI(sourceURI) {
		return false
	}
	parsed, err := url.Parse(sourceURI)
	if err != nil || parsed.Scheme != "https" || !isAllowedDirectSourceHost(parsed.Hostname()) {
		return false
	}
	return parsed.Port() == "" || parsed.Port() == "443"
}

func assetSourceURIFromContext(ctx context.Context) (string, bool) {
	if ctx == nil {
		return "", false
	}
	sourceURI, ok := ctx.Value(assetSourceURIContextKey{}).(string)
	sourceURI = strings.TrimSpace(sourceURI)
	return sourceURI, ok && sourceURI != ""
}

// assetSourceURI is the one precedence rule for byte transport: the locator
// pinned by this task wins; the worker-wide prefetch map is only a legacy
// fallback. downloadVeloxAssetWithMetadata calls this on every resolution.
func (w *Worker) assetSourceURI(ctx context.Context, assetID string) string {
	if sourceURI, ok := assetSourceURIFromContext(ctx); ok {
		return sourceURI
	}
	return w.sourceLocator(assetID)
}
