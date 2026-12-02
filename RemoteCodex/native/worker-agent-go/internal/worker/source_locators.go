package worker

import (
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
