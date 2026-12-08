package pipeline

import (
	"context"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"velox-shared/controltransport"
)

type recordingAssetPrewarmDispatcher struct {
	workerID string
	request  string
	assets   []controltransport.AssetPrewarmAsset
	err      error
}

func (d *recordingAssetPrewarmDispatcher) SendAssetPrewarm(_ context.Context, workerID, requestID string, assets []controltransport.AssetPrewarmAsset) error {
	d.workerID, d.request, d.assets = workerID, requestID, assets
	return d.err
}

func TestAssetPrewarmQueuesCacheOnlyRequest(t *testing.T) {
	gin.SetMode(gin.TestMode)
	dispatcher := &recordingAssetPrewarmDispatcher{}
	router := gin.New()
	router.POST("/api/v1/assets/prewarm", (&Handlers{assetPrewarmer: dispatcher}).AssetPrewarm())
	body := `{"request_id":"prewarm-1","worker_id":"worker-a","assets":[{"sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","drive_file_id":"drive-1","size_bytes":1024,"kind":"video","mime_type":"video/mp4"}]}`
	req := httptest.NewRequest("POST", "/api/v1/assets/prewarm", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, req)
	if response.Code != 202 {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	if dispatcher.workerID != "worker-a" || dispatcher.request != "prewarm-1" || len(dispatcher.assets) != 1 {
		t.Fatalf("dispatched worker=%q request=%q assets=%+v", dispatcher.workerID, dispatcher.request, dispatcher.assets)
	}
}

func TestAssetPrewarmRejectsInvalidHashBeforeDispatch(t *testing.T) {
	gin.SetMode(gin.TestMode)
	dispatcher := &recordingAssetPrewarmDispatcher{}
	router := gin.New()
	router.POST("/api/v1/assets/prewarm", (&Handlers{assetPrewarmer: dispatcher}).AssetPrewarm())
	body := `{"request_id":"prewarm-1","worker_id":"worker-a","assets":[{"sha256":"bad","drive_file_id":"drive-1","size_bytes":1024,"kind":"video"}]}`
	req := httptest.NewRequest("POST", "/api/v1/assets/prewarm", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, req)
	if response.Code != 400 {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	if dispatcher.request != "" {
		t.Fatalf("invalid prewarm request was dispatched: %+v", dispatcher)
	}
}
