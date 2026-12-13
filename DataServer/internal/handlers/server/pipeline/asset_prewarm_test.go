package pipeline

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"velox-shared/contract"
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

type recordingAssetPrewarmCertifier struct {
	alreadyCertified bool
	request          contract.VideoSourceCertificationV1
}

func (c *recordingAssetPrewarmCertifier) BuildStandaloneVideoSourceCertification(source contract.AssetRefV2) (contract.VideoSourceCertificationV1, string, error) {
	c.request = contract.VideoSourceCertificationV1{Version: 1, Source: source, OutputProfileID: "test-profile", OutputProfileRevision: "test-revision"}
	return c.request, "test-identity", nil
}

func (c *recordingAssetPrewarmCertifier) HasVideoSourceCertificate(context.Context, string) (bool, error) {
	return c.alreadyCertified, nil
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

func TestAssetPrewarmQueuesStandaloneVideoCertification(t *testing.T) {
	gin.SetMode(gin.TestMode)
	dispatcher := &recordingAssetPrewarmDispatcher{}
	certifier := &recordingAssetPrewarmCertifier{}
	router := gin.New()
	h := (&Handlers{assetPrewarmer: dispatcher}).WithAssetPrewarmCertifier(certifier)
	router.POST("/api/v1/assets/prewarm", h.AssetPrewarm())
	body := `{"request_id":"prewarm-cert-1","worker_id":"worker-a","assets":[{"sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","drive_file_id":"drive-123","size_bytes":1024,"kind":"video","mime_type":"video/mp4","certify_video":true}]}`
	req := httptest.NewRequest("POST", "/api/v1/assets/prewarm", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, req)
	if response.Code != 202 {
		t.Fatalf("status=%d body=%s", response.Code, response.Body.String())
	}
	var receipt struct {
		CertificationsQueued int `json:"certifications_queued"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &receipt); err != nil {
		t.Fatal(err)
	}
	if receipt.CertificationsQueued != 1 || len(dispatcher.assets) != 1 {
		t.Fatalf("receipt=%+v dispatched=%+v", receipt, dispatcher.assets)
	}
	var request contract.VideoSourceCertificationV1
	if err := json.Unmarshal([]byte(dispatcher.assets[0].CertificationRequestJSON), &request); err != nil {
		t.Fatalf("decode certification request: %v", err)
	}
	if request.Source.AssetID != "drive-123" || request.Source.DriveFileID != "drive-123" || request.Source.SHA256 != strings.Repeat("a", 64) || request.Source.SizeBytes != 1024 {
		t.Fatalf("certification source identity = %+v", request.Source)
	}
}

func TestAssetPrewarmSkipsExistingCertificate(t *testing.T) {
	gin.SetMode(gin.TestMode)
	dispatcher := &recordingAssetPrewarmDispatcher{}
	certifier := &recordingAssetPrewarmCertifier{alreadyCertified: true}
	router := gin.New()
	h := (&Handlers{assetPrewarmer: dispatcher}).WithAssetPrewarmCertifier(certifier)
	router.POST("/api/v1/assets/prewarm", h.AssetPrewarm())
	body := `{"request_id":"prewarm-cert-cached","worker_id":"worker-a","assets":[{"sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","drive_file_id":"drive-123","size_bytes":1024,"kind":"video","certify_video":true}]}`
	req := httptest.NewRequest("POST", "/api/v1/assets/prewarm", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, req)
	if response.Code != 202 || len(dispatcher.assets) != 1 || dispatcher.assets[0].CertificationRequestJSON != "" {
		t.Fatalf("status=%d dispatched=%+v body=%s", response.Code, dispatcher.assets, response.Body.String())
	}
	var receipt struct {
		CertificationsQueued int `json:"certifications_queued"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &receipt); err != nil || receipt.CertificationsQueued != 0 {
		t.Fatalf("receipt=%+v err=%v", receipt, err)
	}
}

func TestAssetPrewarmRejectsConflictingDuplicateSHA(t *testing.T) {
	gin.SetMode(gin.TestMode)
	dispatcher := &recordingAssetPrewarmDispatcher{}
	router := gin.New()
	router.POST("/api/v1/assets/prewarm", (&Handlers{assetPrewarmer: dispatcher}).AssetPrewarm())
	hash := strings.Repeat("a", 64)
	body := `{"request_id":"prewarm-conflict","worker_id":"worker-a","assets":[{"sha256":"` + hash + `","drive_file_id":"drive-123","size_bytes":1024,"kind":"video"},{"sha256":"` + hash + `","drive_file_id":"drive-123","size_bytes":2048,"kind":"video"}]}`
	req := httptest.NewRequest("POST", "/api/v1/assets/prewarm", strings.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	response := httptest.NewRecorder()
	router.ServeHTTP(response, req)
	if response.Code != 400 || dispatcher.request != "" {
		t.Fatalf("status=%d dispatched=%+v body=%s", response.Code, dispatcher, response.Body.String())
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
