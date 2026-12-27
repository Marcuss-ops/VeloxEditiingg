package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	"velox-server/internal/config"
	"velox-server/internal/store"
	"velox-shared/contract"
	"velox-shared/controltransport"
)

type recordingAssetPrewarmDispatcher struct {
	workerID string
	request  string
	assets   []controltransport.AssetPrewarmAsset
	err      error
}

func TestRegisterAssetPrewarmRouteRequiresConfig(t *testing.T) {
	gin.SetMode(gin.TestMode)
	defer func() {
		if recover() == nil {
			t.Fatal("registration without source policy config must panic")
		}
	}()
	RegisterAssetPrewarmRoute(gin.New(), nil, &recordingAssetPrewarmDispatcher{}, func(c *gin.Context) { c.Next() }, nil, nil)
}

func TestAssetPrewarmRouteValidatesSourceURIAndPersistsReceipt(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cases := []struct {
		name       string
		driveID    string
		sourceURI  string
		wantStatus int
	}{
		{name: "authorized HTTPS source", sourceURI: "https://77.93.152.122/asset?sig=private", wantStatus: http.StatusAccepted},
		{name: "unauthorized origin", sourceURI: "https://unlisted.example/asset", wantStatus: http.StatusBadRequest},
		{name: "unauthorized port", sourceURI: "https://77.93.152.122:8443/asset", wantStatus: http.StatusBadRequest},
		{name: "URL credentials", sourceURI: "https://user:secret@77.93.152.122/asset", wantStatus: http.StatusBadRequest},
		{name: "canonical velox asset", sourceURI: "velox-asset://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", wantStatus: http.StatusAccepted},
		{name: "DriveFileID compatibility", driveID: "drive-file-123", wantStatus: http.StatusAccepted},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			db, err := store.NewSQLiteStore(t.TempDir() + "/prewarm.db")
			if err != nil {
				t.Fatal(err)
			}
			defer db.Close()
			dispatcher := &recordingAssetPrewarmDispatcher{}
			cfg := &config.Config{AllowedExternalDomains: []string{"77.93.152.122"}}
			auth := func(c *gin.Context) {
				c.Set(m2mCtxKeyClientID, "client-1")
				c.Next()
			}
			router := gin.New()
			RegisterAssetPrewarmRoute(router, cfg, dispatcher, auth, nil, db)
			requestID := "route-prewarm-" + strings.ReplaceAll(tc.name, " ", "-")
			asset := `"sha256":"` + strings.Repeat("a", 64) + `","size_bytes":1024,"kind":"video"`
			if tc.driveID != "" {
				asset += `,"drive_file_id":"` + tc.driveID + `"`
			}
			if tc.sourceURI != "" {
				asset += `,"source_uri":"` + tc.sourceURI + `"`
			}
			body := `{"request_id":"` + requestID + `","worker_id":"worker-a","assets":[{` + asset + `}]}`
			post := httptest.NewRecorder()
			req := httptest.NewRequest(http.MethodPost, "/api/v1/assets/prewarm", strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			router.ServeHTTP(post, req)
			if post.Code != tc.wantStatus {
				t.Fatalf("POST status=%d want=%d body=%s", post.Code, tc.wantStatus, post.Body.String())
			}
			if tc.wantStatus != http.StatusAccepted {
				if dispatcher.request != "" {
					t.Fatalf("invalid source dispatched request=%q", dispatcher.request)
				}
				if strings.Contains(post.Body.String(), "sig=private") || strings.Contains(post.Body.String(), "user:secret") {
					t.Fatalf("response leaked complete source URL: %s", post.Body.String())
				}
				return
			}
			if dispatcher.request != requestID || len(dispatcher.assets) != 1 {
				t.Fatalf("dispatch request=%q assets=%+v", dispatcher.request, dispatcher.assets)
			}
			read := httptest.NewRecorder()
			router.ServeHTTP(read, httptest.NewRequest(http.MethodGet, "/api/v1/assets/prewarm/"+requestID, nil))
			if read.Code != http.StatusOK || !strings.Contains(read.Body.String(), `"state":"QUEUED"`) || strings.Contains(read.Body.String(), "source_uri") {
				t.Fatalf("request receipt not recoverable or leaked source URI: status=%d body=%s", read.Code, read.Body.String())
			}
		})
	}
}

func TestAssetPrewarmPersistsRequestAndScopesReadbackToOwner(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db, err := store.NewSQLiteStore(t.TempDir() + "/prewarm.db")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	dispatcher := &recordingAssetPrewarmDispatcher{}
	clientID := "client-1"
	auth := func(c *gin.Context) {
		c.Set(m2mCtxKeyClientID, clientID)
		c.Next()
	}
	router := gin.New()
	RegisterAssetPrewarmRoute(router, &config.Config{}, dispatcher, auth, nil, db)
	options := httptest.NewRecorder()
	router.ServeHTTP(options, httptest.NewRequest(http.MethodOptions, "/api/v1/assets/prewarm", nil))
	if options.Code != http.StatusNoContent || options.Header().Get("Allow") != "POST, OPTIONS" {
		t.Fatalf("OPTIONS status=%d Allow=%q body=%s", options.Code, options.Header().Get("Allow"), options.Body.String())
	}
	body := `{"request_id":"warm-persist-1","worker_id":"worker-1","assets":[{"sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","drive_file_id":"drive-1","size_bytes":12,"kind":"image"}]}`
	post := httptest.NewRecorder()
	request := httptest.NewRequest(http.MethodPost, "/api/v1/assets/prewarm", strings.NewReader(body))
	request.Header.Set("Content-Type", "application/json")
	router.ServeHTTP(post, request)
	if post.Code != http.StatusAccepted {
		t.Fatalf("POST status=%d body=%s", post.Code, post.Body.String())
	}
	read := httptest.NewRecorder()
	router.ServeHTTP(read, httptest.NewRequest(http.MethodGet, "/api/v1/assets/prewarm/warm-persist-1", nil))
	if read.Code != http.StatusOK || !strings.Contains(read.Body.String(), `"state":"QUEUED"`) || strings.Contains(read.Body.String(), "source_uri") {
		t.Fatalf("readback status=%d body=%s", read.Code, read.Body.String())
	}
	clientID = "client-2"
	foreign := httptest.NewRecorder()
	router.ServeHTTP(foreign, httptest.NewRequest(http.MethodGet, "/api/v1/assets/prewarm/warm-persist-1", nil))
	if foreign.Code != http.StatusNotFound {
		t.Fatalf("foreign readback status=%d body=%s", foreign.Code, foreign.Body.String())
	}
}

func TestValidateAssetPrewarmSourceURIAcceptsCanonicalVeloxAsset(t *testing.T) {
	if err := validateAssetPrewarmSourceURI("velox-asset://aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", &config.Config{}); err != nil {
		t.Fatalf("canonical velox-asset locator must be accepted: %v", err)
	}
}

func TestAssetPrewarmRejectsUnsafeSourceURIsBeforeDispatch(t *testing.T) {
	gin.SetMode(gin.TestMode)
	cases := []struct {
		name string
		uri  string
	}{
		{name: "loopback", uri: "https://127.0.0.1/asset"},
		{name: "metadata", uri: "https://169.254.169.254/latest/meta-data/"},
		{name: "credentials", uri: "https://user:secret@93.184.216.34/asset"},
		{name: "alternate_port", uri: "https://93.184.216.34:8443/asset"},
		{name: "plain_http", uri: "http://93.184.216.34/asset"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			dispatcher := &recordingAssetPrewarmDispatcher{}
			router := gin.New()
			h := &Handlers{assetPrewarmer: dispatcher, cfg: &config.Config{}}
			router.POST("/api/v1/assets/prewarm", h.AssetPrewarm())
			body := `{"request_id":"prewarm-unsafe","worker_id":"worker-a","assets":[{"sha256":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","source_uri":"` + tc.uri + `","size_bytes":1024,"kind":"video"}]}`
			req := httptest.NewRequest("POST", "/api/v1/assets/prewarm", strings.NewReader(body))
			req.Header.Set("Content-Type", "application/json")
			response := httptest.NewRecorder()
			router.ServeHTTP(response, req)
			if response.Code != http.StatusBadRequest || dispatcher.request != "" {
				t.Fatalf("unsafe source dispatched or accepted: status=%d body=%s request=%q", response.Code, response.Body.String(), dispatcher.request)
			}
		})
	}
	if err := validateAssetPrewarmSourceURI("https://93.184.216.34/asset", &config.Config{}); err != nil {
		t.Fatalf("public HTTPS source rejected: %v", err)
	}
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

func TestValidateAssetPrewarmSourceURIExplainsAllowlistMiss(t *testing.T) {
	cfg := &config.Config{}
	cfg.AllowedExternalDomains = []string{"cdn.example.com"}
	err := validateAssetPrewarmSourceURI("https://77.93.152.122/asset?sig=redacted", cfg)
	if err == nil {
		t.Fatal("IP literal outside the allowlist must be rejected")
	}
	var ssrfErr *SSRFValidationError
	if !errors.As(err, &ssrfErr) || ssrfErr.Reason != "allowlist_miss" {
		t.Fatalf("error = %v, want SSRF allowlist_miss", err)
	}
	cfg.AllowedExternalDomains = []string{"77.93.152.122"}
	if err := validateAssetPrewarmSourceURI("https://77.93.152.122/asset?sig=redacted", cfg); err != nil {
		t.Fatalf("allow-listed objectstore host rejected: %v", err)
	}
}
