package pipeline

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"

	voiceoverassets "velox-server/internal/assets"
	"velox-server/internal/store"
)

func TestAssetCASUploadAndMissingAreContentAddressedAndIdempotent(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := openHandlerTestDB(t)
	root := t.TempDir()
	assetStore := voiceoverassets.NewStore(root, 1<<20, []string{root})
	blobStore, err := store.NewFilesystemBlobStore(filepath.Join(root, "cas-staging"), filepath.Join(root, "cas"))
	if err != nil {
		t.Fatal(err)
	}
	service := voiceoverassets.NewAssetService(
		store.NewSQLiteAssetRepository(db), blobStore,
		voiceoverassets.NewResolverRegistry(voiceoverassets.NewTypedResolversFromStore(assetStore, nil, nil)...), nil,
	)
	h := &Handlers{store: db, assetService: service}
	router := gin.New()
	router.Use(func(c *gin.Context) { c.Set(m2mCtxKeyClientID, "producer-77"); c.Next() })
	router.PUT("/api/v1/cas/blobs/:sha256", h.AssetCASUpload())
	router.POST("/api/v1/cas/missing", h.AssetCASMissing())

	var imageBytes bytes.Buffer
	fixture := image.NewRGBA(image.Rect(0, 0, 2, 2))
	fixture.Set(0, 0, color.RGBA{R: 0xff, A: 0xff})
	if err := png.Encode(&imageBytes, fixture); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(imageBytes.Bytes())
	hash := hex.EncodeToString(digest[:])

	upload := func() *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPut, "/api/v1/cas/blobs/"+hash+"?kind=image", bytes.NewReader(imageBytes.Bytes()))
		req.Header.Set("Content-Type", "image/png")
		res := httptest.NewRecorder()
		router.ServeHTTP(res, req)
		return res
	}
	first := upload()
	if first.Code != http.StatusCreated {
		t.Fatalf("first upload status=%d body=%s", first.Code, first.Body.String())
	}
	second := upload()
	if second.Code != http.StatusOK || !strings.Contains(second.Body.String(), `"idempotent":true`) {
		t.Fatalf("repeat upload status=%d body=%s", second.Code, second.Body.String())
	}

	missingHash := strings.Repeat("b", 64)
	body, err := json.Marshal(assetCASMissingRequest{Assets: []assetCASIdentity{
		{SHA256: hash, SizeBytes: int64(imageBytes.Len())},
		{SHA256: missingHash, SizeBytes: 1234},
	}})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/api/v1/cas/missing", bytes.NewReader(body))
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("missing status=%d body=%s", response.Code, response.Body.String())
	}
	var report struct {
		Missing []assetCASIdentity `json:"missing"`
		Checked int                `json:"checked"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &report); err != nil {
		t.Fatal(err)
	}
	if report.Checked != 2 || len(report.Missing) != 1 || report.Missing[0].SHA256 != missingHash {
		t.Fatalf("missing report=%+v", report)
	}
	registered, err := store.NewSQLiteAssetRepository(db).GetBySHA256(context.Background(), hash)
	if err != nil || registered == nil || registered.Status != "READY" || registered.SizeBytes != int64(imageBytes.Len()) {
		t.Fatalf("registered asset=%+v err=%v", registered, err)
	}
}

func TestAssetCASRejectsMismatchedHashAndQuarantinedIdentity(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := openHandlerTestDB(t)
	root := t.TempDir()
	assetStore := voiceoverassets.NewStore(root, 1<<20, []string{root})
	blobStore, err := store.NewFilesystemBlobStore(filepath.Join(root, "stage"), filepath.Join(root, "assets"))
	if err != nil {
		t.Fatal(err)
	}
	service := voiceoverassets.NewAssetService(store.NewSQLiteAssetRepository(db), blobStore,
		voiceoverassets.NewResolverRegistry(voiceoverassets.NewTypedResolversFromStore(assetStore, nil, nil)...), nil)
	repo := store.NewSQLiteAssetRepository(db)
	quarantinedHash := strings.Repeat("c", 64)
	if err := repo.Insert(context.Background(), store.AssetRecord{
		AssetID: quarantinedHash, Kind: "image", Status: "QUARANTINED", SHA256: quarantinedHash,
		SizeBytes: 10, StorageProvider: "local", StorageKey: filepath.Join(root, "missing.png"),
	}); err != nil {
		t.Fatal(err)
	}
	h := &Handlers{store: db, assetService: service}
	router := gin.New()
	router.Use(func(c *gin.Context) { c.Set(m2mCtxKeyClientID, "producer-77"); c.Next() })
	router.PUT("/api/v1/cas/blobs/:sha256", h.AssetCASUpload())
	router.POST("/api/v1/cas/missing", h.AssetCASMissing())

	badBytes := []byte("not a png")
	badHash := strings.Repeat("a", 64)
	badUpload := httptest.NewRequest(http.MethodPut, "/api/v1/cas/blobs/"+badHash+"?kind=image", bytes.NewReader(badBytes))
	badUpload.Header.Set("Content-Type", "image/png")
	badResponse := httptest.NewRecorder()
	router.ServeHTTP(badResponse, badUpload)
	if badResponse.Code != http.StatusUnprocessableEntity {
		t.Fatalf("bad hash upload status=%d body=%s", badResponse.Code, badResponse.Body.String())
	}

	body := `{"assets":[{"sha256":"` + quarantinedHash + `","size_bytes":10}]}`
	request := httptest.NewRequest(http.MethodPost, "/api/v1/cas/missing", strings.NewReader(body))
	response := httptest.NewRecorder()
	router.ServeHTTP(response, request)
	if response.Code != http.StatusConflict || !strings.Contains(response.Body.String(), "asset_cas_reconciliation_required") {
		t.Fatalf("quarantined asset response status=%d body=%s", response.Code, response.Body.String())
	}
}

func TestAssetCASRestoresMissingBlobForExactReadyIdentity(t *testing.T) {
	gin.SetMode(gin.TestMode)
	db := openHandlerTestDB(t)
	root := t.TempDir()
	assetStore := voiceoverassets.NewStore(root, 1<<20, []string{root})
	blobStore, err := store.NewFilesystemBlobStore(filepath.Join(root, "stage"), filepath.Join(root, "assets"))
	if err != nil {
		t.Fatal(err)
	}
	repo := store.NewSQLiteAssetRepository(db)
	service := voiceoverassets.NewAssetService(repo, blobStore,
		voiceoverassets.NewResolverRegistry(voiceoverassets.NewTypedResolversFromStore(assetStore, nil, nil)...), nil)

	var imageBytes bytes.Buffer
	fixture := image.NewRGBA(image.Rect(0, 0, 2, 2))
	fixture.Set(0, 0, color.RGBA{G: 0xff, A: 0xff})
	if err := png.Encode(&imageBytes, fixture); err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(imageBytes.Bytes())
	hash := hex.EncodeToString(digest[:])
	missingStorageKey := filepath.Join(root, "assets", "missing-original.png")
	if err := repo.Insert(context.Background(), store.AssetRecord{
		AssetID: hash, Kind: "image", Status: voiceoverassets.AssetStatusReady, SHA256: hash,
		MimeType: "image/png", SizeBytes: int64(imageBytes.Len()), StorageProvider: "local",
		StorageKey: missingStorageKey,
	}); err != nil {
		t.Fatal(err)
	}

	h := &Handlers{store: db, assetService: service}
	router := gin.New()
	router.Use(func(c *gin.Context) { c.Set(m2mCtxKeyClientID, "producer-77"); c.Next() })
	router.PUT("/api/v1/cas/blobs/:sha256", h.AssetCASUpload())
	router.POST("/api/v1/cas/missing", h.AssetCASMissing())

	manifest := `{"assets":[{"sha256":"` + hash + `","size_bytes":` + strconv.Itoa(imageBytes.Len()) + `}]}`
	missingResponse := httptest.NewRecorder()
	router.ServeHTTP(missingResponse, httptest.NewRequest(http.MethodPost, "/api/v1/cas/missing", strings.NewReader(manifest)))
	if missingResponse.Code != http.StatusOK || !strings.Contains(missingResponse.Body.String(), `"missing":[{"sha256":"`+hash+`"`) {
		t.Fatalf("missing response status=%d body=%s", missingResponse.Code, missingResponse.Body.String())
	}

	upload := httptest.NewRequest(http.MethodPut, "/api/v1/cas/blobs/"+hash+"?kind=image", bytes.NewReader(imageBytes.Bytes()))
	upload.Header.Set("Content-Type", "image/png")
	restored := httptest.NewRecorder()
	router.ServeHTTP(restored, upload)
	if restored.Code != http.StatusCreated || !strings.Contains(restored.Body.String(), `"idempotent":false`) {
		t.Fatalf("restore response status=%d body=%s", restored.Code, restored.Body.String())
	}
	registered, err := repo.GetBySHA256(context.Background(), hash)
	if err != nil || registered == nil || registered.Status != voiceoverassets.AssetStatusReady || registered.StorageKey == missingStorageKey {
		t.Fatalf("restored asset=%+v err=%v", registered, err)
	}
	info, err := os.Stat(registered.StorageKey)
	if err != nil || !info.Mode().IsRegular() || info.Size() != int64(imageBytes.Len()) {
		t.Fatalf("restored blob stat=%v info=%v", err, info)
	}

	retry := httptest.NewRequest(http.MethodPut, "/api/v1/cas/blobs/"+hash+"?kind=image", bytes.NewReader(imageBytes.Bytes()))
	retry.Header.Set("Content-Type", "image/png")
	repeated := httptest.NewRecorder()
	router.ServeHTTP(repeated, retry)
	if repeated.Code != http.StatusOK || !strings.Contains(repeated.Body.String(), `"idempotent":true`) {
		t.Fatalf("repeat response status=%d body=%s", repeated.Code, repeated.Body.String())
	}
}
