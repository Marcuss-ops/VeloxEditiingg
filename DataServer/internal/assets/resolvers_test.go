package assets

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	neturl "net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	driveapi "velox-server/internal/integrations/drive"
)

type rewriteGoogleDriveTransport struct {
	target *neturl.URL
	base   http.RoundTripper
}

func (t *rewriteGoogleDriveTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	cloned := req.Clone(req.Context())
	if strings.EqualFold(cloned.URL.Host, "drive.usercontent.google.com") {
		cloned.URL.Scheme = t.target.Scheme
		cloned.URL.Host = t.target.Host
	}
	return t.base.RoundTrip(cloned)
}

// mockDriveDownloader implements DriveDownloader for tests.
type mockDriveDownloader struct {
	getFileMetadata func(ctx context.Context, fileID string) (*driveapi.File, error)
	downloadFile    func(ctx context.Context, fileID string, destPath string) error
}

func (m *mockDriveDownloader) GetFileMetadata(ctx context.Context, fileID string) (*driveapi.File, error) {
	if m.getFileMetadata != nil {
		return m.getFileMetadata(ctx, fileID)
	}
	return &driveapi.File{Name: "mock-file", MimeType: "audio/mpeg", Size: 100}, nil
}

func (m *mockDriveDownloader) DownloadFile(ctx context.Context, fileID string, destPath string) error {
	if m.downloadFile != nil {
		return m.downloadFile(ctx, fileID, destPath)
	}
	return os.WriteFile(destPath, []byte("mock-drive-bytes"), 0o600)
}

func (m *mockDriveDownloader) DownloadFileWithLimit(ctx context.Context, fileID string, destPath string, maxBytes int64) error {
	return m.DownloadFile(ctx, fileID, destPath)
}

func testResolverStore(t *testing.T) *Store {
	t.Helper()
	store := NewStore(t.TempDir(), 1024*1024, nil)
	policy := store.SecurityPolicy()
	policy.AllowPrivateNetworks = true
	store.SetSecurityPolicy(policy)
	return store
}

func TestResolverRegistry_UnboundedResolutionIsLocalAndRetainsPathChecks(t *testing.T) {
	store := testResolverStore(t)
	resolver := &localFileResolver{store: store}
	registry := NewResolverRegistry(resolver)
	path := filepath.Join(store.tmpDir, "large-direct-upload.txt")
	if err := os.MkdirAll(store.tmpDir, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, bytes.Repeat([]byte("x"), int(store.maxBytes+1)), 0o600); err != nil {
		t.Fatal(err)
	}
	source, err := registry.ResolveLocalFileWithoutSizeLimit(context.Background(), path)
	if err != nil {
		t.Fatalf("ResolveLocalFileWithoutSizeLimit: %v", err)
	}
	defer source.Reader.Close()
	data, err := io.ReadAll(source.Reader)
	if err != nil || int64(len(data)) != store.maxBytes+1 {
		t.Fatalf("unbounded source size = %d, err=%v", len(data), err)
	}
	if err := os.WriteFile(path, bytes.Repeat([]byte("x"), int(store.maxBytes+1)), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := registry.ResolveByInference(context.Background(), path); err == nil {
		t.Fatal("bounded local resolution accepted a file above policy size")
	}
	if _, err := registry.ResolveLocalFileWithoutSizeLimit(context.Background(), "https://example.test/large.mp4"); err == nil {
		t.Fatal("unbounded resolution accepted a remote URL")
	}
}

func TestPublicDriveDownloadURL_FileLink(t *testing.T) {
	got, fileID, ok := publicDriveDownloadURL("https://drive.google.com/file/d/19m3s1-_guIYqEZE2Ywy77s_mJZMR7686/view?usp=drive_link")
	if !ok {
		t.Fatal("expected public drive download URL to be derived")
	}
	if fileID != "19m3s1-_guIYqEZE2Ywy77s_mJZMR7686" {
		t.Fatalf("fileID = %q", fileID)
	}
	want := "https://drive.usercontent.google.com/download?id=19m3s1-_guIYqEZE2Ywy77s_mJZMR7686&export=download&confirm=t"
	if got != want {
		t.Fatalf("download URL = %q, want %q", got, want)
	}
}

func TestDriveResolver_Open_PublicDrive200OK(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "audio/mpeg")
		_, _ = w.Write([]byte("fake-mp3-bytes"))
	}))
	defer srv.Close()

	targetURL, _ := neturl.Parse(srv.URL)
	client := &http.Client{
		Transport: &rewriteGoogleDriveTransport{target: targetURL, base: http.DefaultTransport},
	}
	store := testResolverStore(t)
	resolver := &driveResolver{store: store, http: client}

	src, err := resolver.Open(context.Background(), "https://drive.google.com/file/d/public-file-id/view?usp=drive_link")
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer src.Reader.Close()

	body, _ := io.ReadAll(src.Reader)
	if string(body) != "fake-mp3-bytes" {
		t.Fatalf("body = %q", string(body))
	}
	if src.SourceType != "drive_public" {
		t.Fatalf("SourceType = %q, want drive_public", src.SourceType)
	}
	if src.MIMEType != "audio/mpeg" {
		t.Fatalf("MIMEType = %q, want audio/mpeg", src.MIMEType)
	}
	if src.Metadata["original_reference"] == "" {
		t.Fatal("original_reference metadata missing")
	}
}

func TestDriveResolver_Open_PublicDrive403WithoutAuth(t *testing.T) {
	t.Parallel()

	// Server returns 403 for the Drive download URL.
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte("Forbidden"))
	}))
	defer srv.Close()

	targetURL, _ := neturl.Parse(srv.URL)
	client := &http.Client{
		Transport: &rewriteGoogleDriveTransport{target: targetURL, base: http.DefaultTransport},
	}
	store := testResolverStore(t)
	resolver := &driveResolver{store: store, http: client}

	_, err := resolver.Open(context.Background(), "https://drive.google.com/file/d/public-file-id/view?usp=drive_link")
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var ae *AcquisitionError
	if !errors.As(err, &ae) {
		t.Fatalf("expected AcquisitionError, got %T", err)
	}
	if ae.SourceType != "drive_public" {
		t.Fatalf("SourceType = %q, want drive_public", ae.SourceType)
	}
	if ae.Cause == nil {
		t.Fatal("expected Cause to be non-nil (the public download error should be preserved)")
	}
}

func TestDriveResolver_Open_PublicDriveHTMLWithoutAuth(t *testing.T) {
	t.Parallel()

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/html")
		_, _ = w.Write([]byte("<html><body>Google Drive consent page</body></html>"))
	}))
	defer srv.Close()

	targetURL, _ := neturl.Parse(srv.URL)
	client := &http.Client{
		Transport: &rewriteGoogleDriveTransport{target: targetURL, base: http.DefaultTransport},
	}
	store := testResolverStore(t)
	resolver := &driveResolver{store: store, http: client}

	_, err := resolver.Open(context.Background(), "https://drive.google.com/file/d/public-file-id/view?usp=drive_link")
	if err == nil {
		t.Fatal("expected error, got nil")
	}

	var ae *AcquisitionError
	if !errors.As(err, &ae) {
		t.Fatalf("expected AcquisitionError, got %T", err)
	}
	if ae.SourceType != "drive_public" {
		t.Fatalf("SourceType = %q, want drive_public", ae.SourceType)
	}
	if ae.Cause == nil {
		t.Fatal("expected Cause to be non-nil")
	}
	if !strings.Contains(ae.Cause.Error(), "INPUT_HTML_PAYLOAD") {
		t.Fatalf("cause = %q, want canonical HTML rejection", ae.Cause.Error())
	}
}

func TestDriveResolver_Open_PublicDriveFailsWithAuthAvailable(t *testing.T) {
	t.Parallel()

	// An authenticated Drive client must be used directly; public endpoints
	// should not receive a probe before the OAuth-backed download.
	publicRequests := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		publicRequests++
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte("Forbidden"))
	}))
	defer srv.Close()

	targetURL, _ := neturl.Parse(srv.URL)
	client := &http.Client{
		Transport: &rewriteGoogleDriveTransport{target: targetURL, base: http.DefaultTransport},
	}
	store := testResolverStore(t)

	drive := &mockDriveDownloader{
		getFileMetadata: func(ctx context.Context, fileID string) (*driveapi.File, error) {
			return &driveapi.File{Name: "auth-file", MimeType: "audio/mpeg", Size: 200}, nil
		},
		downloadFile: func(ctx context.Context, fileID string, destPath string) error {
			return os.WriteFile(destPath, []byte("mock-drive-bytes"), 0o600)
		},
	}

	resolver := &driveResolver{store: store, drive: drive, http: client}

	src, err := resolver.Open(context.Background(), "https://drive.google.com/file/d/public-file-id/view?usp=drive_link")
	if err != nil {
		t.Fatalf("Open: expected fallback to authenticated Drive, got error: %v", err)
	}
	defer src.Reader.Close()

	if src.SourceType != "drive" {
		t.Fatalf("SourceType = %q, want drive (authenticated fallback)", src.SourceType)
	}
	if publicRequests != 0 {
		t.Fatalf("public Drive requests = %d, want 0 when OAuth is available", publicRequests)
	}
}

func TestDriveResolver_Open_DriveFolderWithoutAuth(t *testing.T) {
	t.Parallel()

	// A Drive folder link — publicDriveDownloadURL returns false so it should
	// NOT be treated as a public file and should go straight to the auth check.
	store := testResolverStore(t)
	resolver := &driveResolver{store: store, http: http.DefaultClient}

	_, err := resolver.Open(context.Background(), "https://drive.google.com/drive/folders/abcd1234")
	if err == nil {
		t.Fatal("expected error for folder without auth, got nil")
	}

	var ae *AcquisitionError
	if !errors.As(err, &ae) {
		t.Fatalf("expected AcquisitionError, got %T", err)
	}
	if ae.SourceType != "drive" {
		t.Fatalf("SourceType = %q, want drive (folder link, not drive_public)", ae.SourceType)
	}
	if ae.Cause != nil {
		t.Fatal("expected Cause to be nil (no public error attempted)")
	}
}
