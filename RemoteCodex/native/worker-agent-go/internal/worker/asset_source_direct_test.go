package worker

import (
	"net"
	"net/url"
	"testing"

	"velox-worker-agent/pkg/config"
)

func TestAssetTransferRequestForMasterCarriesExpectedSHA256(t *testing.T) {
	transferer := &masterAssetTransferer{w: &Worker{config: &config.WorkerConfig{MasterURL: "http://127.0.0.1:8080"}}}
	want := "ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789ABCDEF0123456789"
	urlText, _, client, err := transferer.assetTransferRequestForSource("drive-1", "", want)
	if err != nil {
		t.Fatal(err)
	}
	parsed, err := url.Parse(urlText)
	if err != nil {
		t.Fatal(err)
	}
	if got := parsed.Query().Get("expected_sha256"); got != "abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789" {
		t.Fatalf("expected_sha256 = %q, want normalized digest", got)
	}
	if client == nil || client.Transport != masterAssetTransport {
		t.Fatal("configured Master URL did not use the trusted Master transport")
	}
}

func TestAssetTransferRequestForSourceUsesDirectDriveWithoutMasterToken(t *testing.T) {
	url, token, client, err := (&masterAssetTransferer{}).assetTransferRequestForSource("drive-1", "https://drive.google.com/uc?export=download&id=drive-1", "")
	if err != nil {
		t.Fatal(err)
	}
	if url == "" || token == nil || token() != "" || client == nil {
		t.Fatalf("direct source wiring = url=%q token_present=%t client=%v", url, token != nil, client)
	}
	if client.Transport != assetTransport {
		t.Fatal("producer source URI bypassed the public-IP-pinned transport")
	}
}

func TestAssetTransferRequestForSourceRejectsNonDriveLocator(t *testing.T) {
	_, _, _, err := (&masterAssetTransferer{}).assetTransferRequestForSource("drive-1", "https://example.invalid/asset", "")
	if err == nil {
		t.Fatal("non-Drive source was accepted")
	}
}

func TestAssetTransferRequestForSourceRejectsURLCredentials(t *testing.T) {
	_, _, _, err := (&masterAssetTransferer{}).assetTransferRequestForSource("drive-1", "https://user:secret@drive.google.com/uc?id=drive-1", "")
	if err == nil {
		t.Fatal("URL credentials were accepted")
	}
}

func TestValidateAssetSourceIPsRejectsEveryNonPublicAnswer(t *testing.T) {
	for _, text := range []string{"127.0.0.1", "10.1.2.3", "100.64.0.1", "198.18.0.1", "169.254.169.254", "::ffff:192.168.1.1"} {
		if err := validateAssetSourceIPs([]net.IP{net.ParseIP(text)}); err == nil {
			t.Errorf("address %q was accepted", text)
		}
	}
	if err := validateAssetSourceIPs([]net.IP{net.ParseIP("77.93.152.122")}); err != nil {
		t.Fatalf("public source address rejected: %v", err)
	}
	if err := validateAssetSourceIPs(nil); err == nil {
		t.Fatal("empty DNS answer was accepted")
	}
}

func TestAllowedDirectDriveHostIncludesPublicDownloadRedirect(t *testing.T) {
	for _, host := range []string{
		"drive.google.com",
		"www.googleapis.com",
		"drive.usercontent.google.com",
	} {
		if !isAllowedDirectSourceHost(host) {
			t.Fatalf("host %q was rejected", host)
		}
	}
	for _, host := range []string{"evil.example", "usercontent.google.com", "drive.usercontent.google.com.evil.example"} {
		if isAllowedDirectSourceHost(host) {
			t.Fatalf("host %q was accepted", host)
		}
	}
}

func TestParseDriveConfirmationForm(t *testing.T) {
	page := []byte(`<!doctype html><html><body>
<form action="https://drive.usercontent.google.com/download" method="get">
  <input type="hidden" name="id" value="drive-file-1">
  <input type="hidden" name="export" value="download">
  <input type="hidden" name="confirm" value="t">
  <input type="hidden" name="uuid" value="uuid-1">
</form></body></html>`)
	action, method, values, ok := parseDriveConfirmationForm(page)
	if !ok {
		t.Fatal("confirmation form was not parsed")
	}
	if action != "https://drive.usercontent.google.com/download" || method != "GET" {
		t.Fatalf("form = action %q method %q", action, method)
	}
	for key, want := range map[string]string{
		"id": "drive-file-1", "export": "download", "confirm": "t", "uuid": "uuid-1",
	} {
		if got := values.Get(key); got != want {
			t.Fatalf("form value %s = %q, want %q", key, got, want)
		}
	}
}
