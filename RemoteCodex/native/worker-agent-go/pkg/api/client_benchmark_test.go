package api

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
)

type benchmarkRoundTripper struct{}

func (benchmarkRoundTripper) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(`{"version":7,"generated_at":"2026-12-01T10:00:00Z","lookahead_jobs":2,"protected_asset_keys":["drive:file-1","drive:file-2"]}`)),
	}, nil
}

// BenchmarkGetProtectedAssetsRequestHeaders measures the production data-plane
// polling request, including URL/request/header setup, body read, and DTO decode.
// A synthetic RoundTripper keeps network latency out of the result while still
// exercising net/http's real request construction and transport boundary.
func BenchmarkGetProtectedAssetsRequestHeaders(b *testing.B) {
	client := NewClient("https://master.example.test", WithWorkerID("worker-01"))
	client.SetAuthToken("benchmark-token")
	client.httpClient.Transport = benchmarkRoundTripper{}
	ctx := context.Background()
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := client.GetProtectedAssets(ctx); err != nil {
			b.Fatal(err)
		}
	}
}
