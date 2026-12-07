package assets

import (
	"context"
	"io"
	"strings"
	"testing"
)

// TestStockPoolDriveFileIDUnwrapsPlanIdentity pins ticket 03: stockpool:<id>
// is a plan identity, never a Drive file ID. The bridge must resolve <id>
// itself or Drive returns 404 for id=stockpool%3A<id>.
func TestStockPoolDriveFileIDUnwrapsPlanIdentity(t *testing.T) {
	cases := map[string]string{
		"stockpool:drive-file-123": "drive-file-123",
		"  stockpool:drive-456  ":  "drive-456",
		"drive-file-789":           "drive-file-789",
		"":                         "",
		"stockpool:":               "",
	}
	for input, want := range cases {
		if got := stockPoolDriveFileID(input); got != want {
			t.Fatalf("stockPoolDriveFileID(%q) = %q, want %q", input, got, want)
		}
	}
}

func TestDeferredDriveReferenceUnwrapsStockPool(t *testing.T) {
	reference, err := DeferredDriveReference("stockpool:drive-file-123456")
	if err != nil {
		t.Fatalf("DeferredDriveReference: %v", err)
	}
	if strings.Contains(reference, "stockpool") {
		t.Fatalf("reference = %q, still carries the plan prefix", reference)
	}
	if !strings.Contains(reference, "id=drive-file-123456") {
		t.Fatalf("reference = %q, want the bare Drive file ID", reference)
	}
}

func TestAssetServiceResolveDeferredDriveSourceUnwrapsStockPool(t *testing.T) {
	service := &AssetService{registry: NewResolverRegistry(staticResolver{})}
	source, err := service.ResolveDeferredDriveSource(context.Background(), "stockpool:drive-file-123456")
	if err != nil {
		t.Fatalf("ResolveDeferredDriveSource: %v", err)
	}
	defer source.Reader.Close()
	body, err := io.ReadAll(source.Reader)
	if err != nil || string(body) != "drive-bytes" {
		t.Fatalf("resolved body = %q, err=%v", body, err)
	}
}
