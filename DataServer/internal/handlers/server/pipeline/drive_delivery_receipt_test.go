package pipeline

import (
	"context"
	"path/filepath"
	"testing"

	"velox-server/internal/deliverycontract"
	"velox-server/internal/deliverystore"
	"velox-server/internal/forwardingcontract"
	"velox-server/internal/store"
)

func TestDriveDeliveryReceiptExposesOnlyCompletedDelivery(t *testing.T) {
	for _, tc := range []struct {
		name            string
		status          string
		remoteURL       string
		wantURL         bool
		wantArtifactURL string
		wantWebURL      string
		wantStatus      string
	}{
		{name: "pending", status: "PENDING", wantStatus: "PENDING"},
		{name: "succeeded", status: "SUCCEEDED", remoteURL: "https://drive.google.com/file/d/drive-file-1/view", wantURL: true, wantArtifactURL: "velox-drive://drive-file-1", wantWebURL: "https://drive.google.com/file/d/drive-file-1/view", wantStatus: "SUCCEEDED"},
		{name: "succeeded without HTTPS web link", status: "SUCCEEDED", remoteURL: "velox-drive://drive-file-1", wantURL: true, wantArtifactURL: "velox-drive://drive-file-1", wantStatus: "SUCCEEDED"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db, err := store.NewSQLiteStore(filepath.Join(t.TempDir(), "velox.db"))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = db.Close() })
			ctx := context.Background()
			const jobID, clientID, artifactID = "job-drive-receipt", "client-drive-receipt", "artifact-drive-receipt"
			if _, err := db.Forwarding().InsertCreatorForwarding(ctx, &forwardingcontract.CreatorForwarding{
				ForwardingID: "cf-drive-receipt", ExternalClientID: clientID,
				SourceProvider: ExternalAPISourceProvider, SourceJobID: "source-drive-receipt",
				TargetExecutorID: JobSubmitTargetExecutorID, TargetJobID: jobID,
				Status: string(forwardingcontract.CFStatusForwarded),
			}); err != nil {
				t.Fatal(err)
			}
			if err := db.InsertArtifact(&store.Artifact{
				ID: artifactID, JobID: jobID, Type: "final_video", StorageProvider: "local",
				StorageKey: "artifact.mp4", SHA256: "abc123", SizeBytes: 123, Status: "READY",
			}); err != nil {
				t.Fatal(err)
			}
			if _, err := db.DB().ExecContext(ctx,
				`INSERT INTO delivery_destinations (destination_id, provider, name, enabled, configuration_json, created_at, updated_at) VALUES ('drive-dest', 'google_drive', 'Drive', 1, '{}', datetime('now'), datetime('now'))`); err != nil {
				t.Fatal(err)
			}
			if err := db.Delivery().InsertJobDelivery(&deliverystore.JobDelivery{
				DeliveryID: "delivery-drive-receipt", ArtifactID: artifactID, DestinationID: "drive-dest",
				IdempotencyKey: "idempotency-drive-receipt",
				Status:         deliverycontract.DeliveryStatus(tc.status), RemoteID: "drive-file-1", RemoteURL: tc.remoteURL,
			}); err != nil {
				t.Fatal(err)
			}
			rows, err := db.ListJobDeliveriesByJobForClient(ctx, jobID, clientID)
			if err != nil || len(rows) != 1 {
				var artifactCount, deliveryCount int
				_ = db.DB().QueryRowContext(ctx, `SELECT count(*) FROM artifacts WHERE id=? AND job_id=?`, artifactID, jobID).Scan(&artifactCount)
				_ = db.DB().QueryRowContext(ctx, `SELECT count(*) FROM job_deliveries WHERE artifact_id=?`, artifactID).Scan(&deliveryCount)
				t.Fatalf("seeded deliveries=%v err=%v artifacts=%d deliveries=%d", rows, err, artifactCount, deliveryCount)
			}

			got := driveDeliveryReceipt(ctx, db, jobID, clientID, artifactID, "abc123", 123)
			if got == nil || got["delivery_status"] != tc.wantStatus {
				t.Fatalf("receipt=%v, want status %q", got, tc.wantStatus)
			}
			_, hasURL := got["artifact_url"]
			if hasURL != tc.wantURL {
				t.Fatalf("receipt URL present=%t, want %t: %v", hasURL, tc.wantURL, got)
			}
			if tc.wantURL && got["artifact_url"] != tc.wantArtifactURL {
				t.Fatalf("receipt does not match the Producer final-artifact contract: %v", got)
			}
			if tc.wantWebURL != "" && got["drive_web_url"] != tc.wantWebURL {
				t.Fatalf("drive_web_url=%v, want %q", got["drive_web_url"], tc.wantWebURL)
			}
			if tc.wantWebURL == "" {
				if _, present := got["drive_web_url"]; present {
					t.Fatalf("drive_web_url=%v, want omitted", got["drive_web_url"])
				}
			}
			if tc.wantURL && (got["drive_file_id"] != "drive-file-1" || got["sha256"] != "abc123" || got["artifact_size_bytes"] != int64(123)) {
				t.Fatalf("completed receipt missing verified artifact identity: %v", got)
			}
		})
	}
}
