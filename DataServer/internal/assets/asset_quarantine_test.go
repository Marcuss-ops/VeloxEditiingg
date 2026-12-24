package assets

import (
	"context"
	"testing"
	"time"
)

type quarantineFakeRepo struct {
	AssetRepository
	active    bool
	reason    string
	failures  int
	firstAt   time.Time
	trips     int
	threshold int
	window    time.Duration
	ttl       time.Duration
}

func (r *quarantineFakeRepo) GetByID(context.Context, string) (*AssetRecord, error) { return nil, nil }

func (r *quarantineFakeRepo) ActiveAssetQuarantine(_ context.Context, _ string, now time.Time) (bool, string, error) {
	if !r.active {
		return false, "", nil
	}
	return true, r.reason, nil
}

func (r *quarantineFakeRepo) RecordAssetAdmissionFailure(_ context.Context, _, issue string, now time.Time, window time.Duration, threshold int, ttl time.Duration) (bool, error) {
	r.window, r.threshold, r.ttl = window, threshold, ttl
	if r.failures == 0 || now.Sub(r.firstAt) > window {
		r.failures = 1
		r.firstAt = now
	} else {
		r.failures++
	}
	if r.failures >= threshold {
		r.active, r.reason = true, issue
		r.trips++
		return true, nil
	}
	return false, nil
}

func (r *quarantineFakeRepo) ReleaseAssetQuarantine(context.Context, string) (bool, error) {
	was := r.active
	r.active, r.failures = false, 0
	return was, nil
}

func (r *quarantineFakeRepo) PruneExpiredAssetQuarantine(context.Context, time.Time) (int64, error) {
	return 0, nil
}

func (r *quarantineFakeRepo) CountActiveAssetQuarantine(context.Context, time.Time) (int, error) {
	if r.active {
		return 1, nil
	}
	return 0, nil
}

func quarantineReportFor(t *testing.T, svc *AssetService) *AssetAdmissionReport {
	t.Helper()
	rep, err := svc.AdmissionPreflight(context.Background(), []AssetAdmissionRequirement{{AssetID: "asset-1", Kind: "video"}})
	if err != nil {
		t.Fatalf("preflight: %v", err)
	}
	if len(rep.Items) != 1 {
		t.Fatalf("items=%d", len(rep.Items))
	}
	return rep
}

func TestAdmissionPreflightQuarantinesAfterThreeFailures(t *testing.T) {
	repo := &quarantineFakeRepo{}
	svc := &AssetService{repo: repo}
	for i := 0; i < 2; i++ {
		rep := quarantineReportFor(t, svc)
		if rep.Items[0].Issue != "asset_not_registered" {
			t.Fatalf("attempt %d issue=%q", i+1, rep.Items[0].Issue)
		}
	}
	third := quarantineReportFor(t, svc)
	if third.Items[0].Issue != "asset_quarantined" {
		t.Fatalf("third issue=%q, want asset_quarantined", third.Items[0].Issue)
	}
	if repo.trips != 1 || repo.threshold != 3 || repo.window != 15*time.Minute || repo.ttl != 15*time.Minute {
		t.Fatalf("unexpected policy: trips=%d threshold=%d window=%s ttl=%s", repo.trips, repo.threshold, repo.window, repo.ttl)
	}
}

func TestAdmissionPreflightHonoursActiveQuarantine(t *testing.T) {
	repo := &quarantineFakeRepo{active: true, reason: "asset_blob_missing"}
	svc := &AssetService{repo: repo}
	rep := quarantineReportFor(t, svc)
	if rep.Items[0].State != "REJECTED" || rep.Items[0].Issue != "asset_quarantined" {
		t.Fatalf("state=%s issue=%s", rep.Items[0].State, rep.Items[0].Issue)
	}
	if rep.Items[0].QuarantineReason != "asset_blob_missing" {
		t.Fatalf("reason=%q", rep.Items[0].QuarantineReason)
	}
	if repo.failures != 0 {
		t.Fatalf("quarantined asset must not accrue more failures: %d", repo.failures)
	}
}
