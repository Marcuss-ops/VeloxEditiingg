package fleet

import (
	"context"
	"encoding/json"
	"strconv"
	"strings"
	"testing"

	"velox-server/internal/store"
)

type workerConfigSSHStub struct{ command string }

func (s *workerConfigSSHStub) Run(_ context.Context, _ string, command string) (string, error) {
	s.command = command
	return "ok", nil
}

func TestWorkerConfigExecutorUsesOnlyAllowlistedHelperArguments(t *testing.T) {
	profile := 1
	payload, err := json.Marshal(WorkerConfigPayload{AudioMixStrategy: "optimized", AudioMixProfile: &profile})
	if err != nil {
		t.Fatal(err)
	}
	ssh := &workerConfigSSHStub{}
	exec := NewWorkerConfigExecutor(ssh)
	if err := exec.Execute(context.Background(), &store.Operation{WorkerID: "worker-1", Payload: payload}); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if !strings.Contains(ssh.command, "sudo -n /usr/local/sbin/velox-worker-set-config") ||
		!strings.Contains(ssh.command, "--audio-mix-strategy optimized") ||
		!strings.Contains(ssh.command, "--audio-mix-profile 1") {
		t.Fatalf("unexpected helper command: %q", ssh.command)
	}
}

// TestWorkerConfigExecutorFMP4StreamProfileArgument pins the canonical
// rollout knob for the fMP4 admission gate: it must reach the root-owned
// helper as a boolean toggle and nothing else.
func TestWorkerConfigExecutorFMP4StreamProfileArgument(t *testing.T) {
	for _, want := range []int{0, 1} {
		toggle := want
		payload, err := json.Marshal(WorkerConfigPayload{FMP4StreamProfile: &toggle})
		if err != nil {
			t.Fatal(err)
		}
		ssh := &workerConfigSSHStub{}
		if err := NewWorkerConfigExecutor(ssh).Execute(context.Background(), &store.Operation{WorkerID: "worker-1", Payload: payload}); err != nil {
			t.Fatalf("Execute(fmp4=%d): %v", want, err)
		}
		if !strings.Contains(ssh.command, "sudo -n /usr/local/sbin/velox-worker-set-config --fmp4-stream-profile "+strconv.Itoa(want)) {
			t.Fatalf("fmp4=%d helper command = %q", want, ssh.command)
		}
	}
}

func TestWorkerConfigExecutorDownloadConcurrencyArguments(t *testing.T) {
	assetConcurrency := 30
	prefetchConcurrency := 29
	payload, err := json.Marshal(WorkerConfigPayload{
		AssetDownloadConcurrency: &assetConcurrency,
		PrefetchMaxConcurrent:    &prefetchConcurrency,
	})
	if err != nil {
		t.Fatal(err)
	}
	ssh := &workerConfigSSHStub{}
	if err := NewWorkerConfigExecutor(ssh).Execute(context.Background(), &store.Operation{WorkerID: "worker-51", Payload: payload}); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if !strings.Contains(ssh.command, "--asset-download-concurrency 30") || !strings.Contains(ssh.command, "--prefetch-max-concurrent 29") {
		t.Fatalf("helper command = %q", ssh.command)
	}
}

func TestWorkerConfigExecutorCacheIdleTTLArgument(t *testing.T) {
	seconds := 86400
	payload, err := json.Marshal(WorkerConfigPayload{CacheIdleTTLSeconds: &seconds})
	if err != nil {
		t.Fatal(err)
	}
	ssh := &workerConfigSSHStub{}
	if err := NewWorkerConfigExecutor(ssh).Execute(context.Background(), &store.Operation{WorkerID: "worker-51", Payload: payload}); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if !strings.Contains(ssh.command, "--cache-idle-ttl-seconds 86400") {
		t.Fatalf("helper command = %q", ssh.command)
	}
}

func TestWorkerConfigExecutorReceiptTrustArguments(t *testing.T) {
	publicKey := "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
	payload, err := json.Marshal(WorkerConfigPayload{MasterPlanReceiptPublicKey: publicKey, MasterPlanReceiptKeyID: "master-video-2026-12"})
	if err != nil {
		t.Fatal(err)
	}
	ssh := &workerConfigSSHStub{}
	if err := NewWorkerConfigExecutor(ssh).Execute(context.Background(), &store.Operation{WorkerID: "worker-57", Payload: payload}); err != nil {
		t.Fatalf("Execute: %v", err)
	}
	if !strings.Contains(ssh.command, "--master-plan-receipt-public-key "+publicKey) || !strings.Contains(ssh.command, "--master-plan-receipt-key-id master-video-2026-12") {
		t.Fatalf("helper command = %q", ssh.command)
	}
}

func TestWorkerConfigExecutorRejectsUnsafeReceiptTrust(t *testing.T) {
	payload, err := json.Marshal(WorkerConfigPayload{MasterPlanReceiptPublicKey: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=", MasterPlanReceiptKeyID: "$(id)"})
	if err != nil {
		t.Fatal(err)
	}
	ssh := &workerConfigSSHStub{}
	if err := NewWorkerConfigExecutor(ssh).Execute(context.Background(), &store.Operation{WorkerID: "worker-57", Payload: payload}); err == nil {
		t.Fatal("Execute accepted an unsafe receipt key id")
	}
	if ssh.command != "" {
		t.Fatalf("SSH invoked for rejected key config: %q", ssh.command)
	}
}

func TestWorkerConfigExecutorRejectsUnsafeDownloadConcurrency(t *testing.T) {
	tooLarge := 129
	payload, err := json.Marshal(WorkerConfigPayload{AssetDownloadConcurrency: &tooLarge})
	if err != nil {
		t.Fatal(err)
	}
	ssh := &workerConfigSSHStub{}
	if err := NewWorkerConfigExecutor(ssh).Execute(context.Background(), &store.Operation{WorkerID: "worker-51", Payload: payload}); err == nil {
		t.Fatal("Execute accepted asset_download_concurrency=129")
	}
	if ssh.command != "" {
		t.Fatalf("SSH invoked for rejected payload: %q", ssh.command)
	}
}

func TestWorkerConfigExecutorRejectsUnsafeCacheIdleTTL(t *testing.T) {
	for _, seconds := range []int{59, 604801} {
		payload, err := json.Marshal(WorkerConfigPayload{CacheIdleTTLSeconds: &seconds})
		if err != nil {
			t.Fatal(err)
		}
		ssh := &workerConfigSSHStub{}
		if err := NewWorkerConfigExecutor(ssh).Execute(context.Background(), &store.Operation{WorkerID: "worker-51", Payload: payload}); err == nil {
			t.Fatalf("Execute accepted cache_idle_ttl_seconds=%d", seconds)
		}
		if ssh.command != "" {
			t.Fatalf("SSH invoked for rejected TTL: %q", ssh.command)
		}
	}
}

// TestWorkerConfigExecutorRejectsNonBooleanFMP4Toggle keeps the knob from
// becoming an arbitrary environment write (the helper only accepts 0|1).
func TestWorkerConfigExecutorRejectsNonBooleanFMP4Toggle(t *testing.T) {
	bad := 2
	payload, err := json.Marshal(WorkerConfigPayload{FMP4StreamProfile: &bad})
	if err != nil {
		t.Fatal(err)
	}
	ssh := &workerConfigSSHStub{}
	if err := NewWorkerConfigExecutor(ssh).Execute(context.Background(), &store.Operation{WorkerID: "worker-1", Payload: payload}); err == nil {
		t.Fatal("Execute accepted fmp4_stream_profile=2")
	}
	if ssh.command != "" {
		t.Fatalf("SSH invoked for rejected payload: %q", ssh.command)
	}
}

func TestWorkerConfigExecutorRejectsUnsupportedValueBeforeSSH(t *testing.T) {
	payload, err := json.Marshal(WorkerConfigPayload{AudioMixStrategy: "$(touch /tmp/should-not-run)"})
	if err != nil {
		t.Fatal(err)
	}
	ssh := &workerConfigSSHStub{}
	if err := NewWorkerConfigExecutor(ssh).Execute(context.Background(), &store.Operation{WorkerID: "worker-1", Payload: payload}); err == nil {
		t.Fatal("Execute accepted unsupported strategy")
	}
	if ssh.command != "" {
		t.Fatalf("SSH invoked for rejected payload: %q", ssh.command)
	}
}
