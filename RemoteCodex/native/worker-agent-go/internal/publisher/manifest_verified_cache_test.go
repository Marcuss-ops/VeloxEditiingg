package publisher

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"
)

func TestVerifiedManifestRetriesFailedProbe(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("PATH", dir)
	probe := filepath.Join(dir, "ffprobe")
	writeProbe := func(body string) {
		t.Helper()
		if err := os.WriteFile(probe, []byte("#!/bin/sh\n"+body+"\n"), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	path := filepath.Join(dir, "clip.mp4")
	data := []byte("verified media fixture")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	digest := fmt.Sprintf("%x", sha256.Sum256(data))
	size := int64(len(data))

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := ComputeVerifiedLocalManifest(ctx, path, digest, size); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled request: %v", err)
	}

	writeProbe("exit 1")
	manifest, err := ComputeVerifiedLocalManifest(context.Background(), path, digest, size)
	if err != nil || manifest.FfprobeOK || manifest.FfprobeErr == "" {
		t.Fatalf("failed probe: manifest=%+v err=%v", manifest, err)
	}
	if _, err := os.Stat(verifiedManifestSidecarPath(path, digest)); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed probe should leave no sidecar, stat error=%v", err)
	}

	// Model a negative cache entry written by an older worker.
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := persistVerifiedManifestSidecar(path, entryFromOutputManifest(manifest, info.ModTime().UnixNano(), ProbeMetadata)); err != nil {
		t.Fatal(err)
	}
	writeProbe(`printf '%s\n' '{"streams":[{"codec_type":"video","codec_name":"h264","width":32,"height":32,"duration":"2.000000"},{"codec_type":"audio","codec_name":"aac","sample_rate":"48000","channels":2,"duration":"2.000000"}],"format":{"duration":"2.000000"}}'`)
	manifest, err = ComputeVerifiedLocalManifest(context.Background(), path, digest, size)
	if err != nil || !manifest.FfprobeValid {
		t.Fatalf("recovered probe: manifest=%+v err=%v", manifest, err)
	}

	writeProbe("exit 1")
	manifest, err = ComputeVerifiedLocalManifest(context.Background(), path, digest, size)
	if err != nil || !manifest.FfprobeValid {
		t.Fatalf("successful sidecar reuse: manifest=%+v err=%v", manifest, err)
	}
}

func verifiedProbeFixture(t *testing.T, body string) (dir, path, digest string, size int64, count func() int) {
	t.Helper()
	dir = t.TempDir()
	t.Setenv("PATH", dir)
	countFile := filepath.Join(dir, "probe-count")
	script := "#!/bin/sh\necho x >> " + countFile + "\n" + body + "\n"
	if err := os.WriteFile(filepath.Join(dir, "ffprobe"), []byte(script), 0o700); err != nil {
		t.Fatal(err)
	}
	path = filepath.Join(dir, "clip.mp4")
	data := []byte("verified media fixture")
	if err := os.WriteFile(path, data, 0o600); err != nil {
		t.Fatal(err)
	}
	digest = fmt.Sprintf("%x", sha256.Sum256(data))
	size = int64(len(data))
	count = func() int {
		raw, err := os.ReadFile(countFile)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				return 0
			}
			t.Fatal(err)
		}
		return strings.Count(string(raw), "x")
	}
	return dir, path, digest, size, count
}

const verifiedProbeMetadataJSON = `{"streams":[{"codec_type":"video","codec_name":"h264","width":32,"height":32,"duration":"2.000000","nb_frames":"48"},{"codec_type":"audio","codec_name":"aac","sample_rate":"48000","channels":2,"duration":"2.000000"}],"format":{"duration":"2.000000"}}`
const verifiedProbeExactJSON = `{"streams":[{"codec_type":"video","codec_name":"h264","width":32,"height":32,"duration":"2.000000","nb_frames":"48","nb_read_frames":"48"},{"codec_type":"audio","codec_name":"aac","sample_rate":"48000","channels":2,"duration":"2.000000"}],"format":{"duration":"2.000000"}}`

func TestVerifiedManifestMetadataHitNeverSatisfiesExactRequest(t *testing.T) {
	body := "case \"$*\" in\n  *-count_frames*) printf '%s\\n' '" + verifiedProbeExactJSON + "' ;;\n  *) printf '%s\\n' '" + verifiedProbeMetadataJSON + "' ;;\nesac"
	_, path, digest, size, count := verifiedProbeFixture(t, body)
	ctx := context.Background()

	metadata, err := ComputeVerifiedLocalManifestWithMode(ctx, path, digest, size, ProbeMetadata)
	if err != nil || !metadata.FfprobeOK {
		t.Fatalf("metadata probe: manifest=%+v err=%v", metadata, err)
	}
	if metadata.VideoFrameCount != 48 || metadata.VideoFrameCountExact {
		t.Fatalf("metadata probe frame facts = count %d exact %t, want estimated 48", metadata.VideoFrameCount, metadata.VideoFrameCountExact)
	}
	if got := count(); got != 1 {
		t.Fatalf("probe invocations after metadata request = %d, want 1", got)
	}

	// A metadata sidecar entry satisfies another metadata request.
	if _, err := ComputeVerifiedLocalManifestWithMode(ctx, path, digest, size, ProbeMetadata); err != nil {
		t.Fatal(err)
	}
	if got := count(); got != 1 {
		t.Fatalf("probe invocations after warm metadata request = %d, want 1", got)
	}

	// It must never satisfy an exact request: the exact probe runs again.
	exact, err := ComputeVerifiedLocalManifestWithMode(ctx, path, digest, size, ProbeExact)
	if err != nil || !exact.FfprobeOK {
		t.Fatalf("exact probe: manifest=%+v err=%v", exact, err)
	}
	if exact.VideoFrameCount != 48 || !exact.VideoFrameCountExact {
		t.Fatalf("exact probe frame facts = count %d exact %t, want exact 48", exact.VideoFrameCount, exact.VideoFrameCountExact)
	}
	if got := count(); got != 2 {
		t.Fatalf("probe invocations after exact request = %d, want 2", got)
	}

	// An exact sidecar entry satisfies both exact and metadata requests.
	if _, err := ComputeVerifiedLocalManifestWithMode(ctx, path, digest, size, ProbeExact); err != nil {
		t.Fatal(err)
	}
	if _, err := ComputeVerifiedLocalManifestWithMode(ctx, path, digest, size, ProbeMetadata); err != nil {
		t.Fatal(err)
	}
	if got := count(); got != 2 {
		t.Fatalf("probe invocations after warm exact requests = %d, want 2", got)
	}
}

func TestVerifiedManifestCoalescesConcurrentProbeRequests(t *testing.T) {
	body := "/bin/sleep 0.4\nprintf '%s\\n' '" + verifiedProbeMetadataJSON + "'"
	_, path, digest, size, count := verifiedProbeFixture(t, body)

	const callers = 3
	start := make(chan struct{})
	results := make([]*OutputManifest, callers)
	errs := make([]error, callers)
	var wg sync.WaitGroup
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-start
			results[i], errs[i] = ComputeVerifiedLocalManifestWithMode(context.Background(), path, digest, size, ProbeMetadata)
		}(i)
	}
	close(start)
	wg.Wait()
	for i := 0; i < callers; i++ {
		if errs[i] != nil || results[i] == nil || !results[i].FfprobeOK {
			t.Fatalf("caller %d: manifest=%+v err=%v", i, results[i], errs[i])
		}
	}
	if got := count(); got != 1 {
		t.Fatalf("probe invocations for %d concurrent callers = %d, want 1 coalesced run", callers, got)
	}
}

func TestVerifiedManifestCanceledFollowerDoesNotAbortSharedProbe(t *testing.T) {
	body := "/bin/sleep 0.4\nprintf '%s\\n' '" + verifiedProbeMetadataJSON + "'"
	_, path, digest, size, count := verifiedProbeFixture(t, body)

	leaderDone := make(chan error, 1)
	go func() {
		_, err := ComputeVerifiedLocalManifestWithMode(context.Background(), path, digest, size, ProbeMetadata)
		leaderDone <- err
	}()
	// Let the leader register its in-flight probe before the follower joins.
	time.Sleep(100 * time.Millisecond)
	followerCtx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	if _, err := ComputeVerifiedLocalManifestWithMode(followerCtx, path, digest, size, ProbeMetadata); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("canceled follower err = %v, want context deadline exceeded", err)
	}
	if err := <-leaderDone; err != nil {
		t.Fatalf("leader probe was aborted by the canceled follower: %v", err)
	}
	if got := count(); got != 1 {
		t.Fatalf("probe invocations = %d, want 1 shared run", got)
	}
}
