package publisher

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestProbeMediaDetailsClassifiesKilledProbe pins the 2026-12-08/09 incident:
// a probe killed by a signal says nothing about the artifact, so the error must
// be PROBE_KILLED and Environment() must be true.
func TestProbeMediaDetailsClassifiesKilledProbe(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "ffprobe")
	if err := os.WriteFile(script, []byte("#!/bin/sh\nkill -9 $$\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)

	_, err := ProbeMediaDetails(context.Background(), filepath.Join(dir, "artifact.mp4"))
	if err == nil {
		t.Fatal("ProbeMediaDetails = nil error, want PROBE_KILLED")
	}
	var probeErr *ProbeError
	if !errors.As(err, &probeErr) {
		t.Fatalf("error %v is not *ProbeError", err)
	}
	if probeErr.Kind != ProbeFailureKilled {
		t.Fatalf("kind = %s, want %s (%v)", probeErr.Kind, ProbeFailureKilled, err)
	}
	if !probeErr.Environment() {
		t.Fatal("a killed probe must be an environment failure")
	}
}

// TestProbeMediaDetailsClassifiesInvalidInput keeps the deterministic verdict:
// ffprobe ran and rejected the bytes, so the artifact really is the problem.
func TestProbeMediaDetailsClassifiesInvalidInput(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "ffprobe")
	body := "#!/bin/sh\necho 'Invalid data found when processing input' >&2\nexit 1\n"
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))

	_, err := ProbeMediaDetails(context.Background(), "broken.mp4")
	var probeErr *ProbeError
	if !errors.As(err, &probeErr) {
		t.Fatalf("error %v is not *ProbeError", err)
	}
	if probeErr.Kind != ProbeFailureFailed {
		t.Fatalf("kind = %s, want %s", probeErr.Kind, ProbeFailureFailed)
	}
	if probeErr.Environment() {
		t.Fatal("a rejected input is an artifact verdict, not an environment failure")
	}
	if !strings.Contains(probeErr.Stderr, "Invalid data") {
		t.Fatalf("stderr = %q, want the ffprobe diagnosis", probeErr.Stderr)
	}
}

// TestProbeMediaDetailsHonoursItsOwnBudget proves the probe cannot inherit a
// multi-minute operation context: it times out on its own budget and the
// verdict is PROBE_TIMEOUT, never FINAL_OUTPUT_INVALID.
func TestProbeMediaDetailsHonoursItsOwnBudget(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "ffprobe")
	// exec replaces the shell: killing the child must close the stdout pipe
	// immediately, otherwise the test would measure the orphaned sleep.
	if err := os.WriteFile(script, []byte("#!/bin/sh\nexec /bin/sleep 5\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)
	t.Setenv("VELOX_WORKER_PROBE_BUDGET", "100ms")

	started := time.Now()
	_, err := ProbeMediaDetails(context.Background(), "slow.mp4")
	if elapsed := time.Since(started); elapsed > 3*time.Second {
		t.Fatalf("probe took %s, want the 100ms budget to end it", elapsed)
	}
	var probeErr *ProbeError
	if !errors.As(err, &probeErr) {
		t.Fatalf("error %v is not *ProbeError", err)
	}
	if probeErr.Kind != ProbeFailureTimeout {
		t.Fatalf("kind = %s, want %s", probeErr.Kind, ProbeFailureTimeout)
	}
}

// TestProbeMediaDetailsRetriesWithLowMemoryAfterKilledProbe pins the OOM
// defence: the first probe is SIGKILLed, the low-memory retry succeeds, so a
// transient memory spike cannot turn a valid artifact into a probe verdict.
func TestProbeMediaDetailsRetriesWithLowMemoryAfterKilledProbe(t *testing.T) {
	dir := t.TempDir()
	marker := filepath.Join(dir, "first-run")
	invocations := filepath.Join(dir, "invocations")
	script := filepath.Join(dir, "ffprobe")
	body := "#!/bin/sh\necho run >> " + invocations + "\n" +
		"if [ ! -f " + marker + " ]; then touch " + marker + "; kill -9 $$; fi\n" +
		"cat <<'JSON'\n" +
		`{"streams":[{"codec_type":"video","codec_name":"h264","width":1920,"height":1080,"r_frame_rate":"24/1","time_base":"1/90000"}],"format":{"duration":"12.0"}}` +
		"\nJSON\n"
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))

	probe, err := ProbeMediaDetails(context.Background(), filepath.Join(dir, "artifact.mp4"))
	if err != nil {
		t.Fatalf("ProbeMediaDetails = %v, want the low-memory retry to succeed", err)
	}
	if probe.VideoCodec != "h264" || !probe.HasVideo {
		t.Fatalf("probe = %+v, want the retry's video facts", probe)
	}
	runs, err := os.ReadFile(invocations)
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(string(runs), "run"); got != 2 {
		t.Fatalf("ffprobe invocations = %d, want 2 (killed + low-memory retry)", got)
	}
}

// TestProbeMediaDetailsKilledProbeRetriesOnceThenReportsEnvironment bounds the
// retry: a host that kills both probes still yields PROBE_KILLED (retryable),
// never a deterministic artifact verdict.
func TestProbeMediaDetailsKilledProbeRetriesOnceThenReportsEnvironment(t *testing.T) {
	dir := t.TempDir()
	invocations := filepath.Join(dir, "invocations")
	script := filepath.Join(dir, "ffprobe")
	body := "#!/bin/sh\necho run >> " + invocations + "\nkill -9 $$\n"
	if err := os.WriteFile(script, []byte(body), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir)

	_, err := ProbeMediaDetails(context.Background(), filepath.Join(dir, "artifact.mp4"))
	var probeErr *ProbeError
	if !errors.As(err, &probeErr) || probeErr.Kind != ProbeFailureKilled || !probeErr.Environment() {
		t.Fatalf("error = %v, want PROBE_KILLED environment failure", err)
	}
	runs, readErr := os.ReadFile(invocations)
	if readErr != nil {
		t.Fatal(readErr)
	}
	if got := strings.Count(string(runs), "run"); got != 2 {
		t.Fatalf("ffprobe invocations = %d, want exactly 2 attempts", got)
	}
}

// TestComputeLocalManifestKeepsBytesWhenProbeIsKilled is the artifact-first
// invariant at the manifest boundary: the hash and size are measured, the
// probe failure is classified, and the manifest is still produced.
func TestComputeLocalManifestKeepsBytesWhenProbeIsKilled(t *testing.T) {
	dir := t.TempDir()
	probe := filepath.Join(dir, "ffprobe")
	if err := os.WriteFile(probe, []byte("#!/bin/sh\nkill -9 $$\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	// Put the fake first but keep the host PATH for the rest.
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))

	path := filepath.Join(dir, "out.mp4")
	if err := os.WriteFile(path, []byte("not really an mp4"), 0o640); err != nil {
		t.Fatal(err)
	}
	manifest, err := ComputeLocalManifest(context.Background(), path)
	if err != nil {
		t.Fatalf("ComputeLocalManifest = %v, want a manifest with a classified probe", err)
	}
	if len(manifest.SHA256Hex) != 64 || manifest.SizeBytes != int64(len("not really an mp4")) {
		t.Fatalf("manifest identity = %+v", manifest)
	}
	if !manifest.FfprobeInfrastructure || manifest.FfprobeKind != string(ProbeFailureKilled) {
		t.Fatalf("probe classification = %q infrastructure=%v, want PROBE_KILLED/true",
			manifest.FfprobeKind, manifest.FfprobeInfrastructure)
	}
}
