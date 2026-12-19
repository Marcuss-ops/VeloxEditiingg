package publisher

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"
)

func installFakeFFprobe(t *testing.T, script string) {
	t.Helper()
	dir := t.TempDir()
	path := filepath.Join(dir, "ffprobe")
	if err := os.WriteFile(path, []byte("#!/bin/sh\n"+script+"\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", dir+string(os.PathListSeparator)+os.Getenv("PATH"))
}

func TestProbeMediaDetails_ClassifiesProbeTimeout(t *testing.T) {
	installFakeFFprobe(t, "exec sleep 2")
	_, err := probeMediaDetailsWithTimeout(context.Background(), "fixture.mp4", 20_000_000)
	if !errors.Is(err, ErrProbeTimeout) {
		t.Fatalf("ProbeMediaDetails error = %v, want ErrProbeTimeout", err)
	}
}

func TestProbeMediaDetails_ClassifiesExternalKill(t *testing.T) {
	installFakeFFprobe(t, "kill -9 $$")
	_, err := probeMediaDetailsWithTimeout(context.Background(), "fixture.mp4", 2_000_000_000)
	if !errors.Is(err, ErrProbeKilled) {
		t.Fatalf("ProbeMediaDetails error = %v, want ErrProbeKilled", err)
	}
}

func TestDefaultProbeTimeoutSupportsLongFormOutputValidation(t *testing.T) {
	if mediaProbeTimeout < 5*time.Minute {
		t.Fatalf("default ffprobe timeout = %s, want at least 5m for full-duration frame counting", mediaProbeTimeout)
	}
}
