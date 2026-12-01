package pipeline

import (
	"context"
	"testing"

	driveapi "velox-server/internal/integrations/drive"
)

type stockFolderListerStub struct {
	files map[string][]driveapi.File
	calls []string
}

func (s *stockFolderListerStub) ListFiles(_ context.Context, folderID string, _ int) ([]driveapi.File, error) {
	s.calls = append(s.calls, folderID)
	return append([]driveapi.File(nil), s.files[folderID]...), nil
}

func TestListStockFolderVideosRecursesAndSorts(t *testing.T) {
	lister := &stockFolderListerStub{files: map[string][]driveapi.File{
		"root": {
			{ID: "b", Name: "clip_002.mp4", MimeType: "video/mp4"},
			{ID: "notes", Name: "notes.txt", MimeType: "text/plain"},
			{ID: "nested", Name: "B-roll", MimeType: "application/vnd.google-apps.folder"},
			{ID: "a", Name: "clip_001.mp4", MimeType: "video/mp4"},
		},
		"nested": {{ID: "c", Name: "clip_003.mov", MimeType: "video/quicktime"}},
	}}

	files, err := listStockFolderVideos(context.Background(), lister, "root", 0, make(map[string]struct{}))
	if err != nil {
		t.Fatalf("listStockFolderVideos: %v", err)
	}
	if len(files) != 3 || files[0].ID != "a" || files[1].ID != "b" || files[2].ID != "c" {
		t.Fatalf("files = %#v, want sorted video files [a b c]", files)
	}
	if len(lister.calls) != 2 || lister.calls[0] != "root" || lister.calls[1] != "nested" {
		t.Fatalf("folder calls = %#v, want [root nested]", lister.calls)
	}
}
