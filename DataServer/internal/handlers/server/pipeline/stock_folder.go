package pipeline

import (
	"context"
	"fmt"
	"sort"
	"strings"

	driveapi "velox-server/internal/integrations/drive"
)

const (
	maxStockFolderDepth = 8
	maxStockFolderFiles = 512
)

// StockFolderLister is the narrow Drive capability required to expand a
// folder-backed stock pool. The handler expands folders once at intake; the
// worker then receives ordinary self-contained velox-drive file references.
type StockFolderLister interface {
	ListFiles(ctx context.Context, folderID string, pageSize int) ([]driveapi.File, error)
}

func listStockFolderVideos(ctx context.Context, lister StockFolderLister, folderID string, depth int, visited map[string]struct{}) ([]driveapi.File, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if depth > maxStockFolderDepth {
		return nil, fmt.Errorf("Drive stock folder nesting exceeds %d levels", maxStockFolderDepth)
	}
	if _, ok := visited[folderID]; ok {
		return nil, nil
	}
	visited[folderID] = struct{}{}
	files, err := lister.ListFiles(ctx, folderID, 50)
	if err != nil {
		return nil, fmt.Errorf("list Drive folder %q: %w", folderID, err)
	}
	sort.SliceStable(files, func(i, j int) bool {
		left, right := strings.ToLower(files[i].Name), strings.ToLower(files[j].Name)
		if left == right {
			return files[i].ID < files[j].ID
		}
		return left < right
	})

	result := make([]driveapi.File, 0, len(files))
	for _, file := range files {
		if strings.TrimSpace(file.ID) == "" {
			continue
		}
		if file.MimeType == "application/vnd.google-apps.folder" {
			nested, err := listStockFolderVideos(ctx, lister, file.ID, depth+1, visited)
			if err != nil {
				return nil, err
			}
			result = append(result, nested...)
			continue
		}
		if !isDriveVideo(file) {
			continue
		}
		result = append(result, file)
		if len(result) > maxStockFolderFiles {
			return nil, fmt.Errorf("Drive stock folder contains more than %d video files", maxStockFolderFiles)
		}
	}
	sort.SliceStable(result, func(i, j int) bool {
		left, right := strings.ToLower(result[i].Name), strings.ToLower(result[j].Name)
		if left == right {
			return result[i].ID < result[j].ID
		}
		return left < right
	})
	return result, nil
}

func isDriveVideo(file driveapi.File) bool {
	mime := strings.ToLower(strings.TrimSpace(file.MimeType))
	if strings.HasPrefix(mime, "video/") {
		return true
	}
	name := strings.ToLower(strings.TrimSpace(file.Name))
	for _, suffix := range []string{".mp4", ".mov", ".m4v", ".webm", ".mkv", ".avi", ".mxf"} {
		if strings.HasSuffix(name, suffix) {
			return true
		}
	}
	return false
}
