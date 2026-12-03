package providers

import (
	"encoding/json"
	"path/filepath"
	"strings"

	"velox-shared/paths"
)

func drivePlanMetadata(raw string) map[string]any {
	var metadata map[string]any
	if strings.TrimSpace(raw) == "" || json.Unmarshal([]byte(raw), &metadata) != nil {
		return nil
	}
	return metadata
}

func drivePlanSubfolderName(metadataJSON, fallback string) string {
	if requested, ok := drivePlanMetadata(metadataJSON)["subfolder_name"].(string); ok {
		if sanitized := paths.SanitizeDriveFolderName(strings.TrimSpace(requested)); sanitized != "" {
			return sanitized
		}
	}
	return fallback
}

func drivePlanFileName(metadataJSON, fallback string) string {
	name, _ := drivePlanMetadata(metadataJSON)["filename"].(string)
	if strings.TrimSpace(name) == "" {
		name = fallback
	}
	name = filepath.Base(strings.ReplaceAll(strings.TrimSpace(name), `\`, "/"))
	if name == "." || name == "" {
		return fallback
	}
	if !strings.EqualFold(filepath.Ext(name), ".mp4") {
		name += ".mp4"
	}
	return name
}
