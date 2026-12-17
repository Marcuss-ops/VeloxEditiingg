package pipeline

import (
	"context"
	"net/http"
	"strconv"
	"strings"

	"github.com/gin-gonic/gin"

	"velox-server/internal/jobs"
)

type adminJobsPageReader interface {
	ListAdminJobsPage(ctx context.Context, statuses []string, limit, offset int) ([]map[string]any, error)
}

func (h *Handlers) AdminJobList() gin.HandlerFunc {
	return func(c *gin.Context) {
		if h == nil || h.store == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "job_store_unavailable"})
			return
		}
		reader, ok := any(h.store).(adminJobsPageReader)
		if !ok || reader == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "job_store_unavailable"})
			return
		}
		limit, err := queryInt(c, "limit", 50, 1, 100)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_limit"})
			return
		}
		offset, err := queryInt(c, "offset", 0, 0, 1000000)
		if err != nil {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_offset"})
			return
		}
		statuses := make([]string, 0, 4)
		for _, raw := range strings.Split(c.Query("status"), ",") {
			raw = strings.ToUpper(strings.TrimSpace(raw))
			if raw == "" {
				continue
			}
			if !jobs.JobStatus(raw).Valid() {
				c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_status", "status": raw})
				return
			}
			statuses = append(statuses, raw)
		}
		rows, err := reader.ListAdminJobsPage(c.Request.Context(), statuses, limit+1, offset)
		if err != nil {
			c.JSON(http.StatusInternalServerError, gin.H{"ok": false, "error": "job_store_failure"})
			return
		}
		hasMore := len(rows) > limit
		if hasMore {
			rows = rows[:limit]
		}
		items := make([]gin.H, 0, len(rows))
		for _, row := range rows {
			items = append(items, gin.H{
				"job_id": row["job_id"], "status": row["status"], "video_name": row["video_name"],
				"project_id": row["project_id"], "created_at": row["created_at"], "updated_at": row["updated_at"],
				"attempt": row["attempt"], "max_retries": row["max_retries"],
				"error_code": row["error_code"], "error_message": row["error_message"],
			})
		}
		nextOffset := offset + len(items)
		c.JSON(http.StatusOK, gin.H{"ok": true, "jobs": items, "limit": limit, "offset": offset, "has_more": hasMore, "next_offset": nextOffset})
	}
}

func queryInt(c *gin.Context, key string, fallback, min, max int) (int, error) {
	raw := strings.TrimSpace(c.Query(key))
	if raw == "" {
		return fallback, nil
	}
	value, err := strconv.Atoi(raw)
	if err != nil || value < min || value > max {
		return 0, strconv.ErrSyntax
	}
	return value, nil
}
