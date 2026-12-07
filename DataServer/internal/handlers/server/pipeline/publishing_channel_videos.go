package pipeline

import (
	"net/http"
	"strconv"
	"strings"

	targetpublishing "velox-server/internal/publishing"

	"github.com/gin-gonic/gin"
)

// PublishingChannelVideos proxies the private-video/copyright view for one
// channel. InstaEdit remains the OAuth and YouTube API authority.
func (h *Handlers) PublishingChannelVideos() gin.HandlerFunc {
	return func(c *gin.Context) {
		workspaceID, parseErr := strconv.ParseInt(strings.TrimSpace(c.Query("workspace_id")), 10, 64)
		if parseErr != nil || workspaceID <= 0 {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_workspace_id"})
			return
		}
		key := KeyFromContext(c)
		if key == nil || !key.HasScope("social.channels.read") {
			c.JSON(http.StatusForbidden, gin.H{"ok": false, "error": "m2m_scope_rejected", "message": "social.channels.read scope required"})
			return
		}
		if key.WorkspaceID <= 0 || key.WorkspaceID != workspaceID {
			c.JSON(http.StatusNotFound, gin.H{"ok": false, "error": "workspace_not_found"})
			return
		}
		if h == nil || h.socialClient == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "publishing_catalog_unavailable"})
			return
		}
		destinationID := strings.TrimSpace(c.Param("destination_id"))
		externalDestinationID := strings.TrimSpace(strings.TrimPrefix(destinationID, "instaedit_"))
		if externalDestinationID == "" || targetpublishing.DestinationIDForExternal(externalDestinationID) != destinationID {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_destination_id"})
			return
		}
		result, err := h.socialClient.ListDestinationVideos(c.Request.Context(), workspaceID, externalDestinationID, c.Query("page_token"))
		if err != nil {
			status, body, headers := publishingTargetErrorEnvelope(err)
			for name, values := range headers {
				for _, value := range values {
					c.Header(name, value)
				}
			}
			c.JSON(status, body)
			return
		}
		c.Data(http.StatusOK, "application/json; charset=utf-8", result)
	}
}
