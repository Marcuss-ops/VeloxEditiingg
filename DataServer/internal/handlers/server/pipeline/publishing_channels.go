package pipeline

import (
	"net/http"
	"strconv"
	"strings"

	targetpublishing "velox-server/internal/publishing"

	"github.com/gin-gonic/gin"
)

type publishingChannelsResponse struct {
	WorkspaceID int64                      `json:"workspace_id"`
	Platform    string                     `json:"platform"`
	Channels    []publishingChannelSummary `json:"channels"`
	Groups      []publishingGroupSummary   `json:"groups"`
}

type publishingChannelSummary struct {
	DestinationID     string `json:"destination_id,omitempty"`
	PlatformAccountID int64  `json:"platform_account_id"`
	ChannelName       string `json:"channel_name"`
	Platform          string `json:"platform"`
	ChannelID         string `json:"channel_id,omitempty"`
	Status            string `json:"status"`
	CanPublish        bool   `json:"can_publish"`
	BlockReason       string `json:"block_reason,omitempty"`
	Capabilities      struct {
		UploadVideo  bool `json:"upload_video"`
		SetThumbnail bool `json:"set_thumbnail"`
		Publish      bool `json:"publish"`
		Schedule     bool `json:"schedule"`
	} `json:"capabilities"`
}

type publishingGroupSummary struct {
	GroupID                int64  `json:"group_id"`
	Name                   string `json:"name"`
	MemberCount            int    `json:"member_count"`
	PublishableMemberCount int    `json:"publishable_member_count"`
	Status                 string `json:"status"`
	CanPublish             bool   `json:"can_publish"`
	BlockReason            string `json:"block_reason,omitempty"`
}

// PublishingChannels exposes a workspace-scoped view of InstaEdit's live
// channel catalog. Velox does not persist the catalog; submit still resolves
// the selected destination against a fresh upstream snapshot.
func (h *Handlers) PublishingChannels() gin.HandlerFunc {
	return func(c *gin.Context) {
		workspaceID, err := strconv.ParseInt(strings.TrimSpace(c.Query("workspace_id")), 10, 64)
		if err != nil || workspaceID <= 0 {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_workspace_id"})
			return
		}
		platform := strings.ToLower(strings.TrimSpace(c.Query("platform")))
		if platform == "" {
			c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "platform_required"})
			return
		}
		var accountFilter int64
		if raw := strings.TrimSpace(c.Query("platform_account_id")); raw != "" {
			accountFilter, err = strconv.ParseInt(raw, 10, 64)
			if err != nil || accountFilter <= 0 {
				c.JSON(http.StatusBadRequest, gin.H{"ok": false, "error": "invalid_platform_account_id"})
				return
			}
		}
		if h == nil || h.targetResolver == nil {
			c.JSON(http.StatusServiceUnavailable, gin.H{"ok": false, "error": "publishing_catalog_unavailable"})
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
		catalog, err := h.targetResolver.ResolveCatalog(c.Request.Context(), targetpublishing.CatalogRequest{
			WorkspaceID: workspaceID,
			Platform:    platform,
		})
		if err != nil {
			status, body, headers := publishingTargetErrorEnvelope(err)
			for key, values := range headers {
				for _, value := range values {
					c.Header(key, value)
				}
			}
			c.JSON(status, body)
			return
		}
		channels := make([]publishingChannelSummary, 0, len(catalog.Channels))
		for _, channel := range catalog.Channels {
			if accountFilter > 0 && channel.PlatformAccountID != accountFilter {
				continue
			}
			item := publishingChannelSummary{
				DestinationID:     channel.DestinationID,
				PlatformAccountID: channel.PlatformAccountID,
				ChannelName:       channel.Name,
				Platform:          channel.Platform,
				ChannelID:         channel.ChannelID,
				Status:            channel.Status,
				CanPublish:        channel.Eligible,
				BlockReason:       channel.BlockReason,
			}
			item.Capabilities.UploadVideo = channel.Capabilities.UploadVideo
			item.Capabilities.SetThumbnail = channel.Capabilities.SetThumbnail
			item.Capabilities.Publish = channel.Capabilities.Publish
			item.Capabilities.Schedule = channel.Capabilities.Schedule
			channels = append(channels, item)
		}
		groups := make([]publishingGroupSummary, 0, len(catalog.Groups))
		for _, group := range catalog.Groups {
			groups = append(groups, publishingGroupSummary{
				GroupID:                group.GroupID,
				Name:                   group.Name,
				MemberCount:            group.MemberCount,
				PublishableMemberCount: group.PublishableMemberCount,
				Status:                 group.Status,
				CanPublish:             group.Eligible,
				BlockReason:            group.BlockReason,
			})
		}
		c.JSON(http.StatusOK, publishingChannelsResponse{
			WorkspaceID: catalog.WorkspaceID,
			Platform:    catalog.Platform,
			Channels:    channels,
			Groups:      groups,
		})
	}
}
