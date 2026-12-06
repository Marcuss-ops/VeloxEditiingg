package pipeline

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	targetpublishing "velox-server/internal/publishing"
	"velox-server/internal/socialclient"
)

var errPublishingTargetResolverNotConfigured = errors.New("publishing target resolver is not configured")

func requiresWorkspacePublishingScope(req SubmitJobRequest) bool {
	if len(req.PublishingTargets) > 0 {
		return true
	}
	return req.PublishingTarget != nil && strings.TrimSpace(req.PublishingTarget.ChannelName) != ""
}

func publishingTargetsUseWorkspace(req SubmitJobRequest, workspaceID int64) bool {
	if req.PublishingTarget != nil && req.PublishingTarget.WorkspaceID != workspaceID {
		return false
	}
	for _, target := range req.PublishingTargets {
		if target.WorkspaceID != workspaceID {
			return false
		}
	}
	return true
}

// resolvePublishingTarget is the single submit-boundary adapter between the
// public selector and the legacy enqueue contract. It deliberately returns a
// concrete DeliveryPlan so the renderer and delivery persistence paths remain
// unchanged for both channel and group submissions.
func (h *Handlers) resolvePublishingTarget(ctx context.Context, req SubmitJobRequest) (SubmitJobRequest, error) {
	if req.PublishingTarget == nil && len(req.PublishingTargets) == 0 {
		return req, nil
	}
	if h == nil || h.targetResolver == nil || h.socialClient == nil || h.store == nil {
		return req, errPublishingTargetResolverNotConfigured
	}
	targets := make([]SubmitPublishingTarget, 0, len(req.PublishingTargets)+1)
	if req.PublishingTarget != nil {
		targets = append(targets, *req.PublishingTarget)
	}
	targets = append(targets, req.PublishingTargets...)
	if len(targets) == 0 {
		return req, nil
	}
	workspaceID := targets[0].WorkspaceID
	if workspaceID <= 0 {
		return req, fmt.Errorf("%w: workspace_id must be positive", targetpublishing.ErrInvalidRequest)
	}
	catalogs := make(map[string]*targetpublishing.Catalog)
	destinationIDs := make([]string, 0, len(targets))
	seenDestinations := make(map[string]struct{}, len(targets))
	for _, target := range targets {
		if target.WorkspaceID != workspaceID {
			return req, fmt.Errorf("%w: publishing targets must use one workspace", targetpublishing.ErrInvalidRequest)
		}
		targetType := strings.TrimSpace(target.Type)
		platform, err := h.publishingPlatform(ctx, &target, targetType)
		if err != nil {
			return req, err
		}
		catalog := catalogs[platform]
		if catalog == nil {
			catalog, err = h.targetResolver.ResolveCatalog(ctx, targetpublishing.CatalogRequest{
				WorkspaceID: workspaceID,
				Platform:    platform,
			})
			if err != nil {
				return req, err
			}
			catalogs[platform] = catalog
		}
		selectionRequest := targetpublishing.SelectionRequest{
			CatalogRequest: targetpublishing.CatalogRequest{WorkspaceID: workspaceID, Platform: platform},
			Catalog:        catalog,
		}
		switch targetType {
		case "channel":
			if name := strings.TrimSpace(target.ChannelName); name != "" {
				matches := make([]targetpublishing.Channel, 0, 1)
				for _, channel := range catalog.Channels {
					if strings.EqualFold(strings.TrimSpace(channel.Name), name) {
						matches = append(matches, channel)
					}
				}
				if len(matches) == 0 {
					return req, fmt.Errorf("%w: channel_name=%q", targetpublishing.ErrTargetNotFound, name)
				}
				if len(matches) > 1 {
					return req, fmt.Errorf("%w: channel_name=%q", targetpublishing.ErrChannelNameAmbiguous, name)
				}
				if !matches[0].Eligible || strings.TrimSpace(matches[0].DestinationID) == "" {
					return req, fmt.Errorf("%w: channel_name=%q", targetpublishing.ErrTargetNotPublishable, name)
				}
				selectionRequest.DestinationIDs = []string{matches[0].DestinationID}
			} else {
				selectionRequest.DestinationIDs = []string{strings.TrimSpace(target.DestinationID)}
			}
		case "group":
			selectionRequest.GroupIDs = []int64{target.GroupID}
		default:
			return req, fmt.Errorf("%w: unsupported target type %q", targetpublishing.ErrInvalidRequest, target.Type)
		}
		selection, err := h.targetResolver.ResolveSelection(ctx, selectionRequest)
		if err != nil {
			return req, err
		}
		for _, id := range selection.DestinationIDs {
			if _, ok := seenDestinations[id]; ok {
				continue
			}
			seenDestinations[id] = struct{}{}
			destinationIDs = append(destinationIDs, id)
		}
	}
	if len(destinationIDs) == 0 {
		return req, fmt.Errorf("%w: selection resolved no concrete destinations", targetpublishing.ErrTargetNotPublishable)
	}

	plan := make([]SubmitDeliveryPlanEntry, 0, len(destinationIDs))
	for _, destinationID := range destinationIDs {
		plan = append(plan, SubmitDeliveryPlanEntry{
			DestinationID: destinationID,
			RetryBudget:   intPtr(DefaultRetryBudget),
			Metadata:      req.PublicationMetadata,
		})
	}
	req.DeliveryPlan = plan
	// Keep the selector out of every downstream payload and make the
	// canonical request accurately describe the concrete route selected.
	req.PublishingTarget = nil
	req.PublishingTargets = nil
	req.PublicationMetadata = nil
	return req, nil
}

// publishingPlatform resolves the opaque platform that scopes the upstream
// catalog query. Channel selection derives it from the destination registry;
// group selection requires it explicitly because Velox has no local
// destination to read it from before the catalog is fetched.
func (h *Handlers) publishingPlatform(ctx context.Context, target *SubmitPublishingTarget, targetType string) (string, error) {
	switch targetType {
	case "channel":
		if name := strings.TrimSpace(target.ChannelName); name != "" {
			platform := strings.TrimSpace(target.Platform)
			if platform == "" {
				return "", fmt.Errorf("%w: platform is required for channel_name selection", targetpublishing.ErrInvalidRequest)
			}
			return platform, nil
		}
		return h.targetResolver.PlatformForDestination(ctx, strings.TrimSpace(target.DestinationID))
	case "group":
		platform := strings.TrimSpace(target.Platform)
		if platform == "" {
			return "", fmt.Errorf("%w: platform is required for group selection", targetpublishing.ErrInvalidRequest)
		}
		return platform, nil
	default:
		return "", fmt.Errorf("%w: unsupported target type %q", targetpublishing.ErrInvalidRequest, target.Type)
	}
}

// publishingTargetErrorEnvelope maps a publishing-target resolution failure to
// its (status, envelope, headers). It returns headers instead of writing them
// so a surface without an HTTP response (one batch item) can reuse the mapping;
// the single-job adapter copies them onto the response.
func publishingTargetErrorEnvelope(err error) (int, gin.H, http.Header) {
	header := http.Header{}
	status := http.StatusUnprocessableEntity
	code := "invalid_payload"
	if errors.Is(err, targetpublishing.ErrChannelNameAmbiguous) {
		status = http.StatusConflict
		code = "channel_name_ambiguous"
	}
	switch {
	case errors.Is(err, socialclient.ErrNotConfigured),
		errors.Is(err, socialclient.ErrAuth),
		errors.Is(err, socialclient.ErrRateLimit),
		errors.Is(err, socialclient.ErrTransient),
		errors.Is(err, socialclient.ErrPermanent),
		errors.Is(err, errPublishingTargetResolverNotConfigured):
		// Keep the public error code inside the documented ErrorCode enum;
		// transport/configuration detail remains in the message and status.
		code = "resolver_failure"
		if errors.Is(err, socialclient.ErrNotConfigured) || errors.Is(err, errPublishingTargetResolverNotConfigured) {
			status = http.StatusServiceUnavailable
		} else if errors.Is(err, socialclient.ErrRateLimit) {
			status = http.StatusTooManyRequests
			// Forward the upstream provider's Retry-After instruction when
			// the rate-limit error carries one, so clients honoring the
			// header (e.g. the unified web client) back off for exactly as
			// long as the provider demands instead of guessing.
			var rle *socialclient.RateLimitError
			if errors.As(err, &rle) && !rle.RetryAfter.IsZero() {
				if d := time.Until(rle.RetryAfter); d > 0 {
					secs := int64(d.Seconds())
					if secs < 1 {
						secs = 1
					}
					header.Set("Retry-After", strconv.FormatInt(secs, 10))
				}
			}
		} else {
			status = http.StatusBadGateway
		}
	}
	detailCode := publishingTargetErrorCode(err)
	path := "publishing_target"
	if strings.Contains(err.Error(), "publishing_targets") || errors.Is(err, targetpublishing.ErrChannelNameAmbiguous) {
		path = "publishing_targets"
	}
	return status, gin.H{
		"ok":      false,
		"error":   code,
		"message": err.Error(),
		"details": []gin.H{{"path": path, "issue": detailCode}},
	}, header
}

func publishingTargetErrorCode(err error) string {
	switch {
	case errors.Is(err, targetpublishing.ErrChannelNameAmbiguous):
		return "PUBLISHING_CHANNEL_NAME_AMBIGUOUS"
	case errors.Is(err, targetpublishing.ErrTargetNotFound), errors.Is(err, targetpublishing.ErrGroupNotFound):
		return "PUBLISHING_TARGET_NOT_FOUND"
	case errors.Is(err, targetpublishing.ErrTargetNotPublishable), errors.Is(err, targetpublishing.ErrGroupNotPublishable):
		return "PUBLISHING_TARGET_NOT_PUBLISHABLE"
	case errors.Is(err, targetpublishing.ErrDestinationNotFound):
		return "DESTINATION_NOT_FOUND"
	case errors.Is(err, targetpublishing.ErrDestinationDisabled):
		return BlockedCodeVeloxDisabled
	case errors.Is(err, targetpublishing.ErrTargetDestinationInvalid):
		return "PUBLISHING_DESTINATION_INVALID"
	case errors.Is(err, targetpublishing.ErrCatalogInvalid):
		return "PUBLISHING_CATALOG_INVALID"
	case errors.Is(err, targetpublishing.ErrConflictingDuplicate):
		return "PUBLISHING_TARGET_CONFLICT"
	default:
		return "PUBLISHING_TARGET_INVALID"
	}
}
