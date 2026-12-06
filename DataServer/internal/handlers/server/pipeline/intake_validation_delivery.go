package pipeline

import (
	"fmt"
	"strings"

	"github.com/gin-gonic/gin"
)

func validateSubmitDelivery(req SubmitJobRequest) []gin.H {
	var details []gin.H
	// Selectors are an alternate server-side delivery source. Reject mixed
	// forms before catalog/store access so a client cannot accidentally publish
	// to both a manually supplied plan and a resolved target list.
	selectorCount := len(req.PublishingTargets)
	if req.PublishingTarget != nil {
		selectorCount++
	}
	if selectorCount > 1 {
		details = append(details, gin.H{"path": "publishing_targets", "issue": "conflicts_with_publishing_target"})
	}
	if selectorCount > 0 {
		if req.PublishingTarget != nil {
			details = append(details, validatePublishingTarget(*req.PublishingTarget, "publishing_target")...)
		}
		for i, target := range req.PublishingTargets {
			details = append(details, validatePublishingTarget(target, fmt.Sprintf("publishing_targets.%d", i))...)
		}
		if len(req.DeliveryPlan) > 0 {
			details = append(details, gin.H{"path": "publishing_targets", "issue": "conflicts_with_delivery_plan"})
		}
	} else if req.PublicationMetadata != nil {
		details = append(details, gin.H{"path": "publication_metadata", "issue": "requires_publishing_target"})
	}

	// Per-delivery-plan-entry validation: destination_id non-empty
	// after trim. RetryBudget has NO upper bound at the OpenAPI layer
	// (only "minimum: 0"); allowing 0 is the whole point of the *int
	// change so the explicit zero-round-trip contract holds.
	for i, d := range req.DeliveryPlan {
		pathPrefix := fmt.Sprintf("delivery_plan.%d", i)
		if strings.TrimSpace(d.DestinationID) == "" {
			details = append(details, gin.H{
				"path":  pathPrefix + ".destination_id",
				"issue": "empty",
			})
		}
		if d.RetryBudget != nil && *d.RetryBudget < 0 {
			details = append(details, gin.H{
				"path":     pathPrefix + ".retry_budget",
				"issue":    "out_of_range",
				"minimum":  0,
				"observed": *d.RetryBudget,
			})
		}
	}

	return details
}

func validatePublishingTarget(target SubmitPublishingTarget, path string) []gin.H {
	var details []gin.H
	if target.WorkspaceID <= 0 {
		details = append(details, gin.H{"path": path + ".workspace_id", "issue": "must_be_positive"})
	}
	targetType := strings.TrimSpace(target.Type)
	if targetType != "channel" && targetType != "group" {
		details = append(details, gin.H{
			"path":    path + ".type",
			"issue":   "unsupported_value",
			"allowed": []string{"channel", "group"},
		})
	}
	switch targetType {
	case "channel":
		hasDestination := strings.TrimSpace(target.DestinationID) != ""
		hasName := strings.TrimSpace(target.ChannelName) != ""
		if hasDestination == hasName {
			issue := "required_for_channel"
			if hasDestination {
				issue = "conflicting_channel_selectors"
			}
			details = append(details, gin.H{"path": path, "issue": issue})
		}
		if target.GroupID != 0 {
			details = append(details, gin.H{"path": path + ".group_id", "issue": "forbidden_for_channel"})
		}
		if hasName && strings.TrimSpace(target.Platform) == "" {
			details = append(details, gin.H{"path": path + ".platform", "issue": "required_for_channel_name"})
		}
	case "group":
		if target.GroupID <= 0 {
			details = append(details, gin.H{"path": path + ".group_id", "issue": "required_for_group"})
		}
		if strings.TrimSpace(target.DestinationID) != "" {
			details = append(details, gin.H{"path": path + ".destination_id", "issue": "forbidden_for_group"})
		}
		if strings.TrimSpace(target.ChannelName) != "" {
			details = append(details, gin.H{"path": path + ".channel_name", "issue": "forbidden_for_group"})
		}
	}
	return details
}
