package pipeline

// pipeline_create_payload.go owns the typed API contract for
// POST /api/v1/pipeline-runs. The handler itself lives in pipeline_create.go.

// CreatePipelineRunRequest is the typed, versioned API contract for
// POST /api/v1/pipeline-runs. It is the canonical entry point for a
// client-initiated generation pipeline.
//
// The `generation` block drives the remote script-generation service;
// `output` describes the desired video format; `video_metadata` carries
// the social-platform metadata; `delivery_plan` is the list of
// destinations the finished artifact should be delivered to.
type CreatePipelineRunRequest struct {
	IdempotencyKey string             `json:"idempotency_key" binding:"required"`
	UserID         string             `json:"user_id"`
	CampaignID     string             `json:"campaign_id"`
	CampaignItemID string             `json:"campaign_item_id"`
	Generation     *GenerationSpec    `json:"generation"`
	Output         *OutputSpec        `json:"output"`
	VideoMetadata  *VideoMetadataSpec `json:"video_metadata"`
	DeliveryPlan   []DeliveryPlanItem `json:"delivery_plan"`
}

// GenerationSpec describes the script-generation parameters sent to the
// remote engine.
type GenerationSpec struct {
	Topic      string `json:"topic"`
	Language   string `json:"language"`
	Style      string `json:"style"`
	SceneCount int    `json:"scene_count"`
	SourceText string `json:"source_text"`
}

// OutputSpec describes the desired video output format.
type OutputSpec struct {
	Format string `json:"format"`
	Width  int    `json:"width"`
	Height int    `json:"height"`
	FPS    int    `json:"fps"`
}

// VideoMetadataSpec carries the social-platform metadata for the
// finished video.
type VideoMetadataSpec struct {
	Title         string   `json:"title"`
	Description   string   `json:"description"`
	Tags          []string `json:"tags"`
	PrivacyStatus string   `json:"privacy_status"`
}

// DeliveryPlanItem is a single destination in the delivery plan.
type DeliveryPlanItem struct {
	Provider    string `json:"provider"`
	ChannelID   string `json:"channel_id"`
	PublishAt   string `json:"publish_at"`
	Destination string `json:"destination"`
}
