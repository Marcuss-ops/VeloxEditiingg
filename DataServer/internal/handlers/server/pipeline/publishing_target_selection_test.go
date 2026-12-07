package pipeline

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"velox-server/internal/deliverystore"

	"github.com/gin-gonic/gin"

	"velox-server/internal/m2mkeys"
	targetpublishing "velox-server/internal/publishing"
	"velox-server/internal/socialclient"
	"velox-server/internal/store"
)

type publishingTargetDestinationReader struct {
	statuses map[string]deliverystore.DeliveryDestinationStatus
	rows     map[string]*deliverystore.DeliveryDestination
}

func TestPublishingChannelsRequiresWorkspaceBoundReadScopeAndReturnsOpaqueIDs(t *testing.T) {
	gin.SetMode(gin.TestMode)
	channel := socialclient.PublishingTarget{
		WorkspaceID: 42, PlatformAccountID: 101, Platform: "youtube",
		ChannelID: "UC-101", ChannelName: "News", ExternalDestinationID: "ext-101",
		Status: "active", Enabled: true, CanPost: true,
		Capabilities: socialclient.PublishingCapabilities{UploadVideo: true, Publish: true},
	}
	destinationID := targetpublishing.DestinationIDForExternal(channel.ExternalDestinationID)
	h := &Handlers{targetResolver: targetpublishing.NewTargetResolver(
		publishingTargetCatalogClient{response: &socialclient.PublishingTargetCatalogResponse{
			Valid: true, ResolvedTargets: []socialclient.PublishingTarget{channel},
			ResolvedGroups: []socialclient.PublishingGroup{{
				WorkspaceID: 42, GroupID: 7, Name: "News team", MemberCount: 1,
				PublishableMemberCount: 1, Status: "active", CanPost: true,
				Members: []socialclient.PublishingGroupMember{{
					WorkspaceID: 42, PlatformAccountID: 101, ExternalDestinationID: channel.ExternalDestinationID,
					Enabled: true, CanPost: true, Capabilities: channel.Capabilities,
				}},
			}},
		}},
		publishingTargetDestinationReader{
			statuses: map[string]deliverystore.DeliveryDestinationStatus{destinationID: deliverystore.DeliveryDestinationEnabled},
			rows: map[string]*deliverystore.DeliveryDestination{destinationID: {
				DestinationID: destinationID, Provider: targetpublishing.ProviderSocialGateway,
				Enabled: true, ExternalDestinationID: channel.ExternalDestinationID,
			}},
		},
	)}

	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Request = httptest.NewRequest(http.MethodGet, "/api/v1/social/channels?workspace_id=42&platform=youtube", nil)
	ctx.Set(m2mCtxKeyM2MKey, &m2mkeys.M2MAPIKey{WorkspaceID: 42, Scopes: []string{"social.channels.read"}})
	h.PublishingChannels()(ctx)
	if recorder.Code != http.StatusOK {
		t.Fatalf("discovery status=%d body=%s", recorder.Code, recorder.Body.String())
	}
	var response publishingChannelsResponse
	if err := json.Unmarshal(recorder.Body.Bytes(), &response); err != nil {
		t.Fatalf("decode response: %v", err)
	}
	if len(response.Channels) != 1 || response.Channels[0].DestinationID != destinationID || !response.Channels[0].CanPublish {
		t.Fatalf("unexpected channels response: %+v", response)
	}
	if len(response.Groups) != 1 || response.Groups[0].GroupID != 7 || !response.Groups[0].CanPublish {
		t.Fatalf("unexpected groups response: %+v", response.Groups)
	}
	if strings.Contains(recorder.Body.String(), "external_destination_id") || strings.Contains(recorder.Body.String(), "access_token") {
		t.Fatalf("discovery leaked upstream identifier or credential field: %s", recorder.Body.String())
	}
}

func TestPublishingChannelVideosProxiesWorkspaceScopedPrivateVideoInventory(t *testing.T) {
	gin.SetMode(gin.TestMode)
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/api/v1/velox/destinations/extdst_1/videos" {
			t.Errorf("unexpected upstream request %s %s", r.Method, r.URL.Path)
		}
		if r.URL.Query().Get("workspace_id") != "42" || r.URL.Query().Get("page_token") != "page-2" {
			t.Errorf("upstream query = %s", r.URL.RawQuery)
		}
		if r.Header.Get("Authorization") != "Bearer service-token" {
			t.Errorf("unexpected upstream authorization")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"workspace_id":42,"items":[{"id":"video1","privacy":"private","copyright":{"status":"clear"},"copyright_source":"youtube_live","copyright_checked_at":"2026-12-07T12:00:00Z"}]}`))
	}))
	defer upstream.Close()
	h := &Handlers{socialClient: socialclient.New(socialclient.Config{BaseURL: upstream.URL, APIKey: "service-token"})}
	recorder := httptest.NewRecorder()
	ctx, _ := gin.CreateTestContext(recorder)
	ctx.Request = httptest.NewRequest(http.MethodGet, "/api/v1/social/channels/instaedit_extdst_1/videos?workspace_id=42&page_token=page-2", nil)
	ctx.Params = gin.Params{{Key: "destination_id", Value: "instaedit_extdst_1"}}
	ctx.Set(m2mCtxKeyM2MKey, &m2mkeys.M2MAPIKey{WorkspaceID: 42, Scopes: []string{"social.channels.read"}})
	h.PublishingChannelVideos()(ctx)
	if recorder.Code != http.StatusOK || !strings.Contains(recorder.Body.String(), `"status":"clear"`) || !strings.Contains(recorder.Body.String(), `"copyright_source":"youtube_live"`) || !strings.Contains(recorder.Body.String(), `"copyright_checked_at":"2026-12-07T12:00:00Z"`) {
		t.Fatalf("status=%d body=%s", recorder.Code, recorder.Body.String())
	}
}

func (f publishingTargetDestinationReader) BatchDeliveryDestinations(_ context.Context, ids []string) (map[string]*deliverystore.DeliveryDestination, error) {
	out := make(map[string]*deliverystore.DeliveryDestination, len(ids))
	for _, id := range ids {
		if row := f.rows[id]; row != nil {
			copy := *row
			if status, ok := f.statuses[id]; ok {
				copy.Enabled = status == deliverystore.DeliveryDestinationEnabled
			}
			out[id] = &copy
			continue
		}
		if status, ok := f.statuses[id]; ok && status == deliverystore.DeliveryDestinationDisabled {
			out[id] = &deliverystore.DeliveryDestination{DestinationID: id, Enabled: false}
		}
	}
	return out, nil
}

func TestValidateSubmitJobRequestPublishingTargetRules(t *testing.T) {
	base := SubmitJobRequest{
		IdempotencyKey: "target-validation-001",
		Scenes:         []SubmitScene{{Text: "scene", DurationSeconds: 1}},
	}
	cases := []struct {
		name   string
		target *SubmitPublishingTarget
		plan   []SubmitDeliveryPlanEntry
		issue  string
	}{
		{"channel requires destination", &SubmitPublishingTarget{WorkspaceID: 1, Type: "channel"}, nil, "required_for_channel"},
		{"channel name requires platform", &SubmitPublishingTarget{WorkspaceID: 1, Type: "channel", ChannelName: "News"}, nil, "required_for_channel_name"},
		{"channel cannot have both selectors", &SubmitPublishingTarget{WorkspaceID: 1, Type: "channel", DestinationID: "dest", ChannelName: "News", Platform: "youtube"}, nil, "conflicting_channel_selectors"},
		{"group requires id", &SubmitPublishingTarget{WorkspaceID: 1, Type: "group"}, nil, "required_for_group"},
		{"channel forbids group id", &SubmitPublishingTarget{WorkspaceID: 1, Type: "channel", DestinationID: "dest", GroupID: 2}, nil, "forbidden_for_channel"},
		{"group forbids destination", &SubmitPublishingTarget{WorkspaceID: 1, Type: "group", GroupID: 2, DestinationID: "dest"}, nil, "forbidden_for_group"},
		{"selector conflicts with legacy plan", &SubmitPublishingTarget{WorkspaceID: 1, Type: "channel", DestinationID: "dest"}, []SubmitDeliveryPlanEntry{{DestinationID: "legacy"}}, "conflicts_with_delivery_plan"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := base
			req.PublishingTarget = tc.target
			req.DeliveryPlan = tc.plan
			verr, bad := ValidateSubmitJobRequest(req)
			if !bad || verr == nil {
				t.Fatalf("request should be rejected: err=%v", verr)
			}
			for _, detail := range verr.Details {
				if detail["issue"] == tc.issue {
					return
				}
			}
			t.Fatalf("missing issue %q in details: %#v", tc.issue, verr.Details)
		})
	}
}

func TestResolvePublishingTargetsResolvesUniqueNamesToOpaqueDestinations(t *testing.T) {
	channels := []socialclient.PublishingTarget{
		{WorkspaceID: 42, PlatformAccountID: 101, Platform: "youtube", ChannelID: "UC-101", ChannelName: "News Italy", ExternalDestinationID: "ext-101", Status: "active", Enabled: true, CanPost: true, Capabilities: socialclient.PublishingCapabilities{UploadVideo: true}},
		{WorkspaceID: 42, PlatformAccountID: 102, Platform: "youtube", ChannelID: "UC-102", ChannelName: "History Italy", ExternalDestinationID: "ext-102", Status: "active", Enabled: true, CanPost: true, Capabilities: socialclient.PublishingCapabilities{UploadVideo: true}},
	}
	rows := make(map[string]*deliverystore.DeliveryDestination, len(channels))
	statuses := make(map[string]deliverystore.DeliveryDestinationStatus, len(channels))
	for _, channel := range channels {
		id := targetpublishing.DestinationIDForExternal(channel.ExternalDestinationID)
		rows[id] = &deliverystore.DeliveryDestination{DestinationID: id, Provider: targetpublishing.ProviderSocialGateway, Enabled: true, ExternalDestinationID: channel.ExternalDestinationID}
		statuses[id] = deliverystore.DeliveryDestinationEnabled
	}
	h := &Handlers{
		targetResolver: targetpublishing.NewTargetResolver(publishingTargetCatalogClient{response: &socialclient.PublishingTargetCatalogResponse{Valid: true, ResolvedTargets: channels}}, publishingTargetDestinationReader{statuses: statuses, rows: rows}),
		socialClient:   socialclient.New(socialclient.Config{BaseURL: "http://catalog.test"}),
		store:          &store.SQLiteStore{},
	}
	metadata := map[string]interface{}{"title": "Shared release", "privacy": "public"}
	resolved, err := h.resolvePublishingTarget(context.Background(), SubmitJobRequest{
		PublishingTargets: []SubmitPublishingTarget{
			{WorkspaceID: 42, Type: "channel", Platform: "youtube", ChannelName: " news italy "},
			{WorkspaceID: 42, Type: "channel", Platform: "youtube", ChannelName: "History Italy"},
		},
		PublicationMetadata: metadata,
	})
	if err != nil {
		t.Fatalf("resolvePublishingTarget: %v", err)
	}
	if len(resolved.DeliveryPlan) != 2 {
		t.Fatalf("resolved plan length=%d, want 2: %#v", len(resolved.DeliveryPlan), resolved.DeliveryPlan)
	}
	for i, externalID := range []string{"ext-101", "ext-102"} {
		if got, want := resolved.DeliveryPlan[i].DestinationID, targetpublishing.DestinationIDForExternal(externalID); got != want {
			t.Errorf("plan[%d].destination_id=%q, want %q", i, got, want)
		}
		if got := resolved.DeliveryPlan[i].Metadata; got == nil {
			t.Errorf("plan[%d].metadata is nil", i)
		}
	}
	if resolved.PublishingTarget != nil || len(resolved.PublishingTargets) != 0 || resolved.PublicationMetadata != nil {
		t.Fatalf("selector leaked past resolution: %#v", resolved)
	}
}

func TestResolvePublishingTargetsRejectsAmbiguousChannelName(t *testing.T) {
	channels := []socialclient.PublishingTarget{
		{WorkspaceID: 42, PlatformAccountID: 101, Platform: "youtube", ChannelID: "UC-101", ChannelName: "News", ExternalDestinationID: "ext-101", Status: "active", Enabled: true, CanPost: true, Capabilities: socialclient.PublishingCapabilities{UploadVideo: true}},
		{WorkspaceID: 42, PlatformAccountID: 102, Platform: "youtube", ChannelID: "UC-102", ChannelName: "news", ExternalDestinationID: "ext-102", Status: "active", Enabled: true, CanPost: true, Capabilities: socialclient.PublishingCapabilities{UploadVideo: true}},
	}
	h := &Handlers{
		targetResolver: targetpublishing.NewTargetResolver(publishingTargetCatalogClient{response: &socialclient.PublishingTargetCatalogResponse{Valid: true, ResolvedTargets: channels}}, publishingTargetDestinationReader{}),
		socialClient:   socialclient.New(socialclient.Config{BaseURL: "http://catalog.test"}),
		store:          &store.SQLiteStore{},
	}
	_, err := h.resolvePublishingTarget(context.Background(), SubmitJobRequest{PublishingTargets: []SubmitPublishingTarget{{WorkspaceID: 42, Type: "channel", Platform: "youtube", ChannelName: "News"}}})
	if !errors.Is(err, targetpublishing.ErrChannelNameAmbiguous) {
		t.Fatalf("resolve error=%v, want ErrChannelNameAmbiguous", err)
	}
}

func TestSubmitPublishingTargetStrictJSONRoundTrip(t *testing.T) {
	var req SubmitJobRequest
	if err := decodeStrictJSON(strings.NewReader(`{"idempotency_key":"target-json-001","scenes":[{"text":"scene","duration_seconds":1}],"publishing_target":{"workspace_id":42,"type":"channel","destination_id":"instaedit_ext"}}`), &req); err != nil {
		t.Fatalf("valid publishing_target rejected: %v", err)
	}
	if req.PublishingTarget == nil || req.PublishingTarget.Type != "channel" || req.PublishingTarget.DestinationID != "instaedit_ext" {
		t.Fatalf("decoded target = %#v", req.PublishingTarget)
	}
	if err := decodeStrictJSON(strings.NewReader(`{"idempotency_key":"target-json-002","scenes":[{"text":"scene","duration_seconds":1}],"publishing_target":{"workspace_id":42,"type":"channel","unknown":true}}`), &req); err == nil {
		t.Fatal("unknown publishing_target field must be rejected by strict JSON")
	}
}

func TestResolveSelectionExpandsGroupToConcreteDeliveryPlanDeterministically(t *testing.T) {
	catalog := &targetpublishing.Catalog{
		WorkspaceID: 42,
		Platform:    "youtube",
		Groups: []targetpublishing.Group{{
			GroupID:                7,
			WorkspaceID:            42,
			MemberCount:            2,
			PublishableMemberCount: 2,
			Eligible:               true,
			Members: []targetpublishing.GroupMember{
				{WorkspaceID: 42, PlatformAccountID: 102, ExternalDestinationID: "ext-b", Enabled: true, CanPost: true, Capabilities: targetpublishing.Capabilities{UploadVideo: true}},
				{WorkspaceID: 42, PlatformAccountID: 101, ExternalDestinationID: "ext-a", Enabled: true, CanPost: true, Capabilities: targetpublishing.Capabilities{UploadVideo: true}},
			},
		}},
	}
	reader := publishingTargetDestinationReader{
		statuses: map[string]deliverystore.DeliveryDestinationStatus{},
		rows:     map[string]*deliverystore.DeliveryDestination{},
	}
	for _, member := range catalog.Groups[0].Members {
		id := targetpublishing.DestinationIDForExternal(member.ExternalDestinationID)
		reader.statuses[id] = deliverystore.DeliveryDestinationEnabled
		reader.rows[id] = &deliverystore.DeliveryDestination{
			DestinationID:         id,
			Provider:              targetpublishing.ProviderSocialGateway,
			Enabled:               true,
			ExternalDestinationID: member.ExternalDestinationID,
			ConfigurationJSON:     fmt.Sprintf(`{"workspace_id":42,"platform":"youtube","platform_account_id":%d}`, member.PlatformAccountID),
		}
	}
	resolver := targetpublishing.NewTargetResolver(nil, reader)
	selection, err := resolver.ResolveSelection(context.Background(), targetpublishing.SelectionRequest{
		CatalogRequest: targetpublishing.CatalogRequest{WorkspaceID: 42, Platform: "youtube"},
		Catalog:        catalog,
		GroupIDs:       []int64{7},
	})
	if err != nil {
		t.Fatalf("ResolveSelection: %v", err)
	}
	want := []string{"instaedit_ext-a", "instaedit_ext-b"}
	if len(selection.DestinationIDs) != len(want) {
		t.Fatalf("concrete destinations = %#v, want %#v", selection.DestinationIDs, want)
	}
	for i := range want {
		if selection.DestinationIDs[i] != want[i] {
			t.Fatalf("destination order = %#v, want %#v", selection.DestinationIDs, want)
		}
	}
}

type publishingTargetCatalogClient struct {
	response *socialclient.PublishingTargetCatalogResponse
}

func (f publishingTargetCatalogClient) ListPublishingCatalog(context.Context, int64, string) (*socialclient.PublishingTargetCatalogResponse, error) {
	return f.response, nil
}

func TestResolvePublishingTargetAdapterProjectsConcretePlan(t *testing.T) {
	channel := socialclient.PublishingTarget{
		WorkspaceID:           42,
		PlatformAccountID:     101,
		Platform:              "youtube",
		ChannelID:             "UC-101",
		ChannelName:           "Channel 101",
		ExternalDestinationID: "ext-101",
		Status:                "active",
		Enabled:               true,
		CanPost:               true,
		Capabilities:          socialclient.PublishingCapabilities{UploadVideo: true},
	}
	destinationID := targetpublishing.DestinationIDForExternal(channel.ExternalDestinationID)
	reader := publishingTargetDestinationReader{
		statuses: map[string]deliverystore.DeliveryDestinationStatus{destinationID: deliverystore.DeliveryDestinationEnabled},
		rows: map[string]*deliverystore.DeliveryDestination{destinationID: {
			DestinationID:         destinationID,
			Provider:              targetpublishing.ProviderSocialGateway,
			Enabled:               true,
			ExternalDestinationID: channel.ExternalDestinationID,
			ConfigurationJSON:     `{"workspace_id":42,"platform":"youtube","platform_account_id":101,"channel_id":"UC-101"}`,
		}},
	}
	h := &Handlers{
		targetResolver: targetpublishing.NewTargetResolver(
			publishingTargetCatalogClient{response: &socialclient.PublishingTargetCatalogResponse{
				Valid: true, ResolvedTargets: []socialclient.PublishingTarget{channel},
			}}, reader),
		socialClient: socialclient.New(socialclient.Config{BaseURL: "http://catalog.test"}),
		store:        &store.SQLiteStore{},
	}
	resolved, err := h.resolvePublishingTarget(context.Background(), SubmitJobRequest{
		IdempotencyKey: "adapter-channel-001",
		PublishingTarget: &SubmitPublishingTarget{
			WorkspaceID: 42, Type: "channel", DestinationID: destinationID,
		},
	})
	if err != nil {
		t.Fatalf("resolvePublishingTarget: %v", err)
	}
	if resolved.PublishingTarget != nil {
		t.Fatal("publishing_target must be removed after resolution")
	}
	if len(resolved.DeliveryPlan) != 1 || resolved.DeliveryPlan[0].DestinationID != destinationID {
		t.Fatalf("resolved delivery_plan = %#v", resolved.DeliveryPlan)
	}
	if resolved.DeliveryPlan[0].RetryBudget == nil || *resolved.DeliveryPlan[0].RetryBudget != DefaultRetryBudget {
		t.Fatalf("resolved retry budget = %#v, want %d", resolved.DeliveryPlan[0].RetryBudget, DefaultRetryBudget)
	}
}

func TestSubmitJobHTTPResolvesPublishingTargetIntoConcreteDeliveryPlan(t *testing.T) {
	gin.SetMode(gin.TestMode)
	h, db := newSubmitJobE2EStack(t)
	defer db.Close()

	const destinationID = "instaedit_ext-http-101"
	catalogServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(socialclient.PublishingTargetCatalogResponse{
			Valid: true,
			ResolvedTargets: []socialclient.PublishingTarget{{
				WorkspaceID: 42, PlatformAccountID: 101, Platform: "youtube",
				ChannelID: "UC-http-101", ChannelName: "HTTP Channel",
				ExternalDestinationID: "ext-http-101", Status: "active",
				Enabled: true, CanPost: true,
				Capabilities: socialclient.PublishingCapabilities{UploadVideo: true},
			}},
		})
	}))
	defer catalogServer.Close()
	h.WithSocialClient(socialclient.New(socialclient.Config{BaseURL: catalogServer.URL}))
	if _, err := db.DB().Exec(`INSERT INTO delivery_destinations (destination_id, provider, external_destination_id, name, enabled, configuration_json, created_at, updated_at) VALUES (?, 'social_gateway', ?, 'HTTP Channel', 1, ?, datetime('now'), datetime('now'))`, destinationID, "ext-http-101", `{"workspace_id":42,"platform":"youtube","platform_account_id":101,"channel_id":"UC-http-101"}`); err != nil {
		t.Fatalf("seed destination: %v", err)
	}

	r := gin.New()
	h.RegisterRoutes(r, adminAuthFake, m2mJobsAuthFake)
	body := validSubmitJobBody(t, "http-target-001")
	body.DeliveryPlan = nil
	body.PublishingTarget = &SubmitPublishingTarget{WorkspaceID: 42, Type: "channel", DestinationID: destinationID}
	w := postSubmitJob(t, r, body)
	if w.Code != http.StatusAccepted {
		t.Fatalf("POST with publishing_target: status=%d body=%s", w.Code, w.Body.String())
	}
	var response struct {
		JobID string `json:"job_id"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	var gotDestination string
	if err := db.DB().QueryRow(`SELECT destination_id FROM job_delivery_plans WHERE job_id = ?`, response.JobID).Scan(&gotDestination); err != nil {
		t.Fatalf("read concrete delivery plan: %v", err)
	}
	if gotDestination != destinationID {
		t.Fatalf("persisted destination_id=%q, want %q", gotDestination, destinationID)
	}
}

func TestResolvePublishingTargetRejectsGroupWithoutPlatform(t *testing.T) {
	h := &Handlers{
		targetResolver: targetpublishing.NewTargetResolver(nil, nil),
		socialClient:   socialclient.New(socialclient.Config{BaseURL: "http://catalog.test"}),
		store:          &store.SQLiteStore{},
	}
	_, err := h.resolvePublishingTarget(context.Background(), SubmitJobRequest{
		IdempotencyKey: "group-no-platform-001",
		PublishingTarget: &SubmitPublishingTarget{
			WorkspaceID: 42, Type: "group", GroupID: 77,
		},
	})
	if err == nil {
		t.Fatal("group selection without platform must be rejected")
	}
	if !errors.Is(err, targetpublishing.ErrInvalidRequest) {
		t.Fatalf("error = %v, want errors.Is(ErrInvalidRequest)", err)
	}
}

func TestSubmitJobHTTPResolvesGroupIntoDeterministicConcretePlans(t *testing.T) {
	gin.SetMode(gin.TestMode)
	h, db := newSubmitJobE2EStack(t)
	defer db.Close()

	members := []struct {
		accountID int64
		external  string
	}{
		{accountID: 202, external: "ext-group-b"},
		{accountID: 101, external: "ext-group-a"},
	}
	for _, member := range members {
		destinationID := targetpublishing.DestinationIDForExternal(member.external)
		if _, err := db.DB().Exec(`INSERT INTO delivery_destinations (destination_id, provider, external_destination_id, name, enabled, configuration_json, created_at, updated_at) VALUES (?, 'social_gateway', ?, ?, 1, ?, datetime('now'), datetime('now'))`, destinationID, member.external, member.external, fmt.Sprintf(`{"workspace_id":42,"platform":"youtube","platform_account_id":%d}`, member.accountID)); err != nil {
			t.Fatalf("seed group destination %s: %v", destinationID, err)
		}
	}

	catalogServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(socialclient.PublishingTargetCatalogResponse{
			Valid: true,
			ResolvedGroups: []socialclient.PublishingGroup{{
				WorkspaceID: 42, GroupID: 77, Name: "Group 77", MemberCount: 2,
				PublishableMemberCount: 2, Status: "active", CanPost: true,
				Members: []socialclient.PublishingGroupMember{
					{WorkspaceID: 42, PlatformAccountID: 202, ExternalDestinationID: "ext-group-b", Enabled: true, CanPost: true, Capabilities: socialclient.PublishingCapabilities{UploadVideo: true}},
					{WorkspaceID: 42, PlatformAccountID: 101, ExternalDestinationID: "ext-group-a", Enabled: true, CanPost: true, Capabilities: socialclient.PublishingCapabilities{UploadVideo: true}},
				},
			}},
		})
	}))
	defer catalogServer.Close()
	h.WithSocialClient(socialclient.New(socialclient.Config{BaseURL: catalogServer.URL}))

	r := gin.New()
	h.RegisterRoutes(r, adminAuthFake, m2mJobsAuthFake)
	body := validSubmitJobBody(t, "http-group-001")
	body.DeliveryPlan = nil
	body.PublishingTarget = &SubmitPublishingTarget{WorkspaceID: 42, Type: "group", GroupID: 77, Platform: "youtube"}
	w := postSubmitJob(t, r, body)
	if w.Code != http.StatusAccepted {
		t.Fatalf("group submit: status=%d body=%s", w.Code, w.Body.String())
	}
	var response struct {
		JobID string `json:"job_id"`
	}
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	rows, err := db.DB().Query(`SELECT destination_id FROM job_delivery_plans WHERE job_id = ? ORDER BY priority ASC, destination_id ASC`, response.JobID)
	if err != nil {
		t.Fatalf("read group delivery plans: %v", err)
	}
	defer rows.Close()
	var got []string
	for rows.Next() {
		var destinationID string
		if err := rows.Scan(&destinationID); err != nil {
			t.Fatal(err)
		}
		got = append(got, destinationID)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	want := []string{"instaedit_ext-group-a", "instaedit_ext-group-b"}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("persisted group delivery plan = %#v, want %#v", got, want)
	}
}

func TestSubmitJobHTTPRejectsGroupAtomicallyWhenMemberDisabled(t *testing.T) {
	gin.SetMode(gin.TestMode)
	h, db := newSubmitJobE2EStack(t)
	defer db.Close()

	for _, member := range []struct {
		accountID int64
		external  string
		enabled   int
	}{
		{accountID: 101, external: "ext-disabled-a", enabled: 1},
		{accountID: 202, external: "ext-disabled-b", enabled: 0},
	} {
		destinationID := targetpublishing.DestinationIDForExternal(member.external)
		if _, err := db.DB().Exec(`INSERT INTO delivery_destinations (destination_id, provider, external_destination_id, name, enabled, configuration_json, created_at, updated_at) VALUES (?, 'social_gateway', ?, ?, ?, ?, datetime('now'), datetime('now'))`, destinationID, member.external, member.external, member.enabled, fmt.Sprintf(`{"workspace_id":42,"platform":"youtube","platform_account_id":%d}`, member.accountID)); err != nil {
			t.Fatalf("seed disabled-group destination %s: %v", destinationID, err)
		}
	}

	catalogServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(socialclient.PublishingTargetCatalogResponse{
			Valid: true,
			ResolvedGroups: []socialclient.PublishingGroup{{
				WorkspaceID: 42, GroupID: 88, Name: "Group 88", MemberCount: 2,
				PublishableMemberCount: 2, Status: "active", CanPost: true,
				Members: []socialclient.PublishingGroupMember{
					{WorkspaceID: 42, PlatformAccountID: 101, ExternalDestinationID: "ext-disabled-a", Enabled: true, CanPost: true, Capabilities: socialclient.PublishingCapabilities{UploadVideo: true}},
					{WorkspaceID: 42, PlatformAccountID: 202, ExternalDestinationID: "ext-disabled-b", Enabled: true, CanPost: true, Capabilities: socialclient.PublishingCapabilities{UploadVideo: true}},
				},
			}},
		})
	}))
	defer catalogServer.Close()
	h.WithSocialClient(socialclient.New(socialclient.Config{BaseURL: catalogServer.URL}))

	count := func(table string) int {
		var n int
		if err := db.DB().QueryRow(`SELECT COUNT(*) FROM ` + table).Scan(&n); err != nil {
			t.Fatalf("count %s: %v", table, err)
		}
		return n
	}
	baseline := map[string]int{
		"jobs": count("jobs"), "tasks": count("tasks"),
		"task_specs": count("task_specs"), "job_delivery_plans": count("job_delivery_plans"),
	}

	r := gin.New()
	h.RegisterRoutes(r, adminAuthFake, m2mJobsAuthFake)
	body := validSubmitJobBody(t, "http-group-disabled-001")
	body.DeliveryPlan = nil
	body.PublishingTarget = &SubmitPublishingTarget{WorkspaceID: 42, Type: "group", GroupID: 88, Platform: "youtube"}
	w := postSubmitJob(t, r, body)
	if w.Code != http.StatusUnprocessableEntity {
		t.Fatalf("disabled group submit: status=%d body=%s", w.Code, w.Body.String())
	}
	var response map[string]interface{}
	if err := json.Unmarshal(w.Body.Bytes(), &response); err != nil {
		t.Fatal(err)
	}
	if response["error"] != "invalid_payload" || response["ok"] != false {
		t.Fatalf("disabled group response = %#v", response)
	}
	message, _ := response["message"].(string)
	if !strings.Contains(message, "group_id=88") || !strings.Contains(message, "instaedit_ext-disabled-b") {
		t.Fatalf("disabled group response lacks group/member context: %#v", response)
	}
	for table, want := range baseline {
		if got := count(table); got != want {
			t.Errorf("%s rows after rejected group = %d, want %d", table, got, want)
		}
	}
}

func TestSubmitPublishingTargetDoesNotLeakIntoWorkerPayload(t *testing.T) {
	req := SubmitJobRequest{
		IdempotencyKey: "target-projection-001",
		Scenes:         []SubmitScene{{Text: "scene", DurationSeconds: 1}},
		PublishingTarget: &SubmitPublishingTarget{
			WorkspaceID: 42, Type: "channel", DestinationID: "instaedit_ext",
		},
	}
	canonical := (&Handlers{}).NormalizeExternalJobSubmission(req)
	if canonical.WorkerPayload == nil {
		t.Fatal("worker payload is nil")
	}
	for _, key := range []string{"publishing_target", "workspace_id", "target_type", "group_id"} {
		if _, ok := canonical.WorkerPayload[key]; ok {
			t.Fatalf("worker payload leaked selector key %q: %#v", key, canonical.WorkerPayload[key])
		}
	}
}

func TestSubmitJobRequestWireDTOIncludesPublishingTarget(t *testing.T) {
	data, err := json.Marshal(SubmitJobRequest{
		IdempotencyKey: "wire-001",
		PublishingTarget: &SubmitPublishingTarget{
			WorkspaceID: 42, Type: "group", GroupID: 7,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(data), "publishing_target") {
		t.Fatalf("wire payload omitted publishing_target: %s", data)
	}
}
