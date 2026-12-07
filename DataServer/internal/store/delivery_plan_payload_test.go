package store

import (
	"encoding/json"
	"testing"
)

func TestParseDeliveryPlanPayloadExplicit(t *testing.T) {
	t.Parallel()
	plan, err := parseDeliveryPlanPayload(map[string]interface{}{
		"delivery_plan": []interface{}{
			map[string]interface{}{
				"destination_id": "destination-main",
				"priority":       3.0,
				"retry_budget":   7.0,
			},
		},
	})
	if err != nil {
		t.Fatalf("parse delivery plan: %v", err)
	}
	if len(plan) != 1 {
		t.Fatalf("plan length = %d, want 1", len(plan))
	}
	if plan[0].DestinationID != "destination-main" || plan[0].Priority != 3 || plan[0].RetryBudget != 7 {
		t.Fatalf("unexpected plan: %#v", plan)
	}
}

// A social delivery plan carries one entry per channel, each with its own
// metadata snapshot. This is the shape the Producer sends for a multi-channel
// publication, and the at-rest projection must keep every field: the delivery
// provider later reads title/privacy from this column, not from the payload.
func TestParseDeliveryPlanPayloadKeepsPerDestinationSocialMetadata(t *testing.T) {
	t.Parallel()
	plan, err := parseDeliveryPlanPayload(map[string]interface{}{
		"delivery_plan": []interface{}{
			map[string]interface{}{
				"destination_id": "extdst_storie",
				"priority":       1.0,
				"retry_budget":   3.0,
				"metadata": map[string]interface{}{
					"title":   "La storia di Roma",
					"privacy": "public",
					"tags":    []interface{}{"storia", "roma"},
				},
			},
			map[string]interface{}{
				"destination_id": "extdst_documentari",
				"priority":       2.0,
				"retry_budget":   3.0,
				"metadata":       map[string]interface{}{"title": "La storia di Roma", "privacy": "private"},
			},
		},
	})
	if err != nil {
		t.Fatalf("parse delivery plan: %v", err)
	}
	if len(plan) != 2 {
		t.Fatalf("plan length = %d, want one entry per destination", len(plan))
	}
	if plan[0].DestinationID != "extdst_storie" || plan[1].DestinationID != "extdst_documentari" {
		t.Fatalf("unexpected destinations: %#v", plan)
	}
	var first map[string]interface{}
	if err := json.Unmarshal([]byte(plan[0].MetadataJSON), &first); err != nil {
		t.Fatalf("decode first metadata: %v", err)
	}
	if first["title"] != "La storia di Roma" || first["privacy"] != "public" {
		t.Fatalf("first metadata = %#v", first)
	}
	tags, ok := first["tags"].([]interface{})
	if !ok || len(tags) != 2 || tags[0] != "storia" {
		t.Fatalf("first metadata tags = %#v", first["tags"])
	}
	var second map[string]interface{}
	if err := json.Unmarshal([]byte(plan[1].MetadataJSON), &second); err != nil {
		t.Fatalf("decode second metadata: %v", err)
	}
	if second["privacy"] != "private" {
		t.Fatalf("second metadata = %#v, want its own snapshot", second)
	}
	if plan[1].MetadataJSON == plan[0].MetadataJSON {
		t.Fatal("two destinations share one metadata snapshot")
	}
}

func TestParseDeliveryPlanPayloadAliases(t *testing.T) {
	t.Parallel()
	plan, err := parseDeliveryPlanPayload(map[string]interface{}{
		"delivery_destination_ids": []interface{}{"drive-main", "video-main"},
	})
	if err != nil {
		t.Fatalf("parse delivery plan: %v", err)
	}
	if len(plan) != 2 {
		t.Fatalf("plan length = %d, want 2", len(plan))
	}
	if plan[0].Priority != 0 || plan[1].Priority != 1 {
		t.Fatalf("unexpected priorities: %#v", plan)
	}
	if plan[0].RetryBudget != 5 || plan[1].RetryBudget != 5 {
		t.Fatalf("unexpected retry budgets: %#v", plan)
	}
}
