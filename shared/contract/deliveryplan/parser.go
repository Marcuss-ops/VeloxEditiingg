package deliveryplan

import (
	"fmt"
	"strings"
)

// Entry is the canonical per-destination shape. It carries every
// field both consumers care about; each consumer projects to its
// downstream representation (store serialises Metadata → JSON for
// SQLite persistence, enqueue runs the socialclient pre-flight loop
// over ExternalDestinationID).
//
// Consumers iterate the []Entry returned by Parse and do not
// construct Entries themselves. Validation runs in Parse, so the
// downstream projection only sees well-formed entries.
type Entry struct {
	DestinationID         string                 `json:"destination_id"`
	PublicationID         string                 `json:"publication_id,omitempty"`
	Priority              int                    `json:"priority"`
	RetryBudget           int                    `json:"retry_budget"`
	Enabled               bool                   `json:"enabled"`
	ExternalDestinationID string                 `json:"external_destination_id,omitempty"`
	Platform              string                 `json:"platform,omitempty"`
	Metadata              map[string]interface{} `json:"metadata,omitempty"`
}

// EntriesToMaps projects the validated typed contract back to the canonical
// wire shape used by compatibility readers and persistence boundaries.
func EntriesToMaps(entries []Entry) []map[string]interface{} {
	if entries == nil {
		return nil
	}
	out := make([]map[string]interface{}, 0, len(entries))
	for _, entry := range entries {
		item := map[string]interface{}{
			"destination_id": entry.DestinationID,
			"priority":       entry.Priority,
			"retry_budget":   entry.RetryBudget,
			"enabled":        entry.Enabled,
		}
		if entry.PublicationID != "" {
			item["publication_id"] = entry.PublicationID
		}
		if entry.ExternalDestinationID != "" {
			item["external_destination_id"] = entry.ExternalDestinationID
		}
		if entry.Platform != "" {
			item["platform"] = entry.Platform
		}
		if entry.Metadata != nil {
			item["metadata"] = entry.Metadata
		}
		out = append(out, item)
	}
	return out
}

// Parse reads delivery_plan[] from a JSON-decoded payload map and
// applies the canonical shape + validation boundary. Single source
// of truth for both the enqueue-layer pre-flight (validator) and
// the store-layer in-tx parser.
//
// Allowed root shapes for the `delivery_plan` payload field:
//
//   - []map[string]interface{}{ ... }
//   - []interface{}{ map[string]interface{}{ ... } }
//   - map[string]interface{}{ ... }  // single destination
//
// Legacy root shapes (kept for back-compat with pre-canonical-purity
// consumers AND because the finalize-side resolver honors them):
//
//   - delivery_destination_ids / destination_ids: []string
//   - delivery_destination_id / destination_id: string  (single entry)
//
// Rejected (with *ValidationError):
//
//   - delivery_plan absent AND no legacy fallback
//   - delivery_plan present but empty after snapshot
//   - per-entry retry_budget < 0
//   - per-entry enabled == false
//   - per-entry destination_id missing or empty
//   - per-entry destination_id duplicated
//   - per-entry priority < 0
//   - wrong root type (string, int, etc.)
//
// The per-entry visit order (enabled → retry_budget → priority) is
// preserved across both pre-refactor validators and is pinned by the
// DisabledFalsyRetryBudgetTripOrder test below.
func Parse(payload map[string]interface{}) ([]Entry, error) {
	if payload == nil {
		return nil, NewDeliveryTargetRequiredError()
	}

	raw, present := payload["delivery_plan"]
	var entries []Entry
	if present && raw != nil {
		planEntries, perr := parsePlanned(raw)
		if perr != nil {
			return nil, perr
		}
		entries = planEntries
	}

	// Creator-machine nested envelope back-compat:
	//
	// `{"payload": {"delivery_plan": [...]}}`
	//
	// The Creator frontend wraps the entire Job under a nested
	// "payload" envelope that carries `delivery_plan` (and the
	// legacy `delivery_destination_ids`/`delivery_destination_id`
	// aliases inside it). The pre-refactor
	// store.parseDeliveryPlanPayload / enqueue.validateDeliveryPlanRequires
	// happy-path accepted this nested form by inspection of the
	// inner map. After the shared extraction, the canonical
	// `delivery_plan` key is at the TOP of the wire map for the
	// typed SubmitJob path; for the Creator-flow path we MUST
	// ALSO honour the nested envelope or every Creator-push
	// preflight (validateDeliveryPlanRequires + parseDeliveryPlanPayload)
	// regresses with the canonical "explicit delivery plan required"
	// rejection — the regression the cross-module refactor surfaced
	// via `TestSubmitJobE2E_SuccessAndReplay` (delivery_plan nested under
	// payload at the creator-machine layer) and the calendar
	// e2e suite which exercises the same nested form through
	// creatorflow.ResolveCompletedPayload.
	if len(entries) == 0 {
		if nested, ok := payload["payload"].(map[string]interface{}); ok {
			if raw, ok := nested["delivery_plan"]; ok && raw != nil {
				planEntries, perr := parsePlanned(raw)
				if perr != nil {
					return nil, perr
				}
				entries = planEntries
			}
		}
	}

	if len(entries) == 0 {
		ids, lerr := extractLegacyDestinationIDs(payload)
		if lerr != nil {
			return nil, lerr
		}
		// Legacy fallback at the nested level too (Creator-flow path
		// sometimes sends `payload.delivery_destination_ids`).
		if len(ids) == 0 {
			if nested, ok := payload["payload"].(map[string]interface{}); ok {
				ids, lerr = extractLegacyDestinationIDs(nested)
				if lerr != nil {
					return nil, lerr
				}
			}
		}
		for i, id := range ids {
			entries = append(entries, Entry{
				DestinationID: id,
				Priority:      i,
				RetryBudget:   LegacyDestinationIDsRetryBudget,
				Enabled:       true,
			})
		}
	}

	if len(entries) == 0 {
		return nil, NewDeliveryTargetRequiredError()
	}

	// Duplicate detection + id-trim pass (parity with both pre-refactor
	// validators: id-trim happens BEFORE dedupe so a trimmed id match
	// still triggers the duplicate alert).
	seen := make(map[string]struct{}, len(entries))
	for i := range entries {
		id := strings.TrimSpace(entries[i].DestinationID)
		if id == "" {
			return nil, NewValidationError(
				fmt.Sprintf("delivery_plan.%d.destination_id", i),
				"is required",
			)
		}
		key := entries[i].PublicationID + "\x00" + id
		if _, dup := seen[key]; dup {
			return nil, NewValidationError(
				fmt.Sprintf("delivery_plan.%d.destination_id", i),
				fmt.Sprintf("duplicate destination_id %q", id),
			)
		}
		seen[key] = struct{}{}
		entries[i].DestinationID = id
	}
	return entries, nil
}

// parsePlanned walks the `delivery_plan` root through its permitted
// shape variants. Returns the typed rejection matching the
// pre-refactor enqueue/store validators verbatim so the existing
// substring pin tests stay green.
func parsePlanned(raw interface{}) ([]Entry, error) {
	switch v := raw.(type) {
	case []interface{}:
		out := make([]Entry, 0, len(v))
		for i, item := range v {
			m, ok := item.(map[string]interface{})
			if !ok {
				return nil, NewValidationError(
					fmt.Sprintf("delivery_plan.%d", i),
					"must be an object",
				)
			}
			e, err := entryFromMap(m, i)
			if err != nil {
				return nil, err
			}
			out = append(out, e)
		}
		return out, nil
	case []map[string]interface{}:
		out := make([]Entry, 0, len(v))
		for i, m := range v {
			e, err := entryFromMap(m, i)
			if err != nil {
				return nil, err
			}
			out = append(out, e)
		}
		return out, nil
	case map[string]interface{}:
		e, err := entryFromMap(v, 0)
		if err != nil {
			return nil, err
		}
		return []Entry{e}, nil
	default:
		return nil, NewValidationError(
			"delivery_plan",
			"must be an object or array of objects",
		)
	}
}

// entryFromMap applies per-entry validation. Returns the Entry +
// the FIRST violation it observed. Visit order is
//
//	enabled (fail-fast) → retry_budget → priority
//
// (this matches the post-residuo-5 validator order; enabled before
// retry_budget so a disabled entry never silently lets a malformed
// retry_budget slip through).
func entryFromMap(m map[string]interface{}, index int) (Entry, error) {
	s := shapeFromMap(m)
	metadata, err := mergeDirectRoutingFields(m, s.Metadata, index)
	if err != nil {
		return s, err
	}
	s.Metadata = metadata
	if _, supplied := m["retry_budget"]; !supplied {
		s.RetryBudget = DefaultDeliveryRetryBudget
	}
	if !s.Enabled {
		return s, NewValidationError(
			fmt.Sprintf("delivery_plan.%d", index),
			"is disabled; omit it instead of creating a non-routable plan",
		)
	}
	if s.RetryBudget < 0 {
		return s, NewValidationError(
			FieldPath(index, "retry_budget"),
			fmt.Sprintf("must be >= 0 (got %d)", s.RetryBudget),
		)
	}
	if s.Priority < 0 {
		return s, NewValidationError(
			FieldPath(index, "priority"),
			fmt.Sprintf("must be >= 0 (got %d)", s.Priority),
		)
	}
	if err := validateRoutingMetadata(s.Metadata, index); err != nil {
		return s, err
	}
	return s, nil
}

func mergeDirectRoutingFields(m map[string]interface{}, metadata map[string]interface{}, index int) (map[string]interface{}, error) {
	if m == nil {
		return metadata, nil
	}
	for _, key := range []string{"folder_id", "subfolder_name", "filename"} {
		raw, supplied := m[key]
		if !supplied || raw == nil {
			continue
		}
		value, ok := raw.(string)
		if !ok {
			return metadata, NewValidationError(FieldPath(index, key), "must be a string")
		}
		if metadata == nil {
			metadata = make(map[string]interface{}, 3)
		}
		if existing, exists := metadata[key]; exists {
			existingString, stringValue := existing.(string)
			if !stringValue || existingString != value {
				return metadata, NewValidationError(FieldPath(index, key), "conflicts with metadata."+key)
			}
		}
		metadata[key] = value
	}
	return metadata, nil
}

// validateRoutingMetadata keeps the optional Drive routing fields in the
// persisted per-job plan safe and predictable. The generic metadata map is
// retained for provider-specific publication metadata, but credentials must
// stay in destination configuration and path components must never be
// interpreted as filesystem paths.
func validateRoutingMetadata(metadata map[string]interface{}, index int) error {
	if len(metadata) == 0 {
		return nil
	}
	for _, key := range []string{"folder_id", "subfolder_name", "filename"} {
		raw, exists := metadata[key]
		if !exists {
			continue
		}
		value, ok := raw.(string)
		if !ok {
			return NewValidationError(FieldPath(index, "metadata."+key), "must be a string")
		}
		value = strings.TrimSpace(value)
		if value == "" {
			return NewValidationError(FieldPath(index, "metadata."+key), "must not be empty")
		}
		if len(value) > 512 || strings.IndexFunc(value, func(r rune) bool { return r < 0x20 || r == 0x7f }) >= 0 {
			return NewValidationError(FieldPath(index, "metadata."+key), "has invalid length or control characters")
		}
		if key != "folder_id" && strings.ContainsAny(value, `/\\`) {
			return NewValidationError(FieldPath(index, "metadata."+key), "must be a name, not a path")
		}
	}
	if containsProviderCredential(metadata) {
		return NewValidationError(FieldPath(index, "metadata"), "provider credentials must be configured on the destination")
	}
	return nil
}

func containsProviderCredential(value interface{}) bool {
	switch v := value.(type) {
	case map[string]interface{}:
		for key, child := range v {
			normalized := strings.ToLower(strings.NewReplacer("_", "", "-", "", ".", "").Replace(key))
			if strings.Contains(normalized, "token") || strings.Contains(normalized, "secret") ||
				strings.Contains(normalized, "password") || strings.Contains(normalized, "privatekey") ||
				strings.Contains(normalized, "apikey") || strings.Contains(normalized, "authorization") {
				return true
			}
			if containsProviderCredential(child) {
				return true
			}
		}
	case []interface{}:
		for _, child := range v {
			if containsProviderCredential(child) {
				return true
			}
		}
	}
	return false
}

// shapeFromMap reads the per-entry keys. Returns Entry with no
// validation applied; call entryFromMap for the typed surface.
//
// Back-compat: the canonical `external_destination_id` JSON key
// (Residuo 4 rename) is the primary contract. The legacy
// `social_destination_id` payload key is still honored for
// pre-rename operator payloads — both keys funnel into the same
// canonical ExternalDestinationID slot via firstStringField's
// fallback.
func shapeFromMap(m map[string]interface{}) Entry {
	externalDestID := firstStringField(m, "external_destination_id", "social_destination_id")
	return Entry{
		DestinationID:         firstStringField(m, "destination_id", "id"),
		PublicationID:         firstStringField(m, "publication_id"),
		Priority:              intFromAny(m["priority"]),
		RetryBudget:           intFromAny(m["retry_budget"]),
		Enabled:               boolFromAny(m["enabled"], true),
		ExternalDestinationID: externalDestID,
		Platform:              firstStringField(m, "platform"),
		Metadata:              metadataFromMap(m),
	}
}

// metadataFromMap preserves the wire-shape `metadata` map so the
// store layer can JSON-marshal it to SQLite downstream. Returns
// nil when the field is absent / nil; the store consumer translates
// nil to "{}" on the persistence side via parseDeliveryPlanPayload.
func metadataFromMap(m map[string]interface{}) map[string]interface{} {
	if v, ok := m["metadata"]; ok {
		if mm, ok := v.(map[string]interface{}); ok {
			cloned := make(map[string]interface{}, len(mm))
			for key, value := range mm {
				cloned[key] = value
			}
			return cloned
		}
	}
	return nil
}

// extractLegacyDestinationIDs walks the same resolver order as the
// pre-refactor store.deliveryDestinationIDs + enqueue side:
//
//	delivery_destination_ids → destination_ids →
//	delivery_destination_id → destination_id
//
// All four keys honour TrimSpace on the value; non-string entries
// are rejected with the bracket-notation index path so the
// pre-refactor substring pins stay green.
func extractLegacyDestinationIDs(payload map[string]interface{}) ([]string, error) {
	for _, key := range []string{"delivery_destination_ids", "destination_ids"} {
		raw, exists := payload[key]
		if !exists || raw == nil {
			continue
		}
		switch v := raw.(type) {
		case []string:
			out := make([]string, 0, len(v))
			for i, s := range v {
				trimmed := strings.TrimSpace(s)
				if trimmed == "" {
					return nil, NewValidationError(
						fmt.Sprintf("%s[%d]", key, i),
						"destination id is empty",
					)
				}
				out = append(out, trimmed)
			}
			return out, nil
		case []interface{}:
			out := make([]string, 0, len(v))
			for i, item := range v {
				s, ok := item.(string)
				if !ok {
					return nil, NewValidationError(
						fmt.Sprintf("%s[%d]", key, i),
						"must be a non-empty string",
					)
				}
				trimmed := strings.TrimSpace(s)
				if trimmed == "" {
					return nil, NewValidationError(
						fmt.Sprintf("%s[%d]", key, i),
						"destination id is empty",
					)
				}
				out = append(out, trimmed)
			}
			return out, nil
		default:
			return nil, NewValidationError(
				key,
				"must be an array of strings",
			)
		}
	}
	if id := firstStringField(payload, "delivery_destination_id", "destination_id"); id != "" {
		return []string{strings.TrimSpace(id)}, nil
	}
	return nil, nil
}

// firstStringField is the tolerant reader used by shapeFromMap +
// extractLegacyDestinationIDs. Returns the FIRST non-empty string
// under any of the supplied keys.
func firstStringField(m map[string]interface{}, keys ...string) string {
	for _, k := range keys {
		if v, ok := m[k].(string); ok {
			return v
		}
	}
	return ""
}

// intFromAny is the JSON-tolerant int reader used by shapeFromMap.
// Accepts every numeric Go type + float64 (JSON decoding emits
// numbers as float64). Unknown / non-numeric types collapse to 0
// so the subsequent enabled → retry_budget → priority visit
// produces a typed, debuggable rejection rather than a runtime
// panic on a type-switch inside the JSON map.
func intFromAny(v interface{}) int {
	switch x := v.(type) {
	case int:
		return x
	case int8:
		return int(x)
	case int16:
		return int(x)
	case int32:
		return int(x)
	case int64:
		return int(x)
	case uint:
		return int(x)
	case uint8:
		return int(x)
	case uint16:
		return int(x)
	case uint32:
		return int(x)
	case uint64:
		return int(x)
	case float32:
		return int(x)
	case float64:
		return int(x)
	default:
		return 0
	}
}

// boolFromAny is the JSON-tolerant bool reader used by shapeFromMap.
// Returns the explicit bool when present, fallback otherwise. The
// fallback default (true on missing key) is the operator intent: an
// omitted `enabled` flag means "this entry is routable".
func boolFromAny(v interface{}, fallback bool) bool {
	if b, ok := v.(bool); ok {
		return b
	}
	return fallback
}
