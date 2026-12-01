package deliveryplan

import (
	"encoding/json"
	"fmt"
)

// IsRenderOnlyJSON reads the persisted delivery opt-out contract. A missing
// field means the job still requires an explicit delivery plan; a present
// field must be a JSON boolean so malformed state cannot silently opt out.
func IsRenderOnlyJSON(raw []byte) (bool, error) {
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(raw, &envelope); err != nil {
		return false, err
	}
	value, ok := envelope["render_only"]
	if !ok {
		return false, nil
	}
	var renderOnly bool
	if err := json.Unmarshal(value, &renderOnly); err != nil {
		return false, fmt.Errorf("render_only must be a boolean: %w", err)
	}
	return renderOnly, nil
}
