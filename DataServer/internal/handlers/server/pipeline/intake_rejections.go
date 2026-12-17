package pipeline

import "net/http"

func (h *Handlers) recordIntakeRejection(out intakeResponse) {
	if h == nil || h.intakeRejectionRecorder == nil || out.Status < http.StatusBadRequest {
		return
	}
	category := "other"
	if out.Status == http.StatusBadRequest {
		category = "bad_request"
	} else if out.Status == http.StatusConflict {
		category = "conflict"
	} else if out.Status == http.StatusTooManyRequests {
		category = "rate_limited"
	} else if out.Status == http.StatusServiceUnavailable || out.Status >= http.StatusInternalServerError {
		category = "dependency_unavailable"
	} else if out.Status == http.StatusUnprocessableEntity {
		if code, ok := out.Body["error"].(string); ok {
			switch code {
			case "invalid_assets":
				category = "invalid_assets"
			case "invalid_plan_range":
				category = "invalid_plan_range"
			default:
				category = "request_validation"
			}
		} else {
			category = "request_validation"
		}
	}
	h.intakeRejectionRecorder.IncRejected(category)
}
