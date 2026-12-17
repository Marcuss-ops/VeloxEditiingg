package pipeline

import (
	"net/http"
	"testing"

	"github.com/gin-gonic/gin"
)

type recordingIntakeRejectionRecorder struct{ categories []string }

func (r *recordingIntakeRejectionRecorder) IncRejected(category string) {
	r.categories = append(r.categories, category)
}

func TestRecordIntakeRejectionUsesBoundedCategories(t *testing.T) {
	recorder := &recordingIntakeRejectionRecorder{}
	h := (&Handlers{}).WithIntakeRejectionRecorder(recorder)
	h.recordIntakeRejection(intakeResponse{Status: http.StatusUnprocessableEntity, Body: gin.H{"error": "invalid_plan_range"}})
	h.recordIntakeRejection(intakeResponse{Status: http.StatusServiceUnavailable, Body: gin.H{"error": "storage_secret_detail"}})
	h.recordIntakeRejection(intakeResponse{Status: http.StatusAccepted, Body: gin.H{"ok": true}})
	want := []string{"invalid_plan_range", "dependency_unavailable"}
	if len(recorder.categories) != len(want) {
		t.Fatalf("categories=%v want %v", recorder.categories, want)
	}
	for i := range want {
		if recorder.categories[i] != want[i] {
			t.Fatalf("categories=%v want %v", recorder.categories, want)
		}
	}
}
