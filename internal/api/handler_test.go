package api

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestGetJob_InvalidID(t *testing.T) {
	t.Run("bad-request", func(t *testing.T) {
		req := httptest.NewRequest(http.MethodGet, "/jobs/abc", nil)
		req.SetPathValue("id", "abc")

		rec := httptest.NewRecorder()
		h := Handler{}
		h.GetJob(rec, req)

		if rec.Code != http.StatusBadRequest {
			t.Errorf("Expected Bad Request status, got: %v", rec.Code)
		}
	})
}
