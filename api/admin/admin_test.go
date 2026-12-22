package admin_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"

	"github.com/MrColorado/news-search/api/admin"
)

func TestHandler(t *testing.T) {
	up := func(context.Context) error { return nil }
	down := func(context.Context) error { return errors.New("connection refused") }

	tests := []struct {
		name       string
		path       string
		valkey     admin.Check
		wantStatus int
		wantBody   string
	}{
		{name: "alive", path: "/healthz", valkey: down, wantStatus: http.StatusOK},
		{name: "ready", path: "/readyz", valkey: up, wantStatus: http.StatusOK},
		{name: "not ready", path: "/readyz", valkey: down, wantStatus: http.StatusServiceUnavailable, wantBody: "valkey: connection refused"},
		{name: "metrics", path: "/metrics", valkey: up, wantStatus: http.StatusOK},
		{name: "pprof", path: "/debug/pprof/", valkey: up, wantStatus: http.StatusOK},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			handler := admin.NewHandler(prometheus.NewRegistry(), map[string]admin.Check{"valkey": tt.valkey})
			recorder := httptest.NewRecorder()

			handler.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, tt.path, nil))

			assert.Equal(t, tt.wantStatus, recorder.Code)
			assert.Contains(t, recorder.Body.String(), tt.wantBody)
		})
	}
}
