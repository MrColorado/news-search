package api_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/stretchr/testify/assert"
	"go.uber.org/zap"

	"github.com/MrColorado/news-search/api"
	"github.com/MrColorado/news-search/domain"
)

type fakeSearcher struct {
	query   domain.SearchQuery // zero when not called
	results []domain.SearchResult
	err     error
}

func (f *fakeSearcher) Search(_ context.Context, query domain.SearchQuery) ([]domain.SearchResult, error) {
	f.query = query
	return f.results, f.err
}

func TestMain(m *testing.M) {
	gin.SetMode(gin.TestMode)
	os.Exit(m.Run())
}

func TestSearchHandler(t *testing.T) {
	both := []domain.Language{domain.LanguageEN, domain.LanguageFR}
	results := []domain.SearchResult{{
		Title:       "Title",
		URL:         "https://news.test/a",
		Source:      "Source",
		Lang:        domain.LanguageEN,
		PublishedAt: time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC),
		Snippet:     "a <mark>b</mark>",
		Score:       1.5,
	}}
	const resultsJSON = `{"results":[{"title":"Title","url":"https://news.test/a","source":"Source","lang":"en",` +
		`"published_at":"2026-12-01T10:00:00Z","snippet":"a <mark>b</mark>","score":1.5}]}`

	tests := []struct {
		name    string
		target  string
		results []domain.SearchResult
		err     error
		status  int
		query   domain.SearchQuery
		body    string // JSON, checked on success
	}{
		{name: "defaults", target: "/search?q=ai", results: results, status: 200, query: domain.SearchQuery{Text: "ai", Languages: both, Limit: 10}, body: resultsJSON},
		{name: "language and limit", target: "/search?q=ai&lang=fr&limit=50", status: 200, query: domain.SearchQuery{Text: "ai", Languages: []domain.Language{domain.LanguageFR}, Limit: 50}, body: `{"results":[]}`},
		{name: "no query", target: "/search", status: 400},
		{name: "unknown language", target: "/search?q=ai&lang=de", status: 400},
		{name: "zero limit", target: "/search?q=ai&limit=0", status: 400},
		{name: "limit too high", target: "/search?q=ai&limit=51", status: 400},
		{name: "limit not a number", target: "/search?q=ai&limit=abc", status: 400},
		{name: "search fails", target: "/search?q=ai", err: errors.New("secret path"), status: 500, query: domain.SearchQuery{Text: "ai", Languages: both, Limit: 10}},
		{name: "unknown path", target: "/other", status: 404},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			searcher := &fakeSearcher{results: test.results, err: test.err}
			recorder := httptest.NewRecorder()
			router := gin.New()
			api.SetupSearchController(router, searcher, zap.NewNop())

			router.ServeHTTP(recorder, httptest.NewRequestWithContext(t.Context(), http.MethodGet, test.target, nil))

			assert.Equal(t, test.status, recorder.Code)
			assert.Equal(t, test.query, searcher.query)
			assert.NotContains(t, recorder.Body.String(), "secret path")
			if test.body != "" {
				assert.JSONEq(t, test.body, recorder.Body.String())
				assert.Equal(t, "application/json; charset=utf-8", recorder.Header().Get("Content-Type"))
			}
		})
	}
}
