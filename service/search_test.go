package service

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/MrColorado/news-search/domain"
)

type fakeSearchIndex struct {
	score   float64
	results []domain.SearchResult
	now     time.Time
}

func (f *fakeSearchIndex) Search(_ context.Context, _ domain.SearchQuery, score func(time.Time, float64) float64) ([]domain.SearchResult, error) {
	f.score = score(f.now.Add(-48*time.Hour), 2)
	return f.results, nil
}

func TestSearchAppliesFreshness(t *testing.T) {
	now := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	index := &fakeSearchIndex{now: now, results: []domain.SearchResult{{Title: "a"}}}
	search := NewSearch(index, func() time.Time { return now })

	results, err := search.Search(t.Context(), domain.SearchQuery{Text: "a"})

	require.NoError(t, err)
	assert.Equal(t, index.results, results)
	assert.InDelta(t, 1.5, index.score, 1e-9)
}
