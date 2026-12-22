package service

import (
	"context"
	"time"

	"github.com/MrColorado/news-search/domain"
)

type SearchIndex interface {
	Search(ctx context.Context, query domain.SearchQuery, score func(publishedAt time.Time, relevance float64) float64) ([]domain.SearchResult, error)
}

// SearchService is what the API needs to answer a search.
type SearchService interface {
	Search(ctx context.Context, query domain.SearchQuery) ([]domain.SearchResult, error)
}

// Search ranks the matches by relevance and freshness.
type Search struct {
	index SearchIndex
	now   func() time.Time
}

func NewSearch(index SearchIndex, now func() time.Time) *Search {
	return &Search{index: index, now: now}
}

func (s *Search) Search(ctx context.Context, query domain.SearchQuery) ([]domain.SearchResult, error) {
	now := s.now()
	return s.index.Search(ctx, query, func(publishedAt time.Time, relevance float64) float64 {
		return relevance * domain.Freshness(now.Sub(publishedAt))
	})
}
