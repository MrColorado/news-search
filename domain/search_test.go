package domain_test

import (
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/MrColorado/news-search/domain"
)

func TestNewSearchQuery(t *testing.T) {
	both := []domain.Language{domain.LanguageEN, domain.LanguageFR}
	tests := []struct {
		name      string
		text      string
		lang      domain.Language
		limit     int
		languages []domain.Language // nil when rejected
	}{
		{name: "one language", text: "ai", lang: domain.LanguageFR, limit: 10, languages: []domain.Language{domain.LanguageFR}},
		{name: "both", text: "ai", limit: domain.MaxSearchLimit, languages: both},
		{name: "empty text", text: "", limit: 10},
		{name: "blank text", text: "   ", limit: 10},
		{name: "longest text", text: strings.Repeat("é", domain.MaxQueryLength), lang: domain.LanguageFR, limit: 10, languages: []domain.Language{domain.LanguageFR}},
		{name: "text too long", text: strings.Repeat("a", domain.MaxQueryLength+1), limit: 10},
		{name: "unknown language", text: "ai", lang: "de", limit: 10},
		{name: "zero limit", text: "ai", limit: 0},
		{name: "limit too high", text: "ai", limit: 51},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			query, err := domain.NewSearchQuery(test.text, test.lang, test.limit)
			if test.languages == nil {
				require.ErrorIs(t, err, domain.ErrInvalidQuery)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, domain.SearchQuery{Text: test.text, Languages: test.languages, Limit: test.limit}, query)
		})
	}
}

func TestFreshness(t *testing.T) {
	tests := []struct {
		age  time.Duration
		want float64
	}{
		{age: -time.Hour, want: 1},
		{age: 0, want: 1},
		{age: 48 * time.Hour, want: 0.75},
		{age: 96 * time.Hour, want: 0.625},
		{age: 10000 * time.Hour, want: 0.5},
	}
	for _, test := range tests {
		assert.InDelta(t, test.want, domain.Freshness(test.age), 1e-9, "age %s", test.age)
	}
}

func TestResumeAfter(t *testing.T) {
	created := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	position := domain.StreamPosition{StreamCreated: created, Sequence: 42}

	assert.Equal(t, uint64(42), position.ResumeAfter(created))
	assert.Zero(t, position.ResumeAfter(created.Add(time.Second)), "another stream")
	assert.Zero(t, domain.StreamPosition{}.ResumeAfter(created), "no position")
}

func TestArticleFallbacks(t *testing.T) {
	published := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	fetched := published.Add(time.Hour)

	complete := domain.Article{Summary: "summary", Text: "text", PublishedAt: published, FetchedAt: fetched}
	assert.Equal(t, "text", complete.Body())
	assert.Equal(t, published, complete.Date())

	partial := domain.Article{Summary: "summary", FetchedAt: fetched}
	assert.Equal(t, "summary", partial.Body())
	assert.Equal(t, fetched, partial.Date())

	// Feed dates that cannot be true.
	for _, wrong := range []time.Time{fetched.Add(time.Hour), time.Date(1500, 1, 1, 0, 0, 0, 0, time.UTC)} {
		article := domain.Article{PublishedAt: wrong, FetchedAt: fetched}
		assert.Equal(t, fetched, article.Date(), "published %s", wrong)
	}
}
