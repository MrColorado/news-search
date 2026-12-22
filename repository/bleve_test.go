package repository_test

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/MrColorado/news-search/domain"
	"github.com/MrColorado/news-search/internal/testutil"
	"github.com/MrColorado/news-search/repository"
)

func newIndex(t *testing.T, articles ...domain.Article) *repository.Bleve {
	t.Helper()
	index := repository.NewBleve(testutil.BleveIndex(t, repository.IndexMapping()))
	require.NoError(t, index.Upsert(t.Context(), articles, domain.StreamPosition{}))
	return index
}

func byFreshness(now time.Time) repository.ScoreFunc {
	return func(publishedAt time.Time, relevance float64) float64 {
		return relevance * domain.Freshness(now.Sub(publishedAt))
	}
}

func search(t *testing.T, index *repository.Bleve, text string, lang domain.Language, limit int) []domain.SearchResult {
	t.Helper()
	query, err := domain.NewSearchQuery(text, lang, limit)
	require.NoError(t, err)
	results, err := index.Search(t.Context(), query, byFreshness(time.Now()))
	require.NoError(t, err)
	return results
}

func TestSearch(t *testing.T) {
	now := time.Now().Truncate(time.Second)
	article := func(id string, lang domain.Language, title string, text string, age time.Duration) domain.Article {
		return domain.Article{ID: id, URL: "https://news.test/" + id, Title: title, Text: text, Lang: lang, PublishedAt: now.Add(-age), FetchedAt: now}
	}
	index := newIndex(t,
		article("en-election", domain.LanguageEN, "Vote", "The election takes place on Sunday.", 0),
		article("fr-election", domain.LanguageFR, "Scrutin", "Les élections ont lieu dimanche.", 0),
		article("title-match", domain.LanguageEN, "Volcano", "Smoke over the island.", 0),
		article("text-match", domain.LanguageEN, "Island", "Smoke over the volcano.", 0),
		article("en-football", domain.LanguageEN, "Cup", "A football final.", 0),
		article("fr-football", domain.LanguageFR, "Coupe", "Une finale de football.", 0),
		article("old-storm", domain.LanguageEN, "Weather", "A storm hits the coast.", 10*24*time.Hour),
		article("fr-the", domain.LanguageFR, "The Legend", "Un jeu.", 0),
		article("en-de", domain.LanguageEN, "Talks", "A de-escalation plan.", 0),
		article("new-storm", domain.LanguageEN, "Weather", "A storm hits the coast.", 0),
	)

	tests := []struct {
		name  string
		text  string
		lang  domain.Language
		limit int
		want  []string
	}{
		{name: "english stemming", text: "elections", lang: domain.LanguageEN, want: []string{"en-election"}},
		{name: "french stemming", text: "élection", lang: domain.LanguageFR, want: []string{"fr-election"}},
		{name: "title before text", text: "volcano", lang: domain.LanguageEN, want: []string{"title-match", "text-match"}},
		{name: "every language", text: "football", want: []string{"en-football", "fr-football"}},
		{name: "one language", text: "football", lang: domain.LanguageFR, want: []string{"fr-football"}},
		{name: "recent first", text: "storm", want: []string{"new-storm", "old-storm"}},
		{name: "limit", text: "storm", limit: 1, want: []string{"new-storm"}},
		{name: "english stop word", text: "the", lang: domain.LanguageEN},
		{name: "french stop words", text: "de la", lang: domain.LanguageFR},
		{name: "english stop word, every language", text: "the"},
		{name: "french stop words, every language", text: "de la"},
		{name: "stop word of one language only", text: "the volcano", want: []string{"title-match", "text-match"}},
		{name: "plus signs", text: "c++"},
		{name: "unclosed quote", text: `"a -b`},
		{name: "field syntax", text: "title:x"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			limit := test.limit
			if limit == 0 {
				limit = domain.DefaultSearchLimit
			}
			var got []string
			for _, result := range search(t, index, test.text, test.lang, limit) {
				got = append(got, filepath.Base(result.URL))
			}
			// The order between languages is not part of the contract.
			if test.name == "every language" {
				assert.ElementsMatch(t, test.want, got)
				return
			}
			assert.Equal(t, test.want, got)
		})
	}
}

func TestSearchResult(t *testing.T) {
	published := time.Date(2026, 12, 1, 10, 30, 15, 0, time.UTC)
	article := domain.Article{
		ID:          "a",
		URL:         "https://news.test/a",
		Title:       "Comet",
		Text:        "A <script>alert(1)</script> asteroid was seen.",
		Source:      "Space News",
		Lang:        domain.LanguageEN,
		PublishedAt: published,
		FetchedAt:   published.Add(time.Minute),
	}
	index := newIndex(t, article)

	var scored time.Time
	query, err := domain.NewSearchQuery("asteroid", "", domain.DefaultSearchLimit)
	require.NoError(t, err)
	results, err := index.Search(t.Context(), query, func(publishedAt time.Time, _ float64) float64 {
		scored = publishedAt
		return 42
	})
	require.NoError(t, err)

	require.Len(t, results, 1)
	result := results[0]
	assert.Equal(t, article.Title, result.Title)
	assert.Equal(t, article.URL, result.URL)
	assert.Equal(t, article.Source, result.Source)
	assert.Equal(t, article.Lang, result.Lang)
	assert.WithinDuration(t, published, result.PublishedAt, 0)
	assert.WithinDuration(t, published, scored, 0)
	assert.InDelta(t, 42, result.Score, 1e-9)
	assert.Contains(t, result.Snippet, "<mark>asteroid</mark>")
	assert.Contains(t, result.Snippet, "&lt;script&gt;")
	assert.NotContains(t, result.Snippet, "<script>")

	titleOnly := search(t, index, "comet", "", domain.DefaultSearchLimit)
	require.Len(t, titleOnly, 1)
	assert.Contains(t, titleOnly[0].Snippet, "asteroid was seen")
}

func TestUpsert(t *testing.T) {
	ctx := t.Context()
	article := domain.Article{ID: "a", Title: "Glacier", Lang: domain.LanguageEN, PublishedAt: time.Now(), FetchedAt: time.Now()}
	index := newIndex(t, article)

	article.Title = "Glacier retreat"
	// A publication date no index can hold must not block the batch.
	farFuture := domain.Article{ID: "b", Title: "Desert", Lang: domain.LanguageEN, PublishedAt: time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC), FetchedAt: time.Now()}
	require.NoError(t, index.Upsert(ctx, []domain.Article{article, farFuture}, domain.StreamPosition{Sequence: 2}))

	results := search(t, index, "glacier", "", domain.DefaultSearchLimit)
	require.Len(t, results, 1)
	assert.Equal(t, "Glacier retreat", results[0].Title)
	assert.Len(t, search(t, index, "desert", "", domain.DefaultSearchLimit), 1)

	require.NoError(t, index.Upsert(ctx, nil, domain.StreamPosition{Sequence: 3}))
	position, err := index.Position(ctx)
	require.NoError(t, err)
	assert.Equal(t, uint64(3), position.Sequence)
}

func TestOpenBleve(t *testing.T) {
	ctx := t.Context()
	path := filepath.Join(t.TempDir(), "index.bleve")
	written := domain.StreamPosition{StreamCreated: time.Date(2026, 12, 1, 10, 0, 0, 123456789, time.UTC), Sequence: 7}

	index, err := repository.OpenBleve(path)
	require.NoError(t, err)
	_, err = index.Position(ctx)
	require.ErrorIs(t, err, domain.ErrNoPosition)
	article := domain.Article{ID: "a", Title: "Glacier", Lang: domain.LanguageEN, PublishedAt: time.Now(), FetchedAt: time.Now()}
	require.NoError(t, index.Upsert(ctx, []domain.Article{article}, written))
	require.NoError(t, index.Close())

	index, err = repository.OpenBleve(path)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, index.Close()) })
	require.NoError(t, index.Check(ctx))
	position, err := index.Position(ctx)
	require.NoError(t, err)
	assert.Equal(t, written.Sequence, position.Sequence)
	assert.True(t, written.StreamCreated.Equal(position.StreamCreated))
	assert.Len(t, search(t, index, "glacier", "", domain.DefaultSearchLimit), 1)
}
