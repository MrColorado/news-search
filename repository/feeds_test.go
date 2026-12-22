package repository_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/MrColorado/news-search/domain"
	"github.com/MrColorado/news-search/repository"
)

func TestLoadFeeds(t *testing.T) {
	const valid = `feeds:
  - { name: "Le Monde", lang: fr, url: "https://www.lemonde.fr/rss/une.xml" }
  - { name: "BBC", lang: en, url: "https://feeds.bbci.co.uk/news/rss.xml", interval: 10m }
`

	write := func(t *testing.T, content string) string {
		path := filepath.Join(t.TempDir(), "feeds.yaml")
		require.NoError(t, os.WriteFile(path, []byte(content), 0o600))
		return path
	}

	t.Run("valid file", func(t *testing.T) {
		feeds, err := repository.LoadFeeds(write(t, valid))

		require.NoError(t, err)
		require.Len(t, feeds, 2)
		assert.Equal(t, "Le Monde", feeds[0].Name)
		assert.Equal(t, domain.LanguageFR, feeds[0].Lang)
		assert.Equal(t, 5*time.Minute, feeds[0].Interval)
		assert.Equal(t, 10*time.Minute, feeds[1].Interval)
	})

	t.Run("repository feed list", func(t *testing.T) {
		feeds, err := repository.LoadFeeds("../feeds.yaml")

		require.NoError(t, err)
		assert.NotEmpty(t, feeds)
	})

	rejected := []struct {
		name    string
		path    string
		content string
		wantErr string
	}{
		{name: "missing file", path: "nowhere.yaml", wantErr: "nowhere.yaml"},
		{
			name:    "unknown field",
			content: `feeds: [{ name: a, langue: fr, url: "https://example.com/rss" }]`,
			wantErr: "langue",
		},
		{name: "empty list", content: `feeds: []`, wantErr: "no feed"},
		{
			name: "same URL twice",
			content: `feeds:
  - { name: a, lang: fr, url: "https://example.com/rss" }
  - { name: b, lang: fr, url: "https://example.com/rss" }`,
			wantErr: "same URL",
		},
		{
			name:    "invalid feed",
			content: `feeds: [{ name: Broken, lang: de, url: "https://example.com/rss" }]`,
			wantErr: "Broken",
		},
	}

	for _, tt := range rejected {
		t.Run(tt.name, func(t *testing.T) {
			path := tt.path
			if path == "" {
				path = write(t, tt.content)
			}

			_, err := repository.LoadFeeds(path)

			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}
