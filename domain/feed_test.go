package domain_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/MrColorado/news-search/domain"
)

func TestNewFeed(t *testing.T) {
	const leMonde = "https://www.lemonde.fr/rss/une.xml"

	tests := []struct {
		name         string
		feedName     string
		url          string
		lang         domain.Language
		interval     time.Duration
		wantID       string
		wantInterval time.Duration
		wantSiteID   uint32
		wantErr      bool
	}{
		{
			name:         "defaults",
			feedName:     "Le Monde",
			url:          leMonde,
			lang:         domain.LanguageFR,
			wantID:       "25c31057212aad17",
			wantInterval: 5 * time.Minute,
			wantSiteID:   2540546107,
		},
		{
			name:         "site ID of the registrable domain",
			feedName:     "Le Parisien",
			url:          "https://feeds.leparisien.fr/leparisien/rss",
			lang:         domain.LanguageFR,
			interval:     10 * time.Minute,
			wantID:       "",
			wantInterval: 10 * time.Minute,
			wantSiteID:   488291143,
		},
		{name: "empty name", url: leMonde, lang: domain.LanguageFR, wantErr: true},
		{name: "unsupported scheme", feedName: "a", url: "ftp://example.com/rss", lang: domain.LanguageEN, wantErr: true},
		{name: "not a URL", feedName: "a", url: "not a url", lang: domain.LanguageEN, wantErr: true},
		{name: "no registrable domain", feedName: "a", url: "http://localhost/rss", lang: domain.LanguageEN, wantErr: true},
		{name: "unsupported language", feedName: "a", url: leMonde, lang: "de", wantErr: true},
		{name: "negative interval", feedName: "a", url: leMonde, lang: domain.LanguageFR, interval: -time.Second, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			feed, err := domain.NewFeed(tt.feedName, tt.url, tt.lang, tt.interval)

			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			if tt.wantID != "" {
				assert.Equal(t, tt.wantID, feed.ID)
			}
			assert.Equal(t, tt.wantInterval, feed.Interval)
			assert.Equal(t, tt.wantSiteID, feed.SiteID)
		})
	}
}

func TestPartitions(t *testing.T) {
	tests := []struct {
		name           string
		index          int
		count          int
		partitionCount int
		want           []int
	}{
		{name: "first of two", index: 0, count: 2, partitionCount: 4, want: []int{0, 2}},
		{name: "second of two", index: 1, count: 2, partitionCount: 4, want: []int{1, 3}},
		{name: "negative index", index: -1, count: 2, partitionCount: 4},
		{name: "index out of range", index: 2, count: 2, partitionCount: 4},
		{name: "more fetchers than partitions", index: 0, count: 5, partitionCount: 4},
		{name: "no fetcher", index: 0, count: 0, partitionCount: 4},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := domain.Partitions(tt.index, tt.count, tt.partitionCount)

			if tt.want == nil {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
