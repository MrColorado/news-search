package domain_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/MrColorado/news-search/domain"
)

func TestCanonicalURL(t *testing.T) {
	tests := []struct {
		name    string
		url     string
		want    string
		wantErr bool
	}{
		{
			name: "normalized",
			url:  "HTTPS://WWW.Example.com/A?utm_source=x&id=1#top",
			want: "https://www.example.com/A?id=1",
		},
		{name: "empty", wantErr: true},
		{name: "relative", url: "/relative", wantErr: true},
		{name: "unsupported scheme", url: "ftp://example.com/a", wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := domain.CanonicalURL(tt.url)

			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}
