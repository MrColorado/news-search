package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"time"
)

// A feed date before this year, or after the fetch, is wrong.
const oldestYear = 1900

// Parameters that only say where the reader comes from. Some sites forbid them in robots.txt.
var (
	trackingPrefixes = []string{"utm_", "at_"}
	trackingNames    = []string{"traffic_source", "fbclid"}
)

type Article struct {
	ID          string
	URL         string
	Title       string
	Summary     string
	Text        string
	Source      string
	Lang        Language
	PublishedAt time.Time
	FetchedAt   time.Time
}

// Body falls back to the feed summary when no text was extracted.
func (a Article) Body() string {
	if a.Text == "" {
		return a.Summary
	}
	return a.Text
}

// Date is the publication date, or the fetch time when the feed gave none or a wrong one.
func (a Article) Date() time.Time {
	if a.PublishedAt.Year() < oldestYear || a.PublishedAt.After(a.FetchedAt) {
		return a.FetchedAt
	}
	return a.PublishedAt
}

// CanonicalURL drops what varies between two links to the same article.
func CanonicalURL(rawURL string) (string, error) {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return "", fmt.Errorf("parse url: %w", err)
	}
	// url.Parse already lowercases the scheme.
	if parsed.Scheme != "http" && parsed.Scheme != "https" || parsed.Host == "" {
		return "", fmt.Errorf("url %q: not an absolute http or https URL", rawURL)
	}
	parsed.Host = strings.ToLower(parsed.Host)
	parsed.Fragment = ""
	parsed.RawFragment = ""

	parsed.RawQuery = withoutTracking(parsed.RawQuery)
	return parsed.String(), nil
}

// withoutTracking keeps the other parameters as they are written: re-encoding them could
// reorder or lose some.
func withoutTracking(query string) string {
	var kept []string
	for parameter := range strings.SplitSeq(query, "&") {
		name, _, _ := strings.Cut(parameter, "=")
		tracking := slices.Contains(trackingNames, name) ||
			slices.ContainsFunc(trackingPrefixes, func(prefix string) bool { return strings.HasPrefix(name, prefix) })
		if !tracking {
			kept = append(kept, parameter)
		}
	}
	return strings.Join(kept, "&")
}

func ArticleID(canonicalURL string) string {
	sum := sha256.Sum256([]byte(canonicalURL))
	return hex.EncodeToString(sum[:])
}
