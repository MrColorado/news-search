package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/url"
	"strings"
	"time"
)

const trackingPrefix = "utm_"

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

	query := parsed.Query()
	for name := range query {
		if strings.HasPrefix(name, trackingPrefix) {
			query.Del(name)
		}
	}
	parsed.RawQuery = query.Encode()
	return parsed.String(), nil
}

func ArticleID(canonicalURL string) string {
	sum := sha256.Sum256([]byte(canonicalURL))
	return hex.EncodeToString(sum[:])
}
