// Package domain holds the business model and its rules.
package domain

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"hash/fnv"
	"net/url"
	"strings"
	"time"

	"golang.org/x/net/publicsuffix"
)

const (
	LanguageEN Language = "en"
	LanguageFR Language = "fr"

	defaultFetchInterval = 5 * time.Minute
	feedIDLength         = 16
)

type Language string

type Feed struct {
	ID       string
	Name     string
	URL      string
	Lang     Language
	Interval time.Duration
	// SiteID is shared by all the feeds of a site: partitioning on it keeps a site on one fetcher.
	SiteID uint32
}

// NewFeed validates a feed. A zero interval takes the default one.
func NewFeed(name string, rawURL string, lang Language, interval time.Duration) (Feed, error) {
	if name == "" {
		return Feed{}, errors.New("empty name")
	}
	switch lang {
	case LanguageEN, LanguageFR:
	default:
		return Feed{}, fmt.Errorf("unsupported language %q", lang)
	}
	if interval < 0 {
		return Feed{}, fmt.Errorf("negative interval %s", interval)
	}
	if interval == 0 {
		interval = defaultFetchInterval
	}
	site, err := registrableDomain(rawURL)
	if err != nil {
		return Feed{}, err
	}

	sum := sha256.Sum256([]byte(rawURL))
	return Feed{
		ID:       hex.EncodeToString(sum[:])[:feedIDLength],
		Name:     name,
		URL:      rawURL,
		Lang:     lang,
		Interval: interval,
		SiteID:   hashOf(site),
	}, nil
}

// Partitions returns the partitions of fetcher index out of count.
func Partitions(index int, count int, partitionCount int) ([]int, error) {
	if index < 0 || index >= count || count > partitionCount {
		return nil, fmt.Errorf("invalid assignment: need 0 <= index (%d) < fetcher count (%d) <= partition count (%d)",
			index, count, partitionCount)
	}
	var partitions []int
	for partition := index; partition < partitionCount; partition += count {
		partitions = append(partitions, partition)
	}
	return partitions, nil
}

func registrableDomain(rawURL string) (string, error) {
	parsed, err := url.Parse(rawURL)
	if err != nil {
		return "", fmt.Errorf("parse url: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" {
		return "", fmt.Errorf("url %q: scheme must be http or https", rawURL)
	}
	site, err := publicsuffix.EffectiveTLDPlusOne(strings.ToLower(parsed.Hostname()))
	if err != nil {
		return "", fmt.Errorf("url %q: %w", rawURL, err)
	}
	return site, nil
}

func hashOf(site string) uint32 {
	hash := fnv.New32a()
	_, _ = hash.Write([]byte(site)) // a hash never fails to write
	return hash.Sum32()
}
