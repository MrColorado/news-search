// Package repository gives access to the data the application does not compute itself.
package repository

import (
	"errors"
	"fmt"
	"os"
	"time"

	"go.yaml.in/yaml/v3"

	"github.com/MrColorado/news-search/domain"
)

type feedFile struct {
	Feeds []feedEntry `yaml:"feeds"`
}

type feedEntry struct {
	Name     string        `yaml:"name"`
	Lang     string        `yaml:"lang"`
	URL      string        `yaml:"url"`
	Interval time.Duration `yaml:"interval"`
}

func LoadFeeds(path string) ([]domain.Feed, error) {
	reader, err := os.Open(path)
	if err != nil {
		return nil, fmt.Errorf("open feed list: %w", err)
	}
	defer func() { _ = reader.Close() }() // nothing to lose on a read-only file

	decoder := yaml.NewDecoder(reader)
	decoder.KnownFields(true)
	var content feedFile
	if err := decoder.Decode(&content); err != nil {
		return nil, fmt.Errorf("decode %s: %w", path, err)
	}
	if len(content.Feeds) == 0 {
		return nil, errors.New("no feed in " + path)
	}

	feeds := make([]domain.Feed, 0, len(content.Feeds))
	seen := make(map[string]string, len(content.Feeds))
	for _, e := range content.Feeds {
		feed, err := domain.NewFeed(e.Name, e.URL, domain.Language(e.Lang), e.Interval)
		if err != nil {
			return nil, fmt.Errorf("feed %q: %w", e.Name, err)
		}
		if other, ok := seen[feed.ID]; ok {
			return nil, fmt.Errorf("feeds %q and %q have the same URL", other, feed.Name)
		}
		seen[feed.ID] = feed.Name
		feeds = append(feeds, feed)
	}
	return feeds, nil
}
