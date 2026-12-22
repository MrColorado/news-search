package domain

import (
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	DefaultSearchLimit = 10
	MaxSearchLimit     = 50
	// In characters. The time of a search grows with its words, and Bleve cannot be stopped
	// while it builds the query.
	MaxQueryLength = 200

	freshnessHalfLife = 48 * time.Hour
	// An old article keeps this share of its relevance.
	freshnessFloor = 0.5
)

type SearchQuery struct {
	Text      string
	Languages []Language
	Limit     int
}

type SearchResult struct {
	Title       string
	URL         string
	Source      string
	Lang        Language
	PublishedAt time.Time
	Snippet     string
	Score       float64
}

// ArticleDelivery is an article read from the stream.
type ArticleDelivery struct {
	Article  Article
	Invalid  error // set when the message cannot be indexed
	Sequence uint64
}

// StreamPosition is the last message of a stream that was indexed.
type StreamPosition struct {
	StreamCreated time.Time
	Sequence      uint64
}

// NewSearchQuery validates a search. An empty lang searches every language.
func NewSearchQuery(text string, lang Language, limit int) (SearchQuery, error) {
	if strings.TrimSpace(text) == "" {
		return SearchQuery{}, fmt.Errorf("%w: empty text", ErrInvalidQuery)
	}
	if utf8.RuneCountInString(text) > MaxQueryLength {
		return SearchQuery{}, fmt.Errorf("%w: text longer than %d characters", ErrInvalidQuery, MaxQueryLength)
	}
	var languages []Language
	switch lang {
	case "":
		languages = []Language{LanguageEN, LanguageFR}
	case LanguageEN, LanguageFR:
		languages = []Language{lang}
	default:
		return SearchQuery{}, fmt.Errorf("%w: unsupported language %q", ErrInvalidQuery, lang)
	}
	if limit < 1 || limit > MaxSearchLimit {
		return SearchQuery{}, fmt.Errorf("%w: limit must be between 1 and %d", ErrInvalidQuery, MaxSearchLimit)
	}
	return SearchQuery{Text: text, Languages: languages, Limit: limit}, nil
}

// Freshness is the factor applied to the relevance of an article of this age.
func Freshness(age time.Duration) float64 {
	halfLives := max(age, 0).Hours() / freshnessHalfLife.Hours()
	return freshnessFloor + (1-freshnessFloor)*math.Exp2(-halfLives)
}

// ResumeAfter is the sequence to read after. A recreated stream numbers from 1 again.
func (p StreamPosition) ResumeAfter(streamCreated time.Time) uint64 {
	if !p.StreamCreated.Equal(streamCreated) {
		return 0
	}
	return p.Sequence
}
