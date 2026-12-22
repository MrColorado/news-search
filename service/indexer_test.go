package service

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/MrColorado/news-search/domain"
)

var streamCreated = time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

// fakeArticles is both the queue and the index, so that one log holds the order of the calls.
type fakeArticles struct {
	calls       []string
	position    domain.StreamPosition
	positionErr error
	ensureErr   error
	upsertErr   error
	consumed    func()
}

func (f *fakeArticles) EnsureArticlesStream(context.Context) error {
	f.calls = append(f.calls, "ensure")
	return f.ensureErr
}

func (f *fakeArticles) ArticleStreamCreated(context.Context) (time.Time, error) {
	f.calls = append(f.calls, "created")
	return streamCreated, nil
}

func (f *fakeArticles) ConsumeArticles(_ context.Context, created time.Time, after uint64, _ func(context.Context, []domain.ArticleDelivery) error) error {
	f.calls = append(f.calls, fmt.Sprintf("consume after %d", after))
	if !created.Equal(streamCreated) {
		f.calls = append(f.calls, "wrong stream")
	}
	if f.consumed != nil {
		f.consumed()
	}
	return nil
}

func (f *fakeArticles) Position(context.Context) (domain.StreamPosition, error) {
	f.calls = append(f.calls, "position")
	return f.position, f.positionErr
}

func (f *fakeArticles) Upsert(_ context.Context, articles []domain.Article, position domain.StreamPosition) error {
	ids := make([]string, 0, len(articles))
	for _, article := range articles {
		ids = append(ids, article.ID)
	}
	f.calls = append(f.calls, fmt.Sprintf("upsert [%s] at %d", strings.Join(ids, " "), position.Sequence))
	if !position.StreamCreated.Equal(streamCreated) {
		f.calls = append(f.calls, "wrong stream")
	}
	return f.upsertErr
}

func TestIndexerHandle(t *testing.T) {
	valid := func(id string, sequence uint64) domain.ArticleDelivery {
		return domain.ArticleDelivery{Article: domain.Article{ID: id}, Sequence: sequence}
	}
	invalid := func(sequence uint64) domain.ArticleDelivery {
		return domain.ArticleDelivery{Invalid: errors.New("bad message"), Sequence: sequence}
	}
	failure := errors.New("disk full")

	tests := []struct {
		name       string
		deliveries []domain.ArticleDelivery
		upsertErr  error
		call       string
	}{
		{name: "two valid", deliveries: []domain.ArticleDelivery{valid("a", 1), valid("b", 2)}, call: "upsert [a b] at 2"},
		{name: "one invalid last", deliveries: []domain.ArticleDelivery{valid("a", 1), valid("b", 2), invalid(3)}, call: "upsert [a b] at 3"},
		{name: "only invalid", deliveries: []domain.ArticleDelivery{invalid(4)}, call: "upsert [] at 4"},
		{name: "upsert fails", deliveries: []domain.ArticleDelivery{valid("a", 1)}, upsertErr: failure, call: "upsert [a] at 1"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fake := &fakeArticles{upsertErr: test.upsertErr}
			indexer := NewIndexer(fake, fake, zap.NewNop())

			err := indexer.handle(t.Context(), streamCreated, test.deliveries)

			require.ErrorIs(t, err, test.upsertErr)
			assert.Equal(t, []string{test.call}, fake.calls)
		})
	}
}

func TestIndexerConsume(t *testing.T) {
	failure := errors.New("unavailable")
	stored := domain.StreamPosition{StreamCreated: streamCreated, Sequence: 12}
	recreated := domain.StreamPosition{StreamCreated: streamCreated.Add(-time.Hour), Sequence: 12}

	tests := []struct {
		name  string
		fake  fakeArticles
		err   error
		calls []string
	}{
		{name: "no position", fake: fakeArticles{positionErr: domain.ErrNoPosition}, calls: []string{"ensure", "created", "position", "consume after 0"}},
		{name: "same stream", fake: fakeArticles{position: stored}, calls: []string{"ensure", "created", "position", "consume after 12"}},
		{name: "recreated stream", fake: fakeArticles{position: recreated}, calls: []string{"ensure", "created", "position", "consume after 0"}},
		{name: "position unreadable", fake: fakeArticles{positionErr: failure}, err: failure, calls: []string{"ensure", "created", "position"}},
		{name: "no stream", fake: fakeArticles{ensureErr: failure}, err: failure, calls: []string{"ensure"}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			fake := test.fake
			indexer := NewIndexer(&fake, &fake, zap.NewNop())

			err := indexer.consume(t.Context())

			require.ErrorIs(t, err, test.err)
			assert.Equal(t, test.calls, fake.calls)
		})
	}
}

func TestIndexerRunConsumesAgain(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	consumptions := 0
	fake := &fakeArticles{}
	fake.consumed = func() {
		consumptions++
		if consumptions == 2 {
			cancel()
		}
	}

	NewIndexer(fake, fake, zap.NewNop()).run(ctx, time.Millisecond)

	assert.Equal(t, 2, consumptions)
}
