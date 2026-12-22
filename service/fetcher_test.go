package service

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zaptest/observer"

	"github.com/MrColorado/news-search/domain"
)

// fakeFetch stands in for the queue, the streams, Valkey and the web, and logs what changes.
type fakeFetch struct {
	feed       domain.FetchedFeed
	feedErr    error
	pageErrors map[string]error
	publishErr error
	doneErr    error
	consumeErr map[int]error
	seen       map[string]bool
	seenErr    error
	markErr    error
	validators domain.Validators

	mu        sync.Mutex
	log       []string
	pages     []string
	published []domain.Article
	saved     *domain.Validators
	nextFetch time.Time
	consumed  []int
	extended  int
	sent      domain.Validators // what the feed was asked with
}

func (f *fakeFetch) record(entry string) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.log = append(f.log, entry)
}

func (f *fakeFetch) ConsumeFetchJobs(ctx context.Context, partition int, _ func(context.Context, domain.Delivery)) error {
	f.mu.Lock()
	f.consumed = append(f.consumed, partition)
	f.mu.Unlock()
	if err := f.consumeErr[partition]; err != nil {
		return err
	}
	<-ctx.Done()
	return nil
}

func (f *fakeFetch) PublishArticle(_ context.Context, article domain.Article) error {
	if f.publishErr != nil {
		return f.publishErr
	}
	f.published = append(f.published, article)
	f.record("publish")
	return nil
}

func (f *fakeFetch) IsSeen(_ context.Context, articleID string) (bool, error) {
	return f.seen[articleID], f.seenErr
}

func (f *fakeFetch) MarkSeen(_ context.Context, articleID string) error {
	if f.markErr != nil {
		return f.markErr
	}
	f.seen[articleID] = true
	f.record("mark seen")
	return nil
}

func (f *fakeFetch) Validators(context.Context, string) (domain.Validators, error) {
	return f.validators, nil
}

func (f *fakeFetch) SaveValidators(_ context.Context, _ string, validators domain.Validators) error {
	f.saved = &validators
	f.record("save validators")
	return nil
}

func (f *fakeFetch) PostponeFeed(_ context.Context, _ string, until time.Time) error {
	f.nextFetch = until
	f.record("postpone")
	return nil
}

func (f *fakeFetch) FetchFeed(_ context.Context, _ string, validators domain.Validators) (domain.FetchedFeed, error) {
	f.sent = validators
	return f.feed, f.feedErr
}

func (f *fakeFetch) FetchPage(_ context.Context, url string) (string, error) {
	f.pages = append(f.pages, url)
	if err := f.pageErrors[url]; err != nil {
		return "", err
	}
	return pageText(url), nil
}

func (f *fakeFetch) delivery() domain.Delivery {
	settle := func(entry string, err error) func(context.Context) error {
		return func(context.Context) error {
			f.record(entry)
			return err
		}
	}
	return domain.Delivery{
		Job: domain.FetchJob{
			FeedID:   "feed",
			Name:     "Le Monde",
			URL:      "https://example.com/rss",
			Lang:     domain.LanguageFR,
			Interval: 5 * time.Minute,
		},
		InProgress: func(context.Context) error {
			f.extended++
			return nil
		},
		Done: settle("done", f.doneErr),
		Drop: settle("drop", nil),
	}
}

func (f *fakeFetch) fetcher(partitions ...int) *Fetcher {
	return NewFetcher(partitions, f, f, f, zap.NewNop())
}

// pageText is long enough to pass for an article.
func pageText(url string) string { return "text of " + url + strings.Repeat(" word", 100) }

func articleURL(n int) string { return fmt.Sprintf("https://example.com/%d", n) }

func articleURLs(from int, to int) []string {
	var urls []string
	for n := from; n <= to; n++ {
		urls = append(urls, articleURL(n))
	}
	return urls
}

func newFakeFetch(urls ...string) *fakeFetch {
	f := &fakeFetch{seen: map[string]bool{}, pageErrors: map[string]error{}}
	f.feed.Validators = domain.Validators{ETag: "v2"}
	for _, url := range urls {
		f.feed.Items = append(f.feed.Items, domain.FeedItem{URL: url, Title: "title"})
	}
	return f
}

func TestFetcherHandle(t *testing.T) {
	const (
		interval = 5 * time.Minute
		retry    = 30 * time.Second
	)
	down := errors.New("down")
	gone := fmt.Errorf("%w: 404", domain.ErrPermanent)

	failing := func(urls []string, err error) func(*fakeFetch) {
		return func(f *fakeFetch) {
			for _, url := range urls {
				f.pageErrors[url] = err
			}
		}
	}

	tests := []struct {
		name          string
		urls          []string
		setup         func(*fakeFetch)
		wantPublished []string
		wantSaved     bool
		wantDelay     time.Duration
	}{
		{name: "new articles", urls: articleURLs(1, 2), wantPublished: articleURLs(1, 2), wantSaved: true, wantDelay: interval},
		{
			name:      "feed not modified",
			setup:     func(f *fakeFetch) { f.feedErr = domain.ErrNotModified },
			wantDelay: interval,
		},
		{
			name: "seen, duplicate and missing link",
			urls: []string{articleURL(1), articleURL(2), articleURL(2) + "?utm_source=x", ""},
			setup: func(f *fakeFetch) {
				f.seen[domain.ArticleID(articleURL(1))] = true
			},
			wantPublished: articleURLs(2, 2),
			wantSaved:     true,
			wantDelay:     interval,
		},
		{name: "over the cap", urls: articleURLs(1, 25), wantPublished: articleURLs(1, 20)},
		{
			name:          "failures do not use up the cap",
			urls:          articleURLs(1, 23),
			setup:         failing(articleURLs(1, 21), down),
			wantPublished: articleURLs(22, 23),
			wantDelay:     retry,
		},
		{
			name:      "page gone",
			urls:      articleURLs(1, 1),
			setup:     failing(articleURLs(1, 1), gone),
			wantSaved: true,
			wantDelay: interval,
		},
		{
			name:          "page refused",
			urls:          articleURLs(1, 1),
			setup:         failing(articleURLs(1, 1), fmt.Errorf("%w: 403", domain.ErrRefused)),
			wantPublished: articleURLs(1, 1),
			wantSaved:     true,
			wantDelay:     interval,
		},
		{
			name:      "publish failed",
			urls:      articleURLs(1, 2),
			setup:     func(f *fakeFetch) { f.publishErr = down },
			wantDelay: retry,
		},
		{
			name:      "seen cannot be read",
			urls:      articleURLs(1, 2),
			setup:     func(f *fakeFetch) { f.seenErr = down },
			wantDelay: retry,
		},
		{
			name:          "seen cannot be written",
			urls:          articleURLs(1, 2),
			setup:         func(f *fakeFetch) { f.markErr = down },
			wantPublished: articleURLs(1, 1),
			wantDelay:     retry,
		},
		{name: "feed gone", setup: func(f *fakeFetch) {
			f.feedErr = gone
			f.feed = domain.FetchedFeed{}
		}, wantDelay: interval},
		{name: "feed unreachable", setup: func(f *fakeFetch) { f.feedErr = down }, wantDelay: retry},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fake := newFakeFetch(tt.urls...)
			if tt.setup != nil {
				tt.setup(fake)
			}

			fake.fetcher().handle(t.Context(), fake.delivery())

			var published []string
			for _, article := range fake.published {
				published = append(published, article.URL)
				assert.Equal(t, fake.markErr == nil, fake.seen[article.ID], "%s is marked seen", article.URL)
			}
			assert.Equal(t, tt.wantPublished, published)
			assert.Equal(t, tt.wantSaved, fake.saved != nil, "validators saved")
			assert.WithinDuration(t, time.Now().Add(tt.wantDelay), fake.nextFetch, 5*time.Second)
			assert.False(t, slices.Contains(fake.log, "drop"), "the job is not dropped")
			if fake.publishErr != nil {
				assert.Len(t, fake.pages, 1, "the job stops at the first publish failure")
				assert.Empty(t, fake.seen)
			}
		})
	}
}

func TestFetcherArticle(t *testing.T) {
	fake := newFakeFetch()
	published := time.Date(2026, 12, 22, 9, 0, 0, 0, time.UTC)
	fake.feed.Items = []domain.FeedItem{{
		URL:         "https://Example.com/a?utm_source=rss",
		Title:       "Titre",
		Summary:     "Résumé",
		PublishedAt: published,
	}}

	fake.validators = domain.Validators{ETag: "v1"}

	fake.fetcher().handle(t.Context(), fake.delivery())

	assert.Equal(t, fake.validators, fake.sent, "conditional GET")
	assert.Equal(t, 2, fake.extended, "the job is extended before the feed and before the article")
	assert.Equal(t, []string{"https://example.com/a"}, fake.pages, "the page is asked without tracking")
	require.Len(t, fake.published, 1)
	article := fake.published[0]
	assert.WithinDuration(t, time.Now(), article.FetchedAt, 5*time.Second)
	article.FetchedAt = time.Time{}
	assert.Equal(t, domain.Article{
		ID:          domain.ArticleID("https://example.com/a"),
		URL:         "https://example.com/a",
		Title:       "Titre",
		Summary:     "Résumé",
		Text:        pageText("https://example.com/a"),
		Source:      "Le Monde",
		Lang:        domain.LanguageFR,
		PublishedAt: published,
	}, article)
}

type shortPage struct{ *fakeFetch }

func (s shortPage) FetchPage(context.Context, string) (string, error) {
	return "Please enable JavaScript.", nil
}

func TestFetcherIgnoresShortText(t *testing.T) {
	core, logs := observer.New(zap.InfoLevel)
	fake := newFakeFetch(articleURL(1))

	NewFetcher(nil, fake, fake, shortPage{fake}, zap.New(core)).handle(t.Context(), fake.delivery())

	require.Len(t, fake.published, 1)
	assert.Empty(t, fake.published[0].Text, "the feed summary is all we have")
	assert.Equal(t, 1, logs.FilterMessage("no text extracted, publishing the feed summary").Len())
}

func TestFetcherSettlesInOrder(t *testing.T) {
	t.Run("done before the next fetch time", func(t *testing.T) {
		fake := newFakeFetch(articleURL(1))

		fake.fetcher().handle(t.Context(), fake.delivery())

		assert.Equal(t, []string{"publish", "mark seen", "save validators", "done", "postpone"}, fake.log)
	})

	t.Run("ack failed", func(t *testing.T) {
		fake := newFakeFetch(articleURL(1))
		fake.doneErr = errors.New("down")

		fake.fetcher().handle(t.Context(), fake.delivery())

		assert.NotContains(t, fake.log, "postpone")
	})

	t.Run("shutting down", func(t *testing.T) {
		fake := newFakeFetch(articleURL(1))
		ctx, cancel := context.WithCancel(t.Context())
		cancel()

		fake.fetcher().handle(ctx, fake.delivery())

		assert.Empty(t, fake.log, "the job is left to be delivered again")
	})

	t.Run("job that cannot be decoded", func(t *testing.T) {
		fake := newFakeFetch(articleURL(1))
		delivery := fake.delivery()
		delivery.Invalid = errors.New("not json")

		fake.fetcher().handle(t.Context(), delivery)

		assert.Equal(t, []string{"drop"}, fake.log)
	})
}

func TestFetcherRun(t *testing.T) {
	down := errors.New("consumer deleted")
	fake := newFakeFetch()
	fake.consumeErr = map[int]error{3: down}

	err := fake.fetcher(1, 3).Run(t.Context())

	require.ErrorIs(t, err, down)
	assert.ElementsMatch(t, []int{1, 3}, fake.consumed, "the failure stopped the other partition")
}
