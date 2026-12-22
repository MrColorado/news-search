package service

import (
	"context"
	"errors"
	"maps"
	"os"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"

	"github.com/MrColorado/news-search/domain"
)

func TestMain(m *testing.M) {
	InitMetrics("test")
	os.Exit(m.Run())
}

type fakeSchedule struct {
	next map[string]time.Time
}

func (f *fakeSchedule) SyncSchedule(_ context.Context, feedIDs []string, now time.Time) error {
	maps.DeleteFunc(f.next, func(id string, _ time.Time) bool { return !slices.Contains(feedIDs, id) })
	for _, id := range feedIDs {
		if _, ok := f.next[id]; !ok {
			f.next[id] = now
		}
	}
	return nil
}

func (f *fakeSchedule) DueFeeds(_ context.Context, now time.Time) ([]string, error) {
	var due []string
	for id, at := range f.next {
		if !at.After(now) {
			due = append(due, id)
		}
	}
	return due, nil
}

func (f *fakeSchedule) PostponeFeed(_ context.Context, feedID string, until time.Time) error {
	f.next[feedID] = until
	return nil
}

type fakePublisher struct {
	err       error
	onPublish func()
	published chan publication
}

type publication struct {
	feedID    string
	partition int
}

func (f *fakePublisher) PublishFetchJob(_ context.Context, feed domain.Feed, partition int) error {
	f.published <- publication{feedID: feed.ID, partition: partition}
	if f.onPublish != nil {
		f.onPublish()
	}
	return f.err
}

func newFeed(t *testing.T, url string) domain.Feed {
	feed, err := domain.NewFeed(url, url, domain.LanguageFR, 0)
	require.NoError(t, err)
	return feed
}

func TestSchedulerTick(t *testing.T) {
	due := newFeed(t, "https://www.lemonde.fr/rss/une.xml")
	later := newFeed(t, "https://feeds.leparisien.fr/leparisien/rss")

	tests := []struct {
		name          string
		publishErr    error
		wantPostponed bool
		wantResult    string
	}{
		{name: "published", wantPostponed: true, wantResult: "published"},
		{name: "job already pending", publishErr: domain.ErrJobPending, wantPostponed: true, wantResult: "already_pending"},
		{name: "publish failed", publishErr: errors.New("nats down"), wantResult: "error"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			now := time.Now()
			// The due feed is missing from the schedule, so the tick has to restore it.
			schedule := &fakeSchedule{next: map[string]time.Time{later.ID: now.Add(time.Hour)}}
			publisher := &fakePublisher{err: tt.publishErr, published: make(chan publication, 2)}
			scheduler := NewScheduler([]domain.Feed{due, later}, 64, schedule, publisher, zap.NewNop())
			before := testutil.ToFloat64(jobs.WithLabelValues(tt.wantResult))

			scheduler.tick(t.Context(), now)

			require.Len(t, publisher.published, 1)
			assert.Equal(t, publication{feedID: due.ID, partition: 59}, <-publisher.published)
			wantNext := now
			if tt.wantPostponed {
				wantNext = now.Add(600 * time.Second)
			}
			assert.Equal(t, wantNext, schedule.next[due.ID])
			assert.InDelta(t, before+1, testutil.ToFloat64(jobs.WithLabelValues(tt.wantResult)), 0)
		})
	}
}

func TestSchedulerTickStopsWhenContextIsDone(t *testing.T) {
	feeds := []domain.Feed{
		newFeed(t, "https://www.lemonde.fr/rss/une.xml"),
		newFeed(t, "https://feeds.leparisien.fr/leparisien/rss"),
	}
	ctx, cancel := context.WithCancel(t.Context())
	publisher := &fakePublisher{err: context.Canceled, onPublish: cancel, published: make(chan publication, len(feeds))}
	scheduler := NewScheduler(feeds, 64, &fakeSchedule{next: map[string]time.Time{}}, publisher, zap.NewNop())

	scheduler.tick(ctx, time.Now())

	assert.Len(t, publisher.published, 1)
}

func TestSchedulerRun(t *testing.T) {
	feed := newFeed(t, "https://www.lemonde.fr/rss/une.xml")
	schedule := &fakeSchedule{next: map[string]time.Time{}}
	publisher := &fakePublisher{published: make(chan publication, 1)}
	scheduler := NewScheduler([]domain.Feed{feed}, 64, schedule, publisher, zap.NewNop())
	ctx, cancel := context.WithCancel(t.Context())
	var wg sync.WaitGroup

	wg.Go(func() { scheduler.Run(ctx) })

	select {
	case <-publisher.published:
	case <-time.After(tickInterval / 2):
		t.Error("no publication before the first interval")
	}
	cancel()
	wg.Wait()
}
