// Package service orchestrates the use cases of the binaries.
package service

import (
	"context"
	"errors"
	"time"

	"go.uber.org/zap"

	"github.com/MrColorado/news-search/domain"
)

const (
	leaseDuration = 600 * time.Second
	tickInterval  = time.Second
	tickTimeout   = 10 * time.Second
)

type Schedule interface {
	SyncSchedule(ctx context.Context, feedIDs []string, now time.Time) error
	DueFeeds(ctx context.Context, now time.Time) ([]string, error)
	PostponeFeed(ctx context.Context, feedID string, until time.Time) error
}

type JobPublisher interface {
	PublishFetchJob(ctx context.Context, feed domain.Feed, partition int) error
}

// Scheduler publishes a fetch job for every feed that is due.
type Scheduler struct {
	feeds          map[string]domain.Feed
	feedIDs        []string
	partitionCount int
	schedule       Schedule
	publisher      JobPublisher
	logger         *zap.Logger
}

func NewScheduler(feeds []domain.Feed, partitionCount int, schedule Schedule, publisher JobPublisher, logger *zap.Logger) *Scheduler {
	s := &Scheduler{
		feeds:          make(map[string]domain.Feed, len(feeds)),
		feedIDs:        make([]string, 0, len(feeds)),
		partitionCount: partitionCount,
		schedule:       schedule,
		publisher:      publisher,
		logger:         logger,
	}
	for _, feed := range feeds {
		s.feeds[feed.ID] = feed
		s.feedIDs = append(s.feedIDs, feed.ID)
	}
	scheduledFeeds.WithLabelValues().Set(float64(len(feeds)))
	return s
}

// Run ticks until ctx is done.
func (s *Scheduler) Run(ctx context.Context) {
	s.tick(ctx, time.Now())

	ticker := time.NewTicker(tickInterval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case now := <-ticker.C:
			s.tick(ctx, now)
		}
	}
}

func (s *Scheduler) tick(ctx context.Context, now time.Time) {
	start := time.Now()
	defer func() { tickDuration.WithLabelValues().Observe(time.Since(start).Seconds()) }()

	ctx, cancel := context.WithTimeout(ctx, tickTimeout)
	defer cancel()

	// Syncing at every tick restores the schedule if Valkey loses its data.
	if err := s.schedule.SyncSchedule(ctx, s.feedIDs, now); err != nil {
		s.logger.Error("sync schedule", zap.Error(err))
		return
	}
	due, err := s.schedule.DueFeeds(ctx, now)
	if err != nil {
		s.logger.Error("list due feeds", zap.Error(err))
		return
	}
	for _, id := range due {
		// The feeds left are still due: trying them would only count failures that did not happen.
		if ctx.Err() != nil {
			return
		}
		feed, ok := s.feeds[id]
		if !ok {
			s.logger.Error("unknown feed in schedule", zap.String("feed_id", id))
			continue
		}
		s.publish(ctx, feed, now)
	}
}

// publish postpones the feed only once its job is in the stream: a crash in between
// gives a duplicate, never a forgotten feed.
func (s *Scheduler) publish(ctx context.Context, feed domain.Feed, now time.Time) {
	err := s.publisher.PublishFetchJob(ctx, feed, int(feed.SiteID%uint32(s.partitionCount)))
	switch {
	case err == nil:
		jobs.WithLabelValues(resultPublished).Inc()
	case errors.Is(err, domain.ErrJobPending):
		jobs.WithLabelValues(resultAlreadyPending).Inc()
	default:
		jobs.WithLabelValues(resultError).Inc()
		s.logger.Error("publish fetch job", zap.String("feed", feed.Name), zap.Error(err))
		return
	}

	if err := s.schedule.PostponeFeed(ctx, feed.ID, now.Add(leaseDuration)); err != nil {
		s.logger.Error("postpone feed", zap.String("feed", feed.Name), zap.Error(err))
	}
}
