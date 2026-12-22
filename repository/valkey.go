package repository

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/redis/rueidis"
)

const (
	scheduleKey = "schedule"

	operationSyncSchedule = "sync_schedule"
	operationDueFeeds     = "due_feeds"
	operationPostponeFeed = "postpone_feed"
)

// Valkey holds the shared state. The schedule is a sorted set of feed IDs scored by
// next fetch time, in Unix milliseconds.
type Valkey struct {
	client rueidis.Client
}

func NewValkey(client rueidis.Client) *Valkey {
	return &Valkey{client: client}
}

// SyncSchedule makes the schedule hold exactly feedIDs: new ones are due at now, the others keep their time.
func (v *Valkey) SyncSchedule(ctx context.Context, feedIDs []string, now time.Time) (err error) {
	defer observeValkey(operationSyncSchedule, time.Now(), &err)

	stored, err := v.client.Do(ctx, v.client.B().Zrange().Key(scheduleKey).Min("0").Max("-1").Build()).AsStrSlice()
	if err != nil {
		return fmt.Errorf("list schedule: %w", err)
	}

	add := v.client.B().Zadd().Key(scheduleKey).Nx().ScoreMember()
	wanted := make(map[string]struct{}, len(feedIDs))
	for _, id := range feedIDs {
		add = add.ScoreMember(float64(now.UnixMilli()), id)
		wanted[id] = struct{}{}
	}
	if err := v.client.Do(ctx, add.Build()).Error(); err != nil {
		return fmt.Errorf("add feeds to schedule: %w", err)
	}

	removed := slices.DeleteFunc(stored, func(id string) bool {
		_, ok := wanted[id]
		return ok
	})
	if len(removed) == 0 {
		return nil
	}
	if err := v.client.Do(ctx, v.client.B().Zrem().Key(scheduleKey).Member(removed...).Build()).Error(); err != nil {
		return fmt.Errorf("remove feeds from schedule: %w", err)
	}
	return nil
}

func (v *Valkey) DueFeeds(ctx context.Context, now time.Time) (ids []string, err error) {
	defer observeValkey(operationDueFeeds, time.Now(), &err)

	upTo := strconv.FormatInt(now.UnixMilli(), 10)
	command := v.client.B().Zrange().Key(scheduleKey).Min("-inf").Max(upTo).Byscore().Build()
	ids, err = v.client.Do(ctx, command).AsStrSlice()
	if err != nil {
		return nil, fmt.Errorf("list due feeds: %w", err)
	}
	return ids, nil
}

// PostponeFeed sets the next fetch time of a scheduled feed. An unknown feed is not created.
func (v *Valkey) PostponeFeed(ctx context.Context, feedID string, until time.Time) (err error) {
	defer observeValkey(operationPostponeFeed, time.Now(), &err)

	command := v.client.B().Zadd().Key(scheduleKey).Xx().ScoreMember().
		ScoreMember(float64(until.UnixMilli()), feedID).Build()
	if err := v.client.Do(ctx, command).Error(); err != nil {
		return fmt.Errorf("postpone feed %s: %w", feedID, err)
	}
	return nil
}
