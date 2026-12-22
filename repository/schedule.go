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

	operationSync     = "sync"
	operationDue      = "due"
	operationPostpone = "postpone"
)

// Schedule is a sorted set of feed IDs scored by next fetch time, in Unix milliseconds.
type Schedule struct {
	client rueidis.Client
}

func NewSchedule(client rueidis.Client) *Schedule {
	return &Schedule{client: client}
}

// Sync makes the schedule hold exactly feedIDs: new ones are due at now, the others keep their time.
func (s *Schedule) Sync(ctx context.Context, feedIDs []string, now time.Time) (err error) {
	defer observeValkey(operationSync, time.Now(), &err)

	stored, err := s.client.Do(ctx, s.client.B().Zrange().Key(scheduleKey).Min("0").Max("-1").Build()).AsStrSlice()
	if err != nil {
		return fmt.Errorf("list schedule: %w", err)
	}

	add := s.client.B().Zadd().Key(scheduleKey).Nx().ScoreMember()
	for _, id := range feedIDs {
		add = add.ScoreMember(float64(now.UnixMilli()), id)
	}
	if err := s.client.Do(ctx, add.Build()).Error(); err != nil {
		return fmt.Errorf("add feeds to schedule: %w", err)
	}

	removed := slices.DeleteFunc(stored, func(id string) bool { return slices.Contains(feedIDs, id) })
	if len(removed) == 0 {
		return nil
	}
	if err := s.client.Do(ctx, s.client.B().Zrem().Key(scheduleKey).Member(removed...).Build()).Error(); err != nil {
		return fmt.Errorf("remove feeds from schedule: %w", err)
	}
	return nil
}

func (s *Schedule) Due(ctx context.Context, now time.Time) (ids []string, err error) {
	defer observeValkey(operationDue, time.Now(), &err)

	upTo := strconv.FormatInt(now.UnixMilli(), 10)
	command := s.client.B().Zrange().Key(scheduleKey).Min("-inf").Max(upTo).Byscore().Build()
	ids, err = s.client.Do(ctx, command).AsStrSlice()
	if err != nil {
		return nil, fmt.Errorf("list due feeds: %w", err)
	}
	return ids, nil
}

// Postpone sets the next fetch time of a scheduled feed. An unknown feed is not created.
func (s *Schedule) Postpone(ctx context.Context, feedID string, until time.Time) (err error) {
	defer observeValkey(operationPostpone, time.Now(), &err)

	command := s.client.B().Zadd().Key(scheduleKey).Xx().ScoreMember().
		ScoreMember(float64(until.UnixMilli()), feedID).Build()
	if err := s.client.Do(ctx, command).Error(); err != nil {
		return fmt.Errorf("postpone feed %s: %w", feedID, err)
	}
	return nil
}
