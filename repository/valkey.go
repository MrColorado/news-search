package repository

import (
	"context"
	"encoding/json"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/redis/rueidis"

	"github.com/MrColorado/news-search/domain"
)

const (
	scheduleKey   = "schedule"
	seenKey       = "seen:"
	validatorsKey = "validators:"
	hostKey       = "host:"

	seenTTL       = 30 * 24 * time.Hour
	validatorsTTL = 30 * 24 * time.Hour
	hostDelay     = time.Second

	operationSyncSchedule = "sync_schedule"
	operationDueFeeds     = "due_feeds"
	operationPostponeFeed = "postpone_feed"

	operationIsSeen         = "is_seen"
	operationMarkSeen       = "mark_seen"
	operationGetValidators  = "get_validators"
	operationSaveValidators = "save_validators"
	operationReserveHost    = "reserve_host"
)

type storedValidators struct {
	ETag         string `json:"etag"`
	LastModified string `json:"last_modified"`
}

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

func (v *Valkey) IsSeen(ctx context.Context, articleID string) (seen bool, err error) {
	defer observeValkey(operationIsSeen, time.Now(), &err)

	seen, err = v.client.Do(ctx, v.client.B().Exists().Key(seenKey+articleID).Build()).AsBool()
	if err != nil {
		return false, fmt.Errorf("check article %s: %w", articleID, err)
	}
	return seen, nil
}

func (v *Valkey) MarkSeen(ctx context.Context, articleID string) (err error) {
	defer observeValkey(operationMarkSeen, time.Now(), &err)

	command := v.client.B().Set().Key(seenKey + articleID).Value("1").ExSeconds(int64(seenTTL / time.Second)).Build()
	if err := v.client.Do(ctx, command).Error(); err != nil {
		return fmt.Errorf("mark article %s as seen: %w", articleID, err)
	}
	return nil
}

// Validators are empty when the feed has none.
func (v *Valkey) Validators(ctx context.Context, feedID string) (validators domain.Validators, err error) {
	defer observeValkey(operationGetValidators, time.Now(), &err)

	data, err := v.client.Do(ctx, v.client.B().Get().Key(validatorsKey+feedID).Build()).AsBytes()
	if rueidis.IsRedisNil(err) {
		return domain.Validators{}, nil
	}
	if err != nil {
		return domain.Validators{}, fmt.Errorf("get validators of feed %s: %w", feedID, err)
	}
	var stored storedValidators
	if err := json.Unmarshal(data, &stored); err != nil {
		return domain.Validators{}, fmt.Errorf("decode validators of feed %s: %w", feedID, err)
	}
	return domain.Validators(stored), nil
}

func (v *Valkey) SaveValidators(ctx context.Context, feedID string, validators domain.Validators) (err error) {
	defer observeValkey(operationSaveValidators, time.Now(), &err)

	data, err := json.Marshal(storedValidators(validators))
	if err != nil {
		return fmt.Errorf("encode validators of feed %s: %w", feedID, err)
	}
	command := v.client.B().Set().Key(validatorsKey + feedID).Value(string(data)).
		ExSeconds(int64(validatorsTTL / time.Second)).Build()
	if err := v.client.Do(ctx, command).Error(); err != nil {
		return fmt.Errorf("save validators of feed %s: %w", feedID, err)
	}
	return nil
}

// ReserveHost takes the only request slot of a host for the next second, shared by all the fetchers.
func (v *Valkey) ReserveHost(ctx context.Context, host string) (reserved bool, err error) {
	defer observeValkey(operationReserveHost, time.Now(), &err)

	command := v.client.B().Set().Key(hostKey + host).Value("1").Nx().PxMilliseconds(hostDelay.Milliseconds()).Build()
	err = v.client.Do(ctx, command).Error()
	if rueidis.IsRedisNil(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("reserve host %s: %w", host, err)
	}
	return true, nil
}
