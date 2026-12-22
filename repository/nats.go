package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/MrColorado/news-search/domain"
)

const (
	fetchStream  = "FETCH"
	fetchSubject = "fetch.%d.%s"

	operationEnsureFetchStream = "ensure_fetch_stream"
	operationPublishFetchJob   = "publish_fetch_job"

	// The code is shared by every store failure, so the description has to be checked too.
	storeFailedCode        jetstream.ErrorCode = 10077
	subjectFullDescription                     = "maximum messages per subject exceeded"
)

type fetchJob struct {
	FeedID          string `json:"feed_id"`
	Name            string `json:"name"`
	URL             string `json:"url"`
	Lang            string `json:"lang"`
	IntervalSeconds int64  `json:"interval_seconds"`
}

// NATS gives access to the streams. FETCH keeps at most one pending job per feed.
type NATS struct {
	js jetstream.JetStream
}

func NewNATS(js jetstream.JetStream) *NATS {
	return &NATS{js: js}
}

func (n *NATS) EnsureFetchStream(ctx context.Context) (err error) {
	defer observeNATS(operationEnsureFetchStream, time.Now(), &err)

	_, err = n.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:                 fetchStream,
		Subjects:             []string{"fetch.>"},
		Retention:            jetstream.WorkQueuePolicy,
		Storage:              jetstream.FileStorage,
		MaxMsgsPerSubject:    1,
		Discard:              jetstream.DiscardNew,
		DiscardNewPerSubject: true,
	})
	if err != nil {
		return fmt.Errorf("create stream %s: %w", fetchStream, err)
	}
	return nil
}

// PublishFetchJob returns domain.ErrJobPending when the feed already has a job in the stream.
func (n *NATS) PublishFetchJob(ctx context.Context, feed domain.Feed, partition int) (err error) {
	defer observeNATS(operationPublishFetchJob, time.Now(), &err)

	data, err := json.Marshal(fetchJob{
		FeedID:          feed.ID,
		Name:            feed.Name,
		URL:             feed.URL,
		Lang:            string(feed.Lang),
		IntervalSeconds: int64(feed.Interval / time.Second),
	})
	if err != nil {
		return fmt.Errorf("encode job of feed %s: %w", feed.ID, err)
	}

	_, err = n.js.Publish(ctx, fmt.Sprintf(fetchSubject, partition, feed.ID), data)
	var apiErr *jetstream.APIError
	if errors.As(err, &apiErr) && apiErr.ErrorCode == storeFailedCode && apiErr.Description == subjectFullDescription {
		return domain.ErrJobPending
	}
	if err != nil {
		return fmt.Errorf("publish job of feed %s: %w", feed.ID, err)
	}
	return nil
}
