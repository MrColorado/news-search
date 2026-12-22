package repository

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/nats-io/nats.go/jetstream"

	"github.com/MrColorado/news-search/domain"
)

const (
	fetchStream  = "FETCH"
	fetchSubject = "fetch.%d.%s"

	// One durable consumer per partition, delivering one job at a time.
	fetchConsumer = "fetch-p%d"
	fetchFilter   = "fetch.%d.>"
	fetchAckWait  = 60 * time.Second

	articlesStream   = "ARTICLES"
	articlesSubject  = "articles"
	articlesMaxAge   = 30 * 24 * time.Hour
	articlesMaxBytes = 1 << 30

	// A batch is what arrived in the time window after its first message.
	articlesBatchSize = 100
	articlesBatchWait = time.Second
	// How often an idle consumption checks that it still reads the same stream.
	articlesCheckInterval = 5 * time.Second
	// The ordered consumer reconnects by itself, forever and ignoring the context, unless bounded.
	articlesResetAttempts = 3

	operationEnsureFetchStream    = "ensure_fetch_stream"
	operationPublishFetchJob      = "publish_fetch_job"
	operationEnsureArticlesStream = "ensure_articles_stream"
	operationPublishArticle       = "publish_article"
	operationArticleStreamCreated = "article_stream_created"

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

type articleMessage struct {
	ID          string    `json:"id"`
	URL         string    `json:"url"`
	Title       string    `json:"title"`
	Summary     string    `json:"summary"`
	Text        string    `json:"text"`
	Source      string    `json:"source"`
	Lang        string    `json:"lang"`
	PublishedAt time.Time `json:"published_at,omitzero"`
	FetchedAt   time.Time `json:"fetched_at"`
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

func (n *NATS) EnsureArticlesStream(ctx context.Context) (err error) {
	defer observeNATS(operationEnsureArticlesStream, time.Now(), &err)

	// DiscardNew: a full stream refuses the article rather than dropping one not indexed yet.
	_, err = n.js.CreateOrUpdateStream(ctx, jetstream.StreamConfig{
		Name:      articlesStream,
		Subjects:  []string{articlesSubject},
		Retention: jetstream.LimitsPolicy,
		Storage:   jetstream.FileStorage,
		MaxAge:    articlesMaxAge,
		MaxBytes:  articlesMaxBytes,
		Discard:   jetstream.DiscardNew,
	})
	if err != nil {
		return fmt.Errorf("create stream %s: %w", articlesStream, err)
	}
	return nil
}

// PublishArticle returns once the stream has stored the article.
func (n *NATS) PublishArticle(ctx context.Context, article domain.Article) (err error) {
	start := time.Now()
	truncated := false
	defer func() { observeArticle(start, truncated, err) }()

	message := articleMessage{
		ID:          article.ID,
		URL:         article.URL,
		Title:       article.Title,
		Summary:     article.Summary,
		Text:        article.Text,
		Source:      article.Source,
		Lang:        string(article.Lang),
		PublishedAt: article.PublishedAt,
		FetchedAt:   article.FetchedAt,
	}
	var data []byte
	data, truncated, err = encodeWithin(message, int(n.js.Conn().MaxPayload()))
	if err != nil {
		return fmt.Errorf("encode article %s: %w", article.ID, err)
	}
	if _, err := n.js.Publish(ctx, articlesSubject, data); err != nil {
		return fmt.Errorf("publish article %s: %w", article.ID, err)
	}
	return nil
}

// encodeWithin cuts the text, then the summary, of a message the server would refuse.
func encodeWithin(message articleMessage, limit int) ([]byte, bool, error) {
	data, err := json.Marshal(message)
	truncated := false
	// Escaping makes the encoded size grow unevenly: cut in proportion until it fits.
	for err == nil && len(data) > limit && (message.Text != "" || message.Summary != "") {
		if message.Text != "" {
			message.Text = truncate(message.Text, len(message.Text)*limit/len(data))
		} else {
			message.Summary = truncate(message.Summary, len(message.Summary)*limit/len(data))
		}
		truncated = true
		data, err = json.Marshal(message)
	}
	return data, truncated, err
}

// truncate keeps at most size bytes, without splitting a character.
func truncate(text string, size int) string {
	for size < len(text) && size > 0 && !utf8.RuneStart(text[size]) {
		size--
	}
	return text[:size]
}

// ConsumeFetchJobs calls handle for one job of the partition at a time, until ctx is done.
func (n *NATS) ConsumeFetchJobs(ctx context.Context, partition int, handle func(context.Context, domain.Delivery)) error {
	name := fmt.Sprintf(fetchConsumer, partition)
	consumer, err := n.js.CreateOrUpdateConsumer(ctx, fetchStream, jetstream.ConsumerConfig{
		Durable:       name,
		FilterSubject: fmt.Sprintf(fetchFilter, partition),
		AckPolicy:     jetstream.AckExplicitPolicy,
		AckWait:       fetchAckWait,
		MaxAckPending: 1,
	})
	if err != nil {
		return fmt.Errorf("create consumer %s: %w", name, err)
	}

	consumption, err := consumer.Consume(func(message jetstream.Msg) {
		handle(ctx, deliveryOf(message))
	}, jetstream.PullMaxMessages(1))
	if err != nil {
		return fmt.Errorf("consume %s: %w", name, err)
	}

	select {
	case <-ctx.Done():
		consumption.Stop()
		<-consumption.Closed()
		return nil
	case <-consumption.Closed():
		return fmt.Errorf("consumer %s stopped", name)
	}
}

func deliveryOf(message jetstream.Msg) domain.Delivery {
	delivery := domain.Delivery{
		InProgress: func(context.Context) error { return message.InProgress() },
		Done:       message.DoubleAck,
		Drop:       func(context.Context) error { return message.Term() },
	}
	var job fetchJob
	if err := json.Unmarshal(message.Data(), &job); err != nil {
		delivery.Invalid = fmt.Errorf("decode job on %s: %w", message.Subject(), err)
		return delivery
	}
	delivery.Job = domain.FetchJob{
		FeedID:   job.FeedID,
		Name:     job.Name,
		URL:      job.URL,
		Lang:     domain.Language(job.Lang),
		Interval: time.Duration(job.IntervalSeconds) * time.Second,
	}
	return delivery
}

// ArticleStreamCreated tells streams apart: a recreated one numbers its messages from 1 again.
func (n *NATS) ArticleStreamCreated(ctx context.Context) (created time.Time, err error) {
	defer observeNATS(operationArticleStreamCreated, time.Now(), &err)

	stream, err := n.js.Stream(ctx, articlesStream)
	if err != nil {
		return time.Time{}, fmt.Errorf("get stream %s: %w", articlesStream, err)
	}
	return stream.CachedInfo().Created, nil
}

// ConsumeArticles hands the messages after the sequence to handle, in order and in batches.
// Nothing is acked: the caller keeps the position.
// It returns nil when ctx is done, and an error when handle or the consumer fails, or when the
// stream is no longer the one created at the given time.
func (n *NATS) ConsumeArticles(ctx context.Context, created time.Time, after uint64, handle func(context.Context, []domain.ArticleDelivery) error) error {
	consumer, err := n.js.OrderedConsumer(ctx, articlesStream, jetstream.OrderedConsumerConfig{
		DeliverPolicy:    jetstream.DeliverByStartSequencePolicy,
		OptStartSeq:      after + 1,
		MaxResetAttempts: articlesResetAttempts,
	})
	if err != nil {
		return fmt.Errorf("create consumer of %s: %w", articlesStream, err)
	}
	messages, err := consumer.Messages()
	if err != nil {
		return fmt.Errorf("consume %s: %w", articlesStream, err)
	}
	defer messages.Stop()

	for {
		deliveries, err := nextArticles(ctx, messages)
		if ctx.Err() != nil {
			return nil
		}
		if err != nil {
			return fmt.Errorf("read %s: %w", articlesStream, err)
		}
		// Checked before the batch is written: a recreated stream has its own sequences.
		current, err := n.ArticleStreamCreated(ctx)
		if err != nil {
			return err
		}
		if !current.Equal(created) {
			return fmt.Errorf("stream %s was recreated", articlesStream)
		}
		if len(deliveries) == 0 {
			continue
		}
		if err := handle(ctx, deliveries); err != nil {
			return err
		}
	}
}

// nextArticles waits for a message, then gathers those that follow it closely.
// It returns none when no message came within the check interval.
func nextArticles(ctx context.Context, messages jetstream.MessagesContext) ([]domain.ArticleDelivery, error) {
	var deliveries []domain.ArticleDelivery
	waitCtx, cancelIdle := context.WithTimeout(ctx, articlesCheckInterval)
	defer cancelIdle()
	for len(deliveries) < articlesBatchSize {
		message, err := messages.Next(jetstream.NextContext(waitCtx))
		if errors.Is(err, context.DeadlineExceeded) {
			break
		}
		if err != nil {
			return nil, err
		}
		delivery, err := articleDeliveryOf(message)
		if err != nil {
			return nil, err
		}
		deliveries = append(deliveries, delivery)
		if len(deliveries) == 1 {
			var cancel context.CancelFunc
			waitCtx, cancel = context.WithTimeout(ctx, articlesBatchWait)
			defer cancel()
		}
	}
	return deliveries, nil
}

func articleDeliveryOf(message jetstream.Msg) (domain.ArticleDelivery, error) {
	metadata, err := message.Metadata()
	if err != nil {
		return domain.ArticleDelivery{}, fmt.Errorf("metadata of a message on %s: %w", message.Subject(), err)
	}
	delivery := domain.ArticleDelivery{Sequence: metadata.Sequence.Stream}

	var article articleMessage
	if err := json.Unmarshal(message.Data(), &article); err != nil {
		delivery.Invalid = fmt.Errorf("decode article: %w", err)
		return delivery, nil
	}
	lang := domain.Language(article.Lang)
	switch {
	case article.ID == "":
		delivery.Invalid = errors.New("article without an id")
	case lang != domain.LanguageEN && lang != domain.LanguageFR:
		delivery.Invalid = fmt.Errorf("article %s: unsupported language %q", article.ID, article.Lang)
	case article.FetchedAt.IsZero():
		delivery.Invalid = fmt.Errorf("article %s: no fetch time", article.ID)
	default:
		delivery.Article = domain.Article{
			ID:          article.ID,
			URL:         article.URL,
			Title:       article.Title,
			Summary:     article.Summary,
			Text:        article.Text,
			Source:      article.Source,
			Lang:        lang,
			PublishedAt: article.PublishedAt,
			FetchedAt:   article.FetchedAt,
		}
	}
	return delivery, nil
}
