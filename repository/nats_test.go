package repository_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/nats-io/nats.go/jetstream"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/MrColorado/news-search/domain"
	"github.com/MrColorado/news-search/internal/testutil"
	"github.com/MrColorado/news-search/repository"
)

func TestNATSFetchJobs(t *testing.T) {
	const partition = 59

	ctx := t.Context()
	js := testutil.JetStream(t)
	nats := repository.NewNATS(js)
	require.NoError(t, nats.EnsureFetchStream(ctx))

	feed, err := domain.NewFeed("Le Monde", "https://www.lemonde.fr/rss/une.xml", domain.LanguageFR, 0)
	require.NoError(t, err)
	other, err := domain.NewFeed("BBC", "https://feeds.bbci.co.uk/news/rss.xml", domain.LanguageEN, 0)
	require.NoError(t, err)

	require.NoError(t, nats.PublishFetchJob(ctx, feed, partition))
	assert.ErrorIs(t, nats.PublishFetchJob(ctx, feed, partition), domain.ErrJobPending)

	stream, err := js.Stream(ctx, "FETCH")
	require.NoError(t, err)
	consumer, err := stream.CreateConsumer(ctx, jetstream.ConsumerConfig{AckPolicy: jetstream.AckExplicitPolicy})
	require.NoError(t, err)
	message, err := consumer.Next()
	require.NoError(t, err)
	assert.Equal(t, "fetch.59.25c31057212aad17", message.Subject())
	assert.JSONEq(t, `{
		"feed_id": "25c31057212aad17",
		"name": "Le Monde",
		"url": "https://www.lemonde.fr/rss/une.xml",
		"lang": "fr",
		"interval_seconds": 300
	}`, string(message.Data()))

	assert.ErrorIs(t, nats.PublishFetchJob(ctx, feed, partition), domain.ErrJobPending, "delivered but not acked")
	require.NoError(t, message.DoubleAck(ctx))
	require.NoError(t, nats.PublishFetchJob(ctx, feed, partition))

	require.NoError(t, nats.EnsureFetchStream(ctx))
	assert.ErrorIs(t, nats.PublishFetchJob(ctx, feed, partition), domain.ErrJobPending, "job kept")

	config := stream.CachedInfo().Config
	config.MaxMsgs = 1
	_, err = js.UpdateStream(ctx, config)
	require.NoError(t, err)
	err = nats.PublishFetchJob(ctx, other, partition)
	require.Error(t, err)
	assert.NotErrorIs(t, err, domain.ErrJobPending, "a full stream is a failure")

	assert.Contains(t, labelsOf(t, prometheus.DefaultGatherer, "test_nats_response_time_seconds"),
		map[string]string{"operation": "publish_fetch_job", "result": "already_pending"})
}

func TestNATSPublishArticle(t *testing.T) {
	ctx := t.Context()
	js := testutil.JetStream(t)
	nats := repository.NewNATS(js)
	require.NoError(t, nats.EnsureArticlesStream(ctx))

	article := domain.Article{
		ID:        "abc",
		URL:       "https://www.lemonde.fr/a",
		Title:     "Titre",
		Summary:   "Résumé",
		Text:      "Texte",
		Source:    "Le Monde",
		Lang:      domain.LanguageFR,
		FetchedAt: time.Date(2026, 12, 22, 10, 0, 0, 0, time.UTC),
	}
	require.NoError(t, nats.PublishArticle(ctx, article))

	stream, err := js.Stream(ctx, "ARTICLES")
	require.NoError(t, err)
	message, err := stream.GetLastMsgForSubject(ctx, "articles")
	require.NoError(t, err)
	assert.JSONEq(t, `{
		"id": "abc",
		"url": "https://www.lemonde.fr/a",
		"title": "Titre",
		"summary": "Résumé",
		"text": "Texte",
		"source": "Le Monde",
		"lang": "fr",
		"fetched_at": "2026-12-22T10:00:00Z"
	}`, string(message.Data))

	config := stream.CachedInfo().Config
	assert.Equal(t, jetstream.DiscardNew, config.Discard, "an article not indexed yet is never dropped")
	assert.Equal(t, jetstream.LimitsPolicy, config.Retention)
	assert.Equal(t, 30*24*time.Hour, config.MaxAge)
	assert.Equal(t, int64(1<<30), config.MaxBytes)

	// The test server keeps the 1 MiB default: the text is cut to fit, escaping included.
	article.Text = strings.Repeat("é<", 1<<20)
	require.NoError(t, nats.PublishArticle(ctx, article))
	message, err = stream.GetLastMsgForSubject(ctx, "articles")
	require.NoError(t, err)
	var stored struct {
		Summary string `json:"summary"`
		Text    string `json:"text"`
	}
	require.NoError(t, json.Unmarshal(message.Data, &stored))
	assert.Equal(t, "Résumé", stored.Summary)
	assert.Greater(t, len(stored.Text), 100_000)
	assert.True(t, strings.HasPrefix(article.Text, stored.Text), "cut between two characters")
	assert.Contains(t, labelsOf(t, prometheus.DefaultGatherer, "test_nats_response_time_seconds"),
		map[string]string{"operation": "publish_article", "result": "truncated"})
}

func TestNATSConsumeFetchJobs(t *testing.T) {
	const (
		partition = 3
		wait      = 5 * time.Second
		quiet     = 300 * time.Millisecond
	)

	ctx := t.Context()
	js := testutil.JetStream(t)
	nats := repository.NewNATS(js)
	require.NoError(t, nats.EnsureFetchStream(ctx))

	first, err := domain.NewFeed("Le Monde", "https://www.lemonde.fr/rss/une.xml", domain.LanguageFR, 0)
	require.NoError(t, err)
	second, err := domain.NewFeed("BBC", "https://feeds.bbci.co.uk/news/rss.xml", domain.LanguageEN, 0)
	require.NoError(t, err)
	require.NoError(t, nats.PublishFetchJob(ctx, first, partition))
	require.NoError(t, nats.PublishFetchJob(ctx, second, partition))
	require.NoError(t, nats.PublishFetchJob(ctx, first, partition+1))
	_, err = js.Publish(ctx, "fetch.3.bad", []byte("not json"))
	require.NoError(t, err)

	deliveries := make(chan domain.Delivery, 10)
	consumeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	stopped := make(chan error, 1)
	go func() {
		stopped <- nats.ConsumeFetchJobs(consumeCtx, partition, func(_ context.Context, delivery domain.Delivery) {
			deliveries <- delivery
		})
	}()
	next := func() domain.Delivery {
		select {
		case delivery := <-deliveries:
			return delivery
		case <-time.After(wait):
			require.FailNow(t, "no delivery")
			return domain.Delivery{}
		}
	}

	delivery := next()
	require.NoError(t, delivery.Invalid)
	assert.Equal(t, domain.FetchJob{
		FeedID:   first.ID,
		Name:     first.Name,
		URL:      first.URL,
		Lang:     first.Lang,
		Interval: first.Interval,
	}, delivery.Job)
	require.NoError(t, delivery.InProgress(ctx))
	select {
	case <-deliveries:
		require.FailNow(t, "a second job arrived before the first was done")
	case <-time.After(quiet):
	}
	require.NoError(t, delivery.Done(ctx))

	delivery = next()
	assert.Equal(t, second.ID, delivery.Job.FeedID)
	require.NoError(t, delivery.Done(ctx))

	delivery = next()
	require.Error(t, delivery.Invalid)
	require.NoError(t, delivery.Drop(ctx))

	stream, err := js.Stream(ctx, "FETCH")
	require.NoError(t, err)
	assert.Eventually(t, func() bool {
		info, err := stream.Info(ctx)
		return err == nil && info.State.Msgs == 1
	}, wait, 20*time.Millisecond, "only the job of the other partition is left")

	cancel()
	select {
	case err := <-stopped:
		assert.NoError(t, err)
	case <-time.After(wait):
		require.FailNow(t, "still consuming after cancel")
	}
}
