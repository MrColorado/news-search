package repository_test

import (
	"testing"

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
