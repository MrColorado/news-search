package repository_test

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/MrColorado/news-search/internal/testutil"
	"github.com/MrColorado/news-search/repository"
)

func TestValkeySchedule(t *testing.T) {
	ctx := t.Context()
	valkey := repository.NewValkey(testutil.Valkey(t))
	now := time.Now()
	later := now.Add(time.Hour)

	due := func(at time.Time) []string {
		ids, err := valkey.DueFeeds(ctx, at)
		require.NoError(t, err)
		return ids
	}

	require.NoError(t, valkey.SyncSchedule(ctx, []string{"a", "b"}, now))
	assert.ElementsMatch(t, []string{"a", "b"}, due(now), "new feeds are due at once")

	require.NoError(t, valkey.PostponeFeed(ctx, "a", later))
	require.NoError(t, valkey.PostponeFeed(ctx, "unknown", now))
	require.NoError(t, valkey.SyncSchedule(ctx, []string{"a", "c"}, now))
	assert.Equal(t, []string{"c"}, due(now), "b is removed, a keeps its time, unknown is not created")
	assert.ElementsMatch(t, []string{"a", "c"}, due(later))

	assert.Contains(t, labelsOf(t, prometheus.DefaultGatherer, "test_valkey_response_time_seconds"),
		map[string]string{"operation": "due_feeds", "result": "ok"})
}

func labelsOf(t *testing.T, gatherer prometheus.Gatherer, name string) []map[string]string {
	t.Helper()

	families, err := gatherer.Gather()
	require.NoError(t, err)
	var all []map[string]string
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			all = append(all, labels)
		}
	}
	return all
}
