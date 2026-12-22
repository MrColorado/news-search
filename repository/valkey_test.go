package repository_test

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/MrColorado/news-search/domain"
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

func TestValkeyFetchState(t *testing.T) {
	ctx := t.Context()
	valkey := repository.NewValkey(testutil.Valkey(t))

	seen := func(id string) bool {
		found, err := valkey.IsSeen(ctx, id)
		require.NoError(t, err)
		return found
	}
	reserve := func(host string) bool {
		reserved, err := valkey.ReserveHost(ctx, host)
		require.NoError(t, err)
		return reserved
	}

	assert.False(t, seen("a"))
	require.NoError(t, valkey.MarkSeen(ctx, "a"))
	require.NoError(t, valkey.MarkSeen(ctx, "a"), "a redelivered job marks an article twice")
	assert.True(t, seen("a"))

	none, err := valkey.Validators(ctx, "f")
	require.NoError(t, err)
	assert.Empty(t, none)
	saved := domain.Validators{ETag: `"v1"`, LastModified: "Tue, 22 Dec 2026 10:00:00 GMT"}
	require.NoError(t, valkey.SaveValidators(ctx, "f", saved))
	got, err := valkey.Validators(ctx, "f")
	require.NoError(t, err)
	assert.Equal(t, saved, got)

	assert.True(t, reserve("h"))
	assert.False(t, reserve("h"), "one request at a time")
	assert.True(t, reserve("other"))
	assert.Eventually(t, func() bool { return reserve("h") }, 2*time.Second, 50*time.Millisecond)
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
