// Package testutil starts the real components the repository tests run against.
package testutil

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/redis/rueidis"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

const (
	valkeyImage   = "valkey/valkey:9-alpine"
	valkeyPort    = "6379/tcp"
	valkeyTimeout = 2 * time.Minute
)

// The container outlives each test: testcontainers removes it when the test binary exits.
var valkeyAddr = sync.OnceValues(func() (string, error) {
	ctx, cancel := context.WithTimeout(context.Background(), valkeyTimeout)
	defer cancel()

	container, err := testcontainers.Run(ctx, valkeyImage,
		testcontainers.WithExposedPorts(valkeyPort),
		// The log line comes before Docker forwards the port on the host.
		testcontainers.WithWaitStrategy(
			wait.ForLog("Ready to accept connections"),
			wait.ForListeningPort(valkeyPort).SkipInternalCheck(),
		),
	)
	if err != nil {
		return "", err
	}
	return container.PortEndpoint(ctx, valkeyPort, "")
})

// Valkey returns a client on an empty database.
func Valkey(t *testing.T) rueidis.Client {
	t.Helper()

	addr, err := valkeyAddr()
	require.NoError(t, err)
	client, err := rueidis.NewClient(rueidis.ClientOption{InitAddress: []string{addr}, DisableCache: true})
	require.NoError(t, err)
	t.Cleanup(client.Close)
	require.NoError(t, client.Do(t.Context(), client.B().Flushall().Build()).Error())
	return client
}
