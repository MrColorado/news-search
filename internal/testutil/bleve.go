package testutil

import (
	"testing"

	"github.com/blevesearch/bleve/v2"
	"github.com/blevesearch/bleve/v2/mapping"
	"github.com/stretchr/testify/require"
)

// BleveIndex returns an empty index held in memory.
func BleveIndex(t *testing.T, indexMapping mapping.IndexMapping) bleve.Index {
	t.Helper()

	index, err := bleve.NewMemOnly(indexMapping)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, index.Close()) })
	return index
}
