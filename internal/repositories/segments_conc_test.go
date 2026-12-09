package repositories

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/DIMO-Network/dq/internal/graph/model"
	"github.com/DIMO-Network/dq/internal/service/qtypes"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Scale review R3 #12: segments/dailyActivity used to run their two batch
// queries (aggregations + event counts) in an errgroup — 2 pooled DuckDB
// connections per request against a 6-conn pool the global admission limiter
// (16) knows nothing about: 3 concurrent requests pinned the whole pool while
// admission kept admitting. The helper now runs the two queries sequentially:
// one conn per request, admission math holds, total work unchanged.
func TestSegmentBatchQueriesRunSequentially(t *testing.T) {
	t.Parallel()
	var active, maxActive int
	track := func() func() {
		active++
		if active > maxActive {
			maxActive = active
		}
		return func() { active-- }
	}

	var aggs []*qtypes.AggSignalForRange
	var counts []*qtypes.EventCountForRange
	err := runSegmentBatchQueries(context.Background(),
		func(context.Context) error {
			defer track()()
			time.Sleep(5 * time.Millisecond)
			aggs = []*qtypes.AggSignalForRange{{}}
			return nil
		},
		func(context.Context) error {
			defer track()()
			time.Sleep(5 * time.Millisecond)
			counts = []*qtypes.EventCountForRange{{}}
			return nil
		})
	require.NoError(t, err)
	assert.Equal(t, 1, maxActive, "the two batch queries must not hold 2 pooled conns concurrently (R3 #12)")
	assert.Len(t, aggs, 1)
	assert.Len(t, counts, 1)
}

func TestSegmentBatchQueriesFirstErrorShortCircuits(t *testing.T) {
	t.Parallel()
	boom := errors.New("boom")
	second := false
	err := runSegmentBatchQueries(context.Background(),
		func(context.Context) error { return boom },
		func(context.Context) error { second = true; return nil })
	require.ErrorIs(t, err, boom)
	assert.False(t, second, "second query must not run after the first fails")
}

// Compile-time guard that the fake still satisfies the interface used by the
// segment path (it carries the new GetEvents limit param).
var _ = func() Backend { return &fakeBackend{} }

var _ = model.EventFilter{}
