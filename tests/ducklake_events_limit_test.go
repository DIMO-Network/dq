// ducklake_events_limit_test.go proves the Events query path is bounded
// (scale review R3 #4): GetEvents enforces a row limit server-side so an
// unbounded [from,to) window on a high-rate event producer cannot materialize
// millions of rows in one response, pin a pooled connection for a full-history
// sort, and blow the heap. Newest rows win (ORDER BY timestamp DESC), so a
// truncated caller pages by moving `to` below the oldest returned timestamp.
package tests

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/DIMO-Network/dq/internal/materializer"
	"github.com/DIMO-Network/dq/internal/service/duck"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDuckLake_GetEventsEnforcesLimit(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	svc := newLakeService(t, dir)
	db := svc.DB()
	subject := fmt.Sprintf("did:erc721:137:%s:77", vehicleNFT.Hex())
	day := time.Now().UTC().AddDate(0, 0, -2).Truncate(24 * time.Hour)

	// 8 distinct events, one per hour.
	const total = 8
	for i := range total {
		ts := day.Add(time.Duration(i+1) * time.Hour)
		seedRawEvent(t, svc, deviceEvents(fmt.Sprintf("lim-%d", i), subject, ts, eventAt(evEngineBlock, ts)))
	}

	mat, err := materializer.NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.NoError(t, err)
	runner := materializer.New(materializer.Config{ChainID: 137, VehicleNFTAddress: vehicleNFT}, zerolog.Nop()).
		WithDuckLake(mat)
	require.Equal(t, total, drainRunner(t, ctx, runner))

	q := duck.NewLakeQueries(svc)
	from, to := day, day.Add(24*time.Hour)

	// limit < matching rows: exactly limit rows, newest first.
	events, err := q.GetEvents(ctx, subject, from, to, nil, 3)
	require.NoError(t, err)
	require.Len(t, events, 3)
	assert.True(t, events[0].Data.Timestamp.After(events[2].Data.Timestamp),
		"events must be newest-first so a truncated caller can page by moving `to`")
	assert.True(t, events[0].Data.Timestamp.Equal(day.Add(total*time.Hour)),
		"the newest row must survive truncation")

	// limit > matching rows: all rows, no padding.
	events, err = q.GetEvents(ctx, subject, from, to, nil, 100)
	require.NoError(t, err)
	assert.Len(t, events, total)

	// limit <= 0 falls back to the server default cap (never unbounded).
	events, err = q.GetEvents(ctx, subject, from, to, nil, 0)
	require.NoError(t, err)
	assert.Len(t, events, total, "limit<=0 must apply the default cap, not return zero rows")
}

// The repository layer clamps the client-supplied limit into (0, maxEventQueryLimit]
// before it reaches SQL: nil/0/negative -> default, absurd -> max.
func TestEventLimitClamp(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name string
		in   *int
		want int
	}{
		{"nil -> default", nil, duck.DefaultEventQueryLimit},
		{"zero -> default", ptr(0), duck.DefaultEventQueryLimit},
		{"negative -> default", ptr(-5), duck.DefaultEventQueryLimit},
		{"in range", ptr(42), 42},
		{"above max -> max", ptr(duck.MaxEventQueryLimit + 1), duck.MaxEventQueryLimit},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, duck.ClampEventLimit(tc.in))
		})
	}
}
