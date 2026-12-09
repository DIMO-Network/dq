// ducklake_events_limit_test.go proves the Events query path is bounded
// (scale review R3 #4): GetEvents enforces a row limit server-side so an
// unbounded [from,to) window on a high-rate event producer cannot materialize
// millions of rows in one response, pin a pooled connection for a full-history
// sort, and blow the heap. Newest rows win (ORDER BY timestamp DESC), so a
// truncated caller pages with the recipe in schema/events.graphqls.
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

	// The query layer's limit<=0 (internal callers only; the API rejects it)
	// applies the default cap, never unbounded.
	events, err = q.GetEvents(ctx, subject, from, to, nil, 0)
	require.NoError(t, err)
	assert.Len(t, events, total, "limit<=0 must apply the default cap, not return zero rows")
}

// The events API takes limit in [1, MaxEventQueryLimit] (omitted: the
// default). Anything else is a GraphQL error that names the bounds, never a
// silent clamp: a caller who asked for 50000 and got 10000 would read the
// result as complete.
func TestEventsGraphQL_RejectsLimitOutsideBounds(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	_, err := materializer.NewDuckLakeMaterializer(ctx, svc.DB(), zerolog.Nop())
	require.NoError(t, err)
	gql := newGraphQLClient(t, svc)
	subject := fmt.Sprintf("did:erc721:137:%s:78", vehicleNFT.Hex())

	query := func(limit string) error {
		var resp struct{ Events []struct{ Name string } }
		return gql.Post(fmt.Sprintf(`{ events(subject: %q, from: "2026-01-01T00:00:00Z", to: "2026-02-01T00:00:00Z"%s) { name } }`,
			subject, limit), &resp)
	}
	for _, bad := range []int{0, -5, duck.MaxEventQueryLimit + 1, 50000} {
		err := query(fmt.Sprintf(", limit: %d", bad))
		require.Error(t, err, "limit %d", bad)
		assert.Contains(t, err.Error(), fmt.Sprintf("between 1 and %d", duck.MaxEventQueryLimit), "limit %d", bad)
	}
	for _, good := range []string{"", ", limit: 1", fmt.Sprintf(", limit: %d", duck.MaxEventQueryLimit)} {
		assert.NoError(t, query(good), "limit%q", good)
	}
}

// Events sharing a timestamp come back in one fixed order (name, then source),
// and the paging recipe in schema/events.graphqls (next `to` = oldest returned
// timestamp + 1µs, skip events already seen) loses nothing when a page ends
// in the middle of a tie.
func TestDuckLake_GetEventsTieOrderAndPaging(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	subject := fmt.Sprintf("did:erc721:137:%s:79", vehicleNFT.Hex())
	day := time.Now().UTC().AddDate(0, 0, -2).Truncate(24 * time.Hour)
	t1, t2, t3, t4 := day.Add(time.Hour), day.Add(2*time.Hour), day.Add(3*time.Hour), day.Add(4*time.Hour)

	seed := func(id, source string, ts time.Time, names ...string) {
		evs := make([]map[string]any, len(names))
		for i, n := range names {
			evs[i] = eventAt(n, ts)
		}
		ev := deviceEvents(id, subject, ts, evs...)
		ev.Source = source
		seedRawEvent(t, svc, ev)
	}
	// Inserted out of order so storage order cannot pass for the tiebreak.
	seed("tie-4b", "0xSourceB", t4, "behavior.harshBraking")
	seed("tie-4a", "0xSourceA", t4, "behavior.harshBraking", "security.engineBlock")
	seed("tie-3", "0xSourceA", t3, "security.engineUnblock", "behavior.harshCornering", "behavior.harshAcceleration")
	seed("tie-2", "0xSourceA", t2, "behavior.harshBraking")
	seed("tie-1", "0xSourceA", t1, "behavior.harshBraking")

	mat, err := materializer.NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.NoError(t, err)
	runner := materializer.New(materializer.Config{ChainID: 137, VehicleNFTAddress: vehicleNFT}, zerolog.Nop()).
		WithDuckLake(mat)
	require.Positive(t, drainRunner(t, ctx, runner))

	type key struct {
		ts           time.Time
		name, source string
	}
	want := []key{
		{t4, "behavior.harshBraking", "0xSourceA"},
		{t4, "behavior.harshBraking", "0xSourceB"},
		{t4, "security.engineBlock", "0xSourceA"},
		{t3, "behavior.harshAcceleration", "0xSourceA"},
		{t3, "behavior.harshCornering", "0xSourceA"},
		{t3, "security.engineUnblock", "0xSourceA"},
		{t2, "behavior.harshBraking", "0xSourceA"},
		{t1, "behavior.harshBraking", "0xSourceA"},
	}
	q := duck.NewLakeQueries(svc)
	from, to := day, day.Add(24*time.Hour)

	all, err := q.GetEvents(ctx, subject, from, to, nil, 100)
	require.NoError(t, err)
	got := make([]key, len(all))
	for i, e := range all {
		got[i] = key{e.Data.Timestamp, e.Data.Name, e.Source}
	}
	require.Equal(t, want, got, "newest first, ties by name then source")

	// Page with limit 4: the first page ends after two of t3's three events.
	const limit = 4
	seen := map[key]bool{}
	var paged []key
	pageTo := to
	for range 10 {
		page, err := q.GetEvents(ctx, subject, from, pageTo, nil, limit)
		require.NoError(t, err)
		for _, e := range page {
			k := key{e.Data.Timestamp, e.Data.Name, e.Source}
			if !seen[k] {
				seen[k] = true
				paged = append(paged, k)
			}
		}
		if len(page) < limit {
			break
		}
		pageTo = page[len(page)-1].Data.Timestamp.Add(time.Microsecond)
	}
	assert.Equal(t, want, paged, "paging across the t3 tie must return every event once, in order")
}
