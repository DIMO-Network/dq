// ducklake_source_lookback_test.go proves the source-filtered latest/summary
// fallbacks are bounded (scale review R3 #9): adding filter{source} to the
// metadata endpoints (latest, availableSignals, dataSummary) bypasses the
// signals_latest rollup — the rollup folds sources by construction — and fell
// back to an ENTIRE-history deduped base scan, turning the cheapest, most
// polled endpoints into a client-triggered full scan. The fallback now floors
// the scan at now-SOURCE_FILTER_LOOKBACK (default 90d, 0 disables), so the
// worst case is bounded by the lookback window instead of the vehicle's life.
package tests

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/DIMO-Network/dq/internal/graph/model"
	"github.com/DIMO-Network/dq/internal/materializer"
	"github.com/DIMO-Network/dq/internal/repositories"
	"github.com/DIMO-Network/dq/internal/service/duck"
	"github.com/DIMO-Network/model-garage/pkg/vss"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDuckLake_SourceFilterLookbackBoundsFallbacks(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	svc := newLakeService(t, dir)
	db := svc.DB()
	subject := fmt.Sprintf("did:erc721:137:%s:88", vehicleNFT.Hex())

	oldTS := time.Now().UTC().AddDate(0, 0, -30) // outside a 7d lookback
	newTS := time.Now().UTC().Add(-2 * time.Hour)

	seedRawStatus(t, db, "lb-old", subject, oldTS, speedAt(oldTS, 55))
	seedRawStatus(t, db, "lb-new", subject, newTS, speedAt(newTS, 99))

	mat, err := materializer.NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.NoError(t, err)
	runner := materializer.New(materializer.Config{ChainID: 137, VehicleNFTAddress: vehicleNFT}, zerolog.Nop()).
		WithDuckLake(mat)
	require.Positive(t, drainRunner(t, ctx, runner))

	// seedRawStatus writes with the default connection-license source; filter on it.
	srcFilter := &model.SignalFilter{Source: ptrStr(testSourceAddr(t, svc, subject))}

	// Bounded: a 7d lookback sees only the new row.
	bounded := duck.NewLakeQueries(svc).WithSourceFilterLookback(7 * 24 * time.Hour)
	sums, err := bounded.GetSignalSummaries(ctx, subject, srcFilter)
	require.NoError(t, err)
	require.Len(t, sums, 1)
	assert.Equal(t, uint64(1), sums[0].NumberOfSignals, "30d-old row must fall outside the 7d lookback")

	latest, err := bounded.GetLatestSignals(ctx, subject, &model.LatestSignalsArgs{
		SignalArgs:  model.SignalArgs{Subject: subject, Filter: srcFilter},
		SignalNames: map[string]struct{}{vss.FieldSpeed: {}},
	})
	require.NoError(t, err)
	require.Len(t, latest, 1)
	assert.Equal(t, 99.0, latest[0].Data.ValueNumber)

	// Disabled (0): full history — both rows counted.
	unbounded := duck.NewLakeQueries(svc).WithSourceFilterLookback(0)
	sums, err = unbounded.GetSignalSummaries(ctx, subject, srcFilter)
	require.NoError(t, err)
	require.Len(t, sums, 1)
	assert.Equal(t, uint64(2), sums[0].NumberOfSignals, "lookback 0 must disable the floor")

	// No source filter: rollup path, unaffected by the lookback (full history).
	// Since dq#55 the daily refresh is the rollup's only writer, so run it over
	// a boundary past both rows first.
	refreshRollup(t, ctx, mat, time.Now().UTC().Truncate(24*time.Hour).AddDate(0, 0, 1))
	sums, err = bounded.GetSignalSummaries(ctx, subject, nil)
	require.NoError(t, err)
	require.Len(t, sums, 1)
	assert.Equal(t, uint64(2), sums[0].NumberOfSignals, "the rollup path must not be floored")

	// availableSignals honors the floor the same way.
	names, err := bounded.GetAvailableSignals(ctx, subject, srcFilter)
	require.NoError(t, err)
	assert.Equal(t, []string{vss.FieldSpeed}, names)
}

func ptrStr(s string) *string { return &s }

// testSourceAddr returns the source address seedRawStatus stamps on rows, read
// back from the lake so the filter matches whatever the fixture wrote.
func testSourceAddr(t *testing.T, svc *duck.Service, subject string) string {
	t.Helper()
	var src string
	require.NoError(t, svc.DB().QueryRow(
		"SELECT source FROM lake.signals WHERE subject = ? LIMIT 1", subject).Scan(&src))
	return src
}

// dataSummary with a source filter reports one window: the signal summaries
// are floored at now-SOURCE_FILTER_LOOKBACK, so the event summaries and the
// top-level firstSeen are floored too. Without the filter all three cover
// full history.
func TestDuckLake_DataSummarySourceFilterFloorsEventsToo(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	subject := fmt.Sprintf("did:erc721:137:%s:87", vehicleNFT.Hex())

	oldTS := time.Now().UTC().AddDate(0, 0, -30).Truncate(time.Millisecond) // outside a 7d lookback
	newTS := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Millisecond)
	seedRawStatus(t, db, "ds-old", subject, oldTS, speedAt(oldTS, 55))
	seedRawStatus(t, db, "ds-new", subject, newTS, speedAt(newTS, 99))
	seedRawEvent(t, svc, deviceEvents("ds-ev-old", subject, oldTS, eventAt(evEngineBlock, oldTS)))
	seedRawEvent(t, svc, deviceEvents("ds-ev-new", subject, newTS, eventAt(evEngineBlock, newTS)))

	mat, err := materializer.NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.NoError(t, err)
	runner := materializer.New(materializer.Config{ChainID: 137, VehicleNFTAddress: vehicleNFT}, zerolog.Nop()).
		WithDuckLake(mat)
	require.Positive(t, drainRunner(t, ctx, runner))
	require.NoError(t, mat.FlushEventRollup(ctx))
	refreshRollup(t, ctx, mat, time.Now().UTC().Truncate(24*time.Hour).AddDate(0, 0, 1))

	q := duck.NewLakeQueries(svc).WithSourceFilterLookback(7 * 24 * time.Hour)
	repo, err := repositories.NewRepository(repositories.ComposeBackend(q, nil))
	require.NoError(t, err)

	srcFilter := &model.SignalFilter{Source: ptrStr(testSourceAddr(t, svc, subject))}
	sum, err := repo.GetDataSummary(ctx, subject, srcFilter)
	require.NoError(t, err)
	assert.Equal(t, uint64(1), sum.NumberOfSignals, "signals are floored at the 7d lookback")
	require.Len(t, sum.EventDataSummary, 1)
	assert.Equal(t, uint64(1), sum.EventDataSummary[0].NumberOfEvents, "events are floored at the same lookback")
	assert.True(t, sum.EventDataSummary[0].FirstSeen.Equal(newTS), "event firstSeen %s", sum.EventDataSummary[0].FirstSeen)
	assert.True(t, sum.FirstSeen.Equal(newTS), "top-level firstSeen %s must not reach outside the window", sum.FirstSeen)

	sum, err = repo.GetDataSummary(ctx, subject, nil)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), sum.NumberOfSignals)
	require.Len(t, sum.EventDataSummary, 1)
	assert.Equal(t, uint64(2), sum.EventDataSummary[0].NumberOfEvents, "without a source filter events cover full history")
	assert.True(t, sum.FirstSeen.Equal(oldTS), "top-level firstSeen %s", sum.FirstSeen)
}
