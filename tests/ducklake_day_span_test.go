// ducklake_day_span_test.go proves the day-span write bound (scale review R3
// #13) end-to-end on a real embedded DuckLake: a backdated offline-flush
// snapshot spanning many UTC days is written in day-disjoint parts (bounding
// the per-transaction partition/file fan-out), and a crash between parts
// still recovers exactly-once — the parts ride the same idempotent
// intermediate-window machinery as #1c pagination.
package tests

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/DIMO-Network/dq/internal/materializer"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDuckLake_DaySpanSplitCrashBetweenPartsRecoversExactlyOnce(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	subject := fmt.Sprintf("did:erc721:137:%s:94", vehicleNFT.Hex())

	// One raw event per day for 6 days back — a device flushing an offline
	// buffer. All 6 land in one snapshot span.
	base := time.Now().UTC().AddDate(0, 0, -7).Truncate(24 * time.Hour)
	for i := range 6 {
		ts := base.AddDate(0, 0, i).Add(time.Hour)
		seedRawStatus(t, db, fmt.Sprintf("ds-%d", i), subject, ts, speedAt(ts, float64(10+i)))
	}

	// maxDays=2 -> the (final) window splits into 3 day-disjoint parts.
	// Crash after the first part commits.
	mat1, err := materializer.NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.NoError(t, err)
	mat1.WithMaxDaysPerWindow(2)
	crashErr := errors.New("injected crash between day-span parts")
	crashed := false
	mat1.WithWindowCommitHook(func(int) error {
		if !crashed {
			crashed = true
			return crashErr
		}
		return nil
	})
	runner1 := materializer.New(materializer.Config{ChainID: 137, VehicleNFTAddress: vehicleNFT}, zerolog.Nop()).WithDuckLake(mat1)
	_, err = runner1.RunOnce(ctx)
	require.Error(t, err, "the pass fails on the injected crash between parts")
	require.True(t, crashed)

	// Partial durability, cursor NOT advanced.
	partial := countSpeedRows(t, ctx, db, subject)
	assert.Equal(t, 2, partial, "exactly the first 2-day part is durable")
	assert.EqualValues(t, 0, readCursor(t, ctx, db), "cursor must not advance on a partial span")

	// Restart replays the whole span; anti-join collapses the landed part;
	// exactly-once end state, cursor advanced.
	mat2, err := materializer.NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.NoError(t, err)
	mat2.WithMaxDaysPerWindow(2)
	runner2 := materializer.New(materializer.Config{ChainID: 137, VehicleNFTAddress: vehicleNFT}, zerolog.Nop()).WithDuckLake(mat2)
	drainRunner(t, ctx, runner2)
	assert.Equal(t, 6, countSpeedRows(t, ctx, db, subject), "restart converges to exactly six rows")
	assert.Positive(t, readCursor(t, ctx, db), "cursor advanced after the span completed")

	// The rollup built over the split, replayed span must agree with a full
	// recompute: count == 6 distinct (subject,name,timestamp) rows. Since dq#55
	// the daily refresh is the rollup's only writer (the per-part incremental
	// fold this once checked is gone), so run it over today's boundary, which
	// covers every seeded day.
	refreshRollup(t, ctx, mat2, time.Now().UTC().Truncate(24*time.Hour))
	var rollupCount int
	require.NoError(t, db.QueryRowContext(ctx,
		"SELECT count FROM lake.signals_latest WHERE subject = ? AND name = 'speed'", subject).Scan(&rollupCount))
	assert.Equal(t, 6, rollupCount, "the rollup over a split, crash-replayed span must count each reading once")
	assertRollupMatchesOracle(t, ctx, db)
}

func TestDuckLake_DaySpanSplitCleanRun(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	subject := fmt.Sprintf("did:erc721:137:%s:95", vehicleNFT.Hex())

	base := time.Now().UTC().AddDate(0, 0, -5).Truncate(24 * time.Hour)
	for i := range 5 {
		ts := base.AddDate(0, 0, i).Add(time.Hour)
		seedRawStatus(t, db, fmt.Sprintf("dsc-%d", i), subject, ts, speedAt(ts, float64(20+i)))
	}

	mat, err := materializer.NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.NoError(t, err)
	mat.WithMaxDaysPerWindow(2)
	parts := 0
	mat.WithWindowCommitHook(func(int) error { parts++; return nil })
	runner := materializer.New(materializer.Config{ChainID: 137, VehicleNFTAddress: vehicleNFT}, zerolog.Nop()).WithDuckLake(mat)
	require.Positive(t, drainRunner(t, ctx, runner))

	assert.Equal(t, 5, countSpeedRows(t, ctx, db, subject))
	assert.Equal(t, 2, parts, "5 days at maxDays=2 -> 3 parts: 2 intermediate (hook) + 1 final commit")
}
