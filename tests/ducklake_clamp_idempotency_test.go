// ducklake_clamp_idempotency_test.go proves the decoded-layer clamp (R3 #2)
// preserves the pipeline's idempotency contracts across the two seams the
// adversarial review flagged:
//
//  1. INTRA-BATCH: a broken-RTC flush carrying same-name readings ticking
//     from epoch (1970-00:00:00 / 00:00:30 / ...) survives the pre-clamp
//     prune (distinct raw timestamps) and then collapses onto ONE clamped
//     (name, timestamp) key — those must dedup to a single deterministic row
//     at decode, not insert N rows with identical keys and different values.
//
//  2. CROSS-DEPLOY / BACKFILL: rows decoded BEFORE the clamp shipped sit at
//     rest with raw garbage timestamps. A redelivery (or BackfillTimeRange
//     re-decode) of the same cloudevent now clamps — the exact-timestamp
//     anti-join would miss the at-rest row and mint a permanent duplicate
//     the read-path QUALIFY (keyed on timestamp) can never collapse. Clamped
//     rows must instead dedup on (subject_bucket, cloud_event_id, name),
//     timestamp-unbounded.
package tests

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/DIMO-Network/dq/internal/materializer"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// epochSpeedPayload builds a dimo.status payload whose same-name readings tick
// from the epoch — the classic dead-RTC device.
func TestDuckLake_ClampCollapsesIntraBatchEpochTicks(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	subject := fmt.Sprintf("did:erc721:137:%s:96", vehicleNFT.Hex())

	epoch := time.Unix(0, 0).UTC()
	// One raw event, three speed readings at epoch+0s/+30s/+60s. All clamp to
	// the envelope time -> identical (subject, name, timestamp, cloud_event_id).
	seedRawStatus(t, db, "ck-1", subject, time.Now().UTC().Add(-time.Hour),
		speedAt(epoch, 10), speedAt(epoch.Add(30*time.Second), 20), speedAt(epoch.Add(time.Minute), 30))

	mat, err := materializer.NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.NoError(t, err)
	runner := materializer.New(materializer.Config{ChainID: 137, VehicleNFTAddress: vehicleNFT}, zerolog.Nop()).
		WithDuckLake(mat)
	require.Positive(t, drainRunner(t, ctx, runner))

	// Exactly ONE row survives — the last reading (highest raw ts) wins,
	// deterministically.
	var n int
	require.NoError(t, db.QueryRowContext(ctx,
		"SELECT count(*) FROM lake.signals WHERE subject = ? AND name = 'speed'", subject).Scan(&n))
	assert.Equal(t, 1, n, "same-key clamped rows must collapse to one at decode")
	var v float64
	require.NoError(t, db.QueryRowContext(ctx,
		"SELECT value_number FROM lake.signals WHERE subject = ? AND name = 'speed'", subject).Scan(&v))
	assert.Equal(t, 30.0, v, "the LAST reading (highest raw timestamp) must win deterministically")

	// The rollup counts the collapsed reading once, and agrees with a full
	// recompute. Since dq#55 nothing maintains lake.signals_latest at decode
	// time, so run the production daily refresh first, over a boundary past
	// every seeded row.
	refreshRollup(t, ctx, mat, time.Now().UTC().Truncate(24*time.Hour).AddDate(0, 0, 1))
	var rollupCount int
	require.NoError(t, db.QueryRowContext(ctx,
		"SELECT count FROM lake.signals_latest WHERE subject = ? AND name = 'speed'", subject).Scan(&rollupCount))
	assert.Equal(t, 1, rollupCount)
	assertRollupMatchesOracle(t, ctx, db)
}

func TestDuckLake_ClampDedupsAgainstPreClampAtRestRows(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	subject := fmt.Sprintf("did:erc721:137:%s:97", vehicleNFT.Hex())

	garbage := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	envelope := time.Now().UTC().Add(-time.Hour)

	// Boot the schema first (creates lake.signals), then seed the PRE-CLAMP
	// at-rest state: the same cloudevent decoded by the OLD binary stored the
	// raw garbage timestamp.
	mat, err := materializer.NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `INSERT INTO lake.signals
		(subject, subject_bucket, name, "timestamp", source, producer, cloud_event_id,
		 value_number, value_string, loc_lat, loc_lon, loc_hdop, loc_heading)
		VALUES (?, ?, 'speed', ?, '0xsrc', ?, 'ck-redeliver', 55, '', 0, 0, 0, 0)`,
		subject, hashBucket(subject), garbage, subject)
	require.NoError(t, err)

	// The NEW binary decodes a redelivered copy of that cloudevent (same
	// cloud_event_id, same garbage payload ts) — the clamp moves its
	// timestamp to the envelope time.
	seedRawStatus(t, db, "ck-redeliver", subject, envelope, speedAt(garbage, 55))
	runner := materializer.New(materializer.Config{ChainID: 137, VehicleNFTAddress: vehicleNFT}, zerolog.Nop()).
		WithDuckLake(mat)
	require.Positive(t, drainRunner(t, ctx, runner))

	// No duplicate: the timestamp-unbounded (cloud_event_id, name) probe must
	// find the pre-clamp at-rest row.
	var n int
	require.NoError(t, db.QueryRowContext(ctx,
		"SELECT count(*) FROM lake.signals WHERE subject = ? AND name = 'speed'", subject).Scan(&n))
	assert.Equal(t, 1, n, "a clamped re-decode must dedup against the pre-clamp at-rest row (deploy-boundary contract)")
}

// hashBucket mirrors duck.HashBucket for direct-seed rows.
func hashBucket(subject string) int {
	const offset32, prime32 = 2166136261, 16777619
	h := uint32(offset32)
	for i := 0; i < len(subject); i++ {
		h = (h ^ uint32(subject[i])) * prime32
	}
	return int(h % 256)
}

func TestDuckLake_ClampedFreshRowsInsertOnceAndReplayIdempotently(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	subject := fmt.Sprintf("did:erc721:137:%s:98", vehicleNFT.Hex())

	garbage := time.Date(1980, 1, 6, 0, 0, 0, 0, time.UTC) // GPS-week rollover
	envelope := time.Now().UTC().Add(-2 * time.Hour)
	seedRawStatus(t, db, "ck-fresh", subject, envelope, speedAt(garbage, 42))

	mat, err := materializer.NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.NoError(t, err)
	runner := materializer.New(materializer.Config{ChainID: 137, VehicleNFTAddress: vehicleNFT}, zerolog.Nop()).
		WithDuckLake(mat)
	require.Positive(t, drainRunner(t, ctx, runner))

	var n int
	var ts time.Time
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT count(*), max("timestamp") FROM lake.signals WHERE subject = ? AND name = 'speed'`, subject).Scan(&n, &ts))
	assert.Equal(t, 1, n, "a fresh clamped row inserts exactly once")
	assert.WithinDuration(t, envelope, ts.UTC(), time.Second, "stored timestamp is the clamped envelope time")

	// Replay the same span via the backfill path (re-decodes the same raw
	// row): the clamped row must not duplicate.
	_, err = mat.BackfillTimeRange(ctx,
		materializer.New(materializer.Config{ChainID: 137, VehicleNFTAddress: vehicleNFT}, zerolog.Nop()),
		envelope.Add(-time.Minute), envelope.Add(time.Minute))
	require.NoError(t, err)
	require.NoError(t, db.QueryRowContext(ctx,
		"SELECT count(*) FROM lake.signals WHERE subject = ? AND name = 'speed'", subject).Scan(&n))
	assert.Equal(t, 1, n, "backfill re-decode of a clamped row must be idempotent")
}
