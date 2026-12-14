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
//     rows must also dedup against a copy at their RAW timestamp, and only
//     there or at the clamped timestamp: a same-name in-window reading of the
//     same cloudevent is not a copy (scale review #79 C1/I1).
package tests

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/DIMO-Network/dq/internal/app"
	"github.com/DIMO-Network/dq/internal/materializer"
	"github.com/DIMO-Network/dq/internal/service/duck"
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

	// No duplicate: the clamped probe's raw-timestamp term must find the
	// pre-clamp at-rest row.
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

// A device that boots with a dead RTC and syncs mid-buffer sends ONE
// cloudevent carrying the same signal at a garbage time and at a valid time.
// Both readings are real: the garbage one is stored at the envelope time, the
// valid one at its own time. The clamped probe may match only a true copy of
// the clamped reading (at its anchor or its raw timestamp), never the valid
// sibling inserted moments earlier in the same transaction. A redelivery of
// the event stores nothing new.
func TestDuckLake_ClampKeepsInWindowSiblingOfSameName(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	subject := fmt.Sprintf("did:erc721:137:%s:93", vehicleNFT.Hex())

	envelope := time.Now().UTC().Add(-time.Hour).Truncate(time.Millisecond)
	epoch := time.Unix(0, 0).UTC()
	valid := envelope.Add(-30 * time.Second)
	payload := []map[string]any{speedAt(epoch.Add(5*time.Second), 7), speedAt(valid, 50)}
	seedRawStatus(t, db, "mix-sig", subject, envelope, payload...)
	seedRawEvent(t, svc, deviceEvents("mix-ev", subject, envelope,
		eventAt(evEngineBlock, epoch.Add(5*time.Second)), eventAt(evEngineBlock, valid)))

	mat, err := materializer.NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.NoError(t, err)
	runner := materializer.New(materializer.Config{ChainID: 137, VehicleNFTAddress: vehicleNFT}, zerolog.Nop()).
		WithDuckLake(mat)
	require.Positive(t, drainRunner(t, ctx, runner))

	wantSignals := map[time.Time]float64{envelope: 7, valid: 50}
	assert.Equal(t, wantSignals, speedRowsByTime(t, ctx, db, subject),
		"the clamped reading is stored at the envelope time beside its in-window sibling")
	wantEvents := []time.Time{valid, envelope}
	assert.Equal(t, wantEvents, eventTimes(t, ctx, db, subject, evEngineBlock),
		"the clamped event is stored at the envelope time beside its in-window sibling")

	// Redelivery of both cloudevents, each as its own later snapshot.
	seedRawStatus(t, db, "mix-sig", subject, envelope, payload...)
	seedRawEvent(t, svc, deviceEvents("mix-ev", subject, envelope,
		eventAt(evEngineBlock, epoch.Add(5*time.Second)), eventAt(evEngineBlock, valid)))
	require.Positive(t, drainRunner(t, ctx, runner))
	assert.Equal(t, wantSignals, speedRowsByTime(t, ctx, db, subject), "a redelivery stores no signal row")
	assert.Equal(t, wantEvents, eventTimes(t, ctx, db, subject, evEngineBlock), "a redelivery stores no event row")
}

// A clamped reading published to the signals-latest KV must be one the lake
// keeps: otherwise the cache serves a value the rollup never has. Serving
// signalsLatest from the KV and from the rollup must agree after a mixed
// (garbage + valid clock) cloudevent.
func TestDuckLake_ClampedKVPublishMatchesLake(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	store := newLatestKVStore(t, "clamp-kv")
	subject := fmt.Sprintf("did:erc721:137:%s:92", vehicleNFT.Hex())

	envelope := time.Now().UTC().Add(-2 * time.Hour).Truncate(time.Millisecond)
	epoch := time.Unix(0, 0).UTC()
	seedRawStatus(t, db, "kv-mix", subject, envelope,
		speedAt(epoch.Add(5*time.Second), 7), speedAt(envelope.Add(-30*time.Second), 50))

	mat, err := materializer.NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.NoError(t, err)
	mat.WithLatestPublisher(app.NewLatestKVPublisher(store, db, nil, zerolog.Nop()))
	runner := materializer.New(materializer.Config{ChainID: 137, VehicleNFTAddress: vehicleNFT}, zerolog.Nop()).
		WithDuckLake(mat)
	require.Positive(t, drainRunner(t, ctx, runner))
	refreshRollup(t, ctx, mat, time.Now().UTC().Truncate(24*time.Hour).AddDate(0, 0, 1))

	fromRollup, err := duck.NewLakeQueries(svc).GetLatestSignals(ctx, subject, latestArgsFor("speed"))
	require.NoError(t, err)
	fromKV, err := duck.NewLakeQueries(svc).WithLatestKV(store, duck.KVReadServe, zerolog.Nop()).
		GetLatestSignals(ctx, subject, latestArgsFor("speed"))
	require.NoError(t, err)
	require.Len(t, fromKV, len(fromRollup))
	for i := range fromRollup {
		assert.Equal(t, fromRollup[i].Data.Name, fromKV[i].Data.Name)
		assert.True(t, fromRollup[i].Data.Timestamp.Equal(fromKV[i].Data.Timestamp),
			"%s: rollup %s, KV %s", fromRollup[i].Data.Name, fromRollup[i].Data.Timestamp, fromKV[i].Data.Timestamp)
		assert.Equal(t, fromRollup[i].Data.ValueNumber, fromKV[i].Data.ValueNumber, fromRollup[i].Data.Name)
	}
}

// A clamped redelivery of a reading the pre-clamp binary stored at its raw
// garbage timestamp is suppressed in the lake (it is a true duplicate). It
// must not reach the KV either: the KV would then hold the reading at the
// anchor time, which the lake and rollup never have, and serve it as the
// latest value until the subject's next reading of that signal.
func TestDuckLake_ClampedPreClampCopyIsNotPublishedToKV(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	store := newLatestKVStore(t, "clamp-kv-preclamp")
	subject := fmt.Sprintf("did:erc721:137:%s:89", vehicleNFT.Hex())

	garbage := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	envelope := time.Now().UTC().Add(-time.Hour).Truncate(time.Millisecond)
	mat, err := materializer.NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.NoError(t, err)
	mat.WithLatestPublisher(app.NewLatestKVPublisher(store, db, nil, zerolog.Nop()))
	_, err = db.ExecContext(ctx, `INSERT INTO lake.signals
		(subject, subject_bucket, name, "timestamp", source, producer, cloud_event_id,
		 value_number, value_string, loc_lat, loc_lon, loc_hdop, loc_heading)
		VALUES (?, ?, 'speed', ?, '0xConnLicense', ?, 'kv-preclamp', 9, '', 0, 0, 0, 0)`,
		subject, hashBucket(subject), garbage, subject)
	require.NoError(t, err)

	// The redelivery also carries a valid odometer reading, so the subject has
	// a KV entry to inspect.
	odometer := map[string]any{"name": "powertrainTransmissionTravelledDistance",
		"timestamp": envelope.Add(-time.Minute).Format(time.RFC3339Nano), "value": 1234.0}
	seedRawStatus(t, db, "kv-preclamp", subject, envelope, speedAt(garbage, 9), odometer)
	runner := materializer.New(materializer.Config{ChainID: 137, VehicleNFTAddress: vehicleNFT}, zerolog.Nop()).
		WithDuckLake(mat)
	require.Positive(t, drainRunner(t, ctx, runner))

	require.Equal(t, map[time.Time]float64{garbage: 9}, speedRowsByTime(t, ctx, db, subject),
		"the lake keeps the pre-clamp copy only")
	entry, err := store.GetEntry(ctx, subject)
	require.NoError(t, err)
	require.NotNil(t, entry, "the odometer reading published the subject")
	if sv, ok := entry.Signals["speed"]; ok {
		assert.False(t, sv.TS.Equal(envelope),
			"the KV must not hold the suppressed clamped copy at the anchor time")
	}
}

// The events analogue of TestDuckLake_ClampDedupsAgainstPreClampAtRestRows:
// an event the pre-clamp binary stored at its raw garbage timestamp is not
// stored again when a redelivery clamps it.
func TestDuckLake_ClampedEventDedupsAgainstPreClampAtRestRow(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	subject := fmt.Sprintf("did:erc721:137:%s:91", vehicleNFT.Hex())

	garbage := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	envelope := time.Now().UTC().Add(-time.Hour).Truncate(time.Millisecond)
	mat, err := materializer.NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.NoError(t, err)
	_, err = db.ExecContext(ctx, `INSERT INTO lake.events
		(subject, subject_bucket, source, producer, cloud_event_id, type, data_version, name, "timestamp", duration_ns, metadata, tags)
		VALUES (?, ?, '0xConnLicense', ?, 'ev-redeliver', 'dimo.events', 'default/v1.0', ?, ?, 0, '', [])`,
		subject, hashBucket(subject), subject, evEngineBlock, garbage)
	require.NoError(t, err)

	seedRawEvent(t, svc, deviceEvents("ev-redeliver", subject, envelope, eventAt(evEngineBlock, garbage)))
	runner := materializer.New(materializer.Config{ChainID: 137, VehicleNFTAddress: vehicleNFT}, zerolog.Nop()).
		WithDuckLake(mat)
	require.Positive(t, drainRunner(t, ctx, runner))
	assert.Equal(t, []time.Time{garbage}, eventTimes(t, ctx, db, subject, evEngineBlock),
		"a clamped re-decode must dedup against the pre-clamp at-rest event")
}

// din clamps the STORED envelope time to its own write-time clock, so one
// cloudevent with a garbage header that din writes twice lands in raw_events
// twice with different stored times. Decoded in one window, both copies clamp
// the same garbage reading to different anchors; only one may be stored,
// deterministically the earliest.
func TestDuckLake_ClampedCopiesInOneWindowStoreOnce(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	subject := fmt.Sprintf("did:erc721:137:%s:90", vehicleNFT.Hex())

	first := time.Now().UTC().Add(-time.Hour).Truncate(time.Millisecond)
	second := first.Add(10 * time.Second)
	epoch := time.Unix(0, 0).UTC()
	seedRawStatus(t, db, "twice", subject, first, speedAt(epoch, 9))
	seedRawStatus(t, db, "twice", subject, second, speedAt(epoch, 9))
	seedRawEvent(t, svc, deviceEvents("twice-ev", subject, first, eventAt(evEngineBlock, epoch)))
	seedRawEvent(t, svc, deviceEvents("twice-ev", subject, second, eventAt(evEngineBlock, epoch)))

	mat, err := materializer.NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.NoError(t, err)
	runner := materializer.New(materializer.Config{ChainID: 137, VehicleNFTAddress: vehicleNFT}, zerolog.Nop()).
		WithDuckLake(mat)
	require.Positive(t, drainRunner(t, ctx, runner))
	assert.Equal(t, map[time.Time]float64{first: 9}, speedRowsByTime(t, ctx, db, subject),
		"two stored copies of one cloudevent decoded together store the clamped reading once")
	assert.Equal(t, []time.Time{first}, eventTimes(t, ctx, db, subject, evEngineBlock),
		"two stored copies of one cloudevent decoded together store the clamped event once")
}

// speedRowsByTime returns every stored speed row of subject, keyed by timestamp.
func speedRowsByTime(t *testing.T, ctx context.Context, db *sql.DB, subject string) map[time.Time]float64 {
	t.Helper()
	rows, err := db.QueryContext(ctx,
		`SELECT "timestamp", value_number FROM lake.signals WHERE subject = ? AND name = 'speed'`, subject)
	require.NoError(t, err)
	defer rows.Close() //nolint:errcheck
	out := map[time.Time]float64{}
	for rows.Next() {
		var ts time.Time
		var v float64
		require.NoError(t, rows.Scan(&ts, &v))
		_, dup := out[ts.UTC()]
		require.False(t, dup, "two speed rows at %s", ts.UTC())
		out[ts.UTC()] = v
	}
	require.NoError(t, rows.Err())
	return out
}

// eventTimes returns the timestamps of every stored event row of subject and
// name, ascending, duplicates included.
func eventTimes(t *testing.T, ctx context.Context, db *sql.DB, subject, name string) []time.Time {
	t.Helper()
	rows, err := db.QueryContext(ctx,
		`SELECT "timestamp" FROM lake.events WHERE subject = ? AND name = ? ORDER BY "timestamp"`, subject, name)
	require.NoError(t, err)
	defer rows.Close() //nolint:errcheck
	var out []time.Time
	for rows.Next() {
		var ts time.Time
		require.NoError(t, rows.Scan(&ts))
		out = append(out, ts.UTC())
	}
	require.NoError(t, rows.Err())
	return out
}
