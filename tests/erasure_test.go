package tests

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/DIMO-Network/dq/internal/materializer"
	"github.com/DIMO-Network/dq/internal/service/duck"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// createErasures creates meta.din_erasures with din's DDL
// (din internal/erase/table.go).
func createErasures(t *testing.T, db *sql.DB) {
	t.Helper()
	_, err := db.ExecContext(context.Background(), `CREATE TABLE IF NOT EXISTS meta.din_erasures (
		subject VARCHAR,
		hard_deleted_from TIMESTAMP WITH TIME ZONE,
		confirmed_at TIMESTAMP WITH TIME ZONE,
		wal_done_at TIMESTAMP WITH TIME ZONE,
		lake_first_at TIMESTAMP WITH TIME ZONE,
		lake_done_at TIMESTAMP WITH TIME ZONE,
		rewrite_done_at TIMESTAMP WITH TIME ZONE,
		physical_done_at TIMESTAMP WITH TIME ZONE)`)
	require.NoError(t, err)
}

func countSpeed(t *testing.T, db *sql.DB, subject string, atOrAfter time.Time) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRowContext(context.Background(),
		`SELECT count(*) FROM lake.signals WHERE subject = ? AND name = 'speed' AND "timestamp" >= ?`,
		subject, atOrAfter.UTC()).Scan(&n))
	return n
}

// seedErasureFixture seeds S at T-1h and T+1h and R at T+1h, erasing (S, T).
func seedErasureFixture(t *testing.T, db *sql.DB, withTable bool) (s, r string, T time.Time) {
	t.Helper()
	s = fmt.Sprintf("did:erc721:137:%s:31", vehicleNFT.Hex())
	r = fmt.Sprintf("did:erc721:137:%s:32", vehicleNFT.Hex())
	T = time.Now().UTC().AddDate(0, 0, -3).Truncate(24 * time.Hour).Add(12 * time.Hour)
	seedRawStatus(t, db, "er-1", s, T.Add(-time.Hour), speedAt(T.Add(-time.Hour), 40))
	seedRawStatus(t, db, "er-2", s, T.Add(time.Hour), speedAt(T.Add(time.Hour), 50))
	seedRawStatus(t, db, "er-3", r, T.Add(time.Hour), speedAt(T.Add(time.Hour), 60))
	if withTable {
		createErasures(t, db)
		_, err := db.ExecContext(context.Background(),
			`INSERT INTO meta.din_erasures (subject, hard_deleted_from) VALUES (?, ?)`, s, T)
		require.NoError(t, err)
	}
	return s, r, T
}

func newRunner(t *testing.T, db *sql.DB) (*materializer.DuckLakeMaterializer, *materializer.Runner) {
	t.Helper()
	mat, err := materializer.NewDuckLakeMaterializer(context.Background(), db, zerolog.Nop())
	require.NoError(t, err)
	return mat, materializer.New(materializer.Config{ChainID: 137, VehicleNFTAddress: vehicleNFT}, zerolog.Nop()).
		WithDuckLake(mat)
}

func TestMaterializer_SkipsErasedRows(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	s, r, T := seedErasureFixture(t, db, true)
	_, runner := newRunner(t, db)

	processed := drainRunner(t, ctx, runner)
	assert.Equal(t, 3, processed, "erased rows still count as consumed")

	assert.Equal(t, 1, countSpeed(t, db, s, time.Time{}), "S keeps only its pre-erasure row")
	assert.Equal(t, 0, countSpeed(t, db, s, T), "nothing for S at or after T")
	assert.Equal(t, 1, countSpeed(t, db, r, time.Time{}), "other subject untouched")

	var head int64
	require.NoError(t, db.QueryRowContext(ctx, `SELECT max(snapshot_id) FROM ducklake_snapshots('lake')`).Scan(&head))
	assert.GreaterOrEqual(t, readCursor(t, ctx, db), head-1, "cursor reaches head")
	assert.Zero(t, drainRunner(t, ctx, runner), "caught up")
}

func TestMaterializer_SkipsErasedOnBackfill(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	s, r, T := seedErasureFixture(t, db, true)
	mat, runner := newRunner(t, db)

	day := T.Truncate(24 * time.Hour)
	n, err := mat.BackfillTimeRange(ctx, runner, day, day.Add(24*time.Hour))
	require.NoError(t, err)
	assert.Equal(t, 2, n, "erased raw row not decoded")

	assert.Equal(t, 1, countSpeed(t, db, s, time.Time{}))
	assert.Equal(t, 0, countSpeed(t, db, s, T))
	assert.Equal(t, 1, countSpeed(t, db, r, time.Time{}))
}

func TestMaterializer_NilFromErasesWholeHistory(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	s, r, _ := seedErasureFixture(t, db, true)
	_, err := db.ExecContext(ctx, `UPDATE meta.din_erasures SET hard_deleted_from = NULL`)
	require.NoError(t, err)
	_, runner := newRunner(t, db)
	drainRunner(t, ctx, runner)
	assert.Equal(t, 0, countSpeed(t, db, s, time.Time{}))
	assert.Equal(t, 1, countSpeed(t, db, r, time.Time{}))
}

func TestMaterializer_NoErasureTable(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	s, r, _ := seedErasureFixture(t, db, false)
	_, runner := newRunner(t, db)
	assert.Equal(t, 3, drainRunner(t, ctx, runner))
	assert.Equal(t, 2, countSpeed(t, db, s, time.Time{}))
	assert.Equal(t, 1, countSpeed(t, db, r, time.Time{}))
}

// din may create meta.din_erasures after dq attached; the postgres extension
// caches its table list, so the table must be read by name.
func TestDuckLakePostgres_ErasureTableCreatedAfterAttach(t *testing.T) {
	dsn := pgCatalogDSN(t)
	ctx := context.Background()
	// DuckLake binds DATA_PATH into the catalog, so a suite run shares one
	// (PG_DATA_PATH), like the other Postgres tests.
	dataPath := os.Getenv("PG_DATA_PATH")
	if dataPath == "" {
		dataPath = t.TempDir()
	}
	// Unique among the Postgres tests: they share one catalog, and one that
	// restarts its cursor at 0 still sees this test's raw rows in the feed.
	subject := fmt.Sprintf("did:erc721:137:%s:63", vehicleNFT.Hex())
	day := time.Now().UTC().AddDate(0, 0, -2).Truncate(24 * time.Hour)

	svc := newPGLakeService(t, dsn, dataPath)
	db := svc.DB()
	for _, q := range []string{
		"DROP TABLE IF EXISTS meta.din_erasures",
		"DROP TABLE IF EXISTS lake.signals", "DROP TABLE IF EXISTS lake.events",
		"DROP TABLE IF EXISTS lake.ingest_progress", "DROP TABLE IF EXISTS lake.raw_events",
		`CREATE TABLE lake.raw_events (subject VARCHAR, "time" TIMESTAMP WITH TIME ZONE, type VARCHAR,
			id VARCHAR, source VARCHAR, producer VARCHAR, data_content_type VARCHAR, data_version VARCHAR,
			extras VARCHAR, data VARCHAR, data_base64 BLOB, data_index_key VARCHAR, voids_id VARCHAR)`,
	} {
		_, err := db.ExecContext(ctx, q)
		require.NoError(t, err, q)
	}
	pgCursorAtHead(t, db)
	_, runner := newRunner(t, db)

	seedRawStatus(t, db, "pge-1", subject, day.Add(time.Hour), speedAt(day.Add(time.Hour), 10))
	require.Equal(t, 1, drainRunner(t, ctx, runner))

	// A second connection (din) creates the table after dq attached.
	other := newPGLakeService(t, dsn, dataPath)
	createErasures(t, other.DB())
	_, err := other.DB().ExecContext(ctx, `INSERT INTO meta.din_erasures (subject, hard_deleted_from) VALUES (?, ?)`, subject, day)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = other.DB().ExecContext(ctx, "DROP TABLE IF EXISTS meta.din_erasures") })

	seedRawStatus(t, db, "pge-2", subject, day.Add(2*time.Hour), speedAt(day.Add(2*time.Hour), 20))
	require.Equal(t, 1, drainRunner(t, ctx, runner))
	assert.Equal(t, 1, countSpeed(t, db, subject, time.Time{}), "post-erasure row skipped")
}

// --- Task 8: EraseDue deletes a hard-deleted car's decoded rows and rollups ---

// markErased records (subject, from) in meta.din_erasures the way din's Save
// does (delete-then-insert). from nil = hard-deleted from genesis. lakeDone
// stamps lake_done_at: din has finished deleting the car's raw rows.
func markErased(t *testing.T, db *sql.DB, subject string, from *time.Time, lakeDone bool) {
	t.Helper()
	ctx := context.Background()
	createErasures(t, db)
	_, err := db.ExecContext(ctx, `DELETE FROM meta.din_erasures WHERE subject = ?`, subject)
	require.NoError(t, err)
	var done any
	if lakeDone {
		done = time.Now().UTC()
	}
	var f any
	if from != nil {
		f = from.UTC()
	}
	_, err = db.ExecContext(ctx,
		`INSERT INTO meta.din_erasures (subject, hard_deleted_from, confirmed_at, lake_done_at) VALUES (?, ?, ?, ?)`,
		subject, f, time.Now().UTC(), done)
	require.NoError(t, err)
}

// dinDeleteRaw does din's raw-layer half of an erasure: the raw rows of
// subject at or after from (all of them when from is nil) are deleted.
func dinDeleteRaw(t *testing.T, db *sql.DB, subject string, from *time.Time) {
	t.Helper()
	var f any
	if from != nil {
		f = from.UTC()
	}
	_, err := db.ExecContext(context.Background(),
		`DELETE FROM lake.raw_events WHERE subject = ? AND (CAST(? AS TIMESTAMPTZ) IS NULL OR "time" >= ?)`, subject, f, f)
	require.NoError(t, err)
}

// decodedCounts counts subject's lake.signals and lake.events rows at or after
// from (every row when from is the zero time).
func decodedCounts(t *testing.T, db *sql.DB, subject string, from time.Time) (signals, events int) {
	t.Helper()
	ctx := context.Background()
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT count(*) FROM lake.signals WHERE subject = ? AND "timestamp" >= ?`, subject, from.UTC()).Scan(&signals))
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT count(*) FROM lake.events WHERE subject = ? AND "timestamp" >= ?`, subject, from.UTC()).Scan(&events))
	return signals, events
}

// dqErasure returns subject's meta.dq_erasures row, if any.
func dqErasure(t *testing.T, db *sql.DB, subject string) (found bool, from, doneAt sql.NullTime) {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT hard_deleted_from, done_at FROM meta.dq_erasures WHERE subject = ?`, subject)
	require.NoError(t, err)
	defer rows.Close() //nolint:errcheck
	n := 0
	for rows.Next() {
		n++
		require.NoError(t, rows.Scan(&from, &doneAt))
	}
	require.NoError(t, rows.Err())
	require.LessOrEqual(t, n, 1, "one meta.dq_erasures row per subject")
	return n == 1, from, doneAt
}

// eventsLatestRow reads subject's events_latest row for name.
func eventsLatestRow(t *testing.T, db *sql.DB, subject, name string) (found bool, count int64, first, last time.Time) {
	t.Helper()
	rows, err := db.QueryContext(context.Background(),
		`SELECT count, first_seen, last_seen FROM lake.events_latest WHERE subject = ? AND name = ?`, subject, name)
	require.NoError(t, err)
	defer rows.Close() //nolint:errcheck
	for rows.Next() {
		found = true
		require.NoError(t, rows.Scan(&count, &first, &last))
	}
	require.NoError(t, rows.Err())
	return found, count, first, last
}

// rawTypesCount reads subject's raw_types_latest count for ceType (0 if absent).
func rawTypesCount(t *testing.T, db *sql.DB, subject, ceType string) int64 {
	t.Helper()
	var n sql.NullInt64
	require.NoError(t, db.QueryRowContext(context.Background(),
		`SELECT sum(count) FROM lake.raw_types_latest WHERE subject = ? AND type = ?`, subject, ceType).Scan(&n))
	return n.Int64
}

// subjectRollup returns the signals_latest rows of one subject, keyed by name.
func subjectRollup(t *testing.T, ctx context.Context, db *sql.DB, subject string) map[string]rollupRow {
	t.Helper()
	out := map[string]rollupRow{}
	for k, r := range dumpRollupMap(t, ctx, db) {
		if r.subject == subject {
			out[k] = r
		}
	}
	return out
}

// materializerMetric reads one unlabelled dq_materializer_* gauge or counter off
// the default registry.
func materializerMetric(t *testing.T, name string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, f := range families {
		if f.GetName() != name {
			continue
		}
		require.Len(t, f.GetMetric(), 1)
		m := f.GetMetric()[0]
		if m.GetGauge() != nil {
			return m.GetGauge().GetValue()
		}
		return m.GetCounter().GetValue()
	}
	t.Fatalf("%s is not exported", name)
	return 0
}

type eraseFixture struct {
	s, r  string // s is erased, r is another car that must be untouched
	T     time.Time
	today time.Time // the daily watermark the rollup is refreshed to
}

// seedEraseFixture seeds S with a status (speed) and an event at T-1h and at
// T+1h, and R with both at T+1h, then drains them into the decoded tables with
// NO erasure listed (they are materialized before din confirms the car).
func seedEraseFixture(t *testing.T, svc *duck.Service, idPrefix string) eraseFixture {
	t.Helper()
	db := svc.DB()
	f := eraseFixture{
		// Unique among the Postgres tests (see TestDuckLakePostgres_Erase).
		s:     fmt.Sprintf("did:erc721:137:%s:61", vehicleNFT.Hex()),
		r:     fmt.Sprintf("did:erc721:137:%s:62", vehicleNFT.Hex()),
		T:     time.Now().UTC().AddDate(0, 0, -3).Truncate(24 * time.Hour).Add(12 * time.Hour),
		today: time.Now().UTC().Truncate(24 * time.Hour),
	}
	before, after := f.T.Add(-time.Hour), f.T.Add(time.Hour)
	seedRawStatus(t, db, idPrefix+"-s1", f.s, before, speedAt(before, 40))
	seedRawStatus(t, db, idPrefix+"-s2", f.s, after, speedAt(after, 50))
	seedRawStatus(t, db, idPrefix+"-r1", f.r, after, speedAt(after, 60))
	seedRawEvent(t, svc, deviceEvents(idPrefix+"-e1", f.s, before, eventAt(evEngineBlock, before)))
	seedRawEvent(t, svc, deviceEvents(idPrefix+"-e2", f.s, after, eventAt(evEngineBlock, after)))
	seedRawEvent(t, svc, deviceEvents(idPrefix+"-e3", f.r, after, eventAt(evEngineBlock, after)))
	return f
}

// newEraseMaterializer drains the fixture's raw rows, refreshes the daily
// signals_latest rollup to today (production mode) and builds raw_types_latest,
// so every derived table holds S's erased-era rows before EraseDue runs.
func newEraseMaterializer(t *testing.T, ctx context.Context, db *sql.DB, f eraseFixture) *materializer.DuckLakeMaterializer {
	t.Helper()
	mat, runner := newRunner(t, db)
	require.Equal(t, 6, drainRunner(t, ctx, runner))
	refreshRollup(t, ctx, mat, f.today)
	require.NoError(t, mat.RecomputeRawTypesRollup(ctx))

	sig, ev := decodedCounts(t, db, f.s, f.T)
	require.Equal(t, 1, sig, "S's T+1h signal materialized")
	require.Equal(t, 1, ev, "S's T+1h event materialized")
	require.Equal(t, int64(2), subjectRollup(t, ctx, db, f.s)[f.s+"|speed"].count, "rollup holds both S readings")
	require.Equal(t, int64(2), rawTypesCount(t, db, f.s, "dimo.status"))
	return mat
}

func TestErase_DeletesFinalEraOnly(t *testing.T) {
	svc := newLakeService(t, t.TempDir())
	checkEraseDeletesFinalEraOnly(t, svc, "efe")
}

// checkEraseDeletesFinalEraOnly is TestErase_DeletesFinalEraOnly against any
// catalog (the file catalog here, Postgres in TestDuckLakePostgres_Erase).
func checkEraseDeletesFinalEraOnly(t *testing.T, svc *duck.Service, idPrefix string) {
	ctx := context.Background()
	db := svc.DB()
	f := seedEraseFixture(t, svc, idPrefix)
	mat := newEraseMaterializer(t, ctx, db, f)
	before := f.T.Add(-time.Hour)

	dinDeleteRaw(t, db, f.s, &f.T)
	markErased(t, db, f.s, &f.T, true)
	n, err := mat.EraseDue(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, n)

	// Base tables: nothing of S at or after T, its T-1h rows remain, R untouched.
	sig, ev := decodedCounts(t, db, f.s, f.T)
	assert.Zero(t, sig, "S's signals at/after T deleted")
	assert.Zero(t, ev, "S's events at/after T deleted")
	sig, ev = decodedCounts(t, db, f.s, time.Time{})
	assert.Equal(t, 1, sig, "S's T-1h signal kept")
	assert.Equal(t, 1, ev, "S's T-1h event kept")
	sig, ev = decodedCounts(t, db, f.r, time.Time{})
	assert.Equal(t, 1, sig, "R's signal untouched")
	assert.Equal(t, 1, ev, "R's event untouched")

	// signals_latest: S is the rollup of its T-1h data alone.
	got := subjectRollup(t, ctx, db, f.s)
	speed, ok := got[f.s+"|speed"]
	require.True(t, ok, "S keeps a rollup row for its pre-erasure reading")
	assert.Equal(t, int64(1), speed.count)
	assert.True(t, speed.timestamp.Equal(before), "latest is the T-1h reading, got %s", speed.timestamp)
	assert.True(t, speed.lastSeen.Equal(before))
	assert.InDelta(t, 40.0, speed.valueNumber.Float64, 1e-9)
	// …and equals a full recompute over what is left in the base.
	oracle := map[string]rollupRow{}
	for k, r := range oracleRecompute(t, ctx, db) {
		if r.subject == f.s {
			oracle[k] = r
		}
	}
	assert.Equal(t, oracle, got, "S's rollup equals a recompute over its T-1h data")

	// events_latest: only the T-1h event counts.
	found, count, first, last := eventsLatestRow(t, db, f.s, evEngineBlock)
	require.True(t, found)
	assert.Equal(t, int64(1), count)
	assert.True(t, first.Equal(before))
	assert.True(t, last.Equal(before))
	_, rCount, _, _ := eventsLatestRow(t, db, f.r, evEngineBlock)
	assert.Equal(t, int64(1), rCount, "R's event summary untouched")

	// raw_types_latest was rebuilt after din's raw delete.
	assert.Equal(t, int64(1), rawTypesCount(t, db, f.s, "dimo.status"))
	assert.Equal(t, int64(1), rawTypesCount(t, db, f.s, "dimo.events"))

	// dq recorded completion for din's eraser.
	done, from, doneAt := dqErasure(t, db, f.s)
	require.True(t, done, "meta.dq_erasures has S")
	require.True(t, from.Valid)
	assert.True(t, from.Time.Equal(f.T), "the era bound dq applied is recorded")
	assert.True(t, doneAt.Valid, "done_at set")
}

func TestErase_WaitsForDinRawDelete(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	f := seedEraseFixture(t, svc, "ewd")
	mat := newEraseMaterializer(t, ctx, db, f)

	markErased(t, db, f.s, &f.T, false) // din has not finished its raw delete
	n, err := mat.EraseDue(ctx)
	require.NoError(t, err)
	assert.Zero(t, n)

	sig, ev := decodedCounts(t, db, f.s, f.T)
	assert.Equal(t, 1, sig, "nothing deleted before lake_done_at")
	assert.Equal(t, 1, ev, "nothing deleted before lake_done_at")
	assert.Equal(t, int64(2), subjectRollup(t, ctx, db, f.s)[f.s+"|speed"].count)
	found, _, _ := dqErasure(t, db, f.s)
	assert.False(t, found, "no meta.dq_erasures row")
	assert.Zero(t, materializerMetric(t, "dq_materializer_erase_pending"), "pending counts only lake_done_at rows")
}

func TestErase_GenesisHardDeletesEverything(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	f := seedEraseFixture(t, svc, "egh")
	mat := newEraseMaterializer(t, ctx, db, f)

	dinDeleteRaw(t, db, f.s, nil)
	markErased(t, db, f.s, nil, true)
	n, err := mat.EraseDue(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, n)

	sig, ev := decodedCounts(t, db, f.s, time.Time{})
	assert.Zero(t, sig, "every S signal deleted")
	assert.Zero(t, ev, "every S event deleted")
	assert.Empty(t, subjectRollup(t, ctx, db, f.s), "signals_latest has no S rows")
	found, _, _, _ := eventsLatestRow(t, db, f.s, evEngineBlock)
	assert.False(t, found, "events_latest has no S rows")
	assert.Zero(t, rawTypesCount(t, db, f.s, "dimo.status"))
	sig, ev = decodedCounts(t, db, f.r, time.Time{})
	assert.Equal(t, 1, sig, "R untouched")
	assert.Equal(t, 1, ev, "R untouched")
	assert.Len(t, subjectRollup(t, ctx, db, f.r), 1, "R's rollup untouched")

	done, from, _ := dqErasure(t, db, f.s)
	require.True(t, done)
	assert.False(t, from.Valid, "genesis erasure recorded with a NULL bound")
}

// A DELETE that races din's compaction can commit and remove nothing
// (daily_rollup.go, 2026-08-08). Completion is recorded only after a recount.
func TestErase_RecountBeforeDone(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	f := seedEraseFixture(t, svc, "erc")
	mat := newEraseMaterializer(t, ctx, db, f)
	calls := 0
	mat.WithEraseDeleteHook(func(string) bool {
		calls++
		return calls == 1 // the first DELETE removes nothing
	})

	dinDeleteRaw(t, db, f.s, &f.T)
	markErased(t, db, f.s, &f.T, true)
	errsBefore := materializerMetric(t, "dq_materializer_erase_errors_total")
	n, err := mat.EraseDue(ctx)
	require.Error(t, err, "the recount must catch the DELETE that removed nothing")
	assert.Zero(t, n)
	found, _, _ := dqErasure(t, db, f.s)
	assert.False(t, found, "no meta.dq_erasures row while rows remain")
	assert.Equal(t, 1.0, materializerMetric(t, "dq_materializer_erase_pending"))
	assert.Equal(t, errsBefore+1, materializerMetric(t, "dq_materializer_erase_errors_total"))

	n, err = mat.EraseDue(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, n, "the next pass completes")
	sig, ev := decodedCounts(t, db, f.s, f.T)
	assert.Zero(t, sig)
	assert.Zero(t, ev)
	found, _, _ = dqErasure(t, db, f.s)
	assert.True(t, found)
	assert.Zero(t, materializerMetric(t, "dq_materializer_erase_pending"))
}

func TestErase_Idempotent(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	f := seedEraseFixture(t, svc, "eid")
	mat := newEraseMaterializer(t, ctx, db, f)

	dinDeleteRaw(t, db, f.s, &f.T)
	markErased(t, db, f.s, &f.T, true)
	n, err := mat.EraseDue(ctx)
	require.NoError(t, err)
	require.Equal(t, 1, n)

	rollup := dumpRollupMap(t, ctx, db)
	_, _, doneAt := dqErasure(t, db, f.s)
	var head int64
	require.NoError(t, db.QueryRowContext(ctx, `SELECT max(snapshot_id) FROM ducklake_snapshots('lake')`).Scan(&head))

	n, err = mat.EraseDue(ctx)
	require.NoError(t, err)
	assert.Zero(t, n, "nothing left to erase")
	assert.Equal(t, rollup, dumpRollupMap(t, ctx, db), "rollup unchanged")
	_, _, doneAt2 := dqErasure(t, db, f.s)
	assert.True(t, doneAt.Time.Equal(doneAt2.Time), "completion not rewritten")
	var head2 int64
	require.NoError(t, db.QueryRowContext(ctx, `SELECT max(snapshot_id) FROM ducklake_snapshots('lake')`).Scan(&head2))
	assert.Equal(t, head, head2, "an idle erase step mints no lake snapshot")
}

// The erasure set is loaded once per pass, so a car din confirms mid-pass can
// have rows materialized in that pass. EraseDue deletes by timestamp, not by
// when a row was materialized: rows that landed while din_erasures did not yet
// list the car are erased too, and the recount gates completion.
func TestErase_RowsMaterializedBeforeListing(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	createErasures(t, db) // the table exists, S is not in it yet
	f := seedEraseFixture(t, svc, "ert")
	mat, runner := newRunner(t, db)
	require.Equal(t, 6, drainRunner(t, ctx, runner))
	sig, ev := decodedCounts(t, db, f.s, f.T)
	require.Equal(t, 1, sig, "S's T+1h signal materialized while unlisted")
	require.Equal(t, 1, ev, "S's T+1h event materialized while unlisted")

	dinDeleteRaw(t, db, f.s, &f.T)
	markErased(t, db, f.s, &f.T, true)
	n, err := mat.EraseDue(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	sig, ev = decodedCounts(t, db, f.s, f.T)
	assert.Zero(t, sig)
	assert.Zero(t, ev)
	found, _, _ := dqErasure(t, db, f.s)
	assert.True(t, found)
}

// The Runner applies due erasures from its caught-up branch.
func TestErase_RunLoopApplies(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	f := seedEraseFixture(t, svc, "erl")
	mat, err := materializer.NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.NoError(t, err)
	runner := materializer.New(materializer.Config{
		ChainID: 137, VehicleNFTAddress: vehicleNFT, PollInterval: 20 * time.Millisecond,
	}, zerolog.Nop()).WithDuckLake(mat)
	require.Equal(t, 6, drainRunner(t, ctx, runner))

	dinDeleteRaw(t, db, f.s, &f.T)
	markErased(t, db, f.s, &f.T, true)
	runCtx, cancel := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- runner.Run(runCtx) }()
	assert.Eventually(t, func() bool {
		var n int
		return db.QueryRowContext(ctx, `SELECT count(*) FROM meta.dq_erasures WHERE subject = ?`, f.s).Scan(&n) == nil && n == 1
	}, 30*time.Second, 50*time.Millisecond, "the run loop records the erasure")
	cancel()
	require.NoError(t, <-done)
	sig, ev := decodedCounts(t, db, f.s, f.T)
	assert.Zero(t, sig)
	assert.Zero(t, ev)
}

// --- Task 8 fix round: rollup verification, KV stall bound, per-pass cap ---

// A rollup DELETE that races din's compaction can also commit and remove
// nothing, leaving S's erased-era rollup row beside the recomputed one (where
// the KV refold could pick it up). EraseDue verifies the rollups before the
// refold and records nothing until they are clean.
func TestErase_RollupDeleteLostRaceBlocksDone(t *testing.T) {
	for _, table := range []string{"lake.signals_latest", "lake.events_latest", "lake.raw_types_latest"} {
		t.Run(table, func(t *testing.T) {
			ctx := context.Background()
			svc := newLakeService(t, t.TempDir())
			db := svc.DB()
			f := seedEraseFixture(t, svc, "erd")
			mat := newEraseMaterializer(t, ctx, db, f)
			pub := &erasePublisher{}
			mat.WithLatestPublisher(pub)
			skipped := false
			mat.WithEraseDeleteHook(func(tbl string) bool {
				if tbl == table && !skipped {
					skipped = true
					return true // this DELETE removes nothing
				}
				return false
			})

			dinDeleteRaw(t, db, f.s, &f.T)
			markErased(t, db, f.s, &f.T, true)
			n, err := mat.EraseDue(ctx)
			require.True(t, skipped, "the hook saw the %s DELETE", table)
			require.Error(t, err, "the rollup check must catch the stale %s row", table)
			assert.Zero(t, n)
			found, _, _ := dqErasure(t, db, f.s)
			assert.False(t, found, "no meta.dq_erasures row while %s holds erased-era rows", table)
			assert.Empty(t, pub.calls, "no KV refold from a dirty rollup")

			n, err = mat.EraseDue(ctx)
			require.NoError(t, err)
			assert.Equal(t, 1, n, "the next pass completes")
			assert.Equal(t, []string{f.s}, pub.calls)
			speed := subjectRollup(t, ctx, db, f.s)[f.s+"|speed"]
			assert.Equal(t, int64(1), speed.count)
			assert.Len(t, subjectRollup(t, ctx, db, f.s), 1, "one signals_latest row per name")
			_, count, _, _ := eventsLatestRow(t, db, f.s, evEngineBlock)
			assert.Equal(t, int64(1), count)
			assert.Equal(t, int64(1), rawTypesCount(t, db, f.s, "dimo.status"))
		})
	}
}

// erasePublisher is a LatestPublisher that records EraseSubject calls and the
// deadline each one saw, failing for the subjects fail selects.
type erasePublisher struct {
	fail      func(subject string) bool
	calls     []string
	deadlines []time.Time
}

func (p *erasePublisher) PublishLatest(context.Context, []materializer.SignalRow) {}
func (p *erasePublisher) BatchSettled()                                           {}
func (p *erasePublisher) EraseSubject(ctx context.Context, subject string) error {
	p.calls = append(p.calls, subject)
	d, _ := ctx.Deadline()
	p.deadlines = append(p.deadlines, d)
	if p.fail != nil && p.fail(subject) {
		return errors.New("kv unavailable")
	}
	return nil
}

// eraseCars lists n cars with no decoded data as lake-done genesis erasures
// and returns their subjects, sorted.
func eraseCars(t *testing.T, db *sql.DB, first, n int) []string {
	t.Helper()
	subjects := make([]string, n)
	for i := range n {
		subjects[i] = fmt.Sprintf("did:erc721:137:%s:%d", vehicleNFT.Hex(), first+i)
		markErased(t, db, subjects[i], nil, true)
	}
	return subjects
}

// One KV stall per pass, not one per car: the first EraseSubject failure ends
// the pass and the remaining cars stay pending.
func TestErase_KVFailureStopsThePass(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	mat, _ := newRunner(t, db)
	pub := &erasePublisher{fail: func(string) bool { return true }}
	mat.WithLatestPublisher(pub)
	cars := eraseCars(t, db, 71, 3)

	n, err := mat.EraseDue(ctx)
	require.Error(t, err)
	assert.Zero(t, n)
	assert.Len(t, pub.calls, 1, "the pass stops at the first KV failure")
	for _, s := range cars {
		found, _, _ := dqErasure(t, db, s)
		assert.False(t, found, "%s stays pending", s)
	}
	assert.Equal(t, 3.0, materializerMetric(t, "dq_materializer_erase_pending"))
}

// The KV phase of a pass runs under one shared deadline.
func TestErase_KVPhaseSharesOneDeadline(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	mat, _ := newRunner(t, db)
	pub := &erasePublisher{}
	mat.WithLatestPublisher(pub)
	eraseCars(t, db, 74, 2)

	n, err := mat.EraseDue(ctx)
	require.NoError(t, err)
	require.Equal(t, 2, n)
	require.Len(t, pub.deadlines, 2)
	assert.False(t, pub.deadlines[0].IsZero(), "the KV phase is bounded")
	assert.True(t, pub.deadlines[0].Equal(pub.deadlines[1]), "every car shares the pass's KV deadline")
	assert.LessOrEqual(t, time.Until(pub.deadlines[0]), time.Minute)
}

// A bulk hard-delete is worked off a bounded number of cars per pass.
func TestErase_PerPassCap(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	mat, _ := newRunner(t, db)
	mat.WithMaxErasuresPerPass(2)
	cars := eraseCars(t, db, 81, 3)

	n, err := mat.EraseDue(ctx)
	require.NoError(t, err)
	assert.Equal(t, 2, n, "at most the cap per pass")
	assert.Equal(t, 1.0, materializerMetric(t, "dq_materializer_erase_pending"))
	n, err = mat.EraseDue(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	for _, s := range cars {
		found, _, _ := dqErasure(t, db, s)
		assert.True(t, found, "%s erased", s)
	}
	assert.Zero(t, materializerMetric(t, "dq_materializer_erase_pending"))
}

// A car that keeps failing goes to the back of the queue, so it cannot hold
// the cars behind it off forever under the per-pass cap.
func TestErase_FailedCarYieldsToOthers(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	mat, _ := newRunner(t, db)
	mat.WithMaxErasuresPerPass(1)
	cars := eraseCars(t, db, 84, 2) // cars[0] sorts first
	pub := &erasePublisher{fail: func(s string) bool { return s == cars[0] }}
	mat.WithLatestPublisher(pub)

	_, err := mat.EraseDue(ctx)
	require.Error(t, err)
	n, err := mat.EraseDue(ctx)
	require.NoError(t, err)
	assert.Equal(t, 1, n)
	assert.Equal(t, []string{cars[0], cars[1]}, pub.calls, "the failed car yields its slot")
	found, _, _ := dqErasure(t, db, cars[1])
	assert.True(t, found)
}
