package tests

import (
	"context"
	"database/sql"
	"fmt"
	"testing"
	"time"

	"github.com/DIMO-Network/dq/internal/materializer"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func createErasures(t *testing.T, db *sql.DB) {
	t.Helper()
	_, err := db.ExecContext(context.Background(),
		`CREATE TABLE IF NOT EXISTS meta.din_erasures (subject VARCHAR, hard_deleted_from TIMESTAMPTZ)`)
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
			`INSERT INTO meta.din_erasures VALUES (?, ?)`, s, T)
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
	dataPath := t.TempDir()
	subject := fmt.Sprintf("did:erc721:137:%s:56", vehicleNFT.Hex())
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
	_, runner := newRunner(t, db)

	seedRawStatus(t, db, "pge-1", subject, day.Add(time.Hour), speedAt(day.Add(time.Hour), 10))
	require.Equal(t, 1, drainRunner(t, ctx, runner))

	// A second connection (din) creates the table after dq attached.
	other := newPGLakeService(t, dsn, dataPath)
	createErasures(t, other.DB())
	_, err := other.DB().ExecContext(ctx, `INSERT INTO meta.din_erasures VALUES (?, ?)`, subject, day)
	require.NoError(t, err)
	t.Cleanup(func() { _, _ = other.DB().ExecContext(ctx, "DROP TABLE IF EXISTS meta.din_erasures") })

	seedRawStatus(t, db, "pge-2", subject, day.Add(2*time.Hour), speedAt(day.Add(2*time.Hour), 20))
	require.Equal(t, 1, drainRunner(t, ctx, runner))
	assert.Equal(t, 1, countSpeed(t, db, subject, time.Time{}), "post-erasure row skipped")
}
