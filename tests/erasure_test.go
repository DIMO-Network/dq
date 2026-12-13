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
