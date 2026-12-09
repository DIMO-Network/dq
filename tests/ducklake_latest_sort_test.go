// ducklake_latest_sort_test.go pins scale-review #4: signals_latest / events_latest must
// be SORTED BY (subject) so a per-vehicle latest/dataSummary/location read prunes to a few
// row groups within its subject_bucket instead of scanning the whole bucket. Verified on a
// fresh catalog (first-create) and migrated onto an existing unsorted rollup (prod upgrade).
package tests

import (
	"context"
	"database/sql"
	"os"
	"testing"

	"github.com/DIMO-Network/dq/internal/service/duck"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// latestSortedBySubject reports whether table currently has an ACTIVE SORTED BY spec
// (a ducklake_sort_info row with end_snapshot IS NULL), mirroring din's isSorted probe.
func latestSortedBySubject(t *testing.T, ctx context.Context, db *sql.DB, table string) bool {
	t.Helper()
	var ok bool
	require.NoError(t, db.QueryRowContext(ctx, `
		SELECT count(*) > 0 FROM __ducklake_metadata_lake.ducklake_sort_info
		WHERE end_snapshot IS NULL
		  AND table_id = (SELECT table_id FROM ducklake_table_info('lake') WHERE table_name = ?)`, table).Scan(&ok))
	return ok
}

// sortDeclaredAtCreate reports whether table's active sort spec began in the
// same snapshot that created the table: the SORTED BY was part of the CREATE,
// not a later ALTER (which is what migrateLatestSort would issue).
func sortDeclaredAtCreate(t *testing.T, ctx context.Context, db *sql.DB, table string) bool {
	t.Helper()
	var ok bool
	require.NoError(t, db.QueryRowContext(ctx, `
		SELECT count(*) > 0
		FROM __ducklake_metadata_lake.ducklake_sort_info si
		JOIN __ducklake_metadata_lake.ducklake_table tb
		  ON tb.table_id = si.table_id AND tb.end_snapshot IS NULL
		WHERE si.end_snapshot IS NULL AND tb.table_name = ? AND si.begin_snapshot = tb.begin_snapshot`, table).Scan(&ok))
	return ok
}

// schemaVersion is the catalog's current schema_version: every layout ALTER
// bumps it, so an unchanged value across a boot means the boot minted no
// schema change.
func schemaVersion(t *testing.T, ctx context.Context, db *sql.DB) int64 {
	t.Helper()
	var v int64
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT max(schema_version) FROM __ducklake_metadata_lake.ducklake_snapshot`).Scan(&v))
	return v
}

// catalogFormatVersion is the DuckLake format version recorded in the catalog.
// The sort migration must never move it: the catalog is shared with din, and
// DUCKLAKE_VERSION pins it on every ATTACH (#70).
func catalogFormatVersion(t *testing.T, ctx context.Context, db *sql.DB) string {
	t.Helper()
	var v string
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT value FROM __ducklake_metadata_lake.ducklake_metadata WHERE key = 'version'`).Scan(&v))
	return v
}

func TestDuckLake_LatestTablesSortedOnCreate(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	mustMat(t, ctx, db) // ensureSchema creates the rollups
	assert.True(t, latestSortedBySubject(t, ctx, db, "signals_latest"), "signals_latest must be SORTED BY (subject) on create")
	assert.True(t, latestSortedBySubject(t, ctx, db, "events_latest"), "events_latest must be SORTED BY (subject) on create")
	// The sort comes from the CREATE itself (#70's layout-in-CREATE style), not
	// from the boot migration catching a table created without it.
	assert.True(t, sortDeclaredAtCreate(t, ctx, db, "signals_latest"), "signals_latest's sort must be declared in its CREATE")
	assert.True(t, sortDeclaredAtCreate(t, ctx, db, "events_latest"), "events_latest's sort must be declared in its CREATE")

	// A normal reboot mints zero schema changes.
	before := schemaVersion(t, ctx, db)
	mustMat(t, ctx, db)
	assert.Equal(t, before, schemaVersion(t, ctx, db), "a reboot of a sorted catalog must not ALTER anything")
	assert.Equal(t, duck.DefaultDuckLakeVersion, catalogFormatVersion(t, ctx, db), "the catalog must stay at the pinned format version")
}

func TestDuckLake_LatestTablesSortMigration(t *testing.T) {
	ctx := context.Background()
	svc := newLakeService(t, t.TempDir())
	db := svc.DB()
	// Simulate a pre-#4 catalog: the rollups exist, partitioned but UNSORTED.
	for _, ddl := range []string{
		`CREATE TABLE lake.signals_latest (
			subject VARCHAR, subject_bucket INTEGER, name VARCHAR, "timestamp" TIMESTAMP WITH TIME ZONE,
			value_number DOUBLE, value_string VARCHAR, loc_lat DOUBLE, loc_lon DOUBLE, loc_hdop DOUBLE, loc_heading DOUBLE,
			loc_ts TIMESTAMP WITH TIME ZONE, count BIGINT, first_seen TIMESTAMP WITH TIME ZONE, last_seen TIMESTAMP WITH TIME ZONE)`,
		`ALTER TABLE lake.signals_latest SET PARTITIONED BY (subject_bucket)`,
		`CREATE TABLE lake.events_latest (
			subject VARCHAR, subject_bucket INTEGER, name VARCHAR, count BIGINT,
			first_seen TIMESTAMP WITH TIME ZONE, last_seen TIMESTAMP WITH TIME ZONE)`,
		`ALTER TABLE lake.events_latest SET PARTITIONED BY (subject_bucket)`,
	} {
		_, err := db.ExecContext(ctx, ddl)
		require.NoError(t, err, ddl)
	}
	require.False(t, latestSortedBySubject(t, ctx, db, "signals_latest"), "precondition: unsorted")
	require.False(t, latestSortedBySubject(t, ctx, db, "events_latest"), "precondition: unsorted")

	// A fresh materializer boot must migrate the existing unsorted rollups.
	mustMat(t, ctx, db)
	assert.True(t, latestSortedBySubject(t, ctx, db, "signals_latest"), "migration must sort an existing unsorted signals_latest")
	assert.True(t, latestSortedBySubject(t, ctx, db, "events_latest"), "migration must sort an existing unsorted events_latest")
	// The migration is a layout ALTER only: it must leave the catalog at the
	// format version DUCKLAKE_VERSION pins (#70), never migrate it.
	assert.Equal(t, duck.DefaultDuckLakeVersion, catalogFormatVersion(t, ctx, db), "the sort migration must not change the catalog format version")

	// Idempotent: a second boot must not error and must not ALTER again
	// (re-derives from the catalog; no re-ALTER churn).
	migrated := schemaVersion(t, ctx, db)
	mustMat(t, ctx, db)
	assert.True(t, latestSortedBySubject(t, ctx, db, "signals_latest"))
	assert.Equal(t, migrated, schemaVersion(t, ctx, db), "a reboot after the migration must mint zero schema changes")
}

// TestDuckLakePostgres_LatestSortAndLayoutStamp runs the sort and layout-stamp
// boot steps against a real Postgres catalog, where both probes read catalog
// metadata through the postgres extension and the stamp lands in the catalog
// database itself (meta). An unsorted pre-#4 rollup is migrated, a reboot
// mints no schema change, the stamp reads back, and the catalog stays at the
// pinned format version throughout. Gated on PG_CATALOG_DSN like the other
// Postgres-catalog suites.
func TestDuckLakePostgres_LatestSortAndLayoutStamp(t *testing.T) {
	dsn := pgCatalogDSN(t)
	ctx := context.Background()
	dataPath := os.Getenv("PG_DATA_PATH")
	if dataPath == "" {
		dataPath = t.TempDir()
	}
	db := newPGLakeService(t, dsn, dataPath).DB()

	// Rebuild both rollups as a pre-#4 catalog had them: partitioned, unsorted.
	for _, ddl := range []string{
		`DROP TABLE IF EXISTS lake.signals_latest`,
		`DROP TABLE IF EXISTS lake.events_latest`,
		`CREATE TABLE lake.signals_latest (
			subject VARCHAR, subject_bucket INTEGER, name VARCHAR, "timestamp" TIMESTAMP WITH TIME ZONE,
			value_number DOUBLE, value_string VARCHAR, loc_lat DOUBLE, loc_lon DOUBLE, loc_hdop DOUBLE, loc_heading DOUBLE,
			loc_ts TIMESTAMP WITH TIME ZONE, count BIGINT, first_seen TIMESTAMP WITH TIME ZONE, last_seen TIMESTAMP WITH TIME ZONE)`,
		`ALTER TABLE lake.signals_latest SET PARTITIONED BY (subject_bucket)`,
		`CREATE TABLE lake.events_latest (
			subject VARCHAR, subject_bucket INTEGER, name VARCHAR, count BIGINT,
			first_seen TIMESTAMP WITH TIME ZONE, last_seen TIMESTAMP WITH TIME ZONE)`,
		`ALTER TABLE lake.events_latest SET PARTITIONED BY (subject_bucket)`,
	} {
		_, err := db.ExecContext(ctx, ddl)
		require.NoError(t, err, ddl)
	}
	require.False(t, latestSortedBySubject(t, ctx, db, "signals_latest"), "precondition: unsorted")

	mustMat(t, ctx, db)
	assert.True(t, latestSortedBySubject(t, ctx, db, "signals_latest"), "boot must migrate signals_latest on a Postgres catalog")
	assert.True(t, latestSortedBySubject(t, ctx, db, "events_latest"), "boot must migrate events_latest on a Postgres catalog")
	assert.Equal(t, duck.DefaultDuckLakeVersion, catalogFormatVersion(t, ctx, db), "the migration must not change the catalog format version")

	migrated := schemaVersion(t, ctx, db)
	mustMat(t, ctx, db)
	assert.Equal(t, migrated, schemaVersion(t, ctx, db), "a reboot must mint zero schema changes")

	var stamped string
	require.NoError(t, db.QueryRowContext(ctx,
		"SELECT value FROM meta.dq_layout WHERE key = 'num_latest_buckets'").Scan(&stamped))
	assert.Equal(t, "256", stamped)
}
