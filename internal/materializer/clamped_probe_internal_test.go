package materializer

import (
	"context"
	"database/sql"
	"fmt"
	"regexp"
	"strconv"
	"testing"
	"time"

	"github.com/DIMO-Network/dq/internal/service/duck"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newInternalLake opens an embedded DuckLake catalog with din's raw_events
// table and bootstraps the decoded schema, for tests that need package
// internals against a real catalog.
func newInternalLake(t *testing.T) *sql.DB {
	t.Helper()
	ctx := context.Background()
	dir := t.TempDir()
	svc, err := duck.NewService(duck.Config{
		DuckLakeEnabled: true,
		CatalogDSN:      dir + "/catalog.ducklake",
		DataPath:        dir + "/lakedata",
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = svc.Close() })
	db := svc.DB()
	_, err = db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS lake.raw_events (
		subject VARCHAR, "time" TIMESTAMP WITH TIME ZONE, type VARCHAR, id VARCHAR,
		source VARCHAR, producer VARCHAR, data_content_type VARCHAR, data_version VARCHAR,
		extras VARCHAR, data VARCHAR, data_base64 BLOB, data_index_key VARCHAR, voids_id VARCHAR)`)
	require.NoError(t, err)
	return db
}

// seedSignalDays writes 200 speed rows per UTC day starting at first, one
// INSERT (one data file per partition) per day, into the given bucket. The
// rows span the whole day and carry hex cloud_event_ids spread over the
// whole key space, as production ids are, so neither column's file
// statistics can prune a probe the way tidy test ids would.
func seedSignalDays(t *testing.T, db *sql.DB, bucket int, first time.Time, days int) {
	t.Helper()
	for d := range days {
		day := first.AddDate(0, 0, d)
		_, err := db.ExecContext(context.Background(), fmt.Sprintf(`INSERT INTO lake.signals
			SELECT 'did:hist:%[1]d', %[1]d, 'speed', TIMESTAMPTZ '%[2]s' + i * INTERVAL 7 MINUTE,
				's', 'p', md5('hist-%[1]d-%[3]s-' || i), i, '', 0, 0, 0, 0
			FROM range(200) t(i)`, bucket, day.Format("2006-01-02 15:04:05+00"), day.Format("20060102")))
		require.NoError(t, err)
	}
}

var filesReadRE = regexp.MustCompile(`Total Files Read:\s*([0-9]+)`)

// maxFilesRead runs EXPLAIN ANALYZE on stmt inside a rolled-back transaction
// and returns the largest "Total Files Read" any scan reported: the probe's
// scan of the decoded table (the staged parquet scan reports 1).
func maxFilesRead(t *testing.T, db *sql.DB, stmt string) int {
	t.Helper()
	ctx := context.Background()
	conn, err := db.Conn(ctx)
	require.NoError(t, err)
	defer conn.Close() //nolint:errcheck
	tx, err := conn.BeginTx(ctx, nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	rows, err := tx.QueryContext(ctx, "EXPLAIN ANALYZE "+stmt)
	require.NoError(t, err)
	defer rows.Close() //nolint:errcheck
	most := 0
	for rows.Next() {
		var key, plan string
		require.NoError(t, rows.Scan(&key, &plan))
		for _, m := range filesReadRE.FindAllStringSubmatch(plan, -1) {
			n, err := strconv.Atoi(m[1])
			require.NoError(t, err)
			most = max(most, n)
		}
	}
	require.NoError(t, rows.Err())
	return most
}

// The clamped-row anti-join must stay bounded as history grows: it probes only
// the days of the batch's clamp anchors and raw timestamps, exactly like the
// unclamped probe is bounded to its batch's days. An unbounded probe reads
// every data file of lake.signals on every window that carries a broken-clock
// row (the M5 failure main fixed for unclamped rows).
func TestClampedProbeFilesReadDoNotGrowWithHistory(t *testing.T) {
	ctx := context.Background()
	db := newInternalLake(t)
	_, err := NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.NoError(t, err)

	subject := "did:erc721:137:0xclamp:1"
	bucket := duck.HashBucket(subject)
	anchor := time.Date(2026, 9, 20, 12, 0, 0, 0, time.UTC)
	raw := time.Unix(5, 0).UTC()
	rows := []SignalRow{{
		Subject: subject, SubjectBucket: int32(bucket), Name: "speed",
		Timestamp: anchor, RawTimestamp: raw, CloudEventID: "7f3c9e21d4b8a06f5e2d1c0b9a887766",
		Source: "s", Producer: subject,
	}}
	measure := func() int {
		tmp, err := writeTempParquet(t.TempDir(), writeClampedSignalParquet, rows)
		require.NoError(t, err)
		return maxFilesRead(t, db, antiJoinInsertClamped("lake.signals", tmp, clampedSignalProbeTimes(rows), false))
	}

	// History in the clamped row's bucket and another bucket, including the
	// anchor's day and the raw timestamp's day, so the probe has a file to
	// read wherever a copy could be.
	other := (bucket + 1) % duck.NumLatestBuckets
	for _, b := range []int{bucket, other} {
		seedSignalDays(t, db, b, raw.Truncate(24*time.Hour), 1)
		seedSignalDays(t, db, b, anchor.AddDate(0, 0, -20).Truncate(24*time.Hour), 21)
	}
	before := measure()

	// Triple the history: 40 more days in each bucket, none on the probed days.
	seedSignalDays(t, db, bucket, anchor.AddDate(0, 0, -80).Truncate(24*time.Hour), 40)
	seedSignalDays(t, db, other, anchor.AddDate(0, 0, -80).Truncate(24*time.Hour), 40)
	after := measure()

	t.Logf("clamped probe files read: %d before history grew, %d after", before, after)
	assert.Equal(t, before, after, "the clamped probe must not read more files as unrelated history grows")
	assert.LessOrEqual(t, after, 2, "the clamped probe reads only the anchor's and the raw timestamp's day files")
}

// The bucket-count guard must refuse before ensureSchema issues any DDL
// against the shared catalog: a binary built with a different bucket count
// must not create or alter a single table on its way to refusing.
func TestLayoutGuardRefusesBeforeAnyDDL(t *testing.T) {
	ctx := context.Background()
	db := newInternalLake(t)
	for _, s := range []string{
		`CREATE TABLE meta.dq_layout (key VARCHAR, value VARCHAR)`,
		`INSERT INTO meta.dq_layout VALUES ('num_latest_buckets', '128')`,
	} {
		_, err := db.ExecContext(ctx, s)
		require.NoError(t, err)
	}
	_, err := NewDuckLakeMaterializer(ctx, db, zerolog.Nop())
	require.Error(t, err)
	assert.Contains(t, err.Error(), "num_latest_buckets=128")
	var n int
	require.NoError(t, db.QueryRowContext(ctx,
		`SELECT count(*) FROM duckdb_tables() WHERE database_name = 'lake' AND table_name IN ('signals', 'events', 'signals_latest', 'events_latest', 'ingest_progress')`).Scan(&n))
	assert.Zero(t, n, "a refused boot must not have created any decoded table")
}
