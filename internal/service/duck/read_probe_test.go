package duck

import (
	"bytes"
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	dto "github.com/prometheus/client_model/go"
	"github.com/rs/zerolog"
	zlog "github.com/rs/zerolog/log"
	"github.com/stretchr/testify/require"
)

// histCount returns the observation count of a labelled histogram. Fetching the
// series creates it at zero when absent, which is what the "before" reads want.
func histCount(t *testing.T, h *prometheus.HistogramVec, label string) uint64 {
	t.Helper()
	o, err := h.GetMetricWithLabelValues(label)
	require.NoError(t, err)
	m, ok := o.(prometheus.Metric)
	require.True(t, ok, "histogram observer is not a Metric")
	var pb dto.Metric
	require.NoError(t, m.Write(&pb))
	return pb.GetHistogram().GetSampleCount()
}

func TestQueryLake_CountsRowsReturned(t *testing.T) {
	svc, err := NewService(Config{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = svc.Close() })

	before := histCount(t, lakeRowsReturned, "probeRows")

	rows, err := svc.queryLake(context.Background(), "probeRows", "SELECT * FROM range(7)")
	require.NoError(t, err)
	n := 0
	for rows.Next() {
		var v int64
		require.NoError(t, rows.Scan(&v))
		n++
	}
	require.NoError(t, rows.Err())
	require.NoError(t, rows.Close())
	require.Equal(t, 7, n)

	// One observation recorded, and the probe counted what the caller drained.
	require.Equal(t, before+1, histCount(t, lakeRowsReturned, "probeRows"))
	require.Equal(t, 7, rows.n)
}

func TestQueryLake_CloseIsIdempotent(t *testing.T) {
	svc, err := NewService(Config{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = svc.Close() })

	before := histCount(t, lakeRowsReturned, "probeIdem")

	rows, err := svc.queryLake(context.Background(), "probeIdem", "SELECT 1")
	require.NoError(t, err)
	require.NoError(t, rows.Close())
	require.NoError(t, rows.Close()) // call sites both defer Close and close early

	// Exactly one observation despite two Close calls — otherwise every
	// early-return path would double-count.
	require.Equal(t, before+1, histCount(t, lakeRowsReturned, "probeIdem"))
}

// TestQueryLake_ProfilingWritesAndCleansUp pins the SQL profiling plumbing: a
// profiled read pins a connection, DuckDB writes a plan file to the configured
// path, and Close removes it. The file carries the plan's filter literals, so
// leaving it behind is a data-hygiene problem as well as a disk one.
func TestQueryLake_ProfilingWritesAndCleansUp(t *testing.T) {
	dir := t.TempDir()
	svc, err := NewService(Config{ProfileReads: true, TempDirectory: dir})
	require.NoError(t, err)
	t.Cleanup(func() { _ = svc.Close() })

	rows, err := svc.queryLake(context.Background(), "probeProfile",
		"SELECT count(*) FROM range(1000) t(i) WHERE i % 2 = 0")
	require.NoError(t, err)
	require.NotNil(t, rows.conn, "a profiled read must pin its connection")
	require.NotEmpty(t, rows.profilePath, "profiling_output must be set for the read")

	for rows.Next() {
		var v int64
		require.NoError(t, rows.Scan(&v))
	}
	require.NoError(t, rows.Close())

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries, "the profiling file must not outlive the read")
	require.False(t, svc.profileBroken.Load(), "SQL profiling must not trip the panic latch")
}

// TestProfiling_NeverArmsThePool is the regression test for the 2026-07-29 stdout
// leak. Profiling used to be armed in the per-connection bootstrap, so EVERY query
// the pool ran was profiled — and the reads that do not route through queryLake
// (lake_latest.go, lake_rollup.go, latest.go, segments_source.go) never pin a
// profiling_output. DuckDB's default profiling_output is the empty string, which
// means "print the plan to stdout", so those plans went to the container log with
// their filter literals — subject DIDs included.
//
// Two halves of the same invariant: the bootstrap must not arm the pool, and a
// profiled read must disarm its connection before returning it.
func TestProfiling_NeverArmsThePool(t *testing.T) {
	for _, q := range bootstrapQueries(Config{ProfileReads: true}) {
		require.NotContains(t, strings.ToLower(q), "profiling",
			"the bootstrap must never arm profiling: it would profile every pooled query, "+
				"and the ones that pin no profiling_output print their plan to stdout")
	}

	// MaxConns=1 so every query below lands on the same connection — the only way
	// to observe a missed disarm.
	dir := t.TempDir()
	svc, err := NewService(Config{ProfileReads: true, TempDirectory: dir, MaxConns: 1})
	require.NoError(t, err)
	t.Cleanup(func() { _ = svc.Close() })

	// A connection straight out of the pool must be unarmed. This is the assertion
	// the bootstrap version failed: it handed out connections already set to
	// 'json', so the first non-queryLake read on each one printed its plan.
	require.False(t, profilingArmed(t, svc),
		"a pooled connection must not arrive armed; the first read on it that pins "+
			"no profiling_output would print its plan to stdout")

	rows, err := svc.queryLake(context.Background(), "probeDisarm", "SELECT 1")
	require.NoError(t, err)
	require.NotNil(t, rows.conn, "a profiled read must pin and arm its connection")
	for rows.Next() {
		var v int64
		require.NoError(t, rows.Scan(&v))
	}
	require.NoError(t, rows.Close())
	require.Empty(t, dirNames(t, dir), "the profiled read's plan file must not outlive it")

	// And it must go back unarmed, so the next non-queryLake read on it is not
	// profiled either.
	require.False(t, profilingArmed(t, svc),
		"a profiled read must disarm its connection before returning it to the pool")

	// The non-queryLake path, verbatim: straight to the pool, no profiling_output
	// pinned. Were the connection still armed, this plan would be written — to the
	// stale scratch path here, and to stdout in production.
	drainPooled(t, svc, "SELECT 2")

	require.Empty(t, dirNames(t, dir),
		"a query that does not route through queryLake must not be profiled")
	require.False(t, svc.profileBroken.Load(), "the disarm must not trip the latch")
}

// drainPooled runs stmt straight through the pool — the non-queryLake read path,
// verbatim — and drains it.
func drainPooled(t *testing.T, svc *Service, stmt string) {
	t.Helper()
	rows, err := svc.db.QueryContext(context.Background(), stmt)
	require.NoError(t, err)
	defer func() { require.NoError(t, rows.Close()) }()
	for rows.Next() {
		var v int64
		require.NoError(t, rows.Scan(&v))
	}
	require.NoError(t, rows.Err())
}

// profilingArmed reports whether a connection from svc's pool has profiling on.
// DuckDB reports enable_profiling as NULL when off and 'json'/'query_tree' when
// armed, so NULL is the unarmed state this asserts against.
func profilingArmed(t *testing.T, svc *Service) bool {
	t.Helper()
	var mode sql.NullString
	require.NoError(t, svc.db.QueryRowContext(context.Background(),
		"SELECT current_setting('enable_profiling')").Scan(&mode))
	return mode.Valid && mode.String != ""
}

// dirNames lists dir's entries, for asserting no profiling artifact was written.
func dirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	return names
}

// The parser is pinned against a real DuckLake plan rather than a hand-written
// fixture: "Total Files Read" is free text inside extra_info, so its exact
// rendering is what the metric depends on.
func TestParseProfileFilesRead(t *testing.T) {
	ducklakePlan := []byte(`{"extra_info":{},"children":[
		{"operator_type":"TABLE_SCAN","extra_info":{"Table":"raw_events","Total Files Read":"90"},"children":[]},
		{"operator_type":"TABLE_SCAN","extra_info":{"Table":"other","Total Files Read":"7"},"children":[]}]}`)

	files, ok, tree := parseProfileFilesRead(ducklakePlan)
	require.True(t, ok)
	require.True(t, tree)
	require.Equal(t, int64(90), files, "the widest scan characterises the read, so max not sum")

	// DuckDB 2.0 shape: metric groups at the top level, the operator tree under
	// "operator" (no root "children").
	v2Plan := []byte(`{"io":{"total_bytes_read":1263},"query":{"total_time":0.01},"operator":[
		{"type":"RESULT_COLLECTOR","extra_info":{},"children":[
			{"type":"UNGROUPED_AGGREGATE","extra_info":{"Aggregates":"count_star()"},"children":[
				{"type":"TABLE_SCAN","extra_info":{"Table":"lake.main.raw_events","Total Files Read":"3","Inlined Tables Read":"1"},"children":[]}]}]}]}`)
	files, ok, tree = parseProfileFilesRead(v2Plan)
	require.True(t, ok, "the DuckDB 2.0 profiling layout must still yield the file count")
	require.True(t, tree)
	require.Equal(t, int64(3), files)

	// A plan with no file count (a range scan, an in-memory table) suppresses the
	// metric rather than reporting zero files read, but its tree is still known.
	_, ok, tree = parseProfileFilesRead([]byte(`{"operator":[{"type":"TABLE_SCAN","extra_info":{"Function":"RANGE"},"children":[]}]}`))
	require.False(t, ok)
	require.True(t, tree)

	// Malformed JSON must not panic the read that already returned rows.
	_, ok, tree = parseProfileFilesRead([]byte("{not json"))
	require.False(t, ok)
	require.False(t, tree)

	// A layout with the tree somewhere the walk doesn't look is not a known tree.
	_, ok, tree = parseProfileFilesRead([]byte(`{"query":{"total_time":0.01},"plan":[{"type":"TABLE_SCAN"}]}`))
	require.False(t, ok)
	require.False(t, tree)
}

// TestQueryLake_ProfilingRecordsFilesRead runs a profiled read against a real
// DuckLake table and requires dq_lake_files_read to be observed. The parser test
// alone can't catch a DuckDB upgrade that moves or renames what it parses: that is
// how the 2.0 profiling rework would have dropped the metric with only a warn log.
func TestQueryLake_ProfilingRecordsFilesRead(t *testing.T) {
	dir := t.TempDir()
	svc := newLocalService(t, Config{
		DuckLakeEnabled: true,
		CatalogDSN:      dir + "/catalog.ducklake",
		DataPath:        dir + "/lakedata",
		ProfileReads:    true,
		TempDirectory:   dir,
	})
	ctx := context.Background()
	_, err := svc.db.ExecContext(ctx, "CREATE TABLE lake.probe_files (i BIGINT)")
	require.NoError(t, err)
	for range 2 { // above the inlining limit, so each insert writes a Parquet file
		_, err = svc.db.ExecContext(ctx, "INSERT INTO lake.probe_files SELECT i FROM range(100) t(i)")
		require.NoError(t, err)
	}

	before := histCount(t, lakeFilesRead, "probeFiles")
	rows, err := svc.queryLake(ctx, "probeFiles", "SELECT count(*) FROM lake.probe_files WHERE i % 7 = 0")
	require.NoError(t, err)
	for rows.Next() {
		var n int64
		require.NoError(t, rows.Scan(&n))
		require.Equal(t, int64(30), n)
	}
	require.NoError(t, rows.Close())
	require.Equal(t, before+1, histCount(t, lakeFilesRead, "probeFiles"),
		"a profiled DuckLake read must observe dq_lake_files_read")
}

func TestQueryLake_ProfilingOffDoesNotPinConnection(t *testing.T) {
	svc, err := NewService(Config{})
	require.NoError(t, err)
	t.Cleanup(func() { _ = svc.Close() })

	rows, err := svc.queryLake(context.Background(), "probeNoPin", "SELECT 1")
	require.NoError(t, err)
	require.Nil(t, rows.conn, "default path must go through the pool, not a checked-out conn")
	require.NoError(t, rows.Close())
}

func TestFingerprintStmt_RemovesLiterals(t *testing.T) {
	in := `SELECT type FROM lake.raw_events WHERE subject = 'did:erc721:137:0xbA5:000042' ` +
		`AND subject_bucket = 137 AND time > make_timestamp(1750000000000000)`
	got := fingerprintStmt(in)

	// The two things a slow-read line must not leak, and the shape it must keep.
	require.NotContains(t, got, "0xbA5")
	require.NotContains(t, got, "1750000000000000")
	require.Contains(t, got, "FROM lake.raw_events WHERE subject = ?")
	require.Contains(t, got, "subject_bucket = ?")
}

func TestFingerprintStmt_Truncates(t *testing.T) {
	got := fingerprintStmt(strings.Repeat("a ", 500))
	require.LessOrEqual(t, len(got), 404)
	require.True(t, strings.HasSuffix(got, "…"))
}

func TestSlowReadThreshold_Default(t *testing.T) {
	require.Equal(t, DefaultSlowReadThreshold, (&Service{}).slowReadThreshold())
	require.Equal(t, 5*time.Second, (&Service{slowRead: 5 * time.Second}).slowReadThreshold())
}

// TestQueryLake_ProfilingWorksWithPoisonRecovery is the regression test for the
// 2026-07-29 incident: ProfileReads AND PoisonRecovery together — production's
// exact configuration, and the one combination the original tests omitted.
//
// Under the old C-API path this panicked (duckdb-go's GetProfilingInfo
// type-asserts the raw driver connection to its own *Conn, which dq's
// recoveringConn wrapper is not), the panic unwound into the request's recovery
// middleware, and live GraphQL reads failed. Going through SQL means the
// wrapper is irrelevant: profiling now WORKS in this configuration rather than
// merely failing safely.
func TestQueryLake_ProfilingWorksWithPoisonRecovery(t *testing.T) {
	dir := t.TempDir()
	svc, err := NewService(Config{ProfileReads: true, PoisonRecovery: true, TempDirectory: dir})
	require.NoError(t, err)
	t.Cleanup(func() { _ = svc.Close() })

	before := histCount(t, lakeRowsReturned, "probePoison")

	require.NotPanics(t, func() {
		rows, err := svc.queryLake(context.Background(), "probePoison", "SELECT * FROM range(3)")
		require.NoError(t, err)
		require.NotEmpty(t, rows.profilePath, "profiling must be active despite the connection wrapper")
		for rows.Next() {
			var v int64
			require.NoError(t, rows.Scan(&v))
		}
		require.NoError(t, rows.Close())
	})

	// The row count must survive: under the old path the panic fired ahead of
	// this observation, which is why the whole probe went dark in prod.
	require.Equal(t, before+1, histCount(t, lakeRowsReturned, "probePoison"))

	// And profiling must NOT be latched off — the wrapper no longer breaks it.
	require.False(t, svc.profileBroken.Load(),
		"SQL profiling must survive the poison-recovery connection wrapper")

	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	require.Empty(t, entries, "the profiling file must not outlive the read")
}

// captureLog points the global logger the probe writes through at a buffer for
// the rest of the test.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := zlog.Logger
	zlog.Logger = zerolog.New(&buf)
	t.Cleanup(func() { zlog.Logger = prev })
	return &buf
}

// writeProfile writes body where DuckDB would have put a read's profiling JSON
// and returns the lakeRows that observes it.
func writeProfile(t *testing.T, svc *Service, op, body string) *lakeRows {
	t.Helper()
	path := filepath.Join(t.TempDir(), "profile.json")
	require.NoError(t, os.WriteFile(path, []byte(body), 0o600))
	return &lakeRows{op: op, svc: svc, profilePath: path}
}

// A profile whose layout the parser doesn't know (DuckDB moved the operator tree
// again) or that isn't JSON at all must not take dq_lake_files_read silent with
// nothing in the log: it warns, once, and never panics the read it measures.
func TestObserveProfile_UnrecognizedLayoutWarnsOnce(t *testing.T) {
	logs := captureLog(t)
	svc := &Service{}
	const op = "probeUnrecognized"
	before := histCount(t, lakeFilesRead, op)

	for _, body := range []string{
		`{"query":{"total_time":0.01},"plan":[{"type":"TABLE_SCAN","extra_info":{"Total Files Read":"3"}}]}`,
		`{not json`,
		`{"operator":[]}`,
	} {
		r := writeProfile(t, svc, op, body)
		require.NotPanics(t, r.observeProfile)
		require.NoFileExists(t, r.profilePath, "the profile carries filter literals and must always be removed")
	}

	require.Equal(t, 1, strings.Count(logs.String(), "no recognizable operator tree"),
		"one warning per process, not one per read: %s", logs.String())
	require.Contains(t, logs.String(), `"level":"warn"`)
	require.Equal(t, before, histCount(t, lakeFilesRead, op), "nothing parsed, so nothing observed")
	require.False(t, svc.profileBroken.Load(), "an unrecognized profile is not a broken profiler")
}

// A recognized operator tree is not drift, even without a file count (a plan
// with no DuckLake scan): no warning.
func TestObserveProfile_RecognizedTreeDoesNotWarn(t *testing.T) {
	logs := captureLog(t)
	svc := &Service{}
	for _, body := range []string{
		`{"operator":[{"type":"PROJECTION","extra_info":{},"children":[{"type":"DUMMY_SCAN","extra_info":{},"children":[]}]}]}`,
		`{"extra_info":{},"children":[{"operator_type":"PROJECTION","extra_info":{},"children":[]}]}`,
		`{"operator":[{"type":"TABLE_SCAN","extra_info":{"Total Files Read":"2"},"children":[]}]}`,
	} {
		require.NotPanics(t, writeProfile(t, svc, "probeRecognized", body).observeProfile)
	}
	require.Empty(t, logs.String())
}
