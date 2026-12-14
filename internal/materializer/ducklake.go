package materializer

import (
	"cmp"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/DIMO-Network/dq/internal/service/duck"
	"github.com/DIMO-Network/dq/pkg/blobcrypt"
	"github.com/DIMO-Network/dq/pkg/eventrepo"
	"github.com/rs/zerolog"
	"golang.org/x/sync/errgroup"
)

// DuckLakeMaterializer decodes din's raw layer entirely through the shared
// DuckLake catalog: it reads new rows from lake.raw_events via a snapshot
// diff, decodes them with model-garage, and writes lake.signals / lake.events
// — advancing a single snapshot cursor in lake.ingest_progress in the same
// transaction as the inserts. The transaction is the commit protocol:
// exactly-once by construction, concurrent-writer safe (a same-range race
// conflicts at commit and the loser retries from the new snapshot).
//
// There is no S3 LIST, no watermark.json, and no settle window: a row appears
// in lake.raw_events only after din committed its snapshot, so there is no
// pre-PUT key race to guard against. din's lake maintenance bounds history by
// LAKE_SNAPSHOT_RETENTION; the cursor must stay within that window.
type DuckLakeMaterializer struct {
	db  *sql.DB
	log zerolog.Logger
	// blobs resolves externalized payloads: din writes payloads larger than
	// the inline threshold to S3 and leaves only a data_index_key (under
	// BlobKeyPrefix) on the raw_events row. Without it those rows decode to
	// nothing. nil disables blob resolution (blobs not expected, e.g. tests).
	blobs      eventrepo.ObjectGetter
	blobBucket string
	// blobCipher decrypts payloads din sealed client-side (nil = read as-is).
	blobCipher *blobcrypt.Cipher
	// maxSnapshotSpan bounds the snapshot span processed per RunOnce pass so a
	// large backlog (lag, restart, historical backfill) is drained in
	// memory-bounded chunks instead of materializing the entire (cur, head]
	// delta at once and OOM-killing the single writer. <= 0 means unbounded.
	maxSnapshotSpan int64
	// tempDir is where per-batch parquet is staged for read_parquet. Empty uses
	// the OS default ($TMPDIR/tmp on the container root, which has no size limit);
	// set it (DUCKDB_TEMP_DIRECTORY) to the sized spill volume so a batch's temp
	// file lands there, not on the root fs.
	tempDir string
	// lastProgressReport / lastReportedSnapshot throttle the per-batch
	// expiry-floor heartbeat (see maybeReportProgress) and track what was last
	// published so the tail is flushed exactly once on catch-up.
	//
	// These are deliberately unsynchronized: the materializer is a single writer
	// (RunOnce/reportProgress run only on the one decode-loop goroutine, enforced by
	// the MaterializerShardCount>1 refusal in backend.go). If a second concurrent
	// caller of RunOnce/reportProgressNow is ever added, guard these with a mutex —
	// they would otherwise be a data race.
	lastProgressReport   time.Time
	lastReportedSnapshot int64
	// lastRawMissingLog throttles the "lake.raw_events not present yet" info log so
	// a dq that booted before din doesn't log every poll (S8). Single-writer, so
	// unsynchronized like the progress fields.
	lastRawMissingLog time.Time
	// lastRawTypes is when raw_types_latest was last rebuilt (maybeRefreshRawTypes).
	// Zero, not boot time: the first pass rebuilds it immediately. That is what
	// backfills a freshly created table (the rebuild IS the backfill, one
	// whole-table pass either way), and after a restart it caps staleness at
	// one boot instead of boot + interval. One ~4.5 s scan per boot.
	// Single-writer, so unsynchronized like the progress fields.
	lastRawTypes time.Time
	// erasures is meta.din_erasures as of the current pass (loadErasures); rows
	// of those subjects are not materialized. Single-writer, unsynchronized.
	erasures erasureSet

	// backfillMode tunes the writer for a large one-time catch-up: it skips the
	// cross-batch dedup anti-join on insert (a clean historical load carries no
	// redeliveries, and the read path dedups regardless). Steady state leaves it
	// false so the bounded anti-join still guards against NATS redeliveries.
	backfillMode bool
	// dirtySubjects accumulates the subjects whose lake.signals changed since
	// the last FlushRollup. The rollup is maintained OFF the decode commit (a
	// materialized view should never block the writer); FlushRollup recomputes
	// only these subjects' rollup rows. Subjects, not buckets (B2): bucket
	// dirtiness saturates — with ~1.5k active vehicles per flush window all
	// 256 buckets are dirty and a bucket recompute is a full-table recompute,
	// O(retained history) per flush on the decode goroutine. Subject-scoped
	// recompute is O(active subjects' own histories), keeps the same
	// self-healing exactness, and is bounded per txn by rollupSubjectChunk.
	// Single-writer: mutated only on the decode-loop goroutine
	// (commit/FlushRollup), so unsynchronized like the progress fields.
	dirtySubjects map[string]struct{}
	// rollupFullRebuild escalates the next FlushRollup to a full
	// RecomputeRollup: set when the dirty set overflowed maxDirtySubjects
	// (fleet-wide catch-up) — per-subject tracking is no cheaper than a
	// rebuild at that point, and the map must not grow unbounded.
	rollupFullRebuild bool
	// dirtyEventSubjects is the events_latest analogue of dirtySubjects (finding
	// #5a): subjects whose lake.events rows changed since the last FlushEventRollup.
	// The events rollup is maintained OFF the decode commit exactly like
	// signals_latest, mirroring the same subject-scoped, chunked, self-healing
	// recompute. Single-writer, so unsynchronized like dirtySubjects.
	dirtyEventSubjects map[string]struct{}
	// eventRollupFullRebuild escalates the next FlushEventRollup to a full
	// RecomputeEventRollup — set on overflow (like rollupFullRebuild) and, once at
	// first-create, to backfill events_latest from a pre-existing lake.events base
	// (the migration case: an existing catalog getting the rollup for the first time).
	eventRollupFullRebuild bool
	// maxDirtySubjects is the overflow cap (defaultMaxDirtySubjects). Shared by both
	// dirty sets.
	maxDirtySubjects int

	// windowByteBudget / maxRowsPerWindow bound the resident working set of a SINGLE
	// snapshot's decode+write (finding #1c). maxSnapshotSpan count-bounds the
	// MULTI-snapshot backlog, but a single fat snapshot (span can't drop below 1) with
	// a large blob fan-out would still materialize whole and OOM the writer. Instead
	// the (cursor, to] insert delta is read+decoded+written in row-key-ordered WINDOWS:
	// intermediate windows are written idempotently WITHOUT advancing the cursor, and
	// only the FINAL window's transaction advances it — so "cursor advanced ⟺ every
	// window durable" still holds and a crash mid-span re-reads from the un-advanced
	// cursor, the anti-join collapsing already-written windows. A window is flushed once
	// its resident raw-payload bytes reach windowByteBudget OR its row count reaches
	// maxRowsPerWindow. <= 0 disables that bound (the other still applies).
	windowByteBudget int64
	maxRowsPerWindow int
	// maxDaysPerWindow bounds the distinct UTC days one write txn touches
	// (R3 #13, see splitBatchByDaySpan). <= 0 disables the split.
	maxDaysPerWindow int
	// windowCommitHook is a TEST-ONLY seam: called after each INTERMEDIATE
	// window/part commits (never for the final cursor-advancing commit).
	// Index convention: plain intermediate windows and final-window split
	// parts get the running 0-based windowIdx; intermediate-window split
	// parts (writeSplitWindow) get negative indices (-1-i). Tests should
	// count invocations or match on sign, not on specific positive values.
	// Returning an error aborts the pass after that window is durable but
	// before the cursor advances, deterministically reproducing a crash
	// mid-span. nil in production.
	windowCommitHook func(windowIndex int) error
	// eraseDeleteHook is a TEST-ONLY seam (WithEraseDeleteHook) over the DELETEs
	// an erasure relies on: the base-table DELETEs in eraseDecoded and the
	// rollup DELETEs of the recomputes it runs (signals_latest, events_latest,
	// raw_types_latest; shared with the flush/refresh paths). Each is passed its
	// table first, and true skips it, standing in for a DELETE that races din's
	// compaction and removes nothing. nil in production.
	eraseDeleteHook func(table string) (skip bool)
	// maxErasuresPerPass caps the cars one EraseDue pass takes on
	// (defaultMaxErasuresPerPass when <= 0); eraseFailedAt records when each
	// still-due car last failed, so failing cars go last. Single-writer.
	maxErasuresPerPass int
	eraseFailedAt      map[string]time.Time
	// latestPub, when set (WithLatestPublisher), receives every decoded signal
	// batch before its catalog transaction — see publishLatest for the ordering
	// rationale. Best-effort by contract; nil disables it.
	latestPub LatestPublisher

	// Daily rollup refresh state (dq#55; daily_rollup.go). Single-writer like
	// the dirty sets: mutated only on the decode-loop goroutine.
	//
	// dailyMode/dailyDelay come from WithDailyRollup; dailyWatermark is the
	// loaded UTC-midnight boundary (zero until LoadDailyRollupState, or when no
	// refresh has ever run — the seed case); dailyStateLoaded gates the hot
	// path so late-subject marking never runs against an unloaded watermark.
	// dailyLateSeen dedups late-subject INSERTs between refreshes (bounded by
	// maxDirtySubjects; overflow only costs duplicate rows in the late table).
	dailyMode        DailyRollupMode
	dailyDelay       time.Duration
	dailyWatermark   time.Time
	dailyStateLoaded bool
	dailyLateSeen    map[string]struct{}
}

// WithBackfillMode toggles backfill tuning (skip the cross-batch dedup anti-join;
// the caller defers rollup maintenance to a single FlushRollup at catch-up).
// Returns m for chaining.
func (m *DuckLakeMaterializer) WithBackfillMode(on bool) *DuckLakeMaterializer {
	m.backfillMode = on
	return m
}

// snapshotCursorPartition is the single ingest_progress key holding the last
// raw_events snapshot id this decoder has processed.
const snapshotCursorPartition = "lake.raw_events#snapshot"

// defaultMaxSnapshotSpan caps how many snapshots one RunOnce pass drains. It
// bounds the pass by snapshot COUNT, not by bytes: the real worst-case working set
// is up to span × the per-bundle inline payload size — din flushes bundles at up to
// 128 MiB, so on the order of ~2 GiB of inline payload at span=16 — PLUS the resident
// bytes of every blob resolved for the pass, which is currently UNBOUNDED (resolveBlobs
// holds all fetched payloads in memory at once). So this is a COARSE memory guard, not
// a tight one; a byte-budget bound over the combined inline+blob working set is the real
// fix (H6, deferred). The Run loop re-polls immediately while a batch was processed, so
// a backlog still drains continuously.
//
// TODO(load-review #1c): bound the pass by a BYTE budget over the resident inline+blob
// working set, paginating WITHIN a single oversized snapshot so no snapshot is atomic.
// The multi-snapshot case is already count-bounded here; the residual OOM is ONE
// snapshot with a large blob fan-out (span can't drop below 1), whose readDelta slice +
// resolveBlobs payloads are unbounded. This was NOT implemented because it changes the
// commit's atomicity model, and the exactly-once protocol is chaos-test-proven (60+
// SIGKILL iterations) — a change here must be re-proven the same way, not just unit-
// tested. Design for the human implementer:
//   - Page a single snapshot's rows by a stable ROW-KEY window (order by
//     (subject, timestamp, cloud_event_id); carry a >last-key cursor), reading and
//     decoding one byte-bounded window at a time instead of the whole delta.
//   - Write each window with the EXISTING idempotent antiJoinInsert (keyed on
//     cloud_event_id) in its own txn that DOES NOT advance the ingest_progress cursor.
//     Intermediate windows are safe to re-do: a crash mid-snapshot re-reads from the
//     window start and the anti-join collapses the already-written rows.
//   - Advance the cursor to `to` only in the FINAL window's txn, coupled with that
//     window's insert exactly as commit() does today — so "cursor advanced ⟺ every
//     window durable" still holds and commitLanded's lost-ack disambiguation is
//     unchanged. Do NOT split the cursor advance from ALL inserts (that breaks the
//     lost-ack invariant); only the LAST insert stays coupled to it.
//   - Note the interaction with maybeRecoverExpired: if din expires the snapshot after
//     some windows are written but before the final cursor advance, restart takes the
//     expiry-skip path leaving a partial write — same class as today's cursor-expiry
//     gap, now recoverable via BackfillTimeRange (finding #1a).
// Until then, size LAKE_SNAPSHOT_RETENTION and pod memory so a single snapshot's
// working set fits, and rely on the crashloop being visible (pass errors) rather than
// silent.
const defaultMaxSnapshotSpan = 16

// NewDuckLakeMaterializer ensures the decoded tables + cursor row exist and
// returns a materializer over db (which must have the shared catalog attached
// as schema "lake", with din's raw_events present).
func NewDuckLakeMaterializer(ctx context.Context, db *sql.DB, log zerolog.Logger) (*DuckLakeMaterializer, error) {
	registerMetrics()
	m := &DuckLakeMaterializer{
		db:                 db,
		log:                log.With().Str("component", "ducklake-materializer").Logger(),
		maxSnapshotSpan:    defaultMaxSnapshotSpan,
		maxDaysPerWindow:   defaultMaxDaysPerWindow,
		dirtySubjects:      map[string]struct{}{},
		dirtyEventSubjects: map[string]struct{}{},
		maxDirtySubjects:   defaultMaxDirtySubjects,
		windowByteBudget:   defaultWindowByteBudget,
		maxRowsPerWindow:   defaultWindowMaxRows,
	}
	if err := m.ensureSchema(ctx); err != nil {
		return nil, err
	}
	return m, nil
}

// WithMaxSnapshotSpan overrides the per-pass snapshot-span bound (see the field
// doc). A non-positive n restores unbounded behavior. Returns m for chaining.
func (m *DuckLakeMaterializer) WithMaxSnapshotSpan(n int64) *DuckLakeMaterializer {
	m.maxSnapshotSpan = n
	return m
}

// defaultWindowByteBudget / defaultWindowMaxRows bound one intra-snapshot window's
// resident working set (finding #1c). 64 MiB of raw payloads keeps a window well inside
// the pod's non-DuckDB headroom even under a large blob fan-out; the row cap bounds the
// count when payloads are tiny (so the decoded-row and temp-parquet working set stays
// bounded too). windowReadChunk is how many change-feed rows are read per query while
// filling a window.
const (
	defaultWindowByteBudget = 64 << 20 // 64 MiB
	defaultWindowMaxRows    = 100_000
	windowReadChunk         = 512
)

// WithWindowByteBudget overrides the per-window resident-byte bound (finding #1c).
// A non-positive n disables the byte bound (the row cap still applies). Returns m.
func (m *DuckLakeMaterializer) WithWindowByteBudget(n int64) *DuckLakeMaterializer {
	m.windowByteBudget = n
	return m
}

// WithMaxRowsPerWindow overrides the per-window row cap (finding #1c). A non-positive n
// disables the row bound (the byte budget still applies). Tests use a tiny value to force
// multi-window pagination of a small snapshot. Returns m.
func (m *DuckLakeMaterializer) WithMaxRowsPerWindow(n int) *DuckLakeMaterializer {
	m.maxRowsPerWindow = n
	return m
}

// WithMaxDaysPerWindow overrides the distinct-UTC-day bound per write txn
// (R3 #13, see splitBatchByDaySpan). <= 0 disables the split. Returns m.
func (m *DuckLakeMaterializer) WithMaxDaysPerWindow(n int) *DuckLakeMaterializer {
	m.maxDaysPerWindow = n
	return m
}

// WithWindowCommitHook installs the TEST-ONLY crash seam (see the field doc): the hook
// runs after each intermediate window commits, and a returned error aborts the pass
// before the cursor advances. Returns m.
func (m *DuckLakeMaterializer) WithWindowCommitHook(fn func(windowIndex int) error) *DuckLakeMaterializer {
	m.windowCommitHook = fn
	return m
}

// WithBlobStore configures blob-payload resolution: when a raw_events row has
// no inline data but a data_index_key under BlobKeyPrefix, the materializer
// downloads the payload from bucket via getter before decoding. Mirrors the
// fetch path's LakeEventService.resolvePayload. Returns m for chaining.
func (m *DuckLakeMaterializer) WithBlobStore(getter eventrepo.ObjectGetter, bucket string) *DuckLakeMaterializer {
	m.blobs = getter
	m.blobBucket = bucket
	return m
}

// WithBlobCipher sets the cipher used to decrypt downloaded blob payloads (din
// seals them client-side). A nil cipher leaves payloads untouched. Returns m.
func (m *DuckLakeMaterializer) WithBlobCipher(c *blobcrypt.Cipher) *DuckLakeMaterializer {
	m.blobCipher = c
	return m
}

// WithTempDir stages per-batch parquet under dir (the sized DuckDB spill volume)
// instead of the OS default temp dir. Empty keeps the default. Returns m.
func (m *DuckLakeMaterializer) WithTempDir(dir string) *DuckLakeMaterializer {
	m.tempDir = dir
	return m
}

func (m *DuckLakeMaterializer) ensureSchema(ctx context.Context) error {
	// R3 #14: refuse to write into a catalog bucketed differently than this
	// binary, before any DDL. A refused boot must leave the shared catalog
	// exactly as it found it: no created table, no sort ALTER. The guard lives
	// in meta, which does not depend on the lake tables.
	if err := m.ensureLayoutGuard(ctx); err != nil {
		return err
	}
	sigTmp, err := writeTempParquet(m.tempDir, writeSignalParquet, []SignalRow{})
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(sigTmp) }()
	evTmp, err := writeTempParquet(m.tempDir, writeEventParquet, []EventRow{})
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(evTmp) }()

	// A decoded table's layout is declared in its CREATE, and only a missing table
	// is created, so check existence before building the DDL: an existing table
	// gets no layout statement at all (see setupStatements for why re-declaring
	// layout with an ALTER is a crash, not a no-op, and for the one case an
	// existing table can lack its layout).
	exists := map[string]bool{}
	for _, t := range []string{"signals", "events", "signals_latest", "events_latest"} {
		ok, err := m.tableExists(ctx, "lake", t)
		if err != nil {
			return err
		}
		exists[t] = ok
	}
	if exists["signals_latest"] {
		hasLocTS, err := m.columnExists(ctx, "signals_latest", "loc_ts")
		if err != nil {
			return err
		}
		exists["signals_latest.loc_ts"] = hasLocTS
	}
	stmts := setupStatements(exists, sigTmp, evTmp)
	// IF NOT EXISTS still raises a commit conflict when two materializers
	// bootstrap a fresh catalog at once (both transactions start before
	// either commits). Retry: by the next attempt the other transaction has
	// committed and IF NOT EXISTS is a no-op.
	for _, s := range stmts {
		var err error
		for attempt := 0; attempt < 5; attempt++ {
			if _, err = m.db.ExecContext(ctx, s); err == nil || !isCommitConflict(err) {
				break
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(time.Duration(attempt+1) * 100 * time.Millisecond):
			}
		}
		if err != nil {
			return fmt.Errorf("ensuring lake schema: %w", err)
		}
	}
	// H9 upgrade backfill, crash-safe: rollup rows written before the loc_ts
	// column read as NULL, which the read path serves as the 1970 epoch —
	// DORMANT vehicles (never dirtied again) would return epoch location
	// timestamps forever. The NULL rows themselves are the persistent
	// migration marker: every write path (subject flush AND full rebuild)
	// coalesces loc_ts to at least the epoch literal, so "any NULL exists"
	// precisely means "backfill incomplete" — surviving any crash between the
	// ADD COLUMN and the first successful flush, unlike an in-memory flag.
	if exists["signals_latest"] {
		var pending bool
		if err := m.db.QueryRowContext(ctx,
			`SELECT EXISTS (SELECT 1 FROM lake.signals_latest WHERE loc_ts IS NULL)`).Scan(&pending); err != nil {
			return fmt.Errorf("checking loc_ts backfill marker: %w", err)
		}
		if pending {
			m.rollupFullRebuild = true
		}
	}
	// events_latest completeness marker (crash-safe, mirrors the loc_ts pattern above).
	// A first-create migration over a PRE-EXISTING lake.events base must backfill every
	// already-decoded subject, or dormant vehicles (no new events) read an empty summary.
	// Deriving that from PRE-DDL existence (an in-memory flag) is NOT crash-safe: a pod
	// killed after events_latest is created but before RecomputeEventRollup finishes would,
	// on restart, see the table exists and silently skip the rebuild — stranding dormant
	// subjects forever (Q3b). Instead re-derive it from DB STATE each boot: "the event base
	// is non-empty but the rollup has NO rows" precisely means "rollup incomplete", and it
	// survives any crash mid-rebuild. A truly fresh catalog (events not yet flowing) has an
	// empty base, so this does not fire; once the base has data, one rebuild populates the
	// rollup and it never fires again. (The per-subject GetEventSummaries fallback keeps
	// reads correct during the window.)
	var eventsPending bool
	if err := m.db.QueryRowContext(ctx,
		`SELECT EXISTS (SELECT 1 FROM lake.events) AND NOT EXISTS (SELECT 1 FROM lake.events_latest)`).Scan(&eventsPending); err != nil {
		return fmt.Errorf("checking events_latest backfill marker: %w", err)
	}
	if eventsPending {
		m.eventRollupFullRebuild = true
	}
	// #4: migrate a pre-existing rollup that was created partitioned-but-unsorted to
	// SORTED BY (subject). Crash-safe + idempotent (gated on the sort being absent).
	return m.migrateLatestSort(ctx)
}

// ensureLayoutGuard stamps the catalog with this binary's subject_bucket count
// on first boot and refuses to start against a catalog stamped differently
// (scale review R3 #14). The bucketing (duck.NumLatestBuckets, FNV-1a mod 256)
// is baked into every at-rest subject_bucket value AND every read predicate;
// a writer compiled with a different count would land rows in buckets no
// query ever probes — silent data invisibility, not an error. Changing the
// bucket count therefore requires an explicit full-rewrite migration
// (re-stamp + rewrite subject_bucket on signals/events/_latest, coordinated
// with din + every query pod), never a config flip; this guard turns the
// silent corruption into a boot-time FATAL that names the mismatch.
func (m *DuckLakeMaterializer) ensureLayoutGuard(ctx context.Context) error {
	stmts := []string{
		`CREATE TABLE IF NOT EXISTS meta.dq_layout (key VARCHAR, value VARCHAR)`,
		fmt.Sprintf("INSERT INTO meta.dq_layout (key, value) "+
			"SELECT 'num_latest_buckets', '%d' WHERE NOT EXISTS "+
			"(SELECT 1 FROM meta.dq_layout WHERE key = 'num_latest_buckets')", duck.NumLatestBuckets),
	}
	// Same concurrent-bootstrap conflict retry as the schema statements above.
	// meta is the catalog's side database (din's consumer-progress home), not
	// a DuckLake catalog, so the stamp touches no DuckLake metadata and cannot
	// move the catalog's format version.
	for _, s := range stmts {
		if err := m.execRetryConflict(ctx, s); err != nil {
			return fmt.Errorf("ensuring layout stamp: %w", err)
		}
	}
	// Read EVERY stamp row for the key: two materializers bootstrapping a
	// fresh catalog concurrently can both pass the NOT EXISTS (DuckLake
	// appends rarely conflict) and commit two rows. Same-binary duplicates
	// are benign; a mixed-binary race is exactly the case the guard exists
	// for, so any row disagreeing with this binary refuses the boot.
	rows, err := m.db.QueryContext(ctx,
		"SELECT value FROM meta.dq_layout WHERE key = 'num_latest_buckets'")
	if err != nil {
		return fmt.Errorf("reading layout stamp: %w", err)
	}
	defer rows.Close() //nolint:errcheck
	want := fmt.Sprintf("%d", duck.NumLatestBuckets)
	found := false
	for rows.Next() {
		var stamped string
		if err := rows.Scan(&stamped); err != nil {
			return fmt.Errorf("scanning layout stamp: %w", err)
		}
		found = true
		if stamped != want {
			return fmt.Errorf("catalog is bucketed with num_latest_buckets=%s but this binary uses %s: "+
				"refusing to write (rows would land in buckets reads never probe); "+
				"re-bucketing requires a full-rewrite migration of subject_bucket across "+
				"lake.signals/events/_latest coordinated with din and all query pods", stamped, want)
		}
	}
	if err := rows.Err(); err != nil {
		return fmt.Errorf("reading layout stamp: %w", err)
	}
	if !found {
		return fmt.Errorf("layout stamp missing after seed: meta.dq_layout has no num_latest_buckets row")
	}
	return nil
}

// migrateLatestSort applies SORTED BY (subject) to a pre-#4 rollup table that was created
// partitioned-but-unsorted, so per-vehicle reads zone-map-prune within the subject_bucket
// instead of scanning it whole (scale review #4). Crash-safe and idempotent: the ALTER is
// issued ONLY when the sort spec is currently absent (re-derived from the catalog each
// boot), so a normal reboot mints zero schema changes — the same discipline as declaring
// layout only in a missing table's CREATE (setupStatements; re-ALTERing an active spec is the
// schema-version-churn hazard that gating avoids). A rollup created by this binary already
// carries the sort in its CREATE, but every catalog created before this release has
// signals_latest and events_latest without it, dev and prod included, so this fires once,
// on the first boot of this release, on every existing environment.
// Existing data files re-sort lazily as the rollup rewrites/merges them; new writes are
// sorted immediately. The ALTER is a layout change only: it runs over the same ATTACH as
// every other statement, pinned by DUCKLAKE_VERSION and without AUTOMATIC_MIGRATION, so it
// never changes the shared catalog's format version.
//
// OPERATIONAL NOTE (adversarial review): the ALTER bumps the DuckLake schema_version and
// renames the inline-data tables, so on the ONE upgrade boot it opens the same "din
// maintenance flush_inlined_data under a concurrent read → FATAL/instance invalidation"
// window the layout gating exists to avoid. The materializer self-heals (isDatabaseInvalidated
// / recoverPoisonedSession → restart), but QUERY pods have no in-process recovery and heal
// only via K8s liveness — so a brief read blip on signals_latest is possible during the
// upgrade boot. It is one-time (the gate skips forever after), metadata-only (no data
// rewrite), and best-effort (a failure stays unsorted, retried next boot). Deploy this
// materializer release in a low-traffic window with din's inline flush paused, and watch for
// the "migrated rollup to SORTED BY (subject)" log and query-pod restarts.
func (m *DuckLakeMaterializer) migrateLatestSort(ctx context.Context) error {
	// Best-effort: SORTED BY is a read-pruning optimization, not a correctness invariant, so
	// a transient catalog/metadata hiccup here must NOT block the single writer from booting
	// (that would halt all decode). Failures are logged and retried on the next boot; the
	// table just stays unsorted (the pre-#4 status quo) meanwhile. The first-create sort in
	// setupStatements is still enforced as part of schema creation.
	for _, table := range []string{"signals_latest", "events_latest"} {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		exists, err := m.tableExists(ctx, "lake", table)
		if err != nil {
			m.log.Warn().Err(err).Str("table", table).Msg("sort migration: table-exists check failed; skipping this boot (#4)")
			continue
		}
		if !exists {
			continue
		}
		sorted, err := m.latestIsSortedBySubject(ctx, table)
		if err != nil {
			m.log.Warn().Err(err).Str("table", table).Msg("sort migration: sort-spec check failed; skipping this boot (#4)")
			continue
		}
		if sorted {
			continue
		}
		aerr := m.execRetryConflict(ctx, fmt.Sprintf(`ALTER TABLE lake.%s SET SORTED BY (subject)`, table))
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if aerr != nil {
			m.log.Warn().Err(aerr).Str("table", table).Msg("sort migration: SET SORTED BY failed; staying unsorted, will retry next boot (#4)")
			continue
		}
		m.log.Info().Str("table", table).Msg("migrated rollup to SORTED BY (subject) (#4)")
	}
	return nil
}

// latestIsSortedBySubject reports whether table has an ACTIVE SORTED BY spec (a
// ducklake_sort_info row with end_snapshot IS NULL), mirroring din's isSorted probe.
func (m *DuckLakeMaterializer) latestIsSortedBySubject(ctx context.Context, table string) (bool, error) {
	var ok bool
	err := m.db.QueryRowContext(ctx, `
		SELECT count(*) > 0 FROM __ducklake_metadata_lake.ducklake_sort_info
		WHERE end_snapshot IS NULL
		  AND table_id = (SELECT table_id FROM ducklake_table_info('lake') WHERE table_name = ?)`, table).Scan(&ok)
	return ok, err
}

// tableExists reports whether schema.name is already in the attached catalog.
// Used to decide whether a decoded table needs its first-creation layout applied.
func (m *DuckLakeMaterializer) tableExists(ctx context.Context, schema, name string) (bool, error) {
	var n int
	if err := m.db.QueryRowContext(ctx,
		`SELECT count(*) FROM duckdb_tables() WHERE database_name = ? AND table_name = ?`,
		schema, name).Scan(&n); err != nil {
		return false, fmt.Errorf("checking table %s.%s exists: %w", schema, name, err)
	}
	return n > 0, nil
}

// columnExists reports whether lake.<table> already has the named column.
func (m *DuckLakeMaterializer) columnExists(ctx context.Context, table, column string) (bool, error) {
	var n int
	if err := m.db.QueryRowContext(ctx,
		`SELECT count(*) FROM duckdb_columns() WHERE database_name = 'lake' AND table_name = ? AND column_name = ?`,
		table, column).Scan(&n); err != nil {
		return false, fmt.Errorf("checking column lake.%s.%s exists: %w", table, column, err)
	}
	return n > 0, nil
}

// decodedPartitionSpec and decodedSortSpec are the layout of the decoded base
// tables (lake.signals, lake.events); see setupStatements.
const (
	decodedPartitionSpec = `(subject_bucket, year("timestamp"), month("timestamp"), day("timestamp"))`
	decodedSortSpec      = `(subject, "timestamp")`
)

// setupStatements builds the ordered ensureSchema DDL given which of the three
// decoded tables already exist (keyed "signals"/"events"/"signals_latest").
//
// The partition/sort layout is declared IN the CREATE (DDL the DuckDB 2.0 ducklake
// extension accepts; on a 1.0 catalog it records the same partition and sort rows
// the old ALTERs did), so a table and its layout commit as one statement. The old
// CREATE-then-ALTER pair auto-committed each statement on its own, so an ALTER
// that failed after the CREATE landed (catalog blip, pod killed) left a table
// without its layout; see the trade-off below.
//
// Layout is emitted ONLY for a table that does not yet exist, and no SET
// PARTITIONED BY / SET SORTED BY ALTER is ever re-issued. Those ALTERs are NOT
// idempotent: DuckLake bumps the catalog schema_version on every ALTER even when
// the spec is unchanged (still true on DuckDB 2.0), and it names the inline-data
// tables ducklake_inlined_data_<table_id>_<schema_version> — so each re-ALTER
// renames them out from under din's maintenance, whose inline_flush then drops the
// superseded ones; an in-flight inline read hits the missing table and the
// ducklake extension throws a FATAL that invalidates the session and crash-loops
// the materializer. Gating layout on first creation is what makes a reboot mint
// zero new snapshots. "timestamp" is quoted because it is a DuckDB keyword.
//
// The time partition is the year/month/day TRIPLE: DuckLake's year()/month()/
// day() are component extractions (day(x) alone is day-of-month 1-31, NOT a
// date — the original single-day() spec cycled 31 buckets mixing every month),
// evaluated in the session TimeZone (UTC, pinned per-conn). Known trade-off of
// daily grain: ducklake_merge_adjacent_files only consolidates within one
// partition, so a low-traffic (bucket, day) keeps its tiny files forever;
// accepted for layout legibility.
//
// Trade-off: an existing decoded table is never re-laid-out. This block can no
// longer create one without its layout, but a table the old CREATE-then-ALTER pair
// left without it stays that way: the existence gate skips it, and every later
// file lands unpartitioned and unsorted. Re-declaring layout on boot is the crash
// described above, so repairing such a table is a one-off manual ALTER, not
// something this function does. setupStatements is pure so the idempotency
// guarantee is unit-testable without a live DuckLake.
func setupStatements(exists map[string]bool, sigTmp, evTmp string) []string {
	var stmts []string
	if !exists["signals"] {
		stmts = append(stmts, fmt.Sprintf(
			"CREATE TABLE IF NOT EXISTS lake.signals PARTITIONED BY %s SORTED BY %s AS SELECT * FROM read_parquet(%s) LIMIT 0",
			decodedPartitionSpec, decodedSortSpec, sqlLit(sigTmp)))
	}
	if !exists["events"] {
		stmts = append(stmts, fmt.Sprintf(
			"CREATE TABLE IF NOT EXISTS lake.events PARTITIONED BY %s SORTED BY %s AS SELECT * FROM read_parquet(%s) LIMIT 0",
			decodedPartitionSpec, decodedSortSpec, sqlLit(evTmp)))
	}
	if !exists["signals_latest"] {
		// signals_latest is the per-(subject,name) latest+summary rollup (CHD-3):
		// it makes latest/summary/availableSignals O(distinct-names) instead of a
		// full-history GROUP BY per request. Maintained OFF the decode commit by
		// FlushRollup, which recomputes the touched subjects from the deduped
		// base table, so it is a materialized view of getAllLatestSignalsLake (no
		// source filter) — parity is by construction. Partitioned by subject_bucket
		// like the base. loc_ts (H9) is the (0,0)-filtered latest-location
		// timestamp (epoch when the name has no nonzero fix) — it is what lets
		// LOCATION latest queries (currentLocationCoordinates, the most common
		// telemetry read) serve from the rollup instead of a full-history
		// deduped GROUP BY. SORTED BY (subject) clusters each subject_bucket file
		// by subject so a per-vehicle latest/dataSummary/location read prunes to a
		// few row groups via parquet zone maps instead of scanning the whole bucket
		// (~fleet/256 rows) — scale review #4. A rollup created before the sort
		// existed is migrated once by migrateLatestSort, gated on the sort being
		// absent.
		stmts = append(stmts,
			`CREATE TABLE IF NOT EXISTS lake.signals_latest (
				subject VARCHAR, subject_bucket INTEGER, name VARCHAR,
				"timestamp" TIMESTAMP WITH TIME ZONE,
				value_number DOUBLE, value_string VARCHAR,
				loc_lat DOUBLE, loc_lon DOUBLE, loc_hdop DOUBLE, loc_heading DOUBLE,
				loc_ts TIMESTAMP WITH TIME ZONE,
				count BIGINT, first_seen TIMESTAMP WITH TIME ZONE, last_seen TIMESTAMP WITH TIME ZONE)
			PARTITIONED BY (subject_bucket) SORTED BY (subject)`,
		)
	} else if !exists["signals_latest.loc_ts"] {
		// Migrate catalogs whose rollup predates loc_ts (H9). Emitted only
		// when the column is actually missing, so a normal re-boot mints zero
		// snapshots; ensureSchema pairs it with a one-time full-rebuild
		// escalation that backfills existing rows (dormant vehicles would
		// otherwise serve epoch location timestamps forever).
		stmts = append(stmts,
			`ALTER TABLE lake.signals_latest ADD COLUMN IF NOT EXISTS loc_ts TIMESTAMP WITH TIME ZONE`)
	}
	if !exists["events_latest"] {
		// events_latest is the per-(subject,name) event summary rollup (finding #5a):
		// it makes GetEventSummaries/dataSummary O(distinct-names) instead of an
		// all-history GROUP BY over lake.events per request — the events analogue of
		// signals_latest. Maintained OFF the decode commit by FlushEventRollup, which
		// recomputes touched subjects from the (subject,timestamp,name,source)-deduped
		// base (LakeEventsDeduped's key), so it is a materialized view of
		// GetEventSummaries — parity by construction. Partitioned by subject_bucket
		// like the base and sorted by subject like signals_latest (#4; an older
		// unsorted table is migrated by migrateLatestSort). Same first-creation
		// layout gating as the other decoded tables (see the doc above): the layout
		// is declared only on create, so a reboot mints zero schema changes.
		stmts = append(stmts,
			`CREATE TABLE IF NOT EXISTS lake.events_latest (
				subject VARCHAR, subject_bucket INTEGER, name VARCHAR,
				count BIGINT,
				first_seen TIMESTAMP WITH TIME ZONE, last_seen TIMESTAMP WITH TIME ZONE)
			PARTITIONED BY (subject_bucket) SORTED BY (subject)`,
		)
	}
	// The remaining statements are genuinely idempotent (CREATE IF NOT EXISTS /
	// guarded INSERT) and mint no schema change, so they run on every boot.
	stmts = append(stmts,
		// raw_types_latest is the per-(subject,type) summary rollup of din's
		// lake.raw_events (dq#40): it serves availableCloudEventTypes in one small
		// file instead of a ~62-file all-partition scan (the summary is the one
		// query that can use neither of raw_events' partition keys). Rebuilt in
		// full on an interval by RecomputeRawTypesRollup — no dirty tracking,
		// because raw_events prunes on nothing, so one whole-table pass costs the
		// same as any per-subject recompute and also self-heals retention drift.
		// Deliberately UNPARTITIONED (~subjects × types rows), hence no ALTER and
		// no first-creation gating: this CREATE is genuinely idempotent.
		`CREATE TABLE IF NOT EXISTS lake.raw_types_latest (
			subject VARCHAR, type VARCHAR, count BIGINT,
			first_seen TIMESTAMP WITH TIME ZONE, last_seen TIMESTAMP WITH TIME ZONE)`,
		"CREATE TABLE IF NOT EXISTS lake.ingest_progress (partition VARCHAR, cursor VARCHAR)",
		// Seed the cursor row once so every advance is a compare-and-swap UPDATE
		// against a single row (CHD-9). Without a pre-seeded row the first writer
		// does a guard-less INSERT, and two concurrent first-writers both insert
		// and then both decode the same snapshot range. NOT EXISTS keeps
		// re-bootstrap (restart, second replica) idempotent; the conflict-retry
		// loop below serializes the rare concurrent first seed.
		fmt.Sprintf("INSERT INTO lake.ingest_progress (partition, cursor) "+
			"SELECT %s, '0' WHERE NOT EXISTS (SELECT 1 FROM lake.ingest_progress WHERE partition = %s)",
			sqlLit(snapshotCursorPartition), sqlLit(snapshotCursorPartition)),
		// din owns this table (the snapshot-expiry floor); create it defensively
		// so dq can report progress before din has booted against a fresh catalog.
		`CREATE TABLE IF NOT EXISTS meta.din_consumer_progress (consumer VARCHAR, snapshot_id BIGINT, updated_at TIMESTAMP WITH TIME ZONE)`,
		// dq's erasure progress, which din's eraser reads (erase.go).
		dqErasuresDDL,
	)
	return stmts
}

// errSnapshotMoved means a concurrent decoder advanced the cursor first; the
// caller retries from the new cursor next pass.
var errSnapshotMoved = errors.New("snapshot cursor advanced by another writer")

// resetCursor advances the cursor from->to without decoding, used only on
// expired-feed recovery (maybeRecoverExpired). The skipped span is un-decoded
// data that was already expired from the change feed.
func (m *DuckLakeMaterializer) resetCursor(ctx context.Context, from, to int64) error {
	// CAS against the seeded row (from=0 matches the seeded '0'). If another
	// writer already advanced past `from`, the UPDATE matches nothing and the
	// reset is a no-op — that writer owns the recovery.
	_, err := m.db.ExecContext(ctx,
		"UPDATE lake.ingest_progress SET cursor = ? WHERE partition = ? AND cursor = ?",
		fmt.Sprint(to), snapshotCursorPartition, fmt.Sprint(from))
	return err
}

// RunOnce processes every raw_events row committed since the cursor in one
// transaction and returns the number of raw events consumed. Zero means the
// decoder is caught up.
func (m *DuckLakeMaterializer) RunOnce(ctx context.Context, dec eventDecoder) (int, error) {
	// dq can boot before din has created lake.raw_events against a fresh catalog.
	// Without this guard, readDelta's ducklake_table_changes(…, 'raw_events', …)
	// errors every pass, the hourly failure backstop trips, and the pod crash-loops
	// until din appears (S8). Treat a missing source table as caught-up (0, nil) and
	// info-log it throttled, so dq simply waits instead of restarting.
	exists, err := m.tableExists(ctx, "lake", "raw_events")
	if err != nil {
		return 0, err
	}
	if !exists {
		m.logRawEventsMissing()
		return 0, nil
	}
	if _, err := m.loadErasures(ctx); err != nil {
		return 0, err
	}
	cur, err := m.cursor(ctx)
	if err != nil {
		return 0, err
	}
	head, oldestPending, err := m.snapshotState(ctx, cur)
	if err != nil {
		return 0, err
	}
	cursorSnapshotID.Set(float64(cur))
	headSnapshotID.Set(float64(head))
	if head <= cur {
		observeLakeLag(nil)           // caught up: no straggler to report
		observeCommitLag(time.Time{}) // …and nothing un-decoded, so no decode lag either
		m.reportProgressNow(ctx, cur) // flush any throttled tail (no-op if already reported)
		return 0, nil
	}
	// Decode position, on the same clock as LAKE_SNAPSHOT_RETENTION — read on every
	// pass (not only on commit) so a decoder falling behind while still committing is
	// visible before it approaches the retention horizon. Free: it rides along on the
	// head read above rather than costing a scan of its own.
	observeCommitLag(oldestPending)

	// Drain the (cur, head] backlog in memory-bounded snapshot-span chunks so a
	// large lag/restart/backfill can't materialize the whole delta at once and
	// OOM the single writer (which would then crash-loop on the same delta).
	// Every snapshot id is a valid CAS target, so chunking preserves
	// exactly-once; Run re-polls immediately while processed>0, so the backlog
	// still drains continuously. The loop only iterates past the first chunk to
	// skip empty sub-spans (windows of this decoder's own snapshots).
	for {
		processed, newCur, done, err := m.processChunk(ctx, cur, head, dec)
		if done {
			return processed, err
		}
		cur = newCur
	}
}

// rawEventsMissingLogInterval throttles the pre-din boot log (S8).
const rawEventsMissingLogInterval = 5 * time.Minute

// logRawEventsMissing info-logs that lake.raw_events isn't present yet, at most
// once per rawEventsMissingLogInterval, so a dq that came up before din doesn't
// spam a line every poll.
func (m *DuckLakeMaterializer) logRawEventsMissing() {
	if !m.lastRawMissingLog.IsZero() && time.Since(m.lastRawMissingLog) < rawEventsMissingLogInterval {
		return
	}
	m.lastRawMissingLog = time.Now()
	m.log.Info().Msg("lake.raw_events not present yet (din has not created it against this catalog); waiting, treating as caught up")
}

// processChunk drains one memory-bounded snapshot-span chunk of the (cur, head]
// backlog. done=true ends RunOnce: with processed>0 when a batch committed, or
// processed=0 when caught up, when a peer won the range (errSnapshotMoved), or on
// error. done=false returns newCur advanced past an empty sub-span (only this
// decoder's own snapshots) for the caller to skip and retry. Every snapshot id is a
// valid CAS target, so chunking preserves exactly-once.
func (m *DuckLakeMaterializer) processChunk(ctx context.Context, cur, head int64, dec eventDecoder) (processed int, newCur int64, done bool, err error) {
	to := head
	if m.maxSnapshotSpan > 0 && to-cur > m.maxSnapshotSpan {
		to = cur + m.maxSnapshotSpan
	}

	// Decode+write the (cur, to] insert delta in byte/row-bounded windows so a single
	// fat snapshot can't materialize whole and OOM the writer (#1c). Only the final
	// window advances the cursor, so a crash mid-span re-reads from cur and the
	// anti-join collapses already-written windows — exactly-once preserved.
	spanStart := time.Now()
	res, err := m.decodeAndWriteSpan(ctx, cur, to, dec)
	if err != nil {
		if errors.Is(err, errSnapshotMoved) {
			return 0, cur, true, nil // another decoder won this range; retry next pass
		}
		// A feed-read failure might mean din's maintenance expired the cursor range.
		// Decide on retention (the oldest retained snapshot), not on the error text —
		// so a real expiry with unmatched wording can't wedge us forever, and a
		// transient error that merely looks like expiry can't make us skip retained data.
		if n, handled, rerr := m.maybeRecoverExpired(ctx, cur, err); handled {
			return n, cur, true, rerr
		}
		return 0, cur, true, err
	}

	if res.rawRows > 0 {
		// One line per committed span so a slow drain is diagnosable from logs
		// alone: span width, rows in/out, and wall-clock (phase split is in
		// dq_materializer_phase_seconds).
		m.log.Info().Int64("from", cur).Int64("to", to).Int("raw_rows", res.rawRows).
			Int("signal_rows", res.signalRows).Int("event_rows", res.eventRows).
			Dur("took", time.Since(spanStart)).Msg("span committed")
		observeLakeLagAt(res.oldest) // decode lag = age of the oldest pending event
		// A span committed: feed the freshness/throughput alerts (CHD-12).
		batchesTotal.WithLabelValues(lakeMetricType).Inc()
		rowsTotal.WithLabelValues("signals").Add(float64(res.signalRows))
		rowsTotal.WithLabelValues("events").Add(float64(res.eventRows))
		errorsTotal.Add(float64(res.errRows))
		cursorSnapshotID.Set(float64(to))
		// Report progress to din's snapshot-expiry floor. Throttled: the span is
		// already durable, and din only needs the floor within its retention window
		// — a lagging report just holds expiry back slightly (conservative, never
		// unsafe), so it needn't be a catalog txn on every batch.
		m.maybeReportProgress(ctx, to)
		return res.rawRows, to, true, nil
	}

	// Empty span. If it reached head, the decoder is caught up: head advanced only
	// via this decoder's own writes. Don't burn a cursor-advance — the next pass
	// re-reads the empty range cheaply and moves once real data arrives.
	if to >= head {
		observeLakeLag(nil) // no pending raw events: no decode lag
		// …and no decode lag either. This zero is load-bearing: when caught up the
		// cursor deliberately sits BELOW head (head counts this decoder's own
		// signals/events/rollup snapshots and din's maintenance snapshots, which
		// never advance it), so RunOnce's every-pass commit-lag query sees those
		// own snapshots as "un-decoded" and would otherwise report their age —
		// growing all night on an idle node, which is the exact false positive
		// this metric exists to replace.
		observeCommitLag(time.Time{})
		m.reportProgressNow(ctx, cur) // flush the drained position once (no-op if unchanged)
		return 0, cur, true, nil
	}
	// Empty sub-span below head (only this decoder's own snapshots in the window):
	// advance the cursor past it so the next chunk reaches the data beyond, then
	// continue. CAS so a decoder that advanced first wins.
	if aerr := m.advanceCursor(ctx, cur, to); aerr != nil {
		if errors.Is(aerr, errSnapshotMoved) {
			return 0, cur, true, nil
		}
		return 0, cur, true, aerr
	}
	return 0, to, false, nil // advanced past the empty sub-span; caller continues
}

// advanceCursor moves the cursor from->to via compare-and-swap, used to skip an
// empty sub-span (no raw_events inserts) without decoding. RowsAffected==0 means
// another writer advanced first → errSnapshotMoved, and the caller retries.
func (m *DuckLakeMaterializer) advanceCursor(ctx context.Context, from, to int64) error {
	res, err := m.db.ExecContext(ctx,
		"UPDATE lake.ingest_progress SET cursor = ? WHERE partition = ? AND cursor = ?",
		fmt.Sprint(to), snapshotCursorPartition, fmt.Sprint(from))
	if err != nil {
		return fmt.Errorf("advance cursor over empty span: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return errSnapshotMoved
	}
	return nil
}

// maybeRecoverExpired classifies a readDelta error as an expired change feed
// using retention, not error text. It reads the oldest retained snapshot:
//   - oldest <= cur+1: the range is still retained, so the error was transient —
//     returns handled=false so the caller propagates it for retry (no data skip).
//   - oldest >  cur+1: din expired (cur, oldest); skip ONLY that unretained
//     prefix (to oldest-1) and resume decode from oldest — never jump to head,
//     which would drop everything still retained. Reports the recovered position
//     to din's expiry floor (a reset otherwise leaves it stale).
//
// returns (n, handled, err): handled means the caller should return (n, err).
func (m *DuckLakeMaterializer) maybeRecoverExpired(ctx context.Context, cur int64, cause error) (int, bool, error) {
	oldest, err := m.oldestSnapshot(ctx)
	if err != nil {
		// Can't determine retention; treat as transient so we never skip data on a
		// guess. The caller propagates the original error and retries.
		m.log.Warn().Err(err).Msg("could not read oldest snapshot to classify feed error")
		return 0, false, nil
	}
	if oldest <= cur+1 {
		return 0, false, nil // range still retained → genuine transient error
	}
	skipTo := oldest - 1 // resume decode from the oldest retained snapshot
	cursorResetsTotal.Inc()
	cursorResetGap.Set(float64(skipTo - cur))
	m.log.Error().Err(cause).Int64("from", cur).Int64("to", skipTo).Int64("oldest_retained", oldest).
		Int64("skipped_snapshots", skipTo-cur).
		Msg("DuckLake change feed expired below retention; skipping only the unretained prefix and resuming (increase LAKE_SNAPSHOT_RETENTION)")
	if err := m.resetCursor(ctx, cur, skipTo); err != nil {
		return 0, true, err
	}
	// The reset path skips the normal commit's progress report; do it here so
	// din's expiry floor reflects the post-gap position instead of staying stale.
	m.reportProgressNow(ctx, skipTo)
	// Return processed=1 (pseudo-processed) so RunOnce reports >0 and Run's drain
	// loop re-polls immediately (M5) instead of sleeping a full PollInterval before
	// draining the — possibly huge — still-retained backlog past the skipped gap.
	// This is NOT a committed batch: batchesTotal is incremented only on the commit
	// path (processChunk), never here, so throughput metrics stay honest.
	return 1, true, nil
}

// oldestSnapshot returns the smallest retained snapshot id (0 when the catalog
// has none).
func (m *DuckLakeMaterializer) oldestSnapshot(ctx context.Context) (int64, error) {
	var oldest sql.NullInt64
	if err := m.db.QueryRowContext(ctx, "SELECT min(snapshot_id) FROM lake.snapshots()").Scan(&oldest); err != nil {
		return 0, fmt.Errorf("reading oldest snapshot: %w", err)
	}
	if !oldest.Valid {
		return 0, nil
	}
	return oldest.Int64, nil
}

// consumerName is the identity dq reports under in meta.din_consumer_progress.
// din takes MIN(snapshot_id) over live consumers as the expiry floor; all dq
// replicas share one logical cursor, so they all report under this name.
const consumerName = "dq"

// progressReportInterval throttles the per-batch expiry-floor heartbeat. din
// reads the floor at coarse (≤1h) granularity, so reporting every few seconds is
// ample and avoids a second catalog transaction on every committed batch.
const progressReportInterval = 5 * time.Second

// progressKeepaliveInterval re-stamps the consumer floor's updated_at while dq is caught up
// and idle. din's ConsumerFloor only counts consumers seen within LAKE_CONSUMER_STALENESS
// (default 1h); without a keepalive the heartbeat is coupled to cursor MOVEMENT, so an idle
// dq sitting at head stops refreshing updated_at and din presumes it dead and drops the
// floor — defeating the floor's protection exactly when there's no new data. Must stay
// comfortably under that staleness window.
const progressKeepaliveInterval = 5 * time.Minute

// reportProgressNow publishes snapshotID immediately (and records it, resetting the throttle).
// When the id is unchanged (caught up / idle) it re-stamps updated_at on a keepalive cadence
// rather than no-op'ing, so din's floor stays fresh while dq idles at head. Used where the
// floor must be current: catch-up and expiry-reset.
func (m *DuckLakeMaterializer) reportProgressNow(ctx context.Context, snapshotID int64) {
	if snapshotID == m.lastReportedSnapshot {
		// Same snapshot: re-stamp updated_at on the keepalive cadence (pure liveness; the
		// cursor is unchanged) instead of no-op'ing, so din doesn't drop the floor while idle.
		if !m.lastProgressReport.IsZero() && time.Since(m.lastProgressReport) < progressKeepaliveInterval {
			return
		}
		m.lastProgressReport = time.Now()
		m.reportProgress(ctx, snapshotID)
		return
	}
	// Stamp the throttle before the attempt so a failed write retries at the
	// interval (not every batch); advance the reported cursor only on success so a
	// transient failure is retried for the same snapshot, not skipped.
	m.lastProgressReport = time.Now()
	if m.reportProgress(ctx, snapshotID) {
		m.lastReportedSnapshot = snapshotID
	}
}

// maybeReportProgress reports at most once per progressReportInterval on the hot
// path; the unreported tail is flushed by reportProgressNow when the decoder
// catches up, so din's floor is never left stale while idle.
func (m *DuckLakeMaterializer) maybeReportProgress(ctx context.Context, snapshotID int64) {
	if snapshotID == m.lastReportedSnapshot {
		return
	}
	if !m.lastProgressReport.IsZero() && time.Since(m.lastProgressReport) < progressReportInterval {
		return
	}
	m.lastProgressReport = time.Now()
	if m.reportProgress(ctx, snapshotID) {
		m.lastReportedSnapshot = snapshotID
	}
}

// reportProgress upserts dq's processed snapshot id into din's consumer-floor
// table so the maintainer never expires snapshots dq hasn't read.
// reportProgress writes the floor and reports whether it succeeded. Best-effort: the
// batch is already durable and the floor is conservative, so a failure only holds expiry
// back briefly — the caller leaves the reported cursor unadvanced so the next pass
// retries. Count + log it so a persistent failure is visible on the dq side immediately,
// not only via din's DinConsumerStale ~1h later (which misattributes the cause).
func (m *DuckLakeMaterializer) reportProgress(ctx context.Context, snapshotID int64) bool {
	if err := m.tryReportProgress(ctx, snapshotID); err != nil {
		progressReportErrorsTotal.Inc()
		m.log.Warn().Err(err).Msg("consumer progress report failed; will retry next pass")
		return false
	}
	return true
}

func (m *DuckLakeMaterializer) tryReportProgress(ctx context.Context, snapshotID int64) error {
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, "DELETE FROM meta.din_consumer_progress WHERE consumer = ?", consumerName); err != nil {
		return fmt.Errorf("delete: %w", err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO meta.din_consumer_progress VALUES (?, ?, now())", consumerName, snapshotID); err != nil {
		return fmt.Errorf("insert: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}

// eventDecoder is the materializer's decode surface (implemented by *Runner).
type eventDecoder interface {
	decodeEvents(ctx context.Context, events []cloudevent.RawEvent) *decodedBatch
}

func (m *DuckLakeMaterializer) cursor(ctx context.Context) (int64, error) {
	var raw sql.NullString
	err := m.db.QueryRowContext(ctx,
		"SELECT cursor FROM lake.ingest_progress WHERE partition = ?", snapshotCursorPartition).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		// The seeded cursor row is gone (catalog restore/truncate). Left missing, every
		// CAS advance matches 0 rows → errSnapshotMoved → RunOnce returns (0,nil) and dq
		// looks caught-up FOREVER while decode silently halts (M6). Self-heal: re-seed
		// the row (the bootstrap INSERT is idempotent — NOT EXISTS no-ops if a peer beat
		// us) and resume from 0. Re-decoding from 0 is safe — the insert anti-join and
		// the read-path QUALIFY dedup make it idempotent. Loud + counted so a recurring
		// disappearance is alertable, not silent.
		passErrorsTotal.Inc()
		m.log.Error().Str("partition", snapshotCursorPartition).
			Msg("ingest_progress cursor row missing; re-seeding and resuming decode from snapshot 0")
		if _, serr := m.db.ExecContext(ctx, fmt.Sprintf(
			"INSERT INTO lake.ingest_progress (partition, cursor) "+
				"SELECT %s, '0' WHERE NOT EXISTS (SELECT 1 FROM lake.ingest_progress WHERE partition = %s)",
			sqlLit(snapshotCursorPartition), sqlLit(snapshotCursorPartition))); serr != nil {
			return 0, fmt.Errorf("re-seeding missing ingest_progress cursor: %w", serr)
		}
		return 0, nil
	}
	if err != nil {
		return 0, fmt.Errorf("reading snapshot cursor: %w", err)
	}
	if !raw.Valid {
		return 0, nil
	}
	var n int64
	if _, err := fmt.Sscan(raw.String, &n); err != nil {
		return 0, fmt.Errorf("parsing snapshot cursor %q: %w", raw.String, err)
	}
	return n, nil
}

// snapshotState reads, from ONE materialization of lake.snapshots(), both the
// catalog head and the commit time of the oldest snapshot the decoder has not
// consumed (zero when caught up — the FILTER matches nothing and min() is NULL).
//
// The two travel together deliberately. DUCKLAKE_SNAPSHOTS does not accept a
// pushed-down predicate — EXPLAIN puts the FILTER in a separate operator above the
// function — so a standalone "oldest pending" query costs a whole second scan of
// every snapshot in the catalog, on a poll loop that already scans them once for
// head. As a FILTER aggregate it is one more pass over rows already in memory, so
// decode position costs nothing beyond what reading head already cost. (It is in
// fact one round trip cheaper than reading head alone used to be.)
//
// The trade-off of merging: this query is on the decode path, so a mistake in the
// FILTER clause fails a pass rather than silently skipping a metric. That is what
// TestDuckLake_CommitLagTracksDecodePosition exists to catch — and it is moot in
// practice, since a broken snapshots() read takes head with it and decode cannot
// proceed regardless.
//
// Commit time is decode POSITION: unlike the snapshot-id backlog it is denominated
// in seconds and directly comparable to LAKE_SNAPSHOT_RETENTION, and unlike
// dq_materializer_lag_seconds it says nothing about how late the producers are.
func (m *DuckLakeMaterializer) snapshotState(ctx context.Context, cur int64) (int64, time.Time, error) {
	var head sql.NullInt64
	var oldestPending sql.NullTime
	if err := m.db.QueryRowContext(ctx,
		"SELECT max(snapshot_id), min(snapshot_time) FILTER (WHERE snapshot_id > ?) FROM lake.snapshots()",
		cur).Scan(&head, &oldestPending); err != nil {
		return 0, time.Time{}, fmt.Errorf("reading snapshot state: %w", err)
	}
	if !head.Valid {
		return 0, time.Time{}, nil
	}
	if !oldestPending.Valid {
		return head.Int64, time.Time{}, nil
	}
	return head.Int64, oldestPending.Time, nil
}

// readDelta reconstructs the raw events inserted in (from, to].
// rawRowKey is the unique, totally-ordered key used to paginate the (cur, to] insert
// change feed: (subject, time, id). id (the cloud_event_id) is globally unique, so the
// triple is a strict total order — a `> after` cursor + ORDER BY partitions the feed
// into windows with no row skipped or repeated.
type rawRowKey struct {
	subject string
	ts      time.Time
	id      string
}

// spanCounts accumulates what a span (or window) processed, for metrics and the
// caught-up/empty-span decision. rawRows counts raw_events rows READ (before any poison
// drop) so the cursor and lag stay correct even when a payload is dropped.
type spanCounts struct {
	rawRows    int
	signalRows int
	eventRows  int
	errRows    int
	oldest     time.Time // oldest raw event Time seen (for decode-lag)
}

// readDeltaWindow reads up to `limit` raw_events INSERT rows from the (from, to] change
// feed, ordered by the unique row key and strictly after `after` when hasAfter, then
// resolves their blob payloads. It returns the resolved rows (poison rows dropped), the
// key of the LAST row read (captured from the raw scan, before any drop, so pagination
// never skips a row whose payload was dropped), and got = the number of rows actually
// read (0 ⇒ the feed is exhausted past `after`).
func (m *DuckLakeMaterializer) readDeltaWindow(ctx context.Context, from, to int64, after rawRowKey, hasAfter bool, limit int) (events []cloudevent.RawEvent, last rawRowKey, got int, err error) {
	where := ""
	var args []any
	if hasAfter {
		where = ` AND (subject, "time", id) > (?, ?, ?)`
		args = []any{after.subject, after.ts.UTC(), after.id}
	}
	q := fmt.Sprintf(
		`SELECT %s FROM ducklake_table_changes('lake', 'main', 'raw_events', %d, %d) `+
			`WHERE change_type = 'insert'%s ORDER BY subject, "time", id LIMIT %d`,
		duck.RawEventColumns, from+1, to, where, limit)
	rows, qerr := m.db.QueryContext(ctx, q, args...)
	if qerr != nil {
		// Don't classify here — processChunk decides expired-vs-transient on retention.
		return nil, rawRowKey{}, 0, fmt.Errorf("reading raw_events delta window: %w", qerr)
	}
	defer rows.Close() //nolint:errcheck

	var out []cloudevent.RawEvent
	var blobKeys []string
	for rows.Next() {
		ev, blobKey, serr := scanRawEvent(rows)
		if serr != nil {
			return nil, rawRowKey{}, 0, serr
		}
		out = append(out, ev)
		blobKeys = append(blobKeys, blobKey)
		last = rawRowKey{subject: ev.Subject, ts: ev.Time, id: ev.ID}
		got++
	}
	if rerr := rows.Err(); rerr != nil {
		return nil, rawRowKey{}, 0, rerr
	}
	// Erased rows are dropped after last/got are recorded (the cursor and
	// empty-span logic count them) and before their blobs are fetched.
	out, blobKeys = m.erasures.filterRaw(out, blobKeys)
	resolved, berr := m.resolveBlobs(ctx, out, blobKeys)
	if berr != nil {
		return nil, rawRowKey{}, 0, berr
	}
	return resolved, last, got, nil
}

// rawResidentBytes estimates the resident payload bytes of a batch of raw events (the
// working set the window byte-budget bounds — blob fan-out is the OOM risk in #1c).
func rawResidentBytes(events []cloudevent.RawEvent) int64 {
	var n int64
	for i := range events {
		n += int64(len(events[i].Data)) + int64(len(events[i].DataBase64))
	}
	return n
}

// appendDecoded folds src into dst (rows and counts).
func appendDecoded(dst, src *decodedBatch) {
	dst.signals = append(dst.signals, src.signals...)
	dst.events = append(dst.events, src.events...)
	dst.clampedSignals = append(dst.clampedSignals, src.clampedSignals...)
	dst.clampedEvents = append(dst.clampedEvents, src.clampedEvents...)
	dst.signalCount += src.signalCount
	dst.eventCount += src.eventCount
	dst.errorCount += src.errorCount
}

// earlier returns the earlier of two times, ignoring the zero value.
func earlier(a, b time.Time) time.Time {
	switch {
	case a.IsZero():
		return b
	case b.IsZero():
		return a
	case b.Before(a):
		return b
	default:
		return a
	}
}

// nextWindow accumulates one byte/row-bounded window of the (from, to] delta, advancing
// *after past the rows it consumed. It reads the feed in windowReadChunk-sized pages and
// decodes each page, stopping once the window's resident bytes reach windowByteBudget or
// its row count reaches maxRowsPerWindow (or the feed is exhausted). c.rawRows == 0 means
// no rows remain past *after.
func (m *DuckLakeMaterializer) nextWindow(ctx context.Context, from, to int64, after *rawRowKey, hasAfter *bool, dec eventDecoder) (*decodedBatch, spanCounts, error) {
	win := &decodedBatch{}
	var c spanCounts
	var winBytes int64
	for {
		readLimit := windowReadChunk
		if m.maxRowsPerWindow > 0 {
			rem := m.maxRowsPerWindow - c.rawRows
			if rem <= 0 {
				break // row cap reached: window is full
			}
			if rem < readLimit {
				readLimit = rem
			}
		}
		readStart := time.Now()
		resolved, last, got, err := m.readDeltaWindow(ctx, from, to, *after, *hasAfter, readLimit)
		phaseSeconds.WithLabelValues("read_delta").Observe(time.Since(readStart).Seconds())
		if err != nil {
			return nil, c, err
		}
		if got == 0 {
			break // feed exhausted past `after`
		}
		*after = last
		*hasAfter = true
		c.rawRows += got
		winBytes += rawResidentBytes(resolved)
		// One clock read for the window, not one per row: time.Now() is ~half the
		// cost of the whole observation (measured ~50ns/row with it, ~30 without),
		// and every row in a window is being aged against the same instant anyway.
		windowNow := time.Now()
		for i := range resolved {
			c.oldest = earlier(c.oldest, resolved[i].Time)
			observeEventAgeAt(windowNow, resolved[i].Time) // the distribution behind c.oldest's min
		}
		decodeStart := time.Now()
		d := dec.decodeEvents(ctx, resolved)
		phaseSeconds.WithLabelValues("decode").Observe(time.Since(decodeStart).Seconds())
		m.erasures.filterDecoded(d)
		appendDecoded(win, d)
		c.signalRows += d.signalCount
		c.eventRows += d.eventCount
		c.errRows += d.errorCount
		if got < readLimit {
			break // fewer rows than asked ⇒ feed exhausted (tail window)
		}
		if m.windowByteBudget > 0 && winBytes >= m.windowByteBudget {
			break // byte budget reached: window is full
		}
	}
	dedupClampedBatch(win) // across the window's pages, before publish and day split
	return win, c, nil
}

// defaultMaxDaysPerWindow bounds the distinct UTC days one write transaction
// touches (scale review R3 #13). DuckLake writes ≥1 data file per touched
// (subject_bucket, day) partition per TRANSACTION, so a reconnect-storm window
// full of multi-week offline backlogs would spray up to 256×D sub-threshold
// files in one commit — far past the bounded-merge budget. Splitting the
// window into day-disjoint parts (each riding the existing idempotent
// intermediate-window path, #1c) caps the fan-out per txn at 256×N while
// leaving steady-state traffic — which spans 1-2 days — completely alone.
const defaultMaxDaysPerWindow = 8

// splitBatchByDaySpan splits dec into day-disjoint parts, each touching at
// most maxDays distinct UTC days (in chronological day order, so each part is
// partition-dense). Returns dec itself when it already fits (or maxDays<=0) —
// the common case allocates nothing. The span counters ride ONLY the final
// part: decodeAndWriteSpan accumulates counts from nextWindow, and the parts
// of one window must not be double-counted.
func splitBatchByDaySpan(dec *decodedBatch, maxDays int) []*decodedBatch {
	if maxDays <= 0 {
		return []*decodedBatch{dec}
	}
	dayOf := func(ts time.Time) int64 {
		const day = 24 * 60 * 60
		// Unix seconds / 86400 is a UTC day index (day() partitions are UTC —
		// both services pin TimeZone='UTC').
		return ts.Unix() / day
	}
	days := map[int64]struct{}{}
	for i := range dec.signals {
		days[dayOf(dec.signals[i].Timestamp)] = struct{}{}
	}
	for i := range dec.events {
		days[dayOf(dec.events[i].Timestamp)] = struct{}{}
	}
	for i := range dec.clampedSignals {
		days[dayOf(dec.clampedSignals[i].Timestamp)] = struct{}{}
	}
	for i := range dec.clampedEvents {
		days[dayOf(dec.clampedEvents[i].Timestamp)] = struct{}{}
	}
	if len(days) <= maxDays {
		return []*decodedBatch{dec}
	}

	// Assign each distinct day to a chunk of maxDays consecutive-by-rank days.
	sorted := make([]int64, 0, len(days))
	for d := range days {
		sorted = append(sorted, d)
	}
	sort.Slice(sorted, func(i, j int) bool { return sorted[i] < sorted[j] })
	chunkOf := make(map[int64]int, len(sorted))
	for i, d := range sorted {
		chunkOf[d] = i / maxDays
	}
	nChunks := (len(sorted) + maxDays - 1) / maxDays

	parts := make([]*decodedBatch, nChunks)
	for i := range parts {
		parts[i] = &decodedBatch{}
	}
	for i := range dec.signals {
		p := parts[chunkOf[dayOf(dec.signals[i].Timestamp)]]
		p.signals = append(p.signals, dec.signals[i])
	}
	for i := range dec.events {
		p := parts[chunkOf[dayOf(dec.events[i].Timestamp)]]
		p.events = append(p.events, dec.events[i])
	}
	for i := range dec.clampedSignals {
		p := parts[chunkOf[dayOf(dec.clampedSignals[i].Timestamp)]]
		p.clampedSignals = append(p.clampedSignals, dec.clampedSignals[i])
	}
	for i := range dec.clampedEvents {
		p := parts[chunkOf[dayOf(dec.clampedEvents[i].Timestamp)]]
		p.clampedEvents = append(p.clampedEvents, dec.clampedEvents[i])
	}
	// Counters ride the final part only (see doc above).
	last := parts[len(parts)-1]
	last.signalCount, last.eventCount, last.errorCount = dec.signalCount, dec.eventCount, dec.errorCount
	return parts
}

// writeSplitWindow writes dec as an intermediate window, split by day span so
// one backdated flush can't fan out a whole month of partitions in one txn.
func (m *DuckLakeMaterializer) writeSplitWindow(ctx context.Context, dec *decodedBatch) error {
	parts := splitBatchByDaySpan(dec, m.maxDaysPerWindow)
	for i, part := range parts[:len(parts)-1] {
		if err := m.writeWindow(ctx, part); err != nil {
			return err
		}
		// The caller (decodeAndWriteSpan) fires the crash seam after the LAST
		// part (its own windowIdx accounting); fire it for the extra split
		// parts here so a crash between parts is reproducible in tests.
		if m.windowCommitHook != nil {
			if err := m.windowCommitHook(-1 - i); err != nil {
				return err
			}
		}
	}
	return m.writeWindow(ctx, parts[len(parts)-1])
}

// decodeAndWriteSpan decodes and writes the (from, to] insert delta in byte/row-bounded
// windows (finding #1c). Every window but the last is written idempotently WITHOUT
// advancing the cursor; the final window's commit advances the cursor from→to coupled to
// its insert, exactly as the pre-#1c monolithic commit did. So the invariant holds:
// cursor advanced ⟺ every window durable. A crash mid-span leaves the cursor at `from`;
// restart re-reads the whole span and the cloud_event_id anti-join collapses the windows
// that already landed. Returns 0 rawRows (and does NOT touch the cursor) for an empty
// span, leaving the caller to run the empty-span/caught-up handling.
func (m *DuckLakeMaterializer) decodeAndWriteSpan(ctx context.Context, from, to int64, dec eventDecoder) (spanCounts, error) {
	var total spanCounts
	var after rawRowKey
	hasAfter := false
	var pending *decodedBatch
	havePending := false
	windowIdx := 0
	for {
		win, c, err := m.nextWindow(ctx, from, to, &after, &hasAfter, dec)
		if err != nil {
			return total, err
		}
		if c.rawRows == 0 {
			break // no more rows: `pending`, if any, is the final window
		}
		total.rawRows += c.rawRows
		total.signalRows += c.signalRows
		total.eventRows += c.eventRows
		total.errRows += c.errRows
		total.oldest = earlier(total.oldest, c.oldest)
		if havePending {
			// The previous window is now known NOT to be the last, so write it as an
			// intermediate window (idempotent, no cursor advance), day-span-split so a
			// backdated flush can't fan out a month of partitions in one txn (R3 #13).
			writeStart := time.Now()
			if err := m.writeSplitWindow(ctx, pending); err != nil {
				return total, err
			}
			phaseSeconds.WithLabelValues("write_window").Observe(time.Since(writeStart).Seconds())
			if m.windowCommitHook != nil {
				if err := m.windowCommitHook(windowIdx); err != nil {
					return total, err
				}
			}
			windowIdx++
		}
		pending = win
		havePending = true
	}
	if !havePending {
		return total, nil // empty span
	}
	// The final window advances the cursor, coupled to its insert. Day-span
	// splitting applies here too (R3 #13): all parts but the last ride the
	// idempotent intermediate path; only the LAST part's txn advances the
	// cursor, preserving "cursor advanced ⟺ every window durable" — a crash
	// between parts replays from the un-advanced cursor and the anti-join
	// collapses the parts that already landed.
	parts := splitBatchByDaySpan(pending, m.maxDaysPerWindow)
	for _, part := range parts[:len(parts)-1] {
		writeStart := time.Now()
		if err := m.writeWindow(ctx, part); err != nil {
			return total, err
		}
		phaseSeconds.WithLabelValues("write_window").Observe(time.Since(writeStart).Seconds())
		if m.windowCommitHook != nil {
			if err := m.windowCommitHook(windowIdx); err != nil {
				return total, err
			}
		}
		windowIdx++
	}
	commitStart := time.Now()
	if err := m.commit(ctx, parts[len(parts)-1], from, to); err != nil {
		return total, err
	}
	phaseSeconds.WithLabelValues("commit").Observe(time.Since(commitStart).Seconds())
	return total, nil
}

// scanAndResolveRaw runs a raw_events SELECT (projected with duck.RawEventColumns so
// scanRawEvent's positional scan matches), reconstructs each RawEvent + its blob key
// with no network in the scan loop, then resolves externalized payloads concurrently
// (serial S3 GETs would block the writer on N round-trips). Shared by the change-feed
// delta read (readDelta) and the base-table backfill read (readRawByTime, finding #1a).
func (m *DuckLakeMaterializer) scanAndResolveRaw(ctx context.Context, query, errCtx string) ([]cloudevent.RawEvent, error) {
	rows, err := m.db.QueryContext(ctx, query)
	if err != nil {
		return nil, fmt.Errorf("%s: %w", errCtx, err)
	}
	defer rows.Close() //nolint:errcheck

	var out []cloudevent.RawEvent
	var blobKeys []string
	for rows.Next() {
		ev, blobKey, err := scanRawEvent(rows)
		if err != nil {
			return nil, err
		}
		out = append(out, ev)
		blobKeys = append(blobKeys, blobKey)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	out, blobKeys = m.erasures.filterRaw(out, blobKeys)
	return m.resolveBlobs(ctx, out, blobKeys)
}

// readRawByTime reads raw_events in [from, to) DIRECTLY from the base table — NOT the
// snapshot change feed, whose history may have expired past LAKE_SNAPSHOT_RETENTION.
// The rows themselves survive (din's row retention is separate), so a backfill can
// re-read a range the decode loop skipped on cursor expiry (finding #1a). Half-open
// [from, to) mirrors the query layer's [from, to) event window.
func (m *DuckLakeMaterializer) readRawByTime(ctx context.Context, from, to time.Time) ([]cloudevent.RawEvent, error) {
	q := fmt.Sprintf(`SELECT %s FROM lake.raw_events WHERE "time" >= %s AND "time" < %s`,
		duck.RawEventColumns, sqlTimestampLit(from), sqlTimestampLit(to))
	return m.scanAndResolveRaw(ctx, q, "reading raw_events by time")
}

// BackfillTimeRange re-decodes raw_events in [from, to) into lake.signals/events,
// idempotently, WITHOUT touching the ingest_progress cursor — the out-of-band repair
// for a range the main decode loop permanently skipped on cursor expiry (finding #1a,
// the counterpart to cursorResetsTotal, which only records that a skip happened). It
// reuses the exact decode + idempotent-insert path, so re-running is a no-op: the
// cloud_event_id anti-join (backfillWrite) collapses rows already at rest, and the
// read-path QUALIFY dedup is the final guard on every query. Marks the touched
// subjects dirty so the next FlushRollup / FlushEventRollup refreshes their rollups.
// Returns the number of raw events decoded. Safe to run while the single-writer
// materializer is offline OR alongside it (both go through the same idempotent insert).
func (m *DuckLakeMaterializer) BackfillTimeRange(ctx context.Context, dec eventDecoder, from, to time.Time) (int, error) {
	if !from.Before(to) {
		return 0, fmt.Errorf("backfill range is empty or inverted: from %s must be before to %s", from, to)
	}
	if _, err := m.loadErasures(ctx); err != nil {
		return 0, err
	}
	events, err := m.readRawByTime(ctx, from, to)
	if err != nil {
		return 0, err
	}
	if len(events) == 0 {
		return 0, nil
	}
	decoded := dec.decodeEvents(ctx, events)
	m.erasures.filterDecoded(decoded)
	dedupClampedBatch(decoded)
	if err := m.backfillWrite(ctx, decoded); err != nil {
		return 0, err
	}
	return len(events), nil
}

// backfillWrite inserts a decoded batch into lake.signals/events in one transaction,
// idempotently, and WITHOUT the cursor CAS (backfill is out-of-band, so it must never
// move the main decode cursor). It mirrors commit's insert blocks but, unlike the
// steady-state path, uses the UNCLAMPED [min,max] timestamp window for the dedup
// anti-join probe (minMaxTime, not the now-30d clampProbeFloor): a backfill re-decodes
// arbitrarily old data and MUST find the existing rows at their true timestamps to stay
// idempotent — a probe floored to 30d would miss old duplicates and double-insert on a
// re-run. The wider probe is the correct trade-off for a rare repair op. The dedup
// anti-join is always kept (never skipDedup) for the same reason.
func (m *DuckLakeMaterializer) backfillWrite(ctx context.Context, dec *decodedBatch) error {
	// Backfilled (arbitrarily-old) rows publish too: the fold discards anything
	// older than the cache, and a backfill of a permanently-skipped range (#1a)
	// may well carry a dormant subject's genuinely-latest reading.
	settled := m.publishLatest(ctx, dec, true) // backfillWrite always dedups
	defer settled()
	var cleanup []string
	defer func() {
		for _, f := range cleanup {
			_ = os.Remove(f)
		}
	}()

	conn, err := m.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquiring conn: %w", err)
	}
	defer conn.Close() //nolint:errcheck
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	if len(dec.signals) > 0 {
		tmp, err := writeTempParquet(m.tempDir, writeSignalParquet, dec.signals)
		if err != nil {
			return err
		}
		cleanup = append(cleanup, tmp)
		tsMin, tsMax := minMaxTime(dec.signals, func(r SignalRow) time.Time { return r.Timestamp })
		if _, err := tx.ExecContext(ctx, antiJoinInsert("lake.signals", tmp, tsMin, tsMax, false)); err != nil {
			return fmt.Errorf("insert signals: %w", err)
		}
	}
	if len(dec.events) > 0 {
		tmp, err := writeTempParquet(m.tempDir, writeEventParquet, dec.events)
		if err != nil {
			return err
		}
		cleanup = append(cleanup, tmp)
		tsMin, tsMax := minMaxTime(dec.events, func(r EventRow) time.Time { return r.Timestamp })
		if _, err := tx.ExecContext(ctx, antiJoinInsert("lake.events", tmp, tsMin, tsMax, false)); err != nil {
			return fmt.Errorf("insert events: %w", err)
		}
	}
	// CLAMPED rows go through the clamped anti-join, which also probes each
	// row's raw timestamp — a backfill over PRE-CLAMP history re-decodes rows
	// whose at-rest copies sit under raw garbage timestamps that the
	// exact-timestamp probe cannot see (see antiJoinInsertClamped).
	if len(dec.clampedSignals) > 0 {
		tmp, err := writeTempParquet(m.tempDir, writeClampedSignalParquet, dec.clampedSignals)
		if err != nil {
			return err
		}
		cleanup = append(cleanup, tmp)
		stmt := antiJoinInsertClamped("lake.signals", tmp, clampedSignalProbeTimes(dec.clampedSignals), false)
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("insert clamped signals: %w", err)
		}
	}
	if len(dec.clampedEvents) > 0 {
		tmp, err := writeTempParquet(m.tempDir, writeClampedEventParquet, dec.clampedEvents)
		if err != nil {
			return err
		}
		cleanup = append(cleanup, tmp)
		stmt := antiJoinInsertClamped("lake.events", tmp, clampedEventProbeTimes(dec.clampedEvents), false)
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("insert clamped events: %w", err)
		}
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit backfill: %w", err)
	}
	// Refresh the rollups for the backfilled subjects on the next flush.
	for i := range dec.signals {
		m.dirtySubjects[dec.signals[i].Subject] = struct{}{}
	}
	for i := range dec.clampedSignals {
		m.dirtySubjects[dec.clampedSignals[i].Subject] = struct{}{}
	}
	for i := range dec.events {
		m.dirtyEventSubjects[dec.events[i].Subject] = struct{}{}
	}
	for i := range dec.clampedEvents {
		m.dirtyEventSubjects[dec.clampedEvents[i].Subject] = struct{}{}
	}
	return nil
}

// blobFetchConcurrency bounds the parallel blob downloads in resolveBlobs.
const blobFetchConcurrency = 16

// resolveBlobs fetches the externalized payloads for the rows that need them,
// concurrently and bounded, then drops any row whose blob is a PERMANENT failure:
// a 404 (blobMissingTotal), or a deterministic poison pill — oversize, undecryptable,
// or sealed with no key (blobPoisonTotal). Only those are skipped; a TRANSIENT
// fetch error (timeout/throttle/5xx) still aborts the pass so the SAME delta is
// retried, and a missing object store surfaces loudly (not a NotFound). Rows with
// inline payloads or no blob reference are untouched. A data_index_key that is set
// but not under BlobKeyPrefix is a prefix misconfig: counted, logged, decoded empty.
func (m *DuckLakeMaterializer) resolveBlobs(ctx context.Context, events []cloudevent.RawEvent, blobKeys []string) ([]cloudevent.RawEvent, error) {
	var fetch []int
	for i := range events {
		if len(events[i].Data) != 0 || events[i].DataBase64 != "" {
			continue // inline payload present
		}
		switch {
		case blobKeys[i] == "":
			// genuinely no payload
		case strings.HasPrefix(blobKeys[i], eventrepo.BlobKeyPrefix):
			fetch = append(fetch, i)
		default:
			// data_index_key set but not under BlobKeyPrefix: a din BLOB_PREFIX
			// misconfig (S6) that would silently empty every externalized payload.
			// Count + log; still decode as empty (don't hard-fail the whole pass).
			duck.ObserveBlobPrefixAnomaly()
			m.log.Warn().Str("id", events[i].ID).Str("data_index_key", blobKeys[i]).
				Msgf("data_index_key not under BlobKeyPrefix %q; decoding empty payload (check din BLOB_PREFIX)", eventrepo.BlobKeyPrefix)
		}
	}
	if len(fetch) == 0 {
		return events, nil
	}
	defer func(start time.Time) {
		phaseSeconds.WithLabelValues("resolve_blobs").Observe(time.Since(start).Seconds())
	}(time.Now())

	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(blobFetchConcurrency)
	missing := make([]bool, len(events))
	for _, idx := range fetch {
		g.Go(func() error {
			err := m.resolveBlob(gctx, &events[idx], blobKeys[idx])
			if err == nil {
				return nil
			}
			// Permanent conditions are contained (skip the row) so one poison payload
			// can't abort and re-abort the identical delta forever, halting decode
			// fleet-wide. Everything else is transient → abort the pass for retry.
			switch {
			case eventrepo.IsObjectNotFound(err):
				blobMissingTotal.Inc()
				m.log.Error().Err(err).Str("id", events[idx].ID).Str("blob", blobKeys[idx]).
					Msg("raw_events blob payload permanently missing; skipping row")
			case eventrepo.IsObjectTooLarge(err):
				blobPoisonTotal.WithLabelValues("oversize").Inc()
				m.log.Error().Err(err).Str("id", events[idx].ID).Str("blob", blobKeys[idx]).
					Msg("raw_events blob payload exceeds max object size; skipping poison row")
			case errors.Is(err, errSealedNoKey):
				blobPoisonTotal.WithLabelValues("sealed_no_key").Inc()
				m.log.Error().Err(err).Str("id", events[idx].ID).Str("blob", blobKeys[idx]).
					Msg("raw_events blob payload is sealed but BLOB_ENCRYPTION_KEY is not configured; skipping poison row (set BLOB_ENCRYPTION_KEY)")
			case blobcrypt.IsDecryptError(err):
				blobPoisonTotal.WithLabelValues("decrypt").Inc()
				m.log.Error().Err(err).Str("id", events[idx].ID).Str("blob", blobKeys[idx]).
					Msg("raw_events blob payload failed to decrypt (wrong BLOB_ENCRYPTION_KEY or corruption); skipping poison row")
			default:
				return err // transient: abort the pass and retry the same delta
			}
			missing[idx] = true
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}

	// Compact out the permanently-missing rows, preserving order (in place: the
	// write index never overtakes the read index).
	kept := events[:0]
	for i := range events {
		if !missing[i] {
			kept = append(kept, events[i])
		}
	}
	return kept, nil
}

// resolveBlob populates ev.Data from S3 when ev carries no inline payload but a
// data_index_key under BlobKeyPrefix. din externalizes payloads larger than the
// inline threshold to a blob and leaves only the key on the raw_events row, so
// without this every such payload decodes to nothing (CHD-8). Mirrors the fetch
// path's LakeEventService.resolvePayload: din stores the raw decoded bytes at
// the key and the decode path reads ev.Data.
func (m *DuckLakeMaterializer) resolveBlob(ctx context.Context, ev *cloudevent.RawEvent, dataIndexKey string) error {
	if len(ev.Data) > 0 || ev.DataBase64 != "" {
		return nil // inline payload present
	}
	if !strings.HasPrefix(dataIndexKey, eventrepo.BlobKeyPrefix) {
		return nil // no blob reference: genuinely empty payload
	}
	if m.blobs == nil {
		return fmt.Errorf("raw_events row %s references blob payload %s but no object store is configured", ev.ID, dataIndexKey)
	}
	data, err := eventrepo.DownloadObject(ctx, m.blobs, m.blobBucket, dataIndexKey)
	if err != nil {
		return fmt.Errorf("fetching blob payload %s: %w", dataIndexKey, err)
	}
	if m.blobCipher != nil {
		if data, err = m.blobCipher.Open(dataIndexKey, data); err != nil {
			return fmt.Errorf("decrypting blob payload %s: %w", dataIndexKey, err)
		}
	} else if blobcrypt.IsSealed(data) {
		// Sealed ciphertext with no cipher configured (S7): without this the raw
		// ciphertext flows into decode as the payload and yields undecodable rows
		// counted as generic decode errors — the root cause (a missing
		// BLOB_ENCRYPTION_KEY) invisible. Classify as deterministic poison instead.
		return fmt.Errorf("raw_events row %s blob payload %s is sealed but BLOB_ENCRYPTION_KEY is not configured: %w", ev.ID, dataIndexKey, errSealedNoKey)
	}
	ev.Data = data
	return nil
}

// errSealedNoKey marks a downloaded blob that carries the blobcrypt seal but has
// no BLOB_ENCRYPTION_KEY to open it — a deterministic misconfiguration classified
// as poison (S7), never a transient fetch failure.
var errSealedNoKey = errors.New("sealed blob payload but no BLOB_ENCRYPTION_KEY configured")

// restoreNonColumnFieldsSafe wraps cloudevent.RestoreNonColumnFields, which rebuilds
// Tags (and other non-column fields) from the extras map via unchecked type
// assertions — a malformed element (e.g. {"tags":[42]}) panics. din currently writes
// extras only from a typed Tags []string (validated at ingest), so a non-string tag
// never reaches storage; this is defense-in-depth at the din→dq trust boundary, not a
// live path. It matters because the scan runs OUTSIDE the decode recover: an unguarded
// panic here would propagate to RunOnce and crash-loop the single-writer materializer
// on that row forever (the cursor never advances). Contain it — keep the row with its
// scanned columns, skip the non-column reconstruction, count it via errorsTotal.
// TWIN: internal/service/duck.restoreNonColumnFieldsSafe (the fetch read path) has the
// same body but its own counter (dq_fetch_malformed_row_total) — mirror any change here.
func restoreNonColumnFieldsSafe(hdr *cloudevent.CloudEventHeader) {
	defer func() {
		if recover() != nil {
			errorsTotal.Inc()
		}
	}()
	cloudevent.RestoreNonColumnFields(hdr)
}

// scanRawEvent rebuilds a RawEvent from a raw_events row, restoring the
// non-column header fields from extras exactly like the parquet decoder.
func scanRawEvent(rows *sql.Rows) (cloudevent.RawEvent, string, error) {
	var ev cloudevent.RawEvent
	var ts time.Time
	var extras, data, dataIndexKey, voidsID sql.NullString
	var dataBase64 []byte
	if err := rows.Scan(&ev.Subject, &ts, &ev.Type, &ev.ID, &ev.Source, &ev.Producer,
		&ev.DataContentType, &ev.DataVersion, &extras, &data, &dataBase64, &dataIndexKey, &voidsID); err != nil {
		return ev, "", fmt.Errorf("scanning raw_events row: %w", err)
	}
	ev.SpecVersion = cloudevent.SpecVersion
	ev.Time = ts.UTC()
	if extras.Valid && extras.String != "" && extras.String != "{}" {
		ev.Extras = map[string]any{}
		if err := json.Unmarshal([]byte(extras.String), &ev.Extras); err != nil {
			// Malformed extras is a poison pill at the din→dq trust boundary: a hard
			// error here aborts the entire delta scan and crash-loops the single
			// writer on the same row forever (cursor never advances). Salvage exactly
			// like restoreNonColumnFieldsSafe's panic path — the core columns and Data
			// are already scanned and still decode; only the non-column header restore
			// is lost. Count it, drop the partial extras, and keep the event.
			errorsTotal.Inc()
			ev.Extras = nil
		} else {
			restoreNonColumnFieldsSafe(&ev.CloudEventHeader)
		}
	}
	if len(dataBase64) > 0 {
		ev.DataBase64 = string(dataBase64)
	} else if data.Valid {
		ev.Data = json.RawMessage(data.String)
	}
	// voids_id is selected (column parity with raw_events) but not applied:
	// the decode path routes only status->signals and events->events;
	// tombstones are skipped, and voiding is a read-side concern handled on
	// the raw query path. Discard it here. data_index_key is returned so the
	// caller can resolve an externalized blob payload before decode.
	_ = voidsID
	return ev, dataIndexKey.String, nil
}

// commit writes the decoded rows and advances the snapshot cursor in one
// transaction: the inserts and the cursor move atomically.
func (m *DuckLakeMaterializer) commit(ctx context.Context, dec *decodedBatch, from, to int64) error {
	settled := m.publishLatest(ctx, dec, !m.backfillMode)
	defer settled()
	var cleanup []string
	defer func() {
		for _, f := range cleanup {
			_ = os.Remove(f)
		}
	}()

	conn, err := m.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquiring conn: %w", err)
	}
	defer conn.Close() //nolint:errcheck
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	files, err := m.insertDecodedSteady(ctx, tx, dec)
	cleanup = append(cleanup, files...)
	if err != nil {
		return err
	}

	// NOTE: the lake.signals_latest rollup is no longer maintained here. It is a
	// materialized view; recomputing it inside the decode commit made the writer
	// O(history-per-bucket) per batch and OOM-killed on a backlog. The rollup is
	// now maintained OFF this path by FlushRollup (bucket-partitioned recompute);
	// commit only records which buckets changed (after the commit succeeds, below).

	// Advance the cursor as a compare-and-swap against the seeded row (from=0
	// matches the seeded '0'). RowsAffected==0 means another writer advanced it
	// first — back off and retry from the new cursor next pass. The seeded row
	// means there is never a guard-less INSERT branch for two writers to race.
	res, err := tx.ExecContext(ctx,
		"UPDATE lake.ingest_progress SET cursor = ? WHERE partition = ? AND cursor = ?",
		fmt.Sprint(to), snapshotCursorPartition, fmt.Sprint(from))
	if err != nil {
		return fmt.Errorf("advance cursor: %w", err)
	}
	if n, _ := res.RowsAffected(); n == 0 {
		return errSnapshotMoved
	}

	if err := tx.Commit(); err != nil {
		if isCommitConflict(err) {
			return errSnapshotMoved
		}
		// Ambiguous commit (M2): a non-conflict commit error can be a LOST ACK — the
		// transaction may have durably landed even though the client saw an error. The
		// cursor advance rides in this SAME txn, so if the durable cursor now equals our
		// target `to`, the commit landed: the base rows AND the cursor moved atomically.
		// Retrying would skip this span (the cursor already advanced) and leave these
		// subjects' rollup stale forever for dormant vehicles — so treat a landed commit
		// exactly as success (fall through to mark dirtySubjects). Only a genuinely
		// failed commit propagates the error.
		if landed, cerr := m.commitLanded(ctx, to); cerr != nil || !landed {
			return fmt.Errorf("commit: %w", err)
		}
		m.log.Warn().Err(err).Int64("to", to).
			Msg("commit returned an error but the cursor advanced to the target; treating as committed (lost ack)")
	}
	// The base rows are durable. Mark the subjects this batch wrote so the decoupled
	// FlushRollup/FlushEventRollup recompute only their rollup rows (B2/#5a). Done after
	// commit so a rolled-back batch never dirties the rollup.
	m.markDirtyFromBatch(dec)
	return nil
}

// insertDecodedSteady stages dec's signals+events as temp parquet and issues the
// idempotent (cloud_event_id anti-join) INSERTs into lake.signals/events within tx,
// clamping the dedup probe to dedupProbeFloor (the steady-state live-decode window —
// redeliveries are recent). Returns the temp-file paths the caller must remove after
// the transaction completes. Shared by commit (the cursor-advancing final window) and
// writeWindow (a non-cursor-advancing intermediate window); backfillWrite keeps its own
// unclamped probe for arbitrarily-old data.
func (m *DuckLakeMaterializer) insertDecodedSteady(ctx context.Context, tx *sql.Tx, dec *decodedBatch) ([]string, error) {
	var cleanup []string
	if len(dec.signals) > 0 {
		tmp, err := writeTempParquet(m.tempDir, writeSignalParquet, dec.signals)
		if err != nil {
			return cleanup, err
		}
		cleanup = append(cleanup, tmp)
		tsMin, tsMax := timeRange(dec.signals, func(r SignalRow) time.Time { return r.Timestamp })
		// lake.signals_latest is NOT touched here (dq#55 step 5): the per-pass
		// incremental fold (#5b) was removed once the daily watermarked refresh
		// (daily_rollup.go) became the rollup's only writer — its three
		// lake.signals scans were the dominant, day-length-dependent term in
		// span cost, and its DELETE raced din's compaction into duplicate rows.
		// The span transaction is now base-insert + late-subject marking only.
		if _, err := tx.ExecContext(ctx, antiJoinInsert("lake.signals", tmp, tsMin, tsMax, m.backfillMode)); err != nil {
			return cleanup, fmt.Errorf("insert signals: %w", err)
		}
		// Record late arrivals for the daily rollup refresh (dq#55): a row
		// stamped before the daily watermark is invisible to every future
		// constant-predicate fold, so its subject must be marked for the
		// refresh's bounded recompute. In THIS transaction, so the mark is
		// crash-atomic with the rows it marks. Normally zero rows and skipped
		// entirely; a no-op until the daily watermark is loaded.
		if m.dailyActive() {
			if stmt, args := m.lateDailyInsert(dec.signals); stmt != "" {
				if _, err := tx.ExecContext(ctx, stmt, args...); err != nil {
					return cleanup, fmt.Errorf("record daily-rollup late subjects: %w", err)
				}
			}
		}
	}
	if len(dec.events) > 0 {
		tmp, err := writeTempParquet(m.tempDir, writeEventParquet, dec.events)
		if err != nil {
			return cleanup, err
		}
		cleanup = append(cleanup, tmp)
		tsMin, tsMax := timeRange(dec.events, func(r EventRow) time.Time { return r.Timestamp })
		if _, err := tx.ExecContext(ctx, antiJoinInsert("lake.events", tmp, tsMin, tsMax, m.backfillMode)); err != nil {
			return cleanup, fmt.Errorf("insert events: %w", err)
		}
	}
	// CLAMPED rows (see decodedBatch.clampedSignals): the same base insert, but
	// through the clamped anti-join, which also probes each row's raw
	// timestamp, so a pre-clamp at-rest copy of the same reading suppresses the
	// duplicate. lake.signals_latest is not touched here, exactly as for the
	// unclamped rows above (dq#55: the daily refresh is its only writer, and it
	// recomputes from the base, so a suppressed insert can never be counted).
	// Late-subject marking applies to clamped rows too: the clamp anchor is the
	// stored envelope time, which a backlog or backfill can place before the
	// daily watermark.
	if len(dec.clampedSignals) > 0 {
		tmp, err := writeTempParquet(m.tempDir, writeClampedSignalParquet, dec.clampedSignals)
		if err != nil {
			return cleanup, err
		}
		cleanup = append(cleanup, tmp)
		stmt := antiJoinInsertClamped("lake.signals", tmp, clampedSignalProbeTimes(dec.clampedSignals), m.backfillMode)
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return cleanup, fmt.Errorf("insert clamped signals: %w", err)
		}
		if m.dailyActive() {
			if stmt, args := m.lateDailyInsert(dec.clampedSignals); stmt != "" {
				if _, err := tx.ExecContext(ctx, stmt, args...); err != nil {
					return cleanup, fmt.Errorf("record daily-rollup late subjects (clamped): %w", err)
				}
			}
		}
	}
	if len(dec.clampedEvents) > 0 {
		tmp, err := writeTempParquet(m.tempDir, writeClampedEventParquet, dec.clampedEvents)
		if err != nil {
			return cleanup, err
		}
		cleanup = append(cleanup, tmp)
		stmt := antiJoinInsertClamped("lake.events", tmp, clampedEventProbeTimes(dec.clampedEvents), m.backfillMode)
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return cleanup, fmt.Errorf("insert clamped events: %w", err)
		}
	}
	return cleanup, nil
}

// markDirtyFromBatch records the subjects dec wrote so the decoupled rollups refresh
// only their rows, escalating to a full rebuild if a dirty set overflows its cap (a
// fleet-wide catch-up would otherwise grow the maps unbounded — see the field docs).
// signals_latest is maintained by the daily refresh (dq#55), so signals are dirtied
// ONLY under backfillMode — the bulk catch-up's touched set, which
// PersistDailyLateSubjects hands to the late table (and FlushRollup recomputes
// directly in the tests-only mode off); events_latest still uses the decoupled
// recompute, so events are always dirtied.
// Single-writer: mutated only on the decode-loop goroutine.
func (m *DuckLakeMaterializer) markDirtyFromBatch(dec *decodedBatch) {
	if m.backfillMode {
		for i := range dec.signals {
			m.dirtySubjects[dec.signals[i].Subject] = struct{}{}
		}
		for i := range dec.clampedSignals {
			m.dirtySubjects[dec.clampedSignals[i].Subject] = struct{}{}
		}
		if len(m.dirtySubjects) > m.maxDirtySubjects {
			m.dirtySubjects = map[string]struct{}{}
			m.rollupFullRebuild = true
		}
	}
	for i := range dec.events {
		m.dirtyEventSubjects[dec.events[i].Subject] = struct{}{}
	}
	for i := range dec.clampedEvents {
		m.dirtyEventSubjects[dec.clampedEvents[i].Subject] = struct{}{}
	}
	if len(m.dirtyEventSubjects) > m.maxDirtySubjects {
		m.dirtyEventSubjects = map[string]struct{}{}
		m.eventRollupFullRebuild = true
	}
	// Post-commit only (this function's contract): the late-subject rows this
	// batch INSERTed (insertDecodedSteady) are durable, so they may now be
	// dedup-skipped by future batches (daily_rollup.go).
	if m.dailyActive() {
		m.markLateDailySeen(dec.signals)
		m.markLateDailySeen(dec.clampedSignals)
	}
}

// writeWindow writes an INTERMEDIATE pagination window (finding #1c): the decoded rows
// go into lake.signals/events in their own transaction that does NOT advance the ingest
// cursor. It is idempotent (the cloud_event_id anti-join) and cursor-independent, so —
// unlike the final commit — ANY commit error, lost ack included, is safe to treat as a
// failure: the pass aborts, and restart re-reads from the un-advanced cursor while the
// anti-join collapses whatever landed. A window with no decoded rows (e.g. all payloads
// were poison-dropped) is a no-op.
func (m *DuckLakeMaterializer) writeWindow(ctx context.Context, dec *decodedBatch) error {
	if len(dec.signals) == 0 && len(dec.events) == 0 &&
		len(dec.clampedSignals) == 0 && len(dec.clampedEvents) == 0 {
		return nil
	}
	settled := m.publishLatest(ctx, dec, !m.backfillMode)
	defer settled()
	var cleanup []string
	defer func() {
		for _, f := range cleanup {
			_ = os.Remove(f)
		}
	}()
	conn, err := m.db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("acquiring conn: %w", err)
	}
	defer conn.Close() //nolint:errcheck
	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("begin window: %w", err)
	}
	defer func() { _ = tx.Rollback() }()

	files, err := m.insertDecodedSteady(ctx, tx, dec)
	cleanup = append(cleanup, files...)
	if err != nil {
		return err
	}
	if err := tx.Commit(); err != nil {
		if isCommitConflict(err) {
			return errSnapshotMoved
		}
		return fmt.Errorf("commit window: %w", err)
	}
	m.markDirtyFromBatch(dec)
	return nil
}

// commitLanded reports whether the durable snapshot cursor has reached `to`. It
// disambiguates a lost-ack commit error (M2): the insert+cursor-advance are one
// transaction, so a cursor at `to` proves that transaction actually committed even
// though the client saw a commit error.
func (m *DuckLakeMaterializer) commitLanded(ctx context.Context, to int64) (bool, error) {
	cur, err := m.cursor(ctx)
	if err != nil {
		return false, err
	}
	return cur == to, nil
}

// defaultMaxDirtySubjects caps the per-subject dirty set (~25MB of map at the
// cap); beyond it FlushRollup escalates to a full rebuild.
const defaultMaxDirtySubjects = 250_000

// WithMaxDirtySubjects overrides the dirty-set overflow cap (tests use a tiny
// value to exercise the full-rebuild escalation). Non-positive restores the
// default. Returns m for chaining.
func (m *DuckLakeMaterializer) WithMaxDirtySubjects(n int) *DuckLakeMaterializer {
	if n <= 0 {
		n = defaultMaxDirtySubjects
	}
	m.maxDirtySubjects = n
	return m
}

// recoverPoisonedSession detects a DuckLake session invalidated mid-query and
// discards the pool's idle connections so the next pass runs on fresh
// sessions. The trigger: din's catalog-wide maintenance (flush_inlined_data /
// merge) can rewrite the ducklake_inlined_data_* tables out from under an
// in-flight dq read; the ducklake extension throws a FATAL that leaves the
// connection's catalog transaction permanently aborted, and the pool happily
// re-serves that connection — every subsequent pass fails with "Current
// transaction is aborted (please ROLLBACK)" until the 30m conn lifetime or
// the 1h restart backstop. Proven end-to-end with both binaries sharing a
// live catalog; in prod the collision recurs every maintenance interval.
// SetMaxIdleConns(0) closes all idle conns (the poisoned one was just
// returned by the failed pass); restoring the limit lets fresh sessions
// re-open lazily. Returns true when the error matched.
// isDatabaseInvalidated reports the unrecoverable in-process failure mode:
// a ducklake-extension crash (observed: "Attempted to access index 0 within
// vector of size 0" when din maintenance flushes inlined data under a
// concurrent read) invalidates the ENTIRE embedded DuckDB instance — every
// future query on every connection fails with "database has been
// invalidated". No pool recycling can heal it; only a process restart can.
// Proven by the two-binary e2e; classified so the runner restarts in seconds
// instead of grinding the 1h failure window while decode is down.
func isDatabaseInvalidated(err error) bool {
	return err != nil && strings.Contains(err.Error(), "database has been invalidated")
}

func (m *DuckLakeMaterializer) recoverPoisonedSession(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	if !strings.Contains(msg, "transaction is aborted") &&
		!strings.Contains(msg, "Current transaction is aborted") {
		return false
	}
	max := m.db.Stats().MaxOpenConnections
	m.db.SetMaxIdleConns(0)
	if max > 0 {
		m.db.SetMaxIdleConns(max)
	}
	return true
}

// minMaxTime returns the min and max ts(row) over rows (both zero when empty), with
// NO probe-floor clamp. The backfill path uses this directly so its dedup anti-join
// probes the data's TRUE timestamp window and stays idempotent on arbitrarily old data
// (finding #1a) — the steady-state timeRange clamp would miss old duplicates.
func minMaxTime[T any](rows []T, ts func(T) time.Time) (minT, maxT time.Time) {
	for i := range rows {
		t := ts(rows[i])
		if i == 0 || t.Before(minT) {
			minT = t
		}
		if i == 0 || t.After(maxT) {
			maxT = t
		}
	}
	return minT, maxT
}

// timeRange is minMaxTime with the steady-state dedup probe floor (clampProbeFloor):
// a single epoch/ancient row must not drag the anti-join probe to a full-history scan
// on every batch (M5). Used by the hot commit path; backfill uses minMaxTime instead.
func timeRange[T any](rows []T, ts func(T) time.Time) (minT, maxT time.Time) {
	return clampProbeFloor(minMaxTime(rows, ts))
}

// dedupProbeFloor bounds how far back the insert anti-join's probe window may
// reach (M5). Decode prunes only FUTURE clock skew (+5m); a single device
// emitting a 1970/epoch timestamp dragged tsMin to 1970 and made the probe
// scan every day-partition in the table — for every batch containing that
// device, forever. The cost of the floor: a redelivered/crash-replayed row
// whose EVENT timestamp is >30d old (an offline vehicle uploading months of
// buffered history, replayed) can slip the write-side probe and store twice —
// rare, storage-only, and collapsed by the read-path QUALIFY dedup, the
// designed final guard on every query and on the rollup recompute.
const dedupProbeFloor = 30 * 24 * time.Hour

// clampProbeFloor floors minT at now-dedupProbeFloor (and keeps maxT >= minT
// so an all-ancient batch yields an empty probe window, not an inverted one).
func clampProbeFloor(minT, maxT time.Time) (time.Time, time.Time) {
	if minT.IsZero() {
		return minT, maxT
	}
	floor := time.Now().UTC().Add(-dedupProbeFloor)
	if minT.Before(floor) {
		minT = floor
	}
	if maxT.Before(minT) {
		maxT = minT
	}
	return minT, maxT
}

func isCommitConflict(err error) bool {
	// DuckLake reports "Transaction conflict - ..." / "Failed to commit
	// DuckLake transaction". Match those specifically so an unrelated error
	// that merely contains "conflict" isn't swallowed as a retryable race.
	s := err.Error()
	return strings.Contains(s, "Transaction conflict") ||
		strings.Contains(s, "Failed to commit DuckLake transaction")
}

// writeTempParquet writes rows via enc into a temp file under dir (empty = OS
// default) that DuckDB can read, and returns its path; the caller removes it.
func writeTempParquet[T any](dir string, enc func([]T) ([]byte, error), rows []T) (string, error) {
	body, err := enc(rows)
	if err != nil {
		return "", fmt.Errorf("encoding parquet: %w", err)
	}
	f, err := os.CreateTemp(dir, "ducklake-*.parquet")
	if err != nil {
		return "", fmt.Errorf("temp parquet: %w", err)
	}
	if _, err := f.Write(body); err != nil {
		_ = f.Close()
		_ = os.Remove(f.Name())
		return "", fmt.Errorf("writing temp parquet: %w", err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(f.Name())
		return "", fmt.Errorf("closing temp parquet: %w", err)
	}
	return f.Name(), nil
}

// sqlLit single-quotes a string literal for inlined DuckDB SQL (paths only).
func sqlLit(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
}

// PruneDecoded deletes decoded rows older than retention from lake.signals and
// lake.events, returning the number removed. DuckLake snapshot expiry bounds
// history AGE (LAKE_SNAPSHOT_RETENTION) but not data SIZE, so without a
// row-level TTL the decoded tables grow unbounded (CHD-38). retention <= 0
// disables it — the default, since deleting customer history is a product
// decision. The rollup (lake.signals_latest) is left intact: it is current
// state, not history. din's catalog maintenance reclaims the deleted files.
func (m *DuckLakeMaterializer) PruneDecoded(ctx context.Context, retention time.Duration) (int64, error) {
	if retention <= 0 {
		return 0, nil
	}
	cutoff := time.Now().Add(-retention).UTC().UnixMicro()
	var total int64
	for _, table := range []string{"lake.signals", "lake.events"} {
		res, err := m.db.ExecContext(ctx,
			fmt.Sprintf("DELETE FROM %s WHERE timestamp < make_timestamp(%d)", table, cutoff))
		if err != nil {
			return total, fmt.Errorf("pruning %s: %w", table, err)
		}
		n, _ := res.RowsAffected()
		total += n
	}
	// Drop rollup rows whose base signals were ALL pruned away. signals_latest is only
	// recomputed for subjects in a live batch (FlushRollup), so a (subject,name) that
	// stopped reporting long enough ago to be fully pruned is never cleaned up — and the
	// no-source latest/summary/availableSignals reads off the rollup (lake_rollup.go) would
	// keep serving a phantom "latest" + count for data that no longer exists in lake.signals.
	// The candidate set is bounded to sl.last_seen < cutoff (H5): a rollup row whose
	// latest base signal is at/after the cutoff cannot have lost every base row to a
	// timestamp-based prune, so the anti-join probes only long-dormant rows instead of
	// hash-anti-joining the entire base table every pruneInterval. The base table is
	// PARTITIONED BY subject_bucket, so each candidate's NOT EXISTS lookup is
	// partition-pruned. (A surviving signal's count/first_seen can still reference pruned
	// history until its next batch refreshes the rollup — a smaller, self-healing residual.)
	if _, err := m.db.ExecContext(ctx,
		fmt.Sprintf(`DELETE FROM lake.signals_latest sl WHERE sl.last_seen < make_timestamp(%d) AND NOT EXISTS (
			SELECT 1 FROM lake.signals s
			WHERE s.subject_bucket = sl.subject_bucket AND s.subject = sl.subject AND s.name = sl.name)`, cutoff)); err != nil {
		return total, fmt.Errorf("pruning orphaned rollup rows: %w", err)
	}
	// Same orphan cleanup for the events rollup (finding #5a): drop events_latest rows
	// whose base events were all pruned away, bounded to last_seen < cutoff so the
	// anti-join probes only long-dormant rows and each NOT EXISTS is partition-pruned.
	if _, err := m.db.ExecContext(ctx,
		fmt.Sprintf(`DELETE FROM lake.events_latest el WHERE el.last_seen < make_timestamp(%d) AND NOT EXISTS (
			SELECT 1 FROM lake.events e
			WHERE e.subject_bucket = el.subject_bucket AND e.subject = el.subject AND e.name = el.name)`, cutoff)); err != nil {
		return total, fmt.Errorf("pruning orphaned event rollup rows: %w", err)
	}
	return total, nil
}

// rollupSelectSQL builds the per-(subject,name) latest+summary SELECT over the
// deduped base table, restricted by whereClause (the full "WHERE …" string, or ""
// for the whole table). It mirrors getAllLatestSignalsLake's aggregation exactly
// (max/arg_max + (0,0)-loc FILTER + count/min/max), folding sources — the
// no-source-filter case the rollup serves. The QUALIFY dedup matches the read
// path (CHD-2). refreshRollup passes a subject-IN + bucket clause for the per-batch
// recompute; RecomputeRollup passes "" for a full rebuild.
// signalsLatestColumns names lake.signals_latest's columns in CREATE order so the
// rollup INSERTs below bind by name, not position. Without it, INSERT INTO … SELECT
// maps by position and rollupSelectSQL's "AS …" aliases are decorative — a reordered
// or appended SELECT column would silently shift every value one column over (data
// corruption, not an error). Named columns make that drift fail loud instead.
const signalsLatestColumns = ` (subject, subject_bucket, name, "timestamp", value_number, ` +
	`value_string, loc_lat, loc_lon, loc_hdop, loc_heading, loc_ts, count, first_seen, last_seen) `

// rollupSelectSQL is the FULL-history recompute of a set of rollup rows — the single
// definition of what a lake.signals_latest row IS. Every writer derives from it: the
// daily refresh (dq#55) seeds with it bounded to timestamp < W, folds with it over
// [W_old, W_new), and recomputes late subjects with it bounded to < W; the
// disaster-recovery / boot rebuild (RecomputeRollup / LAKE_REBUILD_ROLLUP_ON_BOOT)
// and the tests-only mode-off FlushRollup run it unbounded. (The per-pass
// incremental fold that once maintained the rollup at commit time (#5b) was removed
// in dq#55 step 5 — the daily refresh is the only steady-state writer.)
func rollupSelectSQL(whereClause string) string {
	const locNonzero = "(loc_lat != 0 OR loc_lon != 0)"
	return fmt.Sprintf(`SELECT subject, any_value(subject_bucket) AS subject_bucket, name,
		max(timestamp) AS timestamp,
		arg_max(value_number, timestamp) AS value_number,
		arg_max(value_string, timestamp) AS value_string,
		coalesce(arg_max(loc_lat, timestamp) FILTER (WHERE %[1]s), 0) AS loc_lat,
		coalesce(arg_max(loc_lon, timestamp) FILTER (WHERE %[1]s), 0) AS loc_lon,
		coalesce(arg_max(loc_hdop, timestamp) FILTER (WHERE %[1]s), 0) AS loc_hdop,
		coalesce(arg_max(loc_heading, timestamp) FILTER (WHERE %[1]s), 0) AS loc_heading,
		coalesce(max(timestamp) FILTER (WHERE %[1]s), make_timestamp(0)) AS loc_ts,
		CAST(count(*) AS BIGINT) AS count,
		min(timestamp) AS first_seen, max(timestamp) AS last_seen
	FROM (SELECT * FROM lake.signals %[2]s
	      QUALIFY ROW_NUMBER() OVER (PARTITION BY subject, name, timestamp ORDER BY cloud_event_id) = 1)
	GROUP BY subject, name`, locNonzero, whereClause)
}

// rollupSubjectChunk bounds one rollup-recompute transaction: the IN-list
// length, the DELETE width, and the recompute's aggregate window are all
// limited to this many subjects, so a huge flush (catch-up after an outage)
// commits progress in bounded pieces instead of one giant txn.
const rollupSubjectChunk = 500

// FlushRollup recomputes lake.signals_latest for every subject whose base rows
// changed since the last flush. Since dq#55 step 5 the signals path below the
// mode gate runs only under the tests-only mode off (steady state dirties
// signal subjects solely in backfillMode, and mode on diverts those to the
// late set); it is kept because mode-off tests and the backfill flush still
// exercise it. A no-op when nothing is dirty. Subject-scoped, not bucket-scoped (B2): a
// bucket recompute is O(the bucket's entire retained history) and bucket
// dirtiness saturates at trivial fleet activity, which made every flush a
// full-table recompute on the decode goroutine. Recomputing only the dirty
// subjects keeps the same self-healing exactness (each row is rebuilt from the
// deduped base) at O(active subjects' histories). Chunked per bucket so each
// transaction is partition-pruned and bounded; a failure leaves already-
// flushed chunks refreshed and the rest dirty for the next pass.
// Single-writer: called only on the decode-loop goroutine.
func (m *DuckLakeMaterializer) FlushRollup(ctx context.Context) error {
	// Under the daily rollup (dq#55 step 4) lake.signals_latest is maintained
	// EXCLUSIVELY by the watermarked refresh: an unbounded per-subject
	// recompute here would fold rows with timestamp >= the watermark into the
	// table and break the disjoint count split the summaries union relies on.
	// Backfill-dirtied subjects are handed to the late set instead
	// (PersistDailyLateSubjects, which RunBackfill calls BEFORE this) and
	// healed bounded at the next refresh; an overflow already dropped the
	// watermark there, forcing a reseed. Nothing is lost by clearing here.
	if m.dailyMode == DailyRollupOn {
		m.dirtySubjects = map[string]struct{}{}
		m.rollupFullRebuild = false
		return nil
	}
	if m.rollupFullRebuild {
		// The dirty set overflowed maxDirtySubjects (fleet-wide catch-up):
		// rebuild everything, bucket-chunked and memory-bounded. Clear the
		// flag only on success so a failed rebuild retries next flush.
		m.log.Info().Int("max_dirty_subjects", m.maxDirtySubjects).
			Msg("signal dirty set overflowed; rebuilding signals_latest from the full base (O(history))")
		start := time.Now()
		defer func() { rollupRefreshSeconds.Set(time.Since(start).Seconds()) }()
		if err := m.RecomputeRollup(ctx); err != nil {
			return err
		}
		m.rollupFullRebuild = false
		m.dirtySubjects = map[string]struct{}{} // rebuilt set covers anything accrued since the overflow
		return nil
	}
	if len(m.dirtySubjects) == 0 {
		return nil
	}
	byBucket := map[int][]string{}
	for s := range m.dirtySubjects {
		b := duck.HashBucket(s)
		byBucket[b] = append(byBucket[b], s)
	}
	buckets := make([]int, 0, len(byBucket))
	for b := range byBucket {
		buckets = append(buckets, b)
	}
	sort.Ints(buckets)

	start := time.Now()
	defer func() { rollupRefreshSeconds.Set(time.Since(start).Seconds()) }()
	for _, b := range buckets {
		subjects := byBucket[b]
		sort.Strings(subjects) // deterministic chunking/ordering
		for len(subjects) > 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			chunk := subjects
			if len(chunk) > rollupSubjectChunk {
				chunk = chunk[:rollupSubjectChunk]
			}
			subjects = subjects[len(chunk):]
			if err := m.recomputeSubjects(ctx, b, chunk); err != nil {
				return fmt.Errorf("rollup recompute bucket %d (%d subjects): %w", b, len(chunk), err)
			}
			for _, s := range chunk {
				delete(m.dirtySubjects, s) // keep unflushed subjects dirty for retry
			}
		}
	}
	return nil
}

// recomputeSubjects DELETEs+recomputes the rollup rows of one bucket's given
// subjects in a single transaction. The WHERE lives inside the recompute
// subquery at QUALIFY level so the bucket predicate prunes partitions (B1).
func (m *DuckLakeMaterializer) recomputeSubjects(ctx context.Context, bucket int, subjects []string) error {
	args := make([]any, len(subjects))
	marks := make([]string, len(subjects))
	for i, s := range subjects {
		args[i] = s
		marks[i] = "?"
	}
	where := fmt.Sprintf("WHERE subject_bucket = %d AND subject IN (%s)", bucket, strings.Join(marks, ", "))

	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if !m.skipDeleteForTest("lake.signals_latest") {
		if _, err := tx.ExecContext(ctx, "DELETE FROM lake.signals_latest "+where, args...); err != nil {
			return fmt.Errorf("delete: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO lake.signals_latest"+signalsLatestColumns+rollupSelectSQL(where), args...); err != nil {
		return fmt.Errorf("insert: %w", err)
	}
	return tx.Commit()
}

// RecomputeRollup rebuilds lake.signals_latest from scratch over the ENTIRE
// lake.signals base, byte-identical to the per-bucket FlushRollup but for every
// bucket. The per-batch/flush path only touches buckets that changed, so a rollup
// that was dropped or truncated leaves dormant (no-longer-reporting) vehicles
// permanently missing from the latest/summary reads. This is the disaster-recovery
// rebuild for that case; it is opt-in (LAKE_REBUILD_ROLLUP_ON_BOOT). Partitioned
// over the 256 buckets (one txn each) so it stays memory-bounded over deep history
// instead of materializing the whole-table QUALIFY window at once. Safe to run
// while the single-writer materializer is offline.
func (m *DuckLakeMaterializer) RecomputeRollup(ctx context.Context) error {
	// Under the daily rollup (dq#55) an UNBOUNDED rebuild would fold rows past
	// the watermark into lake.signals_latest and break the disjoint count
	// split. The equivalent recovery is a reseed: delete the watermark row
	// (lake.ingest_progress, dailyWatermarkPartition) and the next refresh
	// rebuilds bounded to a fresh boundary. Refused before the gauge goes up:
	// nothing is rebuilt, so nothing must read as rebuilding.
	if m.dailyMode == DailyRollupOn {
		return fmt.Errorf("RecomputeRollup is disabled under MATERIALIZER_DAILY_ROLLUP_MODE=on: drop the daily watermark row to force a bounded reseed instead")
	}
	return trackRollupRebuild(func() error { // R3 #20: observable rebuild-in-progress
		buckets := make([]int, duck.NumLatestBuckets)
		for i := range buckets {
			buckets[i] = i
		}
		_, err := m.recomputeBuckets(ctx, buckets)
		return err
	})
}

// recomputeBuckets DELETEs+recomputes lake.signals_latest for each given
// subject_bucket, one transaction per bucket. Bounding each recompute to a single
// partition keeps the GROUP BY / QUALIFY window memory-bounded (the whole-table
// recompute OOMs on deep history). Returns the buckets that committed successfully
// (so the caller can clear exactly those from the dirty set) alongside the first
// error.
func (m *DuckLakeMaterializer) recomputeBuckets(ctx context.Context, buckets []int) (done []int, err error) {
	for _, b := range buckets {
		if err = ctx.Err(); err != nil {
			return done, err
		}
		where := fmt.Sprintf("WHERE subject_bucket = %d", b)
		if rerr := m.recomputeOneBucket(ctx, where); rerr != nil {
			return done, fmt.Errorf("rollup recompute bucket %d: %w", b, rerr)
		}
		done = append(done, b)
	}
	return done, nil
}

func (m *DuckLakeMaterializer) recomputeOneBucket(ctx context.Context, where string) error {
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, "DELETE FROM lake.signals_latest "+where); err != nil {
		return fmt.Errorf("delete: %w", err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO lake.signals_latest"+signalsLatestColumns+rollupSelectSQL(where)); err != nil {
		return fmt.Errorf("insert: %w", err)
	}
	return tx.Commit()
}

// eventsLatestColumns names lake.events_latest's columns in CREATE order so the
// rollup INSERTs bind by name, not position (see signalsLatestColumns for why a
// positional bind would silently corrupt on a reordered SELECT).
const eventsLatestColumns = ` (subject, subject_bucket, name, count, first_seen, last_seen) `

// eventRollupSelectSQL builds the per-(subject,name) event summary SELECT over the
// deduped base table, restricted by whereClause ("" for the whole table). It mirrors
// GetEventSummaries exactly: the same (subject,timestamp,name,source) dedup as
// LakeEventsDeduped (events include source — the events read dedup key #3), then
// count/min/max GROUP BY name. So events_latest is a materialized view of
// GetEventSummaries — parity by construction (finding #5a).
func eventRollupSelectSQL(whereClause string) string {
	return fmt.Sprintf(`SELECT subject, any_value(subject_bucket) AS subject_bucket, name,
		CAST(count(*) AS BIGINT) AS count,
		min(timestamp) AS first_seen, max(timestamp) AS last_seen
	FROM (SELECT * FROM lake.events %[1]s
	      QUALIFY ROW_NUMBER() OVER (PARTITION BY subject, timestamp, name, source ORDER BY cloud_event_id) = 1)
	GROUP BY subject, name`, whereClause)
}

// FlushEventRollup is the events_latest analogue of FlushRollup (finding #5a):
// recompute lake.events_latest for every subject whose lake.events rows changed
// since the last flush, subject-scoped and bucket-chunked off the decode commit. A
// no-op when nothing is dirty. On overflow / first-create it escalates to a full
// RecomputeEventRollup. Single-writer: called only on the decode-loop goroutine.
func (m *DuckLakeMaterializer) FlushEventRollup(ctx context.Context) error {
	if m.eventRollupFullRebuild {
		// Set by a dirty-set overflow (markDirtyFromBatch) or by the
		// first-create backfill (ensureSchema). The rebuild below is O(history)
		// on the decode goroutine, and DQMaterializerRebuildLong points
		// operators at this line to tell it from the other rebuilds.
		m.log.Info().Int("max_dirty_subjects", m.maxDirtySubjects).
			Msg("rebuilding events_latest from the full base (dirty-set overflow or first-create backfill; O(history))")
		start := time.Now()
		defer func() { eventRollupRefreshSeconds.Set(time.Since(start).Seconds()) }()
		if err := m.RecomputeEventRollup(ctx); err != nil {
			return err
		}
		m.eventRollupFullRebuild = false
		m.dirtyEventSubjects = map[string]struct{}{} // the rebuild covers anything accrued since
		return nil
	}
	if len(m.dirtyEventSubjects) == 0 {
		return nil
	}
	byBucket := map[int][]string{}
	for s := range m.dirtyEventSubjects {
		b := duck.HashBucket(s)
		byBucket[b] = append(byBucket[b], s)
	}
	buckets := make([]int, 0, len(byBucket))
	for b := range byBucket {
		buckets = append(buckets, b)
	}
	sort.Ints(buckets)

	start := time.Now()
	defer func() { eventRollupRefreshSeconds.Set(time.Since(start).Seconds()) }()
	for _, b := range buckets {
		subjects := byBucket[b]
		sort.Strings(subjects) // deterministic chunking/ordering
		for len(subjects) > 0 {
			if err := ctx.Err(); err != nil {
				return err
			}
			chunk := subjects
			if len(chunk) > rollupSubjectChunk {
				chunk = chunk[:rollupSubjectChunk]
			}
			subjects = subjects[len(chunk):]
			if err := m.recomputeEventSubjects(ctx, b, chunk); err != nil {
				return fmt.Errorf("event rollup recompute bucket %d (%d subjects): %w", b, len(chunk), err)
			}
			for _, s := range chunk {
				delete(m.dirtyEventSubjects, s) // keep unflushed subjects dirty for retry
			}
		}
	}
	return nil
}

// recomputeEventSubjects DELETEs+recomputes the events_latest rows of one bucket's
// given subjects in a single transaction (the events analogue of recomputeSubjects).
func (m *DuckLakeMaterializer) recomputeEventSubjects(ctx context.Context, bucket int, subjects []string) error {
	args := make([]any, len(subjects))
	marks := make([]string, len(subjects))
	for i, s := range subjects {
		args[i] = s
		marks[i] = "?"
	}
	where := fmt.Sprintf("WHERE subject_bucket = %d AND subject IN (%s)", bucket, strings.Join(marks, ", "))

	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if !m.skipDeleteForTest("lake.events_latest") {
		if _, err := tx.ExecContext(ctx, "DELETE FROM lake.events_latest "+where, args...); err != nil {
			return fmt.Errorf("delete: %w", err)
		}
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO lake.events_latest"+eventsLatestColumns+eventRollupSelectSQL(where), args...); err != nil {
		return fmt.Errorf("insert: %w", err)
	}
	return tx.Commit()
}

// RecomputeEventRollup rebuilds lake.events_latest from the ENTIRE lake.events base,
// bucket-partitioned (one txn each) so it stays memory-bounded over deep history.
// The events analogue of RecomputeRollup — the disaster-recovery / first-create
// backfill path (LAKE_REBUILD_ROLLUP_ON_BOOT, and the events_latest migration).
func (m *DuckLakeMaterializer) RecomputeEventRollup(ctx context.Context) error {
	return trackRollupRebuild(func() error { // R3 #20: observable rebuild-in-progress
		return m.recomputeEventRollupAll(ctx)
	})
}

func (m *DuckLakeMaterializer) recomputeEventRollupAll(ctx context.Context) error {
	for b := 0; b < duck.NumLatestBuckets; b++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := m.recomputeOneEventBucket(ctx, fmt.Sprintf("WHERE subject_bucket = %d", b)); err != nil {
			return fmt.Errorf("event rollup recompute bucket %d: %w", b, err)
		}
	}
	return nil
}

func (m *DuckLakeMaterializer) recomputeOneEventBucket(ctx context.Context, where string) error {
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, "DELETE FROM lake.events_latest "+where); err != nil {
		return fmt.Errorf("delete: %w", err)
	}
	if _, err := tx.ExecContext(ctx, "INSERT INTO lake.events_latest"+eventsLatestColumns+eventRollupSelectSQL(where)); err != nil {
		return fmt.Errorf("insert: %w", err)
	}
	return tx.Commit()
}

// antiJoinInsert builds the idempotent INSERT for a decoded table: it skips any
// source row whose cloudevent identity (cloud_event_id, name, timestamp) is
// already present at rest, pruned by subject_bucket (CHD-7). The pipeline is
// at-least-once at every seam, so the same cloudevent can be redelivered in a
// later snapshot; without this guard it would be decoded and stored twice,
// inflating every aggregate that reads the table. Intra-batch duplicates are
// already collapsed in decodeEvents (ev.Key()); this guards the cross-batch
// case. subject_bucket is a deterministic function of the (cloudevent-derived)
// subject, so adding it to the predicate is always satisfied for a true
// duplicate and lets DuckLake probe only the subject's partition.
//
// The probe is additionally bounded to the batch's own [tsMin, tsMax] timestamp
// window. A redelivered row carries the SAME timestamp as the original, so every
// possible duplicate falls inside the batch's range — the bound can never miss
// one. What it does is let DuckLake prune the probe to the day-partitions the
// batch actually spans (it is PARTITIONED BY year/month/day("timestamp")) instead of
// scanning the whole table, which is what made the anti-join O(history)/batch and
// the dominant steady-state cost on a backlog. skipDedup drops the guard entirely
// for a backfill of a known-clean dump (the read path dedups regardless).
func antiJoinInsert(table, parquetPath string, tsMin, tsMax time.Time, skipDedup bool) string {
	if skipDedup {
		return fmt.Sprintf("INSERT INTO %s SELECT * FROM read_parquet(%s)", table, sqlLit(parquetPath))
	}
	return fmt.Sprintf(
		"INSERT INTO %[1]s SELECT * FROM read_parquet(%[2]s) AS src "+
			"WHERE NOT EXISTS (SELECT 1 FROM %[1]s AS t "+
			"WHERE t.subject_bucket = src.subject_bucket "+
			`AND t."timestamp" >= %[3]s AND t."timestamp" <= %[4]s `+
			"AND t.cloud_event_id = src.cloud_event_id "+
			"AND t.name = src.name AND t.timestamp = src.timestamp)",
		table, sqlLit(parquetPath), sqlTimestampLit(tsMin), sqlTimestampLit(tsMax))
}

// antiJoinInsertClamped is antiJoinInsert for CLAMPED rows (see
// decodedBatch.clampedSignals), staged by writeClampedSignalParquet /
// writeClampedEventParquet with a raw_ts column the INSERT does not select.
//
// A clamped row's at-rest duplicate can sit in exactly two places: at its
// clamped timestamp (a post-clamp replay) or at its raw payload timestamp (a
// copy decoded before the clamp shipped, found again by a redelivery across
// the deploy or a BackfillTimeRange over pre-clamp history). The probe
// matches those two instants and nothing else, so it never mistakes a valid
// same-name reading of the same cloudevent (a device whose RTC synced
// mid-buffer) for a duplicate.
//
// probeTimes are the batch's clamp anchors and raw timestamps. The probe is
// bounded by a static OR of their UTC days ([day, day+1), consecutive days
// merged), so DuckLake prunes it to those day-partitions, exactly as
// antiJoinInsert's [tsMin, tsMax] bound does: garbage clocks cluster on a few
// days (1970-01-01, 1980-01-06, 2000-01-01), and the anchors span the batch.
// Without the bound the probe read every data file of the table on every
// window carrying a clamped row (the M5 failure dedupProbeFloor documents).
// skipDedup drops the guard, as in antiJoinInsert.
func antiJoinInsertClamped(table, parquetPath string, probeTimes []time.Time, skipDedup bool) string {
	if skipDedup {
		return fmt.Sprintf("INSERT INTO %s SELECT * EXCLUDE (raw_ts) FROM read_parquet(%s)", table, sqlLit(parquetPath))
	}
	return fmt.Sprintf(
		"INSERT INTO %[1]s SELECT * EXCLUDE (raw_ts) FROM read_parquet(%[2]s) AS src "+
			"WHERE NOT EXISTS (SELECT 1 FROM %[1]s AS t "+
			"WHERE t.subject_bucket = src.subject_bucket "+
			"AND (%[3]s) "+
			"AND t.cloud_event_id = src.cloud_event_id "+
			"AND t.name = src.name "+
			`AND (t."timestamp" = src."timestamp" OR t."timestamp" = src.raw_ts))`,
		table, sqlLit(parquetPath), dayRangesPredicate(`t."timestamp"`, probeTimes))
}

// dayRangesPredicate is a static SQL predicate true for col inside any UTC day
// of times: an OR of [day, day+1) ranges, consecutive days merged. Times
// outside years 1-9999 are skipped (no literal can name them). An empty set
// yields FALSE, which matches nothing.
func dayRangesPredicate(col string, times []time.Time) string {
	days := make([]time.Time, 0, len(times))
	for _, ts := range times {
		if y := ts.UTC().Year(); y < 1 || y > 9999 {
			continue
		}
		days = append(days, ts.UTC().Truncate(24*time.Hour))
	}
	if len(days) == 0 {
		return "FALSE"
	}
	slices.SortFunc(days, func(a, b time.Time) int { return a.Compare(b) })
	var b strings.Builder
	lo, hi := days[0], days[0].Add(24*time.Hour)
	flush := func() {
		if b.Len() > 0 {
			b.WriteString(" OR ")
		}
		fmt.Fprintf(&b, "(%[1]s >= %[2]s AND %[1]s < %[3]s)", col, sqlTimestampLit(lo), sqlTimestampLit(hi))
	}
	for _, d := range days[1:] {
		if d.After(hi) {
			flush()
			lo = d
		}
		hi = d.Add(24 * time.Hour)
	}
	flush()
	return b.String()
}

// clampedSignalProbeTimes is the set antiJoinInsertClamped bounds its probe
// by: every row's clamp anchor and raw timestamp.
func clampedSignalProbeTimes(rows []SignalRow) []time.Time {
	out := make([]time.Time, 0, 2*len(rows))
	for i := range rows {
		out = append(out, rows[i].Timestamp, rawOrAnchor(rows[i].RawTimestamp, rows[i].Timestamp))
	}
	return out
}

// clampedEventProbeTimes is clampedSignalProbeTimes for events.
func clampedEventProbeTimes(rows []EventRow) []time.Time {
	out := make([]time.Time, 0, 2*len(rows))
	for i := range rows {
		out = append(out, rows[i].Timestamp, rawOrAnchor(rows[i].RawTimestamp, rows[i].Timestamp))
	}
	return out
}

// preClampCopiesQuery selects the key (subject_bucket, cloud_event_id, name,
// raw_ts) of every staged clamped row whose pre-clamp copy is at rest in
// table: same key, stored at the raw timestamp. Bounded by the raw
// timestamps' days, like antiJoinInsertClamped.
func preClampCopiesQuery(table, parquetPath string, rawTimes []time.Time) string {
	return fmt.Sprintf(
		"SELECT src.subject_bucket, src.cloud_event_id, src.name, src.raw_ts FROM read_parquet(%[2]s) AS src "+
			"WHERE EXISTS (SELECT 1 FROM %[1]s AS t "+
			"WHERE t.subject_bucket = src.subject_bucket "+
			"AND (%[3]s) "+
			"AND t.cloud_event_id = src.cloud_event_id "+
			"AND t.name = src.name "+
			`AND t."timestamp" = src.raw_ts)`,
		table, sqlLit(parquetPath), dayRangesPredicate(`t."timestamp"`, rawTimes))
}

// clampKey identifies one reading of one cloudevent across its clamped
// copies: the probe's correlation columns plus the raw payload timestamp.
type clampKey struct {
	bucket       int32
	cloudEventID string
	name         string
	rawMicros    int64
}

func clampKeyOfSignal(r *SignalRow) clampKey {
	return clampKey{r.SubjectBucket, r.CloudEventID, r.Name, rawOrAnchor(r.RawTimestamp, r.Timestamp).UnixMicro()}
}

func clampKeyOfEvent(r *EventRow) clampKey {
	return clampKey{r.SubjectBucket, r.CloudEventID, r.Name, rawOrAnchor(r.RawTimestamp, r.Timestamp).UnixMicro()}
}

// dedupClampedBatch keeps one clamped row per clampKey across the whole batch
// (scale review #79, Minor 2). din clamps the STORED time of a cloudevent
// whose header time is outside its window to its own write clock (din
// internal/lake/row.go partitionSafeTime, one now() per appended bundle), so a
// cloudevent din writes twice, such as a redelivery after a lost ack or a
// device resend past the JetStream duplicate window, lands in raw_events twice
// with different stored times. decodeEvents keeps both (its key includes the
// stored time), each clamps the garbage reading to its own anchor, and the
// anti-join cannot collapse them: neither is at rest yet. The earliest anchor
// wins, then the remaining columns decide, so the choice does not depend on
// read order. Run on a whole window before it is published or split by day.
func dedupClampedBatch(dec *decodedBatch) {
	dec.clampedSignals = dedupClampedCopies(dec.clampedSignals, clampKeyOfSignal, compareClampedSignals)
	dec.clampedEvents = dedupClampedCopies(dec.clampedEvents, clampKeyOfEvent, compareClampedEvents)
}

func dedupClampedCopies[T any](rows []T, key func(*T) clampKey, compare func(a, b *T) int) []T {
	if len(rows) < 2 {
		return rows
	}
	best := make(map[clampKey]int, len(rows))
	for i := range rows {
		k := key(&rows[i])
		if j, ok := best[k]; !ok || compare(&rows[i], &rows[j]) < 0 {
			best[k] = i
		}
	}
	if len(best) == len(rows) {
		return rows
	}
	out := make([]T, 0, len(best))
	for i := range rows {
		if best[key(&rows[i])] == i {
			out = append(out, rows[i])
		}
	}
	return out
}

func compareClampedSignals(a, b *SignalRow) int {
	return cmp.Or(
		a.Timestamp.Compare(b.Timestamp),
		cmp.Compare(a.Subject, b.Subject),
		cmp.Compare(a.Source, b.Source),
		cmp.Compare(a.Producer, b.Producer),
		cmp.Compare(a.ValueNumber, b.ValueNumber),
		cmp.Compare(a.ValueString, b.ValueString),
		cmp.Compare(a.LocLat, b.LocLat),
		cmp.Compare(a.LocLon, b.LocLon),
		cmp.Compare(a.LocHDOP, b.LocHDOP),
		cmp.Compare(a.LocHeading, b.LocHeading),
	)
}

func compareClampedEvents(a, b *EventRow) int {
	return cmp.Or(
		a.Timestamp.Compare(b.Timestamp),
		cmp.Compare(a.Subject, b.Subject),
		cmp.Compare(a.Source, b.Source),
		cmp.Compare(a.Producer, b.Producer),
		cmp.Compare(a.Type, b.Type),
		cmp.Compare(a.DataVersion, b.DataVersion),
		cmp.Compare(a.DurationNs, b.DurationNs),
		cmp.Compare(a.Metadata, b.Metadata),
		slices.Compare(a.Tags, b.Tags),
	)
}

// sqlTimestampLit renders t as a DuckDB TIMESTAMPTZ literal in UTC, for inlining
// as a constant the planner can use for day-partition pruning (no injection risk:
// the value is a formatted timestamp).
func sqlTimestampLit(t time.Time) string {
	return "TIMESTAMPTZ '" + t.UTC().Format("2006-01-02 15:04:05.999999-07:00") + "'"
}
