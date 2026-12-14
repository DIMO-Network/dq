// erase.go applies din's hard-car-delete erasures to the tables dq owns. din
// records each car the directory hard-deletes in meta.din_erasures and deletes
// its raw rows; once din stamps lake_done_at, EraseDue deletes the car's
// decoded rows from its final era, recomputes the rollups that summarized
// them, rebuilds its signals-latest KV entry, and records completion in
// meta.dq_erasures. din's eraser reads that table (by name) and rewrites the
// data files only once dq's done_at is set.
package materializer

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"slices"
	"sort"
	"time"

	"github.com/DIMO-Network/dq/internal/service/duck"
)

// dqErasuresDDL creates dq's erasure progress table in the catalog's meta
// database. din's meta conventions (din internal/lake/consumer.go): no
// constraints, upsert = delete-then-insert in one transaction. dq owns this
// table and din owns meta.din_erasures, because two writers doing
// delete-then-insert on one row would lose updates. Only the materializer
// writes it; query pods attach meta READ_ONLY.
const dqErasuresDDL = `CREATE TABLE IF NOT EXISTS meta.dq_erasures (subject VARCHAR, hard_deleted_from TIMESTAMPTZ, done_at TIMESTAMPTZ)`

// eraseTables are the decoded base tables an erasure deletes from. Both live
// in the lake database, so one transaction may write both.
var eraseTables = []string{"lake.signals", "lake.events"}

// defaultMaxErasuresPerPass caps how many cars one erase pass takes on. Each
// car costs several serial lake commits on the decode goroutine, so a bulk
// hard-delete is worked off a few cars per caught-up pass instead of stalling
// decode for all of them at once.
const defaultMaxErasuresPerPass = 8

// eraseKVTimeout bounds the whole KV phase of a pass (every car's
// EraseSubject together, not each). A KV outage, or DeleteSubject waiting out
// a full reconcile, then stalls decode once per pass, and the first failure
// ends the phase.
const eraseKVTimeout = 30 * time.Second

// dueErasure is a car din has finished erasing from the raw layer and dq has
// not yet recorded done. from is the start of the final era; nil means the
// car was hard-deleted from genesis, so its whole history goes.
type dueErasure struct {
	subject string
	from    *time.Time
}

// fromArg binds from for the `(? IS NULL OR "timestamp" >= ?)` filter.
func (e dueErasure) fromArg() any {
	if e.from == nil {
		return nil
	}
	return e.from.UTC()
}

// EraseDue erases every car din has finished with (meta.din_erasures row with
// lake_done_at set) that has no matching meta.dq_erasures row, and returns how
// many it recorded done. For each car, in order:
//
//  1. DELETE its lake.signals and lake.events rows with payload "timestamp" >=
//     the final era's start (every row when the era is genesis). The filter is
//     by timestamp, not by when a row was materialized: the erasure set is
//     loaded once per pass, so a car din confirmed mid-pass can have had rows
//     materialized after it was listed, and those go too;
//  2. recount them. A DELETE racing din's compaction can commit and remove
//     nothing (daily_rollup.go, 2026-08-08), so anything left fails the car
//     for this attempt and it is retried;
//  3. recompute its signals_latest rows (bounded at the daily watermark);
//  4. recompute its events_latest rows;
//  5. rebuild raw_types_latest (forced, once per pass for all cars), now that
//     din has deleted the raw rows it summarizes;
//  6. verify the rollups: the recompute DELETEs can lose the same race as
//     step 1's, leaving an erased-era rollup row beside the recomputed one, so
//     the car fails unless its signals_latest/events_latest rows all end
//     before the era (it has none, for a genesis erasure), hold one row per
//     name, and its raw_types_latest rows do the same. This runs before the
//     KV refold, which would otherwise copy a stale row into the cache;
//  7. rebuild its signals-latest KV entry (LatestPublisher.EraseSubject);
//  8. record it in meta.dq_erasures, in a meta transaction of its own: a
//     DuckDB transaction writes to one attached database only.
//
// Every step is idempotent, so a failure anywhere leaves the car pending and
// the next attempt (Runner.maybeEraseDue, after eraseRetryBackoff) redoes it
// from step 1. A pass takes at most maxErasuresPerPass cars, cars that failed
// recently last, so a car that keeps failing cannot hold the others off. A
// failing car does not stop the lake steps of the others, but the first KV
// failure ends the pass (the KV phase shares one eraseKVTimeout deadline). The
// returned error joins every failure.
//
// Single-writer: called only on the decode-loop goroutine (Runner.Run's
// caught-up branch), like every other rollup writer.
func (m *DuckLakeMaterializer) EraseDue(ctx context.Context) (int, error) {
	due, err := m.dueErasures(ctx)
	if err != nil {
		if ctx.Err() == nil {
			eraseErrorsTotal.Inc()
		}
		return 0, err
	}
	erasePending.Set(float64(len(due)))
	if len(due) == 0 {
		m.eraseFailedAt = nil
		return 0, nil
	}
	batch := m.nextErasureBatch(due)
	var errs []error
	fail := func(e dueErasure, stage string, err error) {
		if ctx.Err() == nil {
			eraseErrorsTotal.Inc()
		}
		m.eraseFailedAt[e.subject] = time.Now()
		errs = append(errs, fmt.Errorf("erasing %s: %s: %w", e.subject, stage, err))
	}

	ready := make([]dueErasure, 0, len(batch))
	for _, e := range batch {
		if err := ctx.Err(); err != nil {
			return 0, errors.Join(append(errs, err)...)
		}
		if err := m.eraseDecoded(ctx, e); err != nil {
			fail(e, "decoded rows", err)
			continue
		}
		if err := m.recomputeErasedRollups(ctx, e.subject); err != nil {
			fail(e, "rollups", err)
			continue
		}
		ready = append(ready, e)
	}
	if len(ready) == 0 {
		return 0, errors.Join(errs...)
	}
	if err := m.maybeRefreshRawTypes(ctx, 0, true); err != nil {
		for _, e := range ready {
			fail(e, "raw_types_latest rebuild", err)
		}
		return 0, errors.Join(errs...)
	}

	kvCtx, cancel := context.WithTimeout(ctx, eraseKVTimeout)
	defer cancel()
	done := 0
	for _, e := range ready {
		if err := m.verifyErasedRollups(ctx, e); err != nil {
			fail(e, "rollup check", err)
			continue
		}
		if m.latestPub != nil {
			if err := m.latestPub.EraseSubject(kvCtx, e.subject); err != nil {
				fail(e, "latest KV", err)
				break // the rest stay pending: one KV stall per pass, not one per car
			}
		}
		if err := m.recordErased(ctx, e); err != nil {
			fail(e, "meta.dq_erasures", err)
			continue
		}
		delete(m.eraseFailedAt, e.subject)
		done++
		erasuresTotal.Inc()
		evt := m.log.Info().Str("subject", e.subject)
		if e.from != nil {
			evt = evt.Time("hard_deleted_from", *e.from)
		}
		evt.Msg("erased a hard-deleted car's decoded rows, rollups and latest-KV entry")
	}
	erasePending.Set(float64(len(due) - done))
	return done, errors.Join(errs...)
}

// dueErasures returns din's lake-done erasures that meta.dq_erasures does not
// record done with the same era bound, sorted by subject. A missing
// meta.din_erasures (din not erasing) is no erasures. A dq row whose bound
// differs from din's is redone, so a bound din moves earlier is honored.
func (m *DuckLakeMaterializer) dueErasures(ctx context.Context) ([]dueErasure, error) {
	// By name, like loadErasures: the postgres extension caches its table list.
	din, err := m.readErasureBounds(ctx,
		`SELECT subject, hard_deleted_from FROM meta.din_erasures WHERE lake_done_at IS NOT NULL`)
	if err != nil {
		if isMissingErasureTable(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("reading meta.din_erasures: %w", err)
	}
	if len(din) == 0 {
		return nil, nil
	}
	dq, err := m.readErasureBounds(ctx, `SELECT subject, hard_deleted_from FROM meta.dq_erasures`)
	if err != nil {
		return nil, fmt.Errorf("reading meta.dq_erasures: %w", err)
	}
	var due []dueErasure
	for subject, from := range din {
		if got, ok := dq[subject]; ok && sameBound(got, from) {
			continue
		}
		due = append(due, dueErasure{subject: subject, from: from})
	}
	sort.Slice(due, func(i, j int) bool { return due[i].subject < due[j].subject })
	return due, nil
}

// nextErasureBatch picks the cars this pass takes on: at most
// maxErasuresPerPass of due, those that never failed first (by subject), then
// the ones that failed longest ago. It also forgets failures of cars no longer
// due.
func (m *DuckLakeMaterializer) nextErasureBatch(due []dueErasure) []dueErasure {
	failed := make(map[string]time.Time, len(m.eraseFailedAt))
	for _, e := range due {
		if t, ok := m.eraseFailedAt[e.subject]; ok {
			failed[e.subject] = t
		}
	}
	m.eraseFailedAt = failed
	batch := slices.Clone(due)
	sort.SliceStable(batch, func(i, j int) bool {
		return failed[batch[i].subject].Before(failed[batch[j].subject])
	})
	limit := m.maxErasuresPerPass
	if limit <= 0 {
		limit = defaultMaxErasuresPerPass
	}
	if len(batch) > limit {
		batch = batch[:limit]
	}
	return batch
}

// readErasureBounds reads (subject, hard_deleted_from) rows into an erasureSet.
func (m *DuckLakeMaterializer) readErasureBounds(ctx context.Context, query string) (erasureSet, error) {
	rows, err := m.db.QueryContext(ctx, query)
	if err != nil {
		return nil, err
	}
	defer rows.Close() //nolint:errcheck
	set := erasureSet{}
	for rows.Next() {
		var subject string
		var from sql.NullTime
		if err := rows.Scan(&subject, &from); err != nil {
			return nil, err
		}
		set.add(subject, from)
	}
	return set, rows.Err()
}

// sameBound reports whether two era bounds are equal (nil = genesis).
func sameBound(a, b *time.Time) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	return a.Equal(*b)
}

// eraseFilter selects one car's rows from a decoded table: its partition
// (subject_bucket inlined, like every read predicate, so the DELETE prunes),
// its subject, and its final era. The nil branch erases the whole history.
func eraseFilter(e dueErasure) (string, []any) {
	where := fmt.Sprintf(`WHERE subject_bucket = %d AND subject = ? AND (? IS NULL OR "timestamp" >= ?)`,
		duck.HashBucket(e.subject))
	return where, []any{e.subject, e.fromArg(), e.fromArg()}
}

// eraseDecoded deletes the car's final-era rows from lake.signals and
// lake.events in one lake transaction, then recounts them in a fresh read and
// fails unless both are zero.
func (m *DuckLakeMaterializer) eraseDecoded(ctx context.Context, e dueErasure) error {
	where, args := eraseFilter(e)
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	for _, table := range eraseTables {
		if m.skipDeleteForTest(table) {
			continue
		}
		if _, err := tx.ExecContext(ctx, "DELETE FROM "+table+" "+where, args...); err != nil {
			return fmt.Errorf("delete from %s: %w", table, err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit delete: %w", err)
	}
	for _, table := range eraseTables {
		var n int64
		if err := m.db.QueryRowContext(ctx, "SELECT count(*) FROM "+table+" "+where, args...).Scan(&n); err != nil {
			return fmt.Errorf("recount %s: %w", table, err)
		}
		if n > 0 {
			return fmt.Errorf("%d rows remain in %s after the DELETE (a DELETE racing din's compaction removes nothing); will retry", n, table)
		}
	}
	return nil
}

// recomputeErasedRollups rebuilds the car's signals_latest and events_latest
// rows from what is left in the base tables.
func (m *DuckLakeMaterializer) recomputeErasedRollups(ctx context.Context, subject string) error {
	bucket := duck.HashBucket(subject)
	if err := m.recomputeErasedSignalsLatest(ctx, bucket, subject); err != nil {
		return fmt.Errorf("signals_latest: %w", err)
	}
	if err := m.recomputeEventSubjects(ctx, bucket, []string{subject}); err != nil {
		return fmt.Errorf("events_latest: %w", err)
	}
	return nil
}

// recomputeErasedSignalsLatest recomputes the car's signals_latest rows the
// way the rollup's maintainer would. Under the daily rollup that is
// recomputeDailyChunk bounded at the current watermark, which keeps the table
// exact for timestamp < W (the invariant every fold relies on) and clears any
// late mark the car had; with no watermark yet the bound is open, since the
// first refresh reseeds everything anyway. With the daily rollup off
// (tests/one-off ops) it is FlushRollup's unbounded per-subject recompute.
func (m *DuckLakeMaterializer) recomputeErasedSignalsLatest(ctx context.Context, bucket int, subject string) error {
	if !m.dailyConfigured() {
		return m.recomputeSubjects(ctx, bucket, []string{subject})
	}
	if err := m.LoadDailyRollupState(ctx); err != nil {
		return err
	}
	bound := "TRUE"
	if !m.dailyWatermark.IsZero() {
		bound = fmt.Sprintf(`"timestamp" < make_timestamp(%d)`, m.dailyWatermark.UnixMicro())
	}
	if err := m.recomputeDailyChunk(ctx, bucket, []string{subject}, bound); err != nil {
		return err
	}
	// The recompute cleared the car's late mark; forget that it was persisted,
	// or a later late row of its earlier era would skip re-marking it.
	delete(m.dailyLateSeen, subject)
	return nil
}

// rollupTables are the rollups an erasure recomputes, each with the column
// that names its rows within a subject (one row per subject and key).
var rollupTables = []struct{ table, key string }{
	{"lake.signals_latest", "name"},
	{"lake.events_latest", "name"},
	{"lake.raw_types_latest", "type"},
}

// verifyErasedRollups fails unless every rollup row of the car ends before
// the erased era (the car has no rows at all when the era is genesis) and the
// car holds one row per key. A recompute whose DELETE raced din's compaction
// and removed nothing leaves the old row beside the new one: its last_seen is
// in the erased era, or, for a key the era never touched, it is a duplicate.
// raw_types_latest is unpartitioned, so it is read without the bucket.
func (m *DuckLakeMaterializer) verifyErasedRollups(ctx context.Context, e dueErasure) error {
	bucket := duck.HashBucket(e.subject)
	for _, r := range rollupTables {
		where := fmt.Sprintf("WHERE subject_bucket = %d AND subject = ?", bucket)
		if r.table == "lake.raw_types_latest" {
			where = "WHERE subject = ?"
		}
		var erased, dups int64
		if err := m.db.QueryRowContext(ctx, fmt.Sprintf(
			`SELECT count(*) FILTER (WHERE ? IS NULL OR last_seen >= ?), count(*) - count(DISTINCT %s) FROM %s %s`,
			r.key, r.table, where), e.fromArg(), e.fromArg(), e.subject).Scan(&erased, &dups); err != nil {
			return fmt.Errorf("checking %s: %w", r.table, err)
		}
		if erased > 0 || dups > 0 {
			return fmt.Errorf("%s holds %d erased-era and %d duplicate rows for the car after the recompute (its DELETE raced din's compaction?); will retry", r.table, erased, dups)
		}
	}
	return nil
}

// recordErased upserts the car's meta.dq_erasures row: delete-then-insert in
// one meta transaction (never one that also writes lake).
func (m *DuckLakeMaterializer) recordErased(ctx context.Context, e dueErasure) error {
	tx, err := m.db.BeginTx(ctx, nil)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback() }()
	if _, err := tx.ExecContext(ctx, "DELETE FROM meta.dq_erasures WHERE subject = ?", e.subject); err != nil {
		return fmt.Errorf("delete: %w", err)
	}
	if _, err := tx.ExecContext(ctx,
		"INSERT INTO meta.dq_erasures (subject, hard_deleted_from, done_at) VALUES (?, ?, now())",
		e.subject, e.fromArg()); err != nil {
		return fmt.Errorf("insert: %w", err)
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("commit: %w", err)
	}
	return nil
}

// WithEraseDeleteHook installs the TEST-ONLY seam over the DELETEs an erasure
// relies on (see the eraseDeleteHook field). Returns m.
func (m *DuckLakeMaterializer) WithEraseDeleteHook(fn func(table string) (skip bool)) *DuckLakeMaterializer {
	m.eraseDeleteHook = fn
	return m
}

// skipDeleteForTest reports whether the TEST-ONLY eraseDeleteHook asks for the
// DELETE on table to be skipped. Always false in production.
func (m *DuckLakeMaterializer) skipDeleteForTest(table string) bool {
	return m.eraseDeleteHook != nil && m.eraseDeleteHook(table)
}

// WithMaxErasuresPerPass overrides how many cars one erase pass takes on
// (defaultMaxErasuresPerPass). A non-positive n restores the default. Returns m.
func (m *DuckLakeMaterializer) WithMaxErasuresPerPass(n int) *DuckLakeMaterializer {
	m.maxErasuresPerPass = n
	return m
}
