package materializer

import (
	"context"
	"fmt"
	"os"
	"time"
)

// LatestPublisher receives every decoded signal batch so an external
// latest-value cache (the NATS KV signals-latest bucket, internal/latestkv)
// can fold it in. Implementations MUST be best-effort: swallow/record failures
// and return promptly — a cache outage must degrade to staleness, never block
// or fail decode. Publishes are called with batches that may replay (crash
// recovery, redelivery, backfill), so implementations must be idempotent
// (last-write-wins by (timestamp, cloud_event_id)).
type LatestPublisher interface {
	PublishLatest(ctx context.Context, rows []SignalRow)
	// BatchSettled is called once per PublishLatest, after that batch's catalog
	// transaction has committed OR rolled back. It exists because publishing
	// happens before the transaction (see publishLatest): anything downstream
	// that needs to reason about "is this batch in the lake yet?" — the coverage
	// contract's reconcile, today — cannot answer without knowing the
	// transaction finished. Like PublishLatest it must return promptly and never
	// fail decode.
	BatchSettled()
	// EraseSubject rebuilds subject's cache entry after EraseDue erased its
	// final era. It runs after the lake rows are deleted and the rollups
	// recomputed, so the entry is re-derived from the lake rather than just
	// deleted: under authoritative-miss serving (LATEST_KV_NEGATIVE=serve) a
	// missing key reads as "no data" and would hide the car's earlier era.
	// Unlike PublishLatest it returns its error, because EraseDue records an
	// erasure done only once the cache has dropped the erased values; it runs
	// on the decode goroutine, so it must still bound its own duration.
	EraseSubject(ctx context.Context, subject string) error
}

// WithLatestPublisher wires p to receive every decoded signal batch. nil (the
// default) disables publishing. Returns m for chaining.
func (m *DuckLakeMaterializer) WithLatestPublisher(p LatestPublisher) *DuckLakeMaterializer {
	m.latestPub = p
	return m
}

// publishLatest hands the batch's signals to the publisher, if any. Called
// BEFORE the catalog transaction, deliberately:
//   - Ordering: publish-then-commit means a crash can lose the COMMIT (the
//     un-advanced cursor re-decodes the span and re-publishes, a fold no-op)
//     but never a committed batch's publish. Commit-then-publish would have
//     the reverse failure: a committed batch whose cache update is silently
//     gone until that subject's next reading.
//   - Latency: the publish does its NATS round trips without holding the
//     DuckDB connection or stretching the catalog transaction's conflict
//     window against din's maintenance.
//
// The transient cost is a cache momentarily AHEAD of the lake when the commit
// then fails — harmless for a latest-value read, and the retried span
// converges the lake to the published values.
//
// Returns the batch's settle func, which callers MUST defer: it closes the
// window this ordering opens by telling the publisher when the transaction
// finished. A batch that publishes and never settles looks permanently
// in-flight (see CoverageReporter.settleBarrierMet), so the pairing is by defer
// and not by a call at the happy-path end — every error return settles too.
// The no-op return when there is nothing to publish keeps callers from having
// to care which case they are in.
//
// Clamped rows (decodedBatch.clampedSignals) publish with the rest: they land
// in lake.signals at their clamped timestamp like any other reading, so a
// cache that mirrors the rollup must carry them too. The exception is a
// clamped row whose pre-clamp copy is already at rest under its raw
// timestamp: the clamped anti-join suppresses it, so the lake never holds it
// at the anchor time and the cache must not either (withoutPreClampCopies).
// dedup says whether the caller's insert runs that anti-join; under
// backfillMode it does not, every clamped row lands, and every one publishes.
// They are a broken-clock tail, so the copy that joins the two slices is rare.
func (m *DuckLakeMaterializer) publishLatest(ctx context.Context, dec *decodedBatch, dedup bool) func() {
	if m.latestPub == nil {
		return func() {}
	}
	rows := dec.signals
	clamped := dec.clampedSignals
	if len(clamped) > 0 && dedup {
		clamped = m.withoutPreClampCopies(ctx, clamped)
	}
	if len(clamped) > 0 {
		rows = make([]SignalRow, 0, len(dec.signals)+len(clamped))
		rows = append(rows, dec.signals...)
		rows = append(rows, clamped...)
	}
	if len(rows) == 0 {
		return func() {}
	}
	m.latestPub.PublishLatest(ctx, rows)
	return m.latestPub.BatchSettled
}

// withoutPreClampCopies returns the clamped signal rows that have no
// pre-clamp copy at rest: no lake.signals row with the same subject_bucket,
// cloud_event_id and name stored at the row's raw timestamp. A copy like that
// was written by a binary older than the clamp; the clamped anti-join
// suppresses the row, so it must not be published either. The lookup is
// day-bounded on the raw timestamps, like the anti-join. lake.signals has one
// writer (this materializer), which never stores a clamped reading at its raw
// timestamp, so in practice the answer does not change between this lookup and
// the insert.
//
// Best-effort, like publishing itself: if the lookup fails, no clamped row
// publishes, and the cache is stale for those readings until the subject's
// next one, rather than wrong.
func (m *DuckLakeMaterializer) withoutPreClampCopies(ctx context.Context, rows []SignalRow) []SignalRow {
	found, err := m.preClampCopies(ctx, rows)
	if err != nil {
		m.log.Warn().Err(err).Int("rows", len(rows)).
			Msg("could not look up pre-clamp copies; not publishing this batch's clamped signals to the latest cache")
		return nil
	}
	if len(found) == 0 {
		return rows
	}
	out := make([]SignalRow, 0, len(rows))
	for i := range rows {
		if _, dup := found[clampKeyOfSignal(&rows[i])]; !dup {
			out = append(out, rows[i])
		}
	}
	return out
}

// preClampCopies returns the clampKeys of rows whose pre-clamp copy is at
// rest in lake.signals.
func (m *DuckLakeMaterializer) preClampCopies(ctx context.Context, rows []SignalRow) (map[clampKey]struct{}, error) {
	tmp, err := writeTempParquet(m.tempDir, writeClampedSignalParquet, rows)
	if err != nil {
		return nil, err
	}
	defer func() { _ = os.Remove(tmp) }()
	raws := make([]time.Time, len(rows))
	for i := range rows {
		raws[i] = rawOrAnchor(rows[i].RawTimestamp, rows[i].Timestamp)
	}
	res, err := m.db.QueryContext(ctx, preClampCopiesQuery("lake.signals", tmp, raws))
	if err != nil {
		return nil, fmt.Errorf("querying pre-clamp copies: %w", err)
	}
	defer res.Close() //nolint:errcheck
	found := map[clampKey]struct{}{}
	for res.Next() {
		var k clampKey
		var raw time.Time
		if err := res.Scan(&k.bucket, &k.cloudEventID, &k.name, &raw); err != nil {
			return nil, fmt.Errorf("scanning pre-clamp copies: %w", err)
		}
		k.rawMicros = raw.UnixMicro()
		found[k] = struct{}{}
	}
	if err := res.Err(); err != nil {
		return nil, fmt.Errorf("reading pre-clamp copies: %w", err)
	}
	return found, nil
}
