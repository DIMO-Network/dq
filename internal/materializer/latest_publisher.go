package materializer

import "context"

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
// cache that mirrors the rollup must carry them too. They are a broken-clock
// tail, so the copy that joins the two slices is rare.
func (m *DuckLakeMaterializer) publishLatest(ctx context.Context, dec *decodedBatch) func() {
	if m.latestPub == nil {
		return func() {}
	}
	rows := dec.signals
	if len(dec.clampedSignals) > 0 {
		rows = make([]SignalRow, 0, len(dec.signals)+len(dec.clampedSignals))
		rows = append(rows, dec.signals...)
		rows = append(rows, dec.clampedSignals...)
	}
	if len(rows) == 0 {
		return func() {}
	}
	m.latestPub.PublishLatest(ctx, rows)
	return m.latestPub.BatchSettled
}
