// Package materializer is the post-fact decode loop for the parse-on-read
// pipeline. It reads din's raw cloudevents from the shared DuckLake catalog
// (lake.raw_events), decodes payloads through model-garage, and writes the
// decoded lake.signals / lake.events tables (plus the signals_latest rollup)
// back into the same catalog. A single snapshot cursor in lake.ingest_progress,
// advanced in the same transaction as the inserts, is the commit protocol:
// exactly-once by construction and safe under concurrent writers (a same-range
// race conflicts at commit and the loser retries from the new snapshot).
//
// The decode + materialize mechanics live on DuckLakeMaterializer (ducklake.go);
// this file holds the poll loop (Runner) and the model-garage decode/convert
// stages shared by it.
package materializer

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/ethereum/go-ethereum/common"
	"github.com/rs/zerolog"
	"golang.org/x/sync/errgroup"
)

// Config controls the materializer run loop.
type Config struct {
	// PollInterval is how often Run polls for new raw events.
	PollInterval time.Duration
	// ChainID and VehicleNFTAddress gate dimo.status signal decoding to
	// vehicle-NFT subjects, mirroring dis signalconvert and din's
	// decodestream. A zero VehicleNFTAddress disables the gate (tests).
	ChainID           uint64
	VehicleNFTAddress common.Address
	// Workers bounds the per-batch model-garage conversion fan-out. Defaults
	// to GOMAXPROCS.
	Workers int
	// DecodedRetention deletes decoded rows older than this from the DuckLake
	// tables (CHD-38). Zero (default) disables it — a row-level TTL on customer
	// history is a product decision.
	DecodedRetention time.Duration
	// BackfillMode tunes the materializer for a large one-time catch-up (initial
	// load, long downtime): the writer skips the cross-batch dedup anti-join, and
	// the rollup is flushed once on catch-up instead of periodically mid-drain.
	// Steady state leaves it false.
	BackfillMode bool
	// RollupInterval bounds how often the decoupled signals_latest flush runs
	// while the decoder is continuously busy (never reaching a caught-up poll). On
	// catch-up the rollup is always flushed regardless. Defaults to PollInterval;
	// ignored in BackfillMode (one flush at catch-up).
	RollupInterval time.Duration
	// RawTypesInterval is how often the lake.raw_types_latest full rebuild runs
	// (dq#40) — a whole-table pass over raw_events, so the interval trades S3
	// scan traffic against availableCloudEventTypes staleness. Defaults to
	// defaultRawTypesInterval (15m).
	RawTypesInterval time.Duration
}

const defaultPollInterval = 15 * time.Second

func (c Config) withDefaults() Config {
	if c.PollInterval <= 0 {
		c.PollInterval = defaultPollInterval
	}
	if c.Workers <= 0 {
		c.Workers = runtime.GOMAXPROCS(0)
	}
	if c.RollupInterval <= 0 {
		c.RollupInterval = c.PollInterval
	}
	if c.RawTypesInterval <= 0 {
		c.RawTypesInterval = defaultRawTypesInterval
	}
	return c
}

// Runner drives the decode loop against the shared DuckLake catalog (lake), set
// via WithDuckLake.
type Runner struct {
	cfg Config
	log zerolog.Logger
	// lake reads din's raw_events from the shared DuckLake catalog via snapshot
	// diffs and writes the decoded tables there. RunOnce delegates to it.
	lake *DuckLakeMaterializer
}

// New creates a Runner. Zero-valued config fields get defaults. Wire the
// DuckLake catalog with WithDuckLake before running.
func New(cfg Config, log zerolog.Logger) *Runner {
	registerMetrics()
	return &Runner{
		cfg: cfg.withDefaults(),
		log: log.With().Str("component", "materializer").Logger(),
	}
}

// WithDuckLake returns r configured to materialize from din's shared DuckLake
// catalog (raw_events → signals/events) via m. The catalog transaction is the
// commit protocol.
func (r *Runner) WithDuckLake(m *DuckLakeMaterializer) *Runner {
	r.lake = m
	return r
}

// Run polls raw_events until ctx is canceled. As long as a poll processed
// events without error it polls again immediately to drain the backlog;
// otherwise it waits PollInterval.
func (r *Runner) Run(ctx context.Context) error {
	// Apply the backfill tuning to the writer (skip the cross-batch dedup
	// anti-join). The flush-cadence half of backfill mode lives in this loop.
	r.lake.WithBackfillMode(r.cfg.BackfillMode)

	// Load the daily-rollup watermark BEFORE the first pass (dq#55): the hot
	// path's late-subject marking is gated on it, and batches committed before
	// the load would silently skip their marks. A failure is retried lazily by
	// MaybeDailyRollupRefresh; refusing to decode over it would be backwards.
	if err := r.lake.LoadDailyRollupState(ctx); err != nil && ctx.Err() == nil {
		r.log.Error().Err(err).Msg("could not load daily rollup state; will retry at the next caught-up pass")
	}

	ticker := time.NewTicker(r.cfg.PollInterval)
	defer ticker.Stop()
	lastPrune := time.Now()
	lastRollup := time.Now()
	var eraseRetryAt time.Time
	failures := failureTracker{window: materializerMaxFailureWindow}
	triedSessionRecycle := false
	for {
		processed, err := r.RunOnce(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			passErrorsTotal.Inc()
			if isDatabaseInvalidated(err) {
				// The embedded DuckDB instance is dead (ducklake-extension
				// crash under din's concurrent maintenance): every future
				// query on every connection fails. Restart NOW — a pod
				// restart heals in seconds; waiting out the failure window
				// would be an hour of decode outage per collision.
				return fmt.Errorf("embedded database invalidated; restarting to recover: %w", err)
			}
			if failures.record(false, time.Now()) {
				// Every pass has failed for the whole window — the decode loop is
				// durably broken (catalog down, attach poisoned). Return so the pod
				// restarts and re-attaches rather than retrying silently forever with
				// the pod Ready, mirroring din's maintainer backstop.
				return fmt.Errorf("materializer failing for over %s, last pass: %w", materializerMaxFailureWindow, err)
			}
			// A DuckLake FATAL (din's maintenance flushing inlined-data tables
			// out from under an in-flight read) can poison catalog state: every
			// later pass fails with "Current transaction is aborted". Two-strike
			// recovery, calibrated by the two-binary e2e: first strike recycles
			// the idle pool (heals a genuinely per-connection abort cheaply);
			// if the very next pass hits the same class, the poison is
			// instance-level (the ducklake attach itself) and NO connection can
			// heal it — restart the process, which recovers in seconds under
			// the pod supervisor instead of grinding the 1h failure window
			// with decode down.
			if r.lake != nil && r.lake.recoverPoisonedSession(err) {
				if triedSessionRecycle {
					return fmt.Errorf("catalog session poison survived a connection recycle (instance-level ducklake invalidation); restarting to recover: %w", err)
				}
				triedSessionRecycle = true
				r.log.Warn().Err(err).Msg("poisoned catalog session detected; recycled idle connections")
			}
			r.log.Error().Err(err).Msg("materializer pass failed")
		} else {
			failures.record(true, time.Now()) // any success clears the failure streak
			triedSessionRecycle = false       // a healthy pass proves the session pool recovered
			if processed > 0 {
				// Still draining. signals_latest is maintained by the daily refresh
				// (dq#55), so FlushRollup here only recomputes the events_latest rollup
				// (signal subjects are dirtied solely in backfill mode) — cheap in steady
				// state. Interval-gated so a long catch-up doesn't stall the drain
				// (backfill defers to the single catch-up flush so the drain runs
				// flat-out).
				if !r.cfg.BackfillMode {
					r.maybeFlushRollup(ctx, &lastRollup)
				}
				// Retention must keep being enforced WHILE draining (H5): a
				// saturated decoder is exactly when volume is highest, and
				// skipping the (interval-gated) prune here silently stopped
				// retention for as long as the backlog persisted.
				r.maybePrune(ctx, &lastPrune)
				// raw_types_latest reads raw_events, not the decoded tables, so it
				// is independent of decode progress — keep its interval honored
				// through a long drain like the prune (one bounded scan per interval).
				r.maybeRefreshRawTypes(ctx)
				continue // drain the backlog without waiting
			}
			// Caught up: flush the decoupled rollup for every subject touched since
			// the last flush. Subject-scoped, chunked per bucket and off the commit,
			// so it can't OOM the writer or stall decode. Interval-gated exactly like
			// the mid-drain path: at low volume the decoder is caught up on nearly
			// every poll, so an UNCONDITIONAL flush here recomputed events_latest every
			// PollInterval (15s) regardless of RollupInterval — churning ~256 tiny
			// files per flush into the 256-way-partitioned rollup tables. Honoring
			// RollupInterval here makes MATERIALIZER_ROLLUP_INTERVAL actually govern
			// the steady-state cadence (signals_latest is the daily refresh's job, so
			// this flush is a no-op for it).
			r.maybeFlushRollup(ctx, &lastRollup)
			// The daily rollup refresh (dq#55) runs only from the caught-up
			// branch: "caught up" is the settled-cursor condition its boundary
			// math assumes (everything that has arrived is committed), and it
			// keeps the O(day-partition) fold off the mid-drain path. Due at
			// most once per UTC day; a no-op otherwise.
			if err := r.lake.MaybeDailyRollupRefresh(ctx); err != nil && ctx.Err() == nil {
				r.log.Error().Err(err).Msg("daily rollup refresh failed; will retry next caught-up pass")
			}
			// Erase the hard-deleted cars din has finished with (erase.go). On
			// this goroutine because the step rewrites rows of the rollups the
			// refresh and the flush above also write (one writer each); here,
			// like the refresh, to keep it off the mid-drain path. Two meta
			// reads when nothing is due.
			r.maybeEraseDue(ctx, &eraseRetryAt)
		}
		// The decoded tables (lake.signals/events) are merged + expired by din's
		// catalog-wide maintenance (one maintenance process per catalog), so dq
		// runs none — it only enforces the optional decoded-row retention.
		r.maybePrune(ctx, &lastPrune)
		r.maybeRefreshRawTypes(ctx)
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// FlushRollup recomputes signals_latest for every subject dirtied since the last
// flush (the decoupled maintenance pass). Exposed so a one-shot driver (tests,
// backfill harness) can refresh the view after draining. Safe to call when caught
// up; a no-op when nothing is dirty.
func (r *Runner) FlushRollup(ctx context.Context) error {
	return r.lake.FlushRollup(ctx)
}

// FlushEventRollup recomputes events_latest for every subject dirtied since the last
// flush (finding #5a) — the events analogue of FlushRollup, exposed for the same
// one-shot drivers. Safe when caught up; a no-op when nothing is dirty.
func (r *Runner) FlushEventRollup(ctx context.Context) error {
	return r.lake.FlushEventRollup(ctx)
}

// flushRollup runs the decoupled rollup maintenance (both the signals_latest and
// events_latest rollups), logging (not propagating) a failure: the base tables are
// already durable and each rollup self-heals on the next flush, so a transient
// failure must not wedge the decode loop. The two rollups are independent — a
// failure of one does not skip the other.
func (r *Runner) flushRollup(ctx context.Context) {
	if err := r.lake.FlushRollup(ctx); err != nil && ctx.Err() == nil {
		rollupFlushErrorsTotal.Inc()
		r.log.Error().Err(err).Msg("signals_latest flush failed; latest/summary may be stale until the next flush")
	}
	if err := r.lake.FlushEventRollup(ctx); err != nil && ctx.Err() == nil {
		eventRollupFlushErrorsTotal.Inc()
		r.log.Error().Err(err).Msg("events_latest flush failed; event summaries may be stale until the next flush")
	}
}

// maybeFlushRollup runs flushRollup (signals + events rollups) at most once per
// RollupInterval, to bound how stale the latest/summary views get during a long
// continuous drain.
func (r *Runner) maybeFlushRollup(ctx context.Context, last *time.Time) {
	if time.Since(*last) < r.cfg.RollupInterval {
		return
	}
	*last = time.Now()
	r.flushRollup(ctx)
}

// maybeRefreshRawTypes rebuilds lake.raw_types_latest at most once per
// RawTypesInterval (dq#40), logging (not propagating) a failure: the base table
// stays durable, the read path falls back to the scan while the rollup is
// missing/empty, and the rebuild self-heals at the next interval, so a
// transient failure must not wedge the decode loop.
func (r *Runner) maybeRefreshRawTypes(ctx context.Context) {
	if err := r.lake.maybeRefreshRawTypes(ctx, r.cfg.RawTypesInterval, false); err != nil && ctx.Err() == nil {
		rawTypesRefreshErrorsTotal.Inc()
		r.log.Error().Err(err).Msg("raw_types_latest rebuild failed; type summaries serve stale (or fall back to the scan) until the next interval")
	}
}

// eraseRetryBackoff spaces erase passes after a failed one. Every step is
// redone on retry, and a failure that persists (a NATS outage, a DELETE that
// keeps racing compaction) would otherwise repeat the car's deletes, rollup
// recomputes and the whole-table raw_types_latest rebuild, plus a KV timeout,
// on every caught-up pass.
const eraseRetryBackoff = time.Minute

// maybeEraseDue applies the erasures din has finished with, logging (not
// propagating) a failure: every step is idempotent and retried after
// eraseRetryBackoff, and dq_materializer_erase_pending (DQErasureStalled)
// surfaces one that keeps failing. EraseDue counts the failures itself.
func (r *Runner) maybeEraseDue(ctx context.Context, retryAt *time.Time) {
	if time.Now().Before(*retryAt) {
		return
	}
	if n, err := r.lake.EraseDue(ctx); err != nil && ctx.Err() == nil {
		*retryAt = time.Now().Add(eraseRetryBackoff)
		r.log.Error().Err(err).Int("erased", n).Dur("retry_in", eraseRetryBackoff).
			Msg("erasure step failed; will retry at a later caught-up pass")
	}
}

// pruneInterval is how often the ducklake path enforces DecodedRetention.
const pruneInterval = time.Hour

// materializerMaxFailureWindow bounds how long the decode loop may fail every pass
// before Run returns an error so the (dedicated, single-writer) pod restarts and
// re-attaches the catalog. Long enough to ride out a transient catalog blip + the
// connection recycle, short enough that a durably-broken catalog self-heals via a
// restart instead of wedging Ready-but-not-decoding.
const materializerMaxFailureWindow = time.Hour

// failureTracker bounds how long the decode loop may fail continuously before the pod
// should restart. record reports the streak status: any success clears it; the first
// failure starts it (never trips); a failure that has persisted for at least window
// trips. Pulled out of Run so the streak/window logic is unit-testable without a clock
// or a real catalog (the failure path is otherwise only reachable via a broken catalog).
type failureTracker struct {
	first  time.Time
	window time.Duration
}

func (f *failureTracker) record(ok bool, now time.Time) (tripped bool) {
	if ok {
		f.first = time.Time{}
		return false
	}
	if f.first.IsZero() {
		f.first = now
		return false
	}
	return now.Sub(f.first) >= f.window
}

// maybePrune runs the decoded-retention prune at most once per pruneInterval
// when a retention window is configured (CHD-38). A no-op when DecodedRetention
// is zero (the default).
func (r *Runner) maybePrune(ctx context.Context, last *time.Time) {
	if r.cfg.DecodedRetention <= 0 || time.Since(*last) < pruneInterval {
		return
	}
	*last = time.Now()
	n, err := r.lake.PruneDecoded(ctx, r.cfg.DecodedRetention)
	if err != nil {
		pruneErrorsTotal.Inc()
		r.log.Error().Err(err).Msg("decoded retention prune failed")
		return
	}
	if n > 0 {
		r.log.Info().Int64("rows", n).Dur("retention", r.cfg.DecodedRetention).
			Msg("pruned decoded rows past retention")
	}
}

// RunOnce performs a single decode pass over the raw_events snapshot delta. It
// returns the number of raw events processed.
func (r *Runner) RunOnce(ctx context.Context) (int, error) {
	return r.lake.RunOnce(ctx, r)
}

// decodeEvents converts a reconstructed slice of raw events (a DuckLake
// snapshot delta over lake.raw_events) into a decodedBatch. Each event routes
// by its own Type (status→signals, events→events), and the vehicle gate applies
// per status event. Dedup is on the header uniqueness key; conversion fans out
// over Workers.
func (r *Runner) decodeEvents(ctx context.Context, events []cloudevent.RawEvent) *decodedBatch {
	dec := &decodedBatch{}
	seen := make(map[string]struct{}, len(events))
	jobs := make([]*cloudevent.RawEvent, 0, len(events))
	for i := range events {
		ev := &events[i]
		// Key() formats the time + builds a string; compute once per event.
		key := ev.Key()
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		switch ev.Type {
		case cloudevent.TypeStatus:
			if !r.isVehicleSignalMessage(ev) {
				continue
			}
		case cloudevent.TypeEvents:
		default:
			continue // not a decoded type
		}
		jobs = append(jobs, ev)
	}

	r.convertJobs(ctx, dec, jobs)
	return dec
}

// convertJobs fans model-garage conversion across jobs — the CPU-heavy step,
// stateless per event — merging the per-job signal/event rows into dec in input
// order (writers re-sort anyway). Each job routes by its own Type. The convert
// funcs never return an error (decode failures are counted into errorCount), so
// the errgroup wait is informational.
func (r *Runner) convertJobs(ctx context.Context, dec *decodedBatch, jobs []*cloudevent.RawEvent) {
	type convResult struct {
		signals        []SignalRow
		events         []EventRow
		clampedSignals []SignalRow
		clampedEvents  []EventRow
		failed         int
	}
	results := make([]convResult, len(jobs))
	conv, convCtx := errgroup.WithContext(ctx)
	conv.SetLimit(r.cfg.Workers)
	for i, raw := range jobs {
		conv.Go(func() error {
			// The materializer is the single writer: a panic in a vendor decode
			// module on one malformed payload would crash the process and then
			// crash-loop on the same row. Contain it — count a decode failure and
			// drop the row instead.
			defer func() {
				if p := recover(); p != nil {
					r.log.Error().Interface("panic", p).Str("source", raw.Source).Str("id", raw.ID).
						Msg("recovered panic during decode; skipping event")
					results[i] = convResult{failed: 1}
				}
			}()
			switch raw.Type {
			case cloudevent.TypeStatus:
				rows, clamped, failed := r.convertSignals(convCtx, raw)
				results[i] = convResult{signals: rows, clampedSignals: clamped, failed: failed}
			case cloudevent.TypeEvents:
				rows, clamped, failed := r.convertEvents(convCtx, raw)
				results[i] = convResult{events: rows, clampedEvents: clamped, failed: failed}
			}
			return nil
		})
	}
	_ = conv.Wait() // convert funcs never return error (failures are counted)
	// Pre-size to the exact decoded totals: the per-worker counts are all known here, so
	// the merge below appends into right-sized slices instead of regrowing-and-copying
	// dec.signals/dec.events across this hot per-batch loop.
	var totalSignals, totalEvents int
	for i := range results {
		totalSignals += len(results[i].signals)
		totalEvents += len(results[i].events)
	}
	dec.signals = make([]SignalRow, 0, totalSignals)
	dec.events = make([]EventRow, 0, totalEvents)
	for i := range results {
		dec.signals = append(dec.signals, results[i].signals...)
		dec.clampedSignals = append(dec.clampedSignals, results[i].clampedSignals...)
		dec.signalCount += len(results[i].signals) + len(results[i].clampedSignals)
		dec.events = append(dec.events, results[i].events...)
		dec.clampedEvents = append(dec.clampedEvents, results[i].clampedEvents...)
		dec.eventCount += len(results[i].events) + len(results[i].clampedEvents)
		dec.errorCount += results[i].failed
	}
}

// decodedBatch holds everything decoded out of one raw batch.
type decodedBatch struct {
	signals []SignalRow
	events  []EventRow
	// clampedSignals/clampedEvents carry rows whose payload timestamp the
	// partition clamp moved to the envelope time (partitionSafeTimestamp),
	// each with its raw payload timestamp (RawTimestamp). They are written
	// through antiJoinInsertClamped, which probes both the clamped and the raw
	// timestamp: the exact-timestamp probe the normal rows use cannot see a
	// pre-clamp at-rest copy of the same reading (stored under its raw garbage
	// timestamp), so a redelivery across the clamp deploy, or a
	// BackfillTimeRange over pre-clamp history, would mint a permanent
	// duplicate the read-path QUALIFY (timestamp-keyed) can never collapse.
	// Kept separate so only the tiny broken-clock population pays the second
	// probe term, and so a window can dedup its copies (dedupClampedBatch).
	clampedSignals []SignalRow
	clampedEvents  []EventRow

	signalCount int
	eventCount  int
	errorCount  int
}

// isVehicleSignalMessage mirrors dis signalconvert: only ERC-721 vehicle
// subjects on the configured chain decode to signals, along with did:dimo
// vehicles, which din admits only from a source holding a write grant for
// them. Disabled when no vehicle contract is configured.
func (r *Runner) isVehicleSignalMessage(rawEvent *cloudevent.RawEvent) bool {
	if r.cfg.VehicleNFTAddress == (common.Address{}) {
		return true
	}
	if strings.HasPrefix(rawEvent.Subject, "did:dimo:") {
		return true
	}
	did, err := cloudevent.DecodeERC721DID(rawEvent.Subject)
	if err != nil {
		return false
	}
	return did.ChainID == r.cfg.ChainID && did.ContractAddress.Cmp(r.cfg.VehicleNFTAddress) == 0
}
