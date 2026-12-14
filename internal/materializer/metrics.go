package materializer

import (
	"sync"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/prometheus/client_golang/prometheus"
)

// Decode-lag and throughput metrics. Lag is the SLO that matters at scale:
// the age of the oldest raw event the decoder has not consumed yet.
//
// NOT promauto: this package is imported by every dq binary (internal/app),
// but only processes that actually construct a materializer may export
// dq_materializer_* series. A query-fleet pod exporting the cursor/head
// gauges as 0 defeats the absent()-based DQMaterializerDown alert (the gauge
// is never absent while any query pod is up) and drags the
// dq:pipeline_snapshot_backlog record to 0−0 during a real materializer
// outage (H2). Registration happens in registerMetrics, called from the
// materializer constructors only.
var (
	// lagSeconds is PRODUCER lateness, not decode position: it is now − min(event
	// time) over the batch, so ONE straggler dictates the value for the whole
	// batch. On a fleet with a few hourly-reporting devices it sits in the hours
	// all day while decode is seconds behind (measured 2026-07-28: 97.7% of rows
	// arrive within 5 min, 0.8% are 1–6h old and come from 4 of 41 subjects).
	// Alert on commitLagSeconds instead; read this one as data freshness, and
	// eventAgeSeconds for the distribution it collapses.
	lagSeconds = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "dq_materializer_lag_seconds",
		Help: "Producer lateness: now - the OLDEST event time in the last decoded batch (a min, so one straggler sets it). Not decode position — see dq_materializer_commit_lag_seconds.",
	}, []string{"type"})
	// commitLagSeconds is the honest decode-position lag: how long the oldest
	// snapshot the decoder has NOT consumed has been sitting in the catalog. It
	// runs on the same clock as LAKE_SNAPSHOT_RETENTION, so it is the quantity a
	// decode-lag alert must compare against retention.
	commitLagSeconds = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "dq_materializer_commit_lag_seconds",
		Help: "Age of the oldest un-decoded DuckLake snapshot (now - its catalog commit time). Zero when caught up. This is decode position; compare against LAKE_SNAPSHOT_RETENTION.",
	})
	// eventAgeSeconds is the distribution lagSeconds collapses to its minimum:
	// per-event producer lateness at decode. Buckets run to the 72h retention
	// horizon so a genuinely stale backfill is distinguishable from the normal
	// sub-5-minute mass.
	eventAgeSeconds = prometheus.NewHistogram(prometheus.HistogramOpts{
		Name:    "dq_materializer_event_age_seconds",
		Help:    "Age of each raw event at decode (now - producer event time). The distribution behind dq_materializer_lag_seconds, which reports only the batch minimum.",
		Buckets: []float64{1, 5, 15, 60, 300, 900, 3600, 6 * 3600, 24 * 3600, 72 * 3600},
	})
	batchesTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "dq_materializer_batches_total",
		Help: "Raw batches committed to the DuckLake catalog.",
	}, []string{"type"})
	rowsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "dq_materializer_rows_total",
		Help: "Decoded rows written, by table.",
	}, []string{"table"})
	errorsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "dq_materializer_errors_total",
		Help: "Conversion failures and undecodable raw events (rows are salvaged where possible).",
	})
	// pruneErrorsTotal makes a silently-failing decoded-retention prune alertable
	// instead of only logged (SR-14).
	pruneErrorsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "dq_materializer_prune_errors_total",
		Help: "Decoded-retention prune passes that failed.",
	})
	// passErrorsTotal makes a wedged decode loop alertable. A RunOnce spinning on the
	// same readDelta/commit/CAS error increments this every pass while the cursor and
	// lag gauges stay flat (cursorSnapshotID is re-published unchanged, lag isn't
	// touched on the error path) — so the Down (absent-gauge) and Stalled (lag>0)
	// alerts miss it. Alert on a sustained increase here instead.
	passErrorsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "dq_materializer_pass_errors_total",
		Help: "RunOnce passes that returned an error (readDelta/commit/CAS); a sustained increase means the decode loop is wedged.",
	})
	// rollupRebuildRunning is 1 while an O(history) full-base rollup rebuild
	// (LAKE_REBUILD_ROLLUP_ON_BOOT, a dirty-set overflow escalation, or the
	// daily rollup's seed/reseed under MATERIALIZER_DAILY_ROLLUP_MODE=on) runs on
	// the decode goroutine (R3 #20). Decode lag grows for the rebuild's
	// duration; this gauge lets dashboards/alerts distinguish "rebuilding"
	// from "wedged" and page on unexpectedly long rebuilds.
	rollupRebuildRunning = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "dq_materializer_rollup_rebuild_running",
		Help: "1 while a full-base rollup rebuild is running on the decode goroutine.",
	})
	// rollupRefreshSeconds tracks the cost of the decoupled signals_latest
	// maintenance pass (FlushRollup): a bucket-partitioned recompute of every
	// subject_bucket dirtied since the last flush, run OFF the decode commit. This
	// gauge makes its growth with history visible (the SR-1 incremental-merge
	// follow-up would make it O(batch)).
	rollupRefreshSeconds = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "dq_materializer_rollup_refresh_seconds",
		Help: "Wall-clock of the most recent signals_latest rollup flush (bucket-partitioned recompute of dirty buckets).",
	})
	// rollupFlushErrorsTotal counts decoupled signals_latest flush failures. The
	// base tables stay durable and the rollup self-heals on the next flush, so a
	// flush failure is non-fatal — but a sustained increase means latest/summary
	// reads are going stale; alert on it.
	rollupFlushErrorsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "dq_materializer_rollup_flush_errors_total",
		Help: "signals_latest flush passes that failed; a sustained increase means the latest/summary view is stale.",
	})
	// eventRollupRefreshSeconds / eventRollupFlushErrorsTotal mirror the signals
	// rollup gauges for the events_latest rollup (finding #5a).
	eventRollupRefreshSeconds = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "dq_materializer_event_rollup_refresh_seconds",
		Help: "Wall-clock of the most recent events_latest rollup flush (subject-scoped recompute of dirty subjects).",
	})
	eventRollupFlushErrorsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "dq_materializer_event_rollup_flush_errors_total",
		Help: "events_latest flush passes that failed; a sustained increase means the event-summary view is stale.",
	})
	// rawTypesRefreshSeconds / rawTypesRefreshErrorsTotal cover the interval full
	// rebuild of lake.raw_types_latest (dq#40; raw_types.go). The rebuild is one
	// whole-table pass over raw_events (~4.5 s in production), so the gauge is
	// also a proxy for that table's file count; sustained errors mean
	// availableCloudEventTypes is serving stale (or falling back to the scan).
	rawTypesRefreshSeconds = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "dq_materializer_raw_types_refresh_seconds",
		Help: "Wall-clock of the most recent raw_types_latest full rebuild (one whole-table pass over lake.raw_events).",
	})
	rawTypesRefreshErrorsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "dq_materializer_raw_types_refresh_errors_total",
		Help: "raw_types_latest rebuild passes that failed; a sustained increase means the type-summary rollup is stale.",
	})
	cursorResetsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "dq_materializer_cursor_resets_total",
		Help: "DuckLake snapshot cursor resets after the consumer lagged past LAKE_SNAPSHOT_RETENTION (expired change feed). Each reset skips an un-decoded gap — alert on any increase.",
	})
	// cursorSnapshotID / headSnapshotID expose the DuckLake decode position so
	// head - cursor is the snapshot backlog at a glance (CHD-12).
	cursorSnapshotID = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "dq_materializer_cursor_snapshot_id",
		Help: "DuckLake snapshot id the decoder has processed up to (lake.ingest_progress cursor).",
	})
	headSnapshotID = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "dq_materializer_head_snapshot_id",
		// Catalog-global max snapshot id — it includes this decoder's own
		// signals/events/rollup writes and din's maintenance snapshots, so
		// head - cursor is NOT the raw_events backlog and stays non-zero even when
		// fully caught up. Use dq_materializer_lag_seconds for decode lag.
		Help: "Latest catalog snapshot id (NOT a backlog gauge; see dq_materializer_lag_seconds).",
	})
	cursorResetGap = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "dq_materializer_last_cursor_reset_gap_snapshots",
		Help: "Snapshot span skipped by the most recent cursor reset (to - from). Non-zero means un-decoded data was permanently skipped — backfill the range.",
	})
	// blobMissingTotal counts raw_events rows whose externalized payload is
	// permanently gone (S3 NoSuchKey/404). Such a row is skipped so it can't wedge
	// the whole delta; alert on any increase — it means decoded data was dropped.
	blobMissingTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "dq_materializer_blob_missing_total",
		Help: "raw_events rows skipped because their externalized blob payload was permanently missing (S3 404).",
	})
	// blobPoisonTotal counts raw_events rows skipped because their externalized
	// payload is a DETERMINISTIC poison pill — one that would abort and retry the
	// same delta forever, wedging the whole fleet's decode (S6/S7). reason:
	// "oversize" (blob exceeds eventrepo max size), "decrypt" (wrong key / corrupt
	// / truncated), or "sealed_no_key" (sealed blob but no BLOB_ENCRYPTION_KEY set).
	// Transient S3 errors still abort the pass for retry — only deterministic
	// failures are classified here. Alert on any increase: decoded data was dropped.
	blobPoisonTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "dq_materializer_blob_poison_total",
		Help: "raw_events rows skipped because their externalized blob payload is a deterministic poison pill (oversize/decrypt/sealed_no_key).",
	}, []string{"reason"})
	// phaseSeconds breaks one decode pass into its phases so a throughput
	// investigation can see where the wall-clock goes (2026-07-24: the drain ran
	// at ~0.3x realtime with CPU and memory both idle — the bottleneck was
	// invisible without this). Phases:
	//   read_delta    — the change-feed SQL + row scan, INCLUDING resolve_blobs
	//                   (blob resolution happens inside the scan helper);
	//                   subtract resolve_blobs for the pure catalog/scan cost
	//   resolve_blobs — S3 GETs for externalized payloads (16-way concurrent)
	//   decode        — model-garage conversion fan-out (CPU)
	//   write_window  — one intermediate window's DuckLake txn (temp parquet,
	//                   anti-join INSERT, late-subject marking, KV publish)
	//   commit        — the final window's txn incl. the cursor CAS
	phaseSeconds = prometheus.NewHistogramVec(prometheus.HistogramOpts{
		Name:    "dq_materializer_phase_seconds",
		Help:    "Wall-clock of one decode-pass phase call (see code for phase meanings; read_delta includes resolve_blobs).",
		Buckets: prometheus.ExponentialBuckets(0.01, 2, 16), // 10ms..~5.5m
	}, []string{"phase"})
	// Daily rollup refresh metrics (dq#55; daily_rollup.go). The watermark gauge
	// is the liveness signal: it must advance once per UTC day — alert on it
	// falling more than ~2 days behind now.
	dailyRollupRefreshSeconds = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "dq_materializer_daily_rollup_refresh_seconds",
		Help: "Wall-clock of the most recent daily signals_latest refresh (seed or fold + late-set recompute).",
	})
	dailyRollupRefreshTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "dq_materializer_daily_rollup_refresh_total",
		Help: "Daily rollup refresh passes by result (ok|error).",
	}, []string{"result"})
	dailyRollupWatermark = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "dq_materializer_daily_rollup_watermark_timestamp_seconds",
		Help: "The daily rollup watermark (UTC-midnight boundary the daily table is exact through), as a unix timestamp. Advances once per day; alert if it falls >2 days behind.",
	})
	dailyRollupLateSubjects = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "dq_materializer_daily_rollup_late_subjects",
		Help: "Late-arrival subjects (rows stamped before the watermark) recomputed by the most recent daily refresh.",
	})
	// dailyRollupSideRows is the rollup-cardinality probe (one row per
	// (subject,name) is the contract; dup_* > 0 on the live side means
	// serving-visible duplicate rows — see observeRollupCardinality).
	dailyRollupSideRows = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "dq_materializer_daily_rollup_table_rows",
		Help: "lake.signals_latest cardinality by kind (keys|rows|dup_keys|dup_rows), measured at boot and at each daily refresh; side is always \"live\" (the shadow side retired with dq#55 step 5). rows > keys means visible duplicate rows.",
	}, []string{"side", "kind"})
	// progressReportErrorsTotal counts failures writing dq's snapshot floor to
	// meta.din_consumer_progress. Decode keeps succeeding (a separate txn) so dq's own
	// lag/cursor gauges stay healthy — without this counter the only signal is din's
	// DinConsumerStale ~1h later, which misattributes the cause to a dropped consumer.
	progressReportErrorsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "dq_materializer_progress_report_errors_total",
		Help: "Failures writing the consumer-progress floor; din's snapshot expiry stops advancing for dq.",
	})
	// Erasure of hard-deleted cars (erase.go). pending is set by every erase
	// step (caught-up passes only) and should drain within a pass or two of din
	// stamping lake_done_at; DQErasureStalled fires when it does not.
	erasuresTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "dq_materializer_erasures_total",
		Help: "Hard-deleted cars whose decoded rows, rollups and latest-KV entry dq erased and recorded in meta.dq_erasures.",
	})
	eraseErrorsTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Name: "dq_materializer_erase_errors_total",
		Help: "Failed erasure attempts, retried after a minute (caught-up passes only): a DELETE, a recount that found rows a DELETE left behind, a rollup recompute or a rollup check that found erased-era/duplicate rows, the KV rebuild, or the meta.dq_erasures write.",
	})
	erasePending = prometheus.NewGauge(prometheus.GaugeOpts{
		Name: "dq_materializer_erase_pending",
		Help: "meta.din_erasures rows with lake_done_at set and no matching meta.dq_erasures row, as of the last erase step.",
	})
)

// registerMetricsOnce guards registerMetrics: New and NewDuckLakeMaterializer
// both call it, and tests construct many runners per process.
var registerMetricsOnce sync.Once

// registerMetrics exports the dq_materializer_* set with the default registry.
// Called from the materializer constructors (New, NewDuckLakeMaterializer) so
// only processes that actually run a materializer expose the series — see the
// package var block for why query-fleet pods must not (H2).
func registerMetrics() {
	registerMetricsOnce.Do(func() {
		prometheus.MustRegister(
			lagSeconds, commitLagSeconds, eventAgeSeconds, batchesTotal, rowsTotal, errorsTotal,
			pruneErrorsTotal, passErrorsTotal, rollupRefreshSeconds,
			rollupFlushErrorsTotal, eventRollupRefreshSeconds, eventRollupFlushErrorsTotal,
			rawTypesRefreshSeconds, rawTypesRefreshErrorsTotal,
			cursorResetsTotal, cursorSnapshotID,
			headSnapshotID, cursorResetGap, blobMissingTotal, blobPoisonTotal,
			phaseSeconds, progressReportErrorsTotal, rollupRebuildRunning,
			dailyRollupRefreshSeconds, dailyRollupRefreshTotal, dailyRollupWatermark,
			dailyRollupLateSubjects, dailyRollupSideRows,
			erasuresTotal, eraseErrorsTotal, erasePending,
		)
	})
}

// lakeMetricType is the single value of the "type" label on the materializer
// lag/batch metrics. The materializer commits mixed cloudevent types per snapshot,
// so all series report under this one label. (This is a Prometheus/alert wire
// contract — don't rename the value.)
const lakeMetricType = "ducklake"

// observeLakeLag sets the producer-lateness gauge from the oldest un-decoded event
// in a DuckLake snapshot delta (now - min(event time)); zero when caught up.
// Being a min, it reports the single worst straggler in the batch — see the
// lagSeconds doc for why alerts must not key off it.
func observeLakeLag(events []cloudevent.RawEvent) {
	var oldest time.Time
	for i := range events {
		ts := events[i].Time
		if !ts.IsZero() && (oldest.IsZero() || ts.Before(oldest)) {
			oldest = ts
		}
	}
	observeLakeLagAt(oldest)
}

// observeLakeLagAt sets the decode-lag gauge from the already-computed oldest pending
// event time (the windowed decode path tracks the running min as it pages, so it never
// needs the whole delta resident just to measure lag). A zero time means caught up.
func observeLakeLagAt(oldest time.Time) {
	if oldest.IsZero() {
		lagSeconds.WithLabelValues(lakeMetricType).Set(0)
		return
	}
	lagSeconds.WithLabelValues(lakeMetricType).Set(time.Since(oldest).Seconds())
}

// observeEventAge records one raw event's producer lateness at decode. Called per
// row as the windowed decode pages, next to the running min that feeds lagSeconds —
// this is the distribution that min throws away. Zero timestamps (a producer that
// never set one) are skipped rather than recorded as a 56-year-old event.
func observeEventAge(ts time.Time) {
	observeEventAgeAt(time.Now(), ts)
}

// observeEventAgeAt is observeEventAge against a caller-supplied "now", so a decode
// window can take one clock reading for the whole batch instead of one per row (the
// clock read is about half the cost of the observation).
func observeEventAgeAt(now, ts time.Time) {
	if ts.IsZero() {
		return
	}
	eventAgeSeconds.Observe(now.Sub(ts).Seconds())
}

// observeCommitLag sets the decode-position gauge from the catalog commit time of
// the oldest snapshot the decoder has not consumed. A zero time means caught up:
// there is no un-decoded snapshot, so the lag is zero by definition.
func observeCommitLag(oldestPending time.Time) {
	if oldestPending.IsZero() {
		commitLagSeconds.Set(0)
		return
	}
	commitLagSeconds.Set(time.Since(oldestPending).Seconds())
}

// rebuildDepth makes trackRollupRebuild reentrant: the boot path wraps the
// signals+events rebuilds in ONE outer span (so the gauge cannot dip to 0
// between them and reset the DQMaterializerRebuildLong `for:` timer), while
// each Recompute* also self-wraps for its other callers. The gauge reports
// 1 whenever any rebuild span is open.
var (
	rebuildDepth   int64
	rebuildDepthMu sync.Mutex
)

// trackRollupRebuild wraps a full-base rollup rebuild with the
// rebuild-running gauge (R3 #20), guaranteeing the gauge drops back to 0 on
// any exit path so a failed rebuild can never leave a stuck 1. Reentrant —
// see rebuildDepth.
func trackRollupRebuild(fn func() error) error {
	defer beginRollupRebuild()()
	return fn()
}

// beginRollupRebuild opens one rebuild span and returns the func that closes
// it, for a caller that defers the close (`defer beginRollupRebuild()()`)
// rather than wrapping a closure. Same reentrancy as trackRollupRebuild.
func beginRollupRebuild() (end func()) {
	rebuildDepthMu.Lock()
	rebuildDepth++
	rollupRebuildRunning.Set(1)
	rebuildDepthMu.Unlock()
	return func() {
		rebuildDepthMu.Lock()
		rebuildDepth--
		if rebuildDepth == 0 {
			rollupRebuildRunning.Set(0)
		}
		rebuildDepthMu.Unlock()
	}
}

// TrackRollupRebuild is the exported reentrant wrapper for callers outside
// the package (the boot path wraps both rebuilds in one span).
func TrackRollupRebuild(fn func() error) error { return trackRollupRebuild(fn) }
