package duck

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/DIMO-Network/dq/internal/graph/model"
	"github.com/DIMO-Network/dq/internal/latestkv"
	"github.com/rs/zerolog"
)

// Queries answers the signal/latest/summary/event queries served by the query
// layer from the DuckLake catalog tables (lake.signals / lake.events) attached
// on the service. Latest/summary are computed from the base table (or the
// signals_latest rollup).
//
// This is the query surface over the DuckLake catalog. Segment detection and
// cloudevent queries are out of scope.
type Queries struct {
	svc *Service
	// eventsRollupReady caches that lake.events_latest exists, so GetEventSummaries
	// serves from the rollup (finding #5a). Until it does — a fresh catalog, or a
	// rollout where a query pod started before the materializer created the table —
	// summaries fall back to the full lake.events scan. The transition is one-way
	// (false→true) and self-healing: re-checked each call while false, so once the
	// materializer's ensureSchema creates the table the read path picks it up. Unlike
	// signals_latest (long-established), events_latest is a NEW table, so this guard
	// prevents a rollout-ordering error before it exists.
	eventsRollupReady atomic.Bool
	// sourceFilterLookback floors the source-filtered latest/summary fallbacks
	// (scale review R3 #9). A filter{source} bypasses the signals_latest rollup —
	// the rollup folds sources by construction (SR-5) — and previously fell back
	// to an ENTIRE-history deduped base scan, so the cheapest, most-polled
	// metadata endpoints (latest, availableSignals, dataSummary) became a
	// client-triggered full scan just by adding the filter. The floor bounds
	// that scan to [now-lookback, ∞): source-filtered METADATA reflects the
	// lookback window, which answers "what does this connection provide" for
	// any active vehicle; full-history reads remain available through the
	// explicitly-windowed signal/event range queries. 0 disables the floor.
	sourceFilterLookback time.Duration

	// kvStore/kvMode/kvLog wire the NATS KV signals-latest cache into
	// GetLatestSignals (WithLatestKV; kv_latest.go). nil/off = DuckLake only.
	kvStore *latestkv.Store
	kvMode  KVReadMode
	kvLog   zerolog.Logger

	// kvCoverage/kvNegMode gate answering a cache MISS as an authoritative "no
	// data" instead of falling back to the rollup (WithLatestKVNegative; dq#42).
	// A nil watcher or mode off keeps every miss on the DuckLake fallback.
	kvCoverage *latestkv.CoverageWatcher
	kvNegMode  KVNegativeMode

	// kvExtMode extends KV serving to allLatest and availableSignals (dq#55
	// step 3; WithLatestKVExtended). Independent of kvMode so the new paths get
	// their own off → shadow → serve rollout ladder without touching the
	// already-proven signalsLatest serving.
	kvExtMode KVReadMode

	// dailyServing marks that lake.signals_latest is maintained by the DAILY
	// watermarked refresh (dq#55 step 4) rather than the per-pass fold, so
	// summaries must union the rollup with the signals tail since the watermark
	// to stay exact (WithDailyServingRollup; lake_rollup_union.go). The cached
	// watermark refreshes on a short TTL — it changes once per UTC day.
	dailyServing bool
	wmMu         sync.Mutex
	wmVal        time.Time
	wmAt         time.Time
}

// DefaultSourceFilterLookback bounds source-filtered latest/summary fallbacks
// to the trailing 90 days unless configured otherwise (see the field doc).
const DefaultSourceFilterLookback = 90 * 24 * time.Hour

// NewLakeQueries creates a query layer that reads the DuckLake catalog tables
// (lake.signals / lake.events) attached on svc.
func NewLakeQueries(svc *Service) *Queries {
	return &Queries{svc: svc, sourceFilterLookback: DefaultSourceFilterLookback}
}

// WithSourceFilterLookback overrides the source-filtered fallback floor;
// 0 disables it (full-history scans, the pre-R3#9 behavior).
func (q *Queries) WithSourceFilterLookback(d time.Duration) *Queries {
	q.sourceFilterLookback = d
	return q
}

// sourceLookbackCond renders the fallback floor as a WHERE conjunct
// ("" when disabled). Inlined as a literal (tsMicroLiteral) so the planner
// prunes day-partitions with it.
func (q *Queries) sourceLookbackCond() string {
	if q.sourceFilterLookback <= 0 {
		return ""
	}
	return "timestamp >= " + tsMicroLiteral(time.Now().UTC().Add(-q.sourceFilterLookback))
}

// eventsRollupAvailable reports whether lake.events_latest exists, caching a
// positive result so the metadata check runs only until the materializer has
// created the table (see the eventsRollupReady field doc).
func (q *Queries) eventsRollupAvailable(ctx context.Context) bool {
	if q.eventsRollupReady.Load() {
		return true
	}
	var n int
	if err := q.svc.db.QueryRowContext(ctx,
		`SELECT count(*) FROM duckdb_tables() WHERE database_name = 'lake' AND table_name = 'events_latest'`).
		Scan(&n); err != nil || n == 0 {
		return false
	}
	q.eventsRollupReady.Store(true)
	return true
}

// LakeEventsDeduped is the canonical DuckLake decoded-event source for one
// subject: lake.events pruned to the subject's hash-bucket partition and with
// at-rest duplicate rows collapsed to one. The materializer's INSERT
// anti-join keys on (subject_bucket, cloud_event_id, name, timestamp), so two
// distinct cloud_event_ids that decode to the same logical event both survive —
// reading the bare table over-counts events, so duplicates are collapsed
// on (subject, timestamp, name, source). Dedup on
// that same key here (lowest cloud_event_id wins, deterministically) restores
// correct counts (SR review #3; the events analogue of LakeSignalsDeduped / CHD-2).
//
// The subject_bucket predicate lives INSIDE the subquery for the same reason
// as LakeSignalsDeduped (B1, see lake_latest.go): DuckDB only pushes filters
// on the window's PARTITION BY columns below the WINDOW operator, and
// subject_bucket is not one — outside, it never reaches the scan and pruning
// dies. subject_bucket is a pure function of subject (a dedup key column), so
// it is constant per dedup partition and cannot change which row wins.
// Exported so tests/ducklake_partition_test.go can EXPLAIN-pin the pushdown.
func LakeEventsDeduped(subject string) string {
	return `(SELECT * FROM lake.events WHERE ` + subjectBucketPredicate("", subject) + ` ` +
		`QUALIFY ROW_NUMBER() OVER (PARTITION BY subject, timestamp, name, source ORDER BY cloud_event_id) = 1)`
}

// tsMicroLiteral formats a time.Time as a DuckDB TIMESTAMP literal with
// microsecond precision. Timestamps are inlined instead of bound, so sub-second
// precision can never be lost in binding.
func tsMicroLiteral(t time.Time) string {
	return fmt.Sprintf("make_timestamp(%d)", t.UnixMicro())
}

// epochLiteral is the zero timestamp, used as the default value
// for max() over empty sets. The repository layer treats the Unix
// epoch as "no data".
const epochLiteral = "make_timestamp(0)"

// andCond renders cond as a trailing " AND cond" conjunct, or "" when empty —
// for appending optional predicates to an existing WHERE.
func andCond(cond string) string {
	if cond == "" {
		return ""
	}
	return " AND " + cond
}

// placeholders renders n comma-separated '?' bind markers.
func placeholders(n int) string {
	if n == 0 {
		return ""
	}
	return strings.Repeat("?, ", n-1) + "?"
}

// signalSourceCond builds the source-column predicate: an ethr DID source
// filter is reduced to its contract address hex before matching the source
// column.
func signalSourceCond(col string, filter *model.SignalFilter) (string, []any) {
	if filter == nil || filter.Source == nil {
		return "", nil
	}
	source := *filter.Source
	if did, err := cloudevent.DecodeEthrDID(source); err == nil {
		source = did.ContractAddress.Hex()
	}
	return col + " = ?", []any{source}
}

// floatFilterSQL builds a float value filter: leaf conditions are AND-joined,
// and Or clauses are OR-ed against that AND-ed base (operator precedence),
// matching stringFilterSQL / stringArrayFilterSQL: (base1 AND base2) OR (or1) OR (or2).
func floatFilterSQL(col string, fil *model.SignalFloatFilter) (string, []any) {
	if fil == nil {
		return "", nil
	}
	var conds []string
	var args []any
	if fil.Eq != nil {
		conds, args = append(conds, col+" = ?"), append(args, *fil.Eq)
	}
	if fil.Neq != nil {
		conds, args = append(conds, col+" != ?"), append(args, *fil.Neq)
	}
	if fil.Gt != nil {
		conds, args = append(conds, col+" > ?"), append(args, *fil.Gt)
	}
	if fil.Lt != nil {
		conds, args = append(conds, col+" < ?"), append(args, *fil.Lt)
	}
	if fil.Gte != nil {
		conds, args = append(conds, col+" >= ?"), append(args, *fil.Gte)
	}
	if fil.Lte != nil {
		conds, args = append(conds, col+" <= ?"), append(args, *fil.Lte)
	}
	if len(fil.NotIn) != 0 {
		conds = append(conds, col+" NOT IN ("+placeholders(len(fil.NotIn))+")")
		for _, v := range fil.NotIn {
			args = append(args, v)
		}
	}
	if len(fil.In) != 0 {
		conds = append(conds, col+" IN ("+placeholders(len(fil.In))+")")
		for _, v := range fil.In {
			args = append(args, v)
		}
	}

	var orParts []string
	for _, cond := range fil.Or {
		s, a := floatFilterSQL(col, cond)
		if s != "" {
			orParts = append(orParts, "("+s+")")
			args = append(args, a...)
		}
	}
	if len(orParts) == 0 {
		return strings.Join(conds, " AND "), args
	}
	parts := make([]string, 0, 1+len(orParts))
	if len(conds) != 0 {
		parts = append(parts, strings.Join(conds, " AND "))
	}
	parts = append(parts, orParts...)
	return "(" + strings.Join(parts, " OR ") + ")", args
}

// stringFilterSQL builds a string value filter. Leaf conditions are AND-joined;
// Or clauses are OR-ed against that AND-ed base (operator
// precedence): (base1 AND base2 OR (or1) OR (or2)).
func stringFilterSQL(col string, fil *model.StringValueFilter) (string, []any) {
	if fil == nil {
		return "", nil
	}
	var conds []string
	var args []any
	if fil.Eq != nil {
		conds, args = append(conds, col+" = ?"), append(args, *fil.Eq)
	}
	if fil.Neq != nil {
		conds, args = append(conds, col+" != ?"), append(args, *fil.Neq)
	}
	// len() != 0, not != nil: a non-nil empty slice (gqlgen yields one for
	// `in: []`) would render "col IN ()", a DuckDB parser error. Matches
	// floatFilterSQL / stringArrayFilterSQL.
	if len(fil.NotIn) != 0 {
		conds = append(conds, col+" NOT IN ("+placeholders(len(fil.NotIn))+")")
		for _, v := range fil.NotIn {
			args = append(args, v)
		}
	}
	if len(fil.In) != 0 {
		conds = append(conds, col+" IN ("+placeholders(len(fil.In))+")")
		for _, v := range fil.In {
			args = append(args, v)
		}
	}
	if fil.StartsWith != nil {
		// DuckDB LIKE has no default escape character, so declare one.
		conds = append(conds, col+` LIKE ? ESCAPE '\'`)
		args = append(args, escapeLikePrefix(*fil.StartsWith))
	}

	var orParts []string
	for _, cond := range fil.Or {
		s, a := stringFilterSQL(col, cond)
		if s != "" {
			orParts = append(orParts, "("+s+")")
			args = append(args, a...)
		}
	}
	if len(orParts) == 0 {
		return strings.Join(conds, " AND "), args
	}
	parts := make([]string, 0, 1+len(orParts))
	if len(conds) != 0 {
		parts = append(parts, strings.Join(conds, " AND "))
	}
	parts = append(parts, orParts...)
	return "(" + strings.Join(parts, " OR ") + ")", args
}

// stringArrayFilterSQL builds a string-array filter using DuckDB's
// list_has_any/list_has_all for any/all overlap. Or
// handling matches stringFilterSQL.
func stringArrayFilterSQL(col string, fil *model.StringArrayFilter) (string, []any) {
	if fil == nil {
		return "", nil
	}
	var conds []string
	var args []any
	listCond := func(fn, prefix string, vals []string) {
		conds = append(conds, prefix+fn+"("+col+", ["+placeholders(len(vals))+"])")
		for _, v := range vals {
			args = append(args, v)
		}
	}
	if len(fil.ContainsAny) != 0 {
		listCond("list_has_any", "", fil.ContainsAny)
	}
	if len(fil.ContainsAll) != 0 {
		listCond("list_has_all", "", fil.ContainsAll)
	}
	if len(fil.NotContainsAny) != 0 {
		listCond("list_has_any", "NOT ", fil.NotContainsAny)
	}
	if len(fil.NotContainsAll) != 0 {
		listCond("list_has_all", "NOT ", fil.NotContainsAll)
	}

	var orParts []string
	for _, cond := range fil.Or {
		s, a := stringArrayFilterSQL(col, cond)
		if s != "" {
			orParts = append(orParts, "("+s+")")
			args = append(args, a...)
		}
	}
	if len(orParts) == 0 {
		return strings.Join(conds, " AND "), args
	}
	parts := make([]string, 0, 1+len(orParts))
	if len(conds) != 0 {
		parts = append(parts, strings.Join(conds, " AND "))
	}
	parts = append(parts, orParts...)
	return "(" + strings.Join(parts, " OR ") + ")", args
}

// escapeLikePrefix escapes LIKE metacharacters in a prefix and appends '%'.
func escapeLikePrefix(prefix string) string {
	s := strings.ReplaceAll(prefix, `\`, `\\`)
	s = strings.ReplaceAll(s, `%`, `\%`)
	s = strings.ReplaceAll(s, `_`, `\_`)
	return s + "%"
}
