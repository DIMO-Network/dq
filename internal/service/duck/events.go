package duck

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"

	"github.com/DIMO-Network/dq/internal/graph/model"
	"github.com/DIMO-Network/dq/internal/service/qtypes"
	"github.com/DIMO-Network/model-garage/pkg/vss"
)

// Event query row bounds (scale review R3 #4). GetEvents was the one
// materializing read with no LIMIT: a from=2020 window on a high-rate event
// producer sorted + window-deduped millions of rows inside DuckDB (the QUALIFY
// dedup blocks Top-N pushdown), pinned 1 of the 6 pooled connections for the
// whole scan, then landed the full set on the Go heap in one unary response.
// The API takes a limit in [1, MaxEventQueryLimit] and rejects anything else
// (repositories.validateEventLimit); omitted means DefaultEventQueryLimit.
// Newest rows win under the cap, in a total order (eventOrderBy), so a
// truncated caller pages with the recipe in schema/events.graphqls.
const (
	DefaultEventQueryLimit = 1000
	MaxEventQueryLimit     = 10000
)

// eventOrderBy is GetEvents' row order: newest first, then a tiebreak on the
// columns that identify an event at one instant. LakeEventsDeduped keeps one
// row per (subject, timestamp, name, source), so the order is total; the
// cloud_event_id term only makes that explicit. A deterministic order is what
// makes "next `to` = oldest returned timestamp + 1µs, skip what you have" lose
// nothing when a page ends inside a tie.
const eventOrderBy = "timestamp DESC, name, source, cloud_event_id"

// GetEvents returns up to limit events for a subject in [from, to), in
// eventOrderBy order, over the deduped decoded events in the DuckLake catalog
// (lake.events). The API validates limit; for internal callers limit<=0
// applies DefaultEventQueryLimit, so the query is never unbounded.
func (q *Queries) GetEvents(ctx context.Context, subject string, from, to time.Time, filter *model.EventFilter, limit int) ([]*vss.Event, error) {
	defer observeLakeRead("events", time.Now())
	events := []*vss.Event{}
	if limit <= 0 {
		limit = DefaultEventQueryLimit
	}

	conds := []string{
		// subject_bucket pruning lives inside LakeEventsDeduped (B1).
		"subject = ?",
		"timestamp >= " + tsMicroLiteral(from),
		"timestamp < " + tsMicroLiteral(to),
	}
	args := []any{subject}
	conds, args = appendEventFilterConds(conds, args, filter)

	// tags is a parquet list; serialize to JSON in SQL so it round-trips
	// through database/sql as a plain string. The subject_bucket prune inside
	// LakeEventsDeduped bounds the scan to one vehicle; the LIMIT bounds the
	// materialized result (R3 #4).
	stmt := "SELECT name, source, timestamp, duration_ns, metadata, CAST(to_json(tags) AS VARCHAR) FROM " + LakeEventsDeduped(subject) +
		" WHERE " + strings.Join(conds, " AND ") + " ORDER BY " + eventOrderBy + " LIMIT " + fmt.Sprintf("%d", limit)

	rows, err := q.svc.queryLake(ctx, "events", stmt, args...)
	if err != nil {
		return nil, fmt.Errorf("failed querying duckdb for events: %w", err)
	}
	defer rows.Close() //nolint:errcheck
	for rows.Next() {
		var event vss.Event
		var ts time.Time
		var tagsJSON string
		err := rows.Scan(&event.Data.Name, &event.Source, &ts, &event.Data.DurationNs, &event.Data.Metadata, &tagsJSON)
		if err != nil {
			return nil, fmt.Errorf("failed scanning duckdb event row: %w", err)
		}
		event.Data.Timestamp = ts.UTC()
		if err := json.Unmarshal([]byte(tagsJSON), &event.Tags); err != nil {
			return nil, fmt.Errorf("failed decoding event tags %q: %w", tagsJSON, err)
		}
		events = append(events, &event)
	}
	if rows.Err() != nil {
		return nil, fmt.Errorf("duckdb event row error: %w", rows.Err())
	}
	return events, nil
}

// GetEventCounts returns event counts by name for a subject in [from, to).
// If eventNames is non-empty only those names are counted.
func (q *Queries) GetEventCounts(ctx context.Context, subject string, from, to time.Time, eventNames []string) ([]*qtypes.EventCount, error) {
	defer observeLakeRead("eventCounts", time.Now())
	var result []*qtypes.EventCount

	conds := []string{
		// subject_bucket pruning lives inside LakeEventsDeduped (B1).
		"subject = ?",
		"timestamp >= " + tsMicroLiteral(from),
		"timestamp < " + tsMicroLiteral(to),
	}
	args := []any{subject}
	if len(eventNames) > 0 {
		conds = append(conds, "name IN ("+placeholders(len(eventNames))+")")
		for _, n := range eventNames {
			args = append(args, n)
		}
	}
	stmt := "SELECT name, CAST(count(*) AS BIGINT) AS count FROM " + LakeEventsDeduped(subject) +
		" WHERE " + strings.Join(conds, " AND ") + " GROUP BY name ORDER BY name"

	rows, err := q.svc.queryLake(ctx, "eventCounts", stmt, args...)
	if err != nil {
		return nil, fmt.Errorf("failed querying duckdb for event counts: %w", err)
	}
	defer rows.Close() //nolint:errcheck
	for rows.Next() {
		var name string
		var count int64
		if err := rows.Scan(&name, &count); err != nil {
			return nil, fmt.Errorf("failed scanning duckdb event count row: %w", err)
		}
		result = append(result, &qtypes.EventCount{Name: name, Count: int(count)})
	}
	if rows.Err() != nil {
		return nil, fmt.Errorf("duckdb event count row error: %w", rows.Err())
	}
	return result, nil
}

// GetEventCountsForRanges returns event counts by name per segment index for
// multiple [From, To) ranges in one query, classifying each row's range with a
// CASE chain.
func (q *Queries) GetEventCountsForRanges(ctx context.Context, subject string, ranges []qtypes.TimeRange, eventNames []string) ([]*qtypes.EventCountForRange, error) {
	if len(ranges) == 0 {
		return nil, nil
	}
	defer observeLakeRead("eventCountsRanges", time.Now())
	globalFrom, globalTo := ranges[0].From, ranges[0].To
	for _, r := range ranges[1:] {
		if r.From.Before(globalFrom) {
			globalFrom = r.From
		}
		if r.To.After(globalTo) {
			globalTo = r.To
		}
	}

	var result []*qtypes.EventCountForRange

	conds := []string{"subject = ?"} // subject_bucket pruning lives inside LakeEventsDeduped (B1)
	args := []any{subject}
	if len(eventNames) > 0 {
		conds = append(conds, "name IN ("+placeholders(len(eventNames))+")")
		for _, n := range eventNames {
			args = append(args, n)
		}
	}
	inner := "SELECT " + segmentIndexCaseSQL("timestamp", ranges) + " AS seg_idx, name FROM " + LakeEventsDeduped(subject) +
		" WHERE " + strings.Join(conds, " AND ")
	stmt := "SELECT CAST(seg_idx AS BIGINT), name, CAST(count(*) AS BIGINT) AS count FROM (" + inner + ")" +
		" WHERE seg_idx >= 0 GROUP BY seg_idx, name ORDER BY seg_idx, name"

	rows, err := q.svc.queryLake(ctx, "eventCountsRanges", stmt, args...)
	if err != nil {
		return nil, fmt.Errorf("failed querying duckdb for event counts by range: %w", err)
	}
	defer rows.Close() //nolint:errcheck
	for rows.Next() {
		var segIdx, count int64
		var name string
		if err := rows.Scan(&segIdx, &name, &count); err != nil {
			return nil, fmt.Errorf("failed scanning duckdb event count by range row: %w", err)
		}
		result = append(result, &qtypes.EventCountForRange{SegIndex: int(segIdx), Name: name, Count: int(count)})
	}
	if rows.Err() != nil {
		return nil, fmt.Errorf("duckdb event count by range row error: %w", rows.Err())
	}
	return result, nil
}

// GetEventSummaries returns per-event-name summaries (count, first/last seen) for a
// subject over all time. It serves from the events_latest rollup (finding #5a) —
// O(distinct-names) instead of a full-history GROUP BY over lake.events per request —
// falling back to the base scan until the rollup table exists (getEventSummariesLake).
// Timing lives in the two leaf paths (eventSummariesRollup / eventSummariesScan)
// rather than here: an O(distinct-names) rollup read and a full-history scan are
// different queries, and one request can do both (the empty-rollup fallback
// below), so a single op here would be a blend of the two plus their sum.
//
// signalFilter is dataSummary's filter. Its source does not filter events (it
// never has: the argument is a SignalFilter), but when it is set the signal
// summaries are floored at now-SOURCE_FILTER_LOOKBACK (R3 #9), so the event
// summaries take the same floor and one dataSummary response covers one
// window (#79 I2). The floored summaries come from the base scan: the rollup
// holds all-time counts only.
func (q *Queries) GetEventSummaries(ctx context.Context, subject string, signalFilter *model.SignalFilter) ([]*qtypes.EventSummary, error) {
	if !noSourceFilter(signalFilter) {
		if floor := q.sourceLookbackCond(); floor != "" {
			return q.getEventSummariesLake(ctx, subject, floor)
		}
	}
	if q.eventsRollupAvailable(ctx) {
		summaries, err := q.getEventSummariesRollup(ctx, subject)
		if err != nil {
			return nil, err
		}
		if len(summaries) > 0 {
			return summaries, nil
		}
		// An empty rollup for this subject is ambiguous: the vehicle genuinely has no
		// events, OR events_latest hasn't been populated for it yet — the query pod
		// (a separate release) can observe the table existing but empty during the
		// one-time first-create migration rebuild, or for a brand-new subject before the
		// next FlushEventRollup. Falling back to the live base scan makes both cases
		// correct (a genuinely-eventless vehicle just does one extra, bucket-pruned,
		// empty scan) rather than transiently reporting zero events for a vehicle that
		// has them. The rollup fast-path still serves every populated subject.
		return q.getEventSummariesLake(ctx, subject, "")
	}
	return q.getEventSummariesLake(ctx, subject, "")
}

// getEventSummariesLake computes the event summaries directly from the deduped base
// table. This scans every event date partition for the subject (pruned to one bucket
// via LakeEventsDeduped). It is the pre-rollup path, kept as the fallback, and the
// floored path for a source-filtered dataSummary (cond is the lookback floor, or "").
func (q *Queries) getEventSummariesLake(ctx context.Context, subject, cond string) ([]*qtypes.EventSummary, error) {
	defer observeLakeRead("eventSummariesScan", time.Now())
	stmt := "SELECT name, CAST(count(*) AS UBIGINT) AS count, min(timestamp) AS first_seen, max(timestamp) AS last_seen FROM " + LakeEventsDeduped(subject) +
		// All-time scan still prunes to one bucket: subject_bucket lives inside LakeEventsDeduped (B1).
		" WHERE subject = ?" + andCond(cond) + " GROUP BY name ORDER BY name"
	return q.scanEventSummaries(ctx, "eventSummariesScan", stmt, subject)
}

// getEventSummariesRollup serves the summaries from lake.events_latest: each stored
// row is already the per-(subject,name) count + first/last seen the base GROUP BY
// would produce, by construction (eventRollupSelectSQL mirrors getEventSummariesLake).
func (q *Queries) getEventSummariesRollup(ctx context.Context, subject string) ([]*qtypes.EventSummary, error) {
	defer observeLakeRead("eventSummariesRollup", time.Now())
	stmt := fmt.Sprintf(
		`SELECT name, CAST(count AS UBIGINT) AS count, first_seen, last_seen
		 FROM lake.events_latest WHERE subject = ? AND %s ORDER BY name`,
		subjectBucketPredicate("", subject))
	return q.scanEventSummaries(ctx, "eventSummariesRollup", stmt, subject)
}

// scanEventSummaries runs an event-summary query (name, count, first_seen, last_seen)
// and scans the rows, normalizing timestamps to UTC. The column order is shared by
// the lake and rollup queries, so it lives in one place.
func (q *Queries) scanEventSummaries(ctx context.Context, op, stmt, subject string) ([]*qtypes.EventSummary, error) {
	var result []*qtypes.EventSummary
	rows, err := q.svc.queryLake(ctx, op, stmt, subject)
	if err != nil {
		return nil, fmt.Errorf("failed querying duckdb for event summaries: %w", err)
	}
	defer rows.Close() //nolint:errcheck
	for rows.Next() {
		var es qtypes.EventSummary
		if err := rows.Scan(&es.Name, &es.Count, &es.FirstSeen, &es.LastSeen); err != nil {
			return nil, fmt.Errorf("failed scanning duckdb event summary row: %w", err)
		}
		es.FirstSeen = es.FirstSeen.UTC()
		es.LastSeen = es.LastSeen.UTC()
		result = append(result, &es)
	}
	if rows.Err() != nil {
		return nil, fmt.Errorf("duckdb event summary row error: %w", rows.Err())
	}
	return result, nil
}

// appendEventFilterConds builds the event filter predicates: name and source
// use the string value filter, tags use the string array filter
// (hasAny/hasAll -> list_has_any/list_has_all).
func appendEventFilterConds(conds []string, args []any, filter *model.EventFilter) ([]string, []any) {
	if filter == nil {
		return conds, args
	}
	if s, a := stringFilterSQL("name", filter.Name); s != "" {
		conds, args = append(conds, s), append(args, a...)
	}
	if s, a := stringFilterSQL("source", filter.Source); s != "" {
		conds, args = append(conds, s), append(args, a...)
	}
	if s, a := stringArrayFilterSQL("tags", filter.Tags); s != "" {
		conds, args = append(conds, s), append(args, a...)
	}
	return conds, args
}
