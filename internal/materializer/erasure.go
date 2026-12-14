package materializer

import (
	"context"
	"database/sql"
	"fmt"
	"strings"
	"time"

	"github.com/DIMO-Network/cloudevent"
)

// erasureSet is the hard-deleted cars din recorded in meta.din_erasures:
// subject -> the instant the final era began. A nil time means the final era is
// the genesis era, so the subject's whole history is erased.
type erasureSet map[string]*time.Time

// rawErased reports whether a raw row of subject at envelope time t is erased.
func (s erasureSet) rawErased(subject string, t time.Time) bool {
	return s.erased(subject, t)
}

// decodedErased reports whether a decoded row of subject at payload timestamp
// ts is erased (decoded rows are served by the payload "timestamp").
func (s erasureSet) decodedErased(subject string, ts time.Time) bool {
	return s.erased(subject, ts)
}

func (s erasureSet) erased(subject string, t time.Time) bool {
	if len(s) == 0 {
		return false
	}
	from, ok := s[subject]
	if !ok {
		return false
	}
	return from == nil || !t.Before(*from)
}

// loadErasures reads meta.din_erasures into m.erasures. A missing table (din
// not erasing, or not yet run) is an empty set. Called once per pass on the
// single decode goroutine.
func (m *DuckLakeMaterializer) loadErasures(ctx context.Context) (erasureSet, error) {
	set := erasureSet{}
	// Read by name, not via duckdb_tables(): the postgres extension caches its
	// table list, so a table din creates after dq attached stays invisible to
	// duckdb_tables() until restart, while a by-name read finds it at once.
	rows, err := m.db.QueryContext(ctx, `SELECT subject, hard_deleted_from FROM meta.din_erasures`)
	if err != nil {
		if isMissingErasureTable(err) {
			m.erasures = set
			return set, nil
		}
		return nil, fmt.Errorf("reading meta.din_erasures: %w", err)
	}
	defer rows.Close() //nolint:errcheck
	for rows.Next() {
		var subject string
		var from sql.NullTime
		if err := rows.Scan(&subject, &from); err != nil {
			return nil, fmt.Errorf("scanning meta.din_erasures: %w", err)
		}
		set.add(subject, from)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	m.erasures = set
	return set, nil
}

// add records subject's era bound. Several rows for one subject (should not
// happen) keep the earliest bound, nil (everything) winning.
func (s erasureSet) add(subject string, from sql.NullTime) {
	if !from.Valid {
		s[subject] = nil
		return
	}
	t := from.Time.UTC()
	if prev, ok := s[subject]; ok && (prev == nil || prev.Before(t)) {
		return
	}
	s[subject] = &t
}

// isMissingErasureTable matches DuckDB's Catalog Error for the absent table.
func isMissingErasureTable(err error) bool {
	return strings.Contains(err.Error(), "Table with name din_erasures does not exist")
}

// filterRaw drops erased raw rows, keeping rows and blobKeys aligned.
func (s erasureSet) filterRaw(events []cloudevent.RawEvent, blobKeys []string) ([]cloudevent.RawEvent, []string) {
	if len(s) == 0 {
		return events, blobKeys
	}
	outE := events[:0]
	outK := blobKeys[:0]
	for i := range events {
		if s.rawErased(events[i].Subject, events[i].Time) {
			continue
		}
		outE = append(outE, events[i])
		outK = append(outK, blobKeys[i])
	}
	return outE, outK
}

// filterDecoded drops erased decoded rows from a batch, adjusting the counts.
func (s erasureSet) filterDecoded(d *decodedBatch) {
	if len(s) == 0 || d == nil {
		return
	}
	var dropS, dropE int
	d.signals, dropS = keepSignals(s, d.signals)
	d.clampedSignals, _ = keepSignals(s, d.clampedSignals)
	d.events, dropE = keepEvents(s, d.events)
	d.clampedEvents, _ = keepEvents(s, d.clampedEvents)
	d.signalCount -= dropS
	d.eventCount -= dropE
}

func keepSignals(s erasureSet, rows []SignalRow) ([]SignalRow, int) {
	out := rows[:0]
	for i := range rows {
		if !s.decodedErased(rows[i].Subject, rows[i].Timestamp) {
			out = append(out, rows[i])
		}
	}
	return out, len(rows) - len(out)
}

func keepEvents(s erasureSet, rows []EventRow) ([]EventRow, int) {
	out := rows[:0]
	for i := range rows {
		if !s.decodedErased(rows[i].Subject, rows[i].Timestamp) {
			out = append(out, rows[i])
		}
	}
	return out, len(rows) - len(out)
}
