package materializer

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Scale review R3 #13: a device flushing D days of offline backlog decodes
// into rows spanning up to 256×D (subject_bucket, day) partitions, and
// DuckLake writes ≥1 file per touched partition per TRANSACTION — one 64 MiB
// window then sprays thousands of sub-threshold files in a single commit,
// outpacing the merge budget. splitBatchByDaySpan bounds the distinct UTC
// days one transaction touches; each part rides the existing idempotent
// intermediate-window machinery (#1c), so crash-replay invariants are
// unchanged.

func daySpanBatch(days ...int) *decodedBatch {
	base := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	dec := &decodedBatch{}
	for i, d := range days {
		ts := base.AddDate(0, 0, d)
		dec.signals = append(dec.signals, SignalRow{
			Subject: "did:1", Name: "speed", Timestamp: ts, CloudEventID: fmt.Sprintf("s%d", i),
		})
		dec.events = append(dec.events, EventRow{
			Subject: "did:1", Name: "ev", Timestamp: ts, CloudEventID: fmt.Sprintf("e%d", i),
		})
	}
	return dec
}

func distinctDays(t *testing.T, dec *decodedBatch) map[string]struct{} {
	t.Helper()
	days := map[string]struct{}{}
	for _, r := range dec.signals {
		days[r.Timestamp.UTC().Format("2006-01-02")] = struct{}{}
	}
	for _, r := range dec.events {
		days[r.Timestamp.UTC().Format("2006-01-02")] = struct{}{}
	}
	return days
}

func TestSplitBatchByDaySpan(t *testing.T) {
	t.Parallel()

	t.Run("within bound: no split", func(t *testing.T) {
		dec := daySpanBatch(0, 1, 2)
		parts := splitBatchByDaySpan(dec, 8)
		require.Len(t, parts, 1)
		assert.Same(t, dec, parts[0], "an in-bound batch must pass through unsplit (no copying)")
	})

	t.Run("30-day flush split at 8 days per txn", func(t *testing.T) {
		days := make([]int, 30)
		for i := range days {
			days[i] = i
		}
		dec := daySpanBatch(days...)
		parts := splitBatchByDaySpan(dec, 8)
		require.Len(t, parts, 4) // ceil(30/8)

		var sigTotal, evTotal int
		for _, p := range parts {
			d := distinctDays(t, p)
			assert.LessOrEqual(t, len(d), 8, "every part must touch <= maxDays distinct days")
			sigTotal += len(p.signals)
			evTotal += len(p.events)
		}
		assert.Equal(t, len(dec.signals), sigTotal, "no signal row lost or duplicated")
		assert.Equal(t, len(dec.events), evTotal, "no event row lost or duplicated")

		// Parts must be day-disjoint so replays of one part can't interleave days
		// with another (each day lands in exactly one txn).
		seen := map[string]int{}
		for i, p := range parts {
			for d := range distinctDays(t, p) {
				prev, dup := seen[d]
				assert.False(t, dup, "day %s appears in parts %d and %d", d, prev, i)
				seen[d] = i
			}
		}
	})

	t.Run("counters ride the final part only", func(t *testing.T) {
		dec := daySpanBatch(0, 10, 20)
		dec.signalCount, dec.eventCount, dec.errorCount = 3, 3, 1
		parts := splitBatchByDaySpan(dec, 1)
		require.Len(t, parts, 3)
		for _, p := range parts[:len(parts)-1] {
			assert.Zero(t, p.signalCount+p.eventCount+p.errorCount,
				"intermediate parts must not double-count span counters")
		}
		last := parts[len(parts)-1]
		assert.Equal(t, 3, last.signalCount)
		assert.Equal(t, 3, last.eventCount)
		assert.Equal(t, 1, last.errorCount)
	})

	t.Run("maxDays<=0 disables the split", func(t *testing.T) {
		dec := daySpanBatch(0, 100, 200, 300)
		parts := splitBatchByDaySpan(dec, 0)
		require.Len(t, parts, 1)
		assert.Same(t, dec, parts[0])
	})
}
