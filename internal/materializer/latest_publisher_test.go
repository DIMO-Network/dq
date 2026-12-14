package materializer

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type recordingPublisher struct {
	published [][]SignalRow
	settled   int
}

func (p *recordingPublisher) PublishLatest(_ context.Context, rows []SignalRow) {
	p.published = append(p.published, rows)
}

func (p *recordingPublisher) BatchSettled() { p.settled++ }

func (p *recordingPublisher) EraseSubject(context.Context, string) error { return nil }

// Clamped rows (scale review R3 #2) land in lake.signals at their clamped
// timestamp like any other reading, so the latest-value cache that mirrors the
// rollup must receive them too, in the same publish as the unclamped rows.
func TestPublishLatestIncludesClampedSignals(t *testing.T) {
	t.Parallel()
	ts := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	pub := &recordingPublisher{}
	m := &DuckLakeMaterializer{latestPub: pub}

	dec := &decodedBatch{
		signals:        []SignalRow{{Subject: "did:1", Name: "speed", Timestamp: ts, CloudEventID: "a"}},
		clampedSignals: []SignalRow{{Subject: "did:1", Name: "odometer", Timestamp: ts, CloudEventID: "b"}},
	}
	m.publishLatest(context.Background(), dec, false)()
	require.Len(t, pub.published, 1, "one publish per batch")
	names := []string{}
	for _, r := range pub.published[0] {
		names = append(names, r.Name)
	}
	assert.ElementsMatch(t, []string{"speed", "odometer"}, names)
	assert.Equal(t, 1, pub.settled)

	// A batch of only clamped rows still publishes (and settles).
	onlyClamped := &decodedBatch{clampedSignals: dec.clampedSignals}
	m.publishLatest(context.Background(), onlyClamped, false)()
	require.Len(t, pub.published, 2)
	assert.Len(t, pub.published[1], 1)
	assert.Equal(t, 2, pub.settled)

	// Nothing to publish: no publish, no settle.
	m.publishLatest(context.Background(), &decodedBatch{}, false)()
	assert.Len(t, pub.published, 2)
	assert.Equal(t, 2, pub.settled)
}
