package materializer

import (
	"testing"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/DIMO-Network/model-garage/pkg/vss"
	"github.com/stretchr/testify/assert"
)

// The decoded-layer clamp (scale review R3 #2) mirrors din's raw_events
// partitionSafeTime one layer down: lake.signals/lake.events are PARTITIONED BY
// year/month/day("timestamp") off the PAYLOAD timestamp, which din's envelope clamp does
// not touch, so a broken-clock payload (1970/2000/2099) would otherwise mint a
// permanent unmergeable ancient day-partition. The clamp is anchored to the
// raw event's STORED envelope time — already partition-safe (din clamps it at
// write) and, critically, immutable at rest — so a crash-replay re-decode
// clamps to the identical value and the (cloud_event_id, name, timestamp)
// anti-join still collapses the rows. Anchoring to wall-clock now() would
// break that: each replay would mint a new timestamp and a duplicate row.

func TestPartitionSafeTimestamp(t *testing.T) {
	t.Parallel()
	// Anchor deliberately far from the test's wall clock so a wrong
	// implementation that clamps to time.Now() fails the assertions.
	anchor := time.Date(2025, 1, 15, 12, 0, 0, 0, time.UTC)
	cases := []struct {
		name       string
		in         time.Time
		wantAnchor bool
	}{
		{"epoch-0 (unset RTC)", time.Unix(0, 0).UTC(), true},
		{"1980 gps-week rollover", time.Date(1980, 1, 6, 0, 0, 0, 0, time.UTC), true},
		{"2000 factory default", time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC), true},
		{"2099 runaway", time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC), true},
		{"20d offline buffer", anchor.AddDate(0, 0, -20), false},
		{"364d backfill edge", anchor.AddDate(0, 0, -364), false},
		{"12h future skew", anchor.Add(12 * time.Hour), false},
		{"exactly anchor", anchor, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := partitionSafeTimestamp(tc.in, anchor)
			if tc.wantAnchor {
				assert.True(t, got.Equal(anchor), "garbage timestamp must clamp to anchor, got %s", got)
			} else {
				assert.True(t, got.Equal(tc.in), "in-window timestamp must be untouched, got %s", got)
			}
		})
	}
}

func clampTestRawEvent(anchor time.Time) *cloudevent.RawEvent {
	return &cloudevent.RawEvent{
		CloudEventHeader: cloudevent.CloudEventHeader{
			ID:      "ce-1",
			Subject: "did:erc721:137:0xdeadbeef:42",
			Source:  "0xsource",
			Time:    anchor,
		},
	}
}

func TestSignalRowFromVSS_ClampsPayloadTimestampToStoredEnvelopeTime(t *testing.T) {
	t.Parallel()
	anchor := time.Date(2025, 1, 15, 12, 0, 0, 0, time.UTC)
	raw := clampTestRawEvent(anchor)

	garbage := vss.Signal{Data: vss.SignalData{
		Name: "speed", Timestamp: time.Date(1970, 1, 1, 0, 0, 1, 0, time.UTC), ValueNumber: 88,
	}}
	row, clamped := signalRowFromVSS(raw, &garbage)
	assert.True(t, row.Timestamp.Equal(anchor), "1970 payload timestamp must clamp to the stored envelope time, got %s", row.Timestamp)
	assert.True(t, clamped, "the clamped flag must report the move (routes the row to the ts-unbounded dedup path)")

	legit := vss.Signal{Data: vss.SignalData{
		Name: "speed", Timestamp: anchor.AddDate(0, 0, -20), ValueNumber: 44,
	}}
	row, clamped = signalRowFromVSS(raw, &legit)
	assert.True(t, row.Timestamp.Equal(anchor.AddDate(0, 0, -20)), "in-window payload timestamp must be untouched, got %s", row.Timestamp)
	assert.False(t, clamped)
}

func TestEventRowFromVSS_ClampsPayloadTimestampToStoredEnvelopeTime(t *testing.T) {
	t.Parallel()
	anchor := time.Date(2025, 1, 15, 12, 0, 0, 0, time.UTC)
	raw := clampTestRawEvent(anchor)

	garbage := vss.Event{Data: vss.EventData{
		Name: "harshBraking", Timestamp: time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC),
	}}
	row, clamped := eventRowFromVSS(raw, &garbage)
	assert.True(t, row.Timestamp.Equal(anchor), "2099 payload timestamp must clamp to the stored envelope time, got %s", row.Timestamp)
	assert.True(t, clamped)

	legit := vss.Event{Data: vss.EventData{
		Name: "harshBraking", Timestamp: anchor.Add(-time.Hour),
	}}
	row, clamped = eventRowFromVSS(raw, &legit)
	assert.True(t, row.Timestamp.Equal(anchor.Add(-time.Hour)), "in-window payload timestamp must be untouched, got %s", row.Timestamp)
	assert.False(t, clamped)
}

// Replay determinism: the clamp must be a pure function of (payload ts, stored
// envelope time) — never wall clock — so a crash-replay re-decode of the same
// raw row produces byte-identical decoded rows for the anti-join to collapse.
func TestPartitionSafeTimestamp_DeterministicAcrossReplay(t *testing.T) {
	t.Parallel()
	anchor := time.Date(2025, 1, 15, 12, 0, 0, 0, time.UTC)
	garbage := time.Date(2000, 1, 1, 0, 0, 0, 0, time.UTC)
	first := partitionSafeTimestamp(garbage, anchor)
	second := partitionSafeTimestamp(garbage, anchor)
	assert.True(t, first.Equal(second))
	assert.True(t, first.Equal(anchor))
}
