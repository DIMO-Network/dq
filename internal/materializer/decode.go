package materializer

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/DIMO-Network/cloudevent"
	"github.com/DIMO-Network/dq/internal/service/duck"
	mgconvert "github.com/DIMO-Network/model-garage/pkg/convert"
	"github.com/DIMO-Network/model-garage/pkg/vss"
)

// pruneSignalName marks signals scheduled for removal during pruning and
// coordinate merging. Ported from din internal/decodestream.
const pruneSignalName = "___prune"

// allowableTimeSkew matches din internal/convert defaultSkew: timestamps
// further than this into the future are pruned.
const allowableTimeSkew = 5 * time.Minute

// Decoded-layer partition clamp windows (scale review R3 #2), mirroring din's
// raw_events partitionSafeTime (din internal/lake/row.go). lake.signals and
// lake.events are PARTITIONED BY year/month/day("timestamp") off the PAYLOAD
// timestamp,
// which din's envelope clamp never touches — without this a broken-clock
// payload (epoch-0 unset RTC, 1980/2019 GPS-week rollover, 2000 factory
// default, 2099 runaway) mints a permanent singleton day-partition that
// ducklake_merge_adjacent_files can never consolidate (merge is
// within-partition). maxPastWindow must comfortably exceed the longest legit
// offline buffer flush; maxFutureWindow tolerates clock skew past the 5-minute
// prune for replayed spans (isFutureTimestamp compares against wall clock, the
// clamp against the immutable anchor).
const (
	maxPastTimestampWindow   = 365 * 24 * time.Hour
	maxFutureTimestampWindow = 24 * time.Hour
)

// partitionSafeTimestamp bounds a decoded payload timestamp to
// [anchor-maxPast, anchor+maxFuture], clamping out-of-window values to anchor.
// The anchor is the raw event's STORED envelope time: already partition-safe
// (din clamps it at write) and immutable at rest, so a crash-replay re-decode
// of the same raw row clamps to the identical value and the
// (cloud_event_id, name, timestamp) anti-join (antiJoinInsert) still collapses
// the rows. Anchoring to wall-clock now() would break replay idempotency: each
// replay would store a different timestamp and the anti-join would miss.
func partitionSafeTimestamp(ts, anchor time.Time) time.Time {
	if ts.Before(anchor.Add(-maxPastTimestampWindow)) || ts.After(anchor.Add(maxFutureTimestampWindow)) {
		return anchor
	}
	return ts
}

var (
	errFutureTimestamp = errors.New("future timestamp")
	errLatLongMismatch = errors.New("latitude and longitude mismatch")
	pruneSignal        = vss.Signal{Data: vss.SignalData{Name: pruneSignalName}}
)

// convertSignals decodes one raw status event into flattened signal rows.
// It mirrors dis/din signal handling exactly: convert via model-garage,
// salvage partial decodes from *convert.ConversionError, prune
// future/duplicate signals, and merge coordinate pairs into location
// signals. failed is 1 when the conversion reported errors.
func (r *Runner) convertSignals(ctx context.Context, rawEvent *cloudevent.RawEvent) (rows, clampedRows []SignalRow, failed int) {
	signals, err := convertToSignals(ctx, rawEvent.Source, *rawEvent)
	if err != nil {
		if convertErr, ok := asConversionError(err); ok {
			signals = convertErr.DecodedSignals
		}
		failed = 1
		r.log.Warn().Err(err).Str("source", rawEvent.Source).Msg("signal conversion errors")
	}
	if len(signals) == 0 {
		return nil, nil, failed
	}

	signals, pruneErr := pruneFutureAndDuplicateSignals(signals)
	signals, locErr := handleCoordinates(signals)
	if err := errors.Join(pruneErr, locErr); err != nil {
		r.log.Warn().Err(err).Str("source", rawEvent.Source).Msg("signal pruning errors")
	}

	rows = make([]SignalRow, 0, len(signals))
	for i := range signals {
		row, clamped := signalRowFromVSS(rawEvent, &signals[i])
		if !finiteSignalRow(&row) {
			// A non-finite numeric/location value is garbage that also breaks JSON
			// serialization of signals_latest when served; drop it and count a
			// decode failure rather than persisting NaN/Inf.
			failed = 1
			r.log.Warn().Str("source", rawEvent.Source).Str("name", row.Name).
				Msg("dropping signal with non-finite value")
			continue
		}
		if clamped {
			clampedRows = append(clampedRows, row)
			continue
		}
		rows = append(rows, row)
	}
	// Post-clamp intra-event dedup (R3 review): pruneFutureAndDuplicateSignals
	// dedups on RAW (name, timestamp) — a dead-RTC device ticking from epoch
	// emits same-name readings at distinct raw timestamps that all clamp onto
	// ONE (name, anchor) key with different values. Collapse them here, LAST
	// wins: prune sorted ascending by raw timestamp, so last = the latest
	// reading — deterministic, and the value a live device would report next.
	clampedRows = dedupClampedSignalRows(clampedRows)
	return rows, clampedRows, failed
}

// dedupClampedSignalRows collapses same-(name, timestamp) clamped rows of one
// event, keeping the last occurrence (see convertSignals).
func dedupClampedSignalRows(rows []SignalRow) []SignalRow {
	if len(rows) < 2 {
		return rows
	}
	type key struct {
		name string
		ts   time.Time
	}
	last := make(map[key]int, len(rows))
	for i := range rows {
		last[key{rows[i].Name, rows[i].Timestamp}] = i
	}
	if len(last) == len(rows) {
		return rows
	}
	out := rows[:0]
	for i := range rows {
		if last[key{rows[i].Name, rows[i].Timestamp}] == i {
			out = append(out, rows[i])
		}
	}
	return out
}

// finiteSignalRow reports whether every float in the row is finite. A NaN/Inf
// value (bad decode) would corrupt aggregates and break JSON encoding of the
// served rows, so such rows are dropped at the materializer boundary.
func finiteSignalRow(r *SignalRow) bool {
	return isFinite(r.ValueNumber) && isFinite(r.LocLat) && isFinite(r.LocLon) &&
		isFinite(r.LocHDOP) && isFinite(r.LocHeading)
}

func isFinite(f float64) bool { return !math.IsNaN(f) && !math.IsInf(f, 0) }

// convertEvents decodes one raw events cloudevent into flattened event
// rows, salvaging partial decodes the same way convertSignals does.
func (r *Runner) convertEvents(ctx context.Context, rawEvent *cloudevent.RawEvent) (rows, clampedRows []EventRow, failed int) {
	events, err := convertToEvents(ctx, rawEvent.Source, *rawEvent)
	if err != nil {
		if convertErr, ok := asConversionError(err); ok {
			events = convertErr.DecodedEvents
		}
		failed = 1
		r.log.Warn().Err(err).Str("source", rawEvent.Source).Msg("event conversion errors")
	}

	rows = make([]EventRow, 0, len(events))
	for i := range events {
		row, clamped := eventRowFromVSS(rawEvent, &events[i])
		if clamped {
			clampedRows = append(clampedRows, row)
			continue
		}
		rows = append(rows, row)
	}
	// Same post-clamp intra-event dedup as signals (see convertSignals).
	clampedRows = dedupClampedEventRows(clampedRows)
	return rows, clampedRows, failed
}

// dedupClampedEventRows collapses same-(name, timestamp) clamped rows of one
// event, keeping the last occurrence.
func dedupClampedEventRows(rows []EventRow) []EventRow {
	if len(rows) < 2 {
		return rows
	}
	type key struct {
		name string
		ts   time.Time
	}
	last := make(map[key]int, len(rows))
	for i := range rows {
		last[key{rows[i].Name, rows[i].Timestamp}] = i
	}
	if len(last) == len(rows) {
		return rows
	}
	out := rows[:0]
	for i := range rows {
		if last[key{rows[i].Name, rows[i].Timestamp}] == i {
			out = append(out, rows[i])
		}
	}
	return out
}

// signalRowFromVSS flattens a vss.Signal into the decoded parquet schema.
// Header fields come from the raw event envelope, matching how dis persists
// decoded signals. The second return reports whether the
// partition clamp moved the timestamp (see partitionSafeTimestamp). A clamped
// row carries its raw payload timestamp in RawTimestamp and takes the clamped
// anti-join (antiJoinInsertClamped), which also probes that raw timestamp: the
// exact-ts anti-join cannot see a pre-clamp at-rest copy of the same reading.
func signalRowFromVSS(rawEvent *cloudevent.RawEvent, sig *vss.Signal) (SignalRow, bool) {
	cloudEventID := sig.Data.CloudEventID
	if cloudEventID == "" {
		cloudEventID = rawEvent.ID
	}
	safeTS := partitionSafeTimestamp(sig.Data.Timestamp, rawEvent.Time)
	clamped := !safeTS.Equal(sig.Data.Timestamp)
	var raw time.Time
	if clamped {
		// Exactly the value a pre-clamp binary stored as the row's timestamp,
		// so the clamped probe can find that at-rest copy.
		raw = sig.Data.Timestamp.UTC().Truncate(time.Microsecond)
	}
	return SignalRow{
		Subject:       rawEvent.Subject,
		SubjectBucket: int32(duck.HashBucket(rawEvent.Subject)),
		Name:          sig.Data.Name,
		// Clamped to the stored envelope time so broken-clock payloads can't
		// mint unmergeable ancient day-partitions — see partitionSafeTimestamp.
		Timestamp:    safeTS.UTC().Truncate(time.Microsecond),
		Source:       rawEvent.Source,
		Producer:     rawEvent.Producer,
		CloudEventID: cloudEventID,
		ValueNumber:  sig.Data.ValueNumber,
		ValueString:  sig.Data.ValueString,
		LocLat:       sig.Data.ValueLocation.Latitude,
		LocLon:       sig.Data.ValueLocation.Longitude,
		LocHDOP:      sig.Data.ValueLocation.HDOP,
		LocHeading:   sig.Data.ValueLocation.Heading,
		RawTimestamp: raw,
	}, clamped
}

// eventRowFromVSS flattens a vss.Event into the decoded parquet schema with
// the exact 11 vss.EventToSlice columns. The second return reports a clamped
// timestamp, as in signalRowFromVSS.
func eventRowFromVSS(rawEvent *cloudevent.RawEvent, ev *vss.Event) (EventRow, bool) {
	cloudEventID := ev.Data.CloudEventID
	if cloudEventID == "" {
		cloudEventID = rawEvent.ID
	}
	tags := ev.Data.Tags
	if tags == nil {
		tags = []string{}
	}
	safeTS := partitionSafeTimestamp(ev.Data.Timestamp, rawEvent.Time)
	clamped := !safeTS.Equal(ev.Data.Timestamp)
	var raw time.Time
	if clamped {
		raw = ev.Data.Timestamp.UTC().Truncate(time.Microsecond) // as signalRowFromVSS
	}
	return EventRow{
		Subject:       rawEvent.Subject,
		SubjectBucket: int32(duck.HashBucket(rawEvent.Subject)),
		Source:        rawEvent.Source,
		Producer:      rawEvent.Producer,
		CloudEventID:  cloudEventID,
		Type:          cmp.Or(ev.Type, cloudevent.TypeEvent),
		DataVersion:   cmp.Or(ev.DataVersion, rawEvent.DataVersion),
		Name:          ev.Data.Name,
		// Same clamp as signalRowFromVSS — see partitionSafeTimestamp.
		Timestamp:    safeTS.UTC().Truncate(time.Microsecond),
		DurationNs:   ev.Data.DurationNs,
		Metadata:     ev.Data.Metadata,
		Tags:         tags,
		RawTimestamp: raw,
	}, clamped
}

// asConversionError extracts a model-garage ConversionError carrying
// partial decodes. Modules return both pointer and value forms (the
// default module returns a value, ruptela et al. return pointers), so
// check for both.
func asConversionError(err error) (*mgconvert.ConversionError, bool) {
	var ptrErr *mgconvert.ConversionError
	if errors.As(err, &ptrErr) {
		return ptrErr, true
	}
	var valErr mgconvert.ConversionError
	if errors.As(err, &valErr) {
		return &valErr, true
	}
	return nil, false
}

// isFutureTimestamp is ported from din internal/convert.IsFutureTimestamp.
func isFutureTimestamp(ts time.Time) bool {
	return ts.After(time.Now().Add(allowableTimeSkew))
}

// pruneFutureAndDuplicateSignals is ported from din
// internal/decodestream (itself ported from dis signalconvert) so the
// decoded tables match what dis produced.
func pruneFutureAndDuplicateSignals(signals []vss.Signal) ([]vss.Signal, error) {
	var errs error
	slices.SortFunc(signals, func(a, b vss.Signal) int {
		return cmp.Or(a.Data.Timestamp.Compare(b.Data.Timestamp), cmp.Compare(a.Data.Name, b.Data.Name))
	})
	for i := range signals {
		signal := &signals[i]
		if isFutureTimestamp(signal.Data.Timestamp) {
			errs = errors.Join(errs, fmt.Errorf("%w, signal '%s' has timestamp: %v",
				errFutureTimestamp, signal.Data.Name, signal.Data.Timestamp))
			signals[i] = pruneSignal
			continue
		}
		if i < len(signals)-1 && signalEqual(signals[i], signals[i+1]) {
			signals[i] = pruneSignal
		}
	}

	// Filter in place: signals is already a cap==len slice from SignalConvert, so reuse
	// its backing array instead of allocating a second []vss.Signal per decoded event.
	pruned := signals[:0]
	for _, signal := range signals {
		if signal.Data.Name != pruneSignalName {
			pruned = append(pruned, signal)
		}
	}
	return pruned, errs
}

func signalEqual(a, b vss.Signal) bool {
	return a.Data.Name == b.Data.Name && a.Data.Timestamp.Equal(b.Data.Timestamp)
}
