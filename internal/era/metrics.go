package era

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

// tokenStaleTotal counts tokens refused because a grant's era is no longer
// the vehicle's era in force: after a sale, a revoke-since or a tombstone.
var tokenStaleTotal = promauto.NewCounter(prometheus.CounterOpts{
	Name: "dq_token_stale_total",
	Help: "Tokens refused with token_stale: a grant's control era is not the era in force, the grants disagree on it, or the vehicle is unknown or deactivated.",
})

// controlUnavailableTotal counts subjects whose control state could not be
// read, so the last successful read decided them: grants clipped at it,
// refused as stale by it, or refused outright with control_unavailable
// (decision 44). Any increase is alerted on.
var controlUnavailableTotal = promauto.NewCounter(prometheus.CounterOpts{
	Name: "dq_control_unavailable_total",
	Help: "Subjects whose control state could not be read: grants clipped at the last confirmed read, refused as stale by it, or refused with control_unavailable.",
})

// tokenEraMissingTotal counts subjects whose grants carry no era and were
// served unchecked because REQUIRE_GRANT_ERA is off. It must reach zero before
// that setting is turned on.
var tokenEraMissingTotal = promauto.NewCounter(prometheus.CounterOpts{
	Name: "dq_token_era_missing_total",
	Help: "Subjects whose grants carry no control era, served unchecked because REQUIRE_GRANT_ERA is off.",
})

// tokenClosedEraTotal counts subjects whose grants carry no era and were
// served clipped because the car was deleted, by mode: soft, history up to the
// end of the era its tombstone closed, for a token minted at or after that
// end; hard, history before the hard-deleted final era. REQUIRE_GRANT_ERA
// serves these too, so they are not in dq_token_era_missing_total.
var tokenClosedEraTotal = promauto.NewCounterVec(prometheus.CounterOpts{
	Name: "dq_token_closed_era_total",
	Help: "Subjects whose grants carry no control era, served clipped because the car was deleted: mode soft (history up to the closed era's end) or hard (history before the hard-deleted final era).",
}, []string{"mode"})

// controlReadSeconds is the latency of control-state reads from the directory
// (cache hits are not reads), by result: ok, not_found (404, unknown DID),
// gone (410, deactivated DID; /control answers a tombstone with 200 today, so
// this should stay empty) or error.
var controlReadSeconds = promauto.NewHistogramVec(prometheus.HistogramOpts{
	Name:    "dq_control_read_seconds",
	Help:    "Wall-clock of each control-state read from the directory, by result (ok, not_found, gone, error).",
	Buckets: prometheus.ExponentialBuckets(0.001, 2, 14),
}, []string{"result"})
