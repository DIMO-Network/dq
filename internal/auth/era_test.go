package auth

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/DIMO-Network/dauth/pkg/tokenclaims"
	"github.com/DIMO-Network/did-directory/pkg/control"
	"github.com/DIMO-Network/dq/internal/era"
	"github.com/DIMO-Network/dq/internal/graph"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var eraT0 = time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)

type readerAnswer struct {
	state *control.State
	err   error
}

// fakeReader answers Control from a script, repeating the last answer once
// the script runs out, and counts its calls.
type fakeReader struct {
	mu      sync.Mutex
	answers []readerAnswer
	calls   int
}

func (f *fakeReader) Control(context.Context, string) (*control.State, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	a := f.answers[min(f.calls, len(f.answers))-1]
	return a.state, a.err
}

func (f *fakeReader) callCount() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func readerOf(as ...readerAnswer) *fakeReader { return &fakeReader{answers: as} }

// eraZero is a car that has never changed hands.
func eraZero() readerAnswer {
	return readerAnswer{state: &control.State{DID: carA, Eras: []control.Era{{Number: 0}}}}
}

// soldAt is a car sold at t: era 0 ended and era 1 began.
func soldAt(t time.Time) readerAnswer {
	return readerAnswer{state: &control.State{DID: carA, Eras: []control.Era{
		{Number: 0, End: &t},
		{Number: 1, Start: &t},
	}}}
}

func unreachable() readerAnswer { return readerAnswer{err: errors.New("connection refused")} }

func eraNum(n uint64) *uint64 { return &n }

// newEraChecker returns a checker over r whose clock reads *now.
func newEraChecker(r era.ControlReader, now *time.Time) *era.Checker {
	log := zerolog.Nop()
	c := era.NewChecker(r, false, &log)
	c.SetClock(func() time.Time { return *now })
	return c
}

// clippable is an era-0 token with telemetry history from an hour before
// eraT0, open-ended, and a live unlock.
func clippable(abilities ...string) *tokenclaims.Token {
	return &tokenclaims.Token{
		Confirmation: &tokenclaims.Confirmation{JKT: "thumbprint"},
		Grants: []tokenclaims.Grant{
			{
				Subject: carA, Abilities: abilities, Era: eraNum(0),
				Windows: tokenclaims.Windows{{Start: ptr(eraT0.Add(-time.Hour))}},
			},
			{Subject: carA, Abilities: []string{tokenclaims.AbilityCommandUnlock}, Era: eraNum(0)},
		},
	}
}

func ptr(t time.Time) *time.Time { return &t }

// clippedWindows is what clippable's history keeps when clipped at eraT0.
var clippedWindows = tokenclaims.Windows{{Start: ptr(eraT0.Add(-time.Hour)), End: ptr(eraT0)}}

// withClaim is a request as AddClaimHandler leaves it.
func withClaim(tok *tokenclaims.Token) *http.Request {
	r := httptest.NewRequest(http.MethodPost, "/query", nil)
	if tok == nil {
		return r
	}
	claim := &DQClaim{Token: *tok}
	ctx := context.WithValue(r.Context(), DQClaimContextKey{}, claim)
	ctx = context.WithValue(ctx, graph.ClaimsContextKey{}, &claim.Token)
	return r.WithContext(ctx)
}

// recorder is an inner handler that remembers what it was handed.
type recorder struct {
	called bool
	claim  *DQClaim
	token  *tokenclaims.Token
}

func (h *recorder) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	h.called = true
	h.claim, _ = DQClaimFromContext(r.Context())
	h.token, _ = r.Context().Value(graph.ClaimsContextKey{}).(*tokenclaims.Token)
	w.WriteHeader(http.StatusNoContent)
}

func serve(h http.Handler, r *http.Request) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return w
}

func errorCode(t *testing.T, w *httptest.ResponseRecorder) string {
	t.Helper()
	assert.Equal(t, "application/json", w.Header().Get("Content-Type"))
	var body struct {
		Error string `json:"error"`
	}
	require.NoError(t, json.Unmarshal(w.Body.Bytes(), &body))
	return body.Error
}

func TestEraMiddlewareStale(t *testing.T) {
	now := eraT0
	inner := &recorder{}
	h := NewEraMiddleware(newEraChecker(readerOf(soldAt(eraT0.Add(-time.Minute))), &now))(inner)

	w := serve(h, withClaim(clippable(tokenclaims.AbilityTelemetryRead)))

	assert.Equal(t, http.StatusUnauthorized, w.Code)
	assert.Equal(t, `DPoP error="invalid_token", error_description="token_stale"`, w.Header().Get("WWW-Authenticate"))
	assert.Equal(t, "token_stale", errorCode(t, w))
	assert.False(t, inner.called)
}

func TestEraMiddlewareUnavailable(t *testing.T) {
	now := eraT0
	inner := &recorder{}
	h := NewEraMiddleware(newEraChecker(readerOf(unreachable()), &now))(inner)

	w := serve(h, withClaim(clippable(tokenclaims.AbilityTelemetryRead)))

	assert.Equal(t, http.StatusServiceUnavailable, w.Code)
	assert.Equal(t, "5", w.Header().Get("Retry-After"))
	assert.Equal(t, "control_unavailable", errorCode(t, w))
	assert.False(t, inner.called)
}

func TestEraMiddlewarePassesClippedToken(t *testing.T) {
	now := eraT0
	inner := &recorder{}
	h := NewEraMiddleware(newEraChecker(readerOf(eraZero(), unreachable()), &now))(inner)
	tok := clippable(tokenclaims.AbilityTelemetryRead)
	require.Equal(t, http.StatusNoContent, serve(h, withClaim(tok)).Code)

	now = eraT0.Add(time.Minute)
	w := serve(h, withClaim(tok))

	require.Equal(t, http.StatusNoContent, w.Code)
	require.NotNil(t, inner.claim)
	require.Len(t, inner.claim.Grants, 1)
	assert.Equal(t, clippedWindows, inner.claim.Grants[0].Windows)
	require.NotNil(t, inner.token)
	require.Len(t, inner.token.Grants, 1)
	assert.Equal(t, clippedWindows, inner.token.Grants[0].Windows)
}

func TestEraMiddlewareNoClaim(t *testing.T) {
	now := eraT0
	r := readerOf(eraZero())
	inner := &recorder{}
	h := NewEraMiddleware(newEraChecker(r, &now))(inner)

	w := serve(h, withClaim(nil))

	assert.Equal(t, http.StatusNoContent, w.Code)
	assert.True(t, inner.called)
	assert.Equal(t, 0, r.callCount())
}

func TestEraMiddlewareNilChecker(t *testing.T) {
	inner := &recorder{}

	h := NewEraMiddleware(nil)(inner)

	assert.Same(t, inner, h)
	assert.Equal(t, http.StatusNoContent, serve(h, withClaim(clippable(tokenclaims.AbilityTelemetryRead))).Code)
	assert.True(t, inner.called)
}
