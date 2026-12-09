package auth

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/DIMO-Network/dq/internal/era"
	"github.com/DIMO-Network/dq/internal/graph"
)

// NewEraMiddleware refuses a token whose grants were evaluated in a control
// era the vehicle has since left (era.Checker). It sits inside
// AddClaimHandler, after the JWT and DPoP checks, so it sees only bound
// tokens; a request without a claim passes through, for the directives to
// refuse. When the directory cannot be read, the claim is replaced by its
// clipped copy under both context keys. A nil checker returns next unchanged.
//
// It cannot be a GraphQL directive: a directive's refusal comes back as an
// error inside a 200, and token_stale must be a 401 that tells the client to
// exchange again.
func NewEraMiddleware(c *era.Checker) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if c == nil {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			claim, ok := DQClaimFromContext(r.Context())
			if !ok {
				next.ServeHTTP(w, r)
				return
			}
			tok, err := c.Check(r.Context(), &claim.Token)
			if err != nil {
				refuseEra(w, err)
				return
			}
			if tok != &claim.Token {
				clipped := &DQClaim{Token: *tok}
				ctx := context.WithValue(r.Context(), DQClaimContextKey{}, clipped)
				ctx = context.WithValue(ctx, graph.ClaimsContextKey{}, &clipped.Token)
				r = r.WithContext(ctx)
			}
			next.ServeHTTP(w, r)
		})
	}
}

// refuseEra answers 401 token_stale, which tells the client to exchange for a
// new token, or 503 control_unavailable, which tells it to retry.
func refuseEra(w http.ResponseWriter, err error) {
	if errors.Is(err, era.ErrStale) {
		w.Header().Set("WWW-Authenticate", `DPoP error="invalid_token", error_description="token_stale"`)
		writeError(w, http.StatusUnauthorized, era.ErrStale.Error(),
			"the vehicle's control has changed since this token was issued; exchange for a new one")
		return
	}
	// A directory outage short enough to matter here is usually over within
	// seconds.
	w.Header().Set("Retry-After", "5")
	writeError(w, http.StatusServiceUnavailable, era.ErrUnavailable.Error(),
		"the vehicle's control state cannot be read; retry shortly")
}

func writeError(w http.ResponseWriter, status int, code, description string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": code, "error_description": description})
}
