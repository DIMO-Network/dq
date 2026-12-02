package app

import (
	"net/http"
	"slices"
)

// CORS lets the listed browser origins call the query surface, the way the
// login reads a car's documents with a dauth token from the browser. It sits
// outside the auth chain: a preflight from a listed origin carries no token,
// so it is answered here and never reaches the token checks; a real request
// gets Access-Control-Allow-Origin before the chain runs, so the browser can
// read a refusal too. Any other origin gets no CORS headers and the request
// passes through untouched, which leaves an ingress that adds its own for
// other origins working as before. Every response carries Vary: Origin so a
// shared cache never serves one origin's answer to another. Tokens travel in
// the Authorization and DPoP headers, never cookies, so credentials are not
// allowed. With no origins it returns next unchanged.
func CORS(origins []string) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		if len(origins) == 0 {
			return next
		}
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.Header().Add("Vary", "Origin")
			origin := r.Header.Get("Origin")
			if origin == "" || !slices.Contains(origins, origin) {
				next.ServeHTTP(w, r)
				return
			}
			w.Header().Set("Access-Control-Allow-Origin", origin)
			if r.Method == http.MethodOptions && r.Header.Get("Access-Control-Request-Method") != "" {
				w.Header().Set("Access-Control-Allow-Methods", "POST, GET, OPTIONS")
				w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type, DPoP")
				w.Header().Set("Access-Control-Max-Age", "600")
				w.WriteHeader(http.StatusNoContent)
				return
			}
			// Browsers hide response headers outside the CORS-safelisted set:
			// WWW-Authenticate says why a token or proof was refused, and
			// Retry-After when to come back from a 429.
			w.Header().Set("Access-Control-Expose-Headers", "WWW-Authenticate, Retry-After")
			next.ServeHTTP(w, r)
		})
	}
}
