package app

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestCORS(t *testing.T) {
	reached := 0
	next := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		reached++
		w.WriteHeader(http.StatusUnauthorized)
	})
	h := CORS([]string{"https://login.dev.dimo.org", "http://localhost:3000"})(next)
	serve := func(method, origin string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, "/query", nil)
		if origin != "" {
			req.Header.Set("Origin", origin)
		}
		if method == http.MethodOptions {
			req.Header.Set("Access-Control-Request-Method", http.MethodPost)
		}
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		return rec
	}

	t.Run("preflight from a listed origin is answered here", func(t *testing.T) {
		reached = 0
		rec := serve(http.MethodOptions, "http://localhost:3000")
		assert.Equal(t, http.StatusNoContent, rec.Code)
		assert.Zero(t, reached, "a preflight carries no token and never reaches the auth chain")
		assert.Equal(t, "http://localhost:3000", rec.Header().Get("Access-Control-Allow-Origin"))
		assert.Equal(t, "POST, GET, OPTIONS", rec.Header().Get("Access-Control-Allow-Methods"))
		assert.Equal(t, "Authorization, Content-Type, DPoP", rec.Header().Get("Access-Control-Allow-Headers"))
		assert.Equal(t, "600", rec.Header().Get("Access-Control-Max-Age"))
		assert.Equal(t, "Origin", rec.Header().Get("Vary"))
	})

	t.Run("a request from a listed origin can read the answer, refusals included", func(t *testing.T) {
		reached = 0
		rec := serve(http.MethodPost, "https://login.dev.dimo.org")
		assert.Equal(t, 1, reached)
		assert.Equal(t, http.StatusUnauthorized, rec.Code)
		assert.Equal(t, "https://login.dev.dimo.org", rec.Header().Get("Access-Control-Allow-Origin"))
		assert.Equal(t, "WWW-Authenticate, Retry-After", rec.Header().Get("Access-Control-Expose-Headers"))
		assert.Empty(t, rec.Header().Get("Access-Control-Allow-Credentials"), "tokens travel in headers, never cookies")
	})

	t.Run("other origins get no CORS headers", func(t *testing.T) {
		for _, origin := range []string{"https://elsewhere.example", "https://login.dev.dimo.org.elsewhere.example", ""} {
			reached = 0
			rec := serve(http.MethodOptions, origin)
			assert.Equal(t, 1, reached, "%q: passed on untouched", origin)
			assert.Empty(t, rec.Header().Get("Access-Control-Allow-Origin"), origin)
			assert.Equal(t, "Origin", rec.Header().Get("Vary"), "%q: a shared cache keys on Origin", origin)
		}
	})

	t.Run("no origins configured leaves the handler as it was", func(t *testing.T) {
		reached = 0
		rec := httptest.NewRecorder()
		req := httptest.NewRequest(http.MethodOptions, "/query", nil)
		req.Header.Set("Origin", "https://login.dev.dimo.org")
		CORS(nil)(next).ServeHTTP(rec, req)
		assert.Equal(t, 1, reached)
		assert.Empty(t, rec.Header().Get("Access-Control-Allow-Origin"))
		assert.Empty(t, rec.Header().Get("Vary"))
	})
}
