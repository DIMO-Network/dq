// documents_test.go covers the v2 car details read (accounts
// docs/superpowers/specs/2026-12-01-v2-car-details-contract.md, "dq: the
// read"). The owner of a did:dimo car reads the car's latest
// dimo.document.thing.definition, the document din stored for it, with
// latestCloudEvent and a dauth exchange token for documents:read: DPoP-bound,
// aud dq. The requests go through the middleware app.New serves /query
// behind, in the same order, from a browser origin the login runs on.
package tests

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	gqlhandler "github.com/99designs/gqlgen/graphql/handler"
	"github.com/99designs/gqlgen/graphql/handler/transport"
	"github.com/DIMO-Network/dauth/pkg/tokenclaims"
	"github.com/DIMO-Network/did-directory/pkg/dpop"
	"github.com/DIMO-Network/dq/internal/app"
	"github.com/DIMO-Network/dq/internal/auth"
	"github.com/DIMO-Network/dq/internal/graph"
	"github.com/DIMO-Network/dq/internal/service/duck"
	"github.com/DIMO-Network/server-garage/pkg/gql/errorhandler"
	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	docCar      = "did:dimo:EiBn2rTVzTD3ql9H6hDW2a1X7Yoo8L7ToQFmVoOKcDuGrA"
	docOtherCar = "did:dimo:EiDq9mV3pXc6rT1hW2yZ8bN4kL7aQ5sE0uJ3fG6dH9iK2w"
	docOwner    = "did:dimo:EiAq1wE2rT3yU4iO5pA6sD7fG8hJ9kL0zX1cV2bN3mQ4wE"
	thingDef    = "dimo.document.thing.definition"
	docIssuer   = "https://dauth.example"
	docPublic   = "https://dq.example"
	loginOrigin = "https://login.dev.dimo.org"
)

// latestThingDefinition is the read the login sends, verbatim.
const latestThingDefinition = `query LatestThingDefinition($subject: String!) {
  latestCloudEvent(subject: $subject, filter: {type: "dimo.document.thing.definition"}) {
    header { id type subject source producer time }
    data
  }
}`

type docResponse struct {
	Data *struct {
		LatestCloudEvent *struct {
			Header struct {
				ID       string    `json:"id"`
				Type     string    `json:"type"`
				Subject  string    `json:"subject"`
				Source   string    `json:"source"`
				Producer string    `json:"producer"`
				Time     time.Time `json:"time"`
			} `json:"header"`
			Data json.RawMessage `json:"data"`
		} `json:"latestCloudEvent"`
	} `json:"data"`
	Errors []struct {
		Message    string         `json:"message"`
		Extensions map[string]any `json:"extensions"`
	} `json:"errors"`
}

// docHarness is dq's /query behind its real token checks: dauth's JWKS, the
// JWT middleware for aud dq, the DPoP binding, the claims handler and CORS.
type docHarness struct {
	signer *rsa.PrivateKey
	dq     *httptest.Server
	key    *dpop.Key
}

func newDocHarness(t *testing.T, svc *duck.Service) *docHarness {
	t.Helper()
	signer, err := rsa.GenerateKey(rand.Reader, 2048)
	require.NoError(t, err)
	jwks := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]any{{
			"kty": "RSA", "kid": "dauth-1", "use": "sig", "alg": "RS256",
			"n": base64.RawURLEncoding.EncodeToString(signer.N.Bytes()),
			"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(signer.E)).Bytes()),
		}}})
	}))
	t.Cleanup(jwks.Close)

	jwtMiddleware, err := auth.NewJWTMiddleware(docIssuer, jwks.URL+"/keys", "dq")
	require.NoError(t, err)
	dpopMiddleware := auth.NewDPoPMiddleware(docPublic, dpop.NewVerifier())

	checker := &auth.Checker{}
	cfg := graph.Config{Resolvers: &graph.Resolver{EventService: duck.NewLakeEventService(svc, nil, nil, "")}}
	cfg.Directives.RequiresVehicleToken = checker.VehicleTokenCheck
	cfg.Directives.RequiresAllOfPrivileges = checker.AllOfPrivilegeCheck
	cfg.Directives.RequiresOneOfPrivilege = checker.OneOfPrivilegeCheck
	cfg.Directives.IsSignal = passDirective
	cfg.Directives.HasAggregation = passDirective
	cfg.Directives.McpHide = passDirective
	srv := gqlhandler.New(graph.NewExecutableSchema(cfg))
	srv.AddTransport(transport.POST{})
	srv.SetErrorPresenter(errorhandler.ErrorPresenter)

	cors := app.CORS([]string{loginOrigin, "http://localhost:3000"})
	mux := http.NewServeMux()
	mux.Handle("/query", cors(jwtMiddleware.CheckJWT(dpopMiddleware(auth.AddClaimHandler(srv)))))
	dq := httptest.NewServer(mux)
	t.Cleanup(dq.Close)

	key, err := dpop.GenerateKey()
	require.NoError(t, err)
	return &docHarness{signer: signer, dq: dq, key: key}
}

// token mints what dauth's /exchange would: RS256, sub the caller, cnf.jkt
// the caller's DPoP key, and the grants.
func (h *docHarness) token(t *testing.T, aud string, grants ...tokenclaims.Grant) string {
	t.Helper()
	now := time.Now()
	claims := tokenclaims.Token{
		RegisteredClaims: jwt.RegisteredClaims{
			Issuer:    docIssuer,
			Subject:   docOwner,
			Audience:  jwt.ClaimStrings{aud},
			IssuedAt:  jwt.NewNumericDate(now),
			NotBefore: jwt.NewNumericDate(now),
			ExpiresAt: jwt.NewNumericDate(now.Add(5 * time.Minute)),
			ID:        uuid.NewString(),
		},
		Confirmation: &tokenclaims.Confirmation{JKT: h.key.Thumbprint()},
		Grants:       grants,
	}
	tok := jwt.NewWithClaims(jwt.SigningMethodRS256, claims)
	tok.Header["kid"] = "dauth-1"
	signed, err := tok.SignedString(h.signer)
	require.NoError(t, err)
	return signed
}

// post sends the login's request: POST /query with the token under the DPoP
// scheme and a fresh proof for POST https://dq.example/query, dq's
// PUBLIC_BASE_URL. withProof false leaves the DPoP header off.
func (h *docHarness) post(t *testing.T, token string, withProof bool, query string, vars map[string]any) (docReply, docResponse) {
	t.Helper()
	body, err := json.Marshal(map[string]any{"query": query, "variables": vars})
	require.NoError(t, err)
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, h.dq.URL+"/query", bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Origin", loginOrigin)
	req.Header.Set("Authorization", "DPoP "+token)
	if withProof {
		proof, err := h.key.Proof(http.MethodPost, docPublic+"/query", token, time.Now())
		require.NoError(t, err)
		req.Header.Set("DPoP", proof)
	}
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer resp.Body.Close() //nolint:errcheck
	var out docResponse
	if resp.StatusCode == http.StatusOK {
		require.NoError(t, json.NewDecoder(resp.Body).Decode(&out))
	}
	return docReply{StatusCode: resp.StatusCode, Header: resp.Header}, out
}

// docReply is the part of dq's HTTP response the tests look at besides the
// GraphQL body.
type docReply struct {
	StatusCode int
	Header     http.Header
}

// seedDocument writes a document the way din's sink does: the car as
// subject, the owner's DID as source and producer, the JSON data inline.
func seedDocument(t *testing.T, svc *duck.Service, id, subject, typ string, at time.Time, data string) {
	t.Helper()
	_, err := svc.DB().ExecContext(context.Background(),
		`INSERT INTO lake.raw_events (subject, "time", type, id, source, producer, data_content_type, data_version, extras, data)
		 VALUES (?, ?, ?, ?, ?, ?, 'application/json', '', '{}', ?)`,
		subject, at.UTC().Truncate(time.Millisecond), typ, id, docOwner, docOwner, data)
	require.NoError(t, err)
}

func documentsRead(subject string, from time.Time) tokenclaims.Grant {
	return tokenclaims.Grant{
		Subject:   subject,
		Abilities: []string{tokenclaims.AbilityDocumentsRead},
		Windows:   tokenclaims.Windows{{Start: &from}},
	}
}

func requireRefused(t *testing.T, resp docReply, out docResponse) {
	t.Helper()
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.NotNil(t, out.Data)
	assert.Nil(t, out.Data.LatestCloudEvent)
	require.Len(t, out.Errors, 1)
	assert.Equal(t, errorhandler.CodeUnauthorized, out.Errors[0].Extensions["code"], out.Errors[0].Message)
}

func TestDocuments_ControllerReadsThingDefinition(t *testing.T) {
	svc := newLakeService(t, t.TempDir())
	h := newDocHarness(t, svc)

	// The owner's era over the car began a day ago; the org host bounds
	// documents:read to it.
	era := time.Now().UTC().Add(-24 * time.Hour).Truncate(time.Second)
	// A definition from before the owner's era, then two of its own.
	seedDocument(t, svc, "def-before", docCar, thingDef, era.Add(-time.Hour), `{"name":"Previous owner's"}`)
	seedDocument(t, svc, "def-1", docCar, thingDef, era.Add(time.Hour), `{"name":"My car"}`)
	seedDocument(t, svc, "def-2", docCar, thingDef, era.Add(2*time.Hour),
		`{"name":"Truck","make":"Ford","model":"F-150","year":2021,"vin":"1FTFW1E50MFA00001","definitionId":"ford_f-150_2021"}`)
	// Newer events of other types: the type filter must skip them.
	seedDocument(t, svc, "reg-1", docCar, "dimo.document.vehicle.registration", era.Add(3*time.Hour), `{"state":"CA"}`)
	seedRawStatus(t, svc.DB(), "status-1", docCar, era.Add(4*time.Hour), speedAt(era.Add(4*time.Hour), 50))
	// Another car's definition.
	seedDocument(t, svc, "other-def", docOtherCar, thingDef, era.Add(time.Hour), `{"name":"Not mine"}`)

	vars := map[string]any{"subject": docCar}

	t.Run("the controller gets the latest thing definition", func(t *testing.T) {
		resp, out := h.post(t, h.token(t, "dq", documentsRead(docCar, era)), true, latestThingDefinition, vars)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		assert.Equal(t, loginOrigin, resp.Header.Get("Access-Control-Allow-Origin"))
		require.Empty(t, out.Errors)
		require.NotNil(t, out.Data)
		ev := out.Data.LatestCloudEvent
		require.NotNil(t, ev)
		assert.Equal(t, "def-2", ev.Header.ID)
		assert.Equal(t, thingDef, ev.Header.Type, "the newer registration and status events are other types")
		assert.Equal(t, docCar, ev.Header.Subject)
		assert.Equal(t, docOwner, ev.Header.Source)
		assert.Equal(t, docOwner, ev.Header.Producer)
		assert.True(t, era.Add(2*time.Hour).Equal(ev.Header.Time), "time %s", ev.Header.Time)
		assert.JSONEq(t,
			`{"name":"Truck","make":"Ford","model":"F-150","year":2021,"vin":"1FTFW1E50MFA00001","definitionId":"ford_f-150_2021"}`,
			string(ev.Data))
	})

	t.Run("a token for another vehicle is refused", func(t *testing.T) {
		resp, out := h.post(t, h.token(t, "dq", documentsRead(docOtherCar, era)), true, latestThingDefinition, vars)
		requireRefused(t, resp, out)
	})

	t.Run("a token without documents:read is refused", func(t *testing.T) {
		telemetry := tokenclaims.Grant{
			Subject: docCar, Abilities: []string{tokenclaims.AbilityTelemetryRead, tokenclaims.AbilityEventsRead},
			Windows: tokenclaims.Windows{{Start: &era}},
		}
		resp, out := h.post(t, h.token(t, "dq", telemetry), true, latestThingDefinition, vars)
		requireRefused(t, resp, out)
	})

	t.Run("documents:read reads only documents", func(t *testing.T) {
		tok := documentsRead(docCar, era)
		for name, filter := range map[string]string{
			"no type":            `{}`,
			"a telemetry type":   `{type: "dimo.status"}`,
			"a mix":              `{types: ["dimo.document.thing.definition", "dimo.status"]}`,
			"the bare prefix":    `{type: "dimo.document."}`,
			"an attestation":     `{type: "dimo.attestation"}`,
			"a prefix lookalike": `{type: "dimo.documentary"}`,
		} {
			t.Run(name, func(t *testing.T) {
				q := `query($subject: String!) { latestCloudEvent(subject: $subject, filter: ` + filter + `) { header { id } data } }`
				resp, out := h.post(t, h.token(t, "dq", tok), true, q, vars)
				requireRefused(t, resp, out)
			})
		}
	})

	t.Run("no document is null", func(t *testing.T) {
		// A third car the owner controls, with nothing written about it.
		empty := "did:dimo:EiC3vB8nM1qW4eR7tY0uI3oP6aS9dF2gH5jK8lZ1xC4vB7"
		resp, out := h.post(t, h.token(t, "dq", documentsRead(empty, era)), true, latestThingDefinition,
			map[string]any{"subject": empty})
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Empty(t, out.Errors)
		require.NotNil(t, out.Data)
		assert.Nil(t, out.Data.LatestCloudEvent)
	})

	t.Run("a definition from before the token's windows is not served", func(t *testing.T) {
		// The other car's only definition is an hour into the era; a token
		// whose era starts after it reads nothing.
		later := era.Add(2 * time.Hour)
		resp, out := h.post(t, h.token(t, "dq", documentsRead(docOtherCar, later)), true, latestThingDefinition,
			map[string]any{"subject": docOtherCar})
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Empty(t, out.Errors)
		require.NotNil(t, out.Data)
		assert.Nil(t, out.Data.LatestCloudEvent)
	})

	t.Run("raw:read still reads documents", func(t *testing.T) {
		raw := tokenclaims.Grant{Subject: docCar, Abilities: []string{tokenclaims.AbilityRawRead}, Windows: tokenclaims.Windows{{Start: &era}}}
		resp, out := h.post(t, h.token(t, "dq", raw), true, latestThingDefinition, vars)
		require.Equal(t, http.StatusOK, resp.StatusCode)
		require.Empty(t, out.Errors)
		require.NotNil(t, out.Data)
		require.NotNil(t, out.Data.LatestCloudEvent)
		assert.Equal(t, "def-2", out.Data.LatestCloudEvent.Header.ID)
	})

	t.Run("the token must be for dq and DPoP-bound", func(t *testing.T) {
		resp, _ := h.post(t, h.token(t, "din", documentsRead(docCar, era)), true, latestThingDefinition, vars)
		assert.Equal(t, http.StatusUnauthorized, resp.StatusCode, "aud din")
		assert.Equal(t, loginOrigin, resp.Header.Get("Access-Control-Allow-Origin"), "the browser can read the refusal")

		resp, _ = h.post(t, h.token(t, "dq", documentsRead(docCar, era)), false, latestThingDefinition, vars)
		assert.Equal(t, http.StatusUnauthorized, resp.StatusCode, "no DPoP proof")
	})
}

func TestDocuments_BrowserPreflight(t *testing.T) {
	h := newDocHarness(t, newLakeService(t, t.TempDir()))
	preflight := func(origin string) docReply {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodOptions, h.dq.URL+"/query", nil)
		require.NoError(t, err)
		req.Header.Set("Origin", origin)
		req.Header.Set("Access-Control-Request-Method", http.MethodPost)
		req.Header.Set("Access-Control-Request-Headers", "authorization,content-type,dpop")
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		_ = resp.Body.Close()
		return docReply{StatusCode: resp.StatusCode, Header: resp.Header}
	}
	for _, origin := range []string{loginOrigin, "http://localhost:3000"} {
		resp := preflight(origin)
		assert.Equal(t, http.StatusNoContent, resp.StatusCode, origin)
		assert.Equal(t, origin, resp.Header.Get("Access-Control-Allow-Origin"))
		assert.Contains(t, resp.Header.Get("Access-Control-Allow-Methods"), http.MethodPost)
		for _, hdr := range []string{"Authorization", "Content-Type", "DPoP"} {
			assert.Contains(t, resp.Header.Get("Access-Control-Allow-Headers"), hdr)
		}
	}
	resp := preflight("https://elsewhere.example")
	assert.Empty(t, resp.Header.Get("Access-Control-Allow-Origin"), "an origin not listed gets no CORS headers")
}
