package auth

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"math/big"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/DIMO-Network/dauth/pkg/tokenclaims"
	"github.com/DIMO-Network/dq/internal/era"
	"github.com/golang-jwt/jwt/v5"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func TestBearerFromMetadata(t *testing.T) {
	cases := []struct {
		name string
		md   metadata.MD
		want string
	}{
		{"no incoming metadata", nil, ""},
		{"Bearer scheme", metadata.Pairs("authorization", "Bearer tok123"), "tok123"},
		{"lowercase bearer", metadata.Pairs("authorization", "bearer tok123"), "tok123"},
		{"uppercase BEARER (case-insensitive)", metadata.Pairs("authorization", "BEARER tok123"), "tok123"},
		{"DPoP scheme", metadata.Pairs("authorization", "DPoP tok123"), "tok123"},
		{"raw token (no scheme)", metadata.Pairs("authorization", "tok123"), "tok123"},
		{"unrelated header", metadata.Pairs("other", "x"), ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			if tc.md != nil {
				ctx = metadata.NewIncomingContext(ctx, tc.md)
			}
			assert.Equal(t, tc.want, bearerFromMetadata(ctx))
		})
	}
}

func TestGRPCHasRawDataAccess(t *testing.T) {
	assert.True(t, grpcHasRawDataAccess(&tokenclaims.Token{Grants: []tokenclaims.Grant{
		{Subject: "did:dimo:car", Abilities: []string{tokenclaims.AbilityRawRead}},
	}}), "raw:read grants access")
	assert.False(t, grpcHasRawDataAccess(&tokenclaims.Token{Grants: []tokenclaims.Grant{
		{Subject: "did:dimo:car", Abilities: []string{tokenclaims.AbilityTelemetryRead, tokenclaims.AbilityLocationPrecise}},
	}}), "history abilities alone do not")
	assert.False(t, grpcHasRawDataAccess(&tokenclaims.Token{}), "no grants → no access")
}

var signingKey = sync.OnceValue(func() *rsa.PrivateKey {
	k, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		panic(err)
	}
	return k
})

// testIssuer serves a JWKS for signingKey and mints tokens under it.
type testIssuer struct{ srv *httptest.Server }

func newTestIssuer(t *testing.T) *testIssuer {
	t.Helper()
	pub := signingKey().PublicKey
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_ = json.NewEncoder(w).Encode(map[string]any{"keys": []map[string]string{{
			"kty": "RSA", "kid": "test", "use": "sig", "alg": "RS256",
			"n": base64.RawURLEncoding.EncodeToString(pub.N.Bytes()),
			"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(pub.E)).Bytes()),
		}}})
	}))
	t.Cleanup(srv.Close)
	return &testIssuer{srv: srv}
}

// interceptor builds the fetch interceptor against this issuer.
func (i *testIssuer) interceptor(t *testing.T, checker *era.Checker) grpc.UnaryServerInterceptor {
	t.Helper()
	log := zerolog.Nop()
	icpt, err := NewGRPCFetchAuthInterceptor(i.srv.URL, i.srv.URL+"/keys", "dq", true, checker, &log)
	require.NoError(t, err)
	return icpt
}

// mint signs tok's grants as an access token from this issuer.
func (i *testIssuer) mint(t *testing.T, tok *tokenclaims.Token) string {
	t.Helper()
	claims := *tok
	claims.RegisteredClaims = jwt.RegisteredClaims{
		Issuer:    i.srv.URL,
		Subject:   "did:dimo:developer",
		Audience:  jwt.ClaimStrings{"dq"},
		ExpiresAt: jwt.NewNumericDate(time.Now().Add(time.Hour)),
		IssuedAt:  tok.IssuedAt,
	}
	signed := jwt.NewWithClaims(jwt.SigningMethodRS256, &claims)
	signed.Header["kid"] = "test"
	raw, err := signed.SignedString(signingKey())
	require.NoError(t, err)
	return raw
}

// call runs one RPC through icpt with raw as its token and returns the claim
// the handler saw.
func call(icpt grpc.UnaryServerInterceptor, raw string) (*DQClaim, error) {
	ctx := metadata.NewIncomingContext(context.Background(), metadata.Pairs("authorization", "DPoP "+raw))
	var seen *DQClaim
	_, err := icpt(ctx, nil, &grpc.UnaryServerInfo{FullMethod: "/fetch.FetchService/Test"}, func(ctx context.Context, _ any) (any, error) {
		seen, _ = DQClaimFromContext(ctx)
		return nil, nil
	})
	return seen, err
}

func TestGRPCInterceptorEraStale(t *testing.T) {
	now := eraT0
	iss := newTestIssuer(t)
	icpt := iss.interceptor(t, newEraChecker(readerOf(soldAt(eraT0.Add(-time.Minute))), &now))

	_, err := call(icpt, iss.mint(t, clippable(tokenclaims.AbilityRawRead)))

	assert.Equal(t, codes.Unauthenticated, status.Code(err))
	assert.Equal(t, "token_stale", status.Convert(err).Message())
}

func TestGRPCInterceptorEraUnavailable(t *testing.T) {
	now := eraT0
	iss := newTestIssuer(t)
	icpt := iss.interceptor(t, newEraChecker(readerOf(unreachable()), &now))

	_, err := call(icpt, iss.mint(t, clippable(tokenclaims.AbilityRawRead)))

	assert.Equal(t, codes.Unavailable, status.Code(err))
	assert.Equal(t, "control_unavailable", status.Convert(err).Message())
}

func TestGRPCInterceptorStoresClippedClaim(t *testing.T) {
	now := eraT0
	iss := newTestIssuer(t)
	icpt := iss.interceptor(t, newEraChecker(readerOf(eraZero(), unreachable()), &now))
	raw := iss.mint(t, clippable(tokenclaims.AbilityRawRead))
	_, err := call(icpt, raw)
	require.NoError(t, err)

	now = eraT0.Add(time.Minute)
	claim, err := call(icpt, raw)

	require.NoError(t, err)
	require.NotNil(t, claim)
	require.Len(t, claim.Grants, 1)
	assert.Equal(t, clippedWindows, claim.Grants[0].Windows)
}

func TestGRPCInterceptorClosedEra(t *testing.T) {
	end := eraT0.Add(-time.Minute)
	now := eraT0
	iss := newTestIssuer(t)
	icpt := iss.interceptor(t, newEraChecker(readerOf(softDeletedAt(end)), &now))

	claim, err := call(icpt, iss.mint(t, eraless(eraT0.Add(-30*time.Second), tokenclaims.AbilityRawRead)))

	require.NoError(t, err)
	require.NotNil(t, claim)
	require.Len(t, claim.Grants, 1)
	assert.Equal(t, tokenclaims.Windows{{Start: ptr(eraT0.Add(-time.Hour)), End: ptr(end)}}, claim.Grants[0].Windows)

	_, err = call(icpt, iss.mint(t, eraless(end.Add(-time.Minute), tokenclaims.AbilityRawRead)))
	require.NoError(t, err, "minted before the end: the legacy path, REQUIRE_GRANT_ERA off")
}

func TestGRPCInterceptorNilChecker(t *testing.T) {
	iss := newTestIssuer(t)
	icpt := iss.interceptor(t, nil)

	claim, err := call(icpt, iss.mint(t, clippable(tokenclaims.AbilityRawRead)))

	require.NoError(t, err)
	require.NotNil(t, claim)
	assert.Len(t, claim.Grants, 2)
}
