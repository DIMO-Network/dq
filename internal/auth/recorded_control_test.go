package auth

// A contract test on recorded answers. The v2 e2e harness's move-sale run
// (v2-e2e-harness evidence/move-sale-2026-12-13.txt, steps S1 to S3, on
// did-directory da01edc and dauth 5a08c7c) recorded the directory's
// GET /<car>/control answers and dauth's exchange grants for two chains:
//
//   - car X, sold B→C protected and hard-deleted by C (S1, S2): the walk stops
//     at C's era, so hardDeletedFrom is the sale and B's era stays;
//   - car Y, sold A→B erasable and hard-deleted by B (S3): the walk crosses the
//     sale to the genesis era, so hardDeletedFrom is absent.
//
// testdata/move-sale-2026-12-13-control.json holds them verbatim. The harness
// recorded each /control body as its eraView, which renames two fields and
// drops the did (the file's "shape" says how); directoryBody puts them back,
// so the real directory client decodes what the directory served. The tokens
// are the recorded grants, decoded into dauth's tokenclaims.

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/DIMO-Network/dauth/pkg/tokenclaims"
	"github.com/DIMO-Network/did-directory/pkg/client"
	"github.com/DIMO-Network/did-directory/pkg/control"
	"github.com/DIMO-Network/dq/internal/coverage"
	"github.com/DIMO-Network/dq/internal/era"
	"github.com/DIMO-Network/dq/internal/graph"
	"github.com/golang-jwt/jwt/v5"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// recordedExchange is a recorded /exchange answer: the grants of the token
// dauth minted.
type recordedExchange struct {
	Status int                 `json:"status"`
	Grants []tokenclaims.Grant `json:"grants"`
	Exp    time.Time           `json:"exp"`
}

// token is the exchange's token, with its grants and an iat two hours (the
// history TTL) before its exp.
func (x recordedExchange) token() *tokenclaims.Token {
	tok := &tokenclaims.Token{Confirmation: &tokenclaims.Confirmation{JKT: "thumbprint"}}
	tok.Grants = slices.Clone(x.Grants)
	tok.IssuedAt = jwt.NewNumericDate(x.Exp.Add(-2 * time.Hour))
	return tok
}

type recordedDeletion struct {
	DeletedAt time.Time `json:"deletedAt"`
}

// recordedTransfer is the sale's dimo_transfer as the directory logged it.
type recordedTransfer struct {
	Operation struct {
		Type     string `json:"type"`
		Services map[string]struct {
			Type     string `json:"type"`
			Endpoint string `json:"endpoint"`
		} `json:"services"`
	} `json:"operation"`
}

// priorEra is the transfer's prior-era marker endpoint.
func (r recordedTransfer) priorEra(t *testing.T) string {
	t.Helper()
	require.Equal(t, "dimo_transfer", r.Operation.Type)
	require.Len(t, r.Operation.Services, 1)
	m, ok := r.Operation.Services["dimo_prior_era"]
	require.True(t, ok)
	require.Equal(t, "DimoPriorEraMode", m.Type)
	return m.Endpoint
}

type recordedRun struct {
	Pins map[string]string `json:"pins"`
	S1   struct {
		Car                 string           `json:"car"`
		Transfer            recordedTransfer `json:"transfer_operation"`
		Control             json.RawMessage  `json:"control"`
		CControllerExchange recordedExchange `json:"C_controller_exchange"`
		CSummaryExchange    recordedExchange `json:"C_summary_exchange"`
		BControllerExchange recordedExchange `json:"B_controller_exchange"`
	} `json:"S1"`
	S2 struct {
		Car                 string           `json:"car"`
		Deletion            recordedDeletion `json:"deletion"`
		Control             json.RawMessage  `json:"control"`
		BControllerExchange recordedExchange `json:"B_controller_exchange"`
		CSummaryExchange    recordedExchange `json:"C_summary_exchange_after_the_delete (recorded)"`
	} `json:"S2"`
	S3 struct {
		Car                       string           `json:"car"`
		Transfer                  recordedTransfer `json:"transfer_operation"`
		Deletion                  recordedDeletion `json:"deletion"`
		ControlAfterTheSale       json.RawMessage  `json:"control_after_the_sale"`
		Control                   json.RawMessage  `json:"control"`
		AControllerExchangeBefore recordedExchange `json:"A_controller_exchange_before"`
	} `json:"S3"`
}

func loadRecordedRun(t *testing.T) *recordedRun {
	t.Helper()
	raw, err := os.ReadFile("testdata/move-sale-2026-12-13-control.json")
	require.NoError(t, err)
	var run recordedRun
	require.NoError(t, json.Unmarshal(raw, &run))
	require.Equal(t, map[string]string{"did-directory": "da01edc", "dauth": "5a08c7c"}, run.Pins)
	return &run
}

// directoryBody turns a recorded eraView back into the /control body the
// directory served for car: each era's n is its number and its commitment its
// controlCommitment, and the did is the car's. Every other field, timestamps
// included, goes through as recorded.
func directoryBody(t *testing.T, car string, view json.RawMessage) []byte {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader(view))
	dec.UseNumber()
	var body map[string]any
	require.NoError(t, dec.Decode(&body))
	eras, ok := body["eras"].([]any)
	require.True(t, ok, "eras")
	for _, e := range eras {
		m := e.(map[string]any)
		require.Contains(t, m, "n")
		require.Contains(t, m, "commitment")
		m["number"], m["controlCommitment"] = m["n"], m["commitment"]
		delete(m, "n")
		delete(m, "commitment")
	}
	body["did"] = car
	out, err := json.Marshal(body)
	require.NoError(t, err)
	return out
}

// recordedDirectory serves GET /<car>/control with body, as the directory did.
func recordedDirectory(t *testing.T, car string, body []byte) *client.Client {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/"+car+"/control" {
			http.NotFound(w, r)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write(body)
	}))
	t.Cleanup(srv.Close)
	return client.New(srv.URL)
}

// recordedChecker is the era checker on the real directory client, reading
// the recorded /control for car, at the clock now.
func recordedChecker(t *testing.T, car string, view json.RawMessage, requireEra bool, now time.Time) *era.Checker {
	t.Helper()
	log := zerolog.Nop()
	c := era.NewChecker(recordedDirectory(t, car, directoryBody(t, car, view)), requireEra, &log)
	c.SetClock(func() time.Time { return now })
	return c
}

// decodeRecorded reads the recorded /control through the real client.
func decodeRecorded(t *testing.T, car string, view json.RawMessage) *control.State {
	t.Helper()
	st, err := recordedDirectory(t, car, directoryBody(t, car, view)).Control(context.Background(), car)
	require.NoError(t, err)
	return st
}

// withEra is tok with every grant stamped with era n (nil for none).
func withEra(tok *tokenclaims.Token, n *uint64) *tokenclaims.Token {
	out := *tok
	out.Grants = slices.Clone(tok.Grants)
	for i := range out.Grants {
		out.Grants[i].Era = n
	}
	return &out
}

// throughMiddleware runs tok through the era middleware on c and returns the
// response and the claim the next handler was handed.
func throughMiddleware(c *era.Checker, tok *tokenclaims.Token) (*httptest.ResponseRecorder, *recorder) {
	inner := &recorder{}
	w := serve(NewEraMiddleware(c)(inner), withClaim(tok))
	return w, inner
}

// gatedFields are the schema's fields that carry @requiresVehicleToken, with
// whether each takes a from/to range.
func gatedFields(t *testing.T) map[string]bool {
	t.Helper()
	s := graph.NewExecutableSchema(graph.Config{}).Schema()
	out := map[string]bool{}
	for _, def := range s.Types {
		for _, f := range def.Fields {
			if f.Directives.ForName("requiresVehicleToken") == nil {
				continue
			}
			out[def.Name+"."+f.Name] = f.Arguments.ForName(fromArg) != nil && f.Arguments.ForName(toArg) != nil
		}
	}
	for _, want := range []string{"signals", "signalsLatest", "availableSignals", "dataSummary", "signalsSnapshot",
		"latestSignals", "events", "segments", "dailyActivity"} {
		require.Contains(t, out, "Query."+want, "the schema gates %s", want)
	}
	return out
}

// fieldArgs are a gated field's arguments: the subject, and a range when it
// takes one.
func fieldArgs(subject string, ranged bool, from, to time.Time) map[string]any {
	args := map[string]any{subjectArg: subject}
	if ranged {
		args[fromArg], args[toArg] = from, to
	}
	return args
}

// eraRefusal is the era checker's refusal of a grant in a hard-deleted era.
func eraRefusal(n uint64) string { return "was hard-deleted in era " + strconv.FormatUint(n, 10) }

// Car X, protected: C's hard delete covers C's era only. Every token naming
// it is token_stale with the era refusal, whatever it was minted for; B's
// era stays readable through the grant the host now mints without an era.
func TestRecordedControl_ProtectedChain(t *testing.T) {
	run := loadRecordedRun(t)
	car := run.S2.Car
	sale := time.Date(2026, 12, 14, 4, 42, 40, 0, time.UTC)
	require.Equal(t, car, run.S1.Car)
	require.Equal(t, "protected", run.S1.Transfer.priorEra(t))

	st := decodeRecorded(t, car, run.S2.Control)
	assert.Equal(t, car, st.DID)
	require.True(t, st.Deactivated)
	require.True(t, st.HardDeleted)
	require.NotNil(t, st.HardDeletedFrom)
	require.Len(t, st.Eras, 2)
	require.NotNil(t, st.Eras[1].Start)
	assert.Equal(t, sale, *st.HardDeletedFrom, "the walk stops at the protected sale")
	assert.Equal(t, *st.Eras[1].Start, *st.HardDeletedFrom, "C's era starts where the deleted history does")
	covered := map[uint64]bool{0: false, 1: true}

	// The host read the delete 30 s after it: the clock of the recorded
	// exchanges after it.
	now := run.S2.Deletion.DeletedAt.Add(30 * time.Second)
	for _, requireEra := range []bool{false, true} {
		c := recordedChecker(t, car, run.S2.Control, requireEra, now)

		// Every era: a token naming it. A covered era is refused by the
		// hard delete; B's is refused only because no era is in force on a
		// deleted car (the host names none for it any more).
		for _, e := range st.Eras {
			tok := withEra(run.S1.CControllerExchange.token(), &e.Number)
			_, err := c.Check(context.Background(), tok)
			require.ErrorIs(t, err, era.ErrStale, "era %d", e.Number)
			if covered[e.Number] {
				assert.ErrorContains(t, err, eraRefusal(e.Number))
			} else {
				assert.NotContains(t, err.Error(), "hard-deleted", "era %d is not the delete's", e.Number)
			}
		}

		// The recorded tokens from before the delete, all minted in C's era:
		// C's own, the summary grant B gave C, and B's retained history.
		for name, x := range map[string]recordedExchange{
			"C's controller token":      run.S1.CControllerExchange,
			"C's summary token":         run.S1.CSummaryExchange,
			"B's token for its own era": run.S1.BControllerExchange,
		} {
			require.Equal(t, uint64(1), *x.Grants[0].Era, name)
			w, inner := throughMiddleware(c, x.token())
			assert.Equal(t, http.StatusUnauthorized, w.Code, name)
			assert.Equal(t, "token_stale", errorCode(t, w), name)
			assert.False(t, inner.called, name)
		}

		// B's controller token after the delete carries no era: B's era is
		// served whole, as the deleted history starts where it ends.
		bTok := run.S2.BControllerExchange.token()
		require.Nil(t, bTok.Grants[0].Era)
		w, inner := throughMiddleware(c, bTok)
		require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
		require.Len(t, inner.claim.Grants, 1)
		assert.Equal(t, tokenclaims.Windows{{End: &sale}}, inner.claim.Grants[0].Windows, "B's era, from null to the sale")
		assert.Equal(t, []string{tokenclaims.AbilityTelemetryRead}, inner.claim.Grants[0].Abilities)

		// Read before the tombstone's effectiveAt, C's era is still the era
		// in force, so only the hard delete refuses C's token.
		early := recordedChecker(t, car, run.S2.Control, requireEra, run.S2.Deletion.DeletedAt.Add(-5*time.Second))
		_, err := early.Check(context.Background(), run.S1.CControllerExchange.token())
		require.ErrorIs(t, err, era.ErrStale)
		assert.ErrorContains(t, err, eraRefusal(1))

		// C's summary token after the delete passes the era check (it covers
		// only B's era) and reads nothing on any gated field.
		sTok := run.S2.CSummaryExchange.token()
		require.Equal(t, []string{"summary:read"}, sTok.Grants[0].Abilities)
		w, inner = throughMiddleware(c, sTok)
		require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
		refusedOnEveryGatedField(t, car, &inner.claim.Token, sale.Add(-2*time.Minute), sale.Add(-time.Minute))
	}
}

// Car Y, erasable: B's hard delete crosses the sale A consented to, to the
// genesis era. Every era is refused, A's included, with or without an era.
func TestRecordedControl_ErasableChain(t *testing.T) {
	run := loadRecordedRun(t)
	car := run.S3.Car
	require.Equal(t, "erasable", run.S3.Transfer.priorEra(t))

	before := decodeRecorded(t, car, run.S3.ControlAfterTheSale)
	require.False(t, before.HardDeleted)
	require.Len(t, before.Eras, 2)

	st := decodeRecorded(t, car, run.S3.Control)
	assert.Equal(t, car, st.DID)
	require.True(t, st.Deactivated)
	require.True(t, st.HardDeleted)
	assert.Nil(t, st.HardDeletedFrom, "the walk crossed the erasable sale: the whole history")
	require.Len(t, st.Eras, 2)

	now := run.S3.Deletion.DeletedAt.Add(30 * time.Second)
	aTok := run.S3.AControllerExchangeBefore.token()
	require.Equal(t, uint64(0), *aTok.Grants[0].Era, "A's recorded token names its own era")
	for _, requireEra := range []bool{false, true} {
		c := recordedChecker(t, car, run.S3.Control, requireEra, now)

		// Every era the state holds: a token naming it is the era refusal.
		for _, e := range st.Eras {
			_, err := c.Check(context.Background(), withEra(aTok, &e.Number))
			require.ErrorIs(t, err, era.ErrStale, "era %d", e.Number)
			assert.ErrorContains(t, err, eraRefusal(e.Number))
		}

		// A's recorded token itself, era 0.
		w, inner := throughMiddleware(c, aTok)
		assert.Equal(t, http.StatusUnauthorized, w.Code)
		assert.Equal(t, "token_stale", errorCode(t, w))
		assert.False(t, inner.called)

		// Without an era, as the host would mint A's history after a
		// protected sale: nothing is left before the cut.
		end := *st.Eras[0].End
		eraless := withEra(aTok, nil)
		eraless.Grants[0].Windows = tokenclaims.Windows{{End: &end}}
		_, err := c.Check(context.Background(), eraless)
		require.ErrorIs(t, err, era.ErrStale)
		assert.ErrorContains(t, err, "hard-deleted from genesis")
	}
}

// After the protected sale (S1), before any delete: C's summary token, on the
// era in force, passes the era check and reads nothing on any gated field; a
// token holding C's own grant beside it keeps exactly C's data coverage, as
// summary:read widens nothing.
func TestRecordedControl_SummaryToken(t *testing.T) {
	run := loadRecordedRun(t)
	car := run.S1.Car
	sale := time.Date(2026, 12, 14, 4, 42, 40, 0, time.UTC)
	st := decodeRecorded(t, car, run.S1.Control)
	require.False(t, st.Deactivated)
	require.Len(t, st.Eras, 2)
	require.Equal(t, sale, *st.Eras[1].Start)

	now := run.S1.CSummaryExchange.Exp.Add(-2 * time.Hour)
	summary := run.S1.CSummaryExchange.token()
	require.Equal(t, []string{"summary:read"}, summary.Grants[0].Abilities)
	require.Equal(t, tokenclaims.Windows{{End: &sale}}, summary.Grants[0].Windows, "the summary grant covers B's era")

	mixed := run.S1.CControllerExchange.token()
	mixed.Grants = append(mixed.Grants, summary.Grants...)
	cOwn := run.S1.CControllerExchange.Grants[0].Windows
	require.Equal(t, tokenclaims.Windows{{Start: &sale}}, cOwn, "C's own coverage starts at the sale")

	for _, requireEra := range []bool{false, true} {
		c := recordedChecker(t, car, run.S1.Control, requireEra, now)

		w, inner := throughMiddleware(c, summary)
		require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
		refusedOnEveryGatedField(t, car, &inner.claim.Token, sale.Add(-2*time.Minute), sale.Add(-time.Minute))

		w, inner = throughMiddleware(c, mixed)
		require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
		checker := &Checker{Now: func() time.Time { return now }}
		for field, ranged := range gatedFields(t) {
			// C's era: served, and the coverage handed on is C's alone.
			ctx, root := ctxFor(&inner.claim.Token, fieldArgs(car, ranged, sale.Add(time.Minute), sale.Add(2*time.Minute)), false)
			var handed tokenclaims.Windows
			_, err := checker.VehicleTokenCheck(ctx, nil, func(ctx context.Context) (any, error) {
				handed, _ = coverage.Windows(ctx)
				return "ok", nil
			})
			require.NoError(t, err, field)
			assert.Equal(t, cOwn, handed, "%s: summary:read adds no coverage", field)
			if ranged {
				assert.Equal(t, sale.Add(time.Minute), root.Args[fromArg], field)
			}

			// B's era, which only the summary grant names: nothing.
			if ranged {
				ctx, _ = ctxFor(&inner.claim.Token, fieldArgs(car, true, sale.Add(-2*time.Minute), sale.Add(-time.Minute)), false)
				_, err = checker.VehicleTokenCheck(ctx, nil, pass)
				assert.ErrorContains(t, err, "covers nothing", field)
			}
		}
	}
}

// refusedOnEveryGatedField asserts that tok, holding only summary:read for
// car, is refused on every field carrying @requiresVehicleToken, with the
// range from-to on the fields that take one.
func refusedOnEveryGatedField(t *testing.T, car string, tok *tokenclaims.Token, from, to time.Time) {
	t.Helper()
	for _, g := range tok.Grants {
		require.Equal(t, []string{"summary:read"}, g.Abilities, "a summary-only token")
	}
	c := &Checker{}
	fields := gatedFields(t)
	for field, ranged := range fields {
		ctx, _ := ctxFor(tok, fieldArgs(car, ranged, from, to), false)
		called := false
		_, err := c.VehicleTokenCheck(ctx, nil, func(context.Context) (any, error) {
			called = true
			return "ok", nil
		})
		require.Error(t, err, field)
		assert.True(t, strings.Contains(err.Error(), "no data abilities"), "%s: %v", field, err)
		assert.False(t, called, field)
	}
}
